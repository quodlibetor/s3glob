//! What decides which store is asked and what a glob matches, as the start
//! screen's fields say it (ARCHITECTURE.md § The options). `GlobalOpts::with`
//! puts a [`Settings`] over the command line's.

use std::fmt;

use url::Url;

use crate::listing::BucketIdentity;
use crate::query_log::Place;

/// The region that is asked when nobody has said one.
pub(crate) const PLAIN_REGION: &str = "us-east-1";
/// The delimiter of nearly every bucket.
pub(crate) const PLAIN_DELIMITER: char = match PLAIN_DELIMITER_TEXT.as_bytes() {
    [one] => *one as char,
    _ => panic!("the delimiter is one ASCII character"),
};
/// [`PLAIN_DELIMITER`], for what draws it.
pub(crate) const PLAIN_DELIMITER_TEXT: &str = "/";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    pub(crate) endpoint: Endpoint,
    /// Whether the bucket goes in the path, and not in the host name.
    pub(crate) path_style: bool,
    pub(crate) region: RegionSaid,
    pub(crate) delimiter: char,
    /// Whether `?` and `[!a]` match the delimiter.
    pub(crate) cross_delim: bool,
}

#[cfg(any(test, feature = "test-support"))]
impl Settings {
    /// What they are when nobody has said anything.
    pub(crate) fn plain() -> Self {
        Settings {
            endpoint: Endpoint::AsSet,
            path_style: false,
            region: RegionSaid::AsFound,
            delimiter: PLAIN_DELIMITER,
            cross_delim: true,
        }
    }
}

/// The region, as the flag or the field says it. What is asked then is
/// `connect::Asked::of`'s to say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegionSaid {
    /// What the environment or the profile says, or else [`PLAIN_REGION`].
    AsFound,
    Said(String),
}

impl RegionSaid {
    pub(crate) fn of(text: &str) -> Self {
        match named(text) {
            Some(region) => RegionSaid::Said(region.to_owned()),
            None => RegionSaid::AsFound,
        }
    }

    pub(crate) fn said(&self) -> Option<&str> {
        match self {
            RegionSaid::AsFound => None,
            RegionSaid::Said(region) => Some(region),
        }
    }
}

/// The region that `text` names, whoever wrote it. Spaces around one don't
/// count, and nothing but spaces is none.
pub(crate) fn named(text: &str) -> Option<&str> {
    let region = text.trim();
    (!region.is_empty()).then_some(region)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Endpoint {
    /// What the profile or the environment says, or else AWS.
    AsSet,
    /// AWS itself, whatever they say.
    Aws,
    Typed(TypedUrl),
}

impl Endpoint {
    /// Whether the bucket goes in the path when nobody has said where.
    pub(crate) fn takes_path(&self) -> bool {
        match self {
            Endpoint::Typed(_) => true,
            Endpoint::AsSet | Endpoint::Aws => false,
        }
    }
}

/// An endpoint as it was typed. It can hold a password, so only the client is
/// given the text, and everything else [`Self::origin`].
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct TypedUrl(String);

impl TypedUrl {
    /// Of any text, for its [`Self::origin`].
    pub(crate) fn of(text: &str) -> Self {
        TypedUrl(text.to_owned())
    }

    /// The address that a client may be given: `http` or `https` with a host,
    /// and a path if it has one. S3 has no use for a user name, a password, a
    /// query or a fragment. It is the text as it was read, so that no other
    /// reading of it can name another host, and a path ends with a `/`: the SDK
    /// joins it to the bucket's name as it stands.
    pub(crate) fn usable(&self) -> Option<Self> {
        let mut url = Url::parse(&self.0).ok()?;
        let plain = matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none();
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }
        plain.then(|| TypedUrl(url.into()))
    }

    /// The scheme, host and port, as a [`Place`] has them.
    pub(crate) fn origin(&self) -> Option<String> {
        let place = Place::of(&BucketIdentity {
            name: String::new(),
            region: None,
            endpoint: Some(self.0.clone()),
        });
        Some(place?.endpoint()?.to_owned())
    }

    /// All of it, for the client.
    pub(crate) fn whole(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for TypedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.origin().as_deref().unwrap_or("no address"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The options are logged whole, and so could these be.
    #[test]
    fn a_typed_endpoint_debugs_as_its_place() {
        for (text, shown, usable) in [
            ("http://minio:9000", "http://minio:9000", true),
            ("https://s3.example/s3/", "https://s3.example", true),
            ("http://me:hunter2@minio:9000/x", "http://minio:9000", false),
            ("http://me@minio:9000", "http://minio:9000", false),
            ("http://minio:9000/?key=hunter2", "http://minio:9000", false),
            ("http://minio:9000/#hunter2", "http://minio:9000", false),
            ("minio:hunter2", "no address", false),
            ("me:hunter2@minio", "no address", false),
            ("ftp://minio/", "ftp://minio", false),
            ("http://", "no address", false),
            ("", "no address", false),
        ] {
            let typed = TypedUrl::of(text);
            let settings = Settings {
                endpoint: Endpoint::Typed(typed.clone()),
                path_style: true,
                region: RegionSaid::AsFound,
                delimiter: PLAIN_DELIMITER,
                cross_delim: true,
            };
            let debug = format!("{settings:?}");
            assert!(debug.contains(&format!("Typed({shown})")), "{debug}");
            assert_eq!(typed.usable().is_some(), usable, "{text}");
        }
    }

    /// `Url` takes a `\` for a `/`, where another reader could take `minio\` for
    /// a user name.
    #[test]
    fn a_client_is_given_the_address_as_it_was_read() {
        let typed = TypedUrl::of("http://minio:9000\\@elsewhere/x").usable();
        assert_eq!(typed.unwrap().whole(), "http://minio:9000/@elsewhere/x/");
    }
}
