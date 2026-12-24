//! What stands between the start screen and a request: the settings are loaded
//! and judged, then the bucket, and only then is there a client
//! (ARCHITECTURE.md § What a picked row connects with).

use aws_sdk_s3::Client;
use url::Url;

use super::load::{Loaded, NotLoaded, load};
use super::region::Asked;
use super::resolve::{self, Flags, PLAIN_BUCKET};
use super::sso::SsoLogin;
use super::{Access, BadEndpoint, Refusal};
use crate::credential_process::Helper;
use crate::query_log::Place;
use crate::settings::{Endpoint, PLAIN_REGION, Settings, TypedUrl};

/// Settings that a request can be made with, whatever the bucket. Nothing was
/// sent.
pub(super) struct Prepared {
    loaded: Loaded,
    client: Client,
    /// As the client has it.
    endpoint: Option<String>,
    /// The same as a [`Place`] has it.
    origin: Option<String>,
    said: Endpoint,
    path_style: bool,
}

/// Load the settings, and judge the region and the endpoint. `ran_in` is where a
/// picked search ran, while that counts.
pub(super) async fn prepared(
    settings: &Settings,
    ran_in: Option<&str>,
    access: &Access,
) -> Result<Prepared, Refusal> {
    let Settings {
        endpoint: said,
        path_style,
        region,
        delimiter: _,
        cross_delim: _,
    } = settings;
    let loaded = load(region, ran_in, access).await;
    let loaded = loaded.map_err(|why| match why {
        NotLoaded::NoProfile(name) => Refusal::NoCredentials {
            profile: Some(name),
        },
        NotLoaded::BadRegion { asked, why } => Refusal::BadRegion { asked, why },
    })?;
    let (client, endpoint) = loaded.client(said, *path_style);
    let origin = usable_origin(said, endpoint.as_deref(), *path_style, loaded.flags())?;
    Ok(Prepared {
        loaded,
        client,
        endpoint,
        origin,
        said: said.clone(),
        path_style: *path_style,
    })
}

impl Prepared {
    /// Judge what needs the bucket's name: whether the SDK can ask for it where
    /// it is to be asked for, and whether a picked search, `was_at`, was there.
    pub(super) fn may_open(self, bucket: &str, was_at: Option<&Place>) -> Result<MayOpen, Refusal> {
        let at = At {
            endpoint: self.endpoint.as_deref(),
            path_style: self.path_style,
            region: &self.loaded.asked().name,
            flags: self.loaded.flags(),
        };
        let bucket_in_host = at.takes(bucket)?;
        if let Some(was) = was_at
            && was.endpoint() != self.origin.as_deref()
        {
            return Err(Refusal::OtherEndpoint {
                was: was.clone(),
                now: self.origin,
            });
        }
        Ok(MayOpen {
            prepared: self,
            bucket_in_host,
        })
    }
}

/// Settings that a certain bucket can be asked for with.
pub(super) struct MayOpen {
    prepared: Prepared,
    bucket_in_host: bool,
}

impl MayOpen {
    /// The one way to the client. `before_helper` is awaited before a
    /// `credential_process` may run, and not without one.
    pub(super) async fn pass(self, before_helper: impl Future<Output = ()>) -> Passed {
        if self.prepared.loaded.helper() == Helper::Yes {
            before_helper.await;
        }
        Passed(self)
    }
}

/// What a bucket is asked with.
pub(super) struct Passed(MayOpen);

impl Passed {
    /// The client, and the label of its endpoint.
    pub(super) fn client(&self) -> (Client, Option<String>) {
        let Prepared {
            client, endpoint, ..
        } = &self.0.prepared;
        (client.clone(), endpoint.clone())
    }

    /// The same for the region that an answer named, if it can be one.
    pub(super) fn client_in(&self, region: &str) -> Option<(Client, Option<String>)> {
        let Prepared {
            loaded,
            said,
            path_style,
            ..
        } = &self.0.prepared;
        loaded.client_in(region, said, *path_style)
    }

    /// The region that [`Self::client`] asks in.
    pub(super) fn asked(&self) -> &Asked {
        self.0.prepared.loaded.asked()
    }

    /// Whether the credentials come of an SSO login.
    pub(super) fn sso(&self) -> &SsoLogin {
        self.0.prepared.loaded.sso()
    }

    /// The endpoint, as a [`Place`] has it; `None` is AWS.
    pub(super) fn origin(&self) -> Option<&str> {
        self.0.prepared.origin.as_deref()
    }

    /// Whether the bucket's name is part of a host name that isn't AWS's.
    pub(super) fn bucket_in_host(&self) -> bool {
        self.0.bucket_in_host
    }
}

/// `endpoint`, which came of what is `said`, as a [`Place`] has it, once the
/// SDK's own resolver has taken it with a name and a region that can't be at
/// fault.
fn usable_origin(
    said: &Endpoint,
    endpoint: Option<&str>,
    path_style: bool,
    flags: Flags,
) -> Result<Option<String>, Refusal> {
    let bad = || {
        Refusal::BadEndpoint(match said {
            _ if flags.fips && endpoint.is_some() => BadEndpoint::Fips,
            Endpoint::Typed(_) => BadEndpoint::Typed,
            Endpoint::AsSet | Endpoint::Aws => BadEndpoint::Set,
        })
    };
    let asks = flags
        .asking()
        .bucket(PLAIN_BUCKET)
        .region(PLAIN_REGION)
        .force_path_style(path_style);
    // Its error quotes the endpoint, which can hold a password.
    resolve::url(asks.set_endpoint(endpoint.map(str::to_owned))).map_err(|_quotes| bad())?;
    // One that passes has a host.
    let origin = endpoint.map(|url| TypedUrl::of(url).origin().ok_or_else(bad));
    origin.transpose()
}

/// Where a bucket is to be asked for, all of it usable.
pub(super) struct At<'a> {
    pub(super) endpoint: Option<&'a str>,
    pub(super) path_style: bool,
    pub(super) region: &'a str,
    pub(super) flags: Flags,
}

impl At<'_> {
    /// Whether `bucket`'s name is part of a host name that isn't AWS's, if the
    /// SDK makes a request for it that goes where it may.
    pub(super) fn takes(&self, bucket: &str) -> Result<bool, Refusal> {
        let At {
            endpoint,
            path_style,
            region,
            flags,
        } = *self;
        let asks = flags
            .asking()
            .bucket(bucket)
            .region(region)
            .force_path_style(path_style)
            .set_endpoint(endpoint.map(str::to_owned));
        let url = resolve::url(asks).map_err(|detail| Refusal::BadName {
            bucket: bucket.to_owned(),
            detail,
        })?;
        if let Some(endpoint) = endpoint
            && path_style
            && !is_in_path(&url, endpoint)
        {
            return Err(Refusal::NotInPath {
                bucket: bucket.to_owned(),
            });
        }
        let host = |url: &str| Some(Url::parse(url).ok()?.host_str()?.to_owned());
        Ok(endpoint.is_some_and(|endpoint| host(endpoint) != host(&url)))
    }
}

/// Whether `url`, which the SDK gave for a bucket at `endpoint`, is that very
/// server with the bucket after the endpoint's own path. For some names the SDK
/// takes no notice of the path style: it puts them before the host, or leaves the
/// endpoint for one of AWS's. Which names those are is the SDK's to say.
pub(super) fn is_in_path(url: &str, endpoint: &str) -> bool {
    let (Ok(url), Ok(endpoint)) = (Url::parse(url), Url::parse(endpoint)) else {
        return false;
    };
    // The SDK puts no `/` between them, if a path that the environment has ends
    // without one.
    let of_bucket = url
        .path()
        .strip_prefix(endpoint.path().trim_end_matches('/'));
    url.origin() == endpoint.origin()
        && of_bucket.is_some_and(|bucket| !bucket.trim_matches('/').is_empty())
}
