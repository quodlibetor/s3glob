//! The region that S3 is asked in first: where it comes from ([`found_region`],
//! [`Asked::of`]), and whether it can be one ([`UsableRegion`])
//! (ARCHITECTURE.md § The region).

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use aws_config::profile::ProfileSet;
use aws_sdk_s3::config::Region;
use aws_types::os_shim_internal::Env;

use super::Access;
use super::resolve::{self, Flags, PLAIN_BUCKET};
use crate::settings::{PLAIN_REGION, RegionSaid, named};

/// What a run asks first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Asked {
    pub(crate) name: String,
    pub(crate) from: RegionFrom,
}

/// What said a region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegionFrom {
    /// The person: the flag or the field.
    Said,
    /// The picked search, which ran in it.
    Row,
    /// The picked bucket, which was listed in it.
    Listed,
    AwsRegion,
    AwsDefaultRegion,
    /// The profile whose section has the line: the one in use, or one that its
    /// `source_profile` leads to.
    Profile(String),
    /// Nothing did.
    Plain,
}

impl Asked {
    /// The one decider: what was `said`, or else where the picked row ran or was
    /// listed, or else what is `found`.
    pub(crate) fn of(said: &RegionSaid, ran_in: Option<&Asked>, found: Asked) -> Self {
        match (said, ran_in) {
            (RegionSaid::Said(name), _) => Asked {
                name: name.clone(),
                from: RegionFrom::Said,
            },
            (RegionSaid::AsFound, Some(ran_in)) if ran_in.name != found.name => ran_in.clone(),
            (RegionSaid::AsFound, _) => found,
        }
    }

    /// The `region` in the section of `profile`.
    fn of_profile(profile: &str, region: &str) -> Self {
        Asked {
            name: region.to_owned(),
            from: RegionFrom::Profile(profile.to_owned()),
        }
    }

    /// Where it was asked and what said so, unless the person did or nothing
    /// did: then the region alone tells them nothing.
    pub(crate) fn asked_in(&self) -> Option<String> {
        let Asked { name, from } = self;
        let from = match from {
            RegionFrom::Said | RegionFrom::Plain => return None,
            RegionFrom::Row => "where this search ran".to_owned(),
            RegionFrom::Listed => "where it was listed".to_owned(),
            RegionFrom::AwsRegion => format!("from {AWS_REGION}"),
            RegionFrom::AwsDefaultRegion => format!("from {AWS_DEFAULT_REGION}"),
            RegionFrom::Profile(profile) => format!("from the profile “{profile}”"),
        };
        Some(format!("asked in {name}, {from}"))
    }
}

pub(crate) const AWS_REGION: &str = "AWS_REGION";
pub(crate) const AWS_DEFAULT_REGION: &str = "AWS_DEFAULT_REGION";

/// The regions that the environment says.
#[derive(Debug, Clone, Default)]
pub(crate) struct Variables {
    pub(crate) region: Option<String>,
    pub(crate) default_region: Option<String>,
}

impl Variables {
    pub(crate) fn of(env: &Env) -> Self {
        let get = |name| Some(named(&env.get(name).ok()?)?.to_owned());
        Variables {
            region: get(AWS_REGION),
            default_region: get(AWS_DEFAULT_REGION),
        }
    }
}

/// The profiles of `~/.aws` by name, each with the region that a run with it
/// finds. Nothing else of theirs is here, and no key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Profiles {
    /// The one that is used when none was chosen, which may not be there.
    in_use: String,
    regions: BTreeMap<String, Option<Asked>>,
}

impl Profiles {
    pub(super) fn of(set: &ProfileSet) -> Self {
        let regions = set
            .profiles()
            .map(|name| (name.to_owned(), region_of_profile(set, name)));
        Profiles {
            in_use: set.selected_profile().to_owned(),
            regions: regions.collect(),
        }
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.regions.keys().cloned().collect()
    }

    /// These, `in_use` among them or not, for a test that reads no file.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(in_use: &str, regions: &[(&str, Option<&str>)]) -> Self {
        let regions = regions.iter().map(|(name, region)| {
            let asked = region.map(|region| Asked::of_profile(name, region));
            ((*name).to_owned(), asked)
        });
        Profiles {
            in_use: in_use.to_owned(),
            regions: regions.collect(),
        }
    }
}

/// The region of the profile `name`, or else of its `source_profile`, and on: as
/// the SDK follows them, but that an empty one is none.
fn region_of_profile<'a>(set: &'a ProfileSet, mut name: &'a str) -> Option<Asked> {
    let mut seen = HashSet::new();
    while seen.insert(name) {
        let profile = set.get_profile(name)?;
        if let Some(region) = profile.get("region").and_then(named) {
            return Some(Asked::of_profile(name, region));
        }
        name = profile.get("source_profile")?;
    }
    None
}

/// The region of a run for which nobody says one, and what does: the one decider.
/// `profiles` is `None` when `~/.aws` can't be read.
pub(crate) fn found_region(
    access: &Access,
    variables: &Variables,
    profiles: Option<&Profiles>,
) -> Asked {
    let of_variable = |region: &Option<String>, from| {
        let name = region.clone()?;
        Some(Asked { name, from })
    };
    let of_profile = || {
        let Profiles { in_use, regions } = profiles?;
        regions.get(access.profile().unwrap_or(in_use))?.clone()
    };
    let Variables {
        region,
        default_region,
    } = variables;
    of_variable(region, RegionFrom::AwsRegion)
        .or_else(|| of_variable(default_region, RegionFrom::AwsDefaultRegion))
        .or_else(of_profile)
        .unwrap_or_else(|| Asked {
            name: PLAIN_REGION.to_owned(),
            from: RegionFrom::Plain,
        })
}

/// A region that a host of AWS's can have in its name: the only kind that a
/// request is made for.
#[derive(Debug, Clone)]
pub(super) struct UsableRegion(Region);

impl UsableRegion {
    /// `name`, if the SDK's own resolver takes it as one, with these endpoints.
    /// It is asked with no endpoint and the bucket in the host's name, whatever
    /// is set: with the bucket in the path it takes a region with a dot in it,
    /// and so another host.
    pub(super) fn of(name: &str, fips: bool) -> Option<Self> {
        let flags = Flags {
            fips,
            // It has it for every partition.
            dual_stack: false,
        };
        let asks = flags.asking().bucket(PLAIN_BUCKET).region(name);
        resolve::url(asks).ok()?;
        Some(UsableRegion(Region::new(name.to_owned())))
    }

    pub(super) fn into_region(self) -> Region {
        self.0
    }
}

/// Why no request is made in a region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BadRegion {
    /// It can't be one.
    NotOne,
    /// FIPS endpoints are asked for, and it has none.
    NoFips,
}

/// For an error's one line.
pub(super) fn bad_region_words(
    asked: &Asked,
    why: BadRegion,
    f: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    let Asked { name, from } = asked;
    match (why, from) {
        (
            BadRegion::NotOne,
            RegionFrom::Said | RegionFrom::Plain | RegionFrom::Row | RegionFrom::Listed,
        ) => {
            write!(f, "“{name}” is not a region")
        }
        (BadRegion::NotOne, RegionFrom::AwsRegion) => {
            write!(f, "{AWS_REGION} says “{name}”, which is not a region")
        }
        (BadRegion::NotOne, RegionFrom::AwsDefaultRegion) => {
            write!(
                f,
                "{AWS_DEFAULT_REGION} says “{name}”, which is not a region"
            )
        }
        (BadRegion::NotOne, RegionFrom::Profile(profile)) => write!(
            f,
            "the profile “{profile}” says “{name}”, which is not a region"
        ),
        (BadRegion::NoFips, _) => {
            write!(f, "FIPS endpoints are on, and {name} has none")?;
            match asked.asked_in() {
                Some(asked_in) => write!(f, " ({asked_in})"),
                None => Ok(()),
            }
        }
    }
}
