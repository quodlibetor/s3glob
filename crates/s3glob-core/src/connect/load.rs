//! The one place that loads the SDK's settings, and the one way to a client: so
//! no request, S3's or STS's, is made for a region that wasn't judged.
//! [`Loaded`] keeps the settings to itself: a client that s3glob builds has the
//! `credential_process` guard, no retries of the SDK's, and an endpoint whose
//! label is what is used.

use std::fmt;
use std::time::Duration;

use aws_config::profile::{ProfileFileCredentialsProvider, ProfileSet};
use aws_config::provider_config::ProviderConfig;
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::BehaviorVersion;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_types::os_shim_internal::{Env, Fs};
use tracing::debug;

use super::Access;
use super::region::{
    Asked, BadRegion, Profiles, UsableRegion, Variables, bad_region_words, found_region,
};
use super::resolve::Flags;
use super::sso::SsoLogin;
use crate::credential_process::{self, Helper, HelperRuns};
use crate::platform_tls;
use crate::retry::Retrier;
use crate::settings::{Endpoint, RegionSaid};

/// How long a request to S3 may take up to the head of its answer: what the AWS
/// CLI allows. S3 can be slow to begin on a prefix with many deleted versions.
/// Only `platform_tls`'s client has it: the SDK's own speaks h2, with no
/// supported way to say otherwise, and so would count the wait for a stream.
pub(super) const ANSWER_LIMIT: Duration = Duration::from_secs(60);

/// The SDK's defaults before those with which a credential that S3 has refused
/// may be used for minutes more while it can't be renewed. A request that is
/// refused so is lost, and with it whatever is asked for until then. The cache
/// alone can't be put back instead: a machine's credentials would lose what the
/// SDK does for them when they can't be renewed.
#[expect(
    deprecated,
    reason = "the newer defaults differ only in what they do with credentials"
)]
pub(super) fn behaviour() -> BehaviorVersion {
    BehaviorVersion::v2026_11_17()
}

/// What the SDK needs for every client of a run.
pub(super) struct Loaded {
    config: SdkConfig,
    helper: Helper,
    sso: SsoLogin,
    asked: Asked,
}

/// Why the settings can't be used. Nothing was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NotLoaded {
    /// `~/.aws` has no profile of this name, which was chosen.
    NoProfile(String),
    BadRegion {
        asked: Asked,
        why: BadRegion,
    },
}

impl fmt::Display for NotLoaded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotLoaded::NoProfile(name) => write!(f, "~/.aws has no profile “{name}”"),
            NotLoaded::BadRegion { asked, why } => bad_region_words(asked, *why, f),
        }
    }
}

impl std::error::Error for NotLoaded {}

/// The SDK's settings, from the environment and `~/.aws`, with the credentials
/// that `access` chooses, and the region that [`Asked::of`] says. It sends
/// nothing. `ran_in` is where a picked row ran or was listed.
pub(super) async fn load(
    said: &RegionSaid,
    ran_in: Option<&Asked>,
    access: &Access,
) -> Result<Loaded, NotLoaded> {
    // `None` when the files of `~/.aws` can't be read, which is the SDK's to
    // report.
    let set = load_profiles(access.profile()).await;
    if let (Some(name), Some(set)) = (access.profile(), &set)
        && set.get_profile(name).is_none()
    {
        return Err(NotLoaded::NoProfile(name.to_owned()));
    }
    let variables = Variables::of(&Env::real());
    let profiles = set.as_ref().map(Profiles::of);
    let found = found_region(access, &variables, profiles.as_ref());
    let asked = Asked::of(said, ran_in, found);
    debug!(region = asked.name, from = ?asked.from, "the region that is asked first");
    // The loader makes STS's address of it.
    let Some(region) = UsableRegion::of(&asked.name, false) else {
        let why = BadRegion::NotOne;
        return Err(NotLoaded::BadRegion { asked, why });
    };
    let mut loader = aws_config::defaults(behaviour()).region(region.into_region());
    if platform_tls_enabled() {
        loader = loader.http_client(platform_tls::build());
    }
    let config = give(access, loader).await;
    let (config, helper) = credential_process::guard(config, access, set.as_ref());
    let loaded = Loaded {
        config,
        helper,
        sso: SsoLogin::of(access, set.as_ref()),
        asked,
    };
    // Only the settings say whether a picked profile asks for FIPS endpoints.
    if UsableRegion::of(&loaded.asked.name, loaded.flags().fips).is_none() {
        let (asked, why) = (loaded.asked, BadRegion::NoFips);
        return Err(NotLoaded::BadRegion { asked, why });
    }
    Ok(loaded)
}

impl Loaded {
    /// The region that a [`Self::client`] asks in.
    pub(super) fn asked(&self) -> &Asked {
        &self.asked
    }

    /// Whether the credentials come of an SSO login.
    pub(super) fn sso(&self) -> &SsoLogin {
        &self.sso
    }

    /// Whether a request may run a `credential_process`.
    pub(super) fn has_helper(&self) -> bool {
        matches!(self.helper, Helper::Yes(_))
    }

    /// `shared`, for the requests of these clients.
    pub(super) fn retrier(&self, shared: &Retrier) -> Retrier {
        shared.of_connection(match &self.helper {
            Helper::Yes(runs) => runs.clone(),
            Helper::No => HelperRuns::default(),
        })
    }

    /// Those in force, whether the environment or the profile set them.
    pub(super) fn flags(&self) -> Flags {
        Flags {
            fips: self.config.use_fips().unwrap_or(false),
            dual_stack: self.config.use_dual_stack().unwrap_or(false),
        }
    }

    /// The client, and the endpoint's label for the bucket's identity (see
    /// [`s3_endpoint_url`]).
    pub(super) fn client(&self, endpoint: &Endpoint, path_style: bool) -> (Client, Option<String>) {
        build_s3_client(&self.config, endpoint, path_style)
    }

    /// The same in the region that an answer named, if it can be one. The
    /// credentials are the same, so that a `credential_process`, which may ask
    /// the person for something, runs once.
    pub(super) fn client_in(
        &self,
        region: &str,
        endpoint: &Endpoint,
        path_style: bool,
    ) -> Option<(Client, Option<String>)> {
        let region = UsableRegion::of(region, self.flags().fips)?;
        let config = self.config.clone().into_builder();
        let config = config.region(region.into_region()).build();
        Some(build_s3_client(&config, endpoint, path_style))
    }
}

/// `loader`'s settings, with the credentials of `access`.
async fn give(access: &Access, loader: ConfigLoader) -> SdkConfig {
    let name = match access {
        Access::Usual => return loader.load().await,
        Access::Unsigned => return loader.no_credentials().load().await,
        Access::Profile(name) => name,
    };
    // It gives the profile's endpoint, and not its region: the loader was given
    // the one that was judged. But the credentials of the environment, if it has
    // any, come before the profile's.
    let config = loader.profile_name(name).load().await;
    // What an SSO profile or a role sends its own requests with.
    let mut settings = ProviderConfig::without_region()
        .with_behavior_version(Some(behaviour()))
        .with_region(config.region().cloned())
        .with_use_fips(config.use_fips())
        .with_use_dual_stack(config.use_dual_stack());
    if let Some(http) = config.http_client() {
        settings = settings.with_http_client(http);
    }
    let credentials = ProfileFileCredentialsProvider::builder()
        .configure(&settings)
        .profile_name(name)
        .build();
    config
        .into_builder()
        .credentials_provider(SharedCredentialsProvider::new(credentials))
        .build()
}

/// Whether to verify TLS with the OS verifier instead of the AWS SDK's
/// default webpki client. On unless `S3GLOB_PLATFORM_TLS` is set to
/// `0`, `false`, `no` or `off`.
pub(super) fn platform_tls_enabled() -> bool {
    !std::env::var("S3GLOB_PLATFORM_TLS").is_ok_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        )
    })
}

/// `~/.aws`, with `selected` or the environment's profile as the one in use.
pub(super) async fn load_profiles(selected: Option<&str>) -> Option<ProfileSet> {
    let selected = selected.map(|name| name.to_owned().into());
    let files = EnvConfigFiles::default();
    aws_config::profile::load(&Fs::real(), &Env::real(), &files, selected)
        .await
        .ok()
}

/// The client, and the bucket identity's endpoint label: the one decider for
/// which endpoint is used. It is given to S3's client alone, and last, since the
/// loader of the settings would let the environment's win over a typed one.
fn build_s3_client(
    config: &aws_config::SdkConfig,
    endpoint: &Endpoint,
    force_path_style: bool,
) -> (Client, Option<String>) {
    let mut client = aws_sdk_s3::config::Builder::from(config)
        .force_path_style(force_path_style)
        // Every call retries through `retry::Retrier`, which also adapts
        // parallelism to throttling; SDK retries would hide throttling
        // from it.
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
    if platform_tls_enabled() {
        // It keeps the connect timeout that `config` has.
        let limit = TimeoutConfig::builder().read_timeout(ANSWER_LIMIT).build();
        client = client.timeout_config(limit);
    }
    let used = match endpoint {
        Endpoint::AsSet => s3_endpoint_url(config),
        Endpoint::Aws => {
            client.set_endpoint_url(None);
            None
        }
        Endpoint::Typed(url) => Some(url.whole().to_owned()),
    };
    if let Some(used) = &used {
        // So that the label is what is used.
        client = client.endpoint_url(used);
    }
    (Client::from_conf(client.build()), used)
}

/// The endpoint that the environment or the profile sets for S3; `None` means
/// AWS's own.
///
/// This repeats the precedence the
/// SDK's S3 config builder applies to `config` when this was written (an
/// endpoint set in code, then the S3-specific setting, `AWS_ENDPOINT_URL_S3`
/// or the profile's `s3` section, then the general `AWS_ENDPOINT_URL` /
/// `endpoint_url`). If the SDK grows another source, the client finds it by
/// itself where this finds none, and the label doesn't say so.
fn s3_endpoint_url(config: &aws_config::SdkConfig) -> Option<String> {
    let general = config.endpoint_url().map(str::to_owned);
    if config.get_origin("endpoint_url").is_client_config() {
        return general;
    }
    #[expect(
        clippy::expect_used,
        reason = "the builder fails only on a missing field, and every field is set here"
    )]
    let key = aws_types::service_config::ServiceConfigKey::builder()
        .service_id("S3")
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .expect("every field of the key is set above");
    config
        .service_config()
        .and_then(|conf| conf.load_config(key))
        .or(general)
}
