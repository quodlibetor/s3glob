//! The one place that loads the SDK's settings, and the one way to a client.
//! [`Loaded`] keeps the settings to itself: a client that s3glob builds has the
//! `credential_process` guard, no retries of the SDK's, and an endpoint whose
//! label is what is used.

use std::fmt;
use std::time::Duration;

use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::{ProfileFileCredentialsProvider, ProfileSet};
use aws_config::provider_config::ProviderConfig;
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_types::os_shim_internal::{Env, Fs};

use super::Access;
use super::resolve::Flags;
use crate::credential_process::{self, Helper};
use crate::platform_tls;
use crate::settings::Endpoint;

/// How long a request to S3 may take up to the head of its answer: what the AWS
/// CLI allows. S3 can be slow to begin on a prefix with many deleted versions.
/// Only `platform_tls`'s client has it: the SDK's own speaks h2, with no
/// supported way to say otherwise, and so would count the wait for a stream.
pub(super) const ANSWER_LIMIT: Duration = Duration::from_secs(60);

/// What the SDK needs for every client of a run.
pub(super) struct Loaded {
    config: SdkConfig,
    helper: Helper,
}

/// Why the settings can't be used. Nothing was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NotLoaded {
    /// `~/.aws` has no profile of this name, which was chosen.
    NoProfile(String),
}

impl fmt::Display for NotLoaded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotLoaded::NoProfile(name) => write!(f, "~/.aws has no profile “{name}”"),
        }
    }
}

impl std::error::Error for NotLoaded {}

/// The SDK's settings, from the environment and `~/.aws`, with the credentials
/// that `access` chooses, to ask in `region`. It sends nothing.
pub(super) async fn load(region: &str, access: &Access) -> Result<Loaded, NotLoaded> {
    let region = RegionProviderChain::first_try(Region::new(region.to_owned()));
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if platform_tls_enabled() {
        loader = loader.http_client(platform_tls::build());
    }
    let config = give(access, loader).await;
    // `None` when the files of `~/.aws` can't be read, which is the SDK's to
    // report.
    let profiles = load_profiles(access.profile()).await;
    if let (Some(name), Some(profiles)) = (access.profile(), &profiles)
        && profiles.get_profile(name).is_none()
    {
        return Err(NotLoaded::NoProfile(name.to_owned()));
    }
    let (config, helper) = credential_process::guard(config, access, profiles.as_ref());
    Ok(Loaded { config, helper })
}

impl Loaded {
    /// Whether a request may run a `credential_process`.
    pub(super) fn helper(&self) -> Helper {
        self.helper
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

    /// The same in the region that an answer named, with the same credentials,
    /// so that a `credential_process`, which may ask the person for something,
    /// runs once.
    pub(super) fn client_in(
        &self,
        region: Region,
        endpoint: &Endpoint,
        path_style: bool,
    ) -> (Client, Option<String>) {
        let config = self.config.clone().into_builder().region(region).build();
        build_s3_client(&config, endpoint, path_style)
    }
}

/// `loader`'s settings, with the credentials of `access`.
async fn give(access: &Access, loader: ConfigLoader) -> SdkConfig {
    let name = match access {
        Access::Usual => return loader.load().await,
        Access::Unsigned => return loader.no_credentials().load().await,
        Access::Profile(name) => name,
    };
    // It gives the profile's endpoint, and not its region, which the loader
    // has from the options; but the credentials of the environment, if it
    // has any, before the profile's.
    let config = loader.profile_name(name).load().await;
    // What an SSO profile or a role sends its own requests with.
    let mut settings = ProviderConfig::without_region()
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
