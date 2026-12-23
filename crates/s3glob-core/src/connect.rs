//! From the global options to the one bucket a run lists: the S3 client, its
//! region, and the retries every request goes through; and what an app starts
//! from once that bucket has answered.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::{ProfileFileCredentialsProvider, ProfileSet};
use aws_config::provider_config::ProviderConfig;
use aws_config::{ConfigLoader, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::endpoint::{DefaultResolver, Params, ResolveEndpoint as _};
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::operation::head_bucket::HeadBucketError;
use aws_types::os_shim_internal::{Env, Fs};
use futures_util::FutureExt as _;
use tracing::debug;

use crate::app::driver::Config;
use crate::app::line_edit::Keymap;
use crate::app::sheet::SheetSettings;
use crate::cache::Cache;
use crate::credential_process::Helper;
use crate::listing::{BucketIdentity, PageError, PageRequest, PageSource as _};
use crate::options::{GlobalOpts, PatternArg};
use crate::query_log::Place;
use crate::retry::RetryError;
use crate::session::Clock;
use crate::{bucket, credential_process, platform_tls, retry};
use refusal::Asked;
pub(crate) use refusal::Refusal;

mod refusal;

/// What an app starts from: a bucket that answered, or that refused and named
/// its region, and the glob and options it was asked for with. The one way to a
/// [`Config`], and so to a driver.
pub struct Connected {
    bucket: bucket::Bucket,
    arg: PatternArg,
    /// How the bucket was asked.
    access: Access,
    opts: GlobalOpts,
    /// The query log, if the app keeps one.
    log: Option<PathBuf>,
}

impl Connected {
    /// Calling this says that the bucket answered.
    pub(crate) fn new(
        bucket: bucket::Bucket,
        arg: PatternArg,
        access: Access,
        opts: GlobalOpts,
        log: Option<PathBuf>,
    ) -> Self {
        Connected {
            bucket,
            arg,
            access,
            opts,
            log,
        }
    }

    /// `clock` is what the cache dates its listings by, and `keymap` whose keys
    /// edit the texts.
    pub fn into_config(self, clock: Arc<dyn Clock>, keymap: Keymap) -> Config<bucket::Bucket> {
        let Connected {
            bucket: objects,
            arg: PatternArg { bucket, glob },
            access,
            opts,
            log,
        } = self;
        Config {
            cache: Arc::new(Cache::new(objects.clone(), clock)),
            bucket,
            objects,
            max_parallelism: opts.max_parallelism,
            glob: glob.unwrap_or_default(),
            glob_options: opts.glob_options(),
            error_policy: opts.error_policy(),
            access,
            log,
            keymap,
            sheet_settings: SheetSettings::default(),
        }
    }
}

/// Connect an app to the bucket that `arg` names. `log` is the program's to
/// give, so that no test reaches the person's. The caller keeps `retrier`,
/// whose summary explains a failure too.
pub async fn connect(
    opts: GlobalOpts,
    arg: PatternArg,
    log: Option<PathBuf>,
    retrier: &retry::Retrier,
) -> Result<Connected> {
    let bucket = connect_bucket(&opts, &arg.bucket, retrier).await?;
    Ok(Connected::new(bucket, arg, Access::of(&opts), opts, log))
}

/// Which credentials requests are signed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Access {
    /// The SDK's own chain: the environment, the profile, and on.
    Usual,
    /// This profile of `~/.aws`, whatever the environment has. It may be none
    /// that is there.
    Profile(String),
    /// None: a public bucket.
    Unsigned,
}

impl Access {
    /// What the options alone ask for.
    pub(crate) fn of(opts: &GlobalOpts) -> Self {
        if opts.no_sign_request {
            Access::Unsigned
        } else {
            Access::Usual
        }
    }

    pub(crate) fn profile(&self) -> Option<&str> {
        match self {
            Access::Profile(name) => Some(name),
            Access::Usual | Access::Unsigned => None,
        }
    }

    async fn give(&self, loader: ConfigLoader) -> SdkConfig {
        let name = match self {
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
}

pub fn new_retrier(opts: &GlobalOpts) -> Result<retry::Retrier> {
    let max_backoff = Duration::try_from_secs_f64(opts.max_backoff)
        .map_err(|e| anyhow!("invalid --max-backoff {}: {e}", opts.max_backoff))?;
    Ok(retry::Retrier::new(
        opts.max_parallelism,
        opts.max_retries,
        max_backoff,
    ))
}

/// The bucket every request goes through, after checking it exists.
pub async fn connect_bucket(
    opts: &GlobalOpts,
    bucket: &str,
    retrier: &retry::Retrier,
) -> Result<bucket::Bucket> {
    let (client, endpoint) = create_s3_client(opts, bucket, retrier).await?;
    Ok(
        bucket::Bucket::new(client, retrier.clone(), bucket.to_owned(), endpoint)
            .with_page_size(opts.page_size),
    )
}

/// Whether to verify TLS with the OS verifier instead of the AWS SDK's
/// default webpki client. On unless `S3GLOB_PLATFORM_TLS` is set to
/// `0`, `false`, `no` or `off`.
fn platform_tls_enabled() -> bool {
    !std::env::var("S3GLOB_PLATFORM_TLS").is_ok_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        )
    })
}

/// What the SDK needs for every client of a run.
struct Loaded {
    config: SdkConfig,
    helper: Helper,
    /// `None` when the files of `~/.aws` can't be read, which is the SDK's to
    /// report.
    profiles: Option<ProfileSet>,
}

/// The SDK's settings, from the options, the environment and `~/.aws`, with
/// the credentials that `access` chooses.
async fn load_config(opts: &GlobalOpts, access: &Access) -> Loaded {
    let region = RegionProviderChain::first_try(Region::new(opts.region.clone()));
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if platform_tls_enabled() {
        loader = loader.http_client(platform_tls::build());
    }
    let config = access.give(loader).await;
    let profiles = load_profiles(access.profile()).await;
    let (config, helper) = credential_process::guard(config, access, profiles.as_ref());
    Loaded {
        config,
        helper,
        profiles,
    }
}

/// `~/.aws`, with `selected` or the environment's profile as the one in use.
async fn load_profiles(selected: Option<&str>) -> Option<ProfileSet> {
    let selected = selected.map(|name| name.to_owned().into());
    let files = EnvConfigFiles::default();
    aws_config::profile::load(&Fs::real(), &Env::real(), &files, selected)
        .await
        .ok()
}

/// As [`credential_process::usual_profile`], of this process.
pub(crate) fn usual_profile() -> Option<String> {
    credential_process::usual_profile(&Env::real())
}

/// The names of the profiles of `~/.aws`, in order. None if it can't be read.
pub(crate) async fn profile_names() -> Vec<String> {
    let profiles = load_profiles(None).await;
    let mut names: Vec<String> = profiles
        .iter()
        .flat_map(ProfileSet::profiles)
        .map(str::to_owned)
        .collect();
    names.sort();
    names
}

/// The client that the options ask for, in the region that the bucket is in.
///
/// Also returns the bucket identity's endpoint label (see
/// [`s3_endpoint_url`]).
async fn create_s3_client(
    opts: &GlobalOpts,
    bucket: &str,
    retrier: &retry::Retrier,
) -> Result<(Client, Option<String>)> {
    let Loaded {
        config,
        helper: _,
        profiles: _,
    } = load_config(opts, &Access::of(opts)).await;
    let (client, endpoint) = build_s3_client(&config, opts.force_path_style);

    let bucket_region = match head(&client, bucket, retrier).await {
        Ok(()) => return Ok((client, endpoint)),
        Err(err) => region_of(&err)
            .ok_or_else(|| anyhow!(err).context("failed to extract bucket region"))?,
    };
    let config = in_region(config, bucket_region);
    Ok(build_s3_client(&config, opts.force_path_style))
}

async fn head(
    client: &Client,
    bucket: &str,
    retrier: &retry::Retrier,
) -> Result<(), RetryError<HeadBucketError>> {
    let sent = retrier.send(|| client.head_bucket().bucket(bucket).send());
    sent.await.map(|_| ())
}

/// Where S3 said the bucket is, as it refused the request.
fn region_of(err: &RetryError<HeadBucketError>) -> Option<Region> {
    let answer = err.sdk_error().raw_response()?;
    let region = answer.headers().get("x-amz-bucket-region")?;
    Some(Region::new(region.to_owned()))
}

/// The same credentials, so that a `credential_process`, which may ask the
/// person for something, runs once.
fn in_region(config: SdkConfig, region: Region) -> SdkConfig {
    config.into_builder().region(region).build()
}

/// What the start screen connects to.
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(crate) struct Wanted {
    pub(crate) arg: PatternArg,
    pub(crate) access: Access,
    /// Where the log says that a picked search was. It is only compared.
    pub(crate) was_at: Option<Place>,
}

/// The most that the start screen retries a request: a person is there to try
/// again.
const START_RETRIES: u32 = 3;

/// As [`connect`], for the start screen, where a bucket that opens and then
/// lists nothing would leave no way back: it opens only if what its glob needs
/// first can be listed. `before_helper` is awaited before a `credential_process`
/// may run, and not without one.
pub(crate) async fn checked(
    opts: GlobalOpts,
    wanted: Wanted,
    log: Option<PathBuf>,
    retrier: retry::Retrier,
    before_helper: impl Future<Output = ()>,
) -> Result<Connected, Refusal> {
    let Wanted {
        arg,
        access,
        was_at,
    } = wanted;
    let Loaded {
        config,
        helper,
        profiles,
    } = load_config(&opts, &access).await;
    if let (Some(name), Some(profiles)) = (access.profile(), &profiles)
        && profiles.get_profile(name).is_none()
    {
        return Err(Refusal::NoCredentials {
            profile: Some(name.to_owned()),
        });
    }
    let (client, endpoint) = build_s3_client(&config, opts.force_path_style);
    let place = resolved(&opts, &config, endpoint.as_deref(), &arg.bucket)?;
    if let Some(was_at) = was_at
        && was_at.endpoint() != place.endpoint()
    {
        return Err(Refusal::OtherEndpoint {
            was: was_at.endpoint().map(str::to_owned),
            now: place.endpoint().map(str::to_owned),
        });
    }
    if helper == Helper::Yes {
        before_helper.await;
    }

    let few = retrier.with_retries_at_most(START_RETRIES);
    let bucket_of = |client, endpoint, retrier: &retry::Retrier| {
        bucket::Bucket::new(client, retrier.clone(), arg.bucket.clone(), endpoint)
            .with_page_size(opts.page_size)
    };
    let Err(refused) = head(&client, &arg.bucket, &few).await else {
        let bucket = bucket_of(client, endpoint, &retrier);
        return Ok(Connected::new(bucket, arg, access, opts, log));
    };
    debug!("the bucket was refused: {refused}");
    // An answer to a `HEAD` has no code, so what it says can't be told.
    let matcher = arg.glob.as_deref().map(|g| opts.glob_options().matcher(g));
    let lead = match &matcher {
        Some(Ok(matcher)) => matcher.literal_lead().as_str(),
        Some(Err(_)) | None => "",
    };
    let asked = Asked {
        bucket: &arg.bucket,
        uri: format!("s3://{}/{lead}", arg.bucket),
        access: &access,
        endpoint: place.endpoint(),
    };
    if !refused.was_refused() {
        return Err(Refusal::of(&refused, &asked));
    }
    let (client, endpoint) = match region_of(&refused) {
        Some(region) => build_s3_client(&in_region(config, region), opts.force_path_style),
        None => (client, endpoint),
    };
    let first = PageRequest {
        prefix: lead.to_owned(),
        delimiter: Some(opts.delimiter.to_string()),
        max_keys: Some(1),
        position: None,
    };
    let listed = bucket_of(client.clone(), endpoint.clone(), &few)
        .list_page(&first)
        .await;
    if let Err(err) = listed {
        debug!("a listing of it was refused: {err}");
        let refusal = match &err {
            PageError::List(err) => Refusal::of(err, &asked),
            PageError::Head(err) => Refusal::of(err, &asked),
            PageError::Fake(detail) => Refusal::Other {
                bucket: arg.bucket.clone(),
                detail: detail.clone(),
            },
        };
        // The engine asks for the lead too, and first, but for these.
        let asks_for_lead = match &matcher {
            None => true,
            Some(Ok(matcher)) => matcher.asks_for_lead(),
            Some(Err(_)) => false,
        };
        if asks_for_lead || !matches!(refusal, Refusal::NotAllowed { .. }) {
            return Err(refusal);
        }
    }
    let bucket = bucket_of(client, endpoint, &retrier);
    Ok(Connected::new(bucket, arg, access, opts, log))
}

/// Where `bucket` is, once the SDK's own resolver has taken the endpoint that
/// is set and then the name. The endpoint is asked about with a plain bucket in
/// a plain region, so that only it can be at fault. Each that passes has a
/// host, and so a place.
fn resolved(
    opts: &GlobalOpts,
    config: &SdkConfig,
    endpoint: Option<&str>,
    bucket: &str,
) -> Result<Place, Refusal> {
    let resolves = |bucket: &str, region: &str| -> Result<(), String> {
        let params = Params::builder()
            .bucket(bucket)
            .region(region)
            .force_path_style(opts.force_path_style)
            .use_fips(config.use_fips().unwrap_or(false))
            .use_dual_stack(config.use_dual_stack().unwrap_or(false))
            .set_endpoint(endpoint.map(str::to_owned))
            .build()
            .map_err(|err| err.to_string())?;
        match DefaultResolver::new()
            .resolve_endpoint(&params)
            .now_or_never()
        {
            Some(Ok(_)) => Ok(()),
            Some(Err(err)) => Err(err.to_string()),
            None => Err("the SDK's resolver waits".to_owned()),
        }
    };
    // Its error quotes the endpoint, which can hold a password.
    resolves("bucket", "us-east-1").map_err(|_quotes| Refusal::BadEndpoint)?;
    resolves(bucket, &opts.region).map_err(|detail| Refusal::BadName {
        bucket: bucket.to_owned(),
        detail,
    })?;
    Place::of(&BucketIdentity {
        name: bucket.to_owned(),
        region: None,
        endpoint: endpoint.map(str::to_owned),
    })
    .ok_or(Refusal::BadEndpoint)
}

/// The client, and the bucket identity's endpoint label.
fn build_s3_client(
    config: &aws_config::SdkConfig,
    force_path_style: bool,
) -> (Client, Option<String>) {
    let endpoint = s3_endpoint_url(config);
    let mut client = aws_sdk_s3::config::Builder::from(config)
        .force_path_style(force_path_style)
        // Every call retries through `retry::Retrier`, which also adapts
        // parallelism to throttling; SDK retries would hide throttling
        // from it.
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
    if let Some(endpoint) = &endpoint {
        // So that the label is what is used.
        client = client.endpoint_url(endpoint);
    }
    (Client::from_conf(client.build()), endpoint)
}

/// The endpoint that is set for S3, which the client is given, and the bucket's
/// identity; `None` means AWS's own.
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

#[cfg(test)]
mod tests;
