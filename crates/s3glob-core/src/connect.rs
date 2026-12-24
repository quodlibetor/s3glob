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
use aws_sdk_s3::config::endpoint::{DefaultResolver, Params, ParamsBuilder, ResolveEndpoint as _};
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use aws_sdk_s3::operation::head_bucket::HeadBucketError;
use aws_types::os_shim_internal::{Env, Fs};
use futures_util::FutureExt as _;
use tracing::debug;
use url::Url;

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
use crate::settings::{Endpoint, PLAIN_REGION, Settings};
use crate::{bucket, credential_process, open_files, platform_tls, retry};
use refusal::Asked;
pub(crate) use refusal::{BadEndpoint, Refusal, Remedy};

mod refusal;

/// What an app starts from: a bucket that answered, or that refused and named
/// its region, and the glob and options it was asked for with. The one way to a
/// [`Config`], and so to a driver.
pub struct Connected {
    bucket: bucket::Bucket,
    arg: PatternArg,
    /// How the bucket was asked.
    access: Access,
    /// Where it was, as it was said.
    endpoint: Endpoint,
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
        endpoint: Endpoint,
        opts: GlobalOpts,
        log: Option<PathBuf>,
    ) -> Self {
        Connected {
            bucket,
            arg,
            access,
            endpoint,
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
            endpoint,
            opts,
            log,
        } = self;
        Config {
            settings: opts.settings(endpoint),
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
    let access = Access::of(&opts);
    // The command line has no other way to say it.
    let endpoint = Endpoint::AsSet;
    Ok(Connected::new(bucket, arg, access, endpoint, opts, log))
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
    let client = match platform_tls_enabled() {
        true => open_files::Client::Ours,
        false => open_files::Client::Sdks,
    };
    Ok(retry::Retrier::new(
        open_files::requests_at_once(opts.max_parallelism, client),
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

/// The names of the profiles of `~/.aws`, in no order. None if it can't be read.
pub(crate) async fn profile_names() -> Vec<String> {
    let profiles = load_profiles(None).await;
    let names = profiles.iter().flat_map(ProfileSet::profiles);
    names.map(str::to_owned).collect()
}

/// What the sign-in control offers, in order, `present` among it: the usual
/// credentials, the profiles in alphabetical order without regard to case, and
/// none. The profile that the usual ones are, `usual`, is one choice, by
/// whichever name it was taken. `present` counts among the profiles too when it
/// is one that `~/.aws` doesn't have, as a picked search can bring.
pub(crate) fn access_choices(
    usual: Option<&str>,
    names: &[String],
    present: &Access,
    unsigned_only: bool,
) -> Vec<Access> {
    if unsigned_only {
        return vec![Access::Unsigned];
    }
    let first = match present {
        Access::Profile(name) if Some(name.as_str()) == usual => present.clone(),
        Access::Profile(_) | Access::Usual | Access::Unsigned => Access::Usual,
    };
    let names = names.iter().map(String::as_str).chain(present.profile());
    let mut names: Vec<&str> = names.filter(|name| Some(*name) != usual).collect();
    names.sort_by_cached_key(|name| (name.to_lowercase(), *name));
    names.dedup();
    let profiles = names
        .into_iter()
        .map(|name| Access::Profile(name.to_owned()));
    let choices = std::iter::once(first).chain(profiles);
    choices.chain([Access::Unsigned]).collect()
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
    // The command line has no other way to say it.
    let build =
        |config: &SdkConfig| build_s3_client(config, &Endpoint::AsSet, opts.force_path_style);
    let (client, endpoint) = build(&config);

    let bucket_region = match head(&client, bucket, retrier).await {
        Ok(()) => return Ok((client, endpoint)),
        Err(err) => region_of(&err)
            .ok_or_else(|| anyhow!(err).context("failed to extract bucket region"))?,
    };
    let config = in_region(config, bucket_region);
    Ok(build(&config))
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
    /// What the fields say, which counts over the options.
    pub(crate) settings: Settings,
    /// Where the log says that a picked search was. It is only compared.
    pub(crate) was_at: Option<Place>,
}

/// The most that the start screen retries a request: a person is there to try
/// again.
const START_RETRIES: u32 = 3;

/// How long the start screen goes on retrying a request that gets no answer. It
/// is less than [`ANSWER_LIMIT`], so a server that says nothing is waited for
/// once and not [`START_RETRIES`] times more. A shorter limit for each attempt
/// would refuse a bucket whose first page is slow, which the argument opens. An
/// attempt loads the credentials too, so after a `credential_process` that takes
/// this long the first request isn't retried.
const START_PATIENCE: Duration = Duration::from_secs(30);

/// How long a request to S3 may take up to the head of its answer: what the AWS
/// CLI allows. S3 can be slow to begin on a prefix with many deleted versions.
/// Only [`platform_tls`]'s client has it: the SDK's own speaks h2, with no
/// supported way to say otherwise, and so would count the wait for a stream.
const ANSWER_LIMIT: Duration = Duration::from_secs(60);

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
        settings,
        was_at,
    } = wanted;
    let opts = opts.with(&settings);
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
    let build =
        |config: &SdkConfig| build_s3_client(config, &settings.endpoint, opts.force_path_style);
    let (client, endpoint) = build(&config);
    let Resolved {
        place,
        bucket_in_host,
    } = resolved(&settings, &config, endpoint.as_deref(), &arg.bucket)?;
    if let Some(was_at) = was_at
        && was_at.endpoint() != place.endpoint()
    {
        return Err(Refusal::OtherEndpoint {
            was: was_at,
            now: place.endpoint().map(str::to_owned),
        });
    }
    if helper == Helper::Yes {
        before_helper.await;
    }

    let few = retrier.with_retries_at_most(START_RETRIES, START_PATIENCE);
    let bucket_of = |client, endpoint, retrier: &retry::Retrier| {
        bucket::Bucket::new(client, retrier.clone(), arg.bucket.clone(), endpoint)
            .with_page_size(opts.page_size)
    };
    let Err(refused) = head(&client, &arg.bucket, &few).await else {
        let bucket = bucket_of(client, endpoint, &retrier);
        let endpoint = settings.endpoint;
        return Ok(Connected::new(bucket, arg, access, endpoint, opts, log));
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
        bucket_in_host,
    };
    if !refused.was_refused() {
        return Err(Refusal::of(&refused, &asked));
    }
    let (client, endpoint) = match region_of(&refused) {
        Some(region) => build(&in_region(config, region)),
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
    let endpoint = settings.endpoint;
    Ok(Connected::new(bucket, arg, access, endpoint, opts, log))
}

/// Where a request for a bucket goes.
struct Resolved {
    place: Place,
    /// Whether the bucket's name is part of a host name that isn't AWS's.
    bucket_in_host: bool,
}

/// Where `bucket` is, once the SDK's own resolver has taken the endpoint, the
/// region and the name. Each is asked about with the others plain, so that only
/// it can be at fault. An endpoint that passes has a host, and so a place.
fn resolved(
    settings: &Settings,
    config: &SdkConfig,
    endpoint: Option<&str>,
    bucket: &str,
) -> Result<Resolved, Refusal> {
    let fips = config.use_fips().unwrap_or(false);
    let dual_stack = config.use_dual_stack().unwrap_or(false);
    let resolves = |params: ParamsBuilder| -> Result<String, String> {
        let params = params.build().map_err(|err| err.to_string())?;
        match DefaultResolver::new()
            .resolve_endpoint(&params)
            .now_or_never()
        {
            Some(Ok(found)) => Ok(found.url().to_owned()),
            Some(Err(err)) => Err(err.to_string()),
            None => Err("the SDK's resolver waits".to_owned()),
        }
    };
    let asked = |bucket: &str, region: &str| {
        Params::builder()
            .bucket(bucket)
            .region(region)
            .force_path_style(settings.path_style)
            .use_fips(fips)
            .use_dual_stack(dual_stack)
            .set_endpoint(endpoint.map(str::to_owned))
    };
    let bad_endpoint = || {
        Refusal::BadEndpoint(match &settings.endpoint {
            _ if fips && endpoint.is_some() => BadEndpoint::Fips,
            Endpoint::Typed(_) => BadEndpoint::Typed,
            Endpoint::AsSet | Endpoint::Aws => BadEndpoint::Set,
        })
    };
    // Its error quotes the endpoint, which can hold a password.
    resolves(asked(PLAIN_BUCKET, PLAIN_REGION)).map_err(|_quotes| bad_endpoint())?;
    // With the bucket in the path the SDK takes a region with a dot in it, and
    // so another host.
    let of_region = Params::builder().bucket(PLAIN_BUCKET);
    resolves(of_region.region(&settings.region)).map_err(|_detail| Refusal::BadRegion {
        region: settings.region.clone(),
    })?;
    let url = resolves(asked(bucket, &settings.region)).map_err(|detail| Refusal::BadName {
        bucket: bucket.to_owned(),
        detail,
    })?;
    let place = Place::of(&BucketIdentity {
        name: bucket.to_owned(),
        region: None,
        endpoint: endpoint.map(str::to_owned),
    });
    let place = place.ok_or_else(bad_endpoint)?;
    if let Some(endpoint) = endpoint
        && settings.path_style
        && !is_in_path(&url, endpoint)
    {
        return Err(Refusal::NotInPath {
            bucket: bucket.to_owned(),
        });
    }
    let host = |url: &str| Some(Url::parse(url).ok()?.host_str()?.to_owned());
    Ok(Resolved {
        place,
        bucket_in_host: endpoint.is_some_and(|endpoint| host(endpoint) != host(&url)),
    })
}

/// Whether `url`, which the SDK gave for a bucket at `endpoint`, is that very
/// server with the bucket after the endpoint's own path. For some names the SDK
/// takes no notice of the path style: it puts them before the host, or leaves the
/// endpoint for one of AWS's. Which names those are is the SDK's to say.
fn is_in_path(url: &str, endpoint: &str) -> bool {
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

/// A name that every store could have.
const PLAIN_BUCKET: &str = "bucket";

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

#[cfg(test)]
mod tests;
