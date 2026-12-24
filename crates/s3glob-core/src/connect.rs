//! From the global options to the one bucket a run lists: the S3 client, its
//! region, and the retries every request goes through; and what an app starts
//! from once that bucket has answered.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use aws_config::profile::ProfileSet;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::operation::head_bucket::HeadBucketError;
use aws_types::os_shim_internal::Env;
use tracing::debug;

use crate::app::driver::Config;
use crate::app::line_edit::Keymap;
use crate::app::sheet::SheetSettings;
use crate::cache::Cache;
use crate::listing::{PageError, PageRequest, PageSource as _};
use crate::options::{GlobalOpts, PatternArg};
use crate::query_log::Place;
use crate::retry::RetryError;
use crate::session::Clock;
use crate::settings::{Endpoint, Settings};
use crate::{bucket, credential_process, open_files, retry};
use load::{load, platform_tls_enabled};
use prepared::prepared;
use refusal::Asked;
pub(crate) use refusal::{BadEndpoint, Refusal, Remedy};

mod load;
mod prepared;
mod refusal;
mod resolve;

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

/// As [`credential_process::usual_profile`], of this process.
pub(crate) fn usual_profile() -> Option<String> {
    credential_process::usual_profile(&Env::real())
}

/// The names of the profiles of `~/.aws`, in no order. None if it can't be read.
pub(crate) async fn profile_names() -> Vec<String> {
    let profiles = load::load_profiles(None).await;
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
/// [`load::Loaded::client`]).
async fn create_s3_client(
    opts: &GlobalOpts,
    bucket: &str,
    retrier: &retry::Retrier,
) -> Result<(Client, Option<String>)> {
    let loaded = load(&opts.region, &Access::of(opts)).await?;
    // The command line has no other way to say it.
    let said = Endpoint::AsSet;
    let (client, endpoint) = loaded.client(&said, opts.force_path_style);

    let bucket_region = match head(&client, bucket, retrier).await {
        Ok(()) => return Ok((client, endpoint)),
        Err(err) => region_of(&err)
            .ok_or_else(|| anyhow!(err).context("failed to extract bucket region"))?,
    };
    Ok(loaded.client_in(bucket_region, &said, opts.force_path_style))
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
/// is less than [`load::ANSWER_LIMIT`], so a server that says nothing is waited for
/// once and not [`START_RETRIES`] times more. A shorter limit for each attempt
/// would refuse a bucket whose first page is slow, which the argument opens. An
/// attempt loads the credentials too, so after a `credential_process` that takes
/// this long the first request isn't retried.
const START_PATIENCE: Duration = Duration::from_secs(30);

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
    let prepared = prepared(&settings, &access).await?;
    let may_open = prepared.may_open(&arg.bucket, was_at.as_ref())?;
    let passed = may_open.pass(before_helper).await;
    let (client, endpoint) = passed.client();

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
        endpoint: passed.origin(),
        bucket_in_host: passed.bucket_in_host(),
    };
    if !refused.was_refused() {
        return Err(Refusal::of(&refused, &asked));
    }
    let (client, endpoint) = match region_of(&refused) {
        Some(region) => passed.client_in(region),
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

#[cfg(test)]
mod tests;
