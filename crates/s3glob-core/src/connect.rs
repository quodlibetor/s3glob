//! From the global options to the one bucket a run lists: the S3 client, its
//! region, and the retries every request goes through; and what an app starts
//! from once that bucket has answered.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use aws_sdk_s3::Client;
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
pub(crate) use buckets::{Buckets, WantedBuckets, buckets};
use load::{load, platform_tls_enabled};
use prepared::prepared;
pub(crate) use refusal::{BadEndpoint, Refusal, Refused, Remedy, Tried};
use refusal::{Request, What};
pub use region::Profiles;
pub(crate) use region::{
    AWS_DEFAULT_REGION, AWS_REGION, Asked, BadRegion, RegionFrom, Variables, found_region,
};
pub(crate) use sso::SsoLogin;

mod buckets;
mod load;
mod prepared;
mod refusal;
mod region;
mod resolve;
mod sso;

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
    /// The region that was asked first.
    asked: Asked,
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
        asked: Asked,
        opts: GlobalOpts,
        log: Option<PathBuf>,
    ) -> Self {
        Connected {
            bucket,
            arg,
            access,
            endpoint,
            asked,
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
            asked,
            opts,
            log,
        } = self;
        Config {
            settings: opts.settings(endpoint),
            asked,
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
            decode: None,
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
    let (bucket, asked) = open(&opts, &arg.bucket, retrier).await?;
    let access = Access::of(&opts);
    // The command line has no other way to say it.
    let endpoint = Endpoint::AsSet;
    Ok(Connected::new(
        bucket, arg, access, endpoint, asked, opts, log,
    ))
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
    let (bucket, _asked) = open(opts, bucket, retrier).await?;
    Ok(bucket)
}

/// As [`credential_process::usual_profile`], of this process.
pub(crate) fn usual_profile() -> Option<String> {
    credential_process::usual_profile(&Env::real())
}

/// The regions that this process's environment says.
pub(crate) fn variables() -> Variables {
    Variables::of(&Env::real())
}

/// The profiles of `~/.aws`. None if it can't be read.
pub(crate) async fn profiles() -> Profiles {
    let set = load::load_profiles(None).await;
    set.as_ref().map(Profiles::of).unwrap_or_default()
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

/// The bucket, in the region that it is in, by the options alone; and the region
/// that was asked first.
async fn open(
    opts: &GlobalOpts,
    bucket: &str,
    retrier: &retry::Retrier,
) -> Result<(bucket::Bucket, Asked)> {
    // The command line has no other way to say it.
    let said = Endpoint::AsSet;
    let settings = opts.settings(said.clone());
    let loaded = load(&settings.region, None, &Access::of(opts)).await?;
    let retrier = loaded.retrier(retrier);
    let (mut client, mut endpoint) = loaded.client(&said, opts.force_path_style);
    if let Err(err) = head(&client, bucket, &retrier).await {
        let named = region_of(&err)
            .and_then(|region| loaded.client_in(region, &said, opts.force_path_style));
        (client, endpoint) = named.ok_or_else(|| {
            let mut words = "failed to find the bucket's region".to_owned();
            if let Some(asked_in) = loaded.asked().asked_in() {
                words += &format!(", {asked_in}");
            }
            anyhow!(err).context(words)
        })?;
    }
    let opened = bucket::Bucket::new(client, retrier, bucket.to_owned(), endpoint);
    Ok((
        opened.with_page_size(opts.page_size),
        loaded.asked().clone(),
    ))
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
fn region_of(err: &RetryError<HeadBucketError>) -> Option<&str> {
    let answer = err.sdk_error().raw_response()?;
    answer.headers().get("x-amz-bucket-region")
}

/// What the start screen connects to.
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(crate) struct Wanted {
    pub(crate) arg: PatternArg,
    pub(crate) access: Access,
    /// What the fields say, which counts over the options.
    pub(crate) settings: Settings,
    pub(crate) was_at: Option<WasAt>,
    /// The region that the same row ran in or was listed in, while it counts: it
    /// is asked if the settings say none.
    pub(crate) ran_in: Option<Asked>,
}

/// Where the row that was picked was. It is only compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WasAt {
    /// A search, by the log.
    Search(Place),
    /// One of the account's buckets: the endpoint that listed them, as a
    /// [`Place`] has it. `None` is AWS.
    Buckets(Option<String>),
}

impl WasAt {
    /// As a [`Place`] has it; `None` is AWS.
    pub(crate) fn endpoint(&self) -> Option<&str> {
        match self {
            WasAt::Search(place) => place.endpoint(),
            WasAt::Buckets(endpoint) => endpoint.as_deref(),
        }
    }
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
) -> Result<Connected, Refused> {
    let Wanted {
        arg,
        access,
        settings,
        was_at,
        ran_in,
    } = wanted;
    let opts = opts.with(&settings);
    let tried = Tried::Bucket(arg.bucket.clone());
    let may_open = prepared(&settings, ran_in.as_ref(), &access)
        .await
        .and_then(|prepared| prepared.may_open(&arg.bucket, was_at.as_ref()))
        .map_err(|why| Refused::before(tried.clone(), why))?;
    let passed = may_open.pass(before_helper).await;
    let (client, endpoint) = passed.client();
    let refused_for = |why| Refused {
        why,
        tried: tried.clone(),
        asked: Some(Box::new(passed.asked().clone())),
    };

    let retrier = passed.retrier(&retrier);
    let few = retrier.with_retries_at_most(START_RETRIES, START_PATIENCE);
    let bucket_of = |client, endpoint, retrier: &retry::Retrier| {
        bucket::Bucket::new(client, retrier.clone(), arg.bucket.clone(), endpoint)
            .with_page_size(opts.page_size)
    };
    let Err(refused) = head(&client, &arg.bucket, &few).await else {
        let bucket = bucket_of(client, endpoint, &retrier);
        let (endpoint, asked) = (settings.endpoint, passed.asked().clone());
        return Ok(Connected::new(
            bucket, arg, access, endpoint, asked, opts, log,
        ));
    };
    debug!("the bucket was refused: {refused}");
    // An answer to a `HEAD` has no code, so what it says can't be told.
    let matcher = arg.glob.as_deref().map(|g| opts.glob_options().matcher(g));
    let lead = match &matcher {
        Some(Ok(matcher)) => matcher.literal_lead().as_str(),
        Some(Err(_)) | None => "",
    };
    let request = Request {
        what: What::Bucket {
            name: &arg.bucket,
            uri: format!("s3://{}/{lead}", arg.bucket),
            in_host: passed.bucket_in_host(),
        },
        access: &access,
        sso: passed.sso(),
        endpoint: passed.origin(),
    };
    if !refused.was_refused() {
        return Err(refused_for(Refusal::of(&refused, &request)));
    }
    let named = region_of(&refused).and_then(|region| passed.client_in(region));
    let (client, endpoint) = named.unwrap_or((client, endpoint));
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
            PageError::List(err) => Refusal::of(err, &request),
            PageError::Head(err) => Refusal::of(err, &request),
            PageError::Fake(detail) => Refusal::Other {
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
            return Err(refused_for(refusal));
        }
    }
    let bucket = bucket_of(client, endpoint, &retrier);
    let (endpoint, asked) = (settings.endpoint, passed.asked().clone());
    Ok(Connected::new(
        bucket, arg, access, endpoint, asked, opts, log,
    ))
}

#[cfg(test)]
mod tests;
