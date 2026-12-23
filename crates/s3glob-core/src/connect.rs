//! From the global options to the one bucket a run lists: the S3 client, its
//! region, and the retries every request goes through; and what an app starts
//! from once that bucket has answered.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use aws_config::ConfigLoader;
use aws_config::meta::region::RegionProviderChain;
use aws_sdk_s3::{Client, config::BehaviorVersion, config::Region};

use crate::app::driver::Config;
use crate::app::line_edit::Keymap;
use crate::cache::Cache;
use crate::options::{GlobalOpts, PatternArg};
use crate::session::Clock;
use crate::{bucket, credential_process, platform_tls, retry};

/// What an app starts from: a bucket that answered, or that refused and named
/// its region, and the glob and options it was asked for with. The one way to a
/// [`Config`], and so to a driver.
pub struct Connected {
    bucket: bucket::Bucket,
    arg: PatternArg,
    opts: GlobalOpts,
    /// The query log, if the app keeps one.
    log: Option<PathBuf>,
}

impl Connected {
    /// Calling this says that the bucket answered.
    pub(crate) fn new(
        bucket: bucket::Bucket,
        arg: PatternArg,
        opts: GlobalOpts,
        log: Option<PathBuf>,
    ) -> Self {
        Connected {
            bucket,
            arg,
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
            access: Access::of(&opts),
            log,
            keymap,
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
    Ok(Connected::new(bucket, arg, opts, log))
}

/// Which credentials requests are signed with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    /// The SDK's own chain: the environment, the profile, and on.
    Usual,
    /// None: a public bucket.
    Unsigned,
}

impl Access {
    fn of(opts: &GlobalOpts) -> Self {
        if opts.no_sign_request {
            Access::Unsigned
        } else {
            Access::Usual
        }
    }

    fn give(self, config: ConfigLoader) -> ConfigLoader {
        match self {
            Access::Usual => config,
            Access::Unsigned => config.no_credentials(),
        }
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
    bucket: &String,
    retrier: &retry::Retrier,
) -> Result<bucket::Bucket> {
    let (client, endpoint) = create_s3_client(opts, bucket, retrier).await?;
    Ok(
        bucket::Bucket::new(client, retrier.clone(), bucket.clone(), endpoint)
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

/// Create a new S3 client with region auto-detection
///
/// Also returns the bucket identity's endpoint label (see
/// [`s3_endpoint_url`]).
async fn create_s3_client(
    opts: &GlobalOpts,
    bucket: &String,
    retrier: &retry::Retrier,
) -> Result<(Client, Option<String>)> {
    let access = Access::of(opts);
    let region = RegionProviderChain::first_try(Region::new(opts.region.clone()));
    let mut config = access.give(aws_config::defaults(BehaviorVersion::latest()).region(region));
    if platform_tls_enabled() {
        config = config.http_client(platform_tls::build());
    }
    let config = credential_process::guard(config.load().await).await;
    let (client, endpoint) = build_s3_client(&config, opts.force_path_style);

    let res = retrier
        .send(|| client.head_bucket().bucket(bucket).send())
        .await;

    let bucket_region = match res {
        Ok(_) => return Ok((client, endpoint)),
        Err(err) => err
            .sdk_error()
            .raw_response()
            .and_then(|res| res.headers().get("x-amz-bucket-region"))
            .map(str::to_owned)
            .ok_or_else(|| anyhow!(err).context("failed to extract bucket region"))?,
    };

    // The same credentials, so that a `credential_process`, which may ask the
    // person for something, runs once.
    let config = config
        .into_builder()
        .region(Region::new(bucket_region))
        .build();
    Ok(build_s3_client(&config, opts.force_path_style))
}

/// The client, and the bucket identity's endpoint label.
fn build_s3_client(
    config: &aws_config::SdkConfig,
    force_path_style: bool,
) -> (Client, Option<String>) {
    let endpoint = s3_endpoint_url(config);
    let client = Client::from_conf(
        aws_sdk_s3::config::Builder::from(config)
            .force_path_style(force_path_style)
            // Every call retries through `retry::Retrier`, which also adapts
            // parallelism to throttling; SDK retries would hide throttling
            // from it.
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build(),
    );
    (client, endpoint)
}

/// A best-effort label for the endpoint the S3 client uses, for the
/// bucket's identity; `None` means AWS's own.
///
/// The client resolves its endpoint itself; this repeats the precedence the
/// SDK's S3 config builder applies to `config` when this was written (an
/// endpoint set in code, then the S3-specific setting, `AWS_ENDPOINT_URL_S3`
/// or the profile's `s3` section, then the general `AWS_ENDPOINT_URL` /
/// `endpoint_url`). If the SDK grows another source, the label can differ
/// from what the client uses.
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
mod tests {
    use clap::Parser as _;

    use super::*;
    use crate::download::fake::FakeS3;
    use crate::listing::PageSource as _;
    use crate::options::{GuiOpts, split_pattern};
    use crate::run_control::ErrorPolicy;
    use crate::session::WallClock;

    #[test]
    fn an_app_starts_with_what_was_asked_for() {
        let connected = |more: &[&str]| {
            let args = ["s3glob-gui", "s3://bkt/a/*"].iter().chain(more);
            let GuiOpts { pattern, global } = GuiOpts::parse_from(args);
            let arg = split_pattern(&pattern.unwrap()).unwrap();
            let log = Some(PathBuf::from("a-log"));
            Connected::new(FakeS3::default().bucket(), arg, global, log)
                .into_config(Arc::new(WallClock), Keymap::Mac)
        };
        let Config {
            cache,
            bucket,
            objects,
            max_parallelism,
            glob,
            glob_options,
            error_policy,
            access,
            log,
            keymap,
        } = connected(&["--max-parallelism=7", "--delimiter=:", "--fail-fast"]);
        assert_eq!((bucket.as_str(), glob.as_str()), ("bkt", "a/*"));
        assert_eq!(cache.identity(), objects.identity());
        assert_eq!((max_parallelism, glob_options.delimiter), (7, ':'));
        assert_eq!(error_policy, ErrorPolicy::FailFast);
        assert_eq!(access, Access::Usual);
        assert_eq!(log, Some(PathBuf::from("a-log")));
        assert_eq!(keymap, Keymap::Mac);
        assert_eq!(connected(&["--no-sign-request"]).access, Access::Unsigned);
    }
}
