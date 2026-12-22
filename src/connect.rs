//! From the global options to the one bucket a run lists: the S3 client, its
//! region, and the retries every request goes through.

use std::time::Duration;

use anyhow::{Result, anyhow};
use aws_config::meta::region::RegionProviderChain;
use aws_sdk_s3::{Client, config::BehaviorVersion, config::Region};

use crate::options::GlobalOpts;
use crate::{bucket, platform_tls, retry};

pub(crate) fn new_retrier(opts: &GlobalOpts) -> Result<retry::Retrier> {
    let max_backoff = Duration::try_from_secs_f64(opts.max_backoff)
        .map_err(|e| anyhow!("invalid --max-backoff {}: {e}", opts.max_backoff))?;
    Ok(retry::Retrier::new(
        opts.max_parallelism,
        opts.max_retries,
        max_backoff,
    ))
}

/// The bucket every request goes through, after checking it exists.
pub(crate) async fn connect_bucket(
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
    let region = RegionProviderChain::first_try(Region::new(opts.region.clone()));
    let mut config = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if opts.no_sign_request {
        config = config.no_credentials();
    }
    if platform_tls_enabled() {
        config = config.http_client(platform_tls::build());
    }
    let config = config.load().await;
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

    let region = Region::new(bucket_region);

    let mut config = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if opts.no_sign_request {
        config = config.no_credentials();
    }
    if platform_tls_enabled() {
        config = config.http_client(platform_tls::build());
    }
    let config = config.load().await;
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
