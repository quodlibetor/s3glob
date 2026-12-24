//! What becomes of credentials that can't be renewed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use assert2::check;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials, future};
use aws_credential_types::{Credentials, StaticStabilityEligible};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::error::DisplayErrorContext;

use super::super::load::behaviour;

/// Gives a role's credentials, which are about to end, and then fails twice.
#[derive(Debug, Default)]
struct Issuer {
    asked: AtomicUsize,
}

impl ProvideCredentials for Issuer {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let nth = self.asked.fetch_add(1, Ordering::Relaxed);
        future::ProvideCredentials::ready(match nth {
            1 | 2 => Err(CredentialsError::provider_error("the issuer is down")),
            _ => {
                let end = SystemTime::now() + Duration::from_secs(2);
                let mut role = Credentials::new("A", "s", None, Some(end), "role");
                // As the SDK marks a role's, an SSO login's and a machine's.
                role.set_property(StaticStabilityEligible::default());
                Ok(role)
            }
        })
    }
}

/// Each request asks the issuer again, so the first after it is back succeeds,
/// and those before it fail with the reason.
#[tokio::test]
async fn credentials_that_can_not_be_renewed_are_asked_for_by_each_request() {
    let config = aws_config::defaults(behaviour())
        .region(Region::new("us-east-1"))
        // Requests with credentials fail to connect.
        .endpoint_url("http://127.0.0.1:9")
        .credentials_provider(Issuer::default())
        .retry_config(RetryConfig::disabled())
        .load()
        .await;
    let client = Client::new(&config);
    let mut down = Vec::new();
    for _ in 0..4 {
        let err = client.head_bucket().bucket("b").send().await.unwrap_err();
        down.push(
            DisplayErrorContext(err)
                .to_string()
                .contains("the issuer is down"),
        );
    }
    check!(down == [false, true, true, false]);
}
