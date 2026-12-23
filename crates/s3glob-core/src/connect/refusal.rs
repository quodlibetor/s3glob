//! Why a bucket doesn't open from the start screen. [`Refusal::of`] is the one
//! decider from the SDK's error to a reason, and `app::status::refusal_words`
//! has the words. ARCHITECTURE.md § The start screen § Connecting, and why it
//! fails.

use std::error::Error;

use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};

use super::Access;
use crate::credential_process::HelperFailed;
use crate::retry::RetryError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The text has no bucket in it. Nothing was sent.
    NothingNamed,
    NoSuchBucket {
        bucket: String,
    },
    /// The bucket is there, and what the glob needs first can't be listed.
    NotAllowed {
        uri: String,
        signed: bool,
    },
    /// Neither the SDK's chain has any, nor this profile, if one was chosen.
    /// It may not even exist.
    NoCredentials {
        profile: Option<String>,
    },
    /// There are some, and they can't be loaded.
    CredentialsFailed {
        detail: String,
    },
    /// As [`Self::CredentialsFailed`], by the profile's `credential_process`,
    /// whose words these are. One that was given up can still be running.
    HelperFailed(HelperFailed),
    Expired,
    Rejected {
        detail: String,
    },
    Unreachable {
        /// As a `Place` has it; `None` is AWS.
        endpoint: Option<String>,
        detail: String,
    },
    WrongRegion,
    BadEndpoint,
    /// The SDK can't make a request for it, whatever store there is.
    BadName {
        bucket: String,
        detail: String,
    },
    /// A picked search was at another store. Both as a `Place` has them.
    OtherEndpoint {
        was: Option<String>,
        now: Option<String>,
    },
    Other {
        bucket: String,
        detail: String,
    },
}

/// What was asked for, for the words.
pub(super) struct Asked<'a> {
    pub(super) bucket: &'a str,
    /// The bucket and what was listed in it.
    pub(super) uri: String,
    pub(super) access: &'a Access,
    /// As a `Place` has it.
    pub(super) endpoint: Option<&'a str>,
}

impl Refusal {
    /// Why this request failed.
    pub(super) fn of<E>(err: &RetryError<E>, asked: &Asked) -> Self
    where
        E: ProvideErrorMetadata + Error + 'static,
    {
        let Asked {
            bucket,
            uri,
            access,
            endpoint,
        } = asked;
        let bucket = (*bucket).to_owned();
        let detail = err.brief();
        let sdk = err.sdk_error();
        if let SdkError::ServiceError(_) = sdk {
            return match sdk.code() {
                Some("NoSuchBucket" | "InvalidBucketName") => Refusal::NoSuchBucket { bucket },
                Some("AccessDenied" | "AllAccessDisabled") => Refusal::NotAllowed {
                    uri: uri.clone(),
                    signed: **access != Access::Unsigned,
                },
                Some("ExpiredToken" | "TokenRefreshRequired") => Refusal::Expired,
                Some("InvalidAccessKeyId" | "SignatureDoesNotMatch" | "InvalidToken") => {
                    Refusal::Rejected { detail }
                }
                Some(
                    "PermanentRedirect"
                    | "AuthorizationHeaderMalformed"
                    | "IllegalLocationConstraintException",
                ) => Refusal::WrongRegion,
                Some(_) | None => Refusal::Other { bucket, detail },
            };
        }
        if let Some(failed) = in_chain::<HelperFailed>(sdk) {
            return Refusal::HelperFailed(failed.clone());
        }
        match in_chain::<CredentialsError>(sdk) {
            Some(CredentialsError::CredentialsNotLoaded(_)) => {
                return Refusal::NoCredentials {
                    profile: access.profile().map(str::to_owned),
                };
            }
            Some(_) => return Refusal::CredentialsFailed { detail },
            None => {}
        }
        let no_answer = match sdk {
            SdkError::TimeoutError(_) | SdkError::ResponseError(_) => true,
            SdkError::DispatchFailure(failure) => failure.is_io() || failure.is_timeout(),
            _ => false,
        };
        if no_answer {
            Refusal::Unreachable {
                endpoint: endpoint.map(str::to_owned),
                detail,
            }
        } else {
            Refusal::Other { bucket, detail }
        }
    }

    /// Whether a program that s3glob started, and gave up, may still be reading
    /// the terminal.
    pub(crate) fn helper_still_runs(&self) -> bool {
        matches!(self, Refusal::HelperFailed(failed) if failed.still_runs())
    }
}

/// The first `T` among `err` and its causes.
fn in_chain<'a, T: Error + 'static>(err: &'a (dyn Error + 'static)) -> Option<&'a T> {
    let mut cause = Some(err);
    while let Some(err) = cause {
        if let Some(found) = err.downcast_ref() {
            return Some(found);
        }
        cause = err.source();
    }
    None
}
