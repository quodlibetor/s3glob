//! Why a bucket doesn't open from the start screen. [`Refusal::of`] is the one
//! decider from the SDK's error to a reason, and `app::status::refusal_words`
//! has the words. ARCHITECTURE.md § The start screen § Connecting, and why it
//! fails.

use std::error::Error;

use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};

use super::Access;
use super::region::{Asked, BadRegion};
use super::sso::SsoLogin;
use crate::credential_process::HelperFailed;
use crate::query_log::Place;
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
        sso: SsoLogin,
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
        /// Whether the bucket's name was put in that endpoint's host name, which
        /// may then have no address.
        bucket_in_host: bool,
        detail: String,
    },
    /// The bucket is in one that S3 doesn't name.
    WrongRegion,
    BadEndpoint(BadEndpoint),
    /// Nothing was sent, S3's or STS's.
    BadRegion {
        asked: Asked,
        why: BadRegion,
    },
    /// It has more than one character.
    BadDelimiter,
    /// The SDK can't make a request for it, whatever store there is.
    BadName {
        bucket: String,
        detail: String,
    },
    /// The bucket is to go in the path, and with this name the SDK would ask
    /// another host than the endpoint's. Nothing was sent.
    NotInPath {
        bucket: String,
    },
    /// A picked search was at another store than the one that is asked now,
    /// `None` being AWS.
    OtherEndpoint {
        was: Place,
        now: Option<String>,
    },
    Other {
        bucket: String,
        detail: String,
    },
}

/// A [`Refusal`], and the region that was asked first, if a request was made:
/// another one could be what helps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refused {
    pub(crate) why: Refusal,
    pub(crate) asked: Option<Asked>,
}

/// Before anything was sent.
impl From<Refusal> for Refused {
    fn from(why: Refusal) -> Self {
        Refused { why, asked: None }
    }
}

/// Whose the endpoint is that can't be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BadEndpoint {
    /// The person's own, in the field.
    Typed,
    /// The environment's or the profile's.
    Set,
    /// Either, and only since FIPS endpoints are asked for.
    Fips,
}

/// The control that a refusal leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Remedy {
    SignIn,
    Endpoint,
    Region,
    BucketIn,
    Delimiter,
    /// The endpoint, with this place's put in it.
    UsePlace(Place),
}

/// What was asked for, for the words.
pub(super) struct Request<'a> {
    pub(super) bucket: &'a str,
    /// The bucket and what was listed in it.
    pub(super) uri: String,
    pub(super) access: &'a Access,
    pub(super) sso: &'a SsoLogin,
    /// As a `Place` has it.
    pub(super) endpoint: Option<&'a str>,
    /// As [`Refusal::Unreachable`] has it.
    pub(super) bucket_in_host: bool,
}

impl Refusal {
    /// Why this request failed.
    pub(super) fn of<E>(err: &RetryError<E>, request: &Request) -> Self
    where
        E: ProvideErrorMetadata + Error + 'static,
    {
        let Request {
            bucket,
            uri,
            access,
            sso,
            endpoint,
            bucket_in_host,
        } = request;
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
            Some(_) => {
                let sso = (*sso).clone();
                return Refusal::CredentialsFailed { detail, sso };
            }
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
                bucket_in_host: *bucket_in_host,
                detail,
            }
        } else {
            Refusal::Other { bucket, detail }
        }
    }

    /// Which control can help, and so where the person is led: the one decider.
    /// It is no other sign-in unless they `may_choose`.
    pub(crate) fn remedy(&self, may_choose: bool) -> Option<Remedy> {
        let sign_in = may_choose.then_some(Remedy::SignIn);
        match self {
            Refusal::NotAllowed { uri: _, signed: _ }
            | Refusal::NoCredentials { profile: _ }
            | Refusal::CredentialsFailed { detail: _, sso: _ }
            | Refusal::Expired
            | Refusal::Rejected { detail: _ } => sign_in,
            Refusal::Unreachable {
                endpoint: _,
                bucket_in_host,
                detail: _,
            } => bucket_in_host.then_some(Remedy::BucketIn),
            Refusal::NotInPath { bucket: _ } => Some(Remedy::BucketIn),
            Refusal::WrongRegion | Refusal::BadRegion { asked: _, why: _ } => Some(Remedy::Region),
            Refusal::BadEndpoint(_) => Some(Remedy::Endpoint),
            Refusal::BadDelimiter => Some(Remedy::Delimiter),
            Refusal::OtherEndpoint { was, now: _ } => Some(Remedy::UsePlace(was.clone())),
            Refusal::NothingNamed
            | Refusal::NoSuchBucket { bucket: _ }
            | Refusal::HelperFailed(_)
            | Refusal::BadName {
                bucket: _,
                detail: _,
            }
            | Refusal::Other {
                bucket: _,
                detail: _,
            } => None,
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
