//! The S3 bucket s3glob works on.
//!
//! [`Bucket`] is the only holder of the S3 [`Client`] after startup. Its
//! methods route every request through the shared [`Retrier`]; the SDK's
//! own retries are disabled (see `build_s3_client`), so a request sent any
//! other way would get no retries at all. Add new S3 operations here.
//!
//! Listings and heads reach the engine through the [`PageSource`] seam.
//! The functions that turn the SDK's output types into [`S3Object`]s are
//! private to this module, so nothing else can build one from SDK output.

use std::num::NonZeroU16;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::ResponseChecksumValidation;
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sdk_s3::types::Object;
use tracing::warn;

use crate::listing::{BucketIdentity, PageError, PageRequest, PageSource, Position, RawPage};
use crate::object::{RestoreStatus, S3Object};
use crate::retry::{Retrier, RetryError, Slot};

/// S3's default and maximum `max-keys`.
pub(crate) const S3_MAX_KEYS: i32 = 1000;

#[derive(Debug, Clone)]
pub struct Bucket {
    client: Client,
    retrier: Retrier,
    identity: BucketIdentity,
    /// The `max-keys` sent on a listing request that sets none, and the
    /// page size the bucket reports; `None` leaves it to S3 (1000).
    page_size: Option<NonZeroU16>,
}

impl Bucket {
    /// `endpoint` labels the bucket's identity; see `connect::load::s3_endpoint_url`.
    pub(crate) fn new(
        client: Client,
        retrier: Retrier,
        name: String,
        endpoint: Option<String>,
    ) -> Self {
        let region = client.config().region().map(|r| r.as_ref().to_owned());
        Self {
            client,
            retrier,
            identity: BucketIdentity {
                name,
                region,
                endpoint,
            },
            page_size: None,
        }
    }

    /// List `page_size` keys per page wherever a request leaves `max-keys`
    /// unset, and report that as the page size. For tests that need
    /// several pages of a few keys (the hidden `--page-size` flag); the
    /// caller keeps it at most [`S3_MAX_KEYS`].
    pub(crate) fn with_page_size(self, page_size: Option<NonZeroU16>) -> Self {
        Self { page_size, ..self }
    }

    /// `s3://<bucket>/<key>`, for messages.
    pub(crate) fn uri(&self, key: &str) -> String {
        self.identity.uri(key)
    }

    /// Start downloading `key`. The returned [`Slot`] counts against the
    /// concurrency limit; hold it until the body has been read.
    pub(crate) async fn get_object(
        &self,
        key: &str,
    ) -> Result<(GetObjectOutput, Slot), RetryError<GetObjectError>> {
        self.retrier
            .send_holding(|| {
                self.client
                    .get_object()
                    .bucket(&self.identity.name)
                    .key(key)
                    .send()
            })
            .await
    }

    /// Read the start of `key`, at most `most` bytes and at least one, whatever the
    /// server sends. It holds a slot of the concurrency limit until they are read.
    /// Only the request is retried.
    pub(crate) async fn read_start(&self, key: &str, most: usize) -> Result<Start, StartError> {
        let last = most.saturating_sub(1);
        // A checksum of the whole object can't be checked against a part of it.
        let unchecked = aws_sdk_s3::config::Builder::new()
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
        let (output, _slot) = self
            .retrier
            .send_holding(|| {
                self.client
                    .get_object()
                    .bucket(&self.identity.name)
                    .key(key)
                    .range(format!("bytes=0-{last}"))
                    .customize()
                    .config_override(unchecked.clone())
                    .send()
            })
            .await
            .map_err(StartError::Refused)?;
        let size = whole_size(&output);
        let is_part = output.content_range().is_some();
        let modified = output.last_modified;
        let etag = output.e_tag.map(unquote_etag);
        let mut body = output.body;
        let mut bytes = Vec::new();
        let ended = loop {
            // A server that ignores the range sends all of it, and one can send more
            // than it said.
            if bytes.len() > most {
                bytes.truncate(most);
                break false;
            }
            match body.next().await {
                Some(Ok(chunk)) => bytes.extend_from_slice(&chunk),
                // What was asked for is here.
                Some(Err(_)) if bytes.len() == most => break false,
                Some(Err(e)) => return Err(StartError::BrokeOff(e.into())),
                None => break true,
            }
        };
        let read = bytes.len() as u64;
        let asked = most as u64;
        if ended && size.is_some_and(|size| read < size.min(asked)) {
            return Err(StartError::BrokeOff("the answer ended too soon".into()));
        }
        let more = !ended
            || match size {
                Some(size) => size > read,
                // A part that is all that was asked for says nothing of the rest.
                None => is_part && read == asked,
            };
        Ok(Start {
            bytes,
            size: size.or((!more).then_some(read)),
            more,
            modified,
            etag,
        })
    }
}

/// The first bytes of an object, and what the same answer said of all of it.
pub(crate) struct Start {
    pub(crate) bytes: Vec<u8>,
    /// Of the whole object. `None` if the answer didn't say and there was more.
    pub(crate) size: Option<u64>,
    /// The object goes on after `bytes`, or may: the body decides that before the
    /// size, which is only what the server says.
    pub(crate) more: bool,
    pub(crate) modified: Option<DateTime>,
    pub(crate) etag: Option<String>,
}

/// Why [`Bucket::read_start`] read nothing.
#[derive(Debug)]
pub(crate) enum StartError {
    Refused(RetryError<GetObjectError>),
    /// The answer began, and its body didn't come to its end.
    BrokeOff(BoxError),
}

/// The object's size, from an answer of a part of it, which says so in its
/// `Content-Range`, or of all.
fn whole_size(output: &GetObjectOutput) -> Option<u64> {
    match output.content_range() {
        // `bytes 0-9/100`, or `*` for a size it doesn't know.
        Some(range) => range.rsplit_once('/')?.1.parse().ok(),
        None => u64::try_from(output.content_length()?).ok(),
    }
}

impl PageSource for Bucket {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        let PageRequest {
            prefix,
            delimiter,
            max_keys,
            position,
        } = request;
        let (token, start_after) = match position {
            None => (None, None),
            Some(Position::Token(t)) => (Some(t.clone()), None),
            Some(Position::StartAfter(k)) => (None, Some(k.clone())),
        };
        let output = self
            .retrier
            .send(|| {
                self.client
                    .list_objects_v2()
                    .bucket(&self.identity.name)
                    .prefix(prefix)
                    .set_delimiter(delimiter.clone())
                    .set_max_keys(max_keys.or(self.page_size.map(|n| i32::from(n.get()))))
                    .set_continuation_token(token.clone())
                    .set_start_after(start_after.clone())
                    .send()
            })
            .await
            .map_err(PageError::List)?;
        Ok(raw_page(output))
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        let result = self
            .retrier
            .send(|| {
                self.client
                    .head_object()
                    .bucket(&self.identity.name)
                    .key(key)
                    .send()
            })
            .await;
        match result {
            Ok(output) => Ok(Some(head_object(key.to_owned(), output))),
            Err(e)
                if e.sdk_error()
                    .as_service_error()
                    .is_some_and(|e| e.is_not_found()) =>
            {
                Ok(None)
            }
            Err(e) => Err(PageError::Head(e)),
        }
    }

    fn page_size(&self) -> usize {
        match self.page_size {
            Some(n) => usize::from(n.get()),
            // A positive constant, so the cast is exact.
            None => S3_MAX_KEYS as usize,
        }
    }

    fn identity(&self) -> &BucketIdentity {
        &self.identity
    }
}

fn raw_page(output: ListObjectsV2Output) -> RawPage {
    let objects: Vec<S3Object> = output
        .contents
        .unwrap_or_default()
        .into_iter()
        .filter_map(listed_object)
        .collect();
    let common_prefixes: Vec<String> = output
        .common_prefixes
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| p.prefix)
        .collect();
    // Counted from what is kept, not copied from S3's `KeyCount`, so a
    // skipped keyless entry can't make the page look non-empty.
    let key_count = objects.len() + common_prefixes.len();
    RawPage {
        objects,
        common_prefixes,
        key_count,
        is_truncated: output.is_truncated == Some(true),
        next_token: output.next_continuation_token,
    }
}

/// A listed object, or `None` (with a warning) if S3 sent it without a key:
/// such an entry can't be matched, listed or downloaded.
fn listed_object(obj: Object) -> Option<S3Object> {
    let Some(key) = obj.key else {
        warn!("skipping a listed object that has no key");
        return None;
    };
    Some(S3Object {
        key,
        size: obj.size.unwrap_or(0),
        last_modified: obj
            .last_modified
            .unwrap_or_else(|| DateTime::from_millis(0)),
        etag: obj.e_tag.map(unquote_etag),
        storage_class: obj.storage_class.map(|s| s.as_str().to_owned()),
        checksum_algorithms: obj
            .checksum_algorithm
            .filter(|v| !v.is_empty())
            .map(|v| v.into_iter().map(|a| a.as_str().to_owned()).collect()),
        restore_status: obj.restore_status.map(|rs| RestoreStatus {
            in_progress: rs.is_restore_in_progress.unwrap_or(false),
            expiry: rs
                .restore_expiry_date
                .map(|d| d.fmt(DateTimeFormat::DateTime).unwrap_or_default()),
        }),
    })
}

fn head_object(key: String, obj: HeadObjectOutput) -> S3Object {
    S3Object {
        key,
        size: obj.content_length().expect("Content length is present"),
        last_modified: obj.last_modified.unwrap(),
        etag: obj.e_tag.map(unquote_etag),
        storage_class: obj.storage_class.map(|s| s.as_str().to_owned()),
        checksum_algorithms: None,
        restore_status: None,
    }
}

/// S3 returns ETag as a quoted string per the HTTP entity-tag grammar
/// (e.g. `"d41d8cd98f00b204e9800998ecf8427e"`). Strip the syntactic quotes
/// so consumers get the bare hash to compare against.
fn unquote_etag(s: String) -> String {
    s.trim_matches('"').to_owned()
}

/// A listed object built from SDK output, for tests outside this module.
#[cfg(any(test, feature = "test-support"))]
pub fn s3_object_for_test(obj: Object) -> S3Object {
    listed_object(obj).expect("test objects have keys")
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("\"abc123\"", "abc123")]
    #[case("abc123", "abc123")]
    #[case("", "")]
    fn test_unquote_etag(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(unquote_etag(input.to_owned()), expected);
    }

    #[test]
    fn listed_page_skips_an_object_without_a_key() {
        let output = ListObjectsV2Output::builder()
            .contents(Object::builder().key("a").build())
            .contents(Object::builder().build())
            .contents(Object::builder().key("b").build())
            .build();
        let page = raw_page(output);
        let keys: Vec<&str> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, ["a", "b"]);
    }
}
