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
use std::ops::Range;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::ResponseChecksumValidation;
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use aws_sdk_s3::primitives::{ByteStream, DateTime, DateTimeFormat};
use aws_sdk_s3::types::Object;
use bytes::Bytes;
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
        let mut part = self.read_part(key, 0..most.max(1) as u64, None).await?;
        part.fill(most).await?;
        Ok(part.into_start(most))
    }

    /// Ask for the bytes `range` of `key`, which is not empty, and with `etag` only of
    /// that version. The answer can be of others: [`Part::from`] and what it says of
    /// itself tell. It holds a slot of the concurrency limit until it is dropped. Only the
    /// request is retried.
    pub(crate) async fn read_part(
        &self,
        key: &str,
        range: Range<u64>,
        etag: Option<&str>,
    ) -> Result<Part, StartError> {
        // A checksum of the whole object can't be checked against a part of it.
        let unchecked = aws_sdk_s3::config::Builder::new()
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
        let Range { start, end } = range;
        let (output, slot) = self
            .retrier
            .send_holding(|| {
                self.client
                    .get_object()
                    .bucket(&self.identity.name)
                    .key(key)
                    .range(format!("bytes={start}-{}", end.saturating_sub(1)))
                    .set_if_match(etag.map(|etag| format!("\"{etag}\"")))
                    .customize()
                    .config_override(unchecked.clone())
                    .send()
            })
            .await
            .map_err(StartError::Refused)?;
        let size = whole_size(&output);
        let from = first_byte(&output);
        Ok(Part {
            size,
            modified: output.last_modified,
            is_part: output.content_range().is_some(),
            etag: output.e_tag.map(unquote_etag),
            from,
            expects: size.map(|size| size.min(end).saturating_sub(from.unwrap_or(0))),
            held: Vec::new(),
            read: 0,
            ended: false,
            body: output.body,
            slot,
        })
    }
}

/// An answer of a part of an object, or of all of it, whose body is still to be read.
pub(crate) struct Part {
    /// Of the whole object. `None` if the answer doesn't say.
    pub(crate) size: Option<u64>,
    pub(crate) modified: Option<DateTime>,
    pub(crate) etag: Option<String>,
    /// The place in the object of its first byte. `None` if it says nothing that can
    /// be read.
    pub(crate) from: Option<u64>,
    /// It says that it is a part.
    is_part: bool,
    /// How many bytes it has at the least, unless it breaks off.
    expects: Option<u64>,
    /// Read, and not taken yet.
    held: Vec<u8>,
    /// The bytes that have come.
    read: u64,
    /// The body has come to its end.
    ended: bool,
    body: ByteStream,
    slot: Slot,
}

impl Part {
    /// Read on until more than `most` bytes are held, or the body ends.
    pub(crate) async fn fill(&mut self, most: usize) -> Result<(), StartError> {
        // A server that ignores the range sends all of it, and one can send more
        // than it said.
        while self.held.len() <= most {
            match self.receive().await {
                Some(Ok(chunk)) => self.held.extend_from_slice(&chunk),
                // What was asked for is here.
                Some(Err(_)) if self.held.len() == most => break,
                Some(Err(e)) => return Err(e),
                None => break,
            }
        }
        Ok(())
    }

    /// What is held.
    pub(crate) fn held(&self) -> &[u8] {
        &self.held
    }

    /// The next bytes, those that are held first.
    pub(crate) async fn next(&mut self) -> Option<Result<Bytes, StartError>> {
        if self.held.is_empty() {
            self.receive().await
        } else {
            Some(Ok(std::mem::take(&mut self.held).into()))
        }
    }

    async fn receive(&mut self) -> Option<Result<Bytes, StartError>> {
        if self.ended {
            return None;
        }
        match self.body.next().await {
            Some(Ok(chunk)) => {
                self.slot.heard();
                self.read += chunk.len() as u64;
                Some(Ok(chunk))
            }
            Some(Err(e)) => Some(Err(StartError::BrokeOff(e.into()))),
            None if self.expects.is_some_and(|expects| self.read < expects) => Some(Err(
                StartError::BrokeOff("the answer ended too soon".into()),
            )),
            None => {
                self.ended = true;
                None
            }
        }
    }

    /// The first `most` bytes at the most, of what [`Self::fill`] with as many holds.
    pub(crate) fn into_start(self, most: usize) -> Start {
        let Part {
            size,
            modified,
            etag,
            from: _,
            is_part,
            expects: _,
            held: mut bytes,
            read: _,
            ended,
            body: _,
            slot: _,
        } = self;
        let ended = ended && bytes.len() <= most;
        bytes.truncate(most);
        let read = bytes.len() as u64;
        let more = !ended
            || match size {
                Some(size) => size > read,
                // A part that is all that was asked for says nothing of the rest.
                None => is_part && read == most as u64,
            };
        Start {
            bytes,
            size: size.or((!more).then_some(read)),
            more,
            modified,
            etag,
        }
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

/// Why nothing, or not all, was read of an object.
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

/// The place in the object of the answer's first byte.
fn first_byte(output: &GetObjectOutput) -> Option<u64> {
    match output.content_range() {
        // `bytes 5-9/100`.
        Some(range) => {
            let from = range.strip_prefix("bytes ")?.split_once('-')?.0;
            from.parse().ok()
        }
        None => Some(0),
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
    use std::time::Duration;

    use rstest::rstest;

    use super::*;
    use crate::download::fake::FakeS3;
    use crate::retry::silent_attempt;

    #[rstest]
    #[case("\"abc123\"", "abc123")]
    #[case("abc123", "abc123")]
    #[case("", "")]
    fn test_unquote_etag(#[case] input: &str, #[case] expected: &str) {
        assert_eq!(unquote_etag(input.to_owned()), expected);
    }

    /// A long body keeps other requests from being given up as a dead server's.
    #[tokio::test(start_paused = true)]
    async fn a_part_that_still_comes_is_a_sign_of_life() {
        crate::stderr_capture::sink_to_buffer();
        let s3 = FakeS3 {
            max_retries: 10,
            ..FakeS3::default()
        };
        s3.objects.put_bytes("key", vec![b'x'; 1_000_000]);
        let bucket = s3.bucket();
        let mut part = bucket.read_part("key", 0..1_000_000, None).await.unwrap();
        let body = async {
            loop {
                tokio::time::sleep(Duration::from_secs(50)).await;
                part.next().await.unwrap().unwrap();
            }
        };
        let silent = bucket.retrier.send(silent_attempt::<(), GetObjectError>);
        let failed = tokio::select! {
            failed = silent => failed.unwrap_err(),
            () = body => unreachable!(),
        };
        assert!(failed.no_answer().is_none());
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
