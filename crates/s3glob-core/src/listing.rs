//! The listing seam: how `S3Engine` reaches S3.
//!
//! Two traits split the seam. [`PageSource`] is one ListObjectsV2 call and
//! one HeadObject call, and it is the only trait that carries continuation
//! tokens. [`ListingSource`] is what `S3Engine` is generic over; it has no
//! tokens. [`Pages`] follows tokens over a `PageSource` and is the one
//! decider for whether a listing continues. [`Direct`] is the
//! `ListingSource` with no cache. ARCHITECTURE.md § *Session cache* has the
//! design.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
use tokio::time::Instant;

use crate::object::S3Object;
use crate::retry::RetryError;
use crate::run_control::{Lost, Stage};

#[cfg(any(test, feature = "test-support"))]
pub mod fake;
#[cfg(any(test, feature = "test-support"))]
pub mod parked;
#[cfg(any(test, feature = "test-support"))]
pub mod silent;
#[cfg(test)]
mod tests;

/// Which bucket a source lists: what a cache of its listings is keyed by.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BucketIdentity {
    pub name: String,
    /// `None` when the client has no region configured.
    pub region: Option<String>,
    /// The endpoint override the client uses, `None` for AWS's own.
    pub endpoint: Option<String>,
}

impl BucketIdentity {
    /// `s3://<bucket>/<key>`, for messages.
    pub(crate) fn uri(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.name)
    }
}

/// Where a ListObjectsV2 request starts, when not at the beginning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    /// Resume right after the last entry of the page that returned it.
    Token(String),
    /// List the keys that sort after this one.
    StartAfter(String),
}

/// One ListObjectsV2 request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRequest {
    pub prefix: String,
    pub delimiter: Option<String>,
    /// `None` asks for a full page: [`PageSource::page_size`] entries.
    pub max_keys: Option<i32>,
    /// `None` starts at the beginning of the request.
    pub position: Option<Position>,
}

/// One ListObjectsV2 response, as plain data.
#[derive(Debug, Clone, PartialEq)]
pub struct RawPage {
    pub objects: Vec<S3Object>,
    pub common_prefixes: Vec<String>,
    /// The number of entries on this page: `objects.len()` plus
    /// `common_prefixes.len()`, counted after any entry the source sent
    /// without a key was skipped.
    pub key_count: usize,
    pub is_truncated: bool,
    pub next_token: Option<String>,
}

/// A request to a [`PageSource`] that failed after retries.
///
/// There is no cancelled variant: a cancel drops the future, so it never
/// reaches a consumer as an error.
#[derive(Debug)]
pub enum PageError {
    List(RetryError<ListObjectsV2Error>),
    Head(RetryError<HeadObjectError>),
    /// Made by the test fake keyspace: an injected fault or a request it
    /// refuses.
    Fake(String),
}

// The wrapped error's message is this error's message, and it has no
// `source`: a chain printed with `{:#}` would otherwise repeat it.
impl fmt::Display for PageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::List(e) => e.fmt(f),
            Self::Head(e) => e.fmt(f),
            Self::Fake(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for PageError {}

impl PageError {
    /// See [`RetryError::no_answer`].
    fn no_answer(&self) -> Option<Instant> {
        match self {
            Self::List(e) => e.no_answer(),
            Self::Head(e) => e.no_answer(),
            Self::Fake(_) => None,
        }
    }
}

/// End `stage`, naming what `result` was for, if it got no answer for too long.
/// Every task that lists must ask this before it lets go of its permit: what
/// waits for that would else be sent into the same silence.
pub(crate) fn end_if_no_answer<T>(
    stage: &Stage,
    result: &anyhow::Result<T>,
    what: impl FnOnce() -> Lost,
) {
    if let Some(since) = result.as_ref().err().and_then(no_answer) {
        stage.unanswered(since, &what());
    }
}

/// Since when S3 gave a listing no sign, if it failed because that was too long.
pub(crate) fn no_answer(err: &anyhow::Error) -> Option<Instant> {
    err.chain()
        .find_map(|e| e.downcast_ref::<PageError>()?.no_answer())
}

/// One ListObjectsV2 call and one HeadObject call against one bucket.
pub trait PageSource: Send + Sync + 'static {
    fn list_page(
        &self,
        request: &PageRequest,
    ) -> impl Future<Output = Result<RawPage, PageError>> + Send;

    /// HeadObject. A key that doesn't exist is `None`, not an error.
    fn head_object(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<S3Object>, PageError>> + Send;

    /// How many entries (objects plus common prefixes) a full page holds.
    fn page_size(&self) -> usize;

    fn identity(&self) -> &BucketIdentity;
}

/// How a page ended, decided only by [`Pages`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PageEnd {
    /// There is more, resumed with this token.
    More(String),
    Done,
    /// The source said there was more but gave no token, or gave back the
    /// token it was sent.
    Stuck,
}

/// A page of a listing, with how it ended.
#[derive(Debug)]
pub(crate) struct ListedPage {
    pub page: RawPage,
    pub end: PageEnd,
}

/// Why a listing returned an error instead of a page.
#[derive(Debug)]
pub(crate) enum ListingError {
    /// A request to the source failed.
    Failed { uri: String, source: PageError },
    /// The previous page ended [`PageEnd::Stuck`]. No request was sent.
    Stuck { uri: String },
}

impl fmt::Display for ListingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed { uri, source: _ } => write!(f, "listing {uri}"),
            Self::Stuck { uri } => write!(
                f,
                "listing {uri}: S3 said there were more results but gave no new continuation token"
            ),
        }
    }
}

impl std::error::Error for ListingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed { uri: _, source } => Some(source),
            Self::Stuck { uri: _ } => None,
        }
    }
}

/// A ListObjectsV2 listing over a [`PageSource`], fetched one page at a
/// time.
pub(crate) struct Pages<S> {
    source: Arc<S>,
    prefix: String,
    delimiter: Option<String>,
    cursor: Cursor,
}

enum Cursor {
    /// More to fetch, from this position (`None` is the beginning).
    Next(Option<Position>),
    /// The last page ended [`PageEnd::Stuck`].
    Stuck,
    Done,
}

impl<S: PageSource> Pages<S> {
    /// A listing of `prefix` that starts at `start`, or at the beginning.
    pub(crate) fn new(
        source: Arc<S>,
        prefix: &str,
        delimiter: Option<&str>,
        start: Option<Position>,
    ) -> Self {
        Self {
            source,
            prefix: prefix.to_owned(),
            delimiter: delimiter.map(str::to_owned),
            cursor: Cursor::Next(start),
        }
    }

    /// The next page, or `None` once the listing is complete or has
    /// returned an error.
    ///
    /// Like the SDK paginator this follows `NextContinuationToken`, but
    /// where the paginator quietly stops on a repeated token, or on
    /// `IsTruncated` without a token, this returns an error after the last
    /// good page: either would otherwise cut the listing short unnoticed.
    pub(crate) async fn next(&mut self) -> Option<Result<ListedPage, ListingError>> {
        let position = match std::mem::replace(&mut self.cursor, Cursor::Done) {
            Cursor::Done => return None,
            Cursor::Stuck => {
                return Some(Err(ListingError::Stuck {
                    uri: self.source.identity().uri(&self.prefix),
                }));
            }
            Cursor::Next(position) => position,
        };
        let request = PageRequest {
            prefix: self.prefix.clone(),
            delimiter: self.delimiter.clone(),
            max_keys: None,
            position,
        };
        let page = match self.source.list_page(&request).await {
            Ok(page) => page,
            Err(source) => {
                return Some(Err(ListingError::Failed {
                    uri: self.source.identity().uri(&self.prefix),
                    source,
                }));
            }
        };
        let sent_token = match &request.position {
            Some(Position::Token(token)) => Some(token.as_str()),
            Some(Position::StartAfter(_)) | None => None,
        };
        let end = page_end(&page, sent_token);
        self.cursor = match &end {
            PageEnd::More(token) => Cursor::Next(Some(Position::Token(token.clone()))),
            PageEnd::Done => Cursor::Done,
            PageEnd::Stuck => Cursor::Stuck,
        };
        Some(Ok(ListedPage { page, end }))
    }

    /// True if [`Self::next`] may return more pages.
    pub(crate) fn has_more(&self) -> bool {
        !matches!(self.cursor, Cursor::Done)
    }
}

/// How a page ended, from its truncation and token: the one rule, used by
/// [`Pages`] and, for single pages, by the cache.
pub(crate) fn page_end(page: &RawPage, sent_token: Option<&str>) -> PageEnd {
    match token_end(page.next_token.as_deref(), sent_token) {
        PageEnd::Done if page.is_truncated => PageEnd::Stuck,
        end => end,
    }
}

/// The part of [`page_end`] that every paged answer of S3's shares: where the
/// token `given` with a page leads, which was asked for with `sent`.
pub(crate) fn token_end(given: Option<&str>, sent: Option<&str>) -> PageEnd {
    match given.filter(|token| !token.is_empty()) {
        None => PageEnd::Done,
        Some(next) if Some(next) == sent => PageEnd::Stuck,
        Some(next) => PageEnd::More(next.to_owned()),
    }
}

/// A listed page as the engine sees it: no token, no SDK type.
#[derive(Debug)]
pub struct Page {
    pub objects: Vec<S3Object>,
    pub common_prefixes: Vec<String>,
}

/// The first page of a delimiter-less listing.
#[derive(Debug)]
pub struct FirstPage {
    pub objects: Vec<S3Object>,
    /// The source said there are more keys under the prefix.
    pub truncated: bool,
}

/// The pages of one listing, as [`ListingSource::list_pages`] returns them.
pub trait PageStream: Send + 'static {
    /// The next page, or `None` once the listing is complete or has
    /// returned an error.
    fn next(&mut self) -> impl Future<Output = Option<Result<Page>>> + Send;

    /// True if [`Self::next`] may return more pages.
    fn has_more(&self) -> bool;
}

/// The questions `S3Engine` asks of a bucket. It carries no continuation
/// tokens.
///
/// Errors from the single-request methods carry no context; the caller
/// says what it was doing. Errors from a listing name the listing.
pub trait ListingSource: Clone + Send + Sync + 'static {
    type Pages: PageStream;

    /// Every page under `prefix`.
    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> Self::Pages;

    /// One delimiter-less page of at most `max_keys` keys.
    fn list_first_page(
        &self,
        prefix: &str,
        max_keys: i32,
    ) -> impl Future<Output = Result<FirstPage>> + Send;

    /// Whether at least one key starts with `prefix`.
    fn any_key_under(&self, prefix: &str) -> impl Future<Output = Result<bool>> + Send;

    /// HeadObject. A key that doesn't exist is `None`, not an error.
    fn head_object(&self, key: &str) -> impl Future<Output = Result<Option<S3Object>>> + Send;

    /// How many entries a full page holds, from the [`PageSource`].
    fn page_size(&self) -> usize;

    fn identity(&self) -> &BucketIdentity;
}

/// The [`ListingSource`] with no cache: every question is a request to `S`.
pub struct Direct<S> {
    source: Arc<S>,
}

// Not derived: deriving would require `S: Clone`.
impl<S> Clone for Direct<S> {
    fn clone(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
        }
    }
}

impl<S: PageSource> Direct<S> {
    pub fn new(source: S) -> Self {
        Self {
            source: Arc::new(source),
        }
    }

    async fn single_page(&self, prefix: &str, max_keys: i32) -> Result<RawPage, PageError> {
        self.source
            .list_page(&PageRequest {
                prefix: prefix.to_owned(),
                delimiter: None,
                max_keys: Some(max_keys),
                position: None,
            })
            .await
    }
}

impl<S: PageSource> ListingSource for Direct<S> {
    type Pages = DirectPages<S>;

    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> DirectPages<S> {
        DirectPages(Pages::new(
            Arc::clone(&self.source),
            prefix,
            delimiter,
            None,
        ))
    }

    async fn list_first_page(&self, prefix: &str, max_keys: i32) -> Result<FirstPage> {
        let page = self.single_page(prefix, max_keys).await?;
        Ok(FirstPage {
            objects: page.objects,
            truncated: page.is_truncated,
        })
    }

    async fn any_key_under(&self, prefix: &str) -> Result<bool> {
        Ok(self.single_page(prefix, 1).await?.key_count > 0)
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>> {
        Ok(self.source.head_object(key).await?)
    }

    fn page_size(&self) -> usize {
        self.source.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.source.identity()
    }
}

/// [`Pages`] with the token and the page end stripped.
pub struct DirectPages<S>(Pages<S>);

impl<S: PageSource> PageStream for DirectPages<S> {
    async fn next(&mut self) -> Option<Result<Page>> {
        let listed = self.0.next().await?;
        Some(listed.map(engine_page).map_err(anyhow::Error::new))
    }

    fn has_more(&self) -> bool {
        self.0.has_more()
    }
}

/// The fields of a listed page that cross into the engine.
fn engine_page(listed: ListedPage) -> Page {
    let ListedPage {
        page:
            RawPage {
                objects,
                common_prefixes,
                key_count: _,
                is_truncated: _,
                next_token: _,
            },
        end: _,
    } = listed;
    Page {
        objects,
        common_prefixes,
    }
}
