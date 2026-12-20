//! A long-lived session: it runs queries over a cache, one [`RunControl`]
//! per query, and ends each query with exactly one [`TerminalStatus`].
//!
//! ARCHITECTURE.md § *Session cache* has the design. The session holds no
//! coverage logic: what it lists through is a [`SessionCache`], which makes
//! one [`ListingSource`] per query and records in that query's
//! [`CoverageReport`] the `listed_at` of everything it served.
//! [`PassThrough`] is the cache that stores nothing.

use std::sync::Arc;
use std::time::SystemTime;

use anyhow::Result;
use parking_lot::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

use crate::S3Object;
use crate::glob_matcher::{
    ListResult, ListingError, MatchBatch, MatchSender, PrefixLimit, S3Engine, S3GlobMatcher,
};
use crate::listing::{
    BucketIdentity, Direct, DirectPages, FirstPage, ListingSource, Page, PageSource, PageStream,
};
use crate::run_control::{ErrorPolicy, RunControl, StopCause};
use crate::spawn::{TaskFailed, spawn_until_cancelled};

/// Where `listed_at` times come from. Wall time, so a time still means
/// something after a restart.
pub(crate) trait Clock: Send + Sync + 'static {
    fn now(&self) -> SystemTime;
}

/// What one query was served from. Every page or head the query's source
/// reads records the time its request was sent.
#[derive(Clone, Default, Debug)]
pub(crate) struct CoverageReport {
    oldest: Arc<Mutex<Option<SystemTime>>>,
}

impl CoverageReport {
    /// Record that the query read a page or head whose request was sent at
    /// `listed_at`.
    pub(crate) fn record(&self, listed_at: SystemTime) {
        let mut oldest = self.oldest.lock();
        *oldest = Some(oldest.map_or(listed_at, |o| o.min(listed_at)));
    }

    /// The oldest `listed_at` of everything the query read: its results
    /// are no newer than this. `None` if it read nothing.
    pub(crate) fn oldest_listed_at(&self) -> Option<SystemTime> {
        *self.oldest.lock()
    }
}

/// The cache a session lists through.
pub(crate) trait SessionCache: Send + Sync + 'static {
    type Source: ListingSource;

    /// The source one query lists through. It records in `report` the
    /// `listed_at` of every page and head it serves, replayed or live.
    fn source(&self, report: &CoverageReport) -> Self::Source;
}

/// The cache that stores nothing: every question is a request to `S`.
pub(crate) struct PassThrough<S> {
    direct: Direct<S>,
    clock: Arc<dyn Clock>,
}

impl<S: PageSource> PassThrough<S> {
    pub(crate) fn new(source: S, clock: Arc<dyn Clock>) -> Self {
        Self {
            direct: Direct::new(source),
            clock,
        }
    }
}

impl<S: PageSource> SessionCache for PassThrough<S> {
    type Source = PassThroughSource<S>;

    fn source(&self, report: &CoverageReport) -> PassThroughSource<S> {
        PassThroughSource {
            direct: self.direct.clone(),
            clock: Arc::clone(&self.clock),
            report: report.clone(),
        }
    }
}

/// One query's handle on a [`PassThrough`].
pub(crate) struct PassThroughSource<S> {
    direct: Direct<S>,
    clock: Arc<dyn Clock>,
    report: CoverageReport,
}

// Not derived: deriving would require `S: Clone`.
impl<S> Clone for PassThroughSource<S> {
    fn clone(&self) -> Self {
        Self {
            direct: self.direct.clone(),
            clock: Arc::clone(&self.clock),
            report: self.report.clone(),
        }
    }
}

impl<S: PageSource> PassThroughSource<S> {
    /// Run one request, recording the time it was sent if it succeeds.
    async fn timed<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        let sent = self.clock.now();
        let out = request.await?;
        self.report.record(sent);
        Ok(out)
    }
}

impl<S: PageSource> ListingSource for PassThroughSource<S> {
    type Pages = PassThroughPages<S>;

    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> PassThroughPages<S> {
        PassThroughPages {
            pages: self.direct.list_pages(prefix, delimiter),
            clock: Arc::clone(&self.clock),
            report: self.report.clone(),
        }
    }

    async fn list_first_page(&self, prefix: &str, max_keys: i32) -> Result<FirstPage> {
        self.timed(self.direct.list_first_page(prefix, max_keys))
            .await
    }

    async fn any_key_under(&self, prefix: &str) -> Result<bool> {
        self.timed(self.direct.any_key_under(prefix)).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>> {
        self.timed(self.direct.head_object(key)).await
    }

    fn page_size(&self) -> usize {
        self.direct.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.direct.identity()
    }
}

/// A [`PassThroughSource`] listing: each page records when its request
/// was sent.
pub(crate) struct PassThroughPages<S> {
    pages: DirectPages<S>,
    clock: Arc<dyn Clock>,
    report: CoverageReport,
}

impl<S: PageSource> PageStream for PassThroughPages<S> {
    async fn next(&mut self) -> Option<Result<Page>> {
        let sent = self.clock.now();
        let page = self.pages.next().await?;
        if page.is_ok() {
            self.report.record(sent);
        }
        Some(page)
    }

    fn has_more(&self) -> bool {
        self.pages.has_more()
    }
}

/// Whether a new query cancels the one before it. Chosen when the session
/// is built; there is no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Supersession {
    /// A new query cancels the previous one, which ends `Cancelled`.
    CancelPrevious,
    /// Queries run side by side; a new query leaves the others running.
    RunConcurrently,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SessionOptions {
    pub supersession: Supersession,
    /// Builds each query's [`RunControl`].
    pub error_policy: ErrorPolicy,
}

/// A long-lived session over one cache.
pub(crate) struct Session<C> {
    cache: Arc<C>,
    options: SessionOptions,
    /// The latest query's control, for [`Supersession::CancelPrevious`].
    latest: Mutex<Option<RunControl>>,
}

impl<C: SessionCache> Session<C> {
    pub(crate) fn new(cache: Arc<C>, options: SessionOptions) -> Self {
        Self {
            cache,
            options,
            latest: Mutex::new(None),
        }
    }

    /// Start `matcher` over the cache. Must be called inside a tokio
    /// runtime: the query runs as a task on its own listing token.
    pub(crate) fn query(&self, matcher: S3GlobMatcher) -> QueryHandle {
        let SessionOptions {
            supersession,
            error_policy,
        } = self.options;
        let control = RunControl::new(error_policy);
        let previous = self.latest.lock().replace(control.clone());
        match supersession {
            Supersession::CancelPrevious => {
                if let Some(previous) = previous {
                    previous.cancel();
                }
            }
            Supersession::RunConcurrently => {}
        }
        let report = CoverageReport::default();
        let engine = S3Engine::new(self.cache.source(&report));
        let (tx, rx) = MatchSender::channel(&control);
        let task = spawn_until_cancelled(control.listing_token(), async move {
            matcher.get_objects(engine, tx).await
        });
        QueryHandle {
            rx,
            control,
            report,
            task,
            errors: Vec::new(),
            limit: None,
        }
    }
}

/// A running query: a stream of matches and errors, ended by
/// [`QueryHandle::finish`].
pub(crate) struct QueryHandle {
    rx: UnboundedReceiver<MatchBatch>,
    control: RunControl,
    report: CoverageReport,
    task: JoinHandle<Option<Result<ListResult>>>,
    /// The messages of the errors forwarded so far.
    errors: Vec<String>,
    /// The discovery limit the query stopped at, if it did.
    limit: Option<PrefixLimit>,
}

/// Cancels one query from outside, through its [`RunControl`].
#[derive(Clone)]
pub(crate) struct QueryCanceller(RunControl);

impl QueryCanceller {
    pub(crate) fn cancel(&self) {
        self.0.cancel();
    }
}

impl QueryHandle {
    /// The next batch of matches or an error, or `None` once the query has
    /// stopped sending.
    pub(crate) async fn next(&mut self) -> Option<MatchBatch> {
        let batch = self.rx.recv().await?;
        match &batch {
            Ok(_) | Err(ListingError::Request(_)) => {}
            Err(ListingError::PrefixLimit(limit)) => self.limit = Some(limit.clone()),
        }
        if let Err(e) = &batch {
            self.errors.push(format!("{e:#}"));
        }
        Some(batch)
    }

    pub(crate) fn canceller(&self) -> QueryCanceller {
        QueryCanceller(self.control.clone())
    }

    /// Read the rest of the stream, wait for the query's task, and decide
    /// the query's one terminal status.
    pub(crate) async fn finish(mut self) -> TerminalStatus {
        while self.next().await.is_some() {}
        match self.task.await {
            // Completed, or dropped by its token.
            Ok(Some(Ok(_)) | None) => {}
            Ok(Some(Err(e))) => self.errors.push(format!("{e:#}")),
            Err(e) => self
                .errors
                .push(format!("the query's {}", TaskFailed::from(e))),
        }
        terminal_status(
            self.control.stop_cause(),
            self.errors,
            self.limit,
            self.report,
        )
    }
}

/// How a query ended.
#[derive(Debug)]
pub(crate) enum TerminalStatus {
    Completed {
        report: CoverageReport,
    },
    /// Cancelled from outside: supersession or an explicit cancel.
    Cancelled,
    /// Part of the keyspace could not be listed; the results are
    /// incomplete.
    Failed {
        messages: Vec<String>,
        /// The discovery limit the query stopped at, if it did.
        limit: Option<PrefixLimit>,
        report: CoverageReport,
    },
}

/// The one decider for a query's terminal status, from its `StopCause`
/// and the errors forwarded. The first stop wins, so a cancel after a
/// fail-fast stop leaves the query `Failed`, and a fail-fast report after
/// a cancel leaves it `Cancelled`.
fn terminal_status(
    cause: StopCause,
    messages: Vec<String>,
    limit: Option<PrefixLimit>,
    report: CoverageReport,
) -> TerminalStatus {
    match cause {
        StopCause::Cancelled => TerminalStatus::Cancelled,
        StopCause::FailFast(_) => TerminalStatus::Failed {
            messages,
            limit,
            report,
        },
        StopCause::None if messages.is_empty() => TerminalStatus::Completed { report },
        StopCause::None => TerminalStatus::Failed {
            messages,
            limit,
            report,
        },
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;
    use crate::listing::fake::FakeKeyspace;

    struct Epoch;

    impl Clock for Epoch {
        fn now(&self) -> SystemTime {
            SystemTime::UNIX_EPOCH
        }
    }

    /// Two queries started back to back, before either has run: under
    /// `CancelPrevious` the first ends `Cancelled`, under `RunConcurrently`
    /// both complete.
    #[tokio::test]
    async fn supersession_policy_decides_whether_a_new_query_cancels_the_last() {
        for (supersession, first_cancelled) in [
            (Supersession::CancelPrevious, true),
            (Supersession::RunConcurrently, false),
        ] {
            let fake = FakeKeyspace::new(["a/1", "a/2"], 1);
            let session = Session::new(
                Arc::new(PassThrough::new(fake, Arc::new(Epoch))),
                SessionOptions {
                    supersession,
                    error_policy: ErrorPolicy::KeepGoing,
                },
            );
            let glob = || S3GlobMatcher::parse("a/*".to_owned(), "/", false).unwrap();
            let first = session.query(glob());
            let second = session.query(glob());
            let first = first.finish().await;
            check!(
                matches!(first, TerminalStatus::Cancelled) == first_cancelled,
                "{supersession:?}: {first:?}"
            );
            check!(
                let TerminalStatus::Completed { .. } = second.finish().await,
                "{supersession:?}"
            );
        }
    }
}
