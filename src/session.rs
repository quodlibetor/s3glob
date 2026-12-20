//! A long-lived session: it runs queries over a cache, one [`RunControl`]
//! per query, and ends each query with exactly one [`TerminalStatus`].
//!
//! ARCHITECTURE.md § *Session cache* has the design. The session holds no
//! coverage logic: what it lists through is a [`SessionCache`], which makes
//! one [`ListingSource`] per query and records in that query's
//! [`CoverageReport`] how it served each question and how old the answer
//! is. [`PassThrough`] is the cache that stores nothing; `crate::cache`'s
//! `Cache` is the one that caches.

use std::sync::Arc;
use std::time::SystemTime;

use anyhow::Result;
use parking_lot::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

use crate::S3Object;
use crate::cache::{Question, Recording, ServeMode};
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
    fn now(&self) -> ListedAt;
}

/// When a page's or head's request was sent: how old what it listed is.
///
/// Deliberately not `Ord` or `PartialOrd`. Listing ages are compared only
/// through the named functions here, so each rule's direction and
/// tie-break is written once, where its unit test can pin it, instead of
/// as a `.min()`, `.max()`, `<` or `>` at each call site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ListedAt(SystemTime);

impl ListedAt {
    /// The age of a request sent at this clock reading.
    pub(crate) fn from_clock(reading: SystemTime) -> Self {
        Self(reading)
    }

    /// The oldest of `times`; `None` if there are none.
    pub(crate) fn oldest(times: impl IntoIterator<Item = Self>) -> Option<Self> {
        times.into_iter().map(|t| t.0).min().map(Self)
    }

    /// The newest of `times`; `None` if there are none.
    pub(crate) fn newest(times: impl IntoIterator<Item = Self>) -> Option<Self> {
        times.into_iter().map(|t| t.0).max().map(Self)
    }

    /// Whether `self` is strictly later than `other`.
    pub(crate) fn is_after(self, other: Self) -> bool {
        self.0 > other.0
    }

    /// Of the incumbent and a challenger, the fresher by `age`. The
    /// incumbent wins a tie, so the first met wins; `None` loses to any
    /// challenger.
    pub(crate) fn freshest<T>(incumbent: Option<T>, challenger: T, age: impl Fn(&T) -> Self) -> T {
        match incumbent {
            Some(held) if !age(&challenger).is_after(age(&held)) => held,
            Some(_) | None => challenger,
        }
    }
}

/// What one query was served from: one entry per question its source
/// served, in the order the questions were planned. Clones share the
/// entries.
#[derive(Clone, Default, Debug)]
pub(crate) struct CoverageReport {
    entries: Arc<Mutex<Vec<CoverageEntry>>>,
}

/// How one question was served.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CoverageEntry {
    pub question: Question,
    pub mode: ServeMode,
    pub reason: EntryReason,
    /// The oldest `listed_at` of the pages or head the answer read; `None`
    /// if it read nothing.
    pub listed_at: Option<ListedAt>,
}

/// Why a question did or did not change what is cached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryReason {
    Cache(Recording),
    /// Served by [`PassThrough`], which stores nothing.
    NotCached(NotCached),
}

/// The reason only [`PassThrough`] gives: its field is private to this
/// module, so no cache can produce it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NotCached(());

/// One entry of a [`CoverageReport`], to update as its answer arrives.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EntryId(usize);

impl CoverageReport {
    /// Start an entry for a question a cache has just planned.
    pub(crate) fn begin(&self, question: Question, mode: ServeMode, reason: Recording) -> EntryId {
        self.push(question, mode, EntryReason::Cache(reason))
    }

    fn begin_not_cached(&self, question: Question) -> EntryId {
        self.push(
            question,
            ServeMode::Miss,
            EntryReason::NotCached(NotCached(())),
        )
    }

    fn push(&self, question: Question, mode: ServeMode, reason: EntryReason) -> EntryId {
        let mut entries = self.entries.lock();
        entries.push(CoverageEntry {
            question,
            mode,
            reason,
            listed_at: None,
        });
        EntryId(entries.len() - 1)
    }

    /// The entry's answer read a page or head whose request was sent at
    /// `listed_at`, applied or not.
    pub(crate) fn observe(&self, id: EntryId, listed_at: ListedAt) {
        if let Some(entry) = self.entries.lock().get_mut(id.0) {
            entry.listed_at = ListedAt::oldest(entry.listed_at.into_iter().chain([listed_at]));
        }
    }

    /// The reason the cache's `apply` decided for the entry.
    pub(crate) fn set_reason(&self, id: EntryId, reason: Recording) {
        if let Some(entry) = self.entries.lock().get_mut(id.0) {
            entry.reason = EntryReason::Cache(reason);
        }
    }

    /// The oldest `listed_at` of everything the query read: its results
    /// are no newer than this. `None` if it read nothing.
    pub(crate) fn oldest_listed_at(&self) -> Option<ListedAt> {
        ListedAt::oldest(self.entries.lock().iter().filter_map(|e| e.listed_at))
    }

    pub(crate) fn entries(&self) -> Vec<CoverageEntry> {
        self.entries.lock().clone()
    }
}

/// The cache a session lists through.
pub(crate) trait SessionCache: Send + Sync + 'static {
    type Source: ListingSource;

    /// The source one query lists through. It adds an entry to `report`
    /// for every question it serves.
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
    /// Run one request for `question`, recording the time it was sent if
    /// it succeeds.
    async fn timed<T>(
        &self,
        question: Question,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let id = self.report.begin_not_cached(question);
        let sent = self.clock.now();
        let out = request.await?;
        self.report.observe(id, sent);
        Ok(out)
    }
}

impl<S: PageSource> ListingSource for PassThroughSource<S> {
    type Pages = PassThroughPages<S>;

    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> PassThroughPages<S> {
        let id = self.report.begin_not_cached(Question::Listing {
            prefix: prefix.to_owned(),
            delimiter: delimiter.map(str::to_owned),
        });
        PassThroughPages {
            pages: self.direct.list_pages(prefix, delimiter),
            clock: Arc::clone(&self.clock),
            report: self.report.clone(),
            id,
        }
    }

    async fn list_first_page(&self, prefix: &str, max_keys: i32) -> Result<FirstPage> {
        let question = Question::FirstPage {
            prefix: prefix.to_owned(),
            max_keys,
        };
        self.timed(question, self.direct.list_first_page(prefix, max_keys))
            .await
    }

    async fn any_key_under(&self, prefix: &str) -> Result<bool> {
        let question = Question::AnyKeyUnder {
            prefix: prefix.to_owned(),
        };
        self.timed(question, self.direct.any_key_under(prefix))
            .await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>> {
        let question = Question::Head {
            key: key.to_owned(),
        };
        self.timed(question, self.direct.head_object(key)).await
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
    id: EntryId,
}

impl<S: PageSource> PageStream for PassThroughPages<S> {
    async fn next(&mut self) -> Option<Result<Page>> {
        let sent = self.clock.now();
        let page = self.pages.next().await?;
        if page.is_ok() {
            self.report.observe(self.id, sent);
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
        fn now(&self) -> ListedAt {
            ListedAt::from_clock(SystemTime::UNIX_EPOCH)
        }
    }

    fn at(secs: u64) -> ListedAt {
        ListedAt::from_clock(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs))
    }

    #[test]
    fn oldest_is_the_earliest_whatever_the_order() {
        check!(ListedAt::oldest([at(2), at(1), at(3)]) == Some(at(1)));
        check!(ListedAt::oldest([]) == None);
    }

    #[test]
    fn newest_is_the_latest_whatever_the_order() {
        check!(ListedAt::newest([at(2), at(3), at(1)]) == Some(at(3)));
        check!(ListedAt::newest([]) == None);
    }

    #[test]
    fn is_after_is_strict() {
        check!(at(2).is_after(at(1)));
        check!(!at(1).is_after(at(2)));
        check!(!at(1).is_after(at(1)));
    }

    /// `best_answer`'s rule: a challenger replaces the incumbent only if
    /// strictly fresher, so on a tie the first met stays.
    #[test]
    fn freshest_keeps_the_incumbent_unless_the_challenger_is_strictly_newer() {
        let age = |x: &(&str, ListedAt)| x.1;
        // (incumbent, challenger, the winner)
        for (incumbent, challenger, want) in [
            (None, ("b", at(1)), "b"),
            (Some(("a", at(1))), ("b", at(2)), "b"),
            (Some(("a", at(2))), ("b", at(1)), "a"),
            (Some(("a", at(1))), ("b", at(1)), "a"),
        ] {
            let case = format!("{incumbent:?} vs {challenger:?}");
            check!(
                ListedAt::freshest(incumbent, challenger, age).0 == want,
                "{case}"
            );
        }
    }

    /// The report's age is the oldest over its entries, not the last or
    /// newest one observed.
    #[test]
    fn oldest_listed_at_is_the_oldest_across_entries() {
        let report = CoverageReport::default();
        for (prefix, t) in [("a/", at(1)), ("b/", at(2))] {
            let question = Question::Listing {
                prefix: prefix.to_owned(),
                delimiter: None,
            };
            let id = report.begin(question, ServeMode::Miss, Recording::Recorded);
            report.observe(id, t);
        }
        check!(report.oldest_listed_at() == Some(at(1)));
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
