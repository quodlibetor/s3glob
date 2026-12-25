//! A long-lived session: it runs queries over a cache, one [`RunControl`]
//! per query, and ends each query with exactly one [`TerminalStatus`].
//!
//! ARCHITECTURE.md § *Session cache* has the design. The session holds no
//! coverage logic: what it lists through is a [`SessionCache`], which makes
//! one [`ListingSource`] per query and records in that query's
//! [`CoverageReport`] how it served each question and how old the answer
//! is. [`PassThrough`] is the cache that stores nothing; `crate::cache`'s
//! `Cache` is the one that caches. [`history`] records the globs the
//! session has run, for the surfaces to list.

pub mod history;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use parking_lot::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::debug;

use crate::cache::{Question, Recording, ServeMode};
use crate::glob_matcher::{
    GlobOptions, ListingError, LiteralLead, MatchBatch, MatchSender, PrefixLimit, PrefixResult,
    S3Engine, S3GlobMatcher,
};
use crate::listing::{
    BucketIdentity, Direct, DirectPages, FirstPage, ListingSource, Page, PageSource, PageStream,
};
use crate::object::S3Object;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunEnd, StopCause, Unfinished};
use crate::spawn::spawn_until_cancelled;
use crate::waits::Reason;
pub use history::{Ended, HistoryEntry, Partial, RunState};
use history::{History, Log, Past, Recorder};

/// Where `listed_at` times come from. Wall time, so a time still means
/// something after a restart.
pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> ListedAt;
}

/// The wall clock: what a long-lived session reads.
pub struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> ListedAt {
        ListedAt::from_clock(SystemTime::now())
    }
}

/// When a page's or head's request was sent: how old what it listed is.
///
/// Deliberately not `Ord` or `PartialOrd`. Listing ages are compared only
/// through the named functions here, so each rule's direction and
/// tie-break is written once, where its unit test can pin it, instead of
/// as a `.min()`, `.max()`, `<` or `>` at each call site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListedAt(SystemTime);

impl ListedAt {
    /// The age of a request sent at this clock reading.
    pub fn from_clock(reading: SystemTime) -> Self {
        Self(reading)
    }

    /// The time as RFC 3339 in UTC, for a surface to show. It exposes no
    /// value that can be compared.
    pub fn rfc3339(self) -> String {
        crate::object::fmt_rfc3339(&aws_smithy_types::DateTime::from(self.0))
    }

    /// The oldest of `times`; `None` if there are none.
    pub(crate) fn oldest(times: impl IntoIterator<Item = Self>) -> Option<Self> {
        times.into_iter().map(|t| t.0).min().map(Self)
    }

    /// The newest of `times`; `None` if there are none.
    pub(crate) fn newest(times: impl IntoIterator<Item = Self>) -> Option<Self> {
        times.into_iter().map(|t| t.0).max().map(Self)
    }

    /// How old a listing made at `self` is at `now`; zero if `now` is
    /// earlier.
    pub fn age_at(self, now: Self) -> Duration {
        now.0.duration_since(self.0).unwrap_or(Duration::ZERO)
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
pub struct CoverageReport {
    entries: Arc<Mutex<Vec<CoverageEntry>>>,
}

/// How one question was served.
#[derive(Clone, Debug, PartialEq)]
pub struct CoverageEntry {
    pub question: Question,
    pub mode: ServeMode,
    pub reason: EntryReason,
    /// The oldest `listed_at` of the pages or head the answer read; `None`
    /// if it read nothing.
    pub listed_at: Option<ListedAt>,
}

/// Why a question did or did not change what is cached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryReason {
    Cache(Recording),
    /// Served by [`PassThrough`], which stores nothing.
    NotCached(NotCached),
}

/// The reason only [`PassThrough`] gives: its field is private to this
/// module, so no cache can produce it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotCached(());

/// One entry of a [`CoverageReport`], to update as its answer arrives.
#[derive(Clone, Copy, Debug)]
pub struct EntryId(usize);

impl CoverageReport {
    /// Start an entry for a question a cache has just planned.
    pub fn begin(&self, question: Question, mode: ServeMode, reason: Recording) -> EntryId {
        self.push(question, mode, EntryReason::Cache(reason))
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "PassThrough serves no surface yet; only tests run it"
        )
    )]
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
    pub fn observe(&self, id: EntryId, listed_at: ListedAt) {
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
    pub fn oldest_listed_at(&self) -> Option<ListedAt> {
        ListedAt::oldest(self.entries.lock().iter().filter_map(|e| e.listed_at))
    }

    pub fn entries(&self) -> Vec<CoverageEntry> {
        self.entries.lock().clone()
    }
}

/// The cache a session lists through.
pub trait SessionCache: Send + Sync + 'static {
    type Source: ListingSource;

    /// The source one query lists through. It adds an entry to `report`
    /// for every question it serves.
    fn source(&self, report: &CoverageReport) -> Self::Source;
}

/// The cache that stores nothing: every question is a request to `S`.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "PassThrough serves no surface yet; only tests run it"
    )
)]
pub(crate) struct PassThrough<S> {
    direct: Direct<S>,
    clock: Arc<dyn Clock>,
}

impl<S: PageSource> PassThrough<S> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "PassThrough serves no surface yet; only tests run it"
        )
    )]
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
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "PassThrough serves no surface yet; only tests run it"
    )
)]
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
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "PassThrough serves no surface yet; only tests run it"
        )
    )]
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
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "PassThrough serves no surface yet; only tests run it"
    )
)]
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

/// Whether a new query cancels the ones before it. Chosen when the session
/// is built; there is no default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Supersession {
    /// A new query cancels every query still running, which ends
    /// `Cancelled`. A query that has already ended keeps its outcome.
    CancelPrevious,
    /// Queries run side by side; a new query leaves the others running.
    RunConcurrently,
}

#[derive(Clone, Copy, Debug)]
pub struct SessionOptions {
    pub supersession: Supersession,
    /// Builds each query's [`RunControl`].
    pub error_policy: ErrorPolicy,
}

/// How long a new query waits for stopped queries' tasks to drop before
/// it plans anyway. The wait normally ends within a scheduler pass; on
/// expiry the query may meet a held lease, which costs a re-listing, never
/// a wrong answer.
pub(crate) const DRAIN_BOUND: Duration = Duration::from_millis(100);

/// A long-lived session over one cache.
pub struct Session<C> {
    cache: Arc<C>,
    options: SessionOptions,
    /// Every query that may still do something. Pruned at each start of
    /// the queries that are over.
    queries: Mutex<Vec<RunControl>>,
    /// The globs run so far. Taken after `queries` when both are held,
    /// never before.
    history: Arc<Mutex<History>>,
    /// Called when a new query's root task starts waiting on a non-empty
    /// drain set.
    #[cfg(test)]
    on_drain_wait: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Replaces [`DRAIN_BOUND`] for a test whose runtime can't pause time.
    #[cfg(test)]
    drain_bound: Mutex<Duration>,
}

impl<C: SessionCache> Session<C> {
    pub fn new(cache: Arc<C>, options: SessionOptions) -> Self {
        Self {
            cache,
            options,
            queries: Mutex::new(Vec::new()),
            history: Arc::new(Mutex::new(History::default())),
            #[cfg(test)]
            on_drain_wait: Mutex::new(None),
            #[cfg(test)]
            drain_bound: Mutex::new(DRAIN_BOUND),
        }
    }

    /// Parse `glob` and start it over the cache. A glob that fails to
    /// parse still makes a query, rejected at the start: it supersedes
    /// like any other, runs nothing, and finishes `Failed(InvalidGlob)`.
    /// Must be called inside a tokio runtime.
    pub fn query_glob(&self, glob: &str, options: &GlobOptions) -> QueryHandle {
        self.start(
            options.matcher(glob).map_err(|e| format!("{e:#}")),
            Some(glob),
        )
    }

    /// Every glob this session has run, less the empty ones a later run
    /// has settled past, newest run first; then the adopted ones.
    pub fn history(&self) -> Vec<HistoryEntry> {
        self.history.lock().snapshot()
    }

    /// Keep the history entry of `glob` whatever its later runs do, and
    /// return its id. Takes only the `history` lock.
    pub fn keep_entry(&self, glob: &str) -> Option<history::EntryId> {
        self.history.lock().keep(glob)
    }

    /// Show the queries that earlier apps left, the newest first, below this
    /// session's own.
    pub(crate) fn adopt(&self, past: Vec<Past>) {
        self.history.lock().adopt(past);
    }

    /// Send each run that matches something to `log`, until
    /// [`Self::close_log`].
    pub(crate) fn log_to(&self, log: Log) {
        self.history.lock().log_to(log);
    }

    /// Log the runs that are still listing, as cancelled, and let the log go.
    pub(crate) fn close_log(&self) {
        self.history.lock().close();
    }

    /// Cancel every query, the superseded ones too, and return those that may
    /// still do something, to wait for.
    pub(crate) fn cancel_all(&self) -> Vec<RunControl> {
        let queries = self.queries.lock();
        for query in queries.iter() {
            query.cancel();
        }
        queries.iter().filter(|q| !q.is_over()).cloned().collect()
    }

    /// Every query that is registered.
    #[cfg(test)]
    pub(crate) fn runs(&self) -> Vec<RunControl> {
        self.queries.lock().clone()
    }

    /// Let a superseded run write over its entry's newer run: the session
    /// oracle's negative control.
    #[cfg(test)]
    pub(crate) fn break_history_run_check(&self) {
        self.history.lock().skip_run_check();
    }

    /// Keep every empty entry the fold would remove: the session oracle's
    /// negative control.
    #[cfg(test)]
    pub(crate) fn break_history_fold(&self) {
        self.history.lock().skip_fold();
    }

    /// Start a parsed `matcher` over the cache. Must be called inside a
    /// tokio runtime: the query runs as a task on its own listing token.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the daemon starts queries from a glob; only tests start one from a matcher"
        )
    )]
    pub(crate) fn query(&self, matcher: S3GlobMatcher) -> QueryHandle {
        // No glob text, so no history entry.
        self.start(Ok(matcher), None)
    }

    /// The one start both entry points go through. A parsed query with a
    /// `glob` is recorded in the history; a rejected one never is.
    fn start(&self, parsed: Result<S3GlobMatcher, String>, glob: Option<&str>) -> QueryHandle {
        match parsed {
            Ok(matcher) => {
                let lead = matcher.literal_lead().clone();
                self.launch(glob, lead, move |engine, tx| async move {
                    matcher.get_objects(engine, tx).await.map(drop)
                })
            }
            Err(message) => {
                let mut queries = self.queries.lock();
                self.supersede(&queries);
                drain_set(&mut queries);
                QueryHandle(Handle::RejectedAtStart { message })
            }
        }
    }

    /// Supersede, take the drain set, and spawn `body` as the query's root
    /// task once the drain set has drained. An `Err` from `body` is sent
    /// through the run's `MatchSender`, like every other producer's.
    fn launch<B, Fut>(&self, glob: Option<&str>, lead: LiteralLead, body: B) -> QueryHandle
    where
        B: FnOnce(S3Engine<C::Source>, MatchSender) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let mut queries = self.queries.lock();
        self.supersede(&queries);
        let drain = drain_set(&mut queries);
        let control = RunControl::new(self.options.error_policy);
        let report = CoverageReport::default();
        // Under `queries`: the lock order is `queries`, then `history`.
        let recorder = glob.map(|glob| History::begin(&self.history, glob, &report));
        let engine = S3Engine::new(self.cache.source(&report));
        let (tx, rx) = MatchSender::channel(&control);
        #[cfg(test)]
        let on_drain_wait = self.on_drain_wait.lock().clone();
        #[cfg(test)]
        let bound = *self.drain_bound.lock();
        #[cfg(not(test))]
        let bound = DRAIN_BOUND;
        // Its handle is never read: a panic here is recorded on the run as
        // `Lost::Query`, as any task's is.
        let _root = spawn_until_cancelled(control.listing_token(), Lost::Query, async move {
            wait_for_drain(
                drain,
                bound,
                #[cfg(test)]
                on_drain_wait,
            )
            .await;
            let errors = tx.clone();
            if let Err(e) = body(engine, tx).await {
                errors.send_error(e);
            }
        });
        // Sealed only once every spawn from outside the run's tasks is done:
        // a run sealed before an outside spawn could be taken for ended.
        control.seal();
        queries.push(control.clone());
        QueryHandle(Handle::Ran(RunningQuery {
            lead,
            rx,
            cancel_on_drop: CancelOnDrop(Some(control.clone())),
            control,
            report,
            errors: Vec::new(),
            limit: None,
            recorder,
        }))
    }

    /// The one place supersession is applied: under `CancelPrevious`,
    /// cancel every registered query. Whether a cancel stops anything is
    /// `RunControl::cancel`'s decision (an ended query keeps its outcome).
    fn supersede(&self, queries: &[RunControl]) {
        match self.options.supersession {
            Supersession::CancelPrevious => {
                for query in queries {
                    query.cancel();
                }
            }
            Supersession::RunConcurrently => {}
        }
    }

    #[cfg(test)]
    fn set_on_drain_wait(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.on_drain_wait.lock() = Some(hook);
    }

    #[cfg(test)]
    fn set_drain_bound(&self, bound: Duration) {
        *self.drain_bound.lock() = bound;
    }
}

/// Drop the queries that are over from the registry, and return the ones
/// a new query waits for: stopped (listing token fired) with a task live.
fn drain_set(queries: &mut Vec<RunControl>) -> Vec<RunControl> {
    queries.retain(|q| !q.is_over());
    queries
        .iter()
        .filter(|q| q.listing_token().is_cancelled() && q.has_live_task())
        .cloned()
        .collect()
}

/// Wait for every run in `drain` to drop its tasks, up to `bound`
/// in all.
async fn wait_for_drain(
    drain: Vec<RunControl>,
    bound: Duration,
    #[cfg(test)] on_wait: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    if drain.is_empty() {
        return;
    }
    #[cfg(test)]
    if let Some(hook) = on_wait {
        hook();
    }
    let deadline = tokio::time::Instant::now() + bound;
    for run in &drain {
        if tokio::time::timeout_at(deadline, run.drained())
            .await
            .is_err()
        {
            debug!("a stopped query had not drained within the bound; planning anyway");
            return;
        }
    }
}

/// A query: a stream of events, ended by [`QueryHandle::finish`].
///
/// Dropping a handle before `finish` cancels its query.
#[must_use = "a query runs until its handle is finished or dropped"]
pub struct QueryHandle(Handle);

enum Handle {
    Ran(RunningQuery),
    /// The glob failed to parse; nothing ran.
    RejectedAtStart {
        message: String,
    },
}

struct RunningQuery {
    /// Its pattern's.
    lead: LiteralLead,
    rx: UnboundedReceiver<MatchBatch>,
    cancel_on_drop: CancelOnDrop,
    control: RunControl,
    report: CoverageReport,
    /// The messages of the errors forwarded so far.
    errors: Vec<String>,
    /// The discovery limit the query stopped at, if it did.
    limit: Option<PrefixLimit>,
    /// Its history entry's writer; `None` for a query started without glob
    /// text. Dropped unfinished, it records the run cancelled.
    recorder: Option<Recorder>,
}

/// Cancels its run when dropped, unless disarmed.
struct CancelOnDrop(Option<RunControl>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(control) = self.0.take() {
            control.cancel();
        }
    }
}

/// One thing a running query tells its client.
#[derive(Debug)]
pub enum QueryEvent {
    /// Objects and, for a pattern ending in a delimiter, common prefixes
    /// that match; never empty. Each is sent once; none after a cancel or after the
    /// error that stopped a fail-fast query.
    Matches(Vec<PrefixResult>),
    /// Part of the keyspace could not be listed, so the results will be
    /// incomplete. Under keep-going more matches may follow; under
    /// fail-fast this is the last event.
    ListingFailed { message: String },
    /// Discovery stopped at its prefix limit, after sending the matches it
    /// held. Nothing more is discovered, so the results may be incomplete.
    /// At most one per query, and the last event.
    LimitReached(PrefixLimit),
}

/// Cancels one query from outside, through its [`RunControl`].
#[derive(Clone)]
pub struct QueryCanceller(Option<RunControl>);

impl QueryCanceller {
    pub fn cancel(&self) {
        if let Some(control) = &self.0 {
            control.cancel();
        }
    }
}

impl QueryHandle {
    /// The next event, or `None` once the query sends nothing more.
    ///
    /// Cancel-safe: the handle changes only after its channel's `recv`
    /// returns, so a `select!` that drops this future loses no event.
    pub async fn next(&mut self) -> Option<QueryEvent> {
        match &mut self.0 {
            Handle::Ran(query) => query.next().await,
            Handle::RejectedAtStart { .. } => None,
        }
    }

    /// Wait until no task of the query is left.
    #[cfg(test)]
    async fn ended(&self) {
        match &self.0 {
            Handle::Ran(query) => query.control.drained().await,
            Handle::RejectedAtStart { .. } => {}
        }
    }

    /// The literal lead of the query's pattern; `None` exactly when the
    /// glob failed to parse.
    pub fn literal_lead(&self) -> Option<&LiteralLead> {
        match &self.0 {
            Handle::Ran(query) => Some(&query.lead),
            Handle::RejectedAtStart { .. } => None,
        }
    }

    /// Why the query gets nowhere, if it doesn't.
    pub(crate) fn waits_for(&self) -> Option<Reason> {
        match &self.0 {
            Handle::Ran(query) => query.control.waits_for(),
            Handle::RejectedAtStart { .. } => None,
        }
    }

    pub fn canceller(&self) -> QueryCanceller {
        match &self.0 {
            Handle::Ran(query) => QueryCanceller(Some(query.control.clone())),
            Handle::RejectedAtStart { .. } => QueryCanceller(None),
        }
    }

    /// Read the rest of the stream, wait until no task of the query is
    /// left, and give the query's one terminal status.
    pub async fn finish(self) -> TerminalStatus {
        match self.0 {
            Handle::Ran(query) => query.finish().await,
            Handle::RejectedAtStart { message } => {
                TerminalStatus::Failed(Failure::InvalidGlob { message })
            }
        }
    }
}

impl RunningQuery {
    async fn next(&mut self) -> Option<QueryEvent> {
        loop {
            let event = match self.rx.recv().await? {
                // The matcher sends empty batches: for a listed page with no
                // match, and at the end of its fan-out, which can come after
                // a limit. An empty event tells the client nothing.
                Ok(matches) if matches.is_empty() => continue,
                Ok(matches) => {
                    if let Some(recorder) = &self.recorder {
                        recorder.add(matches.len());
                    }
                    QueryEvent::Matches(matches)
                }
                Err(ListingError::Request(e)) => {
                    let message = format!("{e:#}");
                    self.errors.push(message.clone());
                    QueryEvent::ListingFailed { message }
                }
                Err(ListingError::PrefixLimit(limit)) => {
                    self.errors.push(limit.to_string());
                    self.limit = Some(limit.clone());
                    QueryEvent::LimitReached(limit)
                }
            };
            return Some(event);
        }
    }

    async fn finish(mut self) -> TerminalStatus {
        while self.next().await.is_some() {}
        // No bound: a terminal status means no task is left, holding a
        // lease or making a request. It also means every panicked task has
        // recorded its loss.
        self.control.drained().await;
        // Disarmed only now, so a `finish` dropped while it waits still
        // cancels the query.
        self.cancel_on_drop.0 = None;
        let RunningQuery {
            lead: _,
            rx: _,
            cancel_on_drop: _,
            control,
            report,
            errors,
            limit,
            recorder,
        } = self;
        let outcome = terminal_status(control.end(), errors);
        if let Some(recorder) = recorder {
            recorder.end(&outcome);
        }
        match outcome {
            RunOutcome::Completed => TerminalStatus::Completed { report },
            RunOutcome::Cancelled => TerminalStatus::Cancelled { report },
            RunOutcome::Incomplete {
                messages,
                lost,
                unfinished,
            } => TerminalStatus::Failed(Failure::Incomplete {
                messages,
                lost,
                unfinished,
                limit,
                report,
            }),
        }
    }
}

/// How a query ended.
#[derive(Debug)]
pub enum TerminalStatus {
    Completed {
        report: CoverageReport,
    },
    /// Cancelled from outside: supersession, an explicit cancel, or the
    /// handle dropped. The report covers what it read before the cancel.
    Cancelled {
        report: CoverageReport,
    },
    Failed(Failure),
}

/// Why a query failed.
#[derive(Debug)]
pub enum Failure {
    /// The glob didn't parse; nothing was listed.
    InvalidGlob { message: String },
    /// Part of the keyspace could not be listed; the results are
    /// incomplete.
    Incomplete {
        messages: Vec<String>,
        /// What panicked tasks lost. A loss is not also worded into
        /// `messages`.
        lost: Vec<Lost>,
        /// What S3 gave no answer for, of a run that gave up for that. It isn't
        /// worded into `messages` either.
        unfinished: Option<Unfinished>,
        /// The discovery limit the query stopped at, if it did.
        limit: Option<PrefixLimit>,
        report: CoverageReport,
    },
}

/// How a query that ran ended. It has no invalid-glob outcome: that comes
/// only from a query rejected at the start.
#[derive(Debug, PartialEq, Eq)]
enum RunOutcome {
    Completed,
    Cancelled,
    Incomplete {
        messages: Vec<String>,
        lost: Vec<Lost>,
        unfinished: Option<Unfinished>,
    },
}

/// The one decider for a run's outcome, from its `RunEnd` and the errors
/// forwarded. A task's loss fails the run whatever stopped it: a panic is
/// a defect, and `Cancelled` would hide it. Otherwise the first stop wins,
/// so a cancel after a fail-fast stop leaves the query incomplete, and a
/// fail-fast report after a cancel leaves it cancelled.
fn terminal_status(end: RunEnd, messages: Vec<String>) -> RunOutcome {
    let unfinished = (end.cause() == StopCause::NoAnswer).then(|| end.unfinished().clone());
    let (cause, lost) = end.into_parts();
    match cause {
        StopCause::Cancelled if lost.is_empty() => RunOutcome::Cancelled,
        StopCause::None if lost.is_empty() && messages.is_empty() => RunOutcome::Completed,
        StopCause::Cancelled | StopCause::FailFast(_) | StopCause::NoAnswer | StopCause::None => {
            RunOutcome::Incomplete {
                messages,
                lost,
                unfinished,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use assert2::check;

    use super::*;
    use crate::listing::fake::FakeKeyspace;
    use crate::run_control::FailureKind;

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
    fn age_at_saturates_at_zero() {
        check!(at(10).age_at(at(70)) == Duration::from_secs(60));
        check!(at(70).age_at(at(10)) == Duration::ZERO);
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
    /// it completes. The second is a parsed glob or one that fails to
    /// parse: a rejected glob supersedes like any query, runs nothing, and
    /// ends `Failed(InvalidGlob)`.
    #[tokio::test]
    async fn supersession_policy_decides_whether_a_new_query_cancels_the_last() {
        for (supersession, first_cancelled) in [
            (Supersession::CancelPrevious, true),
            (Supersession::RunConcurrently, false),
        ] {
            for second_glob in ["a/*", "a/{b"] {
                let case = format!("{supersession:?}, then {second_glob:?}");
                let fake = FakeKeyspace::new(["a/1", "a/2"], 1);
                let session = Session::new(
                    Arc::new(PassThrough::new(fake, Arc::new(Epoch))),
                    SessionOptions {
                        supersession,
                        error_policy: ErrorPolicy::KeepGoing,
                    },
                );
                let first = session.query_glob("a/*", &glob_options());
                let second = session.query_glob(second_glob, &glob_options());
                let first = first.finish().await;
                check!(
                    matches!(first, TerminalStatus::Cancelled { .. }) == first_cancelled,
                    "{case}: {first:?}"
                );
                match (second_glob, second.finish().await) {
                    ("a/*", TerminalStatus::Completed { .. }) => {}
                    ("a/{b", TerminalStatus::Failed(Failure::InvalidGlob { message })) => {
                        check!(!message.is_empty(), "{case}");
                    }
                    (_, status) => panic!("{case}: {status:?}"),
                }
            }
        }
    }

    /// A lead for a query launched without a pattern.
    fn some_lead() -> LiteralLead {
        let matcher = glob_options().matcher("a").unwrap();
        matcher.literal_lead().clone()
    }

    fn glob_options() -> GlobOptions {
        GlobOptions {
            delimiter: '/',
            cross_delim: false,
            max_prefixes: NonZeroUsize::MIN.saturating_add(9999),
            min_prefixes: 0,
            max_parallelism: 4,
        }
    }

    fn session_over<C: SessionCache>(
        cache: C,
        supersession: Supersession,
        error_policy: ErrorPolicy,
    ) -> Session<C> {
        Session::new(
            Arc::new(cache),
            SessionOptions {
                supersession,
                error_policy,
            },
        )
    }

    /// Every event of a query, then its terminal status.
    async fn run(mut handle: QueryHandle) -> (Vec<QueryEvent>, TerminalStatus) {
        let mut events = Vec::new();
        while let Some(event) = handle.next().await {
            events.push(event);
        }
        (events, handle.finish().await)
    }

    fn keys(events: &[QueryEvent]) -> Vec<String> {
        let mut keys: Vec<String> = events
            .iter()
            .filter_map(|e| match e {
                QueryEvent::Matches(m) => Some(m.iter().map(PrefixResult::key)),
                QueryEvent::ListingFailed { .. } | QueryEvent::LimitReached(_) => None,
            })
            .flatten()
            .collect();
        keys.sort();
        keys
    }

    /// A latch a page request blocks its thread on, so the task cannot be
    /// dropped while it waits: it is mid-poll.
    #[derive(Default)]
    struct Latch {
        open: parking_lot::Mutex<bool>,
        opened: parking_lot::Condvar,
    }

    impl Latch {
        fn open(&self) {
            *self.open.lock() = true;
            self.opened.notify_all();
        }

        fn wait(&self) {
            let mut open = self.open.lock();
            while !*open {
                self.opened.wait(&mut open);
            }
        }
    }

    /// How a gated page request waits to be let through.
    enum Hold {
        /// Awaits: a cancel drops the request at once.
        Await(Arc<tokio::sync::Notify>),
        /// Blocks its thread mid-poll: a cancel can't drop it until the
        /// latch opens.
        Block(Arc<Latch>),
    }

    /// A fake whose page request number `park_at` (counting from 0) tells
    /// `reached` and then holds. Only requests that get through reach the
    /// fake, so the fake's log holds exactly the pages delivered.
    struct Gate {
        fake: FakeKeyspace,
        calls: std::sync::atomic::AtomicUsize,
        park_at: usize,
        reached: Arc<tokio::sync::Notify>,
        hold: Hold,
    }

    impl Gate {
        fn new(
            fake: &FakeKeyspace,
            park_at: usize,
            hold: Hold,
        ) -> (Self, Arc<tokio::sync::Notify>) {
            let reached = Arc::new(tokio::sync::Notify::new());
            let gate = Self {
                fake: fake.clone(),
                calls: std::sync::atomic::AtomicUsize::new(0),
                park_at,
                reached: Arc::clone(&reached),
                hold,
            };
            (gate, reached)
        }
    }

    impl PageSource for Gate {
        async fn list_page(
            &self,
            request: &crate::listing::PageRequest,
        ) -> Result<crate::listing::RawPage, crate::listing::PageError> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == self.park_at {
                self.reached.notify_one();
                match &self.hold {
                    Hold::Await(release) => release.notified().await,
                    Hold::Block(latch) => latch.wait(),
                }
            }
            self.fake.list_page(request).await
        }

        async fn head_object(
            &self,
            key: &str,
        ) -> Result<Option<S3Object>, crate::listing::PageError> {
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &BucketIdentity {
            self.fake.identity()
        }
    }

    /// A fake whose listing of `prefix` panics, as a defect in the code
    /// that serves it would.
    struct PanicListing {
        fake: FakeKeyspace,
        prefix: &'static str,
    }

    impl PageSource for PanicListing {
        async fn list_page(
            &self,
            request: &crate::listing::PageRequest,
        ) -> Result<crate::listing::RawPage, crate::listing::PageError> {
            if request.prefix == self.prefix && request.delimiter.is_none() {
                panic!("listing {} panicked", self.prefix);
            }
            self.fake.list_page(request).await
        }

        async fn head_object(
            &self,
            key: &str,
        ) -> Result<Option<S3Object>, crate::listing::PageError> {
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &BucketIdentity {
            self.fake.identity()
        }
    }

    fn src_keys() -> Vec<String> {
        (0..10).map(|i| format!("src/{i:02}")).collect()
    }

    fn reason_held(report: &CoverageReport) -> bool {
        report
            .entries()
            .iter()
            .any(|e| e.reason == EntryReason::Cache(Recording::LeaseHeld))
    }

    /// AC 4: a query cancelled between pages, finished, and re-issued
    /// Resumes, and asks the fake for none of the pages it was delivered.
    /// `finish` waits until the cancelled query has no task, so the
    /// re-issue never meets its lease.
    #[tokio::test]
    async fn a_cancelled_query_reissued_resumes_and_requests_no_delivered_page_again() {
        let fake = FakeKeyspace::new(src_keys(), 1);
        let release = Arc::new(tokio::sync::Notify::new());
        // Request 0 is discovery's existence check of `src/`; 1 and 2 are
        // the listing's first two pages; 3 is held.
        let (gate, reached) = Gate::new(&fake, 3, Hold::Await(Arc::clone(&release)));
        let session = session_over(
            crate::cache::Cache::new(gate, Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        );
        let first = session.query_glob("src/**", &glob_options());
        reached.notified().await;
        first.canceller().cancel();
        let (events, status) = run(first).await;
        let TerminalStatus::Cancelled { report } = status else {
            panic!("{status:?}");
        };
        // The cancelled query's partial results have an age.
        check!(report.oldest_listed_at().is_some());
        check!(keys(&events) == vec!["src/00", "src/01"]);
        let delivered = fake.requests();
        check!(delivered.len() == 3, "{delivered:?}");

        let (events, status) = run(session.query_glob("src/**", &glob_options())).await;
        let TerminalStatus::Completed { report } = status else {
            panic!("{status:?}");
        };
        check!(keys(&events) == src_keys());
        let again = &fake.requests()[delivered.len()..];
        check!(again.iter().all(|r| !delivered.contains(r)), "{again:?}");
        check!(
            report.entries().iter().any(|e| e.mode == ServeMode::Resume),
            "{:?}",
            report.entries()
        );
        check!(!reason_held(&report));
    }

    /// The drain wait: a refinement started while the superseded query's
    /// task is mid-poll, holding its lease, plans only once that task has
    /// dropped, so it Resumes and never meets `LeaseHeld`. The old task blocks its
    /// thread on a latch, which opens when the new root task enters its
    /// drain wait, or once the new query has finished, whichever comes
    /// first: with the wait removed, the new query plans at once against
    /// the held lease, finishes, then lets the old task go, and this fails
    /// rather than hangs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_refinement_waits_for_the_superseded_query_to_drop_its_lease() {
        let fake = FakeKeyspace::new(src_keys(), 1);
        let latch = Arc::new(Latch::default());
        let (gate, reached) = Gate::new(&fake, 3, Hold::Block(Arc::clone(&latch)));
        let session = session_over(
            crate::cache::Cache::new(gate, Arc::new(Epoch)),
            Supersession::CancelPrevious,
            ErrorPolicy::KeepGoing,
        );
        let in_wait = Arc::clone(&latch);
        session.set_on_drain_wait(Arc::new(move || in_wait.open()));
        // Real time on a multi-thread runtime: a bound far above any
        // scheduler stall, so only a missing wait can make this fail.
        session.set_drain_bound(Duration::from_secs(10));
        let first = session.query_glob("src/**", &glob_options());
        reached.notified().await;
        let second = session.query_glob("src/**", &glob_options());
        let second = tokio::time::timeout(Duration::from_secs(10), run(second)).await;
        latch.open();
        let (events, status) = second.unwrap();
        let TerminalStatus::Completed { report } = status else {
            panic!("{status:?}");
        };
        check!(keys(&events) == src_keys());
        check!(!reason_held(&report), "{:?}", report.entries());
        // The old query's lease was gone when the refinement planned, so it
        // Resumed the record the old query left Open.
        let listing = report.entries().into_iter().find(|e| {
            e.question
                == Question::Listing {
                    prefix: "src/".to_owned(),
                    delimiter: None,
                }
        });
        check!(
            listing.map(|e| e.mode) == Some(ServeMode::Resume),
            "{:?}",
            report.entries()
        );
        check!(let TerminalStatus::Cancelled { .. } = first.finish().await);
    }

    /// AC 3: under keep-going, a failed prefix ends the query `Failed`,
    /// and its siblings' matches are still delivered.
    #[tokio::test]
    async fn keep_going_delivers_siblings_of_a_failed_prefix() {
        let all = ["a/1", "b/1", "c/1"];
        let probe = FakeKeyspace::new(all, 1);
        let (_, status) = run(session_over(
            PassThrough::new(probe.clone(), Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        )
        .query_glob("*/1", &glob_options()))
        .await;
        check!(let TerminalStatus::Completed { .. } = status);
        let target = probe
            .requests()
            .into_iter()
            .find(|r| matches!(r, crate::listing::fake::FakeRequest::List(req) if req.prefix.starts_with("b")))
            .unwrap();

        let fake = FakeKeyspace::new(all, 1);
        fake.fail_request(&target).unwrap();
        let (events, status) = run(session_over(
            PassThrough::new(fake.clone(), Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        )
        .query_glob("*/1", &glob_options()))
        .await;
        check!(fake.pending_faults() == 0);
        check!(keys(&events) == vec!["a/1", "c/1"]);
        let failures: Vec<&str> = events
            .iter()
            .filter_map(|e| match e {
                QueryEvent::ListingFailed { message } => Some(message.as_str()),
                QueryEvent::Matches(_) | QueryEvent::LimitReached(_) => None,
            })
            .collect();
        check!(failures.len() == 1);
        check!(failures.iter().all(|m| m.contains("b/")), "{failures:?}");
        let TerminalStatus::Failed(Failure::Incomplete {
            messages, limit, ..
        }) = status
        else {
            panic!("{status:?}");
        };
        check!(messages.len() == 1);
        check!(limit.is_none());
    }

    /// The discovery limit, under either policy: the held matches, then one
    /// `LimitReached` as the last event, and the query ends `Failed` with
    /// the limit.
    #[tokio::test]
    async fn a_discovery_limit_is_the_last_event_and_fails_the_query() {
        for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
            let fake = FakeKeyspace::new(["a/x", "b/x", "c/x"], 10);
            let mut options = glob_options();
            options.max_prefixes = NonZeroUsize::MIN;
            let (events, status) = run(session_over(
                PassThrough::new(fake, Arc::new(Epoch)),
                Supersession::RunConcurrently,
                policy,
            )
            .query_glob("*/x", &options))
            .await;
            let Some(QueryEvent::LimitReached(last)) = events.last() else {
                panic!("{policy:?}: {events:?}");
            };
            check!(last.limit() == NonZeroUsize::MIN, "{policy:?}");
            let limits = events
                .iter()
                .filter(|e| matches!(e, QueryEvent::LimitReached(_)))
                .count();
            check!(limits == 1, "{policy:?}");
            let TerminalStatus::Failed(Failure::Incomplete { limit, .. }) = status else {
                panic!("{policy:?}: {status:?}");
            };
            check!(
                limit.map(|l| l.limit()) == Some(NonZeroUsize::MIN),
                "{policy:?}"
            );
        }
    }

    /// Raising the limit over the same cache: the re-run's results are an
    /// uncached run's at that limit, and it asks for no page the stopped run
    /// received and skips none it needs. One case per place discovery can
    /// stop (ARCHITECTURE.md § TUI § The limit control).
    ///
    /// The requests are compared with a cold cache's, not with the uncached
    /// run's: one cached run already answers some of its own questions.
    #[tokio::test]
    async fn a_raised_limit_requests_only_what_the_stopped_run_did_not_receive() {
        use crate::cache::Cache;
        use crate::listing::PageRequest;
        use crate::listing::fake::FakeRequest;
        use crate::listing::parked::Parked;

        /// `b/`'s second page, so its scan is aborted with one received.
        fn park_late_b(request: &PageRequest, _n: usize) -> bool {
            request.prefix == "b/" && request.position.is_some()
        }
        fn sorted(fake: &FakeKeyspace) -> Vec<String> {
            let mut requests: Vec<String> = fake
                .requests()
                .iter()
                .map(|r: &FakeRequest| format!("{r:?}"))
                .collect();
            requests.sort();
            requests
        }
        let limited = |max: usize| GlobOptions {
            max_prefixes: NonZeroUsize::new(max).unwrap(),
            ..glob_options()
        };
        // (glob, keys, whether the stopped run made requests, whether the
        // re-run resumes a listing)
        let cases: [(&str, &[&str], bool, bool); 5] = [
            // An `Any` whose output is spent, with a scan aborted.
            (
                "{a,b}/*/*",
                &["a/1/x", "a/2/x", "a/3/x", "b/1/x", "b/2/x"],
                true,
                true,
            ),
            // The same, before a `**`.
            ("a/*/**", &["a/1/x", "a/2/x", "a/3/x"], true, false),
            // Appends after an `Any`.
            ("*/x", &["d0/x", "d1/x", "d2/x", "d3/y"], true, false),
            // A simple append: nothing is asked before it stops.
            (
                "{d0,d1,d2,d3}/*",
                &["d0/x", "d1/x", "d2/x", "d3/x"],
                false,
                false,
            ),
            // A scanning `Any` over a set held unchecked.
            (
                "*{q,b/x}*",
                &["q", "ab/k", "cb/k", "d/k", "e/k", "f/k"],
                true,
                false,
            ),
        ];
        for (glob, all, requested, resumes) in cases {
            let keyspace = || FakeKeyspace::new(all.iter().copied(), 1);

            let fake = keyspace();
            let (parked, reached, release) = Parked::new(&fake, park_late_b);
            let session = session_over(
                Cache::new(parked, Arc::new(Epoch)),
                Supersession::CancelPrevious,
                ErrorPolicy::KeepGoing,
            );
            let (_, status) = run(session.query_glob(glob, &limited(2))).await;
            check!(
                let TerminalStatus::Failed(Failure::Incomplete { limit: Some(_), .. }) = status,
                "{glob}"
            );
            check!(fake.requests().is_empty() != requested, "{glob}");
            check!(
                reached.load(std::sync::atomic::Ordering::SeqCst) == usize::from(resumes),
                "{glob}"
            );
            release.cancel();
            let (events, status) = run(session.query_glob(glob, &limited(20))).await;
            let TerminalStatus::Completed { report } = status else {
                panic!("{glob}: {status:?}");
            };
            check!(
                report.entries().iter().any(|e| e.mode == ServeMode::Resume) == resumes,
                "{glob}: {:?}",
                report.entries()
            );

            let (uncached, status) = run(session_over(
                PassThrough::new(keyspace(), Arc::new(Epoch)),
                Supersession::CancelPrevious,
                ErrorPolicy::KeepGoing,
            )
            .query_glob(glob, &limited(20)))
            .await;
            check!(let TerminalStatus::Completed { .. } = status);
            check!(!keys(&uncached).is_empty(), "{glob}");
            check!(keys(&events) == keys(&uncached), "{glob}");

            let cold = keyspace();
            let (_, status) = run(session_over(
                Cache::new(cold.clone(), Arc::new(Epoch)),
                Supersession::CancelPrevious,
                ErrorPolicy::KeepGoing,
            )
            .query_glob(glob, &limited(20)))
            .await;
            check!(let TerminalStatus::Completed { .. } = status);
            check!(sorted(&fake) == sorted(&cold), "{glob}");
        }
    }

    /// The root task's own `Err` goes through the run's `MatchSender`: a
    /// `ListingFailed` event and a listing failure reported to
    /// `RunControl`. Under fail-fast that report stops the run and is the
    /// last event, and a cancel landing while a task is still live leaves
    /// the stop cause `FailFast` (the first stop wins), so the query ends
    /// `Failed`.
    #[tokio::test]
    async fn the_root_tasks_error_is_an_event_and_reaches_run_control() {
        for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
            let session = session_over(
                PassThrough::new(FakeKeyspace::new(["a"], 1), Arc::new(Epoch)),
                Supersession::RunConcurrently,
                policy,
            );
            let mut handle = session.launch(None, some_lead(), |_, tx| async move {
                tx.send_matches(vec![PrefixResult::Prefix("a/".to_owned())]);
                Err(anyhow::anyhow!("the matcher gave up"))
            });
            let Some(control) = handle.canceller().0 else {
                panic!("a launched query has a run");
            };
            let mut events = Vec::new();
            while let Some(event) = handle.next().await {
                events.push(event);
            }
            check!(
                let Some(QueryEvent::ListingFailed { .. }) = events.last(),
                "{policy:?}: {events:?}"
            );
            check!(keys(&events) == vec!["a/"], "{policy:?}");
            match policy {
                ErrorPolicy::KeepGoing => {
                    check!(control.end().into_parts().0 == StopCause::None);
                }
                ErrorPolicy::FailFast => {
                    check!(
                        control.end().into_parts().0 == StopCause::FailFast(FailureKind::Listing)
                    );
                    // A task held live, so the cancel meets a running run,
                    // not an ended one.
                    let live = control.hold_task();
                    control.cancel();
                    check!(
                        control.end().into_parts().0 == StopCause::FailFast(FailureKind::Listing)
                    );
                    drop(live);
                }
            }
            let TerminalStatus::Failed(Failure::Incomplete { messages, .. }) =
                handle.finish().await
            else {
                panic!("{policy:?}");
            };
            check!(
                messages == vec!["the matcher gave up".to_owned()],
                "{policy:?}"
            );
        }
    }

    /// A panic in the root task ends the query `Failed`, naming the rest
    /// of the query as lost, and carries no payload.
    #[tokio::test]
    async fn a_root_task_panic_fails_the_query() {
        let session = session_over(
            PassThrough::new(FakeKeyspace::new(["a"], 1), Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        );
        let handle = session.launch(None, some_lead(), |_, _| async move {
            if std::hint::black_box(true) {
                panic!("payload-with-user-data");
            }
            Ok(())
        });
        let (_, status) = run(handle).await;
        let TerminalStatus::Failed(Failure::Incomplete { messages, lost, .. }) = status else {
            panic!("{status:?}");
        };
        check!(messages == Vec::<String>::new());
        check!(lost == vec![Lost::Query]);
    }

    /// A listing task that panics fails the query, naming the subtree it
    /// lost, under either policy; the other prefixes' matches still
    /// arrive, because a panic fires no token.
    #[tokio::test]
    async fn a_panicked_listing_task_fails_the_query_and_names_its_subtree() {
        for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
            let fake = FakeKeyspace::new(["a/1", "b/1", "c/1"], 1);
            let source = PanicListing {
                fake: fake.clone(),
                prefix: "b/",
            };
            let (events, status) = run(session_over(
                PassThrough::new(source, Arc::new(Epoch)),
                Supersession::RunConcurrently,
                policy,
            )
            .query_glob("*/**", &glob_options()))
            .await;
            check!(keys(&events) == vec!["a/1", "c/1"], "{policy:?}");
            let TerminalStatus::Failed(Failure::Incomplete {
                messages,
                lost,
                limit,
                ..
            }) = status
            else {
                panic!("{policy:?}: {status:?}");
            };
            check!(messages == Vec::<String>::new(), "{policy:?}");
            check!(
                lost == vec![Lost::Subtree(fake.identity().uri("b/"))],
                "{policy:?}"
            );
            check!(limit.is_none(), "{policy:?}");
        }
    }

    /// A loss fails the run even when it was also cancelled: `Cancelled`
    /// would tell the client it stopped the query itself, and hide the
    /// defect.
    #[test]
    fn a_loss_beats_a_cancel() {
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        // A task live, so the cancel stops the run rather than ending it.
        let live = control.hold_task();
        control.cancel();
        #[expect(
            clippy::disallowed_methods,
            reason = "records a panic as the spawn helper would, after the cancel"
        )]
        control.listing_token().record_panic(Lost::Query);
        drop(live);
        check!(control.end().into_parts().0 == StopCause::Cancelled);
        check!(
            terminal_status(control.end(), Vec::new())
                == RunOutcome::Incomplete {
                    messages: Vec::new(),
                    lost: vec![Lost::Query],
                    unfinished: None,
                }
        );
    }

    /// A query whose tasks are all gone keeps its outcome when a new query
    /// supersedes it or its canceller fires, before its client calls
    /// `finish`: here a keep-going failure stays `Failed` with its message.
    #[tokio::test]
    async fn an_ended_query_keeps_its_outcome_when_superseded() {
        let fake = FakeKeyspace::new(["a/1"], 1);
        fake.fail_page("a/", None, None, 0);
        let session = session_over(
            PassThrough::new(fake.clone(), Arc::new(Epoch)),
            Supersession::CancelPrevious,
            ErrorPolicy::KeepGoing,
        );
        let mut first = session.query_glob("a/**", &glob_options());
        let mut events = Vec::new();
        while let Some(event) = first.next().await {
            events.push(event);
        }
        check!(fake.pending_faults() == 0, "{:?}", fake.requests());
        first.ended().await;
        first.canceller().cancel();
        let second = session.query_glob("a/**", &glob_options());
        let TerminalStatus::Failed(Failure::Incomplete { messages, .. }) = first.finish().await
        else {
            panic!("the ended query lost its outcome");
        };
        check!(messages.len() == 1);
        check!(let TerminalStatus::Completed { .. } = second.finish().await);
    }

    /// Dropping a handle before `finish` cancels its query: a listing held
    /// on a page requests nothing more once let through.
    #[tokio::test]
    async fn dropping_an_unfinished_handle_cancels_its_query() {
        let fake = FakeKeyspace::new(src_keys(), 1);
        let release = Arc::new(tokio::sync::Notify::new());
        let (gate, reached) = Gate::new(&fake, 3, Hold::Await(Arc::clone(&release)));
        let session = session_over(
            PassThrough::new(gate, Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        );
        let handle = session.query_glob("src/**", &glob_options());
        let control = handle.canceller();
        reached.notified().await;
        drop(handle);
        release.notify_one();
        let Some(control) = control.0 else {
            panic!("a parsed glob has a run");
        };
        control.drained().await;
        check!(control.end().into_parts().0 == StopCause::Cancelled);
        check!(fake.requests().len() == 3, "{:?}", fake.requests());
    }

    // --- the history (ARCHITECTURE.md § TUI § History, rows H1-H14) ---

    fn shown(session: &Session<impl SessionCache>) -> Vec<(String, RunState, usize)> {
        session
            .history()
            .iter()
            .map(|e| (e.glob().to_owned(), e.state(), e.matches()))
            .collect()
    }

    fn ab_session() -> Session<PassThrough<FakeKeyspace>> {
        session_over(
            PassThrough::new(FakeKeyspace::new(["a/1", "a/2", "b/1"], 1), Arc::new(Epoch)),
            Supersession::CancelPrevious,
            ErrorPolicy::KeepGoing,
        )
    }

    /// H1, H2, H4, H5: a run starts `Listing` at the top, counts what its
    /// `next()` returns, and ends with its outcome and age; a glob run again
    /// keeps its entry and id and moves to the top. H8: `finish` consumed
    /// the recorder, so its drop wrote nothing over `Complete`.
    #[tokio::test]
    async fn the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top() {
        let session = ab_session();
        check!(session.history().is_empty());
        let a = session.query_glob("a/*", &glob_options());
        check!(shown(&session) == [("a/*".to_owned(), RunState::Listing, 0)]);
        check!(session.history()[0].listed_at() == None);
        let (events, _) = run(a).await;
        let a_matches = keys(&events).len();
        check!(a_matches == 2);
        check!(shown(&session) == [("a/*".to_owned(), RunState::Complete, a_matches)]);
        check!(session.history()[0].listed_at() == Some(at(0)));
        check!(session.history()[0].annotation() == None);
        let a_id = session.history()[0].id();
        let (events, _) = run(session.query_glob("b/*", &glob_options())).await;
        let b_matches = keys(&events).len();
        check!(
            shown(&session)
                == [
                    ("b/*".to_owned(), RunState::Complete, b_matches),
                    ("a/*".to_owned(), RunState::Complete, a_matches),
                ]
        );
        let again = session.query_glob("a/*", &glob_options());
        check!(
            shown(&session)
                == [
                    ("a/*".to_owned(), RunState::Listing, 0),
                    ("b/*".to_owned(), RunState::Complete, b_matches),
                ]
        );
        check!(session.history()[0].id() == a_id);
        check!(session.history()[0].id() != session.history()[1].id());
        let (events, _) = run(again).await;
        check!(shown(&session)[0] == ("a/*".to_owned(), RunState::Complete, keys(&events).len()));
    }

    /// H3: a glob that fails to parse supersedes, but creates and changes
    /// no entry.
    #[tokio::test]
    async fn an_invalid_glob_leaves_the_history_alone() {
        let session = ab_session();
        run(session.query_glob("a/*", &glob_options())).await;
        let before = session.history();
        let (_, status) = run(session.query_glob("{", &glob_options())).await;
        check!(let TerminalStatus::Failed(Failure::InvalidGlob { .. }) = status);
        check!(session.history() == before);
    }

    /// H6: a handle dropped mid-listing marks its run cancelled, with the
    /// age of what it had read.
    #[tokio::test]
    async fn dropping_a_handle_marks_its_run_cancelled() {
        let fake = FakeKeyspace::new(src_keys(), 1);
        let release = Arc::new(tokio::sync::Notify::new());
        let (gate, reached) = Gate::new(&fake, 3, Hold::Await(Arc::clone(&release)));
        let session = session_over(
            PassThrough::new(gate, Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        );
        let handle = session.query_glob("src/**", &glob_options());
        reached.notified().await;
        check!(session.history()[0].state() == RunState::Listing);
        drop(handle);
        let entry = &session.history()[0];
        check!(entry.state() == RunState::Incomplete(Partial::Cancelled));
        check!(entry.listed_at() == Some(at(0)));
        release.notify_one();
    }

    /// How the older run of `a_superseded_run_never_overwrites_the_newer_one`
    /// ends, after the newer one completed.
    #[derive(Debug, Clone, Copy)]
    enum OlderEnd {
        /// Its matches arrive (stale adds), then it completes.
        Completed,
        Cancelled,
        /// A page fails after some matches arrived.
        Incomplete,
        /// Its handle is dropped unfinished.
        Dropped,
    }

    /// H7: an older run of the same glob that adds or ends after the newer
    /// one started changes nothing, however it ends. The keyspace grows
    /// after the newer run, so an older run that wrote would show more
    /// matches.
    #[tokio::test]
    async fn a_superseded_run_never_overwrites_the_newer_one() {
        let mut overwritten = Vec::new();
        for end in [
            OlderEnd::Completed,
            OlderEnd::Cancelled,
            OlderEnd::Incomplete,
            OlderEnd::Dropped,
        ] {
            let fake = FakeKeyspace::new(src_keys(), 1);
            let release = Arc::new(tokio::sync::Notify::new());
            let (gate, reached) = Gate::new(&fake, 0, Hold::Await(Arc::clone(&release)));
            let session = session_over(
                PassThrough::new(gate, Arc::new(Epoch)),
                Supersession::RunConcurrently,
                ErrorPolicy::KeepGoing,
            );
            let older = session.query_glob("src/**", &glob_options());
            reached.notified().await;
            let (events, status) = run(session.query_glob("src/**", &glob_options())).await;
            check!(let TerminalStatus::Completed { .. } = status);
            let newer = (RunState::Complete, keys(&events).len());
            check!(newer.1 > 0);
            fake.insert("src/98");
            fake.insert("src/99");
            match end {
                OlderEnd::Completed => {
                    release.notify_one();
                    let (events, status) = run(older).await;
                    check!(let TerminalStatus::Completed { .. } = status);
                    check!(keys(&events).len() > newer.1, "the older run added matches");
                }
                OlderEnd::Cancelled => {
                    older.canceller().cancel();
                    release.notify_one();
                    check!(let TerminalStatus::Cancelled { .. } = older.finish().await);
                }
                OlderEnd::Incomplete => {
                    fake.fail_page("src/", None, None, 3);
                    release.notify_one();
                    let (events, status) = run(older).await;
                    check!(let TerminalStatus::Failed(Failure::Incomplete { .. }) = status);
                    check!(!keys(&events).is_empty(), "the older run added matches");
                }
                OlderEnd::Dropped => {
                    drop(older);
                    release.notify_one();
                }
            }
            let history = session.history();
            check!(history.len() == 1);
            let got = (history[0].state(), history[0].matches());
            if got != newer {
                overwritten.push((end, got, newer));
            }
        }
        check!(
            overwritten.is_empty(),
            "(older end, entry, newer run): {overwritten:?}"
        );
    }

    // --- folding empty entries (rows H9 and H10) ---

    const CANCELLED: RunState = RunState::Incomplete(Partial::Cancelled);
    const FAILED: RunState = RunState::Incomplete(Partial::Failed);

    /// A session over `keys`, one per page, whose queries run side by side.
    fn concurrent_session(
        source: impl PageSource + 'static,
    ) -> Session<PassThrough<impl PageSource + 'static>> {
        session_over(
            PassThrough::new(source, Arc::new(Epoch)),
            Supersession::RunConcurrently,
            ErrorPolicy::KeepGoing,
        )
    }

    /// Run `glob` to its end; the number of matches it sent.
    async fn list(session: &Session<impl SessionCache>, glob: &str) -> usize {
        let (events, _) = run(session.query_glob(glob, &glob_options())).await;
        keys(&events).len()
    }

    /// Run `glob` cancelled before its first page, so it ends
    /// `Incomplete(Cancelled)` with 0 matches.
    async fn cancel(session: &Session<impl SessionCache>, glob: &str) {
        let handle = session.query_glob(glob, &glob_options());
        handle.canceller().cancel();
        check!(let TerminalStatus::Cancelled { .. } = handle.finish().await);
    }

    /// The typist's case: `logs/2025`, backspaced to `logs/202`, then
    /// `logs/2024*`, leaves only the match.
    #[tokio::test]
    async fn typing_through_non_matches_leaves_only_the_match() {
        let session = concurrent_session(FakeKeyspace::new(["logs/2024-01", "logs/2024-02"], 1));
        for glob in ["logs/2025", "logs/202"] {
            check!(list(&session, glob).await == 0, "{glob}");
        }
        check!(list(&session, "logs/2024*").await == 2);
        check!(shown(&session) == [("logs/2024*".to_owned(), RunState::Complete, 2)]);
    }

    /// Two non-matches in a row: the newer one stays, being newer than
    /// every settled entry, and the older one goes.
    #[tokio::test]
    async fn a_streak_of_non_matches_keeps_the_newest() {
        let session = ab_session();
        list(&session, "c/*").await;
        check!(shown(&session) == [("c/*".to_owned(), RunState::Complete, 0)]);
        list(&session, "d/*").await;
        check!(shown(&session) == [("d/*".to_owned(), RunState::Complete, 0)]);
    }

    /// A non-match ends while a newer run still lists: no settled run is
    /// newer than it, so it stays.
    #[tokio::test]
    async fn an_unsettled_newer_run_keeps_the_non_match() {
        let fake = FakeKeyspace::new(["a/1", "a/2", "b/1"], 1);
        let release = Arc::new(tokio::sync::Notify::new());
        let (gate, reached) = Gate::new(&fake, 1, Hold::Await(Arc::clone(&release)));
        let session = concurrent_session(gate);
        let mut empty = session.query_glob("c/*", &glob_options());
        while empty.next().await.is_some() {}
        let newer = session.query_glob("a/?", &glob_options());
        reached.notified().await;
        check!(let TerminalStatus::Completed { .. } = empty.finish().await);
        check!(
            shown(&session)
                == [
                    ("a/?".to_owned(), RunState::Listing, 0),
                    ("c/*".to_owned(), RunState::Complete, 0),
                ]
        );
        release.notify_one();
        run(newer).await;
    }

    /// H9 for the run that ends, and H10. `b/?`'s older run parks; a newer
    /// one is cancelled, `a/?` settles, and only then does the cancelled
    /// run end: empty, with a settled run newer than it, it removes its own
    /// entry. The parked run then sends matches and completes, and its
    /// writes find no entry.
    #[tokio::test]
    async fn an_empty_run_ending_after_a_newer_settled_run_removes_itself() {
        let fake = FakeKeyspace::new(["a/1", "a/2", "b/1"], 1);
        let release = Arc::new(tokio::sync::Notify::new());
        let (gate, reached) = Gate::new(&fake, 0, Hold::Await(Arc::clone(&release)));
        let session = concurrent_session(gate);
        let parked = session.query_glob("b/?", &glob_options());
        reached.notified().await;
        let cancelled = session.query_glob("b/?", &glob_options());
        cancelled.canceller().cancel();
        check!(list(&session, "a/?").await == 2);
        check!(
            shown(&session)
                == [
                    ("a/?".to_owned(), RunState::Complete, 2),
                    ("b/?".to_owned(), RunState::Listing, 0),
                ]
        );
        check!(let TerminalStatus::Cancelled { .. } = cancelled.finish().await);
        check!(shown(&session) == [("a/?".to_owned(), RunState::Complete, 2)]);
        release.notify_one();
        let (events, status) = run(parked).await;
        check!(let TerminalStatus::Completed { .. } = status);
        check!(
            !keys(&events).is_empty(),
            "the removed entry's run added matches"
        );
        check!(shown(&session) == [("a/?".to_owned(), RunState::Complete, 2)]);
    }

    /// A run cancelled before its first match, of a glob that never
    /// matched, is typing noise: a later settled run folds it away.
    #[tokio::test]
    async fn a_cancelled_run_that_never_matched_folds_away() {
        let session = ab_session();
        cancel(&session, "b/?").await;
        check!(shown(&session) == [("b/?".to_owned(), CANCELLED, 0)]);
        list(&session, "a/?").await;
        check!(shown(&session) == [("a/?".to_owned(), RunState::Complete, 2)]);
    }

    /// `b/?` matched once; its re-run, cancelled at 0 matches, keeps the
    /// entry past a later settled run.
    #[tokio::test]
    async fn a_cancelled_rerun_of_an_entry_that_matched_stays() {
        let session = ab_session();
        check!(list(&session, "b/?").await == 1);
        cancel(&session, "b/?").await;
        list(&session, "a/?").await;
        check!(
            shown(&session)
                == [
                    ("a/?".to_owned(), RunState::Complete, 2),
                    ("b/?".to_owned(), CANCELLED, 0),
                ]
        );
    }

    /// A run that fails with 0 matches settles, so it folds the non-match
    /// before it, but is never empty itself: a later settled run keeps it.
    #[tokio::test]
    async fn a_failed_empty_run_folds_older_ones_and_stays() {
        let fake = FakeKeyspace::new(["a/1", "a/2", "b/1"], 1);
        fake.fail_page("a/", Some("/"), None, 0);
        let session = concurrent_session(fake);
        list(&session, "c/*").await;
        list(&session, "a/?").await;
        check!(shown(&session) == [("a/?".to_owned(), FAILED, 0)]);
        list(&session, "b/?").await;
        check!(
            shown(&session)
                == [
                    ("b/?".to_owned(), RunState::Complete, 1),
                    ("a/?".to_owned(), FAILED, 0),
                ]
        );
    }

    /// A glob folded away and issued again is a new entry with an id never
    /// used before.
    #[tokio::test]
    async fn a_folded_glob_issued_again_gets_a_fresh_id() {
        let session = ab_session();
        list(&session, "c/*").await;
        let first = session.history()[0].id();
        list(&session, "a/?").await;
        let a_id = session.history()[0].id();
        list(&session, "c/*").await;
        let history = session.history();
        check!(history.len() == 2);
        check!(history[0].glob() == "c/*");
        check!(history[0].id() != first);
        check!(history[0].id() != a_id);
    }

    /// H11: kept, an entry stays through a re-run that matches nothing and
    /// one cancelled before its first match, each followed by a settled
    /// run. Its neighbour, the same but not kept, goes.
    #[tokio::test]
    async fn a_kept_entry_never_folds() {
        let session = ab_session();
        check!(session.keep_entry("c/*") == None);
        list(&session, "c/*").await;
        let id = session.history()[0].id();
        check!(session.keep_entry("c/*") == Some(id));
        check!(session.keep_entry("d/*") == None);
        list(&session, "d/*").await;
        list(&session, "a/?").await;
        let a = ("a/?".to_owned(), RunState::Complete, 2);
        check!(shown(&session) == [a.clone(), ("c/*".to_owned(), RunState::Complete, 0)]);
        cancel(&session, "c/*").await;
        list(&session, "a/?").await;
        check!(shown(&session) == [a, ("c/*".to_owned(), CANCELLED, 0)]);
        check!(session.history()[1].id() == id);
    }

    #[test]
    fn run_state_of_every_outcome() {
        check!(RunState::of(&RunOutcome::Completed) == RunState::Complete);
        check!(RunState::of(&RunOutcome::Cancelled) == RunState::Incomplete(Partial::Cancelled));
        check!(
            RunState::of(&RunOutcome::Incomplete {
                messages: Vec::new(),
                lost: Vec::new(),
                unfinished: None,
            }) == RunState::Incomplete(Partial::Failed)
        );
    }

    /// The kinds of `RunOutcome`, through an exhaustive match, so a new
    /// outcome must be classified in `history_classified`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum OutcomeKind {
        Completed,
        Cancelled,
        Incomplete,
    }

    fn outcome_kind(outcome: &RunOutcome) -> OutcomeKind {
        match outcome {
            RunOutcome::Completed => OutcomeKind::Completed,
            RunOutcome::Cancelled => OutcomeKind::Cancelled,
            RunOutcome::Incomplete {
                messages: _,
                lost: _,
                unfinished: _,
            } => OutcomeKind::Incomplete,
        }
    }

    /// A history event, as the H rows split them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum HistoryEvent {
        BeginNew,
        BeginExisting,
        Rejected,
        Add,
        End(OutcomeKind),
        DropUnfinished,
        DropEnded,
        Keep,
        Adopt,
        LogTo,
        Close,
    }

    /// Whether the event's run is its entry's latest.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum Latest {
        ThisRun,
        Newer,
    }

    fn history_classified() -> Vec<(HistoryEvent, Latest, &'static str)> {
        use HistoryEvent as E;
        use Latest as L;
        let mut table = vec![
            (
                E::BeginNew,
                L::ThisRun,
                "the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top",
            ),
            (
                E::BeginExisting,
                L::ThisRun,
                "the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top",
            ),
            (
                E::BeginNew,
                L::Newer,
                "unreachable: begin makes its run the latest",
            ),
            (
                E::BeginExisting,
                L::Newer,
                "unreachable: begin makes its run the latest",
            ),
            (
                E::Rejected,
                L::ThisRun,
                "an_invalid_glob_leaves_the_history_alone",
            ),
            (
                E::Rejected,
                L::Newer,
                "an_invalid_glob_leaves_the_history_alone",
            ),
            (
                E::Add,
                L::ThisRun,
                "the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top",
            ),
            (
                E::Add,
                L::Newer,
                "a_superseded_run_never_overwrites_the_newer_one",
            ),
            (
                E::DropUnfinished,
                L::ThisRun,
                "dropping_a_handle_marks_its_run_cancelled",
            ),
            (
                E::DropUnfinished,
                L::Newer,
                "a_superseded_run_never_overwrites_the_newer_one",
            ),
            (
                E::DropEnded,
                L::ThisRun,
                "the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top",
            ),
            (
                E::DropEnded,
                L::Newer,
                "a_superseded_run_never_overwrites_the_newer_one",
            ),
            // It names a glob, not a run.
            (E::Keep, L::ThisRun, "a_kept_entry_never_folds"),
            (E::Keep, L::Newer, "a_kept_entry_never_folds"),
        ];
        // They name no run.
        for event in [E::Adopt, E::LogTo, E::Close] {
            for latest in [L::ThisRun, L::Newer] {
                table.push((event, latest, "prop_a_restart_shows_what_was_logged"));
            }
        }
        for kind in [
            OutcomeKind::Completed,
            OutcomeKind::Cancelled,
            OutcomeKind::Incomplete,
        ] {
            table.push((E::End(kind), L::ThisRun, "run_state_of_every_outcome"));
            table.push((
                E::End(kind),
                L::Newer,
                "a_superseded_run_never_overwrites_the_newer_one",
            ));
        }
        table
    }

    #[test]
    fn history_table_is_exhaustive() {
        let outcomes = [
            RunOutcome::Completed,
            RunOutcome::Cancelled,
            RunOutcome::Incomplete {
                messages: Vec::new(),
                lost: Vec::new(),
                unfinished: None,
            },
        ];
        let mut events = vec![
            HistoryEvent::BeginNew,
            HistoryEvent::BeginExisting,
            HistoryEvent::Rejected,
            HistoryEvent::Add,
            HistoryEvent::DropUnfinished,
            HistoryEvent::DropEnded,
            HistoryEvent::Keep,
            HistoryEvent::Adopt,
            HistoryEvent::LogTo,
            HistoryEvent::Close,
        ];
        events.extend(outcomes.iter().map(|o| HistoryEvent::End(outcome_kind(o))));
        let mut want = std::collections::BTreeSet::new();
        for event in events {
            for latest in [Latest::ThisRun, Latest::Newer] {
                want.insert((event, latest));
            }
        }
        let mut got = std::collections::BTreeSet::new();
        for (event, latest, _) in history_classified() {
            assert!(got.insert((event, latest)), "{event:?} {latest:?} twice");
        }
        check!(want == got);
    }
}
