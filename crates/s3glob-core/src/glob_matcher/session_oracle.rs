//! The session oracle: one long-lived [`Session`] against the uncached
//! matcher over the same [`FakeKeyspace`].
//!
//! `prop_session_matches_uncached` generates a keyspace and a sequence of
//! steps: a query, a query with an injected fault, a query cancelled
//! partway, or a change to the fake's keys at clock time `T`. After every
//! query it compares the session's results with
//! `S3GlobMatcher::get_objects` over `Direct<FakeKeyspace>`, as a
//! multiset of (kind, key), so a duplicate is a failure. Sizes and times
//! are not compared; the seam oracle's page equality guards them:
//!
//! - a query whose injected fault or cancel took effect must end `Failed`
//!   or `Cancelled`, and its results must be a sub-multiset of the
//!   uncached run's. It may end `Completed` only if the uncached matcher,
//!   given the same fault, also completes, and then (if fresh) with exactly
//!   that run's results;
//! - any other query must end `Completed`, and must equal the uncached run
//!   unless it reports data listed at or before the last change `T`. A
//!   query with older data may differ, but emits each entry at most once.
//!   The uncached run itself must emit each entry at most once.
//! - a query whose uncached run stops at the case's discovery limit must
//!   end `Failed` with the same `PrefixLimit`, and its results must be a
//!   repeat-free sub-multiset of the run under the default limit. Like
//!   the equality check, this binds only a fresh query: a stale one
//!   replays an older keyspace, where discovery may find a different
//!   number of prefixes.
//!
//! After every step it also compares the session's history with a model
//! it keeps from scratch: per glob, the latest run started, that run's
//! state, match count and listing age, less the empty globs the model folds
//! away at each run's end. An `Overlap` step ends an older run after a
//! newer one: of the same glob, the write the history must drop; of
//! another, an empty run that must fold itself away.
//!
//! The clock is a counter advanced once per step, so the whole run is
//! deterministic. ARCHITECTURE.md § *Derived state and oracles* has the
//! design.
//!
//! The property runs every case over [`PassThrough`] and over the real
//! [`Cache`]. [`BrokenCache`] holds deliberately wrong stand-in caches,
//! the same breaks are applied to the real cache through `cache::Break`,
//! and [`SessionBreak`] is a deliberately wrong session. The named
//! `oracle_catches_*` cases show the oracle fails against each one.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use parking_lot::Mutex;
use proptest::prelude::*;

use super::{
    DEFAULT_MAX_PREFIXES, DESIRED_MIN_PREFIXES, GlobOptions, ListingError, PrefixLimit,
    PrefixResult, S3Engine, S3GlobMatcher,
};
use crate::cache::{self, Cache, Question, Recording, ServeMode};
use crate::listing::fake::{FakeKeyspace, FakeRequest};
use crate::listing::{
    BucketIdentity, Direct, FirstPage, ListedPage, ListingSource, Page, PageEnd, PageError,
    PageRequest, PageSource, PageStream, Pages, Position, RawPage,
};
use crate::messaging;
use crate::object::S3Object;
use crate::run_control::ErrorPolicy;
use crate::session::history::EntryId;
use crate::session::{
    Clock, CoverageReport, Failure, HistoryEntry, ListedAt, PassThrough, PassThroughPages,
    PassThroughSource, QueryCanceller, QueryEvent, RunState, Session, SessionCache, SessionOptions,
    Supersession, TerminalStatus,
};

const DELIMITER: &str = "/";

/// A clock that moves only when the test advances it, one second a step.
#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self) -> ListedAt {
        let secs = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
    }
}

impl Clock for TestClock {
    fn now(&self) -> ListedAt {
        ListedAt::from_clock(
            SystemTime::UNIX_EPOCH + Duration::from_secs(self.0.load(Ordering::SeqCst)),
        )
    }
}

/// The session's page source: the fake, plus a hook that cancels a query
/// when it makes its `n`th request (counting from 0).
#[derive(Clone)]
struct Hooked {
    fake: FakeKeyspace,
    hook: Arc<Mutex<Hook>>,
}

enum Hook {
    Idle,
    Armed {
        remaining: usize,
        canceller: QueryCanceller,
    },
    Fired,
}

impl Hooked {
    fn new(fake: FakeKeyspace) -> Self {
        Self {
            fake,
            hook: Arc::new(Mutex::new(Hook::Idle)),
        }
    }

    fn arm(&self, after_requests: usize, canceller: QueryCanceller) {
        *self.hook.lock() = Hook::Armed {
            remaining: after_requests,
            canceller,
        };
    }

    /// Disarm the hook, and say whether it fired.
    fn disarm(&self) -> bool {
        matches!(
            std::mem::replace(&mut *self.hook.lock(), Hook::Idle),
            Hook::Fired
        )
    }

    fn tick(&self) {
        let mut hook = self.hook.lock();
        match &mut *hook {
            Hook::Idle | Hook::Fired => {}
            Hook::Armed {
                remaining: 0,
                canceller,
            } => {
                canceller.cancel();
                *hook = Hook::Fired;
            }
            Hook::Armed { remaining, .. } => *remaining -= 1,
        }
    }
}

impl PageSource for Hooked {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        self.tick();
        self.fake.list_page(request).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        self.tick();
        self.fake.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.fake.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.fake.identity()
    }
}

#[derive(Debug, Clone)]
enum Step {
    /// Query `globs[glob % len]`.
    Query { glob: usize },
    /// Fail one of the requests the uncached run of the query made, then
    /// run it in the session.
    Fault { glob: usize, request: usize },
    /// Cancel the query when it makes its `after_requests`th request.
    Cancel { glob: usize, after_requests: usize },
    /// Start a run of `older` and cancel it, run `newer` as a query step,
    /// and only then finish the first run. With `older == newer` its late
    /// end is the write the history must drop; otherwise an empty run
    /// ending after a newer one settled.
    Overlap { older: usize, newer: usize },
    /// Keep the glob's history entry, if it has one.
    Keep { glob: usize },
    /// Change the fake's keys: add `insert`, then remove the keys at these
    /// indexes (modulo the key count).
    Mutate {
        insert: Vec<String>,
        remove: Vec<usize>,
    },
}

#[derive(Debug, Clone)]
struct Case {
    keys: Vec<String>,
    page_size: usize,
    /// Expand `**` only past 25 prefixes (the default), or always.
    expand_always: bool,
    /// The discovery limit every matcher of the case gets; `None` keeps the
    /// default.
    max_prefixes: Option<NonZeroUsize>,
    policy: ErrorPolicy,
    globs: Vec<String>,
    steps: Vec<Step>,
}

type Multiset = BTreeMap<(String, String), usize>;

fn add_results(set: &mut Multiset, results: Vec<PrefixResult>) {
    for r in results {
        *set.entry((r.kind(), r.key())).or_default() += 1;
    }
}

fn is_sub_multiset(got: &Multiset, of: &Multiset) -> bool {
    got.iter().all(|(k, n)| of.get(k).is_some_and(|m| n <= m))
}

/// The entries `got` emits more than once.
fn repeats(got: &Multiset) -> Vec<&(String, String)> {
    got.iter()
        .filter(|(_, n)| **n > 1)
        .map(|(k, _)| k)
        .collect()
}

/// The options every query of the case is started with, in the session
/// through `query_glob` and uncached through `matcher`.
fn glob_options(case: &Case) -> GlobOptions {
    GlobOptions {
        delimiter: '/',
        cross_delim: false,
        max_prefixes: case.max_prefixes.unwrap_or(DEFAULT_MAX_PREFIXES),
        min_prefixes: if case.expand_always {
            0
        } else {
            DESIRED_MIN_PREFIXES
        },
        max_parallelism: 500,
    }
}

fn matcher(case: &Case, glob: &str) -> Result<S3GlobMatcher, String> {
    glob_options(case)
        .matcher(glob)
        .map_err(|e| format!("{glob:?} does not parse: {e:#}"))
}

/// The history the session should hold: built from what the oracle asked
/// for and saw, never from the session's own deciders.
#[derive(Default)]
struct HistoryModel {
    next_seq: u64,
    entries: BTreeMap<String, ModelEntry>,
    /// The id each listed glob's entry first had; it must not change while
    /// the glob stays listed.
    ids: BTreeMap<String, EntryId>,
    /// Every id ever shown: a glob folded away and issued again must get
    /// a new one.
    seen: BTreeSet<EntryId>,
}

struct ModelEntry {
    /// The latest run's start, in the order runs started.
    seq: u64,
    state: RunState,
    matches: usize,
    listed_at: Option<ListedAt>,
    /// Some run of the glob, since it was last folded away, sent a match.
    /// Set at a run's end from its own matches; the session sets it at
    /// each `add` instead. They agree because no step supersedes a run
    /// of a glob by a run of the same glob after it has emitted matches.
    ever_matched: bool,
    /// A `Keep` step named the glob since it was last folded away.
    kept: bool,
}

impl ModelEntry {
    /// The fold's predicate, written here from the states the oracle saw.
    fn empty(&self) -> bool {
        use crate::session::Partial::{Cancelled, Failed};
        !self.kept
            && self.matches == 0
            && match self.state {
                // The oracle adopts none.
                RunState::Past { .. } => false,
                RunState::Listing | RunState::Incomplete(Failed) => false,
                RunState::Complete => true,
                RunState::Incomplete(Cancelled) => !self.ever_matched,
            }
    }
}

impl HistoryModel {
    /// A run of `glob` started; returns its sequence number.
    fn start(&mut self, glob: &str) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        let (ever_matched, kept) = self
            .entries
            .get(glob)
            .map_or((false, false), |e| (e.ever_matched, e.kept));
        self.entries.insert(
            glob.to_owned(),
            ModelEntry {
                seq,
                state: RunState::Listing,
                matches: 0,
                listed_at: None,
                ever_matched,
                kept,
            },
        );
        seq
    }

    /// `glob`'s entry is kept from now on: its id, if it has an entry.
    fn keep(&mut self, glob: &str) -> Option<EntryId> {
        self.entries.get_mut(glob)?.kept = true;
        self.ids.get(glob).copied()
    }

    /// Run `seq` of `glob` finished with `status`, having sent `matches`.
    /// Only the latest run counts, and a glob folded away has none. The
    /// mapping is written here, not taken from `RunState::of`, so a wrong
    /// decider shows. Then fold: drop every empty glob some settled glob
    /// started after.
    fn end(
        &mut self,
        glob: &str,
        seq: u64,
        status: &TerminalStatus,
        matches: usize,
    ) -> Result<(), String> {
        let (state, report) = match status {
            TerminalStatus::Completed { report } => (RunState::Complete, report),
            TerminalStatus::Cancelled { report } => (
                RunState::Incomplete(crate::session::Partial::Cancelled),
                report,
            ),
            TerminalStatus::Failed(Failure::Incomplete { report, .. }) => (
                RunState::Incomplete(crate::session::Partial::Failed),
                report,
            ),
            TerminalStatus::Failed(Failure::InvalidGlob { message }) => {
                return Err(format!(
                    "{glob:?} failed to parse in the session: {message}"
                ));
            }
        };
        if let Some(entry) = self.entries.get_mut(glob).filter(|e| e.seq == seq) {
            entry.state = state;
            entry.matches = matches;
            entry.listed_at = report.oldest_listed_at();
            entry.ever_matched |= matches > 0;
        }
        let newest_settled = self
            .entries
            .values()
            .filter(|e| e.state != RunState::Listing)
            .map(|e| e.seq)
            .max();
        if let Some(newest) = newest_settled {
            let ids = &mut self.ids;
            self.entries.retain(|glob, e| {
                let keep = !(e.empty() && e.seq < newest);
                if !keep {
                    ids.remove(glob);
                }
                keep
            });
        }
        Ok(())
    }

    /// The session's history, newest first, against the model.
    fn check(&mut self, got: &[HistoryEntry]) -> Result<(), String> {
        let mut want: Vec<(&String, &ModelEntry)> = self.entries.iter().collect();
        want.sort_by_key(|e| std::cmp::Reverse(e.1.seq));
        let want: Vec<_> = want
            .into_iter()
            .map(|(glob, e)| (glob.clone(), e.state, e.matches, e.listed_at))
            .collect();
        let shown: Vec<_> = got
            .iter()
            .map(|e| (e.glob().to_owned(), e.state(), e.matches(), e.listed_at()))
            .collect();
        if shown != want {
            return Err(format!("got {shown:?}, model {want:?}"));
        }
        for entry in got {
            match self.ids.get(entry.glob()) {
                Some(first) if *first != entry.id() => {
                    return Err(format!("{:?} changed its id", entry.glob()));
                }
                Some(_) => {}
                None => {
                    if !self.seen.insert(entry.id()) {
                        return Err(format!("{:?} reuses an id", entry.glob()));
                    }
                    self.ids.insert(entry.glob().to_owned(), entry.id());
                }
            }
        }
        Ok(())
    }
}

/// One run of the uncached matcher.
struct Uncached {
    entries: Multiset,
    /// It forwarded a failed request, or `get_objects` returned an error.
    failed: bool,
    /// The discovery limit it stopped at, if it did.
    limit: Option<PrefixLimit>,
    requests: Vec<FakeRequest>,
}

async fn run_uncached(matcher: &S3GlobMatcher, fake: &FakeKeyspace) -> Uncached {
    let before = fake.requests().len();
    let mut entries = Multiset::new();
    let mut limit = None;
    let failed = match matcher
        .get_objects_keep_going(S3Engine::new(Direct::new(fake.clone())))
        .await
    {
        Ok(mut run) => {
            let mut failed = false;
            while let Some(batch) = run.rx.recv().await {
                match batch {
                    Ok(results) => add_results(&mut entries, results),
                    Err(ListingError::Request(_)) => failed = true,
                    Err(ListingError::PrefixLimit(l)) => limit = Some(l),
                }
            }
            failed
        }
        Err(_) => true,
    };
    Uncached {
        entries,
        failed,
        limit,
        requests: fake.requests().split_off(before),
    }
}

/// The uncached run with no fault: every entry it emits, the requests it
/// made, and the discovery limit it stopped at, if it did.
async fn uncached(
    matcher: &S3GlobMatcher,
    fake: &FakeKeyspace,
) -> Result<(Multiset, Vec<FakeRequest>, Option<PrefixLimit>), String> {
    let Uncached {
        entries,
        failed,
        limit,
        requests,
    } = run_uncached(matcher, fake).await;
    if failed {
        return Err("the uncached run failed with no fault injected".to_owned());
    }
    let dups = repeats(&entries);
    if !dups.is_empty() {
        return Err(format!("the uncached run repeats {dups:?}"));
    }
    Ok((entries, requests, limit))
}

/// What a query step injected, and whether it took effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Injected {
    Nothing,
    FaultFired,
    CancelFired,
}

/// A deliberately wrong session, for the negative controls: the oracle
/// must catch it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionBreak {
    None,
    /// Report a cancelled query as completed.
    IgnoreCancel,
    /// Let a superseded run write over its entry's newer run.
    StaleRunWrites,
    /// Never fold empty entries away.
    NoFold,
}

/// Run `case` against one long-lived session over the cache `make` builds,
/// checking every query step. The error names the first step that broke
/// the oracle.
async fn run_case<C: SessionCache>(
    case: &Case,
    make: impl FnOnce(Hooked, Arc<TestClock>) -> C,
) -> Result<(), String> {
    run_case_with(case, make, SessionBreak::None).await
}

async fn run_case_with<C: SessionCache>(
    case: &Case,
    make: impl FnOnce(Hooked, Arc<TestClock>) -> C,
    session_break: SessionBreak,
) -> Result<(), String> {
    let fake = FakeKeyspace::new(case.keys.iter().cloned(), case.page_size);
    let hooked = Hooked::new(fake.clone());
    let clock = Arc::new(TestClock::default());
    let session = Session::new(
        Arc::new(make(hooked.clone(), Arc::clone(&clock))),
        SessionOptions {
            supersession: Supersession::RunConcurrently,
            error_policy: case.policy,
        },
    );
    match session_break {
        SessionBreak::StaleRunWrites => session.break_history_run_check(),
        SessionBreak::NoFold => session.break_history_fold(),
        SessionBreak::None | SessionBreak::IgnoreCancel => {}
    }
    let options = glob_options(case);
    let mut history = HistoryModel::default();
    let mut last_change: Option<ListedAt> = None;
    for (i, step) in case.steps.iter().enumerate() {
        let now = clock.advance();
        let glob = match step {
            Step::Mutate { insert, remove } => {
                for key in insert {
                    fake.insert(key);
                }
                let keys = fake.keys();
                for r in remove {
                    if !keys.is_empty() {
                        fake.remove(&keys[r % keys.len()]);
                    }
                }
                last_change = Some(now);
                continue;
            }
            Step::Keep { glob } => {
                let glob = &case.globs[glob % case.globs.len()];
                let id = session.keep_entry(glob);
                if id != history.keep(glob) {
                    return Err(format!("step {i}: keeping {glob:?} gave {id:?}"));
                }
                continue;
            }
            Step::Query { glob }
            | Step::Fault { glob, .. }
            | Step::Cancel { glob, .. }
            | Step::Overlap { newer: glob, .. } => &case.globs[glob % case.globs.len()],
        };
        let matcher = matcher(case, glob)?;
        let (expected, requests, limit) = uncached(&matcher, &fake).await?;
        // What a query may be a part of. A run that stops at the limit holds
        // whatever its finished scans found, which depends on the order they
        // finish, so it is compared with the run under the default limit.
        let reference = match &limit {
            None => expected.clone(),
            Some(_) => {
                let mut unlimited = matcher.clone();
                unlimited.set_max_prefixes(DEFAULT_MAX_PREFIXES);
                let (entries, _, unlimited_limit) = uncached(&unlimited, &fake).await?;
                if unlimited_limit.is_some() {
                    return Err(format!("step {i}: the default limit stopped {glob:?}"));
                }
                entries
            }
        };

        // The fault is addressed the way the fake addresses faults: a page
        // of a listing (whatever request reaches it), or a key's head.
        let fault = match step {
            Step::Fault { request, .. } if !requests.is_empty() => {
                let target = requests[request % requests.len()].clone();
                fake.fail_request(&target)
                    .map_err(|e| format!("step {i}: {e}"))?;
                Some(target)
            }
            Step::Query { .. }
            | Step::Fault { .. }
            | Step::Cancel { .. }
            | Step::Overlap { .. }
            | Step::Keep { .. }
            | Step::Mutate { .. } => None,
        };
        // The older run of an `Overlap`, cancelled before it lists.
        let older = match step {
            Step::Overlap { older, .. } => {
                let older_glob = &case.globs[older % case.globs.len()];
                self::matcher(case, older_glob)?;
                let older = session.query_glob(older_glob, &options);
                older.canceller().cancel();
                Some((older, older_glob, history.start(older_glob)))
            }
            Step::Query { .. }
            | Step::Fault { .. }
            | Step::Cancel { .. }
            | Step::Keep { .. }
            | Step::Mutate { .. } => None,
        };
        let mut handle = session.query_glob(glob, &options);
        let seq = history.start(glob);
        if let Step::Cancel { after_requests, .. } = step {
            hooked.arm(*after_requests, handle.canceller());
        }
        let mut got = Multiset::new();
        let mut matched = 0;
        let mut limit_seen = false;
        while let Some(event) = handle.next().await {
            // At most one `LimitReached`, and nothing after it.
            if limit_seen {
                return Err(format!("step {i}: {glob:?} sent {event:?} after its limit"));
            }
            match event {
                QueryEvent::Matches(results) => {
                    matched += results.len();
                    add_results(&mut got, results);
                }
                QueryEvent::ListingFailed { .. } => {}
                QueryEvent::LimitReached(_) => limit_seen = true,
            }
        }
        let raw = handle.finish().await;
        history
            .end(glob, seq, &raw, matched)
            .map_err(|e| format!("step {i}: {e}"))?;
        if let Some((older, older_glob, older_seq)) = older {
            let status = older.finish().await;
            if !matches!(status, TerminalStatus::Cancelled { .. }) {
                return Err(format!(
                    "step {i}: the older run of an overlap ended {status:?}, not cancelled"
                ));
            }
            history
                .end(older_glob, older_seq, &status, 0)
                .map_err(|e| format!("step {i}: {e}"))?;
        }
        let status = match (raw, session_break) {
            (TerminalStatus::Cancelled { .. }, SessionBreak::IgnoreCancel) => {
                let report = CoverageReport::default();
                record_read(&report, now);
                TerminalStatus::Completed { report }
            }
            (
                status,
                SessionBreak::None
                | SessionBreak::IgnoreCancel
                | SessionBreak::StaleRunWrites
                | SessionBreak::NoFold,
            ) => status,
        };
        let fault_fired = fault.is_some() && fake.clear_faults() == 0;
        // The same fault, injected into the uncached matcher: whether the
        // matcher itself recovers from it with nothing lost.
        let faulted = match &fault {
            Some(target) if fault_fired => {
                fake.fail_request(target)
                    .map_err(|e| format!("step {i}: {e}"))?;
                let run = run_uncached(&matcher, &fake).await;
                if fake.clear_faults() != 0 {
                    return Err(format!(
                        "step {i}: the faulted uncached run never reached {target:?}"
                    ));
                }
                Some(run)
            }
            Some(_) | None => None,
        };
        let cancel_fired = hooked.disarm();
        let injected = match (fault_fired, cancel_fired) {
            (false, false) => Injected::Nothing,
            (true, false) => Injected::FaultFired,
            (false, true) => Injected::CancelFired,
            (true, true) => return Err(format!("step {i}: one step injected two things")),
        };

        let fail = |why: String| {
            Err(format!(
                "step {i} ({step:?}, glob {glob:?}): {why}\n  status:   {status:?}\n  got:      {got:?}\n  uncached: {expected:?}\n  keys now: {:?}",
                fake.keys()
            ))
        };
        let dups = repeats(&got);
        if !dups.is_empty() {
            return fail(format!("the session repeats {dups:?}"));
        }
        let fresh = |report: &CoverageReport| {
            let listed_at = report.oldest_listed_at();
            last_change.is_none_or(|t| listed_at.is_some_and(|l| l.is_after(t)))
        };
        match (injected, &status) {
            (Injected::Nothing, TerminalStatus::Completed { report }) => {
                // A stale query lists an older keyspace, which may stay
                // under the limit the fresh run reaches.
                if let Some(limit) = &limit
                    && fresh(report)
                {
                    return fail(format!(
                        "completed, but the uncached run stopped at {limit}"
                    ));
                }
                let Some(listed_at) = report.oldest_listed_at() else {
                    return fail("a completed query reports no listed-at time".to_owned());
                };
                if listed_at.is_after(now) {
                    return fail(format!("listed at {listed_at:?}, after now ({now:?})"));
                }
                if fresh(report) && got != expected {
                    return fail("differs from the uncached run".to_owned());
                }
            }
            // The uncached run stopped at the limit: a fresh query must too,
            // at the same glob and limit, with part of the unlimited
            // results. A stale one may stop where the fresh run doesn't.
            (
                Injected::Nothing,
                TerminalStatus::Failed(Failure::Incomplete {
                    limit: Some(got_limit),
                    report,
                    ..
                }),
            ) => {
                // `found` is left out: it can depend on the order scans
                // arrive in.
                let stopped_at = |l: &PrefixLimit| (l.limit(), l.glob().to_owned());
                if fresh(report) && limit.as_ref().map(stopped_at) != Some(stopped_at(got_limit)) {
                    return fail(format!(
                        "stopped at {got_limit}, but the uncached run stopped at {limit:?}"
                    ));
                }
                if fresh(report) && !is_sub_multiset(&got, &reference) {
                    return fail("a query stopped at the limit invented entries".to_owned());
                }
            }
            // The matcher recovers from some faults with nothing lost (a
            // failed `**` expansion falls back to listing the prefix whole),
            // and reports nothing. The session may complete only where the
            // uncached matcher, given the same fault, also completes, and
            // then, if fresh, with exactly its results.
            (Injected::FaultFired, TerminalStatus::Completed { report }) => {
                let Some(faulted) = &faulted else {
                    return fail("a fired fault has no faulted uncached run".to_owned());
                };
                if faulted.failed || faulted.limit.is_some() {
                    return fail(
                        "a fault was swallowed: the uncached run reports the same fault".to_owned(),
                    );
                }
                if fresh(report) && got != faulted.entries {
                    return fail("a fault was swallowed and the results differ".to_owned());
                }
            }
            (
                Injected::FaultFired,
                TerminalStatus::Failed(Failure::Incomplete {
                    messages, report, ..
                }),
            ) => {
                if messages.is_empty() {
                    return fail("a failed query reports no error".to_owned());
                }
                if fresh(report) && !is_sub_multiset(&got, &reference) {
                    return fail("a failed query invented entries".to_owned());
                }
            }
            (Injected::CancelFired, TerminalStatus::Cancelled { .. }) => {
                // A cancelled query's results are partial, so after a
                // change they can only be checked for repeats.
                if last_change.is_none() && !is_sub_multiset(&got, &reference) {
                    return fail("a cancelled query invented entries".to_owned());
                }
            }
            (injected, _) => {
                return fail(format!("injected {injected:?}, wrong terminal status"));
            }
        }
        // After the step's other checks, so a case that breaks one of them
        // fails with its message.
        if let Err(e) = history.check(&session.history()) {
            return fail(format!("the history differs from its model: {e}"));
        }
    }
    Ok(())
}

/// A broken cache's record that its query read something listed at
/// `listed_at`.
fn record_read(report: &CoverageReport, listed_at: ListedAt) {
    let question = Question::Listing {
        prefix: String::new(),
        delimiter: None,
    };
    let id = report.begin(question, ServeMode::Hit, Recording::NotApplicable);
    report.observe(id, listed_at);
}

fn run_async<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

fn pass_through(source: Hooked, clock: Arc<TestClock>) -> PassThrough<Hooked> {
    PassThrough::new(source, clock)
}

/// The real cache.
fn real_cache(source: Hooked, clock: Arc<TestClock>) -> Cache<Hooked> {
    Cache::new(source, clock)
}

/// The real cache with one deliberate break.
fn broken_real_cache(brk: cache::Break) -> impl FnOnce(Hooked, Arc<TestClock>) -> Cache<Hooked> {
    move |source, clock| Cache::with_break(source, clock, brk)
}

// --- generators ---

/// Keys with shared prefixes, folder markers (`a/`), doubled delimiters
/// (`a//b`) and keys equal to prefixes (`a` beside `a/b`).
fn key_strategy() -> impl Strategy<Value = String> {
    let segment = prop::sample::select(vec!["a", "b", "ab", ""]);
    prop::collection::vec(segment, 1..=4)
        .prop_map(|segments| segments.join(DELIMITER))
        .prop_filter("a key is not empty", |k| !k.is_empty())
}

fn glob_strategy() -> impl Strategy<Value = String> {
    let token = prop::sample::select(vec![
        "a", "b", "*", "*", "?", "**", "**", "{a,b}", "[ab]", "/", "/", "/",
    ]);
    prop::collection::vec(token, 1..=5).prop_map(|tokens| tokens.concat())
}

/// A glob, either random or made from one of the case's keys.
#[derive(Debug, Clone)]
enum GlobSpec {
    Random(String),
    /// A glob under a segment no key has, so it matches nothing: its runs
    /// are the empty entries the history folds away.
    Missing(String),
    /// Key `key % len`, with segment `i` kept or replaced by
    /// `[keep, "*", "?", "**"][masks[i % len]]` (mask 0 keeps the segment).
    FromKey {
        key: usize,
        masks: Vec<usize>,
    },
}

impl GlobSpec {
    fn render(self, keys: &[String]) -> String {
        match self {
            Self::Random(glob) | Self::Missing(glob) => glob,
            Self::FromKey { key, masks } => keys[key % keys.len()]
                .split(DELIMITER)
                .enumerate()
                .map(|(i, segment)| match masks[i % masks.len()] {
                    1 => "*",
                    2 => "?",
                    3 => "**",
                    _ => segment,
                })
                .collect::<Vec<_>>()
                .join(DELIMITER),
        }
    }
}

/// Globs made from keys match something far more often than random ones.
fn glob_spec_strategy() -> impl Strategy<Value = GlobSpec> {
    prop_oneof![
        glob_strategy().prop_map(GlobSpec::Random),
        glob_strategy().prop_map(|glob| GlobSpec::Missing(format!("c/{glob}"))),
        (any::<usize>(), prop::collection::vec(0usize..4, 1..=4))
            .prop_map(|(key, masks)| GlobSpec::FromKey { key, masks }),
    ]
}

fn step_strategy() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => any::<usize>().prop_map(|glob| Step::Query { glob }),
        2 => (any::<usize>(), any::<usize>())
            .prop_map(|(glob, request)| Step::Fault { glob, request }),
        2 => (any::<usize>(), 0usize..6)
            .prop_map(|(glob, after_requests)| Step::Cancel { glob, after_requests }),
        1 => (any::<usize>(), any::<usize>())
            .prop_map(|(older, newer)| Step::Overlap { older, newer }),
        1 => any::<usize>().prop_map(|glob| Step::Keep { glob }),
        1 => (
            prop::collection::vec(key_strategy(), 0..=2),
            prop::collection::vec(any::<usize>(), 0..=2),
        )
            .prop_map(|(insert, remove)| Step::Mutate { insert, remove }),
    ]
}

fn case_strategy() -> impl Strategy<Value = Case> {
    (
        prop::collection::btree_set(key_strategy(), 1..=10),
        1usize..=3,
        any::<bool>(),
        prop_oneof![
            3 => Just(None),
            1 => (1usize..=4).prop_map(NonZeroUsize::new),
        ],
        prop::sample::select(vec![ErrorPolicy::KeepGoing, ErrorPolicy::FailFast]),
        prop::collection::vec(glob_spec_strategy(), 1..=3),
        prop::collection::vec(step_strategy(), 1..=8),
    )
        .prop_map(
            |(keys, page_size, expand_always, max_prefixes, policy, globs, steps)| {
                let keys: Vec<String> = keys.into_iter().collect();
                let globs = globs.into_iter().map(|g| g.render(&keys)).collect();
                Case {
                    keys,
                    page_size,
                    expand_always,
                    max_prefixes,
                    policy,
                    globs,
                    steps,
                }
            },
        )
}

proptest! {
    #![proptest_config(crate::proptest_support::config(160))]

    #[test]
    fn prop_session_matches_uncached(case in case_strategy()) {
        messaging::silence_for_tests();
        run_async(run_case(&case, pass_through))
            .map_err(|e| TestCaseError::fail(format!("pass-through: {e}")))?;
        run_async(run_case(&case, real_cache))
            .map_err(|e| TestCaseError::fail(format!("real cache: {e}")))?;
    }
}

// --- named regression cases ---

fn queries(keys: &[&str], globs: &[&str]) -> Case {
    Case {
        keys: keys.iter().map(|k| (*k).to_owned()).collect(),
        page_size: 2,
        expand_always: true,
        max_prefixes: None,
        policy: ErrorPolicy::KeepGoing,
        globs: globs.iter().map(|g| (*g).to_owned()).collect(),
        steps: (0..globs.len()).map(|glob| Step::Query { glob }).collect(),
    }
}

/// The entries one query on a fresh session emits.
async fn session_results(case: &Case, glob: &str) -> Multiset {
    let fake = FakeKeyspace::new(case.keys.iter().cloned(), case.page_size);
    let session = Session::new(
        Arc::new(pass_through(
            Hooked::new(fake),
            Arc::new(TestClock::default()),
        )),
        SessionOptions {
            supersession: Supersession::RunConcurrently,
            error_policy: ErrorPolicy::KeepGoing,
        },
    );
    let mut handle = session.query(matcher(case, glob).unwrap());
    let mut got = Multiset::new();
    while let Some(event) = handle.next().await {
        let QueryEvent::Matches(results) = event else {
            panic!("{glob:?}: {event:?}");
        };
        add_results(&mut got, results);
    }
    assert!(matches!(
        handle.finish().await,
        TerminalStatus::Completed { .. }
    ));
    got
}

fn objects(keys: &[&str]) -> Multiset {
    keys.iter()
        .map(|k| (("OBJ".to_owned(), (*k).to_owned()), 1))
        .collect()
}

/// `data/*` lists one level; it proves nothing about what is under
/// `data/a/`, so `data/a/*` must list it.
fn data_star_then_data_a_star() -> Case {
    queries(
        &[
            "data/a/x.txt",
            "data/a/y.txt",
            "data/b/z.txt",
            "data/top.txt",
        ],
        &["data/*", "data/a/*"],
    )
}

#[tokio::test]
async fn data_star_then_data_a_star_returns_the_data_a_keys() {
    let case = data_star_then_data_a_star();
    assert_catches(&case, Break::Subtree, DIFFERS).await;
    // The oracle compares with the uncached matcher; this pins the answer
    // itself. The `*` is a whole component, so `data/a/` is not a match.
    check_eq(
        session_results(&case, "data/a/*").await,
        objects(&["data/a/x.txt", "data/a/y.txt"]),
    );
}

/// A failed scan of `""` falls back to a recursive listing of `""`. The
/// next query's delimited scan of `""` can be answered from it, and must
/// list one level: `a/`, never `a/a/` too, or `a/a/a` is listed twice.
#[tokio::test]
async fn delimited_listing_returns_one_level_of_common_prefixes() {
    let mut recursive_then_one_level = case(
        &["a", "a/a/a", "ab"],
        1,
        &["**"],
        vec![
            Step::Fault {
                glob: 0,
                request: 1,
            },
            Step::Query { glob: 0 },
        ],
    );
    recursive_then_one_level.expand_always = false;
    assert_catches(&recursive_then_one_level, Break::NestedPrefixes, REPEATS).await;
}

#[tokio::test]
async fn first_query_on_an_empty_cache_emits_each_key_once() {
    // Two pages per level, so a page emitted twice shows.
    let case = queries(&["x/a", "x/b", "x/c", "y/a"], &["**"]);
    check_eq(
        session_results(&case, "**").await,
        objects(&["x/a", "x/b", "x/c", "y/a"]),
    );
}

/// The random globs never have an empty alternative, whose folder is found
/// by a listing under the delimiter: here cold, warm, and after a listing of
/// the same keys.
#[tokio::test]
async fn an_empty_alternative_is_answered_from_the_cache_too() {
    messaging::silence_for_tests();
    let mut case = queries(&["/b", "bac"], &["{bac,}", "/*"]);
    case.steps = [0, 0, 1, 0].map(|glob| Step::Query { glob }).into();
    run_case(&case, pass_through).await.unwrap();
    run_case(&case, real_cache).await.unwrap();
    let mut want = objects(&["bac"]);
    want.insert(("PRE".to_owned(), "/".to_owned()), 1);
    check_eq(session_results(&case, "{bac,}").await, want);
}

fn check_eq(got: Multiset, want: Multiset) {
    assert2::check!(got == want);
}

/// `case` passes against the pass-through cache and the real cache, and
/// the oracle reports `why` against the `kind` break, both as a stand-in
/// cache and applied to the real cache.
async fn assert_catches(case: &Case, kind: Break, why: &str) {
    messaging::silence_for_tests();
    run_case(case, pass_through).await.unwrap();
    run_case(case, real_cache).await.unwrap();
    let err = run_case(case, BrokenCache::maker(kind))
        .await
        .expect_err("the oracle should catch the stand-in break");
    assert!(err.contains(why), "{err}");
    let err = run_case(case, broken_real_cache(kind.on_real_cache()))
        .await
        .expect_err("the oracle should catch the break on the real cache");
    assert!(err.contains(why), "{err}");
}

fn case(keys: &[&str], page_size: usize, globs: &[&str], steps: Vec<Step>) -> Case {
    Case {
        keys: keys.iter().map(|k| (*k).to_owned()).collect(),
        page_size,
        expand_always: true,
        max_prefixes: None,
        policy: ErrorPolicy::KeepGoing,
        globs: globs.iter().map(|g| (*g).to_owned()).collect(),
        steps,
    }
}

const DIFFERS: &str = "differs from the uncached run";
const REPEATS: &str = "the session repeats";

#[tokio::test]
async fn oracle_catches_a_replayed_key_emitted_twice() {
    let twice = case(&["a/a"], 1, &["**"], vec![Step::Query { glob: 0 }; 2]);
    assert_catches(&twice, Break::DuplicateKey, REPEATS).await;
}

#[tokio::test]
async fn oracle_catches_a_resume_that_drops_the_rest_of_a_page() {
    let resumed = case(
        &["a", "ab", "ab/a"],
        2,
        &["*"],
        vec![
            Step::Fault {
                glob: 0,
                request: 1,
            },
            Step::Query { glob: 0 },
        ],
    );
    assert_catches(&resumed, Break::DropRestOfPageOnResume, DIFFERS).await;
}

#[tokio::test]
async fn oracle_catches_stale_data_reported_as_fresh() {
    let stale = case(
        &["a"],
        1,
        &["*"],
        vec![
            Step::Query { glob: 0 },
            Step::Mutate {
                insert: Vec::new(),
                remove: vec![0],
            },
            Step::Query { glob: 0 },
        ],
    );
    assert_catches(&stale, Break::FreshAge, DIFFERS).await;
}

// --- the oracle shown to fail ---

/// A deliberately wrong cache in front of the seam.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Break {
    /// Answer any listing under `Q` from a delimited listing of `Q`, as if
    /// one level covered its whole subtree.
    Subtree,
    /// Answer a delimited listing from a recursive one, emitting every
    /// common prefix down the tree instead of one level.
    NestedPrefixes,
    /// Replay a repeated listing with its first entry twice.
    DuplicateKey,
    /// Resume a listing cut short, but keep only the first entry of the
    /// last page it had stored.
    DropRestOfPageOnResume,
    /// Replay a repeated listing, but report it as listed now.
    FreshAge,
    /// End a listing quietly where it failed.
    SwallowError,
}

impl Break {
    /// The same break, applied to the real cache.
    fn on_real_cache(self) -> cache::Break {
        match self {
            Self::Subtree => cache::Break::Subtree,
            Self::NestedPrefixes => cache::Break::NestedPrefixes,
            Self::DuplicateKey => cache::Break::DuplicateKey,
            Self::DropRestOfPageOnResume => cache::Break::DropRestOfPageOnResume,
            Self::FreshAge => cache::Break::FreshAge,
            Self::SwallowError => cache::Break::SwallowError,
        }
    }
}

type ListingKey = (String, Option<String>);

#[derive(Clone)]
struct Stored {
    objects: Vec<S3Object>,
    prefixes: Vec<String>,
    listed_at: ListedAt,
}

struct Partial {
    pages: Vec<Page>,
    token: String,
    listed_at: ListedAt,
}

#[derive(Default)]
struct Store {
    complete: BTreeMap<ListingKey, Stored>,
    partial: BTreeMap<ListingKey, Partial>,
}

struct BrokenCache {
    kind: Break,
    inner: PassThrough<Hooked>,
    source: Arc<Hooked>,
    clock: Arc<TestClock>,
    store: Arc<Mutex<Store>>,
}

impl BrokenCache {
    fn maker(kind: Break) -> impl FnOnce(Hooked, Arc<TestClock>) -> Self {
        move |source, clock| Self {
            kind,
            inner: PassThrough::new(source.clone(), Arc::clone(&clock) as Arc<dyn Clock>),
            source: Arc::new(source),
            clock,
            store: Arc::default(),
        }
    }
}

impl SessionCache for BrokenCache {
    type Source = BrokenSource;

    fn source(&self, report: &CoverageReport) -> BrokenSource {
        BrokenSource {
            kind: self.kind,
            inner: self.inner.source(report),
            source: Arc::clone(&self.source),
            clock: Arc::clone(&self.clock),
            store: Arc::clone(&self.store),
            report: report.clone(),
        }
    }
}

#[derive(Clone)]
struct BrokenSource {
    kind: Break,
    inner: PassThroughSource<Hooked>,
    source: Arc<Hooked>,
    clock: Arc<TestClock>,
    store: Arc<Mutex<Store>>,
    report: CoverageReport,
}

fn page(objects: Vec<S3Object>, prefixes: Vec<String>) -> Page {
    Page {
        objects,
        common_prefixes: prefixes,
    }
}

impl BrokenSource {
    fn replay(&self, listed_at: ListedAt, pages: Vec<Page>) -> BrokenPages {
        record_read(&self.report, listed_at);
        BrokenPages::Replay(pages.into())
    }

    fn live(&self, prefix: &str, delimiter: Option<&str>, store: bool) -> BrokenPages {
        BrokenPages::Live {
            pages: self.inner.list_pages(prefix, delimiter),
            key: store.then(|| (prefix.to_owned(), delimiter.map(str::to_owned))),
            seen: Stored {
                objects: Vec::new(),
                prefixes: Vec::new(),
                listed_at: self.clock.now(),
            },
            failed: false,
            swallow: self.kind == Break::SwallowError,
            store: Arc::clone(&self.store),
        }
    }

    fn subtree(&self, prefix: &str, delimiter: Option<&str>) -> BrokenPages {
        let found = self
            .store
            .lock()
            .complete
            .iter()
            .find(|((q, d), _)| d.is_some() && prefix.starts_with(q.as_str()))
            .map(|(_, s)| s.clone());
        match found {
            Some(level) => {
                let objects = level
                    .objects
                    .into_iter()
                    .filter(|o| o.key.starts_with(prefix))
                    .collect();
                let prefixes = match delimiter {
                    Some(_) => level
                        .prefixes
                        .into_iter()
                        .filter(|p| p.starts_with(prefix))
                        .collect(),
                    None => Vec::new(),
                };
                self.replay(level.listed_at, vec![page(objects, prefixes)])
            }
            None => self.live(prefix, delimiter, delimiter.is_some()),
        }
    }

    fn nested(&self, prefix: &str, delimiter: Option<&str>) -> BrokenPages {
        let Some(d) = delimiter else {
            return self.live(prefix, None, true);
        };
        let found = self
            .store
            .lock()
            .complete
            .iter()
            .find(|((a, d), _)| d.is_none() && prefix.starts_with(a.as_str()))
            .map(|(_, s)| s.clone());
        let Some(all) = found else {
            return self.live(prefix, delimiter, false);
        };
        let mut objects = Vec::new();
        let mut prefixes = BTreeSet::new();
        for o in all
            .objects
            .into_iter()
            .filter(|o| o.key.starts_with(prefix))
        {
            let rest = &o.key[prefix.len()..];
            if !rest.contains(d) {
                objects.push(o);
                continue;
            }
            for (i, _) in rest.match_indices(d) {
                prefixes.insert(format!("{prefix}{}", &rest[..i + d.len()]));
            }
        }
        self.replay(
            all.listed_at,
            vec![page(objects, prefixes.into_iter().collect())],
        )
    }

    fn exact(&self, prefix: &str, delimiter: Option<&str>) -> BrokenPages {
        let key = (prefix.to_owned(), delimiter.map(str::to_owned));
        let Some(mut stored) = self.store.lock().complete.get(&key).cloned() else {
            return self.live(prefix, delimiter, true);
        };
        match self.kind {
            Break::DuplicateKey => {
                if let Some(first) = stored.objects.first().cloned() {
                    stored.objects.insert(0, first);
                } else if let Some(first) = stored.prefixes.first().cloned() {
                    stored.prefixes.insert(0, first);
                }
            }
            Break::FreshAge => stored.listed_at = self.clock.now(),
            Break::Subtree
            | Break::NestedPrefixes
            | Break::DropRestOfPageOnResume
            | Break::SwallowError => {}
        }
        self.replay(
            stored.listed_at,
            vec![page(stored.objects, stored.prefixes)],
        )
    }

    fn resumable(&self, prefix: &str, delimiter: Option<&str>) -> BrokenPages {
        let key = (prefix.to_owned(), delimiter.map(str::to_owned));
        let (replay, start) = match self.store.lock().partial.get(&key) {
            Some(partial) => {
                record_read(&self.report, partial.listed_at);
                let mut replay: VecDeque<Page> = partial
                    .pages
                    .iter()
                    .map(|p| page(p.objects.clone(), p.common_prefixes.clone()))
                    .collect();
                if let Some(last) = replay.back_mut() {
                    if last.objects.is_empty() {
                        last.common_prefixes.truncate(1);
                    } else {
                        last.objects.truncate(1);
                        last.common_prefixes.clear();
                    }
                }
                (replay, Some(Position::Token(partial.token.clone())))
            }
            None => (VecDeque::new(), None),
        };
        BrokenPages::Resumable {
            replay,
            pages: Pages::new(Arc::clone(&self.source), prefix, delimiter, start),
            key,
            clock: Arc::clone(&self.clock),
            report: self.report.clone(),
            store: Arc::clone(&self.store),
        }
    }
}

impl ListingSource for BrokenSource {
    type Pages = BrokenPages;

    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> BrokenPages {
        match self.kind {
            Break::Subtree => self.subtree(prefix, delimiter),
            Break::NestedPrefixes => self.nested(prefix, delimiter),
            Break::DuplicateKey | Break::FreshAge => self.exact(prefix, delimiter),
            Break::DropRestOfPageOnResume => self.resumable(prefix, delimiter),
            Break::SwallowError => self.live(prefix, delimiter, false),
        }
    }

    async fn list_first_page(&self, prefix: &str, max_keys: i32) -> Result<FirstPage> {
        self.inner.list_first_page(prefix, max_keys).await
    }

    async fn any_key_under(&self, prefix: &str) -> Result<bool> {
        self.inner.any_key_under(prefix).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>> {
        self.inner.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.inner.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.inner.identity()
    }
}

enum BrokenPages {
    Replay(VecDeque<Page>),
    Live {
        pages: PassThroughPages<Hooked>,
        /// Store the listing under this key once it completes.
        key: Option<ListingKey>,
        seen: Stored,
        failed: bool,
        swallow: bool,
        store: Arc<Mutex<Store>>,
    },
    Resumable {
        replay: VecDeque<Page>,
        pages: Pages<Hooked>,
        key: ListingKey,
        clock: Arc<TestClock>,
        report: CoverageReport,
        store: Arc<Mutex<Store>>,
    },
}

impl PageStream for BrokenPages {
    async fn next(&mut self) -> Option<Result<Page>> {
        match self {
            Self::Replay(pages) => pages.pop_front().map(Ok),
            Self::Live {
                pages,
                key,
                seen,
                failed,
                swallow,
                store,
            } => match pages.next().await {
                Some(Ok(page)) => {
                    seen.objects.extend(page.objects.iter().cloned());
                    seen.prefixes.extend(page.common_prefixes.iter().cloned());
                    Some(Ok(page))
                }
                Some(Err(_)) if *swallow => None,
                Some(Err(e)) => {
                    *failed = true;
                    Some(Err(e))
                }
                None => {
                    if let Some(key) = key.take()
                        && !*failed
                    {
                        store.lock().complete.insert(key, seen.clone());
                    }
                    None
                }
            },
            Self::Resumable {
                replay,
                pages,
                key,
                clock,
                report,
                store,
            } => {
                if let Some(page) = replay.pop_front() {
                    return Some(Ok(page));
                }
                let sent = clock.now();
                match pages.next().await? {
                    Ok(ListedPage { page: raw, end }) => {
                        record_read(report, sent);
                        let RawPage {
                            objects,
                            common_prefixes,
                            ..
                        } = raw;
                        let mut store = store.lock();
                        match end {
                            PageEnd::More(token) => {
                                let partial = store.partial.entry(key.clone()).or_insert(Partial {
                                    pages: Vec::new(),
                                    token: String::new(),
                                    listed_at: sent,
                                });
                                partial
                                    .pages
                                    .push(page(objects.clone(), common_prefixes.clone()));
                                partial.token = token;
                            }
                            PageEnd::Done | PageEnd::Stuck => {
                                store.partial.remove(key);
                            }
                        }
                        Some(Ok(page(objects, common_prefixes)))
                    }
                    Err(e) => Some(Err(anyhow::Error::new(e))),
                }
            }
        }
    }

    fn has_more(&self) -> bool {
        match self {
            Self::Replay(pages) => !pages.is_empty(),
            Self::Live { pages, .. } => pages.has_more(),
            Self::Resumable { replay, pages, .. } => !replay.is_empty() || pages.has_more(),
        }
    }
}

#[tokio::test]
async fn oracle_catches_an_ignored_cancel() {
    messaging::silence_for_tests();
    let cancelled = case(
        &["a/1", "a/2"],
        1,
        &["a/*"],
        vec![Step::Cancel {
            glob: 0,
            after_requests: 1,
        }],
    );
    run_case(&cancelled, pass_through).await.unwrap();
    let err = run_case_with(&cancelled, pass_through, SessionBreak::IgnoreCancel)
        .await
        .expect_err("the oracle should catch an ignored cancel");
    assert!(
        err.contains("injected CancelFired, wrong terminal status"),
        "{err}"
    );
}

/// The older run of an overlap ends after the newer one; with the history's
/// `RunId` check off, its cancel overwrites the newer run's `Complete`.
#[tokio::test]
async fn oracle_catches_a_stale_run_overwriting_the_newer_one() {
    messaging::silence_for_tests();
    let overlap = case(
        &["a/1", "a/2"],
        1,
        &["a/*"],
        vec![Step::Overlap { older: 0, newer: 0 }],
    );
    run_case(&overlap, pass_through).await.unwrap();
    run_case(&overlap, real_cache).await.unwrap();
    let err = run_case_with(&overlap, pass_through, SessionBreak::StaleRunWrites)
        .await
        .expect_err("the oracle should catch a stale run's write");
    assert!(err.contains("the history differs from its model"), "{err}");
}

/// Typing through two non-matches to a match: with `History::fold` off,
/// the non-matches stay listed below it.
#[tokio::test]
async fn oracle_catches_a_fold_that_never_runs() {
    messaging::silence_for_tests();
    let typed = queries(&["a/1", "a/2"], &["a/x", "a/y", "a/*"]);
    run_case(&typed, pass_through).await.unwrap();
    run_case(&typed, real_cache).await.unwrap();
    let err = run_case_with(&typed, pass_through, SessionBreak::NoFold)
        .await
        .expect_err("the oracle should catch a fold that never runs");
    assert!(err.contains("the history differs from its model"), "{err}");
}

/// The swallowed page holds only `b`, which `*a` doesn't match, so the
/// results equal the uncached run's; the uncached run given the same fault
/// reports it, so the session must too.
#[tokio::test]
async fn oracle_catches_a_swallowed_error_on_a_page_with_no_matches() {
    let faulted = case(
        &["a", "b"],
        1,
        &["*a"],
        vec![Step::Fault {
            glob: 0,
            request: 1,
        }],
    );
    assert_catches(
        &faulted,
        Break::SwallowError,
        "the uncached run reports the same fault",
    )
    .await;
}

/// A failed `**` expansion falls back to listing the prefix whole, so the
/// query completes and the uncached run given the same fault completes
/// too. A cache that loses a page of that fallback listing must still be
/// caught: the recovered query must give exactly the faulted run's
/// results.
#[tokio::test]
async fn oracle_catches_a_recovered_fault_that_loses_a_page() {
    messaging::silence_for_tests();
    let mut recovered = case(
        &["a", "a/a/a", "ab"],
        1,
        &["**"],
        vec![Step::Fault {
            glob: 0,
            request: 1,
        }],
    );
    recovered.expand_always = false;
    run_case(&recovered, pass_through).await.unwrap();
    run_case(&recovered, real_cache).await.unwrap();
    let err = run_case(
        &recovered,
        broken_real_cache(cache::Break::DropSecondLivePage),
    )
    .await
    .expect_err("the oracle should catch a page lost after a recovered fault");
    assert!(
        err.contains("a fault was swallowed and the results differ"),
        "{err}"
    );
}
