//! The one owner of a run's error policy, its stop decisions and its
//! cancellation tokens.
//!
//! A run is one matcher run and, for `dl`, the downloads of what it found.
//! The matcher runs on the listing token, a child of the root; downloads
//! hold the root. Every failure is reported here with its kind, and an
//! outside cancel comes through [`RunControl::cancel`]: nothing else fires
//! a run's tokens. [`transition`] is the table in ARCHITECTURE.md's
//! *Errors and cancellation* section.
//!
//! A run also counts its live tasks: the spawn helper tracks every task
//! it starts on one of the run's tokens, and the blocking work of those
//! tasks. Once the run is sealed ([`RunControl::seal`]), an empty count
//! means the run is over.
//!
//! A task that panics records what it lost ([`Lost`]) through its token;
//! the run's readers get it, with the stop cause, from
//! [`RunControl::end`].

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use crate::retry::NO_ANSWER;
use crate::waits::{Reason, Waits};
use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Keep going after a failure, or stop at the first one (`--fail-fast`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorPolicy {
    KeepGoing,
    FailFast,
}

/// What failed. Discovery and listing failures are both `Listing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    Listing,
    Download,
}

/// The answer to [`RunControl::report`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReportOutcome {
    /// The run goes on.
    Continue,
    /// This report fired a token.
    Stopped,
    /// The part of the run this failure belongs to had already stopped.
    AlreadyStopped,
}

/// Why a run stopped. The first stop wins and is never overwritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopCause {
    None,
    FailFast(FailureKind),
    /// The server gave no sign of life for too long (`retry::Retrier`). It may
    /// have ended only a [`Stage`]: then the run went on, and lacks what that lost.
    NoAnswer,
    Cancelled,
}

/// What a panicked task took with it. Each spawn site names its own, and
/// the run fails naming every one. It carries no panic payload: a payload
/// can hold user data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lost {
    /// Everything under a prefix: a discovery scan, an existence check, or
    /// a listing fan-out task. The prefix as an `s3://` URI.
    Subtree(String),
    /// One candidate, checked as a key and as a directory.
    Candidate(String),
    /// One object's download.
    Download(String),
    /// `dl`'s dispatcher: every download it had not yet started.
    PendingDownloads,
    /// A session query's root task: everything it had not yet spawned.
    Query,
}

impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Subtree(uri) => write!(f, "everything under {uri}"),
            Self::Candidate(uri) => write!(f, "{uri} as a key or a directory"),
            Self::Download(uri) => write!(f, "the download of {uri}"),
            Self::PendingDownloads => f.write_str("every download not yet started"),
            Self::Query => f.write_str("the rest of the query"),
        }
    }
}

/// How a run ended, as its readers see it: why it stopped and what its
/// panicked tasks lost. The fields are read together or not at all, so a
/// reader that words the cause also gets every loss.
#[derive(Debug)]
pub struct RunEnd {
    cause: StopCause,
    lost: Vec<Lost>,
    unfinished: Unfinished,
}

/// In words, [`NO_ANSWER`] and one of them, for a line of an app.
impl std::fmt::Display for Unfinished {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(NO_ANSWER)?;
        match self.first() {
            None => Ok(()),
            Some((uri, 0)) => write!(f, ", listing {uri}"),
            Some((uri, more)) => write!(f, ", listing {uri} and {more} more"),
        }
    }
}

/// What a run that got no answer ([`StopCause::NoAnswer`]) had still to do; else
/// empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Unfinished {
    /// The first [`Self::NAMED`], as `s3://` URIs.
    names: BTreeSet<String>,
    count: usize,
}

impl Unfinished {
    const NAMED: usize = 10;

    #[cfg(any(test, feature = "test-support"))]
    pub fn sample(uris: &[&str]) -> Self {
        let mut unfinished = Unfinished::default();
        for uri in uris {
            unfinished.add(&Lost::Subtree((*uri).to_owned()));
        }
        unfinished
    }

    fn add(&mut self, what: &Lost) {
        let uri = match what {
            Lost::Subtree(uri) | Lost::Candidate(uri) | Lost::Download(uri) => uri,
            // Its own downloads or prefixes are named.
            Lost::PendingDownloads | Lost::Query => return,
        };
        if self.names.contains(uri) {
            return;
        }
        self.count += 1;
        if self.names.len() < Self::NAMED {
            self.names.insert(uri.clone());
        } else if self.names.last().is_some_and(|last| uri < last) && self.names.insert(uri.clone())
        {
            self.names.pop_last();
        }
    }

    /// The first in order, and how many more there are.
    pub(crate) fn first(&self) -> Option<(&str, usize)> {
        let first = self.names.first()?;
        Some((first, self.count - 1))
    }

    /// The first few, in order, and how many more there are.
    pub fn named(&self) -> (impl Iterator<Item = &str>, usize) {
        let names = self.names.iter().map(String::as_str);
        (names, self.count - self.names.len())
    }
}

impl RunEnd {
    pub fn cause(&self) -> StopCause {
        self.cause
    }

    pub fn lost(&self) -> &[Lost] {
        &self.lost
    }

    pub fn unfinished(&self) -> &Unfinished {
        &self.unfinished
    }

    pub fn into_parts(self) -> (StopCause, Vec<Lost>) {
        let Self {
            cause,
            lost,
            unfinished: _,
        } = self;
        (cause, lost)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopState {
    Running,
    /// The listing token has fired; downloads go on.
    ListingStopped,
    /// The root has fired.
    AllStopped,
    /// A cancel found the run sealed with no task live: there was nothing
    /// to stop, and the run's outcome stands.
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Report(FailureKind),
    NoAnswer,
    Cancel(Liveness),
    /// A task panicked; its `Lost` travels beside the event.
    Panicked,
}

/// Whether a run can still do anything, as a cancel finds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Liveness {
    /// Unsealed, or a task is live. An unsealed run may still be spawned
    /// on from outside its tasks, so its empty count proves nothing.
    Live,
    /// Sealed, and every task is gone: nothing will spawn again.
    Over,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fire {
    Nothing,
    Listing,
    Root,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Transition {
    fire: Fire,
    next: StopState,
    /// For a cancel, `Stopped` when it fired the root; `cancel` drops it.
    outcome: ReportOutcome,
    /// The stop this transition records. Only a transition out of
    /// `Running` has one.
    cause: Option<StopCause>,
    /// Whether the event's `Lost` is recorded: set by every `Panicked`
    /// cell, and by no other.
    records_loss: bool,
}

/// The transition table. Every (state, event, policy) is decided here.
fn transition(state: StopState, event: Event, policy: ErrorPolicy) -> Transition {
    use ErrorPolicy::{FailFast, KeepGoing};
    use FailureKind::{Download, Listing};
    use Liveness::{Live, Over};
    use StopState::{AllStopped, Ended, ListingStopped, Running};
    let stay = |next| Transition {
        fire: Fire::Nothing,
        next,
        outcome: ReportOutcome::Continue,
        cause: None,
        records_loss: false,
    };
    let already = |next| Transition {
        fire: Fire::Nothing,
        next,
        outcome: ReportOutcome::AlreadyStopped,
        cause: None,
        records_loss: false,
    };
    let stop = |fire, next, cause| Transition {
        fire,
        next,
        outcome: ReportOutcome::Stopped,
        cause,
        records_loss: false,
    };
    // A panic stops nothing: no token, the state as it was, no cause. The
    // loss is recorded whatever the state.
    let lose = |next| Transition {
        fire: Fire::Nothing,
        next,
        outcome: ReportOutcome::Continue,
        cause: None,
        records_loss: true,
    };
    match (state, event, policy) {
        (Running, Event::Report(Listing | Download), KeepGoing) => stay(Running),
        (Running, Event::Report(Listing), FailFast) => stop(
            Fire::Listing,
            ListingStopped,
            Some(StopCause::FailFast(Listing)),
        ),
        (Running, Event::Report(Download), FailFast) => {
            stop(Fire::Root, AllStopped, Some(StopCause::FailFast(Download)))
        }
        (Running, Event::NoAnswer, KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, Some(StopCause::NoAnswer))
        }
        (Running, Event::Cancel(Live), KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, Some(StopCause::Cancelled))
        }
        // The run is over: its outcome stands, so the cancel records no
        // cause.
        (Running, Event::Cancel(Over), KeepGoing | FailFast) => already(Ended),
        (Running, Event::Panicked, KeepGoing | FailFast) => lose(Running),
        (ListingStopped, Event::Report(Listing), FailFast) => already(ListingStopped),
        // Downloads still stop at the first failed download.
        (ListingStopped, Event::Report(Download) | Event::NoAnswer, FailFast) => {
            stop(Fire::Root, AllStopped, None)
        }
        (ListingStopped, Event::Cancel(Live), KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, None)
        }
        (ListingStopped, Event::Cancel(Over), KeepGoing | FailFast) => already(Ended),
        (ListingStopped, Event::Panicked, FailFast) => lose(ListingStopped),
        // Unreachable: KeepGoing leaves Running only by a cancel, which goes
        // to AllStopped. The listing has stopped, so AlreadyStopped is true.
        (ListingStopped, Event::Report(Listing | Download) | Event::NoAnswer, KeepGoing) => {
            already(ListingStopped)
        }
        (ListingStopped, Event::Panicked, KeepGoing) => Transition {
            records_loss: true,
            ..already(ListingStopped)
        },
        (
            AllStopped,
            Event::Report(Listing | Download) | Event::NoAnswer | Event::Cancel(Live | Over),
            KeepGoing | FailFast,
        ) => already(AllStopped),
        // A task whose poll began before the cancel.
        (AllStopped, Event::Panicked, KeepGoing | FailFast) => lose(AllStopped),
        // A TUI download's reader reports what it reads: the last task can
        // have sent a failure that a cancel overtook.
        (
            Ended,
            Event::Report(Listing | Download) | Event::NoAnswer | Event::Cancel(Live | Over),
            KeepGoing | FailFast,
        ) => already(Ended),
        // Unreachable: a panic is recorded by a live tracked task, and an
        // ended run has none. A loss is still never dropped.
        (Ended, Event::Panicked, KeepGoing | FailFast) => Transition {
            records_loss: true,
            ..already(Ended)
        },
    }
}

struct Inner {
    state: StopState,
    cause: StopCause,
    /// What panicked tasks lost, in the order recorded.
    lost: Vec<Lost>,
    unfinished: Unfinished,
    /// Since when S3 gave no sign, of the last stage that was given up and didn't
    /// end the run.
    waiting_since: Option<Instant>,
}

struct Shared {
    policy: ErrorPolicy,
    /// Every task spawned on either token, shared by both.
    tasks: TaskTracker,
    root: RunToken,
    listing: RunToken,
    inner: Mutex<Inner>,
}

/// A run's token, as everything but [`RunControl`] sees it: it can be
/// watched and spawned on, but not fired.
#[derive(Clone)]
pub struct RunToken {
    token: CancellationToken,
    /// See [`Stage`]; `None` of a run's own tokens.
    waiting_since: Option<Instant>,
    /// The run's record, shared by all its tokens.
    waits: Waits,
    /// The run's task count, shared by its listing and root tokens.
    tasks: TaskTracker,
    /// The run this token belongs to. Weak: the run's shared state holds
    /// its tokens.
    run: Weak<Shared>,
}

impl RunToken {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Completes once the token has fired.
    pub(crate) async fn cancelled(&self) {
        self.token.cancelled().await;
    }

    /// Count `fut` among the run's tasks until it is dropped. Disallowed
    /// outside the spawn helper, which wraps the whole cancel-select.
    pub(crate) fn track<F: Future>(
        &self,
        fut: F,
    ) -> tokio_util::task::task_tracker::TrackedFuture<F> {
        self.tasks.track_future(fut)
    }

    /// Count blocking work among the run's tasks until the returned token
    /// is dropped. Disallowed outside the spawn helper.
    pub(crate) fn count_blocking(&self) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.tasks.token()
    }

    /// A request for `what` got no answer for too long: the run ends, and names it.
    pub(crate) fn unanswered(&self, what: &Lost) {
        if let Some(shared) = self.run.upgrade() {
            let run = RunControl { shared };
            let _ = run.no_answer();
            run.shared.inner.lock().unfinished.add(what);
        }
    }

    /// Requests of a listing that are begun together, with nothing given up yet.
    pub(crate) fn stage(&self) -> Stage {
        let waiting_since = (self.run.upgrade()).and_then(|run| run.inner.lock().waiting_since);
        Stage(RunToken {
            token: self.token.child_token(),
            waiting_since,
            waits: self.waits.clone(),
            tasks: self.tasks.clone(),
            run: self.run.clone(),
        })
    }

    pub(crate) fn waiting_since(&self) -> Option<Instant> {
        self.waiting_since
    }

    pub(crate) fn waits(&self) -> &Waits {
        &self.waits
    }

    /// Name what a task leaves undone, if its run or its stage ended for want of
    /// an answer.
    pub(crate) fn left(&self, what: &Lost) {
        if let Some(run) = self.run.upgrade() {
            // Nothing else ends a stage alone.
            let is_stage_over = self.is_cancelled() && !run.listing.is_cancelled();
            let mut inner = run.inner.lock();
            if is_stage_over || inner.cause == StopCause::NoAnswer {
                inner.unfinished.add(what);
            }
        }
    }

    pub(crate) fn got_no_answer(&self) -> bool {
        (self.run.upgrade()).is_some_and(|run| run.inner.lock().cause == StopCause::NoAnswer)
    }

    /// Record on the run that a task panicked and lost `lost`. Disallowed
    /// outside the spawn helper, the one place that catches a task's
    /// panic. Does nothing once no `RunControl` is left to read it.
    pub fn record_panic(&self, lost: Lost) {
        if let Some(shared) = self.run.upgrade() {
            let _ = RunControl { shared }.apply(Event::Panicked, Some(lost), || {});
        }
    }
}

/// The token of a part of a run's listing whose requests are all begun before what
/// follows them. One that is given up ends the stage, and the run goes on with what
/// was found. The next stage takes over the time since which there was no sign
/// ([`crate::retry::in_run`]): if there still is none, the first of its
/// requests that fails ends the run.
#[derive(Clone)]
pub struct Stage(RunToken);

impl Stage {
    /// To spawn on.
    pub(crate) fn token(&self) -> &RunToken {
        &self.0
    }

    /// A request for `what` got no answer for too long, `since` then.
    pub(crate) fn unanswered(&self, since: Instant, what: &Lost) {
        let Self(token) = self;
        let Some(shared) = token.run.upgrade() else {
            return;
        };
        let was_waiting = token.waiting_since.is_some_and(|before| since <= before);
        if was_waiting || shared.policy == ErrorPolicy::FailFast {
            token.unanswered(what);
        } else {
            let mut inner = shared.inner.lock();
            inner.waiting_since = Some(since);
            inner.unfinished.add(what);
        }
        token.token.cancel();
    }

    /// For what is begun after this: a new stage, if this one was given up.
    pub(crate) fn or_next(self, run: &RunToken) -> Stage {
        match self.0.is_cancelled() && !run.is_cancelled() {
            true => run.stage(),
            false => self,
        }
    }
}

/// One per run, built by the caller and shared by everything in the run.
/// It owns the run's tokens: nothing else can fire them.
#[derive(Clone)]
pub struct RunControl {
    shared: Arc<Shared>,
}

impl RunControl {
    /// A running run under `policy`, with a fresh root token.
    pub fn new(policy: ErrorPolicy) -> Self {
        let root = CancellationToken::new();
        let listing = root.child_token();
        let tasks = TaskTracker::new();
        let waits = Waits::default();
        Self {
            shared: Arc::new_cyclic(|run| Shared {
                policy,
                root: RunToken {
                    token: root,
                    waiting_since: None,
                    waits: waits.clone(),
                    tasks: tasks.clone(),
                    run: run.clone(),
                },
                listing: RunToken {
                    token: listing,
                    waiting_since: None,
                    waits: waits.clone(),
                    tasks: tasks.clone(),
                    run: run.clone(),
                },
                tasks,
                inner: Mutex::new(Inner {
                    state: StopState::Running,
                    cause: StopCause::None,
                    lost: Vec::new(),
                    unfinished: Unfinished::default(),
                    waiting_since: None,
                }),
            }),
        }
    }

    /// Report a failure, and learn whether the run goes on.
    pub fn report(&self, kind: FailureKind) -> ReportOutcome {
        self.apply(Event::Report(kind), None, || {})
    }

    /// Report a failure and, unless the run had already stopped, call
    /// `forward` before any other item can be forwarded. `forward` runs
    /// under the lock, so it must not block, await or panic.
    pub(crate) fn report_and_forward(
        &self,
        kind: FailureKind,
        forward: impl FnOnce(),
    ) -> ReportOutcome {
        self.apply(Event::Report(kind), None, forward)
    }

    /// Report that the server gave no sign for too long, which ends the run under
    /// either policy.
    pub(crate) fn no_answer(&self) -> ReportOutcome {
        self.apply(Event::NoAnswer, None, || {})
    }

    /// The run isn't complete: a part of its listing had no sign `since` then. A
    /// [`Stage`] says so with a name.
    pub(crate) fn lacks_an_answer(&self, since: Instant) {
        (self.shared.inner.lock().waiting_since).get_or_insert(since);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn no_answer_for_test(&self) {
        let _ = self.no_answer();
    }

    /// Call `forward` only while the listing has not stopped, so nothing
    /// is forwarded after the error that stopped it. No error is forwarded of a
    /// run that got no answer, and what it had found still is. `forward` runs
    /// under the lock, so it must not block, await or panic.
    pub(crate) fn forward_while_listing(&self, forward: impl FnOnce()) -> bool {
        let inner = self.shared.inner.lock();
        let running = inner.state == StopState::Running || inner.cause == StopCause::NoAnswer;
        if running {
            forward();
        }
        running
    }

    /// Stop the whole run from outside: supersession, an explicit cancel,
    /// or the reader of the run's output going away.
    pub fn cancel(&self) {
        let _ = self.apply(Event::Cancel(Liveness::Live), None, || {});
    }

    /// Declare that everything outside the run's own tasks has spawned
    /// what it will: from now on, only a live task of the run spawns
    /// another. Only a sealed run can end (`StopState::Ended`) or drain.
    /// A caller that still spawns on the run from outside a task must not
    /// seal yet: between its spawns the count is empty while the run is
    /// not over.
    pub fn seal(&self) {
        self.shared.tasks.close();
    }

    /// Whether any task of the run is still live (not yet dropped).
    pub(crate) fn has_live_task(&self) -> bool {
        !self.shared.tasks.is_empty()
    }

    /// Whether the run is sealed with no task live: it will never do
    /// anything again.
    pub fn is_over(&self) -> bool {
        self.liveness() == Liveness::Over
    }

    /// Completes once the run is sealed, every task's future, with whatever
    /// it held, has been dropped, and all the work it gave to
    /// `crate::spawn`'s blocking functions has ended. A `tokio::fs::File`
    /// write can still be in flight. Never completes on an unsealed run.
    pub async fn drained(&self) {
        self.shared.tasks.wait().await;
    }

    /// Count a task as live until the token is dropped, as a spawned one
    /// is.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_task(&self) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.shared.tasks.token()
    }

    fn liveness(&self) -> Liveness {
        if self.shared.tasks.is_closed() && self.shared.tasks.is_empty() {
            Liveness::Over
        } else {
            Liveness::Live
        }
    }

    /// Why the run stopped and what its panicked tasks lost. Complete
    /// once [`RunControl::drained`] has resolved: a panicked task records
    /// its loss before it leaves the run's count.
    pub fn end(&self) -> RunEnd {
        let inner = self.shared.inner.lock();
        let cause = match inner.cause {
            StopCause::None if inner.waiting_since.is_some() => StopCause::NoAnswer,
            cause => cause,
        };
        RunEnd {
            cause,
            lost: inner.lost.clone(),
            unfinished: match cause {
                StopCause::NoAnswer => inner.unfinished.clone(),
                StopCause::None | StopCause::FailFast(_) | StopCause::Cancelled => {
                    Unfinished::default()
                }
            },
        }
    }

    /// The token the matcher (discovery and listing) runs on.
    pub fn listing_token(&self) -> &RunToken {
        &self.shared.listing
    }

    /// Why the run gets nowhere, if it doesn't.
    #[expect(dead_code, reason = "no app reads it before the next change")]
    pub(crate) fn waits_for(&self) -> Option<Reason> {
        self.shared.root.waits.reason()
    }

    /// The token downloads hold.
    pub(crate) fn root_token(&self) -> &RunToken {
        &self.shared.root
    }

    fn apply(&self, event: Event, lost: Option<Lost>, forward: impl FnOnce()) -> ReportOutcome {
        let (fire, outcome) = {
            let mut inner = self.shared.inner.lock();
            // Read under the lock, so the cancel and the decision it makes
            // are one step.
            let event = match event {
                Event::Cancel(_) => Event::Cancel(self.liveness()),
                Event::Report(_) | Event::NoAnswer | Event::Panicked => event,
            };
            let Transition {
                fire,
                next,
                outcome,
                cause,
                records_loss,
            } = transition(inner.state, event, self.shared.policy);
            inner.state = next;
            if records_loss {
                inner.lost.extend(lost);
            }
            // Only transitions out of `Running` carry a cause, so the first
            // stop wins.
            if let Some(cause) = cause {
                inner.cause = cause;
            }
            match outcome {
                ReportOutcome::Continue | ReportOutcome::Stopped => forward(),
                ReportOutcome::AlreadyStopped => {}
            }
            (fire, outcome)
        };
        // Fired after the lock is released: the state already says stopped,
        // so nothing more is forwarded meanwhile.
        match fire {
            Fire::Nothing => {}
            Fire::Listing => self.shared.listing.token.cancel(),
            Fire::Root => self.shared.root.token.cancel(),
        }
        outcome
    }

    #[cfg(test)]
    fn state(&self) -> StopState {
        self.shared.inner.lock().state
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use assert2::check;
    use rstest::rstest;

    use super::*;
    use ErrorPolicy::{FailFast, KeepGoing};
    use FailureKind::{Download, Listing};
    use StopState::{AllStopped, Ended, ListingStopped, Running};
    use tokio_util::task::task_tracker::TaskTrackerToken;

    /// With `--fail-fast` a listing goes on after no failure.
    #[rstest]
    #[case(KeepGoing, false)]
    #[case(FailFast, true)]
    fn a_stage_given_up_ends_a_run_that_fails_fast(
        #[case] policy: ErrorPolicy,
        #[case] is_stopped: bool,
    ) {
        let run = RunControl::new(policy);
        let stage = run.listing_token().stage();
        stage.unanswered(Instant::now(), &Lost::Subtree("s3://b/x/".to_owned()));
        check!(stage.token().is_cancelled());
        check!(run.root_token().is_cancelled() == is_stopped);
        check!(run.end().cause() == StopCause::NoAnswer);
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Fired {
        listing: bool,
        root: bool,
    }

    /// What the run's task count looks like when the event arrives.
    #[derive(Clone, Copy, Debug)]
    enum Tasks {
        /// Not sealed, no task: the CLI between two fan-outs.
        Unsealed,
        /// Sealed, one task live.
        SealedLive,
        /// Sealed, every task gone.
        SealedOver,
    }

    /// A control driven into `state` with its tasks as `tasks` says. The
    /// returned token, if any, is a live task: keep it alive.
    fn drive(
        state: StopState,
        policy: ErrorPolicy,
        tasks: Tasks,
    ) -> (RunControl, Option<TaskTrackerToken>) {
        let control = RunControl::new(policy);
        // A live task while driving, so a cancel stops the run.
        let task = control.shared.tasks.token();
        match state {
            Running => {}
            ListingStopped => {
                check!(control.report(Listing) == ReportOutcome::Stopped);
            }
            AllStopped => control.cancel(),
            Ended => {
                control.seal();
                drop(task);
                control.cancel();
                check!(control.state() == Ended);
                return (control, None);
            }
        }
        check!(control.state() == state);
        let task = match tasks {
            Tasks::Unsealed => None,
            Tasks::SealedLive => {
                control.seal();
                Some(task)
            }
            Tasks::SealedOver => {
                control.seal();
                None
            }
        };
        (control, task)
    }

    fn fire(control: &RunControl, event: Event) -> Option<ReportOutcome> {
        match event {
            Event::Report(kind) => Some(control.report(kind)),
            Event::NoAnswer => Some(control.no_answer()),
            Event::Cancel(_) => {
                control.cancel();
                None
            }
            Event::Panicked => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "drives the panicked cells as the spawn helper does"
                )]
                control.listing_token().record_panic(Lost::Query);
                None
            }
        }
    }

    fn cause(control: &RunControl) -> StopCause {
        control.end().into_parts().0
    }

    fn lost(control: &RunControl) -> Vec<Lost> {
        control.end().into_parts().1
    }

    use Tasks::{SealedLive, SealedOver, Unsealed};
    const CANCEL: Event = Event::Cancel(Liveness::Live);

    struct Want {
        fired: Fired,
        next: StopState,
        outcome: Option<ReportOutcome>,
        cause: StopCause,
    }

    fn want(
        listing: bool,
        root: bool,
        next: StopState,
        outcome: Option<ReportOutcome>,
        cause: StopCause,
    ) -> Want {
        Want {
            fired: Fired { listing, root },
            next,
            outcome,
            cause,
        }
    }

    /// One case per row of the table: which tokens the event fired, the
    /// next state, the outcome (`None` for a cancel), and the stop cause
    /// after. A cancel's liveness comes from the run's tasks, not the case.
    #[rstest]
    #[case::running_listing_keep_going((Running, Event::Report(Listing), KeepGoing, SealedLive), want(false, false, Running, Some(ReportOutcome::Continue), StopCause::None))]
    #[case::running_download_keep_going((Running, Event::Report(Download), KeepGoing, SealedLive), want(false, false, Running, Some(ReportOutcome::Continue), StopCause::None))]
    #[case::running_listing_fail_fast((Running, Event::Report(Listing), FailFast, SealedLive), want(true, false, ListingStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Listing)))]
    #[case::running_download_fail_fast((Running, Event::Report(Download), FailFast, SealedLive), want(true, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Download)))]
    #[case::running_no_answer_keep_going((Running, Event::NoAnswer, KeepGoing, SealedLive), want(true, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::NoAnswer))]
    #[case::running_no_answer_fail_fast((Running, Event::NoAnswer, FailFast, SealedLive), want(true, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::NoAnswer))]
    #[case::listing_stopped_no_answer((ListingStopped, Event::NoAnswer, FailFast, SealedLive), want(false, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Listing)))]
    #[case::all_stopped_no_answer((AllStopped, Event::NoAnswer, KeepGoing, SealedLive), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::ended_no_answer((Ended, Event::NoAnswer, KeepGoing, SealedOver), want(false, false, Ended, Some(ReportOutcome::AlreadyStopped), StopCause::None))]
    #[case::running_cancel_live_keep_going((Running, CANCEL, KeepGoing, SealedLive), want(true, true, AllStopped, None, StopCause::Cancelled))]
    #[case::running_cancel_live_fail_fast((Running, CANCEL, FailFast, SealedLive), want(true, true, AllStopped, None, StopCause::Cancelled))]
    #[case::running_cancel_unsealed_empty((Running, CANCEL, KeepGoing, Unsealed), want(true, true, AllStopped, None, StopCause::Cancelled))]
    #[case::running_cancel_over_keep_going((Running, CANCEL, KeepGoing, SealedOver), want(false, false, Ended, None, StopCause::None))]
    #[case::running_cancel_over_fail_fast((Running, CANCEL, FailFast, SealedOver), want(false, false, Ended, None, StopCause::None))]
    #[case::listing_stopped_listing((ListingStopped, Event::Report(Listing), FailFast, SealedLive), want(false, false, ListingStopped, Some(ReportOutcome::AlreadyStopped), StopCause::FailFast(Listing)))]
    #[case::listing_stopped_download((ListingStopped, Event::Report(Download), FailFast, SealedLive), want(false, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Listing)))]
    #[case::listing_stopped_cancel_live((ListingStopped, CANCEL, FailFast, SealedLive), want(false, true, AllStopped, None, StopCause::FailFast(Listing)))]
    #[case::listing_stopped_cancel_unsealed_empty((ListingStopped, CANCEL, FailFast, Unsealed), want(false, true, AllStopped, None, StopCause::FailFast(Listing)))]
    #[case::listing_stopped_cancel_over((ListingStopped, CANCEL, FailFast, SealedOver), want(false, false, Ended, None, StopCause::FailFast(Listing)))]
    #[case::all_stopped_listing_keep_going((AllStopped, Event::Report(Listing), KeepGoing, SealedLive), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_download_keep_going((AllStopped, Event::Report(Download), KeepGoing, SealedLive), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_listing_fail_fast((AllStopped, Event::Report(Listing), FailFast, SealedLive), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_download_fail_fast((AllStopped, Event::Report(Download), FailFast, SealedLive), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_cancel_live((AllStopped, CANCEL, FailFast, SealedLive), want(false, false, AllStopped, None, StopCause::Cancelled))]
    #[case::all_stopped_cancel_over((AllStopped, CANCEL, FailFast, SealedOver), want(false, false, AllStopped, None, StopCause::Cancelled))]
    #[case::ended_listing_keep_going((Ended, Event::Report(Listing), KeepGoing, SealedOver), want(false, false, Ended, Some(ReportOutcome::AlreadyStopped), StopCause::None))]
    #[case::ended_download_keep_going((Ended, Event::Report(Download), KeepGoing, SealedOver), want(false, false, Ended, Some(ReportOutcome::AlreadyStopped), StopCause::None))]
    #[case::ended_listing_fail_fast((Ended, Event::Report(Listing), FailFast, SealedOver), want(false, false, Ended, Some(ReportOutcome::AlreadyStopped), StopCause::None))]
    #[case::ended_download_fail_fast((Ended, Event::Report(Download), FailFast, SealedOver), want(false, false, Ended, Some(ReportOutcome::AlreadyStopped), StopCause::None))]
    #[case::ended_cancel((Ended, CANCEL, FailFast, SealedOver), want(false, false, Ended, None, StopCause::None))]
    #[case::running_panicked_keep_going((Running, Event::Panicked, KeepGoing, SealedLive), want(false, false, Running, None, StopCause::None))]
    #[case::running_panicked_fail_fast((Running, Event::Panicked, FailFast, SealedLive), want(false, false, Running, None, StopCause::None))]
    #[case::listing_stopped_panicked((ListingStopped, Event::Panicked, FailFast, SealedLive), want(false, false, ListingStopped, None, StopCause::FailFast(Listing)))]
    #[case::all_stopped_panicked_keep_going((AllStopped, Event::Panicked, KeepGoing, SealedLive), want(false, false, AllStopped, None, StopCause::Cancelled))]
    #[case::all_stopped_panicked_fail_fast((AllStopped, Event::Panicked, FailFast, SealedLive), want(false, false, AllStopped, None, StopCause::Cancelled))]
    fn table_cell(#[case] given: (StopState, Event, ErrorPolicy, Tasks), #[case] want: Want) {
        let (state, event, policy, tasks) = given;
        let (control, _task) = drive(state, policy, tasks);
        let before = Fired {
            listing: control.listing_token().is_cancelled(),
            root: control.root_token().is_cancelled(),
        };
        let got = fire(&control, event);
        // A token the event fired is one that was not cancelled before.
        let fired = Fired {
            listing: control.listing_token().is_cancelled() && !before.listing,
            root: control.root_token().is_cancelled() && !before.root,
        };
        check!(fired == want.fired);
        check!(control.state() == want.next);
        check!(got == want.outcome);
        check!(cause(&control) == want.cause);
        // Only a panic records a loss, and it records exactly its own.
        let want_lost = match event {
            Event::Panicked => vec![Lost::Query],
            Event::Report(_) | Event::NoAnswer | Event::Cancel(_) => Vec::new(),
        };
        check!(lost(&control) == want_lost);
    }

    /// The cells no run reaches still return a decided value: the run's
    /// state, unchanged, and nothing fired. They are driven through
    /// `transition` directly.
    #[test]
    fn unreachable_cells_change_nothing() {
        for (state, event, policy) in [
            (ListingStopped, Event::Report(Listing), KeepGoing),
            (ListingStopped, Event::Report(Download), KeepGoing),
            (ListingStopped, Event::NoAnswer, KeepGoing),
            // A sealed run with no task live never spawns again, so no
            // cancel finds an `Ended` run live.
            (Ended, Event::Cancel(Liveness::Live), KeepGoing),
            (Ended, Event::Cancel(Liveness::Live), FailFast),
            // KeepGoing never reaches ListingStopped, and an ended run has
            // no live task to panic. A loss is still recorded.
            (ListingStopped, Event::Panicked, KeepGoing),
            (Ended, Event::Panicked, KeepGoing),
            (Ended, Event::Panicked, FailFast),
        ] {
            let got = transition(state, event, policy);
            check!(got.fire == Fire::Nothing, "{state:?} {event:?}");
            check!(got.next == state, "{state:?} {event:?}");
            check!(got.cause == None, "{state:?} {event:?}");
            check!(
                got.records_loss == (event == Event::Panicked),
                "{state:?} {event:?}"
            );
        }
    }

    /// KeepGoing never reaches ListingStopped: no report under KeepGoing
    /// stops anything, so the (ListingStopped, _, KeepGoing) cells are
    /// unreachable.
    #[test]
    fn keep_going_reports_never_leave_running() {
        let control = RunControl::new(KeepGoing);
        for kind in [Listing, Download, Listing, Download] {
            check!(control.report(kind) == ReportOutcome::Continue);
        }
        check!(control.state() == Running);
        check!(!control.listing_token().is_cancelled());
        check!(cause(&control) == StopCause::None);
    }

    /// Many reports at once give at most one `Stopped` per token, and the
    /// downloads' first report always stops the root.
    #[test]
    fn concurrent_reports_stop_each_token_once() {
        const THREADS: usize = 16;
        for _round in 0..50 {
            let control = RunControl::new(FailFast);
            let barrier = Barrier::new(THREADS);
            let outcomes: Vec<(FailureKind, ReportOutcome)> = std::thread::scope(|s| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|i| {
                        let kind = if i % 2 == 0 { Listing } else { Download };
                        let control = &control;
                        let barrier = &barrier;
                        s.spawn(move || {
                            barrier.wait();
                            (kind, control.report(kind))
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let stopped = |k| {
                outcomes
                    .iter()
                    .filter(|(kind, o)| *kind == k && *o == ReportOutcome::Stopped)
                    .count()
            };
            check!(stopped(Download) == 1);
            let listing_stops = stopped(Listing);
            match cause(&control) {
                StopCause::FailFast(Listing) => {
                    check!(listing_stops == 1);
                }
                StopCause::FailFast(Download) => {
                    check!(listing_stops == 0);
                }
                other => panic!("unexpected stop cause {other:?}"),
            }
            check!(control.state() == AllStopped);
        }
    }

    /// A fail-fast report, then a cancel: the report's stop stays.
    #[test]
    fn fail_fast_then_cancel_keeps_fail_fast() {
        let control = RunControl::new(FailFast);
        check!(control.report(Download) == ReportOutcome::Stopped);
        control.cancel();
        check!(cause(&control) == StopCause::FailFast(Download));
    }

    /// A cancel, then a fail-fast report: the report records nothing.
    #[test]
    fn cancel_then_fail_fast_keeps_cancelled() {
        let control = RunControl::new(FailFast);
        control.cancel();
        check!(control.report(Download) == ReportOutcome::AlreadyStopped);
        check!(cause(&control) == StopCause::Cancelled);
    }

    /// A cancel racing a fail-fast report leaves exactly one stop cause,
    /// consistent with the report's outcome, whichever order happened.
    #[test]
    fn cancel_racing_fail_fast_records_one_cause() {
        for _round in 0..200 {
            let control = RunControl::new(FailFast);
            let barrier = Barrier::new(2);
            let outcome = std::thread::scope(|s| {
                let report = s.spawn(|| {
                    barrier.wait();
                    control.report(Download)
                });
                s.spawn(|| {
                    barrier.wait();
                    control.cancel();
                });
                report.join().unwrap()
            });
            match outcome {
                ReportOutcome::Stopped => {
                    check!(cause(&control) == StopCause::FailFast(Download));
                }
                ReportOutcome::AlreadyStopped => {
                    check!(cause(&control) == StopCause::Cancelled);
                }
                ReportOutcome::Continue => panic!("FailFast report answered Continue"),
            }
            check!(control.state() == AllStopped);
        }
    }
}
