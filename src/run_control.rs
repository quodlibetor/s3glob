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
//! it starts on one of the run's tokens. Once the run is sealed
//! ([`RunControl::seal`]), an empty count means the run is over.

use std::sync::Arc;

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Keep going after a failure, or stop at the first one (`--fail-fast`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorPolicy {
    KeepGoing,
    FailFast,
}

/// What failed. Discovery and listing failures are both `Listing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureKind {
    Listing,
    Download,
}

/// The answer to [`RunControl::report`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReportOutcome {
    /// The run goes on.
    Continue,
    /// This report fired a token.
    Stopped,
    /// The part of the run this failure belongs to had already stopped.
    AlreadyStopped,
}

/// Why a run stopped. The first stop wins and is never overwritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopCause {
    None,
    FailFast(FailureKind),
    Cancelled,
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
    Cancel(Liveness),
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
    };
    let already = |next| Transition {
        fire: Fire::Nothing,
        next,
        outcome: ReportOutcome::AlreadyStopped,
        cause: None,
    };
    let stop = |fire, next, cause| Transition {
        fire,
        next,
        outcome: ReportOutcome::Stopped,
        cause,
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
        (Running, Event::Cancel(Live), KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, Some(StopCause::Cancelled))
        }
        // The run is over: its outcome stands, so the cancel records no
        // cause.
        (Running, Event::Cancel(Over), KeepGoing | FailFast) => already(Ended),
        (ListingStopped, Event::Report(Listing), FailFast) => already(ListingStopped),
        // Downloads still stop at the first failed download.
        (ListingStopped, Event::Report(Download), FailFast) => stop(Fire::Root, AllStopped, None),
        (ListingStopped, Event::Cancel(Live), KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, None)
        }
        (ListingStopped, Event::Cancel(Over), KeepGoing | FailFast) => already(Ended),
        // Unreachable: KeepGoing leaves Running only by a cancel, which goes
        // to AllStopped. The listing has stopped, so AlreadyStopped is true.
        (ListingStopped, Event::Report(Listing | Download), KeepGoing) => already(ListingStopped),
        (
            AllStopped,
            Event::Report(Listing | Download) | Event::Cancel(Live | Over),
            KeepGoing | FailFast,
        ) => already(AllStopped),
        // A report from an ended run is unreachable: `Ended` needs a sealed
        // run, whose every report comes from a tracked task, and none is
        // live.
        (
            Ended,
            Event::Report(Listing | Download) | Event::Cancel(Live | Over),
            KeepGoing | FailFast,
        ) => already(Ended),
    }
}

struct Inner {
    state: StopState,
    cause: StopCause,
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
pub(crate) struct RunToken {
    token: CancellationToken,
    /// The run's task count, shared by its listing and root tokens.
    tasks: TaskTracker,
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
}

/// One per run, built by the caller and shared by everything in the run.
/// It owns the run's tokens: nothing else can fire them.
#[derive(Clone)]
pub(crate) struct RunControl {
    shared: Arc<Shared>,
}

impl RunControl {
    /// A running run under `policy`, with a fresh root token.
    pub(crate) fn new(policy: ErrorPolicy) -> Self {
        let root = CancellationToken::new();
        let listing = root.child_token();
        let tasks = TaskTracker::new();
        Self {
            shared: Arc::new(Shared {
                policy,
                root: RunToken {
                    token: root,
                    tasks: tasks.clone(),
                },
                listing: RunToken {
                    token: listing,
                    tasks: tasks.clone(),
                },
                tasks,
                inner: Mutex::new(Inner {
                    state: StopState::Running,
                    cause: StopCause::None,
                }),
            }),
        }
    }

    /// Report a failure, and learn whether the run goes on.
    pub(crate) fn report(&self, kind: FailureKind) -> ReportOutcome {
        self.apply(Event::Report(kind), || {})
    }

    /// Report a failure and, unless the run had already stopped, call
    /// `forward` before any other item can be forwarded. `forward` runs
    /// under the lock, so it must not block, await or panic.
    pub(crate) fn report_and_forward(
        &self,
        kind: FailureKind,
        forward: impl FnOnce(),
    ) -> ReportOutcome {
        self.apply(Event::Report(kind), forward)
    }

    /// Call `forward` only while the listing has not stopped, so nothing
    /// is forwarded after the error that stopped it. `forward` runs under
    /// the lock, so it must not block, await or panic.
    pub(crate) fn forward_while_listing(&self, forward: impl FnOnce()) -> bool {
        let inner = self.shared.inner.lock();
        let running = inner.state == StopState::Running;
        if running {
            forward();
        }
        running
    }

    /// Stop the whole run from outside: supersession, an explicit cancel,
    /// or the reader of the run's output going away.
    pub(crate) fn cancel(&self) {
        let _ = self.apply(Event::Cancel(Liveness::Live), || {});
    }

    /// Declare that everything outside the run's own tasks has spawned
    /// what it will: from now on, only a live task of the run spawns
    /// another. Only a sealed run can end (`StopState::Ended`) or drain.
    /// A caller that still spawns on the run from outside a task must not
    /// seal: between its spawns the count is empty while the run is not
    /// over.
    pub(crate) fn seal(&self) {
        self.shared.tasks.close();
    }

    /// Whether any task of the run is still live (not yet dropped).
    pub(crate) fn has_live_task(&self) -> bool {
        !self.shared.tasks.is_empty()
    }

    /// Whether the run is sealed with no task live: it will never do
    /// anything again.
    pub(crate) fn is_over(&self) -> bool {
        self.liveness() == Liveness::Over
    }

    /// Completes once the run is sealed and every task's future, with
    /// whatever it held, has been dropped. Never completes on an unsealed
    /// run.
    pub(crate) async fn drained(&self) {
        self.shared.tasks.wait().await;
    }

    /// Count a task as live until the token is dropped, as a spawned one
    /// is.
    #[cfg(test)]
    pub(crate) fn hold_task(&self) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.shared.tasks.token()
    }

    fn liveness(&self) -> Liveness {
        if self.shared.tasks.is_closed() && self.shared.tasks.is_empty() {
            Liveness::Over
        } else {
            Liveness::Live
        }
    }

    pub(crate) fn stop_cause(&self) -> StopCause {
        self.shared.inner.lock().cause
    }

    /// The token the matcher (discovery and listing) runs on.
    pub(crate) fn listing_token(&self) -> &RunToken {
        &self.shared.listing
    }

    /// The token downloads hold.
    pub(crate) fn root_token(&self) -> &RunToken {
        &self.shared.root
    }

    fn apply(&self, event: Event, forward: impl FnOnce()) -> ReportOutcome {
        let (fire, outcome) = {
            let mut inner = self.shared.inner.lock();
            // Read under the lock, so the cancel and the decision it makes
            // are one step.
            let event = match event {
                Event::Cancel(_) => Event::Cancel(self.liveness()),
                Event::Report(_) => event,
            };
            let Transition {
                fire,
                next,
                outcome,
                cause,
            } = transition(inner.state, event, self.shared.policy);
            inner.state = next;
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
            Event::Cancel(_) => {
                control.cancel();
                None
            }
        }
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
        check!(control.stop_cause() == want.cause);
    }

    /// The cells no run reaches still return a decided value: the run's
    /// state, unchanged, and nothing fired. They are driven through
    /// `transition` directly.
    #[test]
    fn unreachable_cells_change_nothing() {
        for (state, event, policy) in [
            (ListingStopped, Event::Report(Listing), KeepGoing),
            (ListingStopped, Event::Report(Download), KeepGoing),
            // A sealed run with no task live never spawns again, so no
            // cancel finds an `Ended` run live.
            (Ended, Event::Cancel(Liveness::Live), KeepGoing),
            (Ended, Event::Cancel(Liveness::Live), FailFast),
        ] {
            let got = transition(state, event, policy);
            check!(got.fire == Fire::Nothing, "{state:?} {event:?}");
            check!(got.next == state, "{state:?} {event:?}");
            check!(got.cause == None, "{state:?} {event:?}");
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
        check!(control.stop_cause() == StopCause::None);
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
            match control.stop_cause() {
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
        check!(control.stop_cause() == StopCause::FailFast(Download));
    }

    /// A cancel, then a fail-fast report: the report records nothing.
    #[test]
    fn cancel_then_fail_fast_keeps_cancelled() {
        let control = RunControl::new(FailFast);
        control.cancel();
        check!(control.report(Download) == ReportOutcome::AlreadyStopped);
        check!(control.stop_cause() == StopCause::Cancelled);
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
                    check!(control.stop_cause() == StopCause::FailFast(Download));
                }
                ReportOutcome::AlreadyStopped => {
                    check!(control.stop_cause() == StopCause::Cancelled);
                }
                ReportOutcome::Continue => panic!("FailFast report answered Continue"),
            }
            check!(control.state() == AllStopped);
        }
    }
}
