//! The one owner of a run's error policy, its stop decisions and its
//! cancellation tokens.
//!
//! A run is one matcher run and, for `dl`, the downloads of what it found.
//! The matcher runs on the listing token, a child of the root; downloads
//! hold the root. Every failure is reported here with its kind, and an
//! outside cancel comes through [`RunControl::cancel`]: nothing else fires
//! a run's tokens. [`transition`] is the table in ARCHITECTURE.md's
//! *Errors and cancellation* section.

use std::sync::Arc;

use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Report(FailureKind),
    Cancel,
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
    use StopState::{AllStopped, ListingStopped, Running};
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
        (Running, Event::Cancel, KeepGoing | FailFast) => {
            stop(Fire::Root, AllStopped, Some(StopCause::Cancelled))
        }
        (ListingStopped, Event::Report(Listing), FailFast) => already(ListingStopped),
        // Downloads still stop at the first failed download.
        (ListingStopped, Event::Report(Download), FailFast) => stop(Fire::Root, AllStopped, None),
        (ListingStopped, Event::Cancel, KeepGoing | FailFast) => stop(Fire::Root, AllStopped, None),
        // Unreachable: KeepGoing leaves Running only by a cancel, which goes
        // to AllStopped. The listing has stopped, so AlreadyStopped is true.
        (ListingStopped, Event::Report(Listing | Download), KeepGoing) => already(ListingStopped),
        (AllStopped, Event::Report(Listing | Download) | Event::Cancel, KeepGoing | FailFast) => {
            already(AllStopped)
        }
    }
}

struct Inner {
    state: StopState,
    cause: StopCause,
}

struct Shared {
    policy: ErrorPolicy,
    root: RunToken,
    listing: RunToken,
    inner: Mutex<Inner>,
}

/// A run's token, as everything but [`RunControl`] sees it: it can be
/// watched and spawned on, but not fired.
#[derive(Clone)]
pub(crate) struct RunToken(CancellationToken);

impl RunToken {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Completes once the token has fired.
    pub(crate) async fn cancelled(&self) {
        self.0.cancelled().await;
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
        Self {
            shared: Arc::new(Shared {
                policy,
                root: RunToken(root),
                listing: RunToken(listing),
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
        let _ = self.apply(Event::Cancel, || {});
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
            Fire::Listing => self.shared.listing.0.cancel(),
            Fire::Root => self.shared.root.0.cancel(),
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
    use StopState::{AllStopped, ListingStopped, Running};

    #[derive(Debug, PartialEq, Eq)]
    struct Fired {
        listing: bool,
        root: bool,
    }

    /// A control driven into `state`, then hit with `event`.
    fn drive(state: StopState, policy: ErrorPolicy) -> RunControl {
        let control = RunControl::new(policy);
        match state {
            Running => {}
            ListingStopped => {
                check!(control.report(Listing) == ReportOutcome::Stopped);
            }
            AllStopped => control.cancel(),
        }
        check!(control.state() == state);
        control
    }

    fn fire(control: &RunControl, event: Event) -> Option<ReportOutcome> {
        match event {
            Event::Report(kind) => Some(control.report(kind)),
            Event::Cancel => {
                control.cancel();
                None
            }
        }
    }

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

    /// One case per reachable cell of the table: which tokens the event
    /// fired, the next state, the outcome (`None` for a cancel), and the
    /// stop cause after.
    #[rstest]
    #[case::running_listing_keep_going((Running, Event::Report(Listing), KeepGoing), want(false, false, Running, Some(ReportOutcome::Continue), StopCause::None))]
    #[case::running_download_keep_going((Running, Event::Report(Download), KeepGoing), want(false, false, Running, Some(ReportOutcome::Continue), StopCause::None))]
    #[case::running_listing_fail_fast((Running, Event::Report(Listing), FailFast), want(true, false, ListingStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Listing)))]
    #[case::running_download_fail_fast((Running, Event::Report(Download), FailFast), want(true, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Download)))]
    #[case::running_cancel_keep_going((Running, Event::Cancel, KeepGoing), want(true, true, AllStopped, None, StopCause::Cancelled))]
    #[case::running_cancel_fail_fast((Running, Event::Cancel, FailFast), want(true, true, AllStopped, None, StopCause::Cancelled))]
    #[case::listing_stopped_listing((ListingStopped, Event::Report(Listing), FailFast), want(false, false, ListingStopped, Some(ReportOutcome::AlreadyStopped), StopCause::FailFast(Listing)))]
    #[case::listing_stopped_download((ListingStopped, Event::Report(Download), FailFast), want(false, true, AllStopped, Some(ReportOutcome::Stopped), StopCause::FailFast(Listing)))]
    #[case::listing_stopped_cancel((ListingStopped, Event::Cancel, FailFast), want(false, true, AllStopped, None, StopCause::FailFast(Listing)))]
    #[case::all_stopped_listing_keep_going((AllStopped, Event::Report(Listing), KeepGoing), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_download_keep_going((AllStopped, Event::Report(Download), KeepGoing), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_listing_fail_fast((AllStopped, Event::Report(Listing), FailFast), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_download_fail_fast((AllStopped, Event::Report(Download), FailFast), want(false, false, AllStopped, Some(ReportOutcome::AlreadyStopped), StopCause::Cancelled))]
    #[case::all_stopped_cancel((AllStopped, Event::Cancel, FailFast), want(false, false, AllStopped, None, StopCause::Cancelled))]
    fn table_cell(#[case] given: (StopState, Event, ErrorPolicy), #[case] want: Want) {
        let (state, event, policy) = given;
        let control = drive(state, policy);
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
