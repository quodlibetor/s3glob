//! The one place tasks are spawned, and the one place a task's panic is
//! caught.
//!
//! Every task is tied to a cancellation token: when the token fires, the
//! task's future is dropped at its next `.await`. A task that panics has
//! what it lost recorded on its run (ARCHITECTURE.md, *A panicked task*).
//! Clippy `disallowed-methods` rejects every other way to start a task or
//! a thread, and every other way to catch a panic (see `clippy.toml`).

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::run_control::{Lost, RunToken};
use tokio::task::JoinHandle;

/// Spawn `fut`, dropping it when `token` fires: once the token has fired,
/// `fut` is never polled again. The task counts among its run's tasks
/// until its future has been dropped. If `fut` panics, `lost` is recorded
/// on the run before the task leaves that count.
///
/// The handle yields `None` when the token fired before `fut` finished,
/// or when `fut` panicked.
pub(crate) fn spawn_until_cancelled<F>(
    token: &RunToken,
    lost: Lost,
    fut: F,
) -> JoinHandle<Option<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let watched = token.clone();
    let caught = CatchPanic {
        fut: Some(Box::pin(fut)),
        token: token.clone(),
        lost: Some(lost),
    };
    // Tracked around the whole select, so the task leaves its run's count
    // only once `fut`, and every lease it held, has been dropped, and only
    // after a panic's loss is recorded.
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint counts each task in its run, around the whole select"
    )]
    let tracked = token.track(async move {
        let token = watched;
        // Cancellation is checked first on every wake-up. Not
        // `run_until_cancelled`: it polls the future first, so a woken
        // future would run on to its next pending point, making a request
        // after the cancel.
        tokio::select! {
            biased;
            () = token.cancelled() => None,
            out = caught => out,
        }
    });
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint: this task is tied to its token and counted in its run"
    )]
    tokio::spawn(tracked)
}

/// Polls `fut` with each poll under `catch_unwind`. On a panic it records
/// `lost` on the run, in that same poll, then drops what is left of the
/// future and is ready with `None`.
///
/// The unwind itself drops the future's live state (its captured values
/// and its locals held across an `.await`) before the catch returns, so
/// before the record: a sender the future held can close its stream
/// first. The record is made before the task leaves its run's count, so
/// readers wait for `RunControl::drained`, not for a stream's end.
struct CatchPanic<F: Future> {
    /// `None` once finished or panicked: a taken future is never polled
    /// again.
    fut: Option<Pin<Box<F>>>,
    token: RunToken,
    lost: Option<Lost>,
}

impl<F: Future> Future for CatchPanic<F> {
    type Output = Option<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(fut) = this.fut.as_mut() else {
            return Poll::Ready(None);
        };
        match catch(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(out)) => {
                drop_quietly(this.fut.take());
                Poll::Ready(Some(out))
            }
            Err(payload) => {
                if let Some(lost) = this.lost.take() {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the one catch of a task's panic records its loss"
                    )]
                    this.token.record_panic(lost);
                }
                drop_quietly(this.fut.take());
                // The payload is never recorded: it can hold user data.
                drop_quietly(Some(payload));
                Poll::Ready(None)
            }
        }
    }
}

impl<F: Future> Drop for CatchPanic<F> {
    /// The cancel path: the future is dropped here, and a panic in its
    /// destructors is contained as after a caught panic.
    fn drop(&mut self) {
        drop_quietly(self.fut.take());
    }
}

/// Drop `value`, discarding a panic from its destructors: the task's
/// outcome has already been decided.
fn drop_quietly<T>(value: Option<T>) {
    let _ = catch(AssertUnwindSafe(move || drop(value)));
}

/// The one `catch_unwind` call.
fn catch<R>(f: AssertUnwindSafe<impl FnOnce() -> R>) -> Result<R, Box<dyn Any + Send>> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn helper is the one place a task's panic is caught"
    )]
    std::panic::catch_unwind(f)
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;
    use crate::run_control::{ErrorPolicy, RunControl};

    /// A sealed run whose only task panics: once the run has drained, the
    /// task's loss is recorded. A loss recorded after the task left the
    /// run's count would be missed by every reader that waits for
    /// `drained()`.
    #[tokio::test]
    async fn a_panicked_tasks_loss_is_recorded_before_the_run_drains() {
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let handle = spawn_until_cancelled(
            control.listing_token(),
            Lost::Subtree("s3://b/p/".to_owned()),
            async {
                if std::hint::black_box(true) {
                    panic!("payload-with-user-data");
                }
            },
        );
        control.seal();
        control.drained().await;
        let (_, lost) = control.end().into_parts();
        check!(lost == vec![Lost::Subtree("s3://b/p/".to_owned())]);
        // The handle reports no output, and no panic: it was caught.
        check!(let Ok(None) = handle.await);
    }

    /// A task that finishes, or is cancelled, records nothing.
    #[tokio::test]
    async fn a_task_that_does_not_panic_records_no_loss() {
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let done = spawn_until_cancelled(control.listing_token(), Lost::Query, async { 7 });
        check!(let Ok(Some(7)) = done.await);
        let parked = spawn_until_cancelled(
            control.listing_token(),
            Lost::Query,
            std::future::pending::<()>(),
        );
        control.cancel();
        check!(let Ok(None) = parked.await);
        control.seal();
        control.drained().await;
        check!(control.end().into_parts().1 == Vec::<Lost>::new());
    }
}
