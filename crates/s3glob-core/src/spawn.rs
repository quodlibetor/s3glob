//! The one place tasks are spawned, and the one place a task's panic is
//! caught.
//!
//! Every task is tied to a cancellation token: when the token fires, the
//! task's future is dropped at its next `.await`. A task that panics has
//! what it lost recorded on its run (ARCHITECTURE.md, *A panicked task*).
//!
//! A task's calls that can block, on a disk that doesn't answer, go to the
//! blocking pool through [`run_blocking`] and [`clean_up_blocking`]: a
//! blocked async worker stops the timers and the other tasks. Dropping the
//! task can't stop such a call, so the run counts it as it counts a task.
//!
//! Clippy `disallowed-methods` rejects every other way to start a task or
//! a thread, and every other way to catch a panic (see `clippy.toml`).

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::retry;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunToken};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Spawn `fut`, dropping it when `token` fires: once the token has fired,
/// `fut` is never polled again. The task counts among its run's tasks
/// until its future has been dropped. If `fut` panics, `lost` is recorded
/// on the run before the task leaves that count.
///
/// The handle yields `None` when the token fired before `fut` finished,
/// or when `fut` panicked.
pub fn spawn_until_cancelled<F>(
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
        fut: Some(Box::pin(retry::in_run(
            token.waiting_since(),
            token.waits().clone(),
            fut,
        ))),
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

/// Run `work`, which may block, on the blocking pool, for a task that
/// [`spawn_until_cancelled`] started on `token`.
///
/// The run counts `work` until its output has been returned here or
/// dropped, so [`RunControl::drained`] waits for it even when this task is
/// dropped first. Work that has not started when `token` fires never runs.
/// A panic in `work` is recorded as `lost`, and ends the calling task.
///
/// A cancel can drop the output on an async worker. An output whose drop
/// may block must do its blocking through [`clean_up_blocking`].
///
/// [`RunControl::drained`]: crate::run_control::RunControl::drained
pub(crate) async fn run_blocking<T>(
    token: &RunToken,
    lost: Lost,
    work: impl FnOnce() -> T + Send + 'static,
) -> T
where
    T: Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    let run = token.clone();
    spawn_counted(token, move || {
        if run.is_cancelled() {
            drop_quietly(Some(work));
            return;
        }
        let done = catch(AssertUnwindSafe(work)).map_err(|payload| {
            // Here, not in the task: a cancel may have dropped it already.
            #[expect(
                clippy::disallowed_methods,
                reason = "blocking work's panic is caught here, and its loss recorded"
            )]
            run.record_panic(lost);
            drop_quietly(Some(payload));
            LossRecorded
        });
        // Not the `JoinHandle`: it drops an unread output only after the
        // closure, and so the count, is gone.
        if let Err(unread) = tx.send(done) {
            drop_quietly(Some(unread));
        }
    });
    match rx.await {
        Ok(Ok(out)) => out,
        Ok(Err(recorded)) => std::panic::resume_unwind(Box::new(recorded)),
        // The token has fired or the runtime is shutting down: either way
        // this task is dropped, not polled again.
        Err(_) => std::future::pending().await,
    }
}

/// Blocking work with a run of its own, that goes on until it is told to stop,
/// and can then be waited for. Dropping this tells it to.
pub struct StoppableWork(RunControl);

impl StoppableWork {
    /// Run `work` on the blocking pool. It asks what it is given whether it is
    /// to stop. Must be called inside a tokio runtime.
    pub fn start(work: impl FnOnce(&dyn Fn() -> bool) + Send + 'static) -> Self {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let token = run.root_token().clone();
        let _task = spawn_until_cancelled(run.root_token(), Lost::Query, async move {
            let told = token.clone();
            let work = move || work(&|| told.is_cancelled());
            run_blocking(&token, Lost::Query, work).await;
        });
        run.seal();
        StoppableWork(run)
    }

    /// Tell the work to stop, and wait until it has returned or panicked. It
    /// was told even if this is dropped before that.
    pub async fn stop(&self) {
        self.0.cancel();
        self.0.drained().await;
    }
}

impl Drop for StoppableWork {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Run `work`, a destructor's part that may block, on the blocking pool,
/// counted in `token`'s run until it returns. It runs after a cancel too,
/// and a panic in it is discarded, as a destructor's is. The caller must
/// itself be counted in the run: a live task, its drop, or its counted
/// blocking work, which may drop an output no task is left to take.
pub(crate) fn clean_up_blocking(token: &RunToken, work: impl FnOnce() + Send + 'static) {
    spawn_counted(token, move || {
        let _ = catch(AssertUnwindSafe(work));
    });
}

/// Run `work` on the blocking pool, counted in `token`'s run until it
/// returns.
fn spawn_counted(token: &RunToken, work: impl FnOnce() + Send + 'static) {
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint counts blocking work in its run"
    )]
    let count = token.count_blocking();
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint: this work is counted in its run"
    )]
    tokio::task::spawn_blocking(move || {
        // Before `work`, so it is dropped after all that `work` holds.
        let _count = count;
        work();
    });
}

/// What a task unwinds with when its blocking work panicked: the loss is
/// already on the run.
struct LossRecorded;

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
                if let Some(lost) = this.lost.take()
                    && !payload.is::<LossRecorded>()
                {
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
        if let (Some(_), Some(lost)) = (&self.fut, self.lost.take()) {
            self.token.left(&lost);
        }
        drop_quietly(self.fut.take());
    }
}

/// Drop `value`, discarding a panic from its destructors: the task's
/// outcome has already been decided.
fn drop_quietly<T>(value: Option<T>) {
    let _ = catch(AssertUnwindSafe(move || drop(value)));
}

/// The one `catch_unwind` call, for a task's poll, its blocking work and
/// their destructors.
fn catch<R>(f: AssertUnwindSafe<impl FnOnce() -> R>) -> Result<R, Box<dyn Any + Send>> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn helper is the one place a task's panic is caught"
    )]
    std::panic::catch_unwind(f)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    use assert2::check;

    use super::*;
    use crate::run_control::{ErrorPolicy, RunControl};

    /// Start `work` as the blocking work of a task of `control`, which is
    /// then sealed, and wait until it runs. It ends once the sender is used
    /// or dropped.
    async fn held_work<T: Send + 'static>(
        control: &RunControl,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> (JoinHandle<Option<T>>, mpsc::Sender<()>) {
        let (release, released) = mpsc::channel();
        let (started, running) = oneshot::channel();
        let token = control.root_token().clone();
        let handle = spawn_until_cancelled(control.root_token(), Lost::Query, async move {
            let lost = Lost::PendingDownloads;
            run_blocking(&token, lost, move || {
                let _ = started.send(());
                let _ = released.recv();
                work()
            })
            .await
        });
        control.seal();
        running.await.unwrap();
        (handle, release)
    }

    /// An output nobody reads, because a cancel dropped the task that
    /// waited for it, is dropped while the run still counts its work.
    #[tokio::test]
    async fn an_unread_output_is_dropped_before_the_run_drains() {
        struct Output(RunControl, mpsc::Sender<bool>);
        impl Drop for Output {
            fn drop(&mut self) {
                self.1.send(self.0.has_live_task()).unwrap();
            }
        }
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let (counted, was_counted) = mpsc::channel();
        let output = Output(control.clone(), counted);
        let (handle, release) = held_work(&control, move || output).await;
        control.cancel();
        check!(let Ok(None) = handle.await);
        check!(!control.is_over());
        drop(release);
        control.drained().await;
        check!(was_counted.recv() == Ok(true));
    }

    /// One pool thread, held, so the second work is still queued at the
    /// cancel.
    #[test]
    fn work_not_started_at_the_cancel_never_runs() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let running = RunControl::new(ErrorPolicy::KeepGoing);
            let (_, release) = held_work(&running, || ()).await;

            let queued = RunControl::new(ErrorPolicy::KeepGoing);
            let ran = Arc::new(AtomicUsize::new(0));
            for cancelled in [true, false] {
                let queued = if cancelled { &queued } else { &running };
                let token = queued.root_token().clone();
                let ran = Arc::clone(&ran);
                spawn_until_cancelled(queued.root_token(), Lost::Query, async move {
                    run_blocking(&token, Lost::Query, move || {
                        ran.fetch_add(1, Ordering::SeqCst)
                    })
                    .await
                });
            }
            queued.seal();
            tokio::task::yield_now().await;
            queued.cancel();
            tokio::task::yield_now().await;
            check!(!queued.is_over(), "still in the pool's queue");
            drop(release);
            queued.drained().await;
            running.drained().await;
            // The uncancelled one.
            check!(ran.load(Ordering::SeqCst) == 1);
        });
    }

    /// Whether the task still waits for the work or a cancel has dropped
    /// it, the loss is the work's, recorded once, and the task ends.
    #[tokio::test]
    async fn a_panic_in_blocking_work_is_recorded_once() {
        for cancelled in [false, true] {
            let control = RunControl::new(ErrorPolicy::KeepGoing);
            let (handle, release) = held_work(&control, || {
                if std::hint::black_box(true) {
                    panic!("payload-with-user-data");
                }
            })
            .await;
            if cancelled {
                control.cancel();
                tokio::task::yield_now().await;
            }
            drop(release);
            control.drained().await;
            check!(control.end().into_parts().1 == [Lost::PendingDownloads]);
            check!(let Ok(None) = handle.await);
        }
    }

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
