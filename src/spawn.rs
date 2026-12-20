//! The one place tasks are spawned.
//!
//! Every task is tied to a cancellation token: when the token fires, the
//! task's future is dropped at its next `.await`. Clippy
//! `disallowed-methods` rejects every other way to start a task or a
//! thread (see `clippy.toml`).

use std::future::Future;

use crate::run_control::RunToken;
use tokio::task::{JoinError, JoinHandle};

/// Spawn `fut`, dropping it when `token` fires: once the token has fired,
/// `fut` is never polled again. The task counts among its run's tasks
/// until its future has been dropped.
///
/// The handle yields `None` when the token fired before `fut` finished.
pub(crate) fn spawn_until_cancelled<F>(token: &RunToken, fut: F) -> JoinHandle<Option<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let watched = token.clone();
    // Tracked around the whole select, so the task leaves its run's count
    // only once `fut`, and every lease it held, has been dropped.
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
            out = fut => Some(out),
        }
    });
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint: this task is tied to its token and counted in its run"
    )]
    tokio::spawn(tracked)
}

/// Why a spawned task ended without its output, as an error that carries
/// no panic payload: a payload can hold user data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskFailed {
    Panicked,
    Cancelled,
}

impl From<JoinError> for TaskFailed {
    fn from(e: JoinError) -> Self {
        if e.is_panic() {
            Self::Panicked
        } else {
            Self::Cancelled
        }
    }
}

impl std::fmt::Display for TaskFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Panicked => f.write_str("task panicked"),
            Self::Cancelled => f.write_str("task cancelled"),
        }
    }
}

impl std::error::Error for TaskFailed {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_control::{ErrorPolicy, RunControl};

    #[tokio::test]
    async fn task_failed_drops_the_panic_payload() {
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let handle = spawn_until_cancelled(control.listing_token(), async {
            panic!("payload-with-user-data");
        });
        let Err(e) = handle.await else {
            panic!("the task should have panicked");
        };
        // The payload is there to leak.
        assert!(format!("{e}").contains("payload-with-user-data"));
        let failed = TaskFailed::from(e);
        assert_eq!(failed, TaskFailed::Panicked);
        assert_eq!(failed.to_string(), "task panicked");
    }
}
