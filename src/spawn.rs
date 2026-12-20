//! The one place tasks are spawned.
//!
//! Every task is tied to a cancellation token: when the token fires, the
//! task's future is dropped at its next `.await`. Clippy
//! `disallowed-methods` rejects every other way to start a task or a
//! thread (see `clippy.toml`).

use std::future::Future;

use crate::run_control::RunToken;
use tokio::task::JoinHandle;

/// Spawn `fut`, dropping it when `token` fires: once the token has fired,
/// `fut` is never polled again.
///
/// The handle yields `None` when the token fired before `fut` finished.
pub(crate) fn spawn_until_cancelled<F>(token: &RunToken, fut: F) -> JoinHandle<Option<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let token = token.clone();
    #[expect(
        clippy::disallowed_methods,
        reason = "the spawn chokepoint: this task is tied to its token"
    )]
    tokio::spawn(async move {
        // Cancellation is checked first on every wake-up. Not
        // `run_until_cancelled`: it polls the future first, so a woken
        // future would run on to its next pending point, making a request
        // after the cancel.
        tokio::select! {
            biased;
            () = token.cancelled() => None,
            out = fut => Some(out),
        }
    })
}
