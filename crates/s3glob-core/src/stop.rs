//! The signals that ask an app to stop, for both of them (ARCHITECTURE.md §
//! TUI § The terminal § *Ending without a key*).
//!
//! [`StopSignals`] takes them over: the first is told to the app, which stops
//! its downloads and ends. What a later one does, and how long the app may
//! take, is decided in the signal's handler, so it holds for an app whose
//! thread is blocked.

use std::fmt;

pub use sources::StopSignals;

/// A signal that asks the process to stop. It is the error the process ends
/// with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopSignal {
    /// The terminal closed.
    Hangup,
    /// Ctrl-C in the terminal, unless it is in raw mode, where that is a key.
    Interrupt,
    Terminate,
}

impl fmt::Display for StopSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            StopSignal::Hangup => "stopped by SIGHUP",
            StopSignal::Interrupt => "stopped by SIGINT",
            StopSignal::Terminate => "stopped by SIGTERM",
        })
    }
}

impl std::error::Error for StopSignal {}

impl StopSignals {
    /// The first stop signal, or a later SIGHUP. Any executor can poll it.
    pub async fn next(&mut self) -> StopSignal {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }
}

#[cfg(unix)]
mod sources {
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    use signal_hook::{flag, low_level};
    use tokio::signal::unix::{Signal, SignalKind, signal};

    use super::StopSignal;

    /// How long a clean exit may take after a stop signal, in seconds: the
    /// downloads' `STOP_WAIT`, and as much again.
    const END_WITHIN: libc::c_uint = 4;
    const _: () = assert!(END_WITHIN as u64 >= 2 * crate::app::driver::STOP_WAIT.as_secs());

    /// The process's stop signals.
    pub struct StopSignals([(StopSignal, Signal); 3]);

    impl StopSignals {
        /// Take over the stop signals. The first one is given by
        /// [`Self::poll_next`]. A SIGINT or SIGTERM after it ends the process
        /// at once. A SIGHUP after it does not: when a terminal closes, the
        /// shell and the kernel each send one, and the second would cut the
        /// cleanup short.
        ///
        /// The first one also starts a clock in the signal's handler, and the
        /// process that is still there after [`END_WITHIN`] is ended by
        /// SIGALRM.
        ///
        /// Both hold whatever the process is doing: an app's own thread may be
        /// blocked, and never get to act on what [`Self::poll_next`] gives.
        ///
        /// Must be called inside a tokio runtime.
        pub fn install() -> io::Result<Self> {
            let asked = Arc::new(AtomicBool::new(false));
            let take = |stop, kind: SignalKind| {
                let raw = kind.as_raw_value();
                match stop {
                    StopSignal::Hangup => {}
                    // A signal's actions run in the order they were
                    // registered: the other way round, the first would find
                    // `asked` set.
                    StopSignal::Interrupt | StopSignal::Terminate => {
                        flag::register_conditional_default(raw, Arc::clone(&asked))?;
                    }
                }
                let asked = Arc::clone(&asked);
                // SAFETY: the action swaps a lock-free atomic and calls
                // `alarm`, which POSIX lists as safe in a signal handler.
                unsafe {
                    low_level::register(raw, move || {
                        if !asked.swap(true, Ordering::SeqCst) {
                            libc::alarm(END_WITHIN);
                        }
                    })?;
                }
                io::Result::Ok((stop, signal(kind)?))
            };
            Ok(StopSignals([
                take(StopSignal::Hangup, SignalKind::hangup())?,
                take(StopSignal::Interrupt, SignalKind::interrupt())?,
                take(StopSignal::Terminate, SignalKind::terminate())?,
            ]))
        }

        pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<StopSignal> {
            for (stop, signal) in &mut self.0 {
                if signal.poll_recv(cx).is_ready() {
                    return Poll::Ready(*stop);
                }
            }
            Poll::Pending
        }
    }
}

#[cfg(not(unix))]
mod sources {
    use std::io;
    use std::task::{Context, Poll};

    use super::StopSignal;

    /// Never gives one: the system has none of these signals.
    pub struct StopSignals;

    impl StopSignals {
        pub fn install() -> io::Result<Self> {
            Ok(StopSignals)
        }

        pub fn poll_next(&mut self, _cx: &mut Context<'_>) -> Poll<StopSignal> {
            Poll::Pending
        }
    }
}
