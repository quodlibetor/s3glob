//! Why the TUI must end without a key saying so: a signal that asks the
//! process to stop, or a terminal input that ended.
//!
//! [`Stops`] is where they come from: one stream, which the event loop polls
//! ahead of its other inputs.

use std::fmt;

pub(super) use sources::Stops;

/// Why the TUI must end. It is the error the process ends with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(unix),
    allow(dead_code, reason = "only the unix sources and the tests make one")
)]
pub(crate) enum Stop {
    Signal(StopSignal),
    /// Nothing will ever be read from the terminal's input again.
    InputEnded,
}

/// A signal that asks the process to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(unix),
    allow(dead_code, reason = "only the unix sources and the tests make one")
)]
pub(crate) enum StopSignal {
    /// The terminal closed.
    Hangup,
    /// Sent by another process: in raw mode Ctrl-C is a key.
    Interrupt,
    Terminate,
}

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Stop::Signal(StopSignal::Hangup) => "stopped by SIGHUP",
            Stop::Signal(StopSignal::Interrupt) => "stopped by SIGINT",
            Stop::Signal(StopSignal::Terminate) => "stopped by SIGTERM",
            Stop::InputEnded => "the terminal's input ended",
        })
    }
}

impl std::error::Error for Stop {}

#[cfg(unix)]
mod sources {
    use std::fs::File;
    use std::io::{self, IsTerminal as _};
    use std::os::fd::{AsFd as _, OwnedFd};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use futures_util::stream::Stream;
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use signal_hook::{flag, low_level};
    use tokio::signal::unix::{Signal, SignalKind, signal};
    use tokio::time::{Interval, MissedTickBehavior, interval};

    use super::{Stop, StopSignal};

    /// How often the terminal's input is checked when nothing else wakes the
    /// loop.
    const CHECK_EVERY: Duration = Duration::from_secs(1);

    /// How long a clean exit may take after a stop signal, in seconds: the
    /// downloads' `STOP_WAIT`, and as much again.
    const END_WITHIN: libc::c_uint = 4;
    const _: () = assert!(END_WITHIN as u64 >= 2 * s3glob::app::driver::STOP_WAIT.as_secs());

    /// The process's stop signals and the end of the terminal's input.
    pub(crate) struct Stops {
        signals: [(StopSignal, Signal); 3],
        input: OwnedFd,
        check: Interval,
        /// SIGHUP still has its default action.
        entering: Arc<AtomicBool>,
    }

    impl Stops {
        /// Take over the stop signals. The first one is an item of the
        /// stream. A SIGINT or SIGTERM after it ends the process at once,
        /// so one whose thread is blocked (a stopped terminal, a clipboard
        /// program that never reads) can still be ended. A SIGHUP after it
        /// does not: when a terminal closes, the shell and the kernel each
        /// send one, and the second would cut the cleanup short.
        ///
        /// The first one also starts a clock in the signal's handler, and the
        /// process that is still there after [`END_WITHIN`] is ended by
        /// SIGALRM. A closed terminal needs it: crossterm can read the ended
        /// input for ever on the TUI's own thread, where nothing gets to act
        /// on the signal, and nobody is left to send a second one.
        ///
        /// Until [`Self::entered`], SIGHUP ends the process at once: when
        /// the terminal closes under crossterm's keyboard query, the query
        /// never returns, so nothing would read the signal here.
        pub(crate) fn install() -> io::Result<Self> {
            let asked = Arc::new(AtomicBool::new(false));
            let entering = Arc::new(AtomicBool::new(true));
            let take = |stop, kind: SignalKind, at_once_if: &Arc<AtomicBool>| {
                let raw = kind.as_raw_value();
                // A signal's actions run in the order they were registered:
                // the other way round, the first would find `asked` set.
                flag::register_conditional_default(raw, Arc::clone(at_once_if))?;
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
            let signals = [
                take(StopSignal::Hangup, SignalKind::hangup(), &entering)?,
                take(StopSignal::Interrupt, SignalKind::interrupt(), &asked)?,
                take(StopSignal::Terminate, SignalKind::terminate(), &asked)?,
            ];
            let mut check = interval(CHECK_EVERY);
            check.set_missed_tick_behavior(MissedTickBehavior::Delay);
            Ok(Stops {
                signals,
                input: terminal_input()?,
                check,
                entering,
            })
        }

        /// The TUI holds the terminal: from here SIGHUP is an item too.
        pub(crate) fn entered(&self) {
            self.entering.store(false, Ordering::SeqCst);
        }
    }

    impl Stream for Stops {
        type Item = Stop;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Stop>> {
            for (stop, signal) in &mut self.signals {
                if signal.poll_recv(cx).is_ready() {
                    return Poll::Ready(Some(Stop::Signal(*stop)));
                }
            }
            // The clock only wakes this. The check is made on every poll,
            // because crossterm's stream, polled after this one on the same
            // thread, never returns if it reads an input that has ended.
            while self.check.poll_tick(cx).is_ready() {}
            if has_ended(&self.input) {
                return Poll::Ready(Some(Stop::InputEnded));
            }
            Poll::Pending
        }
    }

    /// The descriptor crossterm reads keys from: stdin when it is a
    /// terminal, else the controlling terminal.
    fn terminal_input() -> io::Result<OwnedFd> {
        let stdin = io::stdin();
        if stdin.is_terminal() {
            stdin.as_fd().try_clone_to_owned()
        } else {
            Ok(File::options()
                .read(true)
                .write(true)
                .open("/dev/tty")?
                .into())
        }
    }

    /// Whether the other end of `input` is gone. It reads nothing, which
    /// would take keys from crossterm.
    fn has_ended(input: &OwnedFd) -> bool {
        // Linux reports a hang-up whatever is asked for; macOS watches a
        // descriptor only when something is.
        let mut fds = [PollFd::new(input, PollFlags::HUP)];
        let now = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // A poll that fails says nothing about the input.
        poll(&mut fds, Some(&now)).is_ok() && fds[0].revents().contains(PollFlags::HUP)
    }
}

#[cfg(not(unix))]
mod sources {
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use futures_util::stream::Stream;

    use super::Stop;

    /// Never yields: the console has none of these signals.
    pub(crate) struct Stops;

    impl Stops {
        pub(crate) fn install() -> io::Result<Self> {
            Ok(Stops)
        }

        pub(crate) fn entered(&self) {}
    }

    impl Stream for Stops {
        type Item = Stop;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Stop>> {
            Poll::Pending
        }
    }
}
