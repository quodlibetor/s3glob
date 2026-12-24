//! Why the TUI must end without a key saying so: a signal that asks the
//! process to stop, or a terminal input that ended.
//!
//! [`Stops`] is where they come from: one stream, which the event loop polls
//! ahead of its other inputs. The signals are the core's,
//! [`s3glob::stop::StopSignals`].

use std::fmt;

use s3glob::stop::StopSignal;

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

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stop::Signal(signal) => signal.fmt(f),
            Stop::InputEnded => f.write_str("the terminal's input ended"),
        }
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
    use rustix::termios::{QueueSelector, tcflush};
    use s3glob::stop::StopSignals;
    use signal_hook::{consts::SIGHUP, flag};
    use tokio::time::{Interval, MissedTickBehavior, interval};

    use super::Stop;

    /// How often the terminal's input is checked when nothing else wakes the
    /// loop.
    const CHECK_EVERY: Duration = Duration::from_secs(1);

    /// The process's stop signals and the end of the terminal's input.
    pub(crate) struct Stops {
        signals: StopSignals,
        input: OwnedFd,
        check: Interval,
        /// SIGHUP still has its default action.
        entering: Arc<AtomicBool>,
    }

    impl Stops {
        /// Take over the stop signals, and watch the terminal's input.
        ///
        /// The TUI's thread may never read a signal here: a stopped terminal
        /// blocks a draw, and so does a clipboard program that never reads. Then
        /// the clock and the second signal of [`StopSignals`] end the process,
        /// and a closed terminal leaves nobody to send that second one.
        ///
        /// Until [`Self::entered`], and from [`Self::entering`] on, SIGHUP ends the process at once: when
        /// the terminal closes under crossterm's keyboard query, the query
        /// never returns, so nothing would read the signal here.
        pub(crate) fn install() -> io::Result<Self> {
            let entering = Arc::new(AtomicBool::new(true));
            flag::register_conditional_default(SIGHUP, Arc::clone(&entering))?;
            let signals = StopSignals::install()?;
            let mut check = interval(CHECK_EVERY);
            check.set_missed_tick_behavior(MissedTickBehavior::Delay);
            Ok(Stops {
                signals,
                input: terminal_input()?,
                check,
                entering,
            })
        }

        /// The TUI is about to take the terminal again. A SIGHUP that has come
        /// already is still to be yielded.
        pub(crate) fn entering(&self) {
            self.entering.store(true, Ordering::SeqCst);
        }

        /// Drop what was typed and that nobody has read. Only while no `Reader`
        /// runs, for the console's sake. An error is that the terminal has closed,
        /// which this yields.
        pub(crate) fn drop_unread(&self) {
            let _ = tcflush(&self.input, QueueSelector::IFlush);
        }

        /// Drop what a `Reader` that runs has left in the terminal: crossterm
        /// takes 1024 bytes of what comes at once, and the rest only when more
        /// comes. This reads nothing, so it takes no key from the reader's hands.
        pub(crate) fn drop_left_by_reader(&self) {
            self.drop_unread();
        }

        /// The TUI holds the terminal: from here SIGHUP is an item too.
        pub(crate) fn entered(&self) {
            self.entering.store(false, Ordering::SeqCst);
        }
    }

    impl Stream for Stops {
        type Item = Stop;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Stop>> {
            if let Poll::Ready(signal) = self.signals.poll_next(cx) {
                return Poll::Ready(Some(Stop::Signal(signal)));
            }
            // The clock only wakes this: the reader says nothing of an input
            // that has ended, and reads it again and again.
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
    use std::time::Duration;

    use futures_util::stream::Stream;
    use ratatui::crossterm::event;

    use super::Stop;

    /// Never yields: the console has none of these signals.
    pub(crate) struct Stops;

    impl Stops {
        pub(crate) fn install() -> io::Result<Self> {
            Ok(Stops)
        }

        pub(crate) fn entering(&self) {}

        /// Only while no `Reader` runs: one that took an event between the two
        /// calls would leave the second to wait. An error is that there is no
        /// console, which reading it says.
        #[expect(
            clippy::disallowed_methods,
            reason = "the console has no other way to drop its input, and no reader runs"
        )]
        pub(crate) fn drop_unread(&self) {
            while event::poll(Duration::ZERO).unwrap_or(false) && event::read().is_ok() {}
        }

        /// Nothing: a `Reader` goes on taking what the console has, one event at a
        /// time, so none lies there until another key. Nor could this take them:
        /// see [`Self::drop_unread`].
        pub(crate) fn drop_left_by_reader(&self) {}

        pub(crate) fn entered(&self) {}
    }

    impl Stream for Stops {
        type Item = Stop;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Stop>> {
            Poll::Pending
        }
    }
}
