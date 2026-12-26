//! What a program that the app starts has of the terminal that the window was
//! started from: nothing (ARCHITECTURE.md § *The start screen*, *A helper that
//! may ask something*).

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd as _;

use crate::keeper::Keeper;

/// Leave the terminal to its shell. A `credential_process` then reads the end
/// of its input at once, and can't open `/dev/tty`: it can neither take what is
/// typed to the shell nor be stopped for trying to.
///
/// The process stays in the shell's job, so Ctrl-C there and the end of the
/// terminal still reach it: on macOS by way of a [`Keeper`], elsewhere from the
/// system. It is each process's own to give up, and one that is started later
/// has what this one has.
///
/// Call it before a thread is started, and before a signal is handled.
pub fn leave() -> io::Result<()> {
    let nothing = File::open("/dev/null")?;
    // SAFETY: both are open. `nothing` owns the first, and nothing in this program
    // owns the second, stdin.
    if unsafe { libc::dup2(nothing.as_raw_fd(), libc::STDIN_FILENO) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // An error is that there is none.
    let Ok(terminal) = File::open("/dev/tty") else {
        return Ok(());
    };
    // SAFETY: neither takes a pointer.
    let leads = unsafe { libc::getsid(0) == libc::getpid() };
    if leads {
        // There is no shell to leave it to, and all in the session would be
        // told that it has gone.
        return Ok(());
    }
    // Before the terminal is left, or the keeper has none. Only on macOS:
    // elsewhere the app is told too, and a second Ctrl-C ends it at once.
    let keeper = if cfg!(target_os = "macos") {
        Keeper::start()
            .inspect_err(|err| tracing::debug!("nothing hears the terminal's signals: {err}"))
            .ok()
    } else {
        None
    };
    // SAFETY: the descriptor is open, and this request has no argument.
    if unsafe { libc::ioctl(terminal.as_raw_fd(), libc::TIOCNOTTY) } < 0 {
        let err = io::Error::last_os_error();
        if let Some(keeper) = keeper {
            keeper.end();
        }
        return Err(err);
    }
    if let Some(Err(err)) = keeper.map(Keeper::watch) {
        tracing::debug!("nothing hears the terminal's signals: {err}");
    }
    Ok(())
}
