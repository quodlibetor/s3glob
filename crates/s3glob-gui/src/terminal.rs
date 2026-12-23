//! What a program that the app starts has of the terminal that the window was
//! started from: nothing (ARCHITECTURE.md § *The start screen*, *A helper that
//! may ask something*).

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd as _;

/// Leave the terminal to its shell. A `credential_process` then reads the end
/// of its input at once, and can't open `/dev/tty`: it can neither take what is
/// typed to the shell nor be stopped for trying to.
///
/// The process stays in the shell's job, so Ctrl-C there and the end of the
/// terminal still reach it. It is each process's own to give up, and one that
/// is started later has what this one has.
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
    // SAFETY: the descriptor is open, and this request has no argument.
    if unsafe { libc::ioctl(terminal.as_raw_fd(), libc::TIOCNOTTY) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
