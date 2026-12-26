//! The process that hears the terminal's signals for the app, on macOS
//! (ARCHITECTURE.md § *The start screen*, *A helper that may ask something*).
//!
//! There a terminal's Ctrl-C and its end are told only to the processes of the
//! job that have it as their controlling terminal, and the app has given it up.
//! The keeper is a fork of the app that still has it. A signal of the
//! terminal's ends the keeper, and the app then raises the same on itself. The
//! app holds a pipe to the keeper, whose end ends it, however the app ended.
//!
//! It is the keeper that is forked off, and the app that stays what the shell
//! started: AppKit may not run in a forked child.

use std::io::{self, PipeWriter};
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd as _, RawFd};
use std::ptr;

/// The terminal's signals that end a program. The app raises no other on
/// itself: a SIGTERM that is sent to the whole job reaches the app too, for
/// which a second one means to end at once.
const ENDS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGQUIT, libc::SIGHUP];

/// Those that stop one. A keeper that is stopped would hear nothing, not even
/// that the app has ended.
const STOPS: [libc::c_int; 3] = [libc::SIGTSTP, libc::SIGTTIN, libc::SIGTTOU];

/// A keeper that runs. Dropping it ends the process.
pub struct Keeper {
    pid: libc::pid_t,
    /// Close-on-exec, as std makes it: a helper that had it would keep the
    /// keeper after the app.
    pipe: PipeWriter,
}

impl Keeper {
    /// Fork a keeper, which has the terminal if the caller still does.
    pub fn start() -> io::Result<Self> {
        let (reader, pipe) = io::pipe()?;
        let mut all = MaybeUninit::uninit();
        let mut before = MaybeUninit::uninit();
        // SAFETY: `sigfillset` initialises `all`, and `pthread_sigmask`
        // `before`. The child calls only what is safe in a signal handler, as
        // the fork of a process with threads must, and never returns.
        let (pid, failed) = unsafe {
            // Until the keeper has said what each does to it.
            libc::sigfillset(all.as_mut_ptr());
            libc::pthread_sigmask(libc::SIG_SETMASK, all.as_ptr(), before.as_mut_ptr());
            let pid = libc::fork();
            if pid == 0 {
                keep(reader.as_raw_fd(), pipe.as_raw_fd());
            }
            let failed = io::Error::last_os_error();
            libc::pthread_sigmask(libc::SIG_SETMASK, before.as_ptr(), ptr::null_mut());
            (pid, failed)
        };
        if pid < 0 {
            return Err(failed);
        }
        Ok(Keeper { pid, pipe })
    }

    /// Raise on this process the signal of the terminal's that ends the keeper,
    /// for as long as the process runs.
    pub fn watch(self) -> io::Result<()> {
        let watch = move || {
            if let Some(signal) = self.wait() {
                // SAFETY: it takes no pointer.
                unsafe { libc::raise(signal) };
            }
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "it is of no run, and waits until the process ends"
        )]
        std::thread::Builder::new()
            .name("terminal-keeper".to_owned())
            .spawn(watch)?;
        Ok(())
    }

    /// Wait for the keeper's end: the signal of the terminal's that ended it.
    fn wait(self) -> Option<libc::c_int> {
        reap(self.pid)
    }

    /// End the keeper.
    pub fn end(self) {
        let Keeper { pid, pipe } = self;
        drop(pipe);
        reap(pid);
    }
}

fn reap(pid: libc::pid_t) -> Option<libc::c_int> {
    let mut status = 0;
    // SAFETY: `status` outlives the call.
    while unsafe { libc::waitpid(pid, &raw mut status, 0) } < 0 {
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return None;
        }
    }
    let signal = libc::WIFSIGNALED(status).then(|| libc::WTERMSIG(status));
    signal.filter(|signal| ENDS.contains(signal))
}

/// Be the keeper: wait for the end of the pipe, or for a signal.
///
/// # Safety
///
/// Only for a forked child, whose descriptors these are. It may allocate
/// nothing and take no lock: another thread of the parent may have held it.
unsafe fn keep(reader: RawFd, writer: RawFd) -> ! {
    // SAFETY: each call is safe in a signal handler, and `none` and `byte`
    // outlive those that take them.
    unsafe {
        // Its own copy would hold the pipe open.
        libc::close(writer);
        for signal in ENDS {
            let was = libc::signal(signal, libc::SIG_DFL);
            // The app never takes SIGQUIT: where it ignores that, as a shell's
            // background job does, it would lose its keeper by it and live on.
            if signal == libc::SIGQUIT && was == libc::SIG_IGN {
                libc::signal(signal, libc::SIG_IGN);
            }
        }
        for signal in STOPS {
            libc::signal(signal, libc::SIG_IGN);
        }
        let mut none = MaybeUninit::uninit();
        libc::sigemptyset(none.as_mut_ptr());
        libc::pthread_sigmask(libc::SIG_SETMASK, none.as_ptr(), ptr::null_mut());
        let mut byte = 0_u8;
        while libc::read(reader, (&raw mut byte).cast(), 1) < 0
            && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
        {}
        libc::_exit(0)
    }
}

#[cfg(test)]
mod tests;
