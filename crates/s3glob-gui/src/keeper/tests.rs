//! The keeper, on every unix. That a Mac's terminal tells it what it no longer
//! tells the app is `tests::terminal`'s to show, there.

use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use assert_fs::TempDir;
use rustix::process::{Pid, Resource, Rlimit, Signal, kill_process, setrlimit, test_kill_process};

use super::*;

/// Set in the process that is the app: the file for the keeper's and its
/// helper's ids.
const SAID: &str = "S3GLOB_GUI_TEST_KEEPER";

fn pid(raw: libc::pid_t) -> Pid {
    Pid::from_raw(raw).unwrap()
}

fn until<T>(what: &str, mut found: impl FnMut() -> Option<T>) -> T {
    let from = Instant::now();
    loop {
        if let Some(found) = found() {
            return found;
        }
        assert!(from.elapsed() < Duration::from_secs(15), "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn only_a_signal_of_the_terminals_that_ends_it_is_the_apps_too() {
    // No core of SIGQUIT's: 1 is Linux's way to say it to a program that
    // collects them.
    let no_core = Rlimit {
        current: Some(1),
        maximum: Some(1),
    };
    setrlimit(Resource::Core, no_core).unwrap();
    for (signal, heard) in [
        (Signal::INT, true),
        (Signal::QUIT, true),
        (Signal::HUP, true),
        (Signal::TERM, false),
        (Signal::KILL, false),
    ] {
        let keeper = Keeper::start().unwrap();
        let id = pid(keeper.pid);
        kill_process(id, signal).unwrap();
        let expected = heard.then_some(signal.as_raw());
        assert_eq!(keeper.wait(), expected, "{signal:?}");
        // A zombie would still be there.
        assert!(test_kill_process(id).is_err(), "{signal:?}");
    }
}

#[test]
fn an_ignored_sigquit_does_not_end_it() {
    // SAFETY: neither action runs code of the process's.
    let before = unsafe { libc::signal(libc::SIGQUIT, libc::SIG_IGN) };
    let Keeper { pid: id, pipe } = Keeper::start().unwrap();
    // SAFETY: as above.
    unsafe { libc::signal(libc::SIGQUIT, before) };
    kill_process(pid(id), Signal::QUIT).unwrap();
    // Sent before the pipe ends, so it would be what ends the keeper.
    drop(pipe);
    assert_eq!(reap(id), None);
}

#[test]
fn a_stopped_job_does_not_stop_it() {
    for signal in [Signal::TSTP, Signal::TTIN, Signal::TTOU] {
        let Keeper { pid: id, pipe } = Keeper::start().unwrap();
        kill_process(pid(id), signal).unwrap();
        drop(pipe);
        let status = until("the keeper's end", || {
            let mut status = 0;
            // SAFETY: `status` outlives the call.
            let ended =
                unsafe { libc::waitpid(id, &raw mut status, libc::WUNTRACED | libc::WNOHANG) };
            (ended != 0).then_some(status)
        });
        if libc::WIFSTOPPED(status) {
            kill_process(pid(id), Signal::KILL).unwrap();
        }
        assert!(libc::WIFEXITED(status), "{signal:?}: {status:#x}");
    }
}

/// The app, with a keeper that it watches and a helper that outlives it.
struct App {
    process: Child,
    keeper: Pid,
    helper: Pid,
}

impl App {
    fn start(dir: &Path) -> Self {
        let said = dir.join("said");
        let _ = std::fs::remove_file(&said);
        let test = std::thread::current().name().unwrap().to_owned();
        let process = Command::new(std::env::current_exe().unwrap())
            .args([test.as_str(), "--exact"])
            .env(SAID, &said)
            .spawn()
            .unwrap();
        let ids = until("the app's start", || {
            let ids = std::fs::read_to_string(&said).ok()?;
            ids.ends_with('\n').then_some(ids)
        });
        let mut ids = ids.split_whitespace().map(|id| pid(id.parse().unwrap()));
        App {
            process,
            keeper: ids.next().unwrap(),
            helper: ids.next().unwrap(),
        }
    }

    /// In the process that `start` starts.
    fn run(said: &Path) {
        for signal in ENDS {
            // SAFETY: the default action runs no code of the process's.
            unsafe { libc::signal(signal, libc::SIG_DFL) };
        }
        let keeper = Keeper::start().unwrap();
        let id = keeper.pid;
        keeper.watch().unwrap();
        let mut helper = Command::new("sleep").arg("60").spawn().unwrap();
        std::fs::write(said, format!("{id} {}\n", helper.id())).unwrap();
        // Until a signal ends it.
        std::thread::sleep(Duration::from_secs(20));
        helper.kill().unwrap();
        helper.wait().unwrap();
    }
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = kill_process(self.helper, Signal::KILL);
    }
}

#[test]
fn the_app_ends_as_its_keeper_does_and_the_keeper_with_the_app() {
    if let Some(said) = std::env::var_os(SAID) {
        return App::run(Path::new(&said));
    }
    let dir = TempDir::new().unwrap();
    for signal in [Signal::INT, Signal::HUP] {
        let mut app = App::start(dir.path());
        kill_process(app.keeper, signal).unwrap();
        let status = app.process.wait().unwrap();
        assert_eq!(status.signal(), Some(signal.as_raw()), "{status}");
    }

    let mut app = App::start(dir.path());
    test_kill_process(app.keeper).unwrap();
    app.process.kill().unwrap();
    app.process.wait().unwrap();
    until("the keeper's end", || test_kill_process(app.keeper).err());
    // The helper had not to end first.
    test_kill_process(app.helper).unwrap();
}
