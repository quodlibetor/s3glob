//! What a program that the app starts has of the terminal, in a shell's session
//! on a pseudo terminal of the test's.

use std::fs::File;
use std::io::Write as _;
use std::os::fd::AsFd as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use assert_fs::TempDir;
use rustix::process::{ioctl_tiocsctty, setsid};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};

use crate::launch;

/// Set in the process that is the app.
const SAID: &str = "S3GLOB_GUI_TEST_SAID";

/// Asks as a `credential_process` can: on its input, and in the terminal.
const HELPER: &str = r#"
if read -r line; then echo "it read $line"; else echo "its input has ended"; fi
if (read -r line </dev/tty) 2>/dev/null; then echo "it read in the terminal"; else echo "it has no terminal"; fi
"#;

/// The shell, which leads the session and outlives the app's Ctrl-C.
const SHELL: &str = r#"trap : INT; "$0" "$@"; echo "ended with $?" >>"$S3GLOB_GUI_TEST_SAID""#;

fn wait_for(what: &str, path: &std::path::Path) -> String {
    let from = Instant::now();
    loop {
        let said = std::fs::read_to_string(path).unwrap_or_default();
        if said.contains(what) {
            return said;
        }
        assert!(from.elapsed() < Duration::from_secs(20), "{what}: {said}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_terminal_is_seen_then_left_to_the_shell_which_keeps_the_app() {
    if let Some(said) = std::env::var_os(SAID) {
        let (has_terminal, left) = launch::ask_then_leave();
        left.unwrap();
        // It was asked before it was left, and afterwards there is none.
        assert!(has_terminal);
        assert!(!launch::ask_then_leave().0);
        // As the SDK runs one, whose input is the app's.
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let output = runtime.block_on(async {
            tokio::process::Command::new("sh")
                .args(["-c", HELPER])
                .output()
                .await
                .unwrap()
        });
        std::fs::write(&said, output.stdout).unwrap();
        // Until the terminal's Ctrl-C.
        std::thread::sleep(Duration::from_secs(20));
        return;
    }
    let dir = TempDir::new().unwrap();
    let said = dir.path().join("said");
    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&master).unwrap();
    unlockpt(&master).unwrap();
    rustix::io::fcntl_setfd(&master, rustix::io::FdFlags::CLOEXEC).unwrap();
    let name = ptsname(&master, Vec::new()).unwrap();
    let slave = || {
        let slave = File::options()
            .read(true)
            .write(true)
            .custom_flags(OpenptFlags::NOCTTY.bits().cast_signed())
            .open(name.to_str().unwrap());
        Stdio::from(slave.unwrap())
    };
    let mut master = File::from(master);
    let test = std::thread::current().name().unwrap().to_owned();
    let mut shell = Command::new("sh");
    shell
        .args(["-c", SHELL])
        .arg(std::env::current_exe().unwrap())
        .args([test.as_str(), "--exact", "--nocapture"])
        .env(SAID, &said)
        .stdin(slave())
        .stdout(slave())
        .stderr(slave());
    // SAFETY: both are single system calls, which allocate nothing.
    unsafe {
        shell.pre_exec(|| {
            setsid()?;
            ioctl_tiocsctty(std::io::stdin().as_fd())?;
            Ok(())
        });
    }
    let mut child = shell.spawn().unwrap();
    // It holds the terminal open too, whose end the last read waits for.
    drop(shell);
    // For the shell, and nobody else to read.
    master.write_all(b"secret\nsecret\n").unwrap();
    let heard = wait_for("\n", &said);
    assert_eq!(heard, "its input has ended\nit has no terminal\n");
    master.write_all(b"\x03").unwrap();
    wait_for("ended with 130", &said);
    // Read as a terminal reads: on macOS the shell's exit waits until what was
    // written there has been. The end is an error on Linux.
    std::thread::scope(|scope| {
        scope.spawn(|| std::io::copy(&mut &master, &mut std::io::sink()));
        child.wait().unwrap();
    });
}
