//! How `s3glob tui` ends when nobody quits it, on a real pseudo-terminal:
//! what a signal, a closed terminal and an input that ends leave behind.
//! The bucket is here too, on a loopback port of its own: it answers the one
//! request of a TUI that lists nothing, the bucket's check at startup, or
//! holds one key. The way back from it to the start screen is here as well.
//!
//! Each TUI has a cleared environment and a `HOME` of the test's, which is what
//! keeps it off the person's own query log.
#![cfg(unix)]

use std::ffi::OsStr;
use std::fs::File;
use std::io::{ErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsFd as _, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use assert_fs::TempDir;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{Pid, Signal, ioctl_tiocsctty, kill_process, setsid};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use rustix::termios::{Action, Termios, Winsize, tcflow, tcgetattr, tcsetwinsize};

/// No wait in these tests is longer.
const DEADLINE: Duration = Duration::from_secs(10);

/// What the terminal answers to crossterm's keyboard query: it has the kitty
/// protocol, with no flag on, and it is a VT220.
const KEYBOARD_REPLY: &[u8] = b"\x1b[?0u\x1b[?62c";
/// The query it answers.
const KEYBOARD_QUERY: &str = "\x1b[?u\x1b[c";
/// The last of what the TUI turns on: bracketed paste.
const TAKEN: &str = "\x1b[?2004h";
const CTRL_O: &[u8] = b"\x0f";
/// What only the start screen has, where an open bucket has nothing alike.
const ON_START: &str = "Sign in with";
/// The mouse modes, bracketed paste, the keyboard flags and the alternate screen,
/// turned off.
const UNDONE: [&str; 6] = [
    "\x1b[?2004l",
    "\x1b[?1000l",
    "\x1b[?1002l",
    "\x1b[?1006l",
    "\x1b[<1u",
    "\x1b[?1049l",
];

/// A pseudo-terminal. The slave stays open here, so its settings and output
/// outlast the TUI.
struct Pty {
    master: File,
    slave: OwnedFd,
}

impl Pty {
    fn open() -> Self {
        let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
        grantpt(&master).unwrap();
        unlockpt(&master).unwrap();
        let name = ptsname(&master, Vec::new()).unwrap();
        // Or the TUI would hold its own terminal's other end open.
        rustix::io::fcntl_setfd(&master, rustix::io::FdFlags::CLOEXEC).unwrap();
        let slave = File::options()
            .read(true)
            .write(true)
            .custom_flags(OpenptFlags::NOCTTY.bits().cast_signed())
            .open(OsStr::from_bytes(name.as_bytes()))
            .unwrap();
        let size = Winsize {
            ws_row: 24,
            ws_col: 80,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        tcsetwinsize(&slave, size).unwrap();
        Pty {
            master: master.into(),
            slave: slave.into(),
        }
    }

    fn stdio(&self) -> Stdio {
        self.slave.try_clone().unwrap().into()
    }

    /// Read what has been written, waiting for up to `wait` for the first of it.
    fn read(&mut self, wait: Duration) -> Vec<u8> {
        let mut fds = [PollFd::new(&self.master, PollFlags::IN)];
        let wait = Timespec::try_from(wait).unwrap();
        if poll(&mut fds, Some(&wait)).unwrap() == 0 {
            return Vec::new();
        }
        let mut buffer = vec![0; 65536];
        let n = self.master.read(&mut buffer).unwrap();
        buffer.truncate(n);
        buffer
    }
}

/// The next connection `listener` gets.
fn next_connection(listener: &TcpListener) -> TcpStream {
    let wait = Timespec::try_from(DEADLINE).unwrap();
    let mut fds = [PollFd::new(listener, PollFlags::IN)];
    assert_eq!(poll(&mut fds, Some(&wait)).unwrap(), 1, "no request came");
    listener.accept().unwrap().0
}

/// The request that `stream` carries, in lower case. None here has a body.
fn read_request(stream: &mut TcpStream) -> String {
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        request.extend(byte);
    }
    String::from_utf8(request).unwrap().to_ascii_lowercase()
}

/// The other bucket beside `bucket`: it would name the terminal's window.
const HOSTILE: &str = "&#27;]0;owned&#7;";

/// Answer a request: a listing with the bucket's one key, the two buckets, and
/// anything else with an empty 200.
fn answer(mut stream: TcpStream) {
    let request = read_request(&mut stream);
    let listing = "<ListBucketResult><Name>bucket</Name><KeyCount>1</KeyCount>\
        <IsTruncated>false</IsTruncated><Contents><Key>a-key</Key><Size>1</Size>\
        <LastModified>2026-01-02T03:04:05.000Z</LastModified></Contents></ListBucketResult>";
    let buckets = format!(
        "<ListAllMyBucketsResult><Buckets><Bucket><Name>{HOSTILE}</Name></Bucket>\
        <Bucket><Name>bucket</Name></Bucket></Buckets></ListAllMyBucketsResult>"
    );
    let body = if request.starts_with("get /?") {
        &buckets
    } else if request.starts_with("get") {
        listing
    } else {
        ""
    };
    let length = body.len();
    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n");
    stream.write_all((head + body).as_bytes()).unwrap();
}

/// Run `test` beside a bucket that answers every request, at the endpoint it
/// is given.
fn with_bucket(test: impl FnOnce(&str)) {
    /// Ends the bucket, however the test does: its next request is the last.
    struct Last<'a>(&'a AtomicBool, SocketAddr);
    impl Drop for Last<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect(self.1);
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let last = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for stream in listener.incoming() {
                if last.load(Ordering::SeqCst) {
                    return;
                }
                answer(stream.unwrap());
            }
        });
        let _last = Last(&last, address);
        test(&format!("http://{address}"));
    });
}

/// Where s3glob keeps its state at home in `home`.
fn state_in(home: &Path) -> PathBuf {
    home.join(if cfg!(target_os = "macos") {
        "Library/Application Support/s3glob"
    } else {
        ".local/state/s3glob"
    })
}

/// A query log that never answers: opening it waits for somebody who writes to it.
fn with_silent_log(home: &Path) {
    let state = state_in(home);
    std::fs::create_dir_all(&state).unwrap();
    let log = Command::new("mkfifo")
        .arg(state.join("queries.jsonl"))
        .status();
    assert!(log.unwrap().success());
}

/// Have the query log of `home` hold `line`.
fn write_log(home: &Path, line: &str) {
    let state = state_in(home);
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join("queries.jsonl"), format!("{line}\n")).unwrap();
}

/// Have the default profile of `home` run this shell script for credentials.
fn write_helper(home: &Path, script: &str) {
    let helper = home.join("helper");
    std::fs::write(&helper, script).unwrap();
    std::fs::create_dir(home.join(".aws")).unwrap();
    let config = format!("[default]\ncredential_process = sh {}\n", helper.display());
    std::fs::write(home.join(".aws/config"), config).unwrap();
}

/// The settings a shell would find changed.
fn settings(termios: &Termios) -> impl PartialEq + std::fmt::Debug + use<> {
    (
        termios.input_modes,
        termios.output_modes,
        termios.control_modes,
        termios.local_modes,
    )
}

/// The TUI, killed if a test ends without it having ended.
struct Tui {
    child: Child,
    /// Everything it has written.
    output: String,
    /// Its home, when no other TUI has it.
    _home: Option<TempDir>,
}

impl Drop for Tui {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Tui {
    /// Start it as its own session's leader, with `terminal` as its
    /// controlling terminal and output, reading `stdin`; and wait until it
    /// asks about the keyboard, which nothing has answered.
    fn start_unanswered(terminal: &mut Pty, stdin: Stdio) -> Self {
        let home = TempDir::new().unwrap();
        let s3 = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", s3.local_addr().unwrap());
        let mut tui = Self::spawn(terminal, stdin, home.path(), &endpoint, &["bucket"]);
        tui._home = Some(home);
        answer(next_connection(&s3));
        tui.read_until(terminal, KEYBOARD_QUERY);
        tui
    }

    /// Start it with these arguments.
    fn spawn(terminal: &Pty, stdin: Stdio, home: &Path, endpoint: &str, args: &[&str]) -> Self {
        Self::spawn_with(terminal, stdin, home, endpoint, args, &[])
    }

    /// Start it with these arguments, and `env` in its environment too.
    fn spawn_with(
        terminal: &Pty,
        stdin: Stdio,
        home: &Path,
        endpoint: &str,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        // Not `env!`: CI runs these from an archive, where the path differs.
        let mut command = Command::new(assert_cmd::cargo::cargo_bin("s3glob"));
        command
            .arg("tui")
            .args(args)
            .env_clear()
            .env("HOME", home)
            .env("TERM", "xterm-256color")
            .env("AWS_ENDPOINT_URL", endpoint)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_REGION", "us-east-1")
            .env("TUI_PANEL_SELECT_CLIPBOARD", "none")
            .envs(env.iter().copied())
            .stdin(stdin)
            .stdout(terminal.stdio())
            .stderr(terminal.stdio());
        // They would come before the credentials of a home that has a profile.
        if !home.join(".aws").exists() {
            command
                .env("AWS_ACCESS_KEY_ID", "test")
                .env("AWS_SECRET_ACCESS_KEY", "test");
        }
        // Without it an instrumented binary writes its coverage to the
        // working directory.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        // SAFETY: both are single system calls, which allocate nothing.
        unsafe {
            command.pre_exec(|| {
                setsid()?;
                ioctl_tiocsctty(std::io::stdout().as_fd())?;
                Ok(())
            });
        }
        Tui {
            child: command.spawn().unwrap(),
            output: String::new(),
            _home: None,
        }
    }

    /// Start it at home in `home`, with a bucket that is there, and wait until
    /// it holds the terminal.
    fn at_home(terminal: &mut Pty, home: &Path, endpoint: &str, args: &[&str]) -> Self {
        let stdin = terminal.stdio();
        let mut tui = Self::spawn(terminal, stdin, home, endpoint, args);
        tui.read_until(terminal, KEYBOARD_QUERY);
        terminal.master.write_all(KEYBOARD_REPLY).unwrap();
        tui.read_until(terminal, TAKEN);
        tui
    }

    /// Start it, reading `input` or else `terminal`, and wait until it holds
    /// the terminal and has drawn.
    fn start(terminal: &mut Pty, input: Option<&mut Pty>) -> Self {
        let stdin = input
            .as_ref()
            .map_or_else(|| terminal.stdio(), |i| i.stdio());
        let mut tui = Self::start_unanswered(terminal, stdin);
        let keys = input.unwrap_or(terminal);
        keys.master.write_all(KEYBOARD_REPLY).unwrap();
        tui.read_until(terminal, TAKEN);
        tui.read_until(terminal, "Pattern");
        assert!(tui.output.contains("\x1b[>1u"), "{:?}", tui.output);
        tui
    }

    fn read_until(&mut self, terminal: &mut Pty, text: &str) {
        let deadline = Instant::now() + DEADLINE;
        while !self.output.contains(text) {
            assert!(Instant::now() < deadline, "no {text:?}: {:?}", self.output);
            let read = terminal.read(Duration::from_millis(100));
            self.output.push_str(&String::from_utf8_lossy(&read));
        }
    }

    fn signal(&self, signal: Signal) {
        kill_process(Pid::from_child(&self.child), signal).unwrap();
    }

    /// Wait for it to end within `limit`, reading what it writes to
    /// `terminal`, if that is still open.
    fn end(&mut self, mut terminal: Option<&mut Pty>, limit: Duration) -> ExitStatus {
        let deadline = Instant::now() + limit;
        loop {
            let status = self.child.try_wait().unwrap();
            // After the status, so nothing written before the end is missed.
            if let Some(terminal) = &mut terminal {
                loop {
                    let read = terminal.read(Duration::ZERO);
                    if read.is_empty() {
                        break;
                    }
                    self.output.push_str(&String::from_utf8_lossy(&read));
                }
            }
            if let Some(status) = status {
                return status;
            }
            assert!(Instant::now() < deadline, "it never ended");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// It ended with an error that says `why`, on the normal screen, and
    /// undid what it had turned on.
    fn assert_restored(&self, status: ExitStatus, why: &str) {
        assert_eq!(status.code(), Some(1), "{status:?}: {:?}", self.output);
        for sequence in UNDONE {
            let count = self.output.matches(sequence).count();
            assert_eq!(count, 1, "{sequence:?} in {:?}", self.output);
        }
        let normal_screen = self.output.rsplit("\x1b[?1049l").next().unwrap();
        let says = format!("Error: {why}\r\n");
        assert!(normal_screen.contains(&says), "{normal_screen:?}");
    }
}

#[test]
fn a_signal_ends_the_tui_and_restores_the_terminal() {
    for (signal, why) in [
        (Signal::TERM, "stopped by SIGTERM"),
        (Signal::HUP, "stopped by SIGHUP"),
        (Signal::INT, "stopped by SIGINT"),
    ] {
        let mut terminal = Pty::open();
        let before = settings(&tcgetattr(&terminal.slave).unwrap());
        let mut tui = Tui::start(&mut terminal, None);
        assert_ne!(settings(&tcgetattr(&terminal.slave).unwrap()), before);
        tui.signal(signal);
        let status = tui.end(Some(&mut terminal), DEADLINE);
        tui.assert_restored(status, why);
        assert_eq!(settings(&tcgetattr(&terminal.slave).unwrap()), before);
    }
}

/// It ends on the normal screen, which it never left, and says that S3
/// throttled it as well as what failed.
#[test]
fn a_tui_that_cannot_connect_says_why() {
    let mut terminal = Pty::open();
    let home = TempDir::new().unwrap();
    let s3 = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", s3.local_addr().unwrap());
    let args = ["bucket", "--max-retries=1", "--max-backoff=0.01"];
    let stdin = terminal.stdio();
    let mut tui = Tui::spawn(&terminal, stdin, home.path(), &endpoint, &args);
    for _ in 0..2 {
        let mut stream = next_connection(&s3);
        read_request(&mut stream);
        let slow_down = "HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        stream.write_all(slow_down.as_bytes()).unwrap();
    }
    let status = tui.end(Some(&mut terminal), DEADLINE);
    assert_eq!(status.code(), Some(1), "{:?}", tui.output);
    for says in [
        "S3 throttled 1 request ",
        "Error: failed to find the bucket's region, asked in us-east-1, from AWS_REGION",
    ] {
        assert!(tui.output.contains(says), "{says:?}: {:?}", tui.output);
    }
    assert!(!tui.output.contains("\x1b[?1049h"), "{:?}", tui.output);
}

/// There are keys in its environment. The bucket is in another region, for
/// which there is a second client.
#[test]
fn no_sign_request_sends_no_credentials() {
    for (args, signed) in [
        (&["bucket/a*"][..], true),
        (&["bucket/a*", "--no-sign-request"], false),
    ] {
        let mut terminal = Pty::open();
        let home = TempDir::new().unwrap();
        let s3 = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", s3.local_addr().unwrap());
        let mut tui = Tui::spawn(&terminal, terminal.stdio(), home.path(), &endpoint, args);
        let mut asked = next_connection(&s3);
        let head = read_request(&mut asked);
        asked
            .write_all(
                b"HTTP/1.1 400 Bad Request\r\nx-amz-bucket-region: eu-west-1\r\n\
                content-length: 0\r\nconnection: close\r\n\r\n",
            )
            .unwrap();
        drop(asked);
        tui.read_until(&mut terminal, KEYBOARD_QUERY);
        terminal.master.write_all(KEYBOARD_REPLY).unwrap();
        let listing = read_request(&mut next_connection(&s3));
        assert!(listing.starts_with("get"), "{listing:?}");
        assert_eq!(listing.contains("/eu-west-1/s3/"), signed, "{listing:?}");
        for request in [head, listing] {
            let has_it = request.contains("\r\nauthorization:");
            assert_eq!(has_it, signed, "{request:?}");
        }
    }
}

/// crossterm doesn't report it: it reads the ended input again and again.
#[test]
fn input_that_ends_ends_the_tui_while_its_terminal_lives() {
    let mut terminal = Pty::open();
    let mut input = Pty::open();
    let mut tui = Tui::start(&mut terminal, Some(&mut input));
    // Until the reader waits for a key, and the loop for its clock.
    thread::sleep(Duration::from_millis(200));
    drop(input);
    let status = tui.end(Some(&mut terminal), Duration::from_secs(3));
    tui.assert_restored(status, "the terminal's input ended");
}

/// Every write fails then, ratatui's complaint about the hidden cursor
/// included.
#[test]
fn a_terminal_that_closes_ends_the_tui_without_a_panic() {
    let mut terminal = Pty::open();
    let mut tui = Tui::start(&mut terminal, None);
    // To the Download button, where the cursor is hidden.
    let seen = tui.output.len();
    terminal.master.write_all(b"\t").unwrap();
    let deadline = Instant::now() + DEADLINE;
    while !tui.output[seen..].contains("\x1b[?25l") {
        assert!(Instant::now() < deadline, "{:?}", &tui.output[seen..]);
        let read = terminal.read(Duration::from_millis(100));
        tui.output.push_str(&String::from_utf8_lossy(&read));
    }
    drop(terminal);
    let status = tui.end(None, DEADLINE);
    // Not by the clock.
    assert_eq!(status.code(), Some(1), "{status:?}");
}

/// From the restore on, what is typed is the shell's, however long the TUI
/// still takes to end. Here it waits for a query log that never answers.
#[test]
fn a_tui_that_is_slow_to_end_leaves_the_keys_to_the_shell() {
    let home = TempDir::new().unwrap();
    with_silent_log(home.path());
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &["bucket"]);
        terminal.master.write_all(b"\x03").unwrap();
        tui.read_until(&mut terminal, "\x1b[?1049l");
        // A line now and then: the first may still go to a look for keys that
        // had begun.
        let (mut typed, mut left) = (0, 0);
        while tui.child.try_wait().unwrap().is_none() {
            terminal.master.write_all(b"ls\n").unwrap();
            typed += 1;
            thread::sleep(Duration::from_millis(20));
            left = left.max(rustix::io::ioctl_fionread(&terminal.slave).unwrap() / 3);
        }
        assert!(left >= 3, "{left} of {typed} lines are left");
    });
}

/// What a terminal sends for a paste of `text`: `bracketed`, or as keys.
fn paste(text: &[u8], bracketed: bool) -> Vec<u8> {
    if bracketed {
        [b"\x1b[200~", text, b"\x1b[201~"].concat()
    } else {
        text.to_vec()
    }
}

/// All of a long paste is there with no other key, on both screens and however the
/// terminal sends it; none of a bracketed one is a key; and Ctrl-C after it, of a
/// megabyte too, ends the TUI.
#[test]
fn a_long_paste_is_read_to_its_end() {
    let home = TempDir::new().unwrap();
    // More than crossterm reads at once. `C-u` keeps the text short: it is drawn
    // after each key.
    let as_keys = [&b"0123456789\x15".repeat(150)[..], b"!"].concat();
    let as_text = [&b"0123456789".repeat(400)[..], b"E\r\nN\rD\r\r"].concat();
    let too_long = b"y\r\t\n".repeat(1 << 18);
    with_bucket(|endpoint| {
        for (args, there) in [(&[][..], "bucket/glob"), (&["bucket"], "Pattern")] {
            for (text, bracketed, shows) in [
                (&as_keys, false, "!"),
                (&as_text, true, "789END"),
                (&too_long, true, "4,096"),
            ] {
                let mut terminal = Pty::open();
                let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, args);
                tui.read_until(&mut terminal, there);
                let pasted = paste(text, bracketed);
                terminal.master.write_all(&pasted).unwrap();
                tui.read_until(&mut terminal, shows);
                terminal.master.write_all(b"\x03").unwrap();
                let status = tui.end(Some(&mut terminal), DEADLINE);
                assert_eq!(status.code(), Some(0), "{:?}", tui.output);
                assert!(!tui.output.contains("Connecting"), "{:?}", tui.output);
            }
        }
    });
}

/// Going back, here with a query log that never answers: what is typed with Ctrl-O
/// goes nowhere, what is typed once the start screen is there goes to it whole, and
/// a Ctrl-C a moment after Ctrl-O ends the TUI.
#[test]
fn each_key_goes_to_the_screen_it_was_typed_on() {
    let home = TempDir::new().unwrap();
    with_silent_log(home.path());
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &["bucket/a*"]);
        tui.read_until(&mut terminal, "a-key");
        tui.output.clear();
        terminal.master.write_all(b"\x0fzz\r").unwrap();
        tui.read_until(&mut terminal, ON_START);
        tui.output.clear();
        terminal.master.write_all(b"-ke?\r").unwrap();
        tui.read_until(&mut terminal, ": a*-ke? · 1");
        tui.output.clear();
        terminal.master.write_all(CTRL_O).unwrap();
        thread::sleep(Duration::from_millis(50));
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
        assert!(!tui.output.contains(ON_START), "{:?}", tui.output);
    });
}

/// Nor does more than comes in one read, from a terminal that sends a paste as keys.
#[test]
fn a_long_paste_behind_ctrl_o_opens_nothing() {
    let home = TempDir::new().unwrap();
    let s3 = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", s3.local_addr().unwrap());
    let mut terminal = Pty::open();
    let stdin = terminal.stdio();
    let mut tui = Tui::spawn(&terminal, stdin, home.path(), &endpoint, &["bucket"]);
    answer(next_connection(&s3));
    tui.read_until(&mut terminal, KEYBOARD_QUERY);
    terminal.master.write_all(KEYBOARD_REPLY).unwrap();
    tui.read_until(&mut terminal, "Pattern");
    // As much as a terminal holds, nearly.
    let pasted = [CTRL_O, &b"other/a*\r".repeat(440)].concat();
    terminal.master.write_all(&pasted).unwrap();
    tui.read_until(&mut terminal, ON_START);
    tui.output.clear();
    terminal.master.write_all(b"k").unwrap();
    // Right after "bucket/", in the box.
    tui.read_until(&mut terminal, "\x1b[2;9Hk");
    terminal.master.write_all(b"\x03").unwrap();
    let status = tui.end(Some(&mut terminal), DEADLINE);
    assert_eq!(status.code(), Some(0), "{:?}", tui.output);
    assert!(!tui.output.contains("Connecting"), "{:?}", tui.output);
    s3.set_nonblocking(true).unwrap();
    let asked = s3.accept().map_err(|e| e.kind());
    assert!(matches!(asked, Err(ErrorKind::WouldBlock)), "{asked:?}");
}

/// crossterm waits for the answer there, on the TUI's own thread, so nothing could
/// act on a SIGHUP that was caught.
#[test]
fn a_terminal_that_closes_under_the_keyboard_query_ends_the_tui() {
    let mut terminal = Pty::open();
    let stdin = terminal.stdio();
    let mut tui = Tui::start_unanswered(&mut terminal, stdin);
    drop(terminal);
    let status = tui.end(None, DEADLINE);
    assert_eq!(status.signal(), Some(Signal::HUP.as_raw()), "{status:?}");
}

/// The same when the TUI takes the terminal again after a program had it.
#[test]
fn a_terminal_that_closes_under_the_second_keyboard_query_ends_the_tui() {
    let home = TempDir::new().unwrap();
    let script = r#"echo '{"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "s"}'"#;
    write_helper(home.path(), script);
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &[]);
        tui.output.clear();
        terminal.master.write_all(b"bucket/a*\r").unwrap();
        tui.read_until(&mut terminal, KEYBOARD_QUERY);
        drop(terminal);
        let status = tui.end(None, DEADLINE);
        assert_eq!(status.signal(), Some(Signal::HUP.as_raw()), "{status:?}");
    });
}

/// Blocked as below, with nobody to send a second signal: the clock that
/// the first one started ends it, and a repeat doesn't restart that.
#[test]
fn one_signal_ends_a_blocked_tui_in_time() {
    let mut terminal = Pty::open();
    let mut tui = Tui::start(&mut terminal, None);
    tcflow(&terminal.slave, Action::OOff).unwrap();
    let first = Instant::now();
    tui.signal(Signal::HUP);
    thread::sleep(Duration::from_secs(2));
    tui.signal(Signal::HUP);
    let status = tui.end(None, DEADLINE);
    assert_eq!(status.signal(), Some(Signal::ALARM.as_raw()), "{status:?}");
    // From the second, it would be 6 s.
    assert!(first.elapsed() < Duration::from_millis(5500));
}

/// The first signal's restore waits for a terminal that takes no output. A
/// second SIGHUP doesn't count: a terminal that closes sends two.
#[test]
fn a_second_signal_ends_a_tui_that_is_blocked() {
    for caught in [&[Signal::TERM][..], &[Signal::HUP, Signal::HUP]] {
        let mut terminal = Pty::open();
        let mut tui = Tui::start(&mut terminal, None);
        tcflow(&terminal.slave, Action::OOff).unwrap();
        for signal in caught {
            tui.signal(*signal);
            thread::sleep(Duration::from_millis(200));
            assert_eq!(tui.child.try_wait().unwrap(), None, "{signal:?}");
        }
        tui.signal(Signal::TERM);
        let status = tui.end(None, DEADLINE);
        assert_eq!(status.signal(), Some(Signal::TERM.as_raw()), "{status:?}");
    }
}

/// The next TUI shows what one that was killed had run, as an earlier app's.
/// Turned off, one writes nothing, even when it ends by itself.
#[test]
fn a_killed_tui_leaves_its_history_to_the_next() {
    let home = TempDir::new().unwrap();
    let state = state_in(home.path());
    let log = state.join("queries.jsonl");
    // What only a past entry says, a word of "ran just now": the terminal is
    // sent the words of a line apart.
    let ran = "ran";
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let off = ["--no-history", "bucket/a*"];
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &off);
        tui.read_until(&mut terminal, "a-key");
        // Ctrl-C, which waits for the log.
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
        assert!(!state.exists());

        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &["bucket/a*"]);
        let deadline = Instant::now() + DEADLINE;
        while !std::fs::read_to_string(&log).is_ok_and(|text| text.ends_with('}')) {
            assert!(
                Instant::now() < deadline,
                "nothing logged: {:?}",
                tui.output
            );
            let read = terminal.read(Duration::from_millis(20));
            tui.output.push_str(&String::from_utf8_lossy(&read));
        }
        assert!(!tui.output.contains(ran), "{:?}", tui.output);
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(logged.contains(r#""sign_in":"usual""#), "{logged:?}");
        tui.signal(Signal::KILL);
        assert_eq!(
            tui.end(None, DEADLINE).signal(),
            Some(Signal::KILL.as_raw())
        );

        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &["bucket"]);
        tui.read_until(&mut terminal, ran);
        assert!(tui.output.contains("a*"), "{:?}", tui.output);
    });
}

/// The home has a profile, which the environment chooses.
#[test]
fn a_run_under_aws_profile_names_it() {
    let home = TempDir::new().unwrap();
    std::fs::create_dir(home.path().join(".aws")).unwrap();
    let config = "[profile work]\naws_access_key_id = test\naws_secret_access_key = test\n";
    std::fs::write(home.path().join(".aws/config"), config).unwrap();
    let log = state_in(home.path()).join("queries.jsonl");
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let stdin = terminal.stdio();
        let env = [("AWS_PROFILE", "work"), ("AWS_REGION", "eu-west-1")];
        let args = ["bucket/a*"];
        let mut tui = Tui::spawn_with(&terminal, stdin, home.path(), endpoint, &args, &env);
        tui.read_until(&mut terminal, KEYBOARD_QUERY);
        terminal.master.write_all(KEYBOARD_REPLY).unwrap();
        tui.read_until(&mut terminal, "a-key");
        // Ctrl-C, which waits for the log.
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains(r#""sign_in":{"profile":"work"}"#),
            "{logged:?}"
        );
        // Asked first, though nothing said it but the environment.
        assert!(logged.contains(r#""region":"eu-west-1""#), "{logged:?}");

        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &[]);
        tui.read_until(&mut terminal, "profile work");
    });
}

/// With no argument, a search of an earlier run opens from the start screen, in
/// the terminal that was entered once.
#[test]
fn no_argument_opens_what_is_picked() {
    let home = TempDir::new().unwrap();
    with_bucket(|endpoint| {
        let line = format!(
            r#"{{"at":"2026-01-02T03:04:05Z","bucket":"bucket","endpoint":"{endpoint}","glob":"a*","matches":9,"end":"complete","sign_in":"usual"}}"#
        );
        write_log(home.path(), &line);
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &[]);
        tui.read_until(&mut terminal, "bucket/a*");
        terminal.master.write_all(b"\x1b[B\r").unwrap();
        tui.read_until(&mut terminal, "a-key");
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
        let entered = tui.output.matches(TAKEN).count();
        assert_eq!(entered, 1, "{:?}", tui.output);
    });
}

/// Ctrl-L lists the account's buckets and one opens. A name that the server chose
/// never reaches the terminal as it is, nor a log line.
#[test]
fn a_buckets_name_is_drawn_as_a_key_is() {
    let home = TempDir::new().unwrap();
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let stdin = terminal.stdio();
        let trace = [("S3GLOB_LOG", "s3glob=trace")];
        let mut tui = Tui::spawn_with(&terminal, stdin, home.path(), endpoint, &[], &trace);
        tui.read_until(&mut terminal, KEYBOARD_QUERY);
        terminal.master.write_all(KEYBOARD_REPLY).unwrap();
        tui.read_until(&mut terminal, "Ctrl-L");
        terminal.master.write_all(b"\x0c").unwrap();
        tui.read_until(&mut terminal, "\u{fffd}]0;owned\u{fffd}");
        // The second, below it.
        terminal.master.write_all(b"\x1b[B\x1b[B\r").unwrap();
        tui.read_until(&mut terminal, "Pattern");
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
        assert!(!tui.output.contains("\x1b]0;"), "{:?}", tui.output);
        let (_, log) = tui.output.rsplit_once("\x1b[?1049l").unwrap();
        assert!(log.contains("DEBUG") && !log.contains("owned"), "{log:?}");
    });
}

/// Each time the person goes back, the request that the search waits for is dropped,
/// and the search is the list's first row, though it hadn't ended. A Ctrl-C right
/// after a Ctrl-O still quits.
#[test]
fn the_search_just_run_is_the_first_row() {
    /// The next request for a second page, which nothing answers. Every other one
    /// is for `bucket`, and has an answer.
    fn until_held(s3: &TcpListener) -> TcpStream {
        loop {
            let mut stream = next_connection(s3);
            let request = read_request(&mut stream);
            assert!(request.contains(" /bucket"), "{request}");
            if request.contains("continuation-token=") {
                return stream;
            }
            // The directories, then all that is in the one there is, page by page.
            let listed = if request.contains("delimiter=") {
                "<IsTruncated>false</IsTruncated>\
                <CommonPrefixes><Prefix>p/x/</Prefix></CommonPrefixes>"
            } else {
                "<IsTruncated>true</IsTruncated><NextContinuationToken>more</NextContinuationToken>\
                <Contents><Key>p/x/a</Key><Size>1</Size>\
                <LastModified>2026-01-02T03:04:05.000Z</LastModified></Contents>"
            };
            let body = match request.starts_with("get") {
                true => {
                    format!("<ListBucketResult><KeyCount>1</KeyCount>{listed}</ListBucketResult>")
                }
                false => String::new(),
            };
            let length = body.len();
            let head =
                format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n");
            stream.write_all((head + &body).as_bytes()).unwrap();
        }
    }
    let is_dropped = |mut held: TcpStream| assert_eq!(held.read(&mut [0]).unwrap(), 0);

    let home = TempDir::new().unwrap();
    let older = r#"{"at":"2026-01-02T03:04:05Z","bucket":"older","glob":"x*","matches":9,"end":"complete","sign_in":"usual"}"#;
    write_log(home.path(), older);
    let s3 = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", s3.local_addr().unwrap());
    let mut terminal = Pty::open();
    // A recursive listing says what each page has.
    let args = ["--max-retries=0", "bucket/p/**"];
    let stdin = terminal.stdio();
    let mut tui = Tui::spawn(&terminal, stdin, home.path(), &endpoint, &args);
    answer(next_connection(&s3));
    tui.read_until(&mut terminal, KEYBOARD_QUERY);
    terminal.master.write_all(KEYBOARD_REPLY).unwrap();
    // The first row, then what the box has, then the first row again.
    for opens in [b"\x1b[B\r".as_slice(), b"\r", b"\x1b[B\r"] {
        let held = until_held(&s3);
        tui.read_until(&mut terminal, "p/x/a");
        tui.output.clear();
        terminal.master.write_all(CTRL_O).unwrap();
        tui.read_until(&mut terminal, ON_START);
        is_dropped(held);
        // It says how a search ended once it has read the list.
        tui.read_until(&mut terminal, "incomplete");
        assert!(!tui.output.contains(TAKEN), "{:?}", tui.output);
        tui.output.clear();
        terminal.master.write_all(opens).unwrap();
    }
    let held = until_held(&s3);
    tui.read_until(&mut terminal, "p/x/a");
    terminal.master.write_all(b"\x0f\x03").unwrap();
    let status = tui.end(Some(&mut terminal), DEADLINE);
    assert_eq!(status.code(), Some(0), "{:?}", tui.output);
    is_dropped(held);
    let logged = std::fs::read_to_string(state_in(home.path()).join("queries.jsonl")).unwrap();
    let cancelled = logged.matches(r#""end":"cancelled""#).count();
    assert_eq!(cancelled, 4, "{logged}");
}

/// A signal ends an attempt on the start screen that nothing answers, and one
/// that has given the terminal to a program, which is then not restored again.
#[test]
fn a_signal_ends_an_attempt_to_connect() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", silent.local_addr().unwrap());
    for helper in [None, Some("exec sleep 5\n")] {
        let home = TempDir::new().unwrap();
        if let Some(helper) = helper {
            write_helper(home.path(), helper);
        }
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), &endpoint, &[]);
        terminal.master.write_all(b"bucket\r").unwrap();
        tui.read_until(&mut terminal, "Connecting");
        if helper.is_some() {
            tui.read_until(&mut terminal, "Ctrl-C quits.");
        }
        tui.signal(Signal::TERM);
        let status = tui.end(Some(&mut terminal), Duration::from_secs(3));
        tui.assert_restored(status, "stopped by SIGTERM");
    }
}

/// A program that asks for a code has the terminal to itself: what is typed
/// reaches it whole, from its stdin and from the terminal, and what is typed
/// after it reaches s3glob, which hears the person again when it failed too.
#[test]
fn a_program_that_asks_has_the_terminal() {
    let home = TempDir::new().unwrap();
    write_helper(
        home.path(),
        r#"[ -e "$HOME/ran" ] || { touch "$HOME/ran"; exit 3; }
printf 'Code: ' > /dev/tty
read one
read two < /dev/tty
echo "$one-$two" >> "$HOME/codes"
echo '{"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "s"}'
"#,
    );
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let shell = settings(&tcgetattr(&terminal.slave).unwrap());
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &[]);
        tui.output.clear();
        terminal.master.write_all(b"bucket/a*\r").unwrap();
        tui.read_until(&mut terminal, KEYBOARD_QUERY);
        terminal.master.write_all(KEYBOARD_REPLY).unwrap();
        tui.read_until(&mut terminal, "try again");
        for opened in 1..=2 {
            terminal.master.write_all(b"\r").unwrap();
            tui.read_until(&mut terminal, "Code: ");
            assert_eq!(settings(&tcgetattr(&terminal.slave).unwrap()), shell);
            terminal.master.write_all(b"123").unwrap();
            thread::sleep(Duration::from_millis(100));
            // The last line is for nobody: it would go to the Download button.
            terminal.master.write_all(b"456\n789\n\t\n").unwrap();
            tui.output.clear();
            tui.read_until(&mut terminal, KEYBOARD_QUERY);
            terminal.master.write_all(KEYBOARD_REPLY).unwrap();
            tui.read_until(&mut terminal, "a-key");
            let codes = std::fs::read_to_string(home.path().join("codes")).unwrap();
            assert_eq!(codes, "123456-789\n".repeat(opened));
            assert!(!tui.output.contains("type: new glob"), "{:?}", tui.output);
            // Again from the screen that the bucket is left for.
            if opened == 1 {
                terminal.master.write_all(CTRL_O).unwrap();
                tui.read_until(&mut terminal, ON_START);
            }
        }
        // The line that both screens end with is drawn on the second too.
        let foot = format!("└{}┘", "─".repeat(78));
        assert!(tui.output.contains(&foot), "{:?}", tui.output);
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), DEADLINE);
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
    });
}

/// The credentials are renewed at the first listing, by a program that hangs:
/// each key replaces the query that waits for it.
#[test]
fn keys_typed_during_a_renewal_run_one_helper_and_quitting_does_not_wait() {
    let home = TempDir::new().unwrap();
    let runs = home.path().join("runs");
    let ran = || std::fs::read_to_string(&runs).map_or(0, |runs| runs.lines().count());
    write_helper(
        home.path(),
        &format!(
            r#"echo ran >> {0}
[ $(wc -l < {0}) = 1 ] || exec sleep 5
echo '{{"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "s", "Expiration": "2020-01-01T00:00:00Z"}}'
"#,
            runs.display()
        ),
    );
    with_bucket(|endpoint| {
        let mut terminal = Pty::open();
        let mut tui = Tui::at_home(&mut terminal, home.path(), endpoint, &["bucket/a*"]);
        let deadline = Instant::now() + DEADLINE;
        while ran() < 2 {
            assert!(Instant::now() < deadline, "no renewal: {:?}", tui.output);
            thread::sleep(Duration::from_millis(5));
        }
        for key in [b"b", b"c", b"d"] {
            terminal.master.write_all(key).unwrap();
            // Until its query has started: there is nothing to see that by.
            thread::sleep(Duration::from_millis(300));
        }
        assert_eq!(ran(), 2);
        terminal.master.write_all(b"\x03").unwrap();
        let status = tui.end(Some(&mut terminal), Duration::from_secs(3));
        assert_eq!(status.code(), Some(0), "{:?}", tui.output);
    });
}
