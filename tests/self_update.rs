//! `s3glob self-update`, by the program as a person runs it: a copy of it in a
//! home of the test's, whose GitHub is a loopback port. No installer of a real
//! release runs: the ones served are the test's.
#![cfg(unix)]

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use assert_fs::TempDir;
use assert2::check;
use rstest::rstest;

const RUNNING: &str = env!("CARGO_PKG_VERSION");
/// Puts a program in place that says more than its version, by a rename: the one that was
/// there is the build's own file.
const INSTALLER: &str = r#"#!/bin/sh
echo "in $S3GLOB_INSTALL_DIR" > "$HOME/installed"
cd "$S3GLOB_INSTALL_DIR/bin" || exit 1
printf '#!/bin/sh\necho s3glob 99.1.2 from commit abc1234\n' > new && chmod +x new && mv -f new s3glob
"#;

const BROKEN: &str = r#"#!/bin/sh
cd "$S3GLOB_INSTALL_DIR/bin" || exit 1
printf '#!/bin/sh\nexit 1\n' > new && chmod +x new && mv -f new s3glob
"#;

/// A home with a copy of s3glob where the install script puts it.
struct Home(TempDir);

impl Home {
    fn new() -> Self {
        let home = Home(TempDir::new().unwrap());
        fs::create_dir_all(home.path(".cargo/bin")).unwrap();
        home.has_s3glob(".cargo/bin/s3glob");
        home
    }

    fn path(&self, name: &str) -> PathBuf {
        // The program's own path has no symlinks, as macOS's temporary directory has.
        self.0.path().canonicalize().unwrap().join(name)
    }

    fn has_s3glob(&self, at: &str) {
        let built = assert_cmd::cargo::cargo_bin("s3glob");
        if fs::hard_link(&built, self.path(at)).is_err() {
            fs::copy(&built, self.path(at)).unwrap();
        }
    }

    /// The receipt that the install script leaves, for a copy under `prefix`.
    fn has_receipt(&self, prefix: &str) {
        let receipt = format!(
            r#"{{"install_prefix":"{}","install_layout":"cargo-home","binaries":["s3glob"],
            "cdylibs":[],"cstaticlibs":[],"source":{{"release_type":"github",
            "owner":"quodlibetor","name":"s3glob","app_name":"s3glob"}},"version":"{RUNNING}",
            "provider":{{"source":"cargo-dist","version":"0.34.0"}},"binary_aliases":{{}},
            "modify_path":true}}"#,
            self.path(prefix).display()
        );
        fs::create_dir_all(self.path(".config/s3glob")).unwrap();
        fs::write(self.path(".config/s3glob/s3glob-receipt.json"), receipt).unwrap();
    }

    fn updates(&self, program: &str, github: &str) -> Output {
        let mut command = Command::new(self.path(program));
        command
            .arg("self-update")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.path(""))
            .env("S3GLOB_INSTALLER_GHE_BASE_URL", github)
            .current_dir(self.path(""))
            .stdin(Stdio::null());
        // Without it an instrumented binary writes its coverage to the
        // working directory.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        command.output().unwrap()
    }

    /// How the installer was started, if it was.
    fn installed(&self) -> Option<String> {
        fs::read_to_string(self.path("installed")).ok()
    }
}

/// What GitHub has, and the status that it gives each with.
#[derive(Clone, Copy)]
struct GitHub {
    newest: &'static str,
    release: &'static str,
    script: &'static str,
    installer: &'static str,
}

const NEWER: GitHub = GitHub {
    newest: "99.1.2",
    release: "200 OK",
    script: "200 OK",
    installer: INSTALLER,
};

/// Run `test` beside `github`, given its address; and return with what the test
/// did the first line of each request.
fn with_github<T>(github: GitHub, test: impl FnOnce(&str) -> T) -> (T, Vec<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let base = format!("http://{address}/");
    let asset = |name: &str| {
        let url = format!("{base}{name}");
        format!(r#"{{"url":"{url}","browser_download_url":"{url}","name":"{name}"}}"#)
    };
    let newest = github.newest;
    let release = format!(
        r#"{{"tag_name":"v{newest}","name":"{newest}","url":"{base}","prerelease":false,
        "assets":[{},{}]}}"#,
        asset("s3glob-installer.sh"),
        asset("s3glob-installer.ps1"),
    );
    let last = AtomicBool::new(false);
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let mut asked = Vec::new();
            for stream in listener.incoming() {
                if last.load(Ordering::SeqCst) {
                    break;
                }
                asked.push(answer(stream.unwrap(), github, &release));
            }
            asked
        });
        let done = test(&base);
        last.store(true, Ordering::SeqCst);
        TcpStream::connect(address).unwrap();
        (done, server.join().unwrap())
    })
}

fn answer(mut stream: TcpStream, github: GitHub, release: &str) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        head.extend(byte);
    }
    let head = String::from_utf8(head).unwrap();
    let asked = head.lines().next().unwrap().to_owned();
    let (status, body) = if asked.contains("installer") {
        (github.script, github.installer)
    } else {
        (github.release, release)
    };
    let length = body.len();
    let answer =
        format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}");
    stream.write_all(answer.as_bytes()).unwrap();
    asked
}

fn text(output: &[u8]) -> String {
    String::from_utf8(output.to_vec()).unwrap()
}

#[test]
fn a_newer_release_is_installed_by_its_installer_where_this_one_is() {
    let home = Home::new();
    home.has_receipt(".cargo");
    home.has_s3glob(".cargo/bin/s3glob-gui");
    let (output, asked) = with_github(NEWER, |github| home.updates(".cargo/bin/s3glob", github));
    let stderr = text(&output.stderr);
    check!(output.status.success(), "{stderr}");
    check!(text(&output.stdout) == format!("Updated s3glob from {RUNNING} to 99.1.2.\n"));
    check!(stderr.contains("The desktop app is a separate download"));
    check!(
        asked
            == [
                "GET /api/v3/repos/quodlibetor/s3glob/releases/latest HTTP/1.1",
                "GET /quodlibetor/s3glob/releases/download/v99.1.2/s3glob-installer.sh HTTP/1.1",
            ]
    );
    let there = home.path(".cargo");
    check!(home.installed() == Some(format!("in {}\n", there.display())));
}

#[rstest]
#[case::the_newest_already(GitHub { newest: RUNNING, ..NEWER }, 0, "there is no newer release")]
#[case::the_rate_limit(GitHub { release: "403 Forbidden", ..NEWER }, 1, "try again later")]
#[case::an_error_that_is_a_script(GitHub { script: "500 Oops", ..NEWER }, 1, "500")]
#[case::an_empty_script(GitHub { installer: "\n", ..NEWER }, 1, "an empty file")]
#[case::the_installer_fails(
    GitHub { installer: "#!/bin/sh\necho no such system >&2; exit 1\n", ..NEWER },
    1,
    "no such system"
)]
#[case::the_installer_leaves_one_that_doesnt_run(
    GitHub { installer: BROKEN, ..NEWER },
    1,
    "doesn't run"
)]
#[case::the_installer_does_nothing(
    GitHub { installer: "#!/bin/sh\nexit 0\n", ..NEWER },
    1,
    concat!(".cargo/bin/s3glob is still ", env!("CARGO_PKG_VERSION"))
)]
fn nothing_is_installed(#[case] github: GitHub, #[case] code: i32, #[case] says: &str) {
    let home = Home::new();
    home.has_receipt(".cargo");
    let (output, asked) = with_github(github, |github| home.updates(".cargo/bin/s3glob", github));
    let said = text(&output.stdout) + &text(&output.stderr);
    check!(output.status.code() == Some(code));
    check!(said.contains(says), "{said}");
    check!(!said.contains("Updated"), "{said}");
    check!(!said.contains("desktop app"), "{said}");
    check!(!asked.is_empty());
    check!(home.installed() == None);
}

#[test]
fn without_a_network_it_says_so() {
    let home = Home::new();
    home.has_receipt(".cargo");
    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let github = format!("http://{}/", closed.local_addr().unwrap());
    drop(closed);
    let output = home.updates(".cargo/bin/s3glob", &github);
    let stderr = text(&output.stderr);
    check!(output.status.code() == Some(1));
    check!(stderr.contains("could not connect to GitHub"), "{stderr}");
}

#[test]
fn a_directory_that_cant_be_written_is_named_before_the_installer_is_asked_for() {
    let home = Home::new();
    home.has_receipt(".cargo");
    let bin = home.path(".cargo/bin");
    let mode = |mode| fs::set_permissions(&bin, fs::Permissions::from_mode(mode)).unwrap();
    mode(0o555);
    if fs::write(bin.join("probe"), "").is_ok() {
        // Root may write anywhere.
        return;
    }
    let (output, asked) = with_github(NEWER, |github| home.updates(".cargo/bin/s3glob", github));
    mode(0o755);
    let stderr = text(&output.stderr);
    check!(output.status.code() == Some(1));
    let says = format!("you may not write to {}", bin.display());
    check!(stderr.contains(&says), "{stderr}");
    check!(asked.len() == 1, "{asked:?}");
}

/// Each asks GitHub nothing.
#[rstest]
#[case::no_receipt(None, ".cargo/bin/s3glob")]
#[case::the_receipt_is_for_another_copy(Some(".cargo"), "elsewhere/s3glob")]
#[case::the_script_writes_to_bin_below_it(Some("tools"), "tools/s3glob")]
#[case::another_name_in_the_same_directory(Some(".cargo"), ".cargo/bin/s3g")]
fn a_copy_the_script_didnt_install_is_left_alone(
    #[case] receipt: Option<&str>,
    #[case] program: &str,
) {
    let home = Home::new();
    if let Some(prefix) = receipt {
        home.has_receipt(prefix);
    }
    fs::create_dir_all(home.path(program).parent().unwrap()).unwrap();
    if !home.path(program).exists() {
        home.has_s3glob(program);
    }
    let (output, asked) = with_github(NEWER, |github| home.updates(program, github));
    let stderr = text(&output.stderr);
    check!(output.status.code() == Some(1));
    check!(
        stderr.contains("Update it the way you installed it"),
        "{stderr}"
    );
    check!(asked.is_empty(), "{asked:?}");
    check!(home.installed() == None);
}

/// The receipt fits it too: both put theirs in the same directory.
#[test]
fn cargos_copy_is_left_alone() {
    let home = Home::new();
    home.has_receipt(".cargo");
    let record = format!("[v1]\n\"s3glob {RUNNING} (git+https://x#1)\" = [\"s3glob\"]\n");
    fs::write(home.path(".cargo/.crates.toml"), record).unwrap();
    let (output, asked) = with_github(NEWER, |github| home.updates(".cargo/bin/s3glob", github));
    let stderr = text(&output.stderr);
    check!(output.status.code() == Some(1));
    check!(stderr.contains("cargo installed this copy"), "{stderr}");
    check!(asked.is_empty(), "{asked:?}");
    check!(home.installed() == None);
}
