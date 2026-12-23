//! A profile whose credentials come from a helper program, by the program as
//! a person runs it: its environment is cleared and its `HOME` is the test's,
//! with an AWS config that names a script of the test's. The bucket is a
//! loopback port that records what it is asked.
#![cfg(unix)]

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt as _;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use assert_fs::TempDir;
use assert2::check;
use rstest::rstest;
use rustix::process::{Pid, Signal, kill_process};

/// No wait in these tests is longer.
const DEADLINE: Duration = Duration::from_secs(10);

/// In whatever a helper prints that nobody may see.
const SECRET: &str = "HuShHuSh";

/// A home with a profile whose helper is `script`, a line for each run of
/// which is in the file `runs`.
struct Home(TempDir);

impl Home {
    fn new(script: &str) -> Self {
        let home = Home(TempDir::new().unwrap());
        let (helper, runs) = (home.path("helper"), home.path("runs"));
        fs::write(&helper, format!("echo ran >> {}\n{script}", runs.display())).unwrap();
        home.names(&format!("sh {}", helper.display()));
        home
    }

    fn names(&self, command: &str) {
        fs::create_dir_all(self.path(".aws")).unwrap();
        let config = format!("[default]\ncredential_process = {command}\n");
        fs::write(self.path(".aws/config"), config).unwrap();
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn runs(&self) -> usize {
        fs::read_to_string(self.path("runs")).map_or(0, |runs| runs.lines().count())
    }

    fn command(&self, endpoint: &str, args: &[&str]) -> Command {
        // Not `env!`: CI runs these from an archive, where the path differs.
        let mut command = Command::new(assert_cmd::cargo::cargo_bin("s3glob"));
        command
            .args(args)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.0.path())
            .env("AWS_ENDPOINT_URL", endpoint)
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .current_dir(self.0.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // Without it an instrumented binary writes its coverage to the
        // working directory.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        command
    }
}

/// Run `test` beside a bucket, given its endpoint; and return with what the
/// test did the head of each request. The bucket is in us-west-2, and has one
/// key, `a-key`, which holds `held`. The endpoint is a machine's metadata
/// address too, and has lost the machine's role.
fn with_bucket<T>(test: impl FnOnce(&str) -> T) -> (T, Vec<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let last = AtomicBool::new(false);
    thread::scope(|scope| {
        let bucket = scope.spawn(|| {
            let mut asked = Vec::new();
            for stream in listener.incoming() {
                if last.load(Ordering::SeqCst) {
                    break;
                }
                asked.push(answer(stream.unwrap()));
            }
            asked
        });
        let done = test(&format!("http://{address}"));
        last.store(true, Ordering::SeqCst);
        TcpStream::connect(address).unwrap();
        (done, bucket.join().unwrap())
    })
}

fn answer(mut stream: TcpStream) -> String {
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        head.extend(byte);
    }
    let head = String::from_utf8(head).unwrap();
    let listing = "<ListBucketResult><Name>bucket</Name><KeyCount>1</KeyCount>\
        <IsTruncated>false</IsTruncated><Contents><Key>a-key</Key><Size>4</Size>\
        <LastModified>2026-01-02T03:04:05.000Z</LastModified></Contents></ListBucketResult>";
    let (status, body) = if head.starts_with("PUT /latest/api/token") {
        (
            "200 OK\r\nx-aws-ec2-metadata-token-ttl-seconds: 21600",
            "a-token",
        )
    } else if head.contains("/security-credentials/ ") {
        ("200 OK", "a-role")
    } else if head.contains("/security-credentials/a-role") {
        let gone = r#"{"Code": "RoleGone", "Message": "the role was removed"}"#;
        ("200 OK", gone)
    } else if head.starts_with("HEAD") {
        ("301 Moved Permanently", "")
    } else if head.contains("list-type=2") {
        ("200 OK", listing)
    } else {
        ("200 OK", "held")
    };
    let length = body.len();
    let answer = format!(
        "HTTP/1.1 {status}\r\nx-amz-bucket-region: us-west-2\r\n\
         content-length: {length}\r\nconnection: close\r\n\r\n{body}"
    );
    stream.write_all(answer.as_bytes()).unwrap();
    head
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn a_helpers_credentials_list_and_download() {
    let home = Home::new(&format!(
        r#"echo '{{"Version": 1, "AccessKeyId": "AKIDHELPER", "SecretAccessKey": "{SECRET}key", "SessionToken": "{SECRET}token"}}'"#
    ));
    let (output, asked) = with_bucket(|at| {
        let mut command = home.command(at, &["dl", "s3://bucket/a*", "."]);
        // Every line there is: `trace` alone leaves s3glob's own at `warn`.
        command.env("S3GLOB_LOG", "trace,s3glob=trace");
        command.output().unwrap()
    });

    let log = stderr(&output);
    check!(output.status.success(), "{log}");
    check!(fs::read_to_string(home.path("a-key")).unwrap() == "held");
    // The bucket's check, the listing, and the object.
    check!(asked.len() >= 3);
    for (i, head) in asked.iter().enumerate() {
        let region = if i == 0 { "us-east-1" } else { "us-west-2" };
        check!(head.contains("Credential=AKIDHELPER/"));
        check!(head.contains(&format!("/{region}/s3/aws4_request")));
        check!(head.contains(&format!("x-amz-security-token: {SECRET}token\r\n")));
    }
    // One run, though the bucket is in another region than was asked first.
    check!(home.runs() == 1);
    // The log is the SDK's too.
    check!(log.contains("lazy_load_identity"));
    check!(log.contains("the profile has a credential_process"));
    check!(!log.contains(SECRET));
}

#[rstest]
#[case::fails(
    "echo HuShHuSh; echo HuShHuSh >&2; exit 3",
    "credential_process failed with exit status: 3"
)]
#[case::is_no_json("echo HuShHuSh", "credential_process did not print credentials")]
#[case::ends_its_json_early(
    r#"echo '{"Version": 1, "SecretAccessKey": "HuShHuSh"'"#,
    "credential_process did not print credentials"
)]
#[case::has_a_wrong_version(
    r#"echo '{"Version": "HuShHuSh", "SecretAccessKey": "HuShHuSh"}'"#,
    "credential_process printed credentials with no Version"
)]
#[case::is_not_there("no-such-program HuShHuSh", "its program was not found")]
fn a_helper_that_fails_is_named_and_not_quoted(#[case] script: &str, #[case] cause: &str) {
    let home = Home::new(script);
    let mut command = home.command("http://127.0.0.1:9", &["ls", "bucket/*"]);
    // Every line of the SDK's too.
    let output = command.env("RUST_LOG", "trace").output().unwrap();
    let log = stderr(&output);
    check!(output.status.code() == Some(1));
    check!(home.runs() == 1);
    check!(log.contains(cause), "{log}");
    check!(!log.contains(SECRET), "{log}");
}

/// The SDK's words for it begin as those for a helper do.
#[test]
fn a_machine_roles_failure_is_not_a_helpers() {
    let home = Home::new("exit 1");
    fs::remove_dir_all(home.path(".aws")).unwrap();
    let (output, _) = with_bucket(|at| {
        home.command(at, &["ls", "bucket/*"])
            .env_remove("AWS_EC2_METADATA_DISABLED")
            .env("AWS_EC2_METADATA_SERVICE_ENDPOINT", at)
            .output()
            .unwrap()
    });
    let log = stderr(&output);
    check!(output.status.code() == Some(1));
    check!(log.contains("RoleGone the role was removed"));
    check!(!log.contains("credential_process"), "{log}");
}

#[test]
fn no_sign_request_never_runs_the_helper() {
    let home = Home::new("exit 1");
    let args = ["ls", "--no-sign-request", "bucket/a*"];
    let (output, asked) = with_bucket(|at| home.command(at, &args).output().unwrap());
    check!(output.status.success(), "{}", stderr(&output));
    check!(home.runs() == 0);
    check!(asked.len() >= 2);
    for head in asked {
        check!(!head.to_lowercase().contains("authorization:"));
    }
}

#[test]
fn ctrl_c_ends_the_wait_for_a_helper() {
    let home = Home::new("exec sleep 5");
    let mut child = home
        .command("http://127.0.0.1:9", &["ls", "bucket/*"])
        .spawn()
        .unwrap();
    let started = Instant::now();
    while home.runs() == 0 {
        assert!(started.elapsed() < DEADLINE, "the helper never ran");
        thread::sleep(Duration::from_millis(5));
    }
    check!(child.try_wait().unwrap() == None);
    kill_process(Pid::from_child(&child), Signal::INT).unwrap();
    check!(child.wait().unwrap().signal() == Some(Signal::INT.as_raw()));
}
