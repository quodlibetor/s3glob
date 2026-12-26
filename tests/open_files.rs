//! A download of more files than may be open at once, by the program as a
//! person runs it, from a loopback port that is slow enough to have many
//! requests under way.
#![cfg(unix)]

use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::CommandExt as _;
use std::process::Command;
use std::thread;
use std::time::Duration;

use assert_fs::TempDir;
use assert2::check;
use rstest::rstest;
use rustix::process::{Resource, Rlimit, setrlimit};

const FILES: usize = 400;

/// Answers each request on `stream` until the client closes it.
fn answer(stream: &TcpStream) {
    let mut lines = BufReader::new(stream).lines();
    while let Some(Ok(request)) = lines.next() {
        while (lines.next()).is_some_and(|line| line.is_ok_and(|line| !line.is_empty())) {}
        let body = if request.starts_with("HEAD") {
            String::new()
        } else if request.contains("list-type=2") {
            let mut listed = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for i in 0..FILES {
                write!(
                    listed,
                    "<Contents><Key>a/{i}</Key><Size>4</Size>\
                     <LastModified>2026-01-02T03:04:05.000Z</LastModified></Contents>"
                )
                .unwrap();
            }
            listed + "</ListBucketResult>"
        } else {
            thread::sleep(Duration::from_millis(20));
            "held".to_owned()
        };
        let head = format!(
            "HTTP/1.1 200 OK\r\nx-amz-bucket-region: us-east-1\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        let mut stream = stream;
        // The client may be gone.
        let _ = stream.write_all((head + &body).as_bytes());
    }
}

#[rstest]
#[case::no_more_can_be_had(128, "128")]
#[case::more_can_be_had(2000, "2000")]
fn every_file_is_saved(#[case] hard: u64, #[case] in_force: &str) {
    let home = TempDir::new().unwrap();
    let limit = home.path().join("limit");
    // The helper has the limit that s3glob has.
    let helper = home.path().join("helper");
    let key = r#"{"Version": 1, "AccessKeyId": "a", "SecretAccessKey": "b"}"#;
    let script = format!("ulimit -Sn > {}\necho '{key}'", limit.display());
    fs::write(&helper, script).unwrap();
    fs::create_dir(home.path().join(".aws")).unwrap();
    let config = format!("[default]\ncredential_process = sh {}\n", helper.display());
    fs::write(home.path().join(".aws/config"), config).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    #[expect(
        clippy::disallowed_methods,
        reason = "it serves until the test's process ends"
    )]
    thread::spawn(move || {
        for stream in listener.incoming() {
            let stream = stream.unwrap();
            thread::spawn(move || answer(&stream));
        }
    });

    let mut command = Command::new(assert_cmd::cargo::cargo_bin("s3glob"));
    command
        .args(["dl", "s3://bucket/a/*", "out"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", home.path())
        .env("AWS_ENDPOINT_URL", endpoint)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .current_dir(home.path());
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    let few = Rlimit {
        current: Some(128),
        maximum: Some(hard),
    };
    // SAFETY: it makes one system call, and allocates nothing.
    unsafe {
        command.pre_exec(move || Ok(setrlimit(Resource::Nofile, few)?));
    }
    let output = command.output().unwrap();

    check!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    check!(fs::read_dir(home.path().join("out")).unwrap().count() == FILES);
    check!(fs::read_to_string(limit).unwrap().trim() == in_force);
}
