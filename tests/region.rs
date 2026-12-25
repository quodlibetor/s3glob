//! The region that `s3glob ls` asks in, by the program as a person runs it: its
//! environment is cleared and its `HOME` is the test's. S3 and STS are one
//! loopback port, which records what it is asked.
#![cfg(unix)]

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use assert_fs::TempDir;
use assert2::check;

/// No wait in these tests is longer.
const DEADLINE: Duration = Duration::from_secs(10);

/// What `s3glob` said, run with these arguments, variables and `~/.aws/config`,
/// and the head of each request that it made. `status` is the answer to each.
fn run(args: &[&str], env: &[(&str, &str)], config: &str, status: &str) -> (Output, Vec<String>) {
    let home = TempDir::new().unwrap();
    fs::create_dir(home.path().join(".aws")).unwrap();
    fs::write(home.path().join(".aws/config"), config).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let last = AtomicBool::new(false);
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let mut asked = Vec::new();
            for stream in listener.incoming() {
                if last.load(Ordering::SeqCst) {
                    break;
                }
                asked.push(answer(stream.unwrap(), status));
            }
            asked
        });
        // Not `env!`: CI runs these from an archive, where the path differs.
        let mut command = Command::new(assert_cmd::cargo::cargo_bin("s3glob"));
        command
            .args(args)
            .env_clear()
            .env("HOME", home.path())
            .env("AWS_ENDPOINT_URL", format!("http://{address}"))
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .envs(env.iter().copied())
            .current_dir(home.path());
        // Without it an instrumented binary writes its coverage to the
        // working directory.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let output = command.output().unwrap();
        last.store(true, Ordering::SeqCst);
        TcpStream::connect(address).unwrap();
        (output, server.join().unwrap())
    })
}

/// A role's keys to STS, and an empty bucket to S3.
fn answer(mut stream: TcpStream, status: &str) -> String {
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        head.extend(byte);
    }
    let head = String::from_utf8(head).unwrap();
    let body = if head.contains("/sts/aws4_request") {
        "<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>ROLE</AccessKeyId>\
         <SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken>\
         <Expiration>2100-01-01T00:00:00Z</Expiration></Credentials>\
         </AssumeRoleResult></AssumeRoleResponse>"
    } else {
        "<ListBucketResult><KeyCount>0</KeyCount></ListBucketResult>"
    };
    let length = body.len();
    let answer =
        format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}");
    stream.write_all(answer.as_bytes()).unwrap();
    head
}

/// The service and the region that each request was signed for.
fn signed_for(asked: &[String]) -> Vec<String> {
    let scope = |head: &String| {
        let (_, credential) = head.split_once("Credential=")?;
        let mut parts = credential.split('/').skip(2);
        let (region, service) = (parts.next()?, parts.next()?);
        Some(format!("{service} in {region}"))
    };
    asked.iter().filter_map(scope).collect()
}

const LS: [&str; 2] = ["ls", "bucket/*"];

/// A profile with its own region, and one with a role, which STS gives the keys
/// of and whose region is its source's.
fn profiles(region: &str) -> String {
    let base = "aws_access_key_id = BASE\naws_secret_access_key = s\n";
    format!(
        "[default]\n{base}region = {region}\n\
         [profile role]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = default\n"
    )
}

/// Each run has all that comes after what decides. The profile that is named is
/// the one whose section says the region, and not the role that takes it.
#[test]
fn s3_and_sts_are_asked_in_the_first_region_that_is_said() {
    let role = ("AWS_PROFILE", "role");
    let (first, second) = (
        ("AWS_REGION", "first-1"),
        ("AWS_DEFAULT_REGION", "second-1"),
    );
    let of_profile = profiles("of-profile-1");
    let said = [&LS[..], &["--region", "said-1"]].concat();
    for (args, env, config, region, source) in [
        (
            &said[..],
            &[role, first, second][..],
            &of_profile,
            "said-1",
            "Said",
        ),
        (
            &LS,
            &[role, first, second],
            &of_profile,
            "first-1",
            "AwsRegion",
        ),
        (
            &LS,
            &[role, ("AWS_REGION", " "), second],
            &of_profile,
            "second-1",
            "AwsDefaultRegion",
        ),
        (
            &LS,
            &[role],
            &of_profile,
            "of-profile-1",
            "Profile(\"default\")",
        ),
        (&LS, &[role], &profiles(""), "us-east-1", "Plain"),
    ] {
        let args = [args, &["-vvv"]].concat();
        let (output, asked) = run(&args, env, config, "200 OK");
        let log = String::from_utf8_lossy(&output.stderr);
        let mut signed = signed_for(&asked);
        signed.dedup();
        check!(
            signed == [format!("sts in {region}"), format!("s3 in {region}")],
            "{env:?}: {log}"
        );
        let line = log.lines().find(|line| line.contains("asked first"));
        check!(line.is_some_and(|line| line.contains(source)), "{log}");
    }
}

/// With the bucket in the path the SDK takes a region with a dot, and STS is
/// asked at a host that is made of it.
#[test]
fn ls_asks_nothing_for_what_is_no_region() {
    let role = ("AWS_PROFILE", "role");
    let plain = profiles("us-east-1");
    let fips_profile = format!("{plain}use_fips_endpoint = true\n");
    let china = ("AWS_REGION", "cn-north-1");
    for (more, env, config, says) in [
        (
            &["--region=a.b"][..],
            &[role][..],
            &plain,
            "“a.b” is not a region",
        ),
        (
            &[],
            &[role, ("AWS_REGION", "a.b")],
            &plain,
            "AWS_REGION says “a.b”, which is not a region",
        ),
        (
            &[],
            &[role, ("AWS_DEFAULT_REGION", "us east")],
            &plain,
            "AWS_DEFAULT_REGION says “us east”, which is not a region",
        ),
        (
            &[],
            &[role],
            &profiles("a.b"),
            "the profile “default” says “a.b”, which is not a region",
        ),
        (
            &[],
            &[role, china, ("AWS_USE_FIPS_ENDPOINT", "true")],
            &plain,
            "FIPS endpoints are on, and cn-north-1 has none (asked in cn-north-1, from AWS_REGION)",
        ),
        (
            &[],
            &[role, china],
            &fips_profile,
            "FIPS endpoints are on, and cn-north-1 has none",
        ),
    ] {
        let args = [&LS[..], &["--force-path-style"], more].concat();
        let (output, asked) = run(&args, env, config, "200 OK");
        let log = String::from_utf8_lossy(&output.stderr);
        check!(output.status.code() == Some(1), "{log}");
        check!(log.contains(says), "{log}");
        check!(asked.is_empty(), "{says}: {asked:?}");
    }
}

#[test]
fn a_failure_says_where_the_region_came_from() {
    for (more, says) in [
        (&["--region=eu-west-1"][..], "the bucket's region\n"),
        (
            &[],
            "the bucket's region, asked in eu-west-1, from AWS_REGION\n",
        ),
    ] {
        let args = [&LS[..], more].concat();
        let env = [("AWS_REGION", "eu-west-1")];
        let (output, _) = run(&args, &env, &profiles(""), "400 Bad Request");
        let log = String::from_utf8_lossy(&output.stderr);
        check!(output.status.code() == Some(1));
        check!(log.contains(&format!("failed to find {says}")), "{log}");
    }
}

#[test]
fn the_help_says_the_order() {
    let (output, _) = run(&["ls", "--help"], &[], "", "200 OK");
    let help = String::from_utf8_lossy(&output.stdout);
    let (_, help) = help.split_once("--region").unwrap();
    let sources = [
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "profile",
        "source_profile",
        "us-east-1",
    ];
    let at = sources.map(|source| help.find(source).unwrap());
    check!(at.is_sorted(), "{at:?}");
}
