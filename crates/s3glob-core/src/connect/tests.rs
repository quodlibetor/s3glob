//! Connecting, over the real SDK. What it signs with and where it sends comes
//! from the environment and `~/.aws`, so each case runs in a process of its
//! own, which has nothing of the person's; the S3 it asks is in the test's.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use assert_fs::TempDir;
use assert2::check;
use clap::Parser as _;
use parking_lot::Mutex;
use proptest::prelude::*;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

use super::*;
use crate::app::sheet::SheetSettings;
use crate::app::status::refusal_line;
use crate::download::fake::FakeS3;
use crate::listing::BucketIdentity;
use crate::options::{GuiOpts, split_pattern};
use crate::retry::in_run;
use crate::run_control::ErrorPolicy;
use crate::session::WallClock;
use crate::settings::{RegionSaid, TypedUrl, named};
use crate::waits::Waits;

mod buckets;
mod credentials;
mod options;
mod region;
mod silence;
mod sso;

fn options(more: &[&str]) -> GlobalOpts {
    let args = ["s3glob-gui"].iter().chain(more);
    GuiOpts::parse_from(args).global
}

#[test]
fn an_app_starts_with_what_was_asked_for() {
    let connected = |access: Access| {
        let opts = options(&["--max-parallelism=7", "--delimiter=:", "--fail-fast"]);
        let arg = split_pattern("s3://bkt/a/*").unwrap();
        let log = Some(PathBuf::from("a-log"));
        let bucket = FakeS3::default().bucket();
        let asked = Asked {
            name: "eu-west-1".to_owned(),
            from: RegionFrom::AwsRegion,
        };
        Connected::new(bucket, arg, access, Endpoint::Aws, asked, opts, log)
            .into_config(Arc::new(WallClock), Keymap::Mac)
    };
    let Config {
        cache,
        bucket,
        objects,
        max_parallelism,
        glob,
        glob_options,
        error_policy,
        access,
        settings,
        asked,
        log,
        keymap,
        sheet_settings,
        decode,
    } = connected(Access::Profile("work".to_owned()));
    assert_eq!((bucket.as_str(), glob.as_str()), ("bkt", "a/*"));
    assert_eq!(cache.identity(), objects.identity());
    assert_eq!((max_parallelism, glob_options.delimiter), (7, ':'));
    assert_eq!(error_policy, ErrorPolicy::FailFast);
    assert_eq!(access, Access::Profile("work".to_owned()));
    assert_eq!(asked.name, "eu-west-1");
    let said = Settings {
        endpoint: Endpoint::Aws,
        delimiter: ':',
        ..Settings::plain()
    };
    assert_eq!(settings, said);
    assert_eq!(log, Some(PathBuf::from("a-log")));
    assert_eq!(keymap, Keymap::Mac);
    assert_eq!(sheet_settings, SheetSettings::default());
    assert!(decode.is_none());
    assert_eq!(Access::of(&options(&[])), Access::Usual);
    assert_eq!(
        Access::of(&options(&["--no-sign-request"])),
        Access::Unsigned
    );
}

/// Stands for the account's buckets where a case names one: no text that names a
/// bucket is this.
const THE_BUCKETS: &str = "/";

/// What a case asks of the child, as one word each: the argument, the access
/// (`usual`, `none` or `=` and a profile), where a picked row was (`-` for a
/// typed text, `aws`, or its endpoint), the retries, and what the fields say:
/// the endpoint (`-` for none), the region, which may be empty, `path` or
/// `host`, and the region of a picked search, which may be empty.
const ASKS: [&str; 5] = [
    "TEST_ARG",
    "TEST_ACCESS",
    "TEST_WAS_AT",
    "TEST_RETRIES",
    "TEST_SETTINGS",
];

/// The words that [`access_choices`] are, with the profiles by name.
fn choices(usual: Option<&str>, names: &[&str], present: &Access) -> Vec<String> {
    let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    let choices = access_choices(usual, &names, present, false);
    let word = |access| match access {
        Access::Usual => "(usual)".to_owned(),
        Access::Profile(name) => name,
        Access::Unsigned => "(none)".to_owned(),
    };
    choices.into_iter().map(word).collect()
}

#[test]
fn the_choices_are_in_alphabetical_order() {
    let named = |name: &str| Access::Profile(name.to_owned());
    let sorted = ["(usual)", "Alpha", "alpha", "Backup", "work", "(none)"];
    for names in [
        ["work", "Backup", "alpha", "Alpha"],
        ["Alpha", "alpha", "Backup", "work"],
        ["alpha", "Alpha", "work", "Backup"],
    ] {
        for present in [Access::Usual, Access::Unsigned, named("Backup")] {
            check!(choices(None, &names, &present) == sorted, "{names:?}");
        }
        // The usual one is first by either name, and once.
        let without = ["(usual)", "Alpha", "alpha", "Backup", "(none)"];
        check!(choices(Some("work"), &names, &Access::Usual) == without);
        let by_name = ["work", "Alpha", "alpha", "Backup", "(none)"];
        check!(choices(Some("work"), &names, &named("work")) == by_name);
    }
    // One that `~/.aws` doesn't have is in its place.
    let brought = ["(usual)", "Backup", "minio", "work", "(none)"];
    check!(choices(None, &["work", "Backup"], &named("minio")) == brought);
    let names = ["work".to_owned()];
    let unsigned = access_choices(Some("work"), &names, &Access::Unsigned, true);
    check!(unsigned == [Access::Unsigned]);
}

proptest! {
    /// Whatever the names are, the present choice is listed, and none twice.
    #[test]
    fn prop_the_present_choice_is_listed(
        usual in proptest::option::of("[abAB]{1,2}"),
        names in proptest::collection::vec("[abAB]{1,2}", 0..6),
        present in prop_oneof![
            Just(Access::Usual),
            Just(Access::Unsigned),
            "[abAB]{1,2}".prop_map(Access::Profile),
        ],
    ) {
        let choices = access_choices(usual.as_deref(), &names, &present, false);
        let times = |access: &Access| choices.iter().filter(|it| *it == access).count();
        prop_assert_eq!(times(&present), 1);
        prop_assert!(choices.iter().all(|access| times(access) == 1));
        prop_assert_eq!(choices.last(), Some(&Access::Unsigned));
    }
}

fn endpoint(word: &str) -> Endpoint {
    match word {
        "-" => Endpoint::AsSet,
        "AWS" => Endpoint::Aws,
        url => Endpoint::Typed(TypedUrl::of(url)),
    }
}

/// The child's side of [`Home::attempt`]. In the suite it has nothing to do.
#[tokio::test]
async fn attempt_of_a_child() {
    let asks: Vec<String> = ASKS.iter().flat_map(std::env::var).collect();
    let Ok::<[String; 5], _>([arg, access, was_at, retries, settings]) = asks.try_into() else {
        return;
    };
    let mut settings = settings.split('\n');
    let mut setting = || settings.next().unwrap();
    let access = match access.as_str() {
        "usual" => Access::Usual,
        "none" => Access::Unsigned,
        profile => Access::Profile(profile.strip_prefix('=').unwrap().to_owned()),
    };
    let place = |endpoint: Option<&str>| {
        Place::of(&BucketIdentity {
            name: "b".to_owned(),
            region: None,
            endpoint: endpoint.map(str::to_owned),
        })
    };
    let settings = Settings {
        endpoint: endpoint(setting()),
        region: RegionSaid::of(setting()),
        path_style: setting() == "path",
        delimiter: '/',
        cross_delim: true,
    };
    let ran_in = named(setting()).map(|name| Asked {
        name: name.to_owned(),
        from: RegionFrom::Row,
    });
    let opts = options(&["--max-retries", &retries, "--max-backoff=0.01"]);
    let retrier = new_retrier(&opts).unwrap();
    let mut helper = "";
    let before_helper = async { helper = "helper, " };
    let waits = Waits::default();
    let attempt = async {
        if arg == THE_BUCKETS {
            let wanted = WantedBuckets {
                access,
                settings,
                ran_in,
            };
            let came = buckets(wanted, retrier, before_helper).await;
            came.map(|buckets| self::buckets::words(&buckets))
        } else {
            let wanted = Wanted {
                arg: split_pattern(&arg).unwrap(),
                access,
                settings,
                was_at: match was_at.split_once(' ') {
                    None => None,
                    Some((of, endpoint)) => {
                        let at = place(Some(endpoint).filter(|it| *it != "aws")).unwrap();
                        Some(match of {
                            "listed" => WasAt::Buckets(at.endpoint().map(str::to_owned)),
                            _ => WasAt::Search(at),
                        })
                    }
                },
                ran_in,
            };
            let came = checked(opts, wanted, None, retrier, before_helper).await;
            came.map(|_| "opened".to_owned())
        }
    };
    let came = in_run(None, waits.clone(), attempt).await;
    // The requests tell what the helper does.
    assert_eq!(waits.helper_has_ended(), !helper.is_empty());
    let said = came
        .unwrap_or_else(|refused| format!("{:?}\n{}", refused.why, refusal_line(&refused, true)));
    std::fs::write(
        std::env::var_os("TEST_SAID").unwrap(),
        format!("{helper}{said}"),
    )
    .unwrap();
}

/// A home directory, and the environment of the processes that have it.
struct Home {
    dir: TempDir,
    env: Vec<(&'static str, OsString)>,
}

struct Case<'a> {
    arg: &'a str,
    access: &'a str,
    was_at: &'a str,
    endpoint: &'a str,
    region: &'a str,
    /// `path` or `host`.
    bucket_in: &'a str,
    /// Where the picked search ran, if anywhere.
    ran_in: &'a str,
}

impl<'a> Case<'a> {
    fn of(arg: &'a str) -> Self {
        Case {
            arg,
            access: "usual",
            was_at: "-",
            endpoint: "-",
            region: "",
            bucket_in: "host",
            ran_in: "",
        }
    }
}

const KEYS: [(&str, &str); 2] = [
    ("AWS_ACCESS_KEY_ID", "ENVKEY"),
    ("AWS_SECRET_ACCESS_KEY", "secret"),
];

impl Home {
    fn new(config: &str, env: &[(&'static str, &str)]) -> Self {
        let dir = TempDir::new().unwrap();
        std::fs::create_dir(dir.path().join(".aws")).unwrap();
        std::fs::write(dir.path().join(".aws/config"), config).unwrap();
        let mut all = vec![
            ("HOME", dir.path().into()),
            ("USERPROFILE", dir.path().into()),
            ("AWS_EC2_METADATA_DISABLED", "true".into()),
        ];
        // The helpers are shell.
        all.extend(std::env::var_os("PATH").map(|path| ("PATH", path)));
        all.extend(env.iter().map(|(name, value)| (*name, value.into())));
        Home { dir, env: all }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// What came of `case`: "opened", or the refusal and its words. A helper
    /// that was asked for is named before it.
    async fn attempt(&self, case: &Case<'_>, retries: &str) -> String {
        let Case {
            arg,
            access,
            was_at,
            endpoint,
            region,
            bucket_in,
            ran_in,
        } = case;
        let settings = [*endpoint, region, bucket_in, ran_in].join("\n");
        let asks = [arg, access, was_at, retries, &settings];
        self.child("attempt_of_a_child", &ASKS, &asks).await
    }

    /// What the test `name` said, in a process with this home and these
    /// variables.
    async fn child(&self, name: &str, variables: &[&str], values: &[&str]) -> String {
        let said = self.path("said");
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("connect::tests::{name}")])
            .env_clear()
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .envs(variables.iter().zip(values))
            .env("TEST_SAID", &said)
            .output()
            .await
            .unwrap();
        check!(output.status.success(), "{output:?}");
        std::fs::read_to_string(said).unwrap()
    }
}

/// An S3 that answers every request by `answer`, given its first line, and
/// keeps what it was sent.
struct Store {
    listener: TcpListener,
    answer: fn(&str) -> (u16, &'static str, String),
    heard: Mutex<Vec<String>>,
}

impl Store {
    async fn new(answer: fn(&str) -> (u16, &'static str, String)) -> Self {
        Store {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            answer,
            heard: Mutex::default(),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.listener.local_addr().unwrap())
    }

    /// `asks`, with this answering meanwhile.
    async fn while_it<T>(&self, asks: impl Future<Output = T>) -> T {
        tokio::select! {
            done = asks => done,
            () = self.serve() => unreachable!("it serves for ever"),
        }
    }

    async fn serve(&self) {
        loop {
            let (mut stream, _) = self.listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                match stream.read_u8().await {
                    Ok(byte) => head.push(byte),
                    Err(_) => break,
                }
            }
            let head = String::from_utf8(head).unwrap();
            let (status, headers, body) = (self.answer)(head.lines().next().unwrap_or_default());
            self.heard.lock().push(head);
            let len = body.len();
            let answer = format!(
                "HTTP/1.1 {status} said\r\nconnection: close\r\ncontent-length: {len}\r\n{headers}\r\n{body}"
            );
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    }

    /// The requests since the last call.
    fn heard(&self) -> Vec<String> {
        std::mem::take(&mut self.heard.lock())
    }
}

const EMPTY: &str = "<ListBucketResult><KeyCount>0</KeyCount></ListBucketResult>";

fn error(code: &str) -> String {
    format!("<Error><Code>{code}</Code><Message>it says why</Message></Error>")
}

fn opens(_request: &str) -> (u16, &'static str, String) {
    (200, "", EMPTY.to_owned())
}

/// The name of the bucket that `request` is of.
fn bucket_in(request: &str) -> &str {
    let path = request.split(' ').nth(1).unwrap();
    path.trim_start_matches('/')
        .split(['/', '?'])
        .next()
        .unwrap()
}

/// Every bucket refuses its `HEAD`, and its listing by the code of its name.
fn refuses_by_name(request: &str) -> (u16, &'static str, String) {
    let bucket = bucket_in(request);
    let elsewhere = "x-amz-bucket-region: eu-west-1\r\n";
    match (request.starts_with("HEAD"), bucket) {
        (true, "Elsewhere") => (301, elsewhere, String::new()),
        (true, "XAdminUserNotFound") => (404, "", String::new()),
        (true, "SlowDown") => (503, "", String::new()),
        (true, _) => (403, "", String::new()),
        (false, "Elsewhere" | "Listable") => (200, "", EMPTY.to_owned()),
        (false, code) => (400, "", error(code)),
    }
}

/// The codes are the names of buckets here, which the SDK sends in the path.
#[tokio::test]
async fn each_refusal_has_its_reason() {
    let store = Store::new(refuses_by_name).await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new("", &env);
    for (code, reason, says) in [
        (
            "NoSuchBucket",
            "NoSuchBucket {",
            "no bucket named “NoSuchBucket”",
        ),
        ("InvalidBucketName", "NoSuchBucket {", "no bucket named"),
        (
            "AccessDenied",
            "NotAllowed {",
            "You may not list s3://AccessDenied/",
        ),
        ("AllAccessDisabled", "NotAllowed {", "You may not list"),
        ("ExpiredToken", "Expired", "have expired"),
        ("TokenRefreshRequired", "Expired", "have expired"),
        (
            "InvalidAccessKeyId",
            "Rejected {",
            "InvalidAccessKeyId: it says why",
        ),
        ("SignatureDoesNotMatch", "Rejected {", "did not accept"),
        ("InvalidToken", "Rejected {", "did not accept"),
        (
            "PermanentRedirect",
            "WrongRegion",
            "region in Options (Tab)",
        ),
        (
            "AuthorizationHeaderMalformed",
            "WrongRegion",
            "region in Options (Tab)",
        ),
        (
            "IllegalLocationConstraintException",
            "WrongRegion",
            "region in Options (Tab)",
        ),
        (
            "XAdminUserNotFound",
            "Other {",
            "XAdminUserNotFound: it says why",
        ),
        ("SlowDown", "Other {", "HTTP 503"),
        ("Listable", "opened", "opened"),
        ("Elsewhere", "opened", "opened"),
    ] {
        let said = store.while_it(home.attempt(&Case::of(code), "0")).await;
        check!(said.starts_with(reason), "{code}: {said}");
        check!(said.contains(says), "{code}: {said}");
        check!(
            !said.contains("Error {") && !said.contains("x-amz"),
            "{said}"
        );
    }
    let last = store.heard().pop().unwrap();
    check!(last.contains("/eu-west-1/s3/aws4_request"), "{last}");
    check!(
        last.starts_with("GET /Elsewhere/?") && last.contains("max-keys=1&"),
        "{last}"
    );
    // Unsigned, it is that the bucket isn't public.
    let unsigned = Case {
        access: "none",
        ..Case::of("AccessDenied/a/*")
    };
    let said = store.while_it(home.attempt(&unsigned, "0")).await;
    check!(
        said.contains("s3://AccessDenied/a/ is not public"),
        "{said}"
    );
}

/// Before S3 has said anything. The endpoints have a password.
#[tokio::test]
async fn each_failure_to_ask_has_its_reason() {
    const HELPERS: &str = "[profile fails]\ncredential_process = exit 3\n\
        [profile gone]\ncredential_process = no-such-helper-here\n\
        [profile sso]\nsso_start_url = https://sso.invalid\nsso_region = us-east-1\n\
        sso_account_id = 1\nsso_role_name = r\n\
        [profile role]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = sso\n\
        [profile bare]\nregion = us-east-1\n";
    let dead = "http://user:hunter2@127.0.0.1:1";
    let fips = [
        ("AWS_USE_FIPS_ENDPOINT", "true"),
        ("AWS_ENDPOINT_URL", dead),
    ];
    for (env, arg, access, reason, says) in [
        (
            &[][..],
            "b",
            "usual",
            "NoCredentials { profile: None",
            "No AWS credentials",
        ),
        (
            &[],
            "b",
            "=nobody",
            "NoCredentials { profile: Some(\"nobody\")",
            "no profile “nobody”",
        ),
        (
            &[],
            "b",
            "=",
            "NoCredentials { profile: Some(\"\")",
            "no profile “”",
        ),
        (
            &[],
            "b",
            "=bare",
            "NoCredentials { profile: Some(\"bare\")",
            "“bare”",
        ),
        (
            &[],
            "b",
            "=sso",
            "CredentialsFailed",
            "Run `aws sso login --profile sso` first",
        ),
        (
            &[],
            "b",
            "=role",
            "CredentialsFailed",
            "Run `aws sso login --profile sso` first",
        ),
        (
            &[("AWS_PROFILE", "sso")],
            "b",
            "usual",
            "CredentialsFailed",
            "Run `aws sso login` first",
        ),
        (&[], "b", "=fails", "helper, HelperFailed", "exit status: 3"),
        (
            &[],
            "b",
            "=gone",
            "helper, HelperFailed",
            "give the full path",
        ),
        (
            &[("AWS_PROFILE", "fails")],
            "b",
            "usual",
            "helper, HelperFailed",
            "exit status: 3",
        ),
        (
            &KEYS,
            "b",
            "usual",
            "Unreachable { endpoint: Some(\"http://127.0.0.1:1\")",
            "Connection refused",
        ),
        (
            &KEYS,
            "arn:aws:s3:::b",
            "usual",
            "BadName",
            "“arn:aws:s3:::b”",
        ),
        (
            &[("AWS_ENDPOINT_URL", "nonsense")],
            "b",
            "none",
            "BadEndpoint(Set)",
            "AWS_ENDPOINT_URL",
        ),
        (
            &[("AWS_ENDPOINT_URL", "http://user:hunter2@127.0.0.1:1/?x=1")],
            "b",
            "none",
            "BadEndpoint(Set)",
            "AWS_ENDPOINT_URL",
        ),
        (
            &fips,
            "b",
            "none",
            "BadEndpoint(Fips)",
            "type AWS in Options (Tab)",
        ),
    ] {
        // The case's own comes last, and so wins.
        let env: Vec<_> = [("AWS_ENDPOINT_URL", dead)]
            .iter()
            .chain(env)
            .copied()
            .collect();
        let home = Home::new(HELPERS, &env);
        let case = Case {
            access,
            ..Case::of(arg)
        };
        let said = home.attempt(&case, "0").await;
        check!(said.starts_with(reason), "{access} {arg}: {said}");
        check!(said.contains(says), "{access} {arg}: {said}");
        check!(
            !said.contains("hunter2") && !said.contains("Error {"),
            "{said}"
        );
    }
}

/// A picked row whose profile has gone says so, and not that the store it was
/// at, which the profile named, isn't the present one.
#[tokio::test]
async fn a_profile_that_has_gone_is_named_first() {
    let home = Home::new("", &[]);
    for access in ["=nobody", "="] {
        let case = Case {
            access,
            was_at: "searched http://127.0.0.1:1",
            ..Case::of("b/*")
        };
        let said = home.attempt(&case, "0").await;
        check!(said.starts_with("NoCredentials { profile: Some("), "{said}");
    }
}

/// The host of a picked row, a search or a bucket, hears nothing, and the present
/// one only when they are the same.
#[tokio::test]
async fn a_saved_endpoint_is_only_compared() {
    let (store, theirs) = (Store::new(opens).await, Store::new(opens).await);
    let (url, elsewhere) = (store.url(), theirs.url());
    let of_profile = format!("[default]\nendpoint_url = {url}\n");
    let of_s3 = format!("[default]\nservices = s\n[services s]\ns3 =\n  endpoint_url = {url}\n");
    let ignores = ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true");
    for (config, env, same) in [
        ("", vec![("AWS_ENDPOINT_URL", url.as_str())], url.as_str()),
        (
            "",
            vec![
                ("AWS_ENDPOINT_URL_S3", &url),
                ("AWS_ENDPOINT_URL", &elsewhere),
            ],
            &url,
        ),
        (&of_profile, vec![], &url),
        (&of_s3, vec![], &url),
        // Nothing is set, then, so it would be AWS: not asked here.
        (&of_profile, vec![ignores], ""),
    ] {
        let env: Vec<_> = KEYS.into_iter().chain(env).collect();
        let home = Home::new(config, &env);
        for was_at in ["aws", &elsewhere, &url] {
            if same.is_empty() && was_at == "aws" {
                continue;
            }
            for (of, refusal) in [
                ("searched", "OtherEndpoint {"),
                ("listed", "ListedElsewhere {"),
            ] {
                let case = Case {
                    was_at: &format!("{of} {was_at}"),
                    ..Case::of("b/a/*")
                };
                let ask = home.attempt(&case, "0");
                let said = theirs.while_it(store.while_it(ask)).await;
                let asked = store.heard().len();
                let what = format!("{config:?} {env:?} {of} {was_at}: {said}");
                if was_at == same {
                    check!((said.as_str(), asked) == ("opened", 1), "{what}");
                } else {
                    check!(said.starts_with(refusal), "{what}");
                    check!(asked == 0, "{what}");
                }
            }
        }
    }
    check!(theirs.heard().is_empty());
}

/// Whose key signed what `store` heard since the last call.
fn signed_with(store: &Store) -> Vec<Option<String>> {
    let heard = store.heard();
    let key = |head: &String| {
        let line = head.lines().find(|l| l.starts_with("authorization:"))?;
        let (_, credential) = line.split_once("Credential=")?;
        Some(credential.split('/').next()?.to_owned())
    };
    heard.iter().map(key).collect()
}

/// The environment has keys, which the SDK's own chain takes first.
#[tokio::test]
async fn a_profile_wins_over_the_environment() {
    let store = Store::new(|request| match bucket_in(request) {
        // An SSO portal, which gives a role's keys.
        "federation" => {
            let keys = r#"{"roleCredentials": {"accessKeyId": "SSOKEY", "secretAccessKey": "s", "sessionToken": "t", "expiration": 4102444800000}}"#;
            (200, "content-type: application/json\r\n", keys.to_owned())
        }
        _ => opens(request),
    })
    .await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new(
        "[profile work]\naws_access_key_id = WORKKEY\naws_secret_access_key = s\n\
         [profile sso]\nsso_start_url = https://sso.invalid\nsso_region = us-east-1\n\
         sso_account_id = 1\nsso_role_name = r\n",
        &env,
    );
    // As `aws sso login` leaves it: the name is the SHA-1 of the start URL.
    let cache = home.path(".aws/sso/cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        cache.join(SSO_TOKEN),
        r#"{"accessToken": "a-token", "expiresAt": "2100-01-01T00:00:00Z"}"#,
    )
    .unwrap();
    for (access, keys) in [
        ("usual", vec![Some("ENVKEY")]),
        ("=work", vec![Some("WORKKEY")]),
        // The portal is asked unsigned, with the token.
        ("=sso", vec![None, Some("SSOKEY")]),
        ("none", vec![None]),
    ] {
        let case = Case {
            access,
            ..Case::of("b")
        };
        let said = store.while_it(home.attempt(&case, "0")).await;
        check!(said == "opened", "{access}");
        let signed = signed_with(&store);
        let signed: Vec<_> = signed.iter().map(Option::as_deref).collect();
        check!(signed == keys, "{access}");
    }
}

const SSO_TOKEN: &str = "4902b5764346438d3466427e38a0e54a1cd490f0.json";

/// S3 lets this person list under `me/` and nowhere else.
#[tokio::test]
async fn what_the_argument_lists_opens() {
    let store = Store::new(|request| {
        if request.contains("&prefix=me%2F") {
            opens(request)
        } else if request.starts_with("HEAD") {
            (403, "", String::new())
        } else {
            (403, "", error("AccessDenied"))
        }
    })
    .await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new("", &env);
    for (arg, opened) in [
        ("team", false),
        ("team/*", false),
        ("team/m*", false),
        ("team/me/*", true),
        ("team/me/a[bc]/*", true),
        // The engine asks for `me/`, and so finds what is there.
        ("team/{me,you}/*", true),
        // The bucket's own screen says what is wrong with it.
        ("team/{me", true),
    ] {
        let said = store.while_it(home.attempt(&Case::of(arg), "0")).await;
        check!((said == "opened") == opened, "{arg}: {said}");
    }
}

/// A helper is run once, for as many requests as it takes to connect.
#[tokio::test]
async fn a_helper_runs_once_for_a_connection() {
    let store = Store::new(refuses_by_name).await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let runs = TempDir::new().unwrap();
    let runs = runs.path().join("runs");
    let config = format!(
        "[profile p]\ncredential_process = echo ran >> {}; \
         echo '{{\"Version\": 1, \"AccessKeyId\": \"HELPERKEY\", \"SecretAccessKey\": \"s\"}}'\n",
        Path::display(&runs)
    );
    let home = Home::new(&config, &env);
    let case = Case {
        access: "=p",
        ..Case::of("Elsewhere")
    };
    let said = store.while_it(home.attempt(&case, "0")).await;
    check!(said == "helper, opened");
    check!(std::fs::read_to_string(&runs).unwrap() == "ran\n");
    let key = Some("HELPERKEY".to_owned());
    check!(signed_with(&store) == [key.clone(), key]);
}
