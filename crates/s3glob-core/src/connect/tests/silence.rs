//! A server that takes the connection and then says nothing, or only the
//! beginning of its answer.

use std::cell::Cell;
use std::time::Duration;

use rstest::rstest;
use tokio::net::TcpStream;
use tokio::time::Instant;

use super::super::load::{ANSWER_LIMIT, platform_tls_enabled};
use super::*;
use crate::app::driver::{Driver, Phase, Viewport};
use crate::app::status;
use crate::app::testing::Chars;
use crate::bucket::Bucket;
use crate::download::{self, Notification, Queued};
use crate::run_control::RunControl;
use crate::stderr_capture;

const SILENCE: &str = "TEST_SILENCE";

/// Far past every limit. The SDK judges the pace of a body by the system's
/// clock and sleeps by the paused one, which so runs for hours in the second
/// that it takes to call a body stalled.
const NEVER: Duration = Duration::from_hours(24 * 365);

/// How a server goes on once it has read a request.
enum Says {
    All(&'static str),
    /// This, and then nothing more, with the connection left open.
    Only(&'static str),
    /// This, and then a byte every three seconds.
    Trickles(&'static str, usize),
}

/// A server of this process, which pauses the clock when it falls silent, so
/// that any limit on the wait passes at once, and only then: a request that is
/// on its way passes none.
struct Quiet {
    listener: TcpListener,
    says: fn(&str) -> Says,
    paused: Cell<bool>,
    heard: Cell<usize>,
}

impl Quiet {
    async fn new(says: fn(&str) -> Says) -> Self {
        Quiet {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            says,
            paused: Cell::new(false),
            heard: Cell::new(0),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.listener.local_addr().unwrap())
    }

    fn pause(&self) {
        if !self.paused.replace(true) {
            tokio::time::pause();
        }
    }

    fn resume(&self) {
        if self.paused.replace(false) {
            tokio::time::resume();
        }
    }

    /// `asks`, with this serving meanwhile; and how long it took.
    async fn while_it<T>(&self, asks: impl Future<Output = T>) -> (T, Duration) {
        let began = Instant::now();
        let done = tokio::select! {
            done = asks => done,
            () = self.serve() => unreachable!("it serves for ever"),
            () = tokio::time::sleep(NEVER) => panic!("it was never given up"),
        };
        let took = began.elapsed();
        self.resume();
        (done, took)
    }

    async fn serve(&self) {
        let mut open = futures::stream::FuturesUnordered::new();
        loop {
            tokio::select! {
                conn = self.listener.accept() => {
                    self.resume();
                    open.push(self.answer(conn.unwrap().0));
                }
                Some(()) = futures::StreamExt::next(&mut open) => {}
            }
        }
    }

    /// Ends once the client has closed the connection.
    async fn answer(&self, mut conn: TcpStream) {
        loop {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                match conn.read_u8().await {
                    Ok(byte) => head.push(byte),
                    Err(_) => return,
                }
            }
            self.heard.set(self.heard.get() + 1);
            let head = String::from_utf8(head).unwrap();
            match (self.says)(head.lines().next().unwrap()) {
                Says::All(answer) => conn.write_all(answer.as_bytes()).await.unwrap(),
                Says::Only(answer) => {
                    conn.write_all(answer.as_bytes()).await.unwrap();
                    self.pause();
                }
                Says::Trickles(answer, more) => {
                    conn.write_all(answer.as_bytes()).await.unwrap();
                    self.pause();
                    for _ in 0..more {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        conn.write_all(b"x").await.unwrap();
                    }
                }
            }
        }
    }
}

const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
const HALF: &str = "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n<ListBucketResult><KeyCount>";

/// What the status line says once the search that the bucket opens with is over.
async fn search_words(connected: Connected) -> String {
    let config = connected.into_config(Arc::new(WallClock), Keymap::Linux);
    let mut driver = Driver::new(config, Viewport::default());
    while !matches!(driver.app().view().phase(), Phase::Ended(_)) {
        let input = driver.next_input().await;
        driver.apply(input);
    }
    let line = status::line(driver.app(), WallClock.now());
    let words = status::words(&line, &Chars(1), 400).left.words;
    driver.close().await;
    words
}

/// A role's credentials that never come, for an S3 that would answer. A child
/// tells, since the SDK looks for the role's server in the environment.
#[tokio::test]
async fn a_silent_role_of_a_child() {
    if std::env::var_os(SILENCE).is_none() {
        return;
    }
    let server = Quiet::new(|request| {
        if request.starts_with("PUT /latest/api/token") {
            Says::All(
                "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\
                 x-aws-ec2-metadata-token-ttl-seconds: 21600\r\n\r\ntoken",
            )
        } else if request.contains("/latest/meta-data/") {
            Says::Only("")
        } else {
            Says::All(OK)
        }
    })
    .await;
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let profile = format!(
        "[default]\nregion = us-east-1\nec2_metadata_service_endpoint = {}\n",
        server.url()
    );
    std::fs::write(home.join(".aws/config"), profile).unwrap();
    let asks = async {
        let opts = options(&["--max-retries", "0"]);
        let loaded = load(&RegionSaid::AsFound, None, &Access::Usual)
            .await
            .unwrap();
        let endpoint = Endpoint::Typed(TypedUrl::of(&server.url()));
        let (client, _) = loaded.client(&endpoint, true);
        head(&client, "bkt", &new_retrier(&opts).unwrap()).await
    };
    let (refused, _) = server.while_it(asks).await;
    let refused = refused.unwrap_err();
    let said = format!("{refused}\n{}", refused.brief());
    std::fs::write(std::env::var_os("TEST_SAID").unwrap(), said).unwrap();
}

#[tokio::test]
async fn silent_credentials_are_no_silent_s3() {
    let home = Home::new("", &[("AWS_EC2_METADATA_DISABLED", "false")]);
    let said = home
        .child("silence::a_silent_role_of_a_child", &[SILENCE], &["yes"])
        .await;
    assert!(!said.contains("the server did not answer"), "{said}");
    let (full, brief) = said.split_once('\n').unwrap();
    assert!(
        full.contains("an error occurred while loading credentials"),
        "{said}"
    );
    assert_eq!(brief, "HTTP read timeout occurred after 1s");
}

/// What the child asks for, one after another, and what a person is told.
#[tokio::test]
async fn silence_of_a_child() {
    if std::env::var_os(SILENCE).is_none() {
        return;
    }
    stderr_capture::sink_to_buffer();
    let ours = platform_tls_enabled();
    let mut said = Vec::new();
    let opts = |retries| options(&["--max-retries", retries]);
    let start = |server: &Quiet, retries| {
        let wanted = Wanted {
            arg: split_pattern("bkt/a/*").unwrap(),
            access: Access::Usual,
            settings: Settings {
                endpoint: Endpoint::Typed(TypedUrl::of(&server.url())),
                path_style: true,
                ..Settings::plain()
            },
            was_at: None,
            ran_in: None,
        };
        let retrier = new_retrier(&opts(retries)).unwrap();
        checked(opts(retries), wanted, None, retrier, async {})
    };

    // The first request of every command, and the start screen's, which has
    // retries left.
    let server = Quiet::new(|_| Says::Only("")).await;
    let loaded = load(&RegionSaid::AsFound, None, &Access::Usual)
        .await
        .unwrap();
    let bucket_of = |server: &Quiet| {
        let typed = Endpoint::Typed(TypedUrl::of(&server.url()));
        let (client, _) = loaded.client(&typed, true);
        // The SDK's own, which a limit of ours must not take away.
        let limits = client.config().timeout_config().unwrap();
        assert!(limits.connect_timeout().is_some());
        assert_eq!(limits.read_timeout(), ours.then_some(ANSWER_LIMIT));
        let retrier = new_retrier(&opts("0")).unwrap();
        (
            client.clone(),
            Bucket::new(client, retrier, "bkt".to_owned(), None),
        )
    };
    if ours {
        let (client, _) = bucket_of(&server);
        let retrier = new_retrier(&opts("0")).unwrap();
        let (refused, took) = server.while_it(head(&client, "bkt", &retrier)).await;
        said.push(format!("head: {}", refused.unwrap_err()));
        assert!((60..62).contains(&took.as_secs()), "{took:?}");
        server.heard.set(0);
        let (refused, took) = server.while_it(start(&server, "9")).await;
        let refusal = refused.err().unwrap();
        let words = refusal_line(&refusal, true).replace(&server.url(), "URL");
        said.push(format!("start: {words}"));
        assert!((60..62).contains(&took.as_secs()), "{took:?}");
        assert_eq!(server.heard.get(), 1);
        // It wasn't tried again, so nothing says so.
        assert_eq!(stderr_capture::sink_contents(), "");
        server.heard.set(0);
        let retrier = new_retrier(&opts("10")).unwrap();
        let (refused, took) = server.while_it(head(&client, "bkt", &retrier)).await;
        said.push(format!("head, again: {}", refused.unwrap_err()));
        assert!((240..242).contains(&took.as_secs()), "{took:?}");
        assert_eq!(server.heard.get(), 4);
        said.push(stderr_capture::sink_contents().trim_end().to_owned());
    } else {
        let (client, _) = bucket_of(&server);
        let retrier = new_retrier(&opts("0")).unwrap();
        let hour = Duration::from_hours(1);
        let asks = tokio::time::timeout(hour, head(&client, "bkt", &retrier));
        let (waited, _) = server.while_it(asks).await;
        assert!(waited.is_err(), "{waited:?}");
        said.push("head: still waiting".to_owned());
    }

    // An open bucket's search.
    for (what, says) in [
        (
            "silent",
            (|request| match request.starts_with("HEAD") {
                true => Says::All(OK),
                false => Says::Only(""),
            }) as fn(&str) -> Says,
        ),
        ("half", |request| match request.starts_with("HEAD") {
            true => Says::All(OK),
            false => Says::Only(HALF),
        }),
    ] {
        if what == "silent" && !ours {
            continue;
        }
        let server = Quiet::new(says).await;
        let search = async {
            match start(&server, "0").await {
                Ok(connected) => search_words(connected).await,
                Err(refusal) => panic!("{refusal:?}"),
            }
        };
        let (words, _) = server.while_it(search).await;
        said.push(format!("search, {what}: {words}"));
    }

    // Downloads.
    let server = Quiet::new(|request| match request {
        _ if request.contains("/silent") => Says::Only(""),
        _ if request.contains("/half") => Says::Only(HALF),
        _ => Says::Trickles("HTTP/1.1 200 OK\r\ncontent-length: 40\r\n\r\n", 40),
    })
    .await;
    let dir = TempDir::new().unwrap();
    for key in ["silent", "half", "trickle"] {
        if key == "silent" && !ours {
            continue;
        }
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let settings = download::Settings {
            strip: String::new(),
            flatten: false,
            base: dir.path().to_owned(),
            max_parallelism: 1,
        };
        let (queue, mut downloads) = download::begin(bucket_of(&server).1, &run, settings);
        assert_eq!(queue.push(download::fake::object(key)), Queued::Yes);
        drop(queue);
        let (words, took) = server
            .while_it(async {
                loop {
                    match downloads.recv().await.unwrap() {
                        Notification::BytesDownloaded(_) => {}
                        Notification::ObjectDownloaded { .. } => break "saved".to_owned(),
                        Notification::Failed(error) => break format!("{error:#}"),
                    }
                }
            })
            .await;
        assert!(key != "trickle" || took >= ANSWER_LIMIT * 2, "{took:?}");
        said.push(format!("{key}: {words}"));
    }
    std::fs::write(std::env::var_os("TEST_SAID").unwrap(), said.join("\n")).unwrap();
}

#[rstest]
#[case::the_platforms_tls("1")]
#[case::the_sdks_tls_waits_for_the_head_of_an_answer("0")]
#[tokio::test]
async fn a_server_that_says_nothing_is_given_up_on(#[case] platform_tls: &str) {
    let mut env = KEYS.to_vec();
    env.push(("S3GLOB_PLATFORM_TLS", platform_tls));
    let home = Home::new("", &env);
    let said = home
        .child("silence::silence_of_a_child", &[SILENCE], &["yes"])
        .await;
    let never = "the server did not answer within 60s";
    let half = "the server stopped in the middle of its answer";
    let search = "0 matches · incomplete · 1 listing error: checking that s3://bkt/a/ exists";
    let lines: Vec<&str> = said.lines().collect();
    let mut expected = vec![
        format!("head: {never}"),
        format!("start: Could not reach URL. {never}"),
        format!("head, again: {never} (still failing after 3 retries)"),
        format!("{never}; trying again (1 of 3)"),
        format!("{never}; trying again (2 of 3)"),
        format!("{never}; trying again (3 of 3)"),
        format!("search, silent: {search}: {never}"),
        format!("search, half: {search}: {half}"),
        format!("silent: downloading s3://bkt/silent: {never}"),
        format!("half: downloading s3://bkt/half: {half}"),
        "trickle: saved".to_owned(),
    ];
    if platform_tls == "0" {
        expected.retain(|line| !line.contains(never));
        expected.insert(0, "head: still waiting".to_owned());
    }
    assert_eq!(lines, expected);
}
