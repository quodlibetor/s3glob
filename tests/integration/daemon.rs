//! `s3glob daemon` against the S3 container: the acceptance test, and task
//! 005's AC 11 (a `StartAfter` resume through `Bucket`). ARCHITECTURE.md
//! § Daemon › Tests designs both.

use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

use super::common::{Fault, FaultProxy};
use super::{ACCESS_KEY, SECRET_KEY, create_object, s3_server_and_client};

/// A running daemon, killed (by its PID) if the test ends without
/// stopping it.
struct Daemon {
    child: Child,
    socket: PathBuf,
}

impl Daemon {
    async fn start(port: u16, socket: &Path, bucket: &str, flags: &[&str]) -> Self {
        let mut child = StdCommand::new(assert_cmd::cargo::cargo_bin("s3glob"));
        child
            .env("AWS_ENDPOINT_URL", format!("http://127.0.0.1:{port}"))
            .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .env("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .env("S3GLOB_LOG", "s3glob=debug")
            .args(flags)
            .args(["daemon", "--socket"])
            .arg(socket)
            .args(["--bucket", bucket])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        let daemon = Self {
            child: child.spawn().expect("the daemon should start"),
            socket: socket.to_owned(),
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        while UnixStream::connect(socket).await.is_err() {
            assert!(Instant::now() < deadline, "the daemon never accepted");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        daemon
    }

    async fn connect(&self) -> Client {
        let (read, write) = UnixStream::connect(&self.socket)
            .await
            .unwrap()
            .into_split();
        Client {
            lines: BufReader::new(read).lines(),
            write,
        }
    }

    fn terminate(&self) {
        let status = StdCommand::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    async fn exit_code(&mut self) -> Option<i32> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.code();
            }
            assert!(Instant::now() < deadline, "the daemon never exited");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Client {
    lines: Lines<BufReader<OwnedReadHalf>>,
    write: OwnedWriteHalf,
}

impl Client {
    async fn send(&mut self, request: Value) {
        self.write
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn recv(&mut self) -> Option<Value> {
        let line = tokio::time::timeout(Duration::from_secs(60), self.lines.next_line())
            .await
            .expect("no reply within 60 s")
            .unwrap()?;
        Some(serde_json::from_str(&line).unwrap())
    }

    /// A query's lines through its status, which must be the only one.
    async fn query(&mut self, id: &str, glob: &str) -> (Vec<String>, Value) {
        self.send(json!({"op": "query", "id": id, "glob": glob}))
            .await;
        let mut keys = Vec::new();
        loop {
            let line = self.recv().await.expect("EOF before the status");
            assert_eq!(line["id"], id, "{line}");
            match line["kind"].as_str().unwrap() {
                "matches" => keys.extend(
                    line["matches"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|m| m["key"].as_str().unwrap().to_owned()),
                ),
                "status" => return (keys, line),
                _ => {}
            }
        }
    }

    async fn stats(&mut self) -> Value {
        self.send(json!({"op": "stats", "id": "s"})).await;
        let reply = self.recv().await.unwrap();
        assert_eq!(reply["kind"], "stats", "{reply}");
        reply["stats"].clone()
    }
}

/// The status's `listing` question: the plan asks `any_key_under` first.
fn listing_question(status: &Value) -> &Value {
    status["served"]["questions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["question"] == "listing")
        .unwrap_or_else(|| panic!("no listing question: {status}"))
}

fn listed_ats(status: &Value) -> Vec<&Value> {
    status["served"]["questions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| &q["listed_at"])
        .collect()
}

fn modes(status: &Value) -> Vec<&str> {
    status["served"]["questions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|q| q["mode"].as_str().unwrap())
        .collect()
}

/// A fresh directory for the socket. It sits under `$TMPDIR`, so a long
/// `$TMPDIR` can push the path past `sun_path`'s 108 bytes.
fn socket_dir() -> assert_fs::TempDir {
    assert_fs::TempDir::new().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_serves_a_cached_query_and_shuts_down_cleanly() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "daemon-acceptance";
    client.create_bucket().bucket(bucket).send().await?;
    for key in ["ac/a.txt", "ac/b.txt", "ac/c.log"] {
        create_object(&client, bucket, key).await?;
    }
    let dir = socket_dir();
    let socket = dir.path().join("s3.sock");
    let mut daemon = Daemon::start(port, &socket, bucket, &[]).await;
    let mut conn = daemon.connect().await;

    let (keys, q1) = conn.query("q1", "ac/*.txt").await;
    assert_eq!(q1["status"], "completed", "{q1}");
    assert_eq!(keys, ["ac/a.txt", "ac/b.txt"]);

    // The plan pinned on the fake by `idle_stats_counts_the_shared_cache`:
    // a one-key first page of the recursive `ac/` (stopped), then `ac/`
    // delimited to the end.
    let stats = conn.stats().await;
    assert_eq!(stats["mode"], "caching");
    assert_eq!(
        stats["listings"],
        json!({"open": 0, "stopped": 1, "exhausted": 1})
    );
    assert_eq!(stats["pages"], 2);
    assert_eq!(stats["objects"], 4);
    assert_eq!(stats["prefixes"], 0);
    assert_eq!(stats["heads"], 0);

    let (keys, q2) = conn.query("q2", "ac/*.txt").await;
    assert_eq!(q2["status"], "completed", "{q2}");
    assert_eq!(keys, ["ac/a.txt", "ac/b.txt"]);
    assert!(modes(&q2).iter().all(|m| *m == "hit"), "{q2}");
    // Served from q1's records, with their listed-at times. q2 answers
    // both questions from the exhausted delimited record, so its oldest
    // time is that listing's, not q1's stopped one-key page.
    let q1_times = listed_ats(&q1);
    assert!(
        listed_ats(&q2).iter().all(|t| q1_times.contains(t)),
        "{q1}\n{q2}"
    );
    assert_eq!(
        q2["served"]["oldest_listed_at"],
        listing_question(&q1)["listed_at"]
    );
    assert!(q2["served"]["oldest_listed_at"].is_string());
    assert_eq!(conn.stats().await, stats);

    daemon.terminate();
    assert_eq!(
        conn.recv().await,
        Some(json!({"id": null, "kind": "shutdown"}))
    );
    assert_eq!(conn.recv().await, None);
    assert_eq!(daemon.exit_code().await, Some(0));
    assert!(!socket.exists());
    Ok(())
}

/// Task 005's AC 11. The fault count of two is load-bearing: the first
/// fails q1's page-1 request (row 12, the record stays `Open(Token)`), the
/// second q2's resumed token request (row 16, the record becomes
/// `Open(StartAfter(resume/k1))`); q3 then resumes with that `StartAfter`.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_resumes_a_listing_from_start_after_through_bucket() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "daemon-resume";
    client.create_bucket().bucket(bucket).send().await?;
    let all: Vec<String> = (0..6).map(|i| format!("resume/k{i}")).collect();
    for key in &all {
        create_object(&client, bucket, key).await?;
    }
    let proxy = FaultProxy::start(port, vec![Fault::token_times("resume/", 2)]).await;
    let dir = socket_dir();
    let socket = dir.path().join("s3.sock");
    let flags = [
        "--max-retries=0",
        "--no-recursive-auto-parallel",
        "--page-size=2",
    ];
    let daemon = Daemon::start(proxy.port, &socket, bucket, &flags).await;
    let mut conn = daemon.connect().await;
    let listed = |from: usize| -> Vec<_> {
        proxy
            .listings()
            .into_iter()
            .skip(from)
            .filter(|l| l.prefix == "resume/")
            .collect()
    };

    let (keys, q1) = conn.query("q1", "resume/**").await;
    assert_eq!(q1["status"], "failed", "{q1}");
    assert_eq!(q1["failure"], "incomplete", "{q1}");
    assert_eq!(q1["messages"].as_array().unwrap().len(), 1, "{q1}");
    assert_eq!(keys, ["resume/k0", "resume/k1"]);

    let after_q1 = proxy.listings().len();
    let (keys, q2) = conn.query("q2", "resume/**").await;
    assert_eq!(q2["failure"], "incomplete", "{q2}");
    assert_eq!(keys, ["resume/k0", "resume/k1"]);
    let question = listing_question(&q2);
    assert_eq!(question["mode"], "resume", "{q2}");
    assert_eq!(question["recording"], "no_page", "{q2}");
    assert_eq!(proxy.injected(), [2]);

    let before_q3 = proxy.listings().len();
    let (keys, q3) = conn.query("q3", "resume/**").await;
    assert_eq!(q3["status"], "completed", "{q3}");
    assert_eq!(keys, all);
    let question = listing_question(&q3);
    assert_eq!(question["mode"], "resume", "{q3}");
    assert_eq!(question["recording"], "recorded", "{q3}");
    let q3_requests = listed(before_q3);
    assert_eq!(
        q3_requests[0].start_after.as_deref(),
        Some("resume/k1"),
        "{q3_requests:?}"
    );
    assert!(!q3_requests[0].token, "{q3_requests:?}");
    // Nothing lists `resume/` from the beginning after q1 (whose
    // `any_key_under` probe and first page both do).
    let restarts = listed(after_q1)
        .into_iter()
        .filter(|l| !l.token && l.start_after.is_none())
        .count();
    assert_eq!(restarts, 0, "{:?}", proxy.listings());
    assert_eq!(
        listed(0)
            .iter()
            .filter(|l| l.start_after.as_deref() == Some("resume/k1") && !l.token)
            .count(),
        1,
        "{:?}",
        proxy.listings()
    );
    assert_eq!(proxy.injected(), [2]);

    let before_q4 = proxy.listings().len();
    let (keys, q4) = conn.query("q4", "resume/**").await;
    assert_eq!(q4["status"], "completed", "{q4}");
    assert_eq!(keys, all);
    assert!(modes(&q4).iter().all(|m| *m == "hit"), "{q4}");
    assert_eq!(proxy.listings().len(), before_q4);
    Ok(())
}
