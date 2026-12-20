//! The connection lifecycle, one test per row of ARCHITECTURE.md's state
//! table (with an exhaustiveness guard), backpressure and shutdown under a
//! paused clock, and the socket rules over real Unix sockets.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use assert2::check;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, BufReader, DuplexStream, Lines, ReadHalf, WriteHalf};

use super::*;
use crate::S3Object;
use crate::listing::fake::FakeKeyspace;
use crate::listing::{BucketIdentity, PageError, PageRequest, RawPage};
use crate::run_control::ErrorPolicy;
use crate::session::{Clock, ListedAt};

struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> ListedAt {
        ListedAt::from_clock(SystemTime::UNIX_EPOCH)
    }
}

fn config() -> ConnectionConfig {
    ConnectionConfig {
        glob_options: GlobOptions {
            delimiter: '/',
            cross_delim: false,
            max_prefixes: NonZeroUsize::MIN.saturating_add(9999),
            min_prefixes: 0,
            max_parallelism: 4,
        },
        error_policy: ErrorPolicy::KeepGoing,
    }
}

fn numbered(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:03}")).collect()
}

/// A request's prefix, delimiter and `max_keys`.
type RequestShape = (String, Option<String>, Option<i32>);

/// A fake whose page requests that `park` picks (given the request and
/// how many requests with its prefix and delimiter came before) wait until `release`
/// fires; a cancel drops a parked request at once. `reached` counts the
/// requests that parked.
struct Parked {
    fake: FakeKeyspace,
    /// Requests so far, by (prefix, delimiter).
    calls: parking_lot::Mutex<std::collections::HashMap<RequestShape, usize>>,
    park: fn(&PageRequest, usize) -> bool,
    reached: Arc<AtomicUsize>,
    release: CancellationToken,
}

impl Parked {
    fn new(
        fake: &FakeKeyspace,
        park: fn(&PageRequest, usize) -> bool,
    ) -> (Self, Arc<AtomicUsize>, CancellationToken) {
        let reached = Arc::new(AtomicUsize::new(0));
        let release = CancellationToken::new();
        let parked = Self {
            fake: fake.clone(),
            calls: parking_lot::Mutex::default(),
            park,
            reached: Arc::clone(&reached),
            release: release.clone(),
        };
        (parked, reached, release)
    }
}

impl PageSource for Parked {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        let n = {
            let mut calls = self.calls.lock();
            let n = calls
                .entry((
                    request.prefix.clone(),
                    request.delimiter.clone(),
                    request.max_keys,
                ))
                .or_default();
            *n += 1;
            *n - 1
        };
        if (self.park)(request, n) && !self.release.is_cancelled() {
            self.reached.fetch_add(1, Ordering::SeqCst);
            self.release.cancelled().await;
        }
        self.fake.list_page(request).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        self.fake.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.fake.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.fake.identity()
    }
}

/// `p/` pages from this one on park.
const PARK_AT: usize = 150;

fn park_late_p(request: &PageRequest, n: usize) -> bool {
    request.prefix == "p/"
        && request.delimiter.is_none()
        && request.max_keys.is_none()
        && n >= PARK_AT
}

fn park_r(request: &PageRequest, _: usize) -> bool {
    request.prefix.starts_with("r/")
}

/// 200 `p/` keys and a few `r/` keys, one per page: `p/*` sends
/// `PARK_AT` events, then parks while still live.
fn parked_cache(
    park: fn(&PageRequest, usize) -> bool,
) -> (
    Arc<Cache<Parked>>,
    FakeKeyspace,
    Arc<AtomicUsize>,
    CancellationToken,
) {
    let mut keys = numbered("p/", 200);
    keys.extend(numbered("r/", 3));
    let fake = FakeKeyspace::new(keys, 1);
    let (parked, reached, release) = Parked::new(&fake, park);
    (
        Arc::new(Cache::new(parked, Arc::new(Epoch))),
        fake,
        reached,
        release,
    )
}

fn fake_cache(keys: Vec<String>, page_size: usize) -> Arc<Cache<FakeKeyspace>> {
    Arc::new(Cache::new(
        FakeKeyspace::new(keys, page_size),
        Arc::new(Epoch),
    ))
}

struct Client {
    lines: Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
}

impl Client {
    async fn send(&mut self, request: Value) {
        self.raw(format!("{request}\n").as_bytes()).await;
    }

    async fn raw(&mut self, bytes: &[u8]) {
        self.write.write_all(bytes).await.unwrap();
    }

    async fn recv(&mut self) -> Option<Value> {
        let line = self.lines.next_line().await.unwrap()?;
        Some(serde_json::from_str(&line).unwrap())
    }

    /// Every line up to and including the status of `id`.
    async fn until_status(&mut self, id: &str) -> Vec<Value> {
        let mut lines = Vec::new();
        loop {
            let line = self
                .recv()
                .await
                .expect("the connection ended before the status");
            let done = line["kind"] == "status" && line["id"] == id;
            lines.push(line);
            if done {
                return lines;
            }
        }
    }

    /// Every line until EOF.
    async fn rest(&mut self) -> Vec<Value> {
        let mut lines = Vec::new();
        while let Some(line) = self.recv().await {
            lines.push(line);
        }
        lines
    }
}

/// A connection over an in-memory pipe whose buffer holds `buffer` bytes
/// each way.
fn connect<S: PageSource>(
    cache: &Arc<Cache<S>>,
    notice: &CancellationToken,
    buffer: usize,
) -> (Client, impl Future<Output = ()>) {
    let (client, server) = tokio::io::duplex(buffer);
    let (read, write) = tokio::io::split(client);
    let conn = serve_connection(server, Arc::clone(cache), config(), notice.clone());
    (
        Client {
            // A small buffer, so each line the client takes is read from
            // the pipe, and so is progress for the writer.
            lines: BufReader::with_capacity(64, read).lines(),
            write,
        },
        conn,
    )
}

const ROOMY: usize = 1 << 20;
/// Small enough that a stopped reader fills the pipe and then the writer
/// channel.
const TIGHT: usize = 256;

/// Runs the connection and the client script together; both must end.
async fn together<T>(conn: impl Future<Output = ()>, script: impl Future<Output = T>) -> T {
    let both = async { tokio::join!(conn, script).1 };
    tokio::time::timeout(Duration::from_secs(3600), both)
        .await
        .expect("the connection or the client never ended")
}

/// Runs the connection while the client script holds its end open; the
/// connection must end on its own.
async fn until_closed(conn: impl Future<Output = ()>, script: impl Future<Output = ()>) {
    let held = async {
        script.await;
        std::future::pending::<()>().await;
    };
    let closed = async {
        tokio::select! {
            () = conn => {}
            () = held => {}
        }
    };
    tokio::time::timeout(Duration::from_secs(3600), closed)
        .await
        .expect("the connection never closed");
}

fn kinds(lines: &[Value]) -> Vec<String> {
    lines
        .iter()
        .map(|l| l["kind"].as_str().unwrap().to_owned())
        .collect()
}

fn match_keys(lines: &[Value], id: &str) -> Vec<String> {
    lines
        .iter()
        .filter(|l| l["kind"] == "matches" && l["id"] == id)
        .flat_map(|l| l["matches"].as_array().unwrap().clone())
        .filter(|m| m["type"] == "object")
        .map(|m| m["key"].as_str().unwrap().to_owned())
        .collect()
}

fn statuses<'a>(lines: &'a [Value], id: &str) -> Vec<&'a Value> {
    lines
        .iter()
        .filter(|l| l["kind"] == "status" && l["id"] == id)
        .collect()
}

/// Lets every task run until the runtime is idle.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

// ---------------------------------------------------------------------
// The exhaustiveness guard
// ---------------------------------------------------------------------

/// Each state's inputs, through an exhaustive `match` per input enum, so a
/// new state or input fails to compile here until it is named.
fn table() -> BTreeSet<(&'static str, &'static str)> {
    fn state(s: State) -> &'static str {
        match s {
            State::Idle => "Idle",
            State::Streaming => "Streaming",
            State::Superseding => "Superseding",
            State::ShuttingDown => "ShuttingDown",
            State::Closing => "Closing",
            State::Closed => "Closed",
        }
    }
    fn line(request: &str) -> &'static str {
        match request {
            "query" => "line:query",
            "cancel" => "line:cancel",
            "stats" => "line:stats",
            _ => "line:error",
        }
    }
    fn idle(i: &IdleInput) -> Vec<&'static str> {
        match i {
            IdleInput::Line(_) => ["query", "cancel", "stats", "error"].map(line).to_vec(),
            IdleInput::ReadEnd => vec!["read_end"],
            IdleInput::Notice => vec!["notice"],
            IdleInput::WriterGone => vec!["writer_gone"],
        }
    }
    fn streaming(i: &StreamingInput) -> Vec<&'static str> {
        match i {
            StreamingInput::Line(_) => ["query", "cancel", "stats", "error"].map(line).to_vec(),
            StreamingInput::ReadEnd => vec!["read_end"],
            StreamingInput::Event(_) => vec!["event"],
            StreamingInput::QueryEnded => vec!["query_ended"],
            StreamingInput::Notice => vec!["notice"],
            StreamingInput::WriterGone => vec!["writer_gone"],
        }
    }
    fn superseding(i: &SupersedingInput) -> Vec<&'static str> {
        match i {
            SupersedingInput::Event(_) => vec!["event"],
            SupersedingInput::QueryEnded => vec!["query_ended"],
            SupersedingInput::Notice => vec!["notice"],
            SupersedingInput::WriterGone => vec!["writer_gone"],
        }
    }
    fn shutting_down(i: &ShuttingDownInput) -> Vec<&'static str> {
        match i {
            ShuttingDownInput::Event(_) => vec!["event"],
            ShuttingDownInput::QueryEnded => vec!["query_ended"],
            ShuttingDownInput::NoQueryLeft => vec!["no_query_left"],
            ShuttingDownInput::WriterGone => vec!["writer_gone"],
        }
    }
    /// What wakes a send that waits, in the states whose sends run the
    /// grace (`ShuttingDown`'s runs none).
    fn woke(w: &Woke) -> Vec<&'static str> {
        match w {
            Woke::Notice => vec!["send:notice"],
            Woke::Progress => vec!["send:progress"],
            Woke::Deadline => vec!["send:first_expiry", "send:second_expiry"],
        }
    }
    let event = || Reply::shutdown();
    let mut pairs = BTreeSet::new();
    let woken: Vec<_> = [Woke::Notice, Woke::Progress, Woke::Deadline]
        .iter()
        .flat_map(woke)
        .collect();
    for s in [
        State::Idle,
        State::Streaming,
        State::Superseding,
        State::ShuttingDown,
        State::Closing,
        State::Closed,
    ] {
        let inputs: Vec<&'static str> = match s {
            State::Idle => [
                IdleInput::Line(Frame::TooLong),
                IdleInput::ReadEnd,
                IdleInput::Notice,
                IdleInput::WriterGone,
            ]
            .iter()
            .flat_map(idle)
            .chain(woken.iter().copied())
            .collect(),
            State::Streaming => [
                StreamingInput::Line(Frame::TooLong),
                StreamingInput::ReadEnd,
                StreamingInput::Event(event()),
                StreamingInput::QueryEnded,
                StreamingInput::Notice,
                StreamingInput::WriterGone,
            ]
            .iter()
            .flat_map(streaming)
            .chain(woken.iter().copied())
            .collect(),
            State::Superseding => [
                SupersedingInput::Event(event()),
                SupersedingInput::QueryEnded,
                SupersedingInput::Notice,
                SupersedingInput::WriterGone,
            ]
            .iter()
            .flat_map(superseding)
            .chain(woken.iter().copied())
            .collect(),
            State::ShuttingDown => [
                ShuttingDownInput::Event(event()),
                ShuttingDownInput::QueryEnded,
                ShuttingDownInput::NoQueryLeft,
                ShuttingDownInput::WriterGone,
            ]
            .iter()
            .flat_map(shutting_down)
            .chain(["send:waits"])
            .collect(),
            // Takes no input: it finishes its queries and is `Closed`.
            State::Closing => vec!["finish"],
            State::Closed => vec![],
        };
        for input in inputs {
            pairs.insert((state(s), input));
        }
    }
    pairs
}

/// Which test covers each (state, input). The progress wake has no row of
/// its own: it only moves the deadline, which the trickle test covers.
const COVERED: &[(&str, &str, &str)] = &[
    (
        "Idle",
        "line:query",
        "idle_query_streams_its_events_then_one_status",
    ),
    ("Idle", "line:cancel", "idle_cancel_is_not_running"),
    ("Idle", "line:stats", "idle_stats_counts_the_shared_cache"),
    (
        "Idle",
        "line:error",
        "malformed_lines_are_answered_and_the_connection_goes_on",
    ),
    (
        "Idle",
        "read_end",
        "idle_query_streams_its_events_then_one_status",
    ),
    ("Idle", "notice", "idle_notice_writes_shutdown_then_eof"),
    ("Idle", "writer_gone", "idle_writer_gone_closes"),
    (
        "Idle",
        "send:notice",
        "idle_send_waits_then_notice_shuts_down",
    ),
    (
        "Idle",
        "send:progress",
        "a_reader_taking_a_line_every_9s_is_never_cancelled",
    ),
    (
        "Idle",
        "send:first_expiry",
        "idle_send_expiries_close_with_nothing_to_cancel",
    ),
    (
        "Idle",
        "send:second_expiry",
        "idle_send_expiries_close_with_nothing_to_cancel",
    ),
    (
        "Streaming",
        "line:query",
        "streaming_query_supersedes_and_old_status_comes_first",
    ),
    (
        "Streaming",
        "line:cancel",
        "streaming_cancel_of_the_query_is_accepted",
    ),
    (
        "Streaming",
        "line:cancel",
        "streaming_cancel_of_another_id_is_not_running",
    ),
    (
        "Streaming",
        "line:stats",
        "streaming_stats_falls_between_events",
    ),
    (
        "Streaming",
        "line:error",
        "malformed_lines_are_answered_and_the_connection_goes_on",
    ),
    (
        "Streaming",
        "read_end",
        "streaming_read_end_cancels_and_drains",
    ),
    (
        "Streaming",
        "event",
        "idle_query_streams_its_events_then_one_status",
    ),
    (
        "Streaming",
        "query_ended",
        "idle_query_streams_its_events_then_one_status",
    ),
    (
        "Streaming",
        "notice",
        "streaming_notice_cancels_with_cause_shutdown",
    ),
    (
        "Streaming",
        "writer_gone",
        "streaming_writer_gone_closes_and_drains",
    ),
    (
        "Streaming",
        "send:notice",
        "a_send_parked_when_the_notice_arrives_cancels_with_cause_shutdown",
    ),
    (
        "Streaming",
        "send:progress",
        "a_reader_taking_a_line_every_9s_is_never_cancelled",
    ),
    (
        "Streaming",
        "send:first_expiry",
        "a_stopped_reader_is_cancelled_then_gets_every_event_once",
    ),
    (
        "Streaming",
        "send:second_expiry",
        "a_reader_that_never_resumes_is_closed_after_the_second_grace",
    ),
    (
        "Superseding",
        "event",
        "superseding_forwards_the_old_events_first",
    ),
    (
        "Superseding",
        "query_ended",
        "streaming_query_supersedes_and_old_status_comes_first",
    ),
    (
        "Superseding",
        "notice",
        "superseding_notice_keeps_the_old_cause",
    ),
    (
        "Superseding",
        "writer_gone",
        "superseding_writer_gone_closes",
    ),
    (
        "Superseding",
        "send:notice",
        "superseding_notice_keeps_the_old_cause",
    ),
    (
        "Superseding",
        "send:progress",
        "superseding_forwards_the_old_events_first",
    ),
    (
        "Superseding",
        "send:first_expiry",
        "superseding_grace_cancels_both_queries",
    ),
    (
        "Superseding",
        "send:second_expiry",
        "superseding_second_expiry_closes",
    ),
    (
        "ShuttingDown",
        "event",
        "a_send_parked_when_the_notice_arrives_cancels_with_cause_shutdown",
    ),
    (
        "ShuttingDown",
        "query_ended",
        "streaming_notice_cancels_with_cause_shutdown",
    ),
    (
        "ShuttingDown",
        "no_query_left",
        "idle_notice_writes_shutdown_then_eof",
    ),
    (
        "ShuttingDown",
        "writer_gone",
        "shutting_down_writer_gone_closes",
    ),
    (
        "ShuttingDown",
        "send:waits",
        "shutting_down_sends_run_no_grace",
    ),
    ("Closing", "finish", "streaming_read_end_cancels_and_drains"),
];

#[test]
fn every_state_and_input_is_covered() {
    let covered: BTreeSet<(&str, &str)> = COVERED.iter().map(|(s, i, _)| (*s, *i)).collect();
    let table = table();
    let missing: Vec<_> = table.difference(&covered).collect();
    let stale: Vec<_> = covered.difference(&table).collect();
    check!(missing.is_empty(), "rows with no test: {missing:?}");
    check!(
        stale.is_empty(),
        "covered pairs no longer in the table: {stale:?}"
    );
}

// ---------------------------------------------------------------------
// Idle and Streaming
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn idle_query_streams_its_events_then_one_status() {
    let cache = fake_cache(
        vec!["a/1".into(), "a/2".into(), "a/x.log".into(), "b/1".into()],
        1,
    );
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "a/?"}))
            .await;
        let lines = client.until_status("q1").await;
        // EOF in Idle: the connection closes.
        client.write.shutdown().await.unwrap();
        check!(client.lines.next_line().await.unwrap().is_none());
        lines
    })
    .await;
    check!(match_keys(&lines, "q1") == ["a/1", "a/2"]);
    check!(statuses(&lines, "q1").len() == 1);
    check!(lines.last().unwrap()["status"] == "completed");
}

#[tokio::test(start_paused = true)]
async fn idle_cancel_is_not_running() {
    let cache = fake_cache(vec!["a/1".into()], 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let reply = together(conn, async move {
        client
            .send(json!({"op": "cancel", "id": "c", "query": "q1"}))
            .await;
        let reply = client.recv().await.unwrap();
        drop(client);
        reply
    })
    .await;
    check!(reply == json!({"id": "c", "kind": "cancel", "outcome": "not_running"}));
}

/// Pins the plan the acceptance test's stats rely on: `ac/*.txt` first
/// asks whether anything is under `ac/` (a one-key first page of the
/// recursive listing, which stops after it), then lists `ac/` delimited
/// to the end. So: one stopped record of one page holding one key, one
/// exhausted record of one page holding the three. A second connection
/// sees the same cache.
#[tokio::test(start_paused = true)]
async fn idle_stats_counts_the_shared_cache() {
    let cache = fake_cache(
        vec!["ac/a.txt".into(), "ac/b.txt".into(), "ac/c.log".into()],
        1000,
    );
    let notice = CancellationToken::new();
    let (mut first, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        first
            .send(json!({"op": "query", "id": "q1", "glob": "ac/*.txt"}))
            .await;
        let lines = first.until_status("q1").await;
        drop(first);
        lines
    })
    .await;
    check!(match_keys(&lines, "q1") == ["ac/a.txt", "ac/b.txt"]);
    let questions = &lines.last().unwrap()["served"]["questions"];
    check!(
        *questions
            == json!([
        {"question": "any_key_under", "prefix": "ac/",
         "mode": "miss", "recording": "recorded", "listed_at": "1970-01-01T00:00:00Z"},
        {"question": "listing", "prefix": "ac/", "delimiter": "/",
         "mode": "miss", "recording": "recorded", "listed_at": "1970-01-01T00:00:00Z"}])
    );
    let (mut second, conn) = connect(&cache, &notice, ROOMY);
    let stats = together(conn, async move {
        second.send(json!({"op": "stats", "id": "s"})).await;
        let stats = second.recv().await.unwrap();
        drop(second);
        stats
    })
    .await;
    check!(
        stats["stats"]
            == json!({"mode": "caching", "pass_through_reason": null,
                "listings": {"open": 0, "stopped": 1, "exhausted": 1},
                "heads": 0, "pages": 2, "objects": 4, "prefixes": 0,
                // Its value is pinned by the cache's own stats test.
                "bytes": cache.stats().stored_bytes,
                "oldest_listed_at": "1970-01-01T00:00:00Z",
                "newest_listed_at": "1970-01-01T00:00:00Z"})
    );
}

/// One case per error code, in `Idle` and then in `Streaming`, each
/// followed by a request that is answered on the same connection.
#[tokio::test(start_paused = true)]
async fn malformed_lines_are_answered_and_the_connection_goes_on() {
    let (cache, _, _, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let too_long = vec![b'x'; MAX_REQUEST_LINE + 1];
    let cases: Vec<(Vec<u8>, &str, Value)> = vec![
        (b"\xff\n".to_vec(), "invalid_json", Value::Null),
        (b"{nope\n".to_vec(), "invalid_json", Value::Null),
        (
            br#"{"op":"history","id":"h"}"#.iter().chain(b"\n").copied().collect(),
            "unknown_op",
            json!("h"),
        ),
        (
            br#"{"op":"stats","id":"e","x":1}"#.iter().chain(b"\n").copied().collect(),
            "invalid_request",
            json!("e"),
        ),
        (
            too_long.iter().chain(b"\n").copied().collect(),
            "request_too_long",
            Value::Null,
        ),
    ];
    together(conn, async move {
        for streaming in [false, true] {
            if streaming {
                client
                    .send(json!({"op": "query", "id": "q", "glob": "p/**"}))
                    .await;
            }
            for (line, code, id) in &cases {
                client.raw(line).await;
                client.send(json!({"op": "stats", "id": "after"})).await;
                let mut replies = Vec::new();
                while replies.len() < 2 {
                    let line = client.recv().await.unwrap();
                    if line["kind"] != "matches" {
                        replies.push(line);
                    }
                }
                check!(replies[0]["kind"] == "error");
                check!(replies[0]["code"] == *code);
                check!(replies[0]["id"] == *id);
                check!(replies[1]["kind"] == "stats");
            }
        }
        release.cancel();
        client.until_status("q").await;
        drop(client);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn streaming_query_supersedes_and_old_status_comes_first() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        let lines = client.until_status("q2").await;
        drop(client);
        lines
    })
    .await;
    let q1_status = lines
        .iter()
        .position(|l| l["kind"] == "status" && l["id"] == "q1")
        .unwrap();
    let q2_first = lines.iter().position(|l| l["id"] == "q2").unwrap();
    check!(q1_status < q2_first);
    check!(lines[q1_status]["status"] == "cancelled");
    check!(lines[q1_status]["cause"] == "superseded");
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    check!(match_keys(&lines, "q2") == numbered("r/", 3));
    check!(statuses(&lines, "q1").len() == 1);
    check!(statuses(&lines, "q2").len() == 1);
    check!(lines.last().unwrap()["status"] == "completed");
}

/// The old query's events still queued when the new query starts are
/// written before its status, and before anything of the new query.
#[tokio::test(start_paused = true)]
async fn superseding_forwards_the_old_events_first() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        // q1 sends its events and parks; the pipe and the writer channel
        // fill, so the driver waits in a send with q1's events queued.
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        let lines = client.until_status("q2").await;
        drop(client);
        lines
    })
    .await;
    let q1_status = lines
        .iter()
        .position(|l| l["kind"] == "status" && l["id"] == "q1")
        .unwrap();
    let q2_first = lines.iter().position(|l| l["id"] == "q2").unwrap();
    check!(q1_status < q2_first);
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    check!(lines[q1_status]["cause"] == "superseded");
    check!(lines.last().unwrap()["status"] == "completed");
}

#[tokio::test(start_paused = true)]
async fn streaming_cancel_of_the_query_is_accepted() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "cancel", "id": "c", "query": "q1"}))
            .await;
        let lines = client.until_status("q1").await;
        drop(client);
        lines
    })
    .await;
    let accepted = lines.iter().position(|l| l["kind"] == "cancel").unwrap();
    check!(lines[accepted]["outcome"] == "accepted");
    check!(accepted < lines.len() - 1);
    check!(lines.last().unwrap()["status"] == "cancelled");
    check!(lines.last().unwrap()["cause"] == "client");
}

/// The first cause wins: a client cancel, then a superseding query,
/// reports `client`.
#[tokio::test(start_paused = true)]
async fn the_first_cancel_cause_wins() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "cancel", "id": "c", "query": "q1"}))
            .await;
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        let lines = client.until_status("q2").await;
        drop(client);
        lines
    })
    .await;
    check!(statuses(&lines, "q1")[0]["cause"] == "client");
}

#[tokio::test(start_paused = true)]
async fn streaming_cancel_of_another_id_is_not_running() {
    let (cache, _, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "cancel", "id": "c", "query": "q0"}))
            .await;
        let reply = loop {
            let line = client.recv().await.unwrap();
            if line["kind"] == "cancel" {
                break line;
            }
        };
        check!(reply["outcome"] == "not_running");
        release.cancel();
        let lines = client.until_status("q1").await;
        drop(client);
        lines
    })
    .await;
    check!(lines.last().unwrap()["status"] == "completed");
}

#[tokio::test(start_paused = true)]
async fn streaming_stats_falls_between_events() {
    let (cache, _, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client.send(json!({"op": "stats", "id": "s"})).await;
        settle().await;
        release.cancel();
        let lines = client.until_status("q1").await;
        drop(client);
        lines
    })
    .await;
    let stats = lines.iter().position(|l| l["kind"] == "stats").unwrap();
    let last_match = lines.iter().rposition(|l| l["kind"] == "matches").unwrap();
    check!(stats < last_match);
    check!(lines[stats]["stats"]["listings"]["open"] == 1);
    check!(lines.last().unwrap()["status"] == "completed");
}

/// EOF while streaming: the query is cancelled and finished, the
/// connection future returns, the fake records no further page, and
/// another session's query over the same prefix finds the lease free.
#[tokio::test(start_paused = true)]
async fn streaming_read_end_cancels_and_drains() {
    let (cache, fake, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let _held_read = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client.write.shutdown().await.unwrap();
        client.lines
    })
    .await;
    let pages = fake.requests().len();
    release.cancel();
    settle().await;
    check!(fake.requests().len() == pages);
    let (mut other, conn) = connect(&cache, &notice, ROOMY);
    let lines = together(conn, async move {
        other
            .send(json!({"op": "query", "id": "q2", "glob": "p/**"}))
            .await;
        let lines = other.until_status("q2").await;
        drop(other);
        lines
    })
    .await;
    let status = lines.last().unwrap();
    check!(status["status"] == "completed");
    let listing = &status["served"]["questions"][1];
    check!(listing["question"] == "listing");
    check!(listing["mode"] == "resume");
    check!(match_keys(&lines, "q2") == numbered("p/", 200));
}

// ---------------------------------------------------------------------
// The writer gone
// ---------------------------------------------------------------------

/// A connection over a socket pair whose client end stops reading for
/// good (`shutdown(Read)`), so the daemon's next write fails.
fn connect_unreadable<S: PageSource>(
    cache: &Arc<Cache<S>>,
    notice: &CancellationToken,
) -> (std::os::unix::net::UnixStream, impl Future<Output = ()>) {
    let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
    server.set_nonblocking(true).unwrap();
    let server = UnixStream::from_std(server).unwrap();
    let conn = serve_connection(server, Arc::clone(cache), config(), notice.clone());
    (client, conn)
}

fn write_line(client: &mut std::os::unix::net::UnixStream, request: &Value) {
    use std::io::Write as _;
    client.write_all(format!("{request}\n").as_bytes()).unwrap();
}

#[tokio::test]
async fn idle_writer_gone_closes() {
    let cache = fake_cache(vec!["a/1".into()], 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect_unreadable(&cache, &notice);
    client.shutdown(std::net::Shutdown::Read).unwrap();
    write_line(&mut client, &json!({"op": "stats", "id": "s"}));
    // The client's write half stays open: only the failed write ends it.
    together(conn, async {}).await;
    drop(client);
}

#[tokio::test]
async fn streaming_writer_gone_closes_and_drains() {
    let (cache, fake, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect_unreadable(&cache, &notice);
    client.shutdown(std::net::Shutdown::Read).unwrap();
    write_line(
        &mut client,
        &json!({"op": "query", "id": "q1", "glob": "p/**"}),
    );
    together(conn, async {}).await;
    let pages = fake.requests().len();
    release.cancel();
    settle().await;
    check!(fake.requests().len() == pages);
    check!(reached.load(Ordering::SeqCst) <= 1);
    drop(client);
}

#[tokio::test]
async fn superseding_writer_gone_closes() {
    let (cache, _, _, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect_unreadable(&cache, &notice);
    write_line(
        &mut client,
        &json!({"op": "query", "id": "q1", "glob": "p/**"}),
    );
    write_line(
        &mut client,
        &json!({"op": "query", "id": "q2", "glob": "r/*"}),
    );
    client.shutdown(std::net::Shutdown::Read).unwrap();
    together(conn, async {}).await;
    drop(client);
}

#[tokio::test]
async fn shutting_down_writer_gone_closes() {
    let (cache, _, _, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect_unreadable(&cache, &notice);
    write_line(
        &mut client,
        &json!({"op": "query", "id": "q1", "glob": "p/**"}),
    );
    client.shutdown(std::net::Shutdown::Read).unwrap();
    notice.cancel();
    together(conn, async {}).await;
    drop(client);
}

// ---------------------------------------------------------------------
// Backpressure (paused clock)
// ---------------------------------------------------------------------

/// No send waits for 30 s, then a cache hit of far more than
/// `WRITER_CAPACITY` pages, read by a client that keeps reading: it
/// completes. Only time spent waiting counts toward the deadline.
///
/// The writer's last progress is 30 s old when the hit's sends start
/// waiting: the client left two `stats` replies unread in the pipe before
/// it paused, so the writer could finish no line meanwhile. The hit's
/// events then fill the channel before the writer runs again.
#[tokio::test(start_paused = true)]
async fn idle_then_a_large_hit_ends_completed() {
    let cache = fake_cache(numbered("h/", 300), 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q0", "glob": "h/**"}))
            .await;
        client.until_status("q0").await;
        client.send(json!({"op": "stats", "id": "s1"})).await;
        client.send(json!({"op": "stats", "id": "s2"})).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        client
            .send(json!({"op": "query", "id": "q1", "glob": "h/**"}))
            .await;
        // The hit fills the channel while the writer is still stalled;
        // then the client reads everything.
        settle().await;
        let lines = client.until_status("q1").await;
        drop(client);
        lines
    })
    .await;
    let status = lines.last().unwrap();
    check!(status["status"] == "completed");
    check!(status["served"]["questions"][0]["mode"] == "hit");
    check!(match_keys(&lines, "q1").len() == 300);
}

/// A reader that stops: once `SLOW_READER_GRACE` passes with no line
/// written, its query is cancelled; reading afterwards, it gets every
/// sent event exactly once, then the status.
#[tokio::test(start_paused = true)]
async fn a_stopped_reader_is_cancelled_then_gets_every_event_once() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let start = Instant::now();
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        tokio::time::sleep(SLOW_READER_GRACE + Duration::from_secs(1)).await;
        let lines = client.until_status("q1").await;
        drop(client);
        lines
    })
    .await;
    check!(start.elapsed() < 2 * SLOW_READER_GRACE);
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    let status = lines.last().unwrap();
    check!(status["status"] == "cancelled");
    check!(status["cause"] == "slow_reader");
}

/// A reader that never resumes is closed after the second grace: the
/// connection future returns without the client reading.
#[tokio::test(start_paused = true)]
async fn a_reader_that_never_resumes_is_closed_after_the_second_grace() {
    let (cache, fake, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let start = Instant::now();
    let mut conn = std::pin::pin!(conn);
    client
        .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
        .await;
    tokio::time::timeout(Duration::from_secs(3600), &mut conn)
        .await
        .expect("the connection never closed");
    let elapsed = start.elapsed();
    check!(elapsed >= 2 * SLOW_READER_GRACE);
    check!(elapsed < 2 * SLOW_READER_GRACE + Duration::from_secs(1));
    check!(reached.load(Ordering::SeqCst) == 1);
    let pages = fake.requests().len();
    release.cancel();
    settle().await;
    check!(fake.requests().len() == pages);
    drop(client);
}

/// A reader that takes a line's worth every 9 s keeps moving the
/// deadline: never cancelled, and the query completes once released. It
/// reads the pipe directly, so each read is progress for the writer (a
/// buffered reader can take a line from its own buffer).
#[tokio::test(start_paused = true)]
async fn a_reader_taking_a_line_every_9s_is_never_cancelled() {
    use tokio::io::AsyncReadExt as _;
    let (cache, _, reached, release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        let pipe = client.lines.get_mut().get_mut();
        let mut bytes = Vec::new();
        let mut chunk = [0; TIGHT];
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_secs(9)).await;
            let n = pipe.read(&mut chunk).await.unwrap();
            bytes.extend_from_slice(&chunk[..n]);
        }
        release.cancel();
        while !bytes.ends_with(b"\n")
            || !String::from_utf8_lossy(&bytes).contains(r#""kind":"status""#)
        {
            let n = pipe.read(&mut chunk).await.unwrap();
            assert!(n > 0, "EOF before the status");
            bytes.extend_from_slice(&chunk[..n]);
        }
        drop(client);
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect::<Vec<_>>()
    })
    .await;
    check!(match_keys(&lines, "q1") == numbered("p/", 200));
    check!(lines.last().unwrap()["status"] == "completed");
}

/// The grace in `Superseding` cancels both queries: the old one keeps
/// `superseded` (the first cause), the new one gets `slow_reader`.
#[tokio::test(start_paused = true)]
async fn superseding_grace_cancels_both_queries() {
    let (cache, _, reached, _release) = parked_cache(|r, n| park_late_p(r, n) || park_r(r, n));
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        // One line makes room: the driver reads q2 and supersedes, then
        // waits again on q1's queued events.
        client.recv().await.unwrap();
        tokio::time::sleep(SLOW_READER_GRACE + Duration::from_secs(1)).await;
        let lines = client.until_status("q2").await;
        drop(client);
        lines
    })
    .await;
    check!(statuses(&lines, "q1")[0]["cause"] == "superseded");
    check!(statuses(&lines, "q2")[0]["status"] == "cancelled");
    check!(statuses(&lines, "q2")[0]["cause"] == "slow_reader");
}

#[tokio::test(start_paused = true)]
async fn superseding_second_expiry_closes() {
    let (cache, _, reached, _release) = parked_cache(|r, n| park_late_p(r, n) || park_r(r, n));
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let start = Instant::now();
    until_closed(conn, async {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        // One line makes room for the driver to supersede; then the
        // client never reads again.
        client.recv().await.unwrap();
    })
    .await;
    check!(start.elapsed() >= 2 * SLOW_READER_GRACE);
}

/// `Idle` has no query to cancel, but a send there still waits under the
/// grace: replies to requests the client never reads.
#[tokio::test(start_paused = true)]
async fn idle_send_expiries_close_with_nothing_to_cancel() {
    let cache = fake_cache(vec!["a/1".into()], 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let start = Instant::now();
    until_closed(conn, async {
        for _ in 0..(WRITER_CAPACITY + 20) {
            client.send(json!({"op": "stats", "id": "s"})).await;
        }
    })
    .await;
    check!(start.elapsed() >= 2 * SLOW_READER_GRACE);
}

// ---------------------------------------------------------------------
// The shutdown notice
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn idle_notice_writes_shutdown_then_eof() {
    let cache = fake_cache(vec!["a/1".into()], 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    notice.cancel();
    let lines = together(conn, async move { client.rest().await }).await;
    check!(lines == [json!({"id": null, "kind": "shutdown"})]);
}

#[tokio::test(start_paused = true)]
async fn streaming_notice_cancels_with_cause_shutdown() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, ROOMY);
    let notify = notice.clone();
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        notify.cancel();
        client.rest().await
    })
    .await;
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    let n = lines.len();
    check!(lines[n - 2]["status"] == "cancelled");
    check!(lines[n - 2]["cause"] == "shutdown");
    check!(lines[n - 1]["kind"] == "shutdown");
}

/// A send parked on a full channel when the notice arrives cancels with
/// cause `shutdown` and keeps waiting; the client then reads everything.
#[tokio::test(start_paused = true)]
async fn a_send_parked_when_the_notice_arrives_cancels_with_cause_shutdown() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let notify = notice.clone();
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        notify.cancel();
        settle().await;
        client.rest().await
    })
    .await;
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    let n = lines.len();
    check!(lines[n - 2]["cause"] == "shutdown");
    check!(lines[n - 1]["kind"] == "shutdown");
}

/// `Idle`'s sends see the notice too.
#[tokio::test(start_paused = true)]
async fn idle_send_waits_then_notice_shuts_down() {
    let cache = fake_cache(vec!["a/1".into()], 1);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let notify = notice.clone();
    let lines = together(conn, async move {
        for _ in 0..(WRITER_CAPACITY + 20) {
            client.send(json!({"op": "stats", "id": "s"})).await;
        }
        settle().await;
        notify.cancel();
        settle().await;
        client.rest().await
    })
    .await;
    check!(kinds(&lines).last().unwrap() == "shutdown");
}

/// In `Superseding`, the notice gives the new query cause `shutdown`; the
/// old one keeps `superseded`.
#[tokio::test(start_paused = true)]
async fn superseding_notice_keeps_the_old_cause() {
    let (cache, _, reached, _release) = parked_cache(|r, n| park_late_p(r, n) || park_r(r, n));
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let notify = notice.clone();
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        client
            .send(json!({"op": "query", "id": "q2", "glob": "r/*"}))
            .await;
        let mut lines = vec![client.recv().await.unwrap()];
        settle().await;
        notify.cancel();
        lines.extend(client.rest().await);
        lines
    })
    .await;
    check!(statuses(&lines, "q1")[0]["cause"] == "superseded");
    check!(statuses(&lines, "q2")[0]["cause"] == "shutdown");
    check!(kinds(&lines).last().unwrap() == "shutdown");
}

/// `ShuttingDown` runs no grace: a client that reads only after both
/// graces would have passed still gets everything.
#[tokio::test(start_paused = true)]
async fn shutting_down_sends_run_no_grace() {
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let notice = CancellationToken::new();
    let (mut client, conn) = connect(&cache, &notice, TIGHT);
    let notify = notice.clone();
    let lines = together(conn, async move {
        client
            .send(json!({"op": "query", "id": "q1", "glob": "p/**"}))
            .await;
        while reached.load(Ordering::SeqCst) == 0 {
            settle().await;
        }
        notify.cancel();
        tokio::time::sleep(3 * SLOW_READER_GRACE).await;
        client.rest().await
    })
    .await;
    check!(match_keys(&lines, "q1") == numbered("p/", PARK_AT));
    check!(statuses(&lines, "q1")[0]["cause"] == "shutdown");
    check!(kinds(&lines).last().unwrap() == "shutdown");
}

// ---------------------------------------------------------------------
// The server: accept, shutdown
// ---------------------------------------------------------------------

#[test]
fn only_the_daemons_own_user_is_served() {
    check!(peer_is_owner(1000, 1000));
    check!(!peer_is_owner(1001, 1000));
    check!(!peer_is_owner(0, 1000));
}

fn euid() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn signal_stream(rx: mpsc::UnboundedReceiver<()>) -> impl Stream<Item = ()> {
    futures_util::stream::unfold(
        rx,
        |mut rx| async move { rx.recv().await.map(|()| ((), rx)) },
    )
}

/// Over a real socket: the owner is served, a signal shuts down with the
/// query parked mid-listing (cancelled, cause `shutdown`, then `shutdown`,
/// then EOF), the socket path is unlinked and the server ends clean.
#[tokio::test]
async fn a_signal_shuts_down_cleanly_over_a_real_socket() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let (_lock, listener, bound) = take_socket(&path, euid()).unwrap();
    let (cache, _, reached, _release) = parked_cache(park_late_p);
    let (signal, signals) = mpsc::unbounded_channel();
    let server = serve(
        listener,
        cache,
        config(),
        euid(),
        signal_stream(signals),
        || {
            unlink_if_ours(&path, bound);
        },
    );
    let client = async {
        let stream = UnixStream::connect(&path).await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        write
            .write_all(b"{\"op\":\"query\",\"id\":\"q1\",\"glob\":\"p/**\"}\n")
            .await
            .unwrap();
        while reached.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        signal.send(()).unwrap();
        let mut got = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            got.push(serde_json::from_str::<Value>(&line).unwrap());
        }
        (got, signal)
    };
    let (end, (lines, _signal)) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(server, client)
    })
    .await
    .unwrap();
    check!(end == ServerEnd::Clean);
    let n = lines.len();
    check!(lines[n - 2]["cause"] == "shutdown");
    check!(lines[n - 1]["kind"] == "shutdown");
    check!(!path.exists());
}

/// A client that never reads: the bound expires and the server reports
/// the open connection.
#[tokio::test(start_paused = true)]
async fn the_bound_ends_a_shutdown_stuck_on_a_client_that_never_reads() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let (_lock, listener, _bound) = take_socket(&path, euid()).unwrap();
    // Far more output than the socket's buffers hold.
    let fake = FakeKeyspace::new(numbered("p/", 4000), 1);
    let (parked, reached, _release) = Parked::new(&fake, |r, n| {
        r.prefix == "p/" && r.delimiter.is_none() && r.max_keys.is_none() && n >= 3900
    });
    let cache = Arc::new(Cache::new(parked, Arc::new(Epoch)));
    let (signal, signals) = mpsc::unbounded_channel();
    let server = serve(
        listener,
        cache,
        config(),
        euid(),
        signal_stream(signals),
        || {},
    );
    let client = async {
        let mut stream = UnixStream::connect(&path).await.unwrap();
        stream
            .write_all(b"{\"op\":\"query\",\"id\":\"q1\",\"glob\":\"p/**\"}\n")
            .await
            .unwrap();
        while reached.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        signal.send(()).unwrap();
        (stream, signal)
    };
    let (end, _held) = tokio::join!(server, client);
    check!(end == ServerEnd::BoundExpired { open: 1 });
}

// ---------------------------------------------------------------------
// The socket path
// ---------------------------------------------------------------------

#[tokio::test]
async fn a_second_daemon_on_a_locked_path_is_refused_and_leaves_the_socket() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let (_lock, _listener, bound) = take_socket(&path, euid()).unwrap();
    let err = format!("{:#}", take_socket(&path, euid()).unwrap_err());
    check!(err.contains("another daemon holds"));
    check!(err.contains(&*format!("{}.lock", path.display())));
    let meta = std::fs::symlink_metadata(&path).unwrap();
    check!(
        BoundSocket {
            dev: meta.dev(),
            ino: meta.ino()
        } == bound
    );
}

#[tokio::test]
async fn a_live_socket_without_the_lock_is_refused() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let _live = UnixListener::bind(&path).unwrap();
    let err = take_socket(&path, euid()).unwrap_err();
    check!(format!("{err:#}").contains("already listening"));
    check!(path.exists());
}

#[tokio::test]
async fn a_stale_socket_is_replaced_with_mode_0600() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let (_lock, _listener, bound) = take_socket(&path, euid()).unwrap();
    let meta = std::fs::symlink_metadata(&path).unwrap();
    check!(
        BoundSocket {
            dev: meta.dev(),
            ino: meta.ino()
        } == bound
    );
    check!(meta.permissions().mode() & 0o777 == 0o600);
    check!(meta.file_type().is_socket());
}

#[tokio::test]
async fn a_regular_file_at_the_path_is_refused_and_left() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    std::fs::write(&path, "keep").unwrap();
    let err = take_socket(&path, euid()).unwrap_err();
    check!(format!("{err:#}").contains("not a socket"));
    check!(std::fs::read_to_string(&path).unwrap() == "keep");
}

#[tokio::test]
async fn the_exit_unlink_leaves_a_path_that_names_another_file() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let (_lock, _listener, bound) = take_socket(&path, euid()).unwrap();
    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, "other").unwrap();
    unlink_if_ours(&path, bound);
    check!(std::fs::read_to_string(&path).unwrap() == "other");
}

#[test]
fn a_symlinked_lock_path_is_refused() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let target = dir.path().join("elsewhere");
    std::fs::write(&target, "").unwrap();
    std::os::unix::fs::symlink(&target, dir.path().join("s.lock")).unwrap();
    let err = lock_socket_path(&path, euid()).unwrap_err();
    check!(format!("{err:#}").contains("s.lock"));
}

#[test]
fn a_lock_file_owned_by_another_uid_is_refused() {
    let dir = assert_fs::TempDir::new().unwrap();
    let path = dir.path().join("s");
    let err = lock_socket_path(&path, euid() + 1).unwrap_err();
    check!(format!("{err:#}").contains("s.lock"));
    check!(format!("{err:#}").contains("owned by"));
}
