//! Session: lifecycle around a single user's iterative glob queries.
//!
//! A [`Session`] owns the cache and engine for one logical bucket/region/
//! endpoint context. Each call to [`Session::query`] returns a
//! [`QueryHandle`] streaming [`QueryEvent`]s — match batches followed by a
//! terminal status. Repeated queries share the cache, so refinements that
//! fall under previously-completed scans are served from memory.
//!
//! `#![allow(dead_code)]` here matches the sibling `cache` and
//! `cached_engine` modules: this is a bin crate, so until `main.rs` wires
//! the session into a runnable subcommand, the type surface is exercised
//! only by tests and shows up as dead in the binary target.

#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::Result;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

use crate::cache::Cache;
use crate::cached_engine::{CachedEngine, SharedCache};
use crate::glob_matcher::{Engine, PrefixResult, S3GlobMatcher};

pub(crate) struct Session<E: Engine + Clone, C: Cache + Send + 'static> {
    delimiter: char,
    cross_delim: bool,
    cache: Arc<Mutex<C>>,
    engine: E,
    history: Vec<QueryRecord>,
    cancel: Option<CancellationToken>,
}

pub(crate) struct QueryHandle {
    pub rx: UnboundedReceiver<QueryEvent>,
    pub cancel: CancellationToken,
}

#[derive(Debug)]
pub(crate) enum QueryEvent {
    Status(QueryStatus),
    Match(Vec<PrefixResult>),
}

#[derive(Debug, Clone)]
pub(crate) enum QueryStatus {
    /// Emitted once at the start of a query. `cache_hit` is true when the
    /// literal-prefix coverage check found a `Complete` entry and the
    /// query is served entirely from cache.
    Started { cache_hit: bool },
    Completed,
    Cancelled,
    Error(String),
}

#[derive(Debug, Clone)]
pub(crate) struct QueryRecord {
    pub pattern: String,
    pub literal_prefix: String,
    pub timestamp: Instant,
}

impl<E: Engine + Clone, C: Cache + Send + 'static> Session<E, C> {
    pub fn new(delimiter: char, cross_delim: bool, cache: Arc<Mutex<C>>, engine: E) -> Self {
        Self {
            delimiter,
            cross_delim,
            cache,
            engine,
            history: Vec::new(),
            cancel: None,
        }
    }

    pub fn history(&self) -> &[QueryRecord] {
        &self.history
    }

    pub async fn query(&mut self, pattern: impl Into<String>) -> Result<QueryHandle> {
        if let Some(prior) = self.cancel.take() {
            prior.cancel();
        }
        let cancel = CancellationToken::new();
        self.cancel = Some(cancel.clone());

        let pattern = pattern.into();
        let matcher =
            S3GlobMatcher::parse(pattern.clone(), &self.delimiter.to_string(), self.cross_delim)?;
        let literal_prefix = matcher.literal_prefix().to_owned();

        self.history.push(QueryRecord {
            pattern: pattern.clone(),
            literal_prefix: literal_prefix.clone(),
            timestamp: Instant::now(),
        });

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<QueryEvent>();

        let covered = self.cache.lock().unwrap().is_covered(&literal_prefix);
        if covered {
            send_status(&tx, QueryStatus::Started { cache_hit: true });
            stream_cache_matches(self.shared_cache(), matcher.regex(), &tx);
            send_status(&tx, QueryStatus::Completed);
            return Ok(QueryHandle { rx, cancel });
        }

        send_status(&tx, QueryStatus::Started { cache_hit: false });

        let matcher = matcher.with_cancel(cancel.clone());
        let cached_engine =
            CachedEngine::new(self.engine.clone(), self.shared_cache()).with_cancel(cancel.clone());
        let scan_cancel = cancel.clone();
        tokio::spawn(async move {
            run_scan(matcher, cached_engine, tx, scan_cancel).await;
        });
        Ok(QueryHandle { rx, cancel })
    }

    fn shared_cache(&self) -> SharedCache {
        let cache: Arc<Mutex<dyn Cache + Send>> = self.cache.clone();
        cache
    }
}

fn send_status(tx: &UnboundedSender<QueryEvent>, status: QueryStatus) {
    let _ = tx.send(QueryEvent::Status(status));
}

fn stream_cache_matches(
    cache: SharedCache,
    regex: &regex::Regex,
    tx: &UnboundedSender<QueryEvent>,
) {
    let batch: Vec<PrefixResult> = cache.lock().unwrap().matching(regex).collect();
    if !batch.is_empty() {
        let _ = tx.send(QueryEvent::Match(batch));
    }
}

/// Drive the matcher to completion and forward its match batches to the
/// session's output channel. Terminal status is `Cancelled` if `cancel`
/// fired during the scan, `Error` if the matcher surfaces an engine
/// failure (synchronous from `get_objects` or mid-stream from a spawned
/// listing task), and `Completed` on natural drain.
async fn run_scan<E: Engine + Clone>(
    matcher: S3GlobMatcher,
    cached_engine: CachedEngine<E>,
    tx: UnboundedSender<QueryEvent>,
    cancel: CancellationToken,
) {
    let list = match matcher.get_objects(cached_engine).await {
        Ok(list) => list,
        Err(e) => {
            let status = if cancel.is_cancelled() {
                QueryStatus::Cancelled
            } else {
                QueryStatus::Error(format!("{e:#}"))
            };
            let _ = tx.send(QueryEvent::Status(status));
            return;
        }
    };
    let mut inner_rx = list.rx;
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                let _ = tx.send(QueryEvent::Status(QueryStatus::Cancelled));
                return;
            }
            batch = inner_rx.recv() => {
                let Some(batch) = batch else { break };
                match batch {
                    Ok(batch) => {
                        if tx.send(QueryEvent::Match(batch)).is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(QueryEvent::Status(
                            QueryStatus::Error(format!("{e:#}")),
                        ));
                        // Stop the rest of the matcher's spawned fan-out
                        // so it doesn't keep emitting against a channel
                        // we've already terminated.
                        cancel.cancel();
                        return;
                    }
                }
            }
        }
    }
    let _ = tx.send(QueryEvent::Status(terminal_status(&cancel)));
}

fn terminal_status(cancel: &CancellationToken) -> QueryStatus {
    if cancel.is_cancelled() {
        QueryStatus::Cancelled
    } else {
        QueryStatus::Completed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeSet;

    use crate::cache::InMemoryCache;
    use crate::glob_matcher::{MockS3Engine, PrefixResult};
    use crate::setup_logging;

    fn cache() -> Arc<Mutex<InMemoryCache>> {
        Arc::new(Mutex::new(InMemoryCache::new()))
    }

    fn engine(paths: &[&str]) -> MockS3Engine {
        MockS3Engine::new(paths.iter().map(|s| (*s).to_owned()).collect())
    }

    fn call_count(engine: &MockS3Engine) -> usize {
        engine.calls.lock().unwrap().len()
    }

    async fn drain(handle: QueryHandle) -> Vec<String> {
        let mut keys = Vec::new();
        let mut rx = handle.rx;
        while let Some(event) = rx.recv().await {
            if let QueryEvent::Match(batch) = event {
                for item in batch {
                    if let PrefixResult::Object(obj) = item {
                        keys.push(obj.key);
                    }
                }
            }
        }
        keys
    }

    async fn one_shot_keys(matcher_engine: MockS3Engine, pattern: &str) -> BTreeSet<String> {
        let matcher = S3GlobMatcher::parse(pattern.to_owned(), "/", false).unwrap();
        let list = matcher.get_objects(matcher_engine).await.unwrap();
        let mut rx = list.rx;
        let mut keys = BTreeSet::new();
        while let Some(batch) = rx.recv().await {
            for item in batch.unwrap() {
                if let PrefixResult::Object(obj) = item {
                    keys.insert(obj.key);
                }
            }
        }
        keys
    }

    #[tokio::test]
    async fn empty_cache_matches_one_shot() {
        setup_logging(Some("s3glob=trace"));
        let paths = &[
            "data/2024-01/file.txt",
            "data/2024-02/file.txt",
            "data/2024-03/other.txt",
            "data/skip/file.txt",
            "logs/2024-01/file.txt",
        ];
        let pattern = "data/2024-*/file.txt";

        let expected = one_shot_keys(engine(paths), pattern).await;

        let mut session = Session::new('/', false, cache(), engine(paths));
        let handle = session.query(pattern).await.unwrap();
        let actual: BTreeSet<String> = drain(handle).await.into_iter().collect();

        assert_eq!(actual, expected, "session and one-shot disagree");
    }

    #[tokio::test]
    async fn repeat_query_makes_zero_inner_calls() {
        setup_logging(Some("s3glob=trace"));
        let paths = &[
            "data/2024-01/file.txt",
            "data/2024-02/file.txt",
            "data/2024-03/other.txt",
            "logs/2024-01/file.txt",
        ];
        let pattern = "data/2024-*/file.txt";
        let mock = engine(paths);
        let mut session = Session::new('/', false, cache(), mock.clone());

        let first = session.query(pattern).await.unwrap();
        let first_keys: BTreeSet<String> = drain(first).await.into_iter().collect();
        assert!(!first_keys.is_empty());

        let count_after_first = call_count(&mock);
        assert!(count_after_first > 0, "first query must call inner");

        let second = session.query(pattern).await.unwrap();
        let second_keys: BTreeSet<String> = drain(second).await.into_iter().collect();

        assert_eq!(first_keys, second_keys);
        assert_eq!(
            call_count(&mock),
            count_after_first,
            "second query must be served entirely from cache"
        );
    }

    /// Drain a handle, capturing every status and yielded object key.
    async fn drain_with_status(handle: QueryHandle) -> (Vec<QueryStatus>, Vec<String>) {
        let mut statuses = Vec::new();
        let mut keys = Vec::new();
        let mut rx = handle.rx;
        while let Some(event) = rx.recv().await {
            match event {
                QueryEvent::Status(s) => statuses.push(s),
                QueryEvent::Match(batch) => {
                    for item in batch {
                        if let PrefixResult::Object(obj) = item {
                            keys.push(obj.key);
                        }
                    }
                }
            }
        }
        (statuses, keys)
    }

    fn last_status(statuses: &[QueryStatus]) -> &QueryStatus {
        statuses
            .last()
            .expect("queries always emit at least one status")
    }

    #[tokio::test]
    async fn second_query_cancels_first() {
        use crate::cache::{PartialReason, ScanState};
        setup_logging(Some("s3glob=trace"));

        let paths = &[
            "alpha-1/file.txt",
            "alpha-2/file.txt",
            "beta-1/file.txt",
            "beta-2/file.txt",
        ];
        // Delay long enough that A's scan is reliably mid-sleep when B fires.
        let mock = engine(paths).with_call_delay(std::time::Duration::from_millis(300));
        let cache = cache();
        let mut session = Session::new('/', false, cache.clone(), mock.clone());

        // Pre-populate a Complete entry that the later cancellation must
        // not downgrade. `existing/` is unrelated to A's `alpha-` scan.
        cache
            .lock()
            .unwrap()
            .record_scanned("existing/", ScanState::Complete);

        let a = session.query("alpha-*/file.txt").await.unwrap();
        let a_rx = a.rx;

        // Let A's spawned task enter the engine sleep before B fires.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let cancel_fired_at = std::time::Instant::now();
        let b = session.query("beta-*/file.txt").await.unwrap();

        // A's handle must surface Cancelled promptly after B's launch.
        let a_drain = tokio::spawn(async move {
            let (statuses, keys) =
                drain_with_status(QueryHandle { rx: a_rx, cancel: CancellationToken::new() }).await;
            (statuses, keys, cancel_fired_at.elapsed())
        });

        let (b_statuses, b_keys) = drain_with_status(b).await;
        let (a_statuses, _a_keys, a_elapsed) = a_drain.await.unwrap();

        assert!(
            matches!(last_status(&a_statuses), QueryStatus::Cancelled),
            "A must emit Cancelled, got statuses: {a_statuses:?}",
        );
        assert!(
            a_elapsed < std::time::Duration::from_millis(500),
            "A's Cancelled must arrive promptly; elapsed since B launch: {a_elapsed:?}",
        );

        // B must complete normally and surface beta-* matches.
        assert!(
            matches!(last_status(&b_statuses), QueryStatus::Completed),
            "B must emit Completed, got statuses: {b_statuses:?}",
        );
        let b_set: BTreeSet<String> = b_keys.into_iter().collect();
        let expected_b: BTreeSet<String> = ["beta-1/file.txt", "beta-2/file.txt"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(b_set, expected_b);

        // Cache state assertions.
        {
            let c = cache.lock().unwrap();
            assert!(
                matches!(c.scan_state("existing/"), Some(ScanState::Complete)),
                "pre-existing Complete entry must not be downgraded by A's cancel",
            );
            match c.scan_state("alpha-") {
                Some(ScanState::Partial { reason, .. }) => assert_eq!(
                    *reason,
                    PartialReason::Cancelled,
                    "cancelled prefix must record reason=Cancelled",
                ),
                other => panic!(
                    "expected Partial-Cancelled for alpha-, got {other:?}",
                ),
            }
            assert!(
                !c.is_covered("alpha-"),
                "Partial-Cancelled must NOT subsume children",
            );
        }

        // Re-querying A's pattern must resume the scan (not cache-hit).
        let calls_before_requery = call_count(&mock);
        let again = session.query("alpha-*/file.txt").await.unwrap();
        let (again_statuses, again_keys) = drain_with_status(again).await;
        assert!(matches!(last_status(&again_statuses), QueryStatus::Completed));
        let again_set: BTreeSet<String> = again_keys.into_iter().collect();
        let expected_a: BTreeSet<String> = ["alpha-1/file.txt", "alpha-2/file.txt"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(again_set, expected_a);
        assert!(
            call_count(&mock) > calls_before_requery,
            "re-query of cancelled pattern must re-scan, not serve from cache",
        );
        let post_state = cache.lock().unwrap().scan_state("alpha-").cloned();
        assert!(
            matches!(post_state, Some(ScanState::Complete)),
            "re-query must upgrade alpha- to Complete, got {post_state:?}",
        );
    }

    #[tokio::test]
    async fn disjoint_prefix_only_scans_new_prefix() {
        setup_logging(Some("s3glob=trace"));
        let paths = &[
            "data/2024-01/file.txt",
            "data/2024-02/file.txt",
            "logs/2024-01/file.txt",
            "logs/2024-02/file.txt",
            "logs/2024-03/file.txt",
        ];
        let mock = engine(paths);
        let mut session = Session::new('/', false, cache(), mock.clone());

        let _ = drain(session.query("data/2024-*/file.txt").await.unwrap()).await;
        let calls_after_first: Vec<(String, String)> = mock.calls.lock().unwrap().clone();
        assert!(!calls_after_first.is_empty());
        assert!(
            calls_after_first.iter().all(|(p, _)| p.starts_with("data/")),
            "first query should only touch data/* prefixes, got {calls_after_first:?}",
        );

        let second_keys: BTreeSet<String> =
            drain(session.query("logs/2024-*/file.txt").await.unwrap())
                .await
                .into_iter()
                .collect();
        let expected: BTreeSet<String> = [
            "logs/2024-01/file.txt",
            "logs/2024-02/file.txt",
            "logs/2024-03/file.txt",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        assert_eq!(second_keys, expected);

        let calls_after_second: Vec<(String, String)> = mock.calls.lock().unwrap().clone();
        let new_calls = &calls_after_second[calls_after_first.len()..];
        assert!(
            !new_calls.is_empty(),
            "second query must scan the new logs/ prefix"
        );
        assert!(
            new_calls.iter().all(|(p, _)| p.starts_with("logs/")),
            "second query must only scan uncovered prefixes, got {new_calls:?}",
        );
    }

    #[tokio::test]
    async fn engine_error_surfaces_as_error_status() {
        setup_logging(Some("s3glob=trace"));
        let mock = engine(&["data/2024-01/file.txt"]).with_fail_scan("boom");
        let mut session = Session::new('/', false, cache(), mock);

        let handle = session.query("data/2024-*/file.txt").await.unwrap();
        let (statuses, keys) = drain_with_status(handle).await;

        assert!(keys.is_empty(), "errored query must not yield matches");
        match last_status(&statuses) {
            QueryStatus::Error(msg) => assert!(
                msg.contains("boom"),
                "engine error message must round-trip; got {msg:?}",
            ),
            other => panic!("expected QueryStatus::Error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn mid_stream_engine_error_surfaces_as_error_status() {
        setup_logging(Some("s3glob=trace"));
        // `{a,b,c}/**` routes through `get_all_children` with multiple
        // settled prefixes, exercising the spawned-task fan-out the
        // silent-error bug used to live in. The mock fails mid-stream
        // after the first prefix has streamed matches.
        let mock = engine(&[
            "a/x/file.txt",
            "b/x/file.txt",
            "c/x/file.txt",
        ])
        .with_fail_stream_after(1, "transient list failure");
        let mut session = Session::new('/', false, cache(), mock);

        let handle = session.query("{a,b,c}/**/file.txt").await.unwrap();
        let (statuses, _keys) = drain_with_status(handle).await;

        match last_status(&statuses) {
            QueryStatus::Error(msg) => assert!(
                msg.contains("transient list failure"),
                "mid-stream engine error must round-trip; got {msg:?}",
            ),
            other => panic!("expected QueryStatus::Error, got {other:?}"),
        }
    }
}
