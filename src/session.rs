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
        }
    }

    pub fn history(&self) -> &[QueryRecord] {
        &self.history
    }

    pub async fn query(&mut self, pattern: impl Into<String>) -> Result<QueryHandle> {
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
        let cancel = CancellationToken::new();

        let covered = self.cache.lock().unwrap().is_covered(&literal_prefix);
        if covered {
            send_status(&tx, QueryStatus::Started { cache_hit: true });
            stream_cache_matches(self.shared_cache(), matcher.regex(), &tx);
            send_status(&tx, QueryStatus::Completed);
            return Ok(QueryHandle { rx, cancel });
        }

        send_status(&tx, QueryStatus::Started { cache_hit: false });

        let cached_engine = CachedEngine::new(self.engine.clone(), self.shared_cache());
        let list = matcher.get_objects(cached_engine).await?;
        forward_matches(list.rx, tx).await;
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

/// Forward inner-engine match batches to the session's output channel and
/// emit a terminal `Completed` status once the inner channel drains.
async fn forward_matches(
    mut inner_rx: UnboundedReceiver<Vec<PrefixResult>>,
    tx: UnboundedSender<QueryEvent>,
) {
    while let Some(batch) = inner_rx.recv().await {
        if tx.send(QueryEvent::Match(batch)).is_err() {
            break;
        }
    }
    let _ = tx.send(QueryEvent::Status(QueryStatus::Completed));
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
            for item in batch {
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
}
