//! [`Engine`] wrapper that consults / updates an [`InMemoryCache`].
//!
//! Sits between [`crate::glob_matcher::S3GlobMatcher`] and a real
//! [`crate::glob_matcher::S3Engine`]:
//!
//! - On `scan_prefixes` / `probe_prefix` the wrapper short-circuits a
//!   cache-covered prefix with a synthesized [`ScanResult`], resumes from a
//!   stored continuation token when the prior scan ended `Partial`, and
//!   records a fresh [`ScanState`] after every inner call.
//! - On `get_exact` / `get_all_children` the wrapper first emits the
//!   matching cached objects to the caller's channel, then forwards the
//!   inner engine's streamed batches while mirroring each emitted object
//!   back into the cache. These paths see a **regex-filtered** stream —
//!   non-matching keys are never observed — so they do **not** record any
//!   `ScanState`. Coverage marking is the responsibility of `scan_prefixes`,
//!   which produces an exhaustive (non-filtered) listing.
//!
//! The cache state recorded for `scan_prefixes` / `probe_prefix` is
//! `Complete` on a non-truncated inner call, `Partial { continuation, reason }`
//! on a truncated one, and left untouched on error so a failure never
//! asserts coverage. See `tasks/daemon/REQUIREMENTS.md` "Cache invariants".

#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use anyhow::Result;
use std::collections::BTreeSet;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

use crate::cache::{Cache, ObjectMeta, PartialReason, ScanState};
use crate::glob_matcher::engine::ScanResult;
use crate::glob_matcher::{Engine, LiveStatus, PrefixResult, PrefixSearchResult, race_cancel};

/// Shared handle to a `Cache` behind a `Mutex`.
///
/// `dyn Cache + Send` (rather than a generic `C: Cache`) keeps the test
/// setup straight — a single concrete `Arc<Mutex<...>>` can be cloned into
/// the wrapper and held by tests for inspection without juggling generic
/// parameters.
pub(crate) type SharedCache = Arc<Mutex<dyn Cache + Send>>;

pub(crate) struct CachedEngine<E: Engine> {
    inner: E,
    cache: SharedCache,
    cancel: Option<CancellationToken>,
}

impl<E: Engine + Clone> Clone for CachedEngine<E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cache: self.cache.clone(),
            cancel: self.cancel.clone(),
        }
    }
}

impl<E: Engine> CachedEngine<E> {
    pub fn new(inner: E, cache: SharedCache) -> Self {
        Self {
            inner,
            cache,
            cancel: None,
        }
    }

    /// Attach a cancellation token. A fired token before / mid-scan
    /// causes any partial recording for the scanned prefix to land as
    /// `Partial { continuation: None, reason: Cancelled }` rather than
    /// `Complete`. Existing `Complete` entries are not downgraded.
    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = Some(cancel);
        self
    }

    /// Synthesize a `ScanResult` for a `Complete`-covered prefix using
    /// cached objects whose keys are byte-prefixed by `prefix` and pass
    /// `include`. When `with_prefixes` is true, also merges recorded
    /// common-prefixes under `prefix`.
    fn synthesize(
        &self,
        prefix: &str,
        with_prefixes: bool,
        include: impl Fn(&str) -> bool,
    ) -> ScanResult {
        let pattern = format!("^{}", regex::escape(prefix));
        let regex = regex::Regex::new(&pattern).expect("escaped literal is a valid regex");
        let cache = self.cache.lock().unwrap();
        let prefixes = if with_prefixes {
            cache.common_prefixes_under(prefix)
        } else {
            Vec::new()
        };
        let objects = cache
            .matching(&regex)
            .filter_map(|r| match r {
                PrefixResult::Object(obj) if include(&obj.key) => {
                    Some(ObjectMeta::to_aws_object(&obj))
                }
                _ => None,
            })
            .collect();
        ScanResult {
            prefixes,
            objects,
            truncated: false,
            continuation: None,
        }
    }

    /// Cached `scan_prefixes` result: common-prefixes plus only the
    /// direct-child objects (keys that contain no further `delimiter`).
    fn synthesize_scan(&self, prefix: &str, delimiter: &str) -> ScanResult {
        let delim = delimiter.to_owned();
        let plen = prefix.len();
        self.synthesize(prefix, true, move |key| !key[plen..].contains(&delim))
    }

    /// Cached `probe_prefix` result: delimiter-less, every descendant
    /// key is fair game.
    fn synthesize_probe(&self, prefix: &str) -> ScanResult {
        self.synthesize(prefix, false, |_| true)
    }

    fn record_state(&self, prefix: &str, state: ScanState) {
        self.cache.lock().unwrap().record_scanned(prefix, state);
    }

    fn observe_objects(&self, objects: &[aws_sdk_s3::types::Object]) {
        let mut cache = self.cache.lock().unwrap();
        for obj in objects {
            if let Some(key) = obj.key.as_ref() {
                cache.insert_object(key.clone(), ObjectMeta::from_aws_object(obj));
            }
        }
    }

    fn observe_common_prefixes(&self, prefixes: &[String]) {
        let mut cache = self.cache.lock().unwrap();
        for p in prefixes {
            cache.insert_common_prefix(p.clone());
        }
    }
}

#[async_trait::async_trait]
impl<E: Engine> Engine for CachedEngine<E> {
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
        continuation: Option<&str>,
    ) -> Result<ScanResult> {
        // Cache-hit fast path: a `Complete` covering entry means the
        // cache contains every key under `prefix`; synthesize the result.
        if continuation.is_none() && self.cache.lock().unwrap().is_covered(prefix) {
            return Ok(self.synthesize_scan(prefix, delimiter));
        }

        // Resume from a stored continuation token if the caller didn't
        // supply one and the prefix is `Partial { continuation: Some, ..}`.
        let resume_token: Option<String> = if continuation.is_some() {
            None
        } else {
            match self.cache.lock().unwrap().scan_state(prefix) {
                Some(ScanState::Partial {
                    continuation: Some(t),
                    ..
                }) => Some(t.clone()),
                _ => None,
            }
        };
        let effective_continuation = continuation.or(resume_token.as_deref());

        let guard = CancelGuard::new(&self.cache, prefix, self.cancel.as_ref());
        let result = self
            .inner
            .scan_prefixes(prefix, delimiter, max_prefixes, effective_continuation)
            .await?;
        guard.disarm();

        // Always record observed objects and common-prefixes, even when
        // the scan was truncated — partial scans capture real data.
        self.observe_objects(&result.objects);
        self.observe_common_prefixes(&result.prefixes);

        let state = if result.truncated {
            ScanState::Partial {
                continuation: result.continuation.clone(),
                reason: PartialReason::PolicyCap,
            }
        } else {
            ScanState::Complete
        };
        self.record_state(prefix, state);

        Ok(result)
    }

    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult> {
        if self.cache.lock().unwrap().is_covered(prefix) {
            return Ok(self.synthesize_probe(prefix));
        }

        let guard = CancelGuard::new(&self.cache, prefix, self.cancel.as_ref());
        let result = self.inner.probe_prefix(prefix, max_keys).await?;
        guard.disarm();
        self.observe_objects(&result.objects);
        // A truncated probe records `continuation: None`. S3 v2
        // continuation tokens are opaque blobs that may or may not be
        // portable across delimiter / non-delimiter listings; a later
        // re-query of this prefix should re-paginate via `scan_prefixes`
        // rather than try to resume a probe with a stored token.
        let state = if result.truncated {
            ScanState::Partial {
                continuation: None,
                reason: PartialReason::PageBudget,
            }
        } else {
            ScanState::Complete
        };
        self.record_state(prefix, state);
        Ok(result)
    }

    async fn check_prefixes<P>(
        &mut self,
        prefixes: P,
        max_parallelism: usize,
    ) -> Result<BTreeSet<String>>
    where
        P: IntoIterator<Item = String> + Send + Sync + 'static,
        P::IntoIter: Send + Sync + 'static,
    {
        // TODO: cache-aware existence check
        self.inner.check_prefixes(prefixes, max_parallelism).await
    }

    async fn get_exact(
        &self,
        presult: PrefixSearchResult,
        delimiter: char,
        status: &LiveStatus,
        matcher: &regex::Regex,
        tx: &UnboundedSender<Result<Vec<PrefixResult>>>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()> {
        emit_cached_matches(&self.cache, matcher, tx);
        forward_inner_stream(
            self.cache.clone(),
            tx.clone(),
            cancel.clone(),
            |internal_tx| async move {
                self.inner
                    .get_exact(presult, delimiter, status, matcher, &internal_tx, permit, cancel)
                    .await
            },
        )
        .await
    }

    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<regex::Regex>,
        status: &LiveStatus,
        tx: &UnboundedSender<Result<Vec<PrefixResult>>>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()> {
        emit_cached_matches(&self.cache, &matcher, tx);
        let inner_matcher = matcher.clone();
        forward_inner_stream(
            self.cache.clone(),
            tx.clone(),
            cancel.clone(),
            |internal_tx| async move {
                self.inner
                    .get_all_children(presult, inner_matcher, status, &internal_tx, permit, cancel)
                    .await
            },
        )
        .await
    }
}

/// Drop-time recorder of `Partial { reason: Cancelled }` for a prefix
/// whose scan was abandoned mid-flight.
///
/// Held across the awaited inner engine call. When the surrounding
/// future is dropped before [`disarm`](Self::disarm) is called and the
/// cancel token is fired, the Drop impl writes the Partial-Cancelled
/// state into the cache. Other early-return paths (e.g. an inner engine
/// error with no cancellation) leave the cache untouched, preserving
/// the existing "errors don't pollute scan_state" invariant.
struct CancelGuard<'a> {
    cache: &'a SharedCache,
    prefix: &'a str,
    cancel: Option<CancellationToken>,
    armed: bool,
}

impl<'a> CancelGuard<'a> {
    fn new(cache: &'a SharedCache, prefix: &'a str, cancel: Option<&CancellationToken>) -> Self {
        Self {
            cache,
            prefix,
            cancel: cancel.cloned(),
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let cancelled = self.cancel.as_ref().is_some_and(|t| t.is_cancelled());
        if !cancelled {
            return;
        }
        self.cache.lock().unwrap().record_scanned(
            self.prefix,
            ScanState::Partial {
                continuation: None,
                reason: PartialReason::Cancelled,
            },
        );
    }
}

/// Send cached matches into the caller's channel as a single batch.
///
/// Errors on the channel are ignored — the receiver dropped, the caller
/// already abandoned this query, and the inner engine will discover the
/// same condition on its own sends.
fn emit_cached_matches(
    cache: &SharedCache,
    matcher: &regex::Regex,
    tx: &UnboundedSender<Result<Vec<PrefixResult>>>,
) {
    let batch: Vec<PrefixResult> = cache.lock().unwrap().matching(matcher).collect();
    if !batch.is_empty() {
        let _ = tx.send(Ok(batch));
    }
}

/// Run `start_inner` against a private channel, drain that channel while
/// mirroring observed objects back into the cache, and forward batches
/// to `caller_tx`.
///
/// This path sees a **regex-filtered** stream: the inner engine has
/// already discarded non-matching keys. Recording coverage here would
/// falsify the cache invariant that `Complete` means every key under
/// the prefix is in the cache. So this function never calls
/// `record_scanned` — coverage marking is the job of `scan_prefixes`.
/// Observed objects are still cached because the observations are real.
///
/// Mid-stream `Err` items from the inner engine are forwarded once
/// and terminate the forwarding loop. Subsequent items (if any
/// remain queued before sibling spawned tasks exit) are discarded so
/// the consumer sees a single error per scan; the matcher's cancel
/// token, fired by the consumer, is what races the rest of the
/// fan-out to a stop.
async fn forward_inner_stream<F, Fut>(
    cache: SharedCache,
    caller_tx: UnboundedSender<Result<Vec<PrefixResult>>>,
    cancel: Option<CancellationToken>,
    start_inner: F,
) -> Result<()>
where
    F: FnOnce(UnboundedSender<Result<Vec<PrefixResult>>>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let (internal_tx, mut internal_rx) =
        tokio::sync::mpsc::unbounded_channel::<Result<Vec<PrefixResult>>>();
    start_inner(internal_tx).await?;

    loop {
        let Some(maybe_batch) = race_cancel(cancel.as_ref(), internal_rx.recv()).await else {
            // Cancelled mid-stream. No state to record either way.
            return Ok(());
        };
        let Some(item) = maybe_batch else { break };
        match item {
            Ok(batch) => {
                {
                    let mut cache = cache.lock().unwrap();
                    for entry in &batch {
                        if let PrefixResult::Object(obj) = entry {
                            cache.insert_object(obj.key.clone(), ObjectMeta::from_s3_object(obj));
                        }
                    }
                }
                let _ = caller_tx.send(Ok(batch));
            }
            Err(e) => {
                let _ = caller_tx.send(Err(e));
                return Ok(());
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::cache::{CacheStats, InMemoryCache};
    use crate::glob_matcher::MockS3Engine;
    use crate::setup_logging;

    fn cache_handle() -> SharedCache {
        Arc::new(Mutex::new(InMemoryCache::new()))
    }

    fn engine_with(paths: &[&str]) -> MockS3Engine {
        MockS3Engine::new(paths.iter().map(|s| (*s).to_owned()).collect())
    }

    fn stats(cache: &SharedCache) -> CacheStats {
        cache.lock().unwrap().stats()
    }

    fn call_count(engine: &MockS3Engine) -> usize {
        engine.calls.lock().unwrap().len()
    }

    fn scan_tokens(engine: &MockS3Engine) -> Vec<Option<String>> {
        engine.scan_tokens.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn find_prefixes_twice_hits_inner_only_once() {
        use crate::glob_matcher::S3GlobMatcher;
        setup_logging(Some("s3glob=trace"));

        let inner =
            engine_with(&["src/foo/baz", "src/bar/baz", "src/qux/baz", "src/foo/other"]);
        let cache = cache_handle();
        let engine = CachedEngine::new(inner.clone(), cache.clone());

        let mut matcher = S3GlobMatcher::parse("src/*/baz".to_owned(), "/", false).unwrap();
        matcher.set_min_prefixes(0);

        let first = matcher.find_prefixes(engine.clone()).await.unwrap();
        let count_after_first = call_count(&inner);
        assert!(count_after_first > 0, "first run must call inner");

        let second = matcher.find_prefixes(engine.clone()).await.unwrap();
        assert_eq!(
            call_count(&inner),
            count_after_first,
            "second pass must be served entirely from cache"
        );

        // Same prefixes both times.
        let first_set: BTreeSet<String> = first.prefixes.into_iter().collect();
        let second_set: BTreeSet<String> = second.prefixes.into_iter().collect();
        assert_eq!(first_set, second_set);
    }

    #[tokio::test]
    async fn cache_hit_skips_inner_engine() {
        setup_logging(Some("s3glob=trace"));
        let inner = engine_with(&["foo/a/x", "foo/b/x", "foo/c"]);
        let cache = cache_handle();
        let mut engine = CachedEngine::new(inner.clone(), cache.clone());

        let first = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();
        let count_after_first = call_count(&inner);
        assert!(!first.truncated);
        assert_eq!(count_after_first, 1);

        let second = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();
        assert_eq!(
            call_count(&inner),
            count_after_first,
            "second call must come from cache"
        );

        // Same set of common prefixes and objects on both passes.
        let first_prefixes: BTreeSet<String> = first.prefixes.into_iter().collect();
        let second_prefixes: BTreeSet<String> = second.prefixes.into_iter().collect();
        assert_eq!(first_prefixes, second_prefixes);
    }

    #[tokio::test]
    async fn non_truncated_records_complete() {
        setup_logging(Some("s3glob=trace"));
        let inner = engine_with(&["foo/a", "foo/b"]);
        let cache = cache_handle();
        let mut engine = CachedEngine::new(inner, cache.clone());

        let result = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();
        assert!(!result.truncated);
        let cache_ref = cache.lock().unwrap();
        assert!(matches!(
            cache_ref.scan_state("foo/"),
            Some(ScanState::Complete)
        ));
        assert!(cache_ref.is_covered("foo/"));
        assert!(cache_ref.is_covered("foo/sub/x"));
    }

    #[tokio::test]
    async fn forced_truncation_records_partial_with_continuation() {
        setup_logging(Some("s3glob=trace"));
        let inner = engine_with(&["foo/a/x", "foo/b/x"])
            .with_forced_truncation(["foo/"]);
        let cache = cache_handle();
        let mut engine = CachedEngine::new(inner, cache.clone());

        let result = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();
        assert!(result.truncated);
        assert!(result.continuation.is_some());

        let cache_ref = cache.lock().unwrap();
        match cache_ref.scan_state("foo/") {
            Some(ScanState::Partial { continuation, .. }) => {
                assert!(continuation.is_some(), "continuation token should be saved");
            }
            other => panic!("expected Partial state, got {other:?}"),
        }
        assert!(!cache_ref.is_covered("foo/"));
    }

    #[tokio::test]
    async fn truncated_with_objects_keeps_them_queryable() {
        setup_logging(Some("s3glob=trace"));
        // max_prefixes truncation path: scan returns truncated=true with
        // prefixes truncated to 1, but objects from the inner scan are
        // preserved (the mock observed `foo/c` and `foo/d` before the
        // max-prefix cap fired).
        let inner = engine_with(&["foo/a/x", "foo/b/x", "foo/c", "foo/d"]);
        let cache = cache_handle();
        let mut engine = CachedEngine::new(inner, cache.clone());

        let result = engine
            .scan_prefixes("foo/", "/", Some(1), None)
            .await
            .unwrap();
        assert!(result.truncated);
        assert!(stats(&cache).objects > 0, "objects must persist in cache");

        // And they survive the Partial scan_state.
        assert!(matches!(
            cache.lock().unwrap().scan_state("foo/"),
            Some(ScanState::Partial { .. })
        ));
    }

    #[tokio::test]
    async fn resume_passes_saved_continuation() {
        setup_logging(Some("s3glob=trace"));
        let inner = engine_with(&["foo/a/x", "foo/b/x"])
            .with_forced_truncation(["foo/"]);
        let cache = cache_handle();
        let mut engine = CachedEngine::new(inner.clone(), cache.clone());

        let first = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();
        let saved_token = first.continuation.clone().expect("synthesized token");

        // Second call: cache still has Partial { continuation: Some(_) }.
        // CachedEngine should resume by passing that token to inner.
        let _ = engine.scan_prefixes("foo/", "/", None, None).await.unwrap();

        let tokens = scan_tokens(&inner);
        assert_eq!(tokens.len(), 2, "inner should be called twice");
        assert_eq!(tokens[0], None, "first call starts fresh");
        assert_eq!(
            tokens[1],
            Some(saved_token),
            "second call resumes with saved continuation"
        );
    }

    /// Drive `CachedEngine::get_all_children` directly with a hand-built
    /// `PrefixSearchResult` and drain the result channel.
    async fn drive_get_all_children<E: Engine>(
        engine: &CachedEngine<E>,
        prefix: &str,
        pattern: &str,
    ) -> Vec<String> {
        let presult = PrefixSearchResult {
            prefixes: vec![prefix.to_owned()],
            objects: Vec::new(),
            max_candidate_prefixes: 1,
        };
        let status = LiveStatus {
            total_objects: Arc::new(AtomicUsize::new(0)),
            seen_prefixes: Arc::new(AtomicUsize::new(0)),
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Result<Vec<PrefixResult>>>();
        let permit = Arc::new(Semaphore::new(1));
        let matcher = Arc::new(regex::Regex::new(pattern).unwrap());
        engine
            .get_all_children(presult, matcher, &status, &tx, permit, None)
            .await
            .unwrap();
        drop(tx);
        let mut out = Vec::new();
        while let Some(batch) = rx.recv().await {
            for item in batch.unwrap() {
                if let PrefixResult::Object(obj) = item {
                    out.push(obj.key);
                }
            }
        }
        out
    }

    /// Regression: `get_all_children` produces a regex-filtered stream;
    /// recording `Complete` for the touched prefixes would falsify the
    /// cache invariant that `Complete` means "every key under prefix is
    /// in the cache" — a subsequent query with a different regex would
    /// then synthesize from a regex-filtered subset and return wrong
    /// results. Coverage marking is `scan_prefixes`'s job.
    #[tokio::test]
    async fn get_all_children_does_not_record_complete() {
        setup_logging(Some("s3glob=trace"));
        let inner = engine_with(&["foo/a.txt", "foo/b.json", "foo/c.txt"]);
        let cache = cache_handle();
        let engine = CachedEngine::new(inner, cache.clone());

        let matched = drive_get_all_children(&engine, "foo/", r"\.txt$").await;
        assert_eq!(
            matched.iter().filter(|k| k.ends_with(".txt")).count(),
            2,
            "regex-filtered stream returned the expected keys"
        );

        let cache_ref = cache.lock().unwrap();
        assert!(
            cache_ref.scan_state("foo/").is_none(),
            "get_all_children must NOT record scan_state for the touched prefix"
        );
        assert!(
            !cache_ref.is_covered("foo/"),
            "is_covered must be false after a regex-filtered stream"
        );
    }

    /// Regression: a truncated `probe_prefix` must record
    /// `Partial { continuation: None }`. S3 v2 continuation tokens are
    /// opaque blobs that may not be portable across delimiter / non-
    /// delimiter listings; a future re-query should re-paginate via
    /// `scan_prefixes` rather than try to resume the probe.
    #[tokio::test]
    async fn truncated_probe_does_not_store_continuation() {
        setup_logging(Some("s3glob=trace"));
        // 3 paths under foo/, max_keys=1 forces truncation.
        struct ProbeEngine;
        #[async_trait::async_trait]
        impl Engine for ProbeEngine {
            async fn scan_prefixes(
                &mut self,
                _: &str,
                _: &str,
                _: Option<usize>,
                _: Option<&str>,
            ) -> Result<ScanResult> {
                unimplemented!()
            }
            async fn probe_prefix(&mut self, prefix: &str, _: i32) -> Result<ScanResult> {
                Ok(ScanResult {
                    prefixes: Vec::new(),
                    objects: vec![
                        aws_sdk_s3::types::Object::builder()
                            .key(format!("{prefix}a"))
                            .build(),
                    ],
                    truncated: true,
                    continuation: Some("inner-token-do-not-store".to_owned()),
                })
            }
            async fn check_prefixes<P>(&mut self, _: P, _: usize) -> Result<BTreeSet<String>>
            where
                P: IntoIterator<Item = String> + Send + Sync + 'static,
                P::IntoIter: Send + Sync + 'static,
            {
                unimplemented!()
            }
            async fn get_exact(
                &self,
                _: PrefixSearchResult,
                _: char,
                _: &LiveStatus,
                _: &regex::Regex,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                unimplemented!()
            }
            async fn get_all_children(
                &self,
                _: PrefixSearchResult,
                _: Arc<regex::Regex>,
                _: &LiveStatus,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                unimplemented!()
            }
        }

        let cache = cache_handle();
        let mut engine = CachedEngine::new(ProbeEngine, cache.clone());
        let result = engine.probe_prefix("foo/", 1).await.unwrap();
        assert!(result.truncated);
        // The inner returned a continuation, but the wrapper must NOT
        // surface it via the recorded ScanState. (The wrapper still
        // returns the inner's result struct unchanged — the cache is
        // what we audit.)
        match cache.lock().unwrap().scan_state("foo/") {
            Some(ScanState::Partial { continuation, .. }) => {
                assert!(
                    continuation.is_none(),
                    "probe_prefix must not store the inner's continuation token; got {continuation:?}"
                );
            }
            other => panic!("expected Partial state, got {other:?}"),
        }
    }

    /// Regression: an error mid-`get_all_children` must not corrupt
    /// cache state. After fix #1, `get_all_children` never records
    /// state at all (regex-filtered stream), so this test asserts the
    /// stronger invariant: an error leaves `scan_state` empty for every
    /// touched prefix, no matter what.
    #[tokio::test]
    async fn get_all_children_error_leaves_scan_state_unset() {
        setup_logging(Some("s3glob=trace"));
        struct StreamFailEngine;
        #[async_trait::async_trait]
        impl Engine for StreamFailEngine {
            async fn scan_prefixes(
                &mut self,
                _: &str,
                _: &str,
                _: Option<usize>,
                _: Option<&str>,
            ) -> Result<ScanResult> {
                unimplemented!()
            }
            async fn probe_prefix(&mut self, _: &str, _: i32) -> Result<ScanResult> {
                unimplemented!()
            }
            async fn check_prefixes<P>(&mut self, _: P, _: usize) -> Result<BTreeSet<String>>
            where
                P: IntoIterator<Item = String> + Send + Sync + 'static,
                P::IntoIter: Send + Sync + 'static,
            {
                unimplemented!()
            }
            async fn get_exact(
                &self,
                _: PrefixSearchResult,
                _: char,
                _: &LiveStatus,
                _: &regex::Regex,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                unimplemented!()
            }
            async fn get_all_children(
                &self,
                _: PrefixSearchResult,
                _: Arc<regex::Regex>,
                _: &LiveStatus,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                anyhow::bail!("simulated mid-stream failure")
            }
        }

        let cache = cache_handle();
        let engine = CachedEngine::new(StreamFailEngine, cache.clone());
        let presult = PrefixSearchResult {
            prefixes: vec!["foo/".to_owned()],
            objects: Vec::new(),
            max_candidate_prefixes: 1,
        };
        let status = LiveStatus {
            total_objects: Arc::new(AtomicUsize::new(0)),
            seen_prefixes: Arc::new(AtomicUsize::new(0)),
        };
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<Result<Vec<PrefixResult>>>();
        let permit = Arc::new(Semaphore::new(1));
        let matcher = Arc::new(regex::Regex::new(r".*").unwrap());

        let result = engine
            .get_all_children(presult, matcher, &status, &tx, permit, None)
            .await;
        assert!(result.is_err());
        assert!(
            cache.lock().unwrap().scan_state("foo/").is_none(),
            "failed get_all_children must leave scan_state unset"
        );
    }

    #[tokio::test]
    async fn error_does_not_record_state() {
        setup_logging(Some("s3glob=trace"));
        struct FailingEngine {
            calls: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl Engine for FailingEngine {
            async fn scan_prefixes(
                &mut self,
                _prefix: &str,
                _delimiter: &str,
                _max_prefixes: Option<usize>,
                _continuation: Option<&str>,
            ) -> Result<ScanResult> {
                self.calls
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                anyhow::bail!("simulated S3 outage")
            }
            async fn probe_prefix(&mut self, _: &str, _: i32) -> Result<ScanResult> {
                unimplemented!()
            }
            async fn check_prefixes<P>(&mut self, _: P, _: usize) -> Result<BTreeSet<String>>
            where
                P: IntoIterator<Item = String> + Send + Sync + 'static,
                P::IntoIter: Send + Sync + 'static,
            {
                unimplemented!()
            }
            async fn get_exact(
                &self,
                _: PrefixSearchResult,
                _: char,
                _: &LiveStatus,
                _: &regex::Regex,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                unimplemented!()
            }
            async fn get_all_children(
                &self,
                _: PrefixSearchResult,
                _: Arc<regex::Regex>,
                _: &LiveStatus,
                _: &UnboundedSender<Result<Vec<PrefixResult>>>,
                _: Arc<Semaphore>,
                _: Option<CancellationToken>,
            ) -> Result<()> {
                unimplemented!()
            }
        }

        let cache = cache_handle();
        let mut engine = CachedEngine::new(
            FailingEngine {
                calls: Arc::new(AtomicUsize::new(0)),
            },
            cache.clone(),
        );
        let result = engine.scan_prefixes("foo/", "/", None, None).await;
        assert!(result.is_err());
        assert!(
            cache.lock().unwrap().scan_state("foo/").is_none(),
            "failed scan must leave scan_state unset"
        );
    }
}
