use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context as _, Result};
use num_format::{Locale, ToFormattedString as _};
use tokio::sync::Semaphore;
use tracing::{debug, trace};

#[cfg(test)]
use std::sync::Mutex;
#[cfg(test)]
use tracing::info;

use crate::listing::{self, FirstPage, ListingSource, Page, PageStream as _};
use crate::object::S3Object;
use crate::progressln;
use crate::run_control::{Lost, Stage};
use crate::spawn::spawn_until_cancelled;

#[cfg(test)]
use aws_sdk_s3::types::Object;

use super::entity::EntityMatcher;
use super::listed::{KeyPath, ListedLevels};
use super::{LiveStatus, MatchSender, PrefixResult, PrefixSearchResult};

#[async_trait::async_trait]
pub trait Engine: Send + Sync + 'static {
    /// List the immediate children of `prefix` using `delimiter`.
    ///
    /// If `max_prefixes` is `Some(n)`, pagination may stop early —
    /// either once at least `n` common prefixes have accumulated, or
    /// once the implementation concludes the parent is flat-dense and
    /// further pagination is unlikely to yield prefixes. Both
    /// early-exit paths set `ScanResult::truncated`; callers should
    /// treat a truncated result as "fall back to listing this prefix"
    /// rather than relying on a partial expansion.
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
    ) -> Result<ScanResult>;

    /// Single-page delimiter-less list of `prefix`, capped at `max_keys`.
    ///
    /// Returns up to `max_keys` objects under `prefix`. `truncated` is true
    /// if S3 indicates more results exist. When `truncated` is false the
    /// returned objects are the complete content under `prefix`.
    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult>;

    /// `key` as an `s3://` URI in this engine's bucket, for messages and
    /// for naming what a panicked task lost.
    fn uri(&self, key: &str) -> String;

    /// Keep the `prefixes` that have at least one key under them.
    ///
    /// A prefix whose check fails is left out of `found` and its error is
    /// returned in `errors`, so one failure doesn't discard the rest. The
    /// checks run on `stage`; once it is over, unfinished checks are dropped.
    async fn check_prefixes<P>(
        &mut self,
        prefixes: P,
        max_parallelism: usize,
        stage: &Stage,
    ) -> CheckedPrefixes
    where
        P: IntoIterator<Item = String> + Send + Sync + 'static,
        P::IntoIter: Send + Sync + 'static;

    /// Verify and categorize objects in `presult`.
    ///
    /// For each prefix in `presult`, emit either an Object (if it is a real
    /// key) or a Prefix (if it is a logical prefix only). Prefix output is
    /// canonicalized to end with `delimiter`. The empty prefix is no key, but
    /// it may be a folder: the one named `delimiter` alone.
    /// Already-matched objects in `presult.objects` are filtered through
    /// `matcher` and emitted as Objects. Used when the pattern is
    /// "complete" (no `**`).
    async fn get_exact(
        &self,
        presult: PrefixSearchResult,
        delimiter: char,
        status: &LiveStatus,
        matcher: &EntityMatcher,
        tx: &MatchSender,
        permit: Arc<Semaphore>,
    ) -> Result<()>;

    /// List all objects under each `presult` prefix which match matcher.
    ///
    ///  Used when the pattern contains `**`.
    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<EntityMatcher>,
        status: &LiveStatus,
        tx: &MatchSender,
        permit: Arc<Semaphore>,
    ) -> Result<()>;
}

/// The engine over a [`ListingSource`], its only way to reach S3.
#[derive(Debug, Clone)]
pub struct S3Engine<L> {
    source: L,
}

impl<L: ListingSource> S3Engine<L> {
    pub fn new(source: L) -> Self {
        Self { source }
    }
}

async fn list_matching_objects<L: ListingSource>(
    engine: S3Engine<L>,
    prefix: String,
    matcher: Arc<EntityMatcher>,
    listed: Arc<ListedLevels>,
    total_objects: Arc<AtomicUsize>,
    tx: MatchSender,
) -> Result<()> {
    let mut pages = engine.source.list_pages(&prefix, None);
    // Checked before each request: a send below can cancel the run (the
    // reader went away) without this task yielding in between.
    while !tx.token().is_cancelled()
        && let Some(page) = pages.next().await
    {
        let Page {
            objects,
            common_prefixes: _,
        } = page?;
        total_objects.fetch_add(objects.len(), Ordering::Relaxed);
        tx.send_matches(
            objects
                .into_iter()
                .filter(|o| {
                    matcher.is_match(&o.key) && !listed.covers_key(&o.key, KeyPath::Recursive)
                })
                .map(PrefixResult::Object)
                .collect::<Vec<_>>(),
        );
    }
    Ok(())
}

#[derive(Debug, Default)]
pub struct CheckedPrefixes {
    pub found: BTreeSet<String>,
    pub errors: Vec<anyhow::Error>,
}

#[derive(Default)]
pub struct ScanResult {
    pub prefixes: Vec<String>,
    pub objects: Vec<S3Object>,
    /// True if pagination was halted before the underlying listing was
    /// exhausted. The caller should not assume `prefixes`/`objects` is
    /// the complete content under the scanned prefix.
    pub truncated: bool,
}

impl std::fmt::Debug for ScanResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanResult")
            .field("prefixes", &self.prefixes)
            .field(
                "objects",
                &self.objects.iter().map(|o| &o.key).collect::<Vec<_>>(),
            )
            .field("truncated", &self.truncated)
            .finish()
    }
}

impl ScanResult {
    pub fn len(&self) -> usize {
        self.prefixes.len() + self.objects.len()
    }
}

#[async_trait::async_trait]
impl<L: ListingSource> Engine for S3Engine<L> {
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
    ) -> Result<ScanResult> {
        trace!(prefix, ?max_prefixes, "scanning for prefixes within");
        let mut result = ScanResult::default();
        let mut warning_count = 0;
        let mut warning_inc = 50_000;
        let mut pages_seen = 0usize;
        let mut pages = self.source.list_pages(prefix, Some(delimiter));
        while let Some(page) = pages.next().await {
            let Page {
                objects,
                common_prefixes,
            } = page?;
            pages_seen += 1;
            let page_is_truncated = pages.has_more();
            if result.len() >= warning_count + warning_inc {
                // Routed through progressln! (not tracing::warn!) so the
                // prefix-discovery spinner is suspended while we print, and
                // the line doesn't get clobbered by the next bar redraw.
                progressln!(
                    "found {} objects and {} prefixes in {} and still discovering more",
                    result.objects.len().to_formatted_string(&Locale::en),
                    result.prefixes.len().to_formatted_string(&Locale::en),
                    crate::stderr_capture::one_line(prefix),
                );
                warning_count += warning_inc;
                if warning_count >= 100_000 {
                    warning_inc = 100_000;
                }
            }
            result.prefixes.extend(common_prefixes);
            result.objects.extend(objects);
            if let Some(max) = max_prefixes {
                if result.prefixes.len() >= max {
                    result.prefixes.truncate(max);
                    result.truncated = true;
                    break;
                }
                // Bail out of flat-dense parents: if we've paged through
                // enough entries to plausibly surface `max` prefixes and
                // none have appeared, further pagination won't help.
                // Only fire when S3 still has more pages — if `page` was
                // the last page, this is the complete listing and the
                // caller can use `result.objects` directly.
                let plausible_pages = max.div_ceil(self.source.page_size());
                if page_is_truncated && result.prefixes.is_empty() && pages_seen >= plausible_pages
                {
                    result.truncated = true;
                    break;
                }
            }
        }
        Ok(result)
    }

    fn uri(&self, key: &str) -> String {
        self.source.identity().uri(key)
    }

    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult> {
        trace!(prefix, max_keys, "probing prefix for direct content");
        let FirstPage { objects, truncated } = self
            .source
            .list_first_page(prefix, max_keys)
            .await
            .with_context(|| format!("listing {}", self.source.identity().uri(prefix)))?;
        Ok(ScanResult {
            prefixes: Vec::new(),
            objects,
            truncated,
        })
    }

    // TODO: convert this to take &mut prefixes so that we don't have to
    // reallocate the vector on each call
    async fn check_prefixes<P>(
        &mut self,
        prefixes: P,
        max_parallelism: usize,
        stage: &Stage,
    ) -> CheckedPrefixes
    where
        P: IntoIterator<Item = String> + Send + Sync + 'static,
        P::IntoIter: Send + Sync + 'static,
    {
        debug!("checking prefixes");
        let prefixes = prefixes.into_iter();
        let (tx, mut rx) = tokio::sync::mpsc::channel(prefixes.size_hint().0);

        let permit = Arc::new(tokio::sync::Semaphore::new(max_parallelism));

        for prefix in prefixes {
            let engine = self.clone();
            let tx = tx.clone();
            let prefix = prefix.clone();
            let permit = permit.clone().acquire_owned().await;
            let lost = Lost::Subtree(engine.uri(&prefix));

            let asked_in = stage.clone();
            spawn_until_cancelled(stage.token(), lost, async move {
                let result = engine.source.any_key_under(&prefix).await;
                listing::end_if_no_answer(&asked_in, &result, || {
                    Lost::Subtree(engine.uri(&prefix))
                });
                drop(permit);

                match result {
                    Ok(true) => {
                        let _ = tx.send(Ok(prefix)).await;
                    }
                    Ok(false) => {}
                    Err(e) => {
                        let err = e.context(format!(
                            "checking that {} exists",
                            engine.source.identity().uri(&prefix)
                        ));
                        let _ = tx.send(Err(err)).await;
                    }
                }
            });
        }

        drop(tx);

        let mut checked = CheckedPrefixes::default();
        while let Some(result) = rx.recv().await {
            match result {
                Ok(prefix) => {
                    checked.found.insert(prefix);
                }
                Err(e) => checked.errors.push(e),
            }
        }
        debug!(
            valid_prefix_count = checked.found.len(),
            failed = checked.errors.len(),
            "checked prefixes"
        );
        checked
    }

    async fn get_exact(
        &self,
        presult: PrefixSearchResult,
        delimiter: char,
        status: &LiveStatus,
        matcher: &EntityMatcher,
        tx: &MatchSender,
        permit: Arc<Semaphore>,
    ) -> Result<()> {
        let mut stage = tx.token().stage();
        for prefix in &presult.prefixes {
            // just get the object info for each prefix
            let permit = permit.clone().acquire_owned().await;
            stage = stage.or_next(tx.token());
            let engine = self.clone();
            let prefix = prefix.clone();
            let asked_in = stage.clone();
            let tx = tx.clone();

            status.total_objects.fetch_add(1, Ordering::Relaxed);
            let lost = Lost::Candidate(engine.uri(&prefix));
            spawn_until_cancelled(stage.token(), lost, async move {
                // Prefixes that already end with the delimiter came from
                // Engine::scan_prefixes and are verified directories.
                if prefix.ends_with(delimiter) {
                    drop(permit);
                    tx.send_matches(vec![PrefixResult::Prefix(prefix)]);
                    return;
                }

                // Check whether the prefix is an exact key, and whether it's
                // also a directory.
                // simple_append's loose verification can produce phantom
                // prefixes which are neither.
                let head = if prefix.is_empty() {
                    // No key is empty, and S3 refuses the request.
                    Ok(None)
                } else {
                    engine.source.head_object(&prefix).await
                };
                listing::end_if_no_answer(&asked_in, &head, || {
                    Lost::Candidate(engine.uri(&prefix))
                });
                let directory_form = format!("{prefix}{delimiter}");
                let dir_check = engine.source.any_key_under(&directory_form).await;
                // Not the key, which may have been found.
                listing::end_if_no_answer(&asked_in, &dir_check, || {
                    Lost::Subtree(engine.uri(&directory_form))
                });
                drop(permit);
                let identity = engine.source.identity();

                let mut out: Vec<PrefixResult> = Vec::new();
                match head {
                    Ok(Some(object)) => {
                        trace!(prefix, "prefix is actually an object");
                        out.push(PrefixResult::Object(object));
                    }
                    // A candidate that isn't a key is expected: it may be
                    // only a directory, or neither.
                    Ok(None) => {}
                    Err(e) => {
                        tx.send_error(e.context(format!(
                            "checking whether {} is an object",
                            identity.uri(&prefix)
                        )));
                    }
                }
                match dir_check {
                    Ok(true) => {
                        out.push(PrefixResult::Prefix(directory_form));
                    }
                    Ok(false) => {}
                    Err(e) => {
                        tx.send_error(
                            e.context(format!("listing {}", identity.uri(&directory_form))),
                        );
                    }
                }
                if !out.is_empty() {
                    tx.send_matches(out);
                }
            });
        }
        debug!(
            total_prefixes = presult.prefixes.len(),
            "filtered prefixes from the result set"
        );
        tx.send_matches(
            presult
                .objects
                .into_iter()
                .filter(|o| matcher.is_match(&o.key))
                .map(PrefixResult::Object)
                .collect(),
        );
        Ok(())
    }

    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<EntityMatcher>,
        status: &LiveStatus,
        tx: &MatchSender,
        permit: Arc<Semaphore>,
    ) -> Result<()> {
        // A key covered by a level discovery listed was already sent by that listing.
        let listed = Arc::new(presult.listed.clone());
        let mut stage = tx.token().stage();
        for prefix in presult.prefixes {
            let engine = self.clone();
            let listed = Arc::clone(&listed);
            let total_objects = Arc::clone(&status.total_objects);
            let seen_prefixes = Arc::clone(&status.seen_prefixes);
            let matcher = matcher.clone();
            let permit = permit.clone().acquire_owned().await;
            stage = stage.or_next(tx.token());
            let asked_in = stage.clone();
            let tx = tx.clone();
            let lost = Lost::Subtree(engine.uri(&prefix));

            spawn_until_cancelled(stage.token(), lost, async move {
                let result = list_matching_objects(
                    engine.clone(),
                    prefix.clone(),
                    matcher,
                    listed,
                    total_objects,
                    tx.clone(),
                )
                .await;
                listing::end_if_no_answer(&asked_in, &result, || {
                    Lost::Subtree(engine.uri(&prefix))
                });
                drop(permit);
                add_atomic(&seen_prefixes, 1);
                if let Err(e) = result {
                    // The error already names the prefix (see `Pages`).
                    tx.send_error(e);
                }
            });
        }
        tx.send_matches(
            presult
                .objects
                .into_iter()
                .filter(|o| matcher.is_match(&o.key))
                .map(PrefixResult::Object)
                .collect(),
        );
        Ok(())
    }
}

fn add_atomic(atomic: &AtomicUsize, value: usize) -> usize {
    atomic.fetch_add(value, Ordering::Relaxed);
    atomic.load(Ordering::Relaxed)
}

/// A test engine that simulates a real S3 bucket with a set of paths
#[cfg(test)]
#[derive(Debug, Clone)]
pub(super) struct MockS3Engine {
    pub paths: Arc<Vec<String>>,
    pub calls: Arc<Mutex<Vec<(String, String)>>>, // (prefix, delimiter) pairs
    pub probe_calls: Arc<Mutex<Vec<(String, i32)>>>, // (prefix, max_keys) pairs
    /// Prefixes for which `scan_prefixes` should simulate the real
    /// `S3Engine`'s page-budget guard firing — i.e. return
    /// `truncated=true` with no sub-prefixes, as if the engine had
    /// paged through enough flat content to give up.
    pub force_truncate_prefixes: Arc<BTreeSet<String>>,
    /// Prefixes for which every engine call fails, as if S3 kept
    /// rejecting requests for them.
    pub fail_prefixes: Arc<BTreeSet<String>>,
    /// Prefixes for which only `scan_prefixes` fails.
    pub fail_scans: Arc<BTreeSet<String>>,
}

#[cfg(test)]
#[async_trait::async_trait]
impl Engine for MockS3Engine {
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
    ) -> Result<ScanResult> {
        self.calls
            .lock()
            .unwrap()
            .push((prefix.to_string(), delimiter.to_string()));
        self.check_failure(prefix)?;
        if self.fail_scans.contains(prefix) {
            anyhow::bail!("MockS3 injected scan failure for {prefix:?}");
        }
        if self.force_truncate_prefixes.contains(prefix) {
            // Simulate the real engine's flat-dense page-budget guard:
            // empty sub-prefix list with `truncated=true`.
            let result = ScanResult {
                prefixes: Vec::new(),
                objects: Vec::new(),
                truncated: true,
            };
            info!(prefix, ?result, "MockS3 forced truncated scan");
            return Ok(result);
        }
        let mut found = self.scan_prefixes_inner(prefix, delimiter)?;
        if let Some(max) = max_prefixes
            && found.prefixes.len() > max
        {
            found.prefixes.truncate(max);
            found.truncated = true;
        }

        info!(prefix, ?found, "MockS3 found prefixes");

        Ok(found)
    }

    fn uri(&self, key: &str) -> String {
        format!("s3://mock/{key}")
    }

    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult> {
        self.probe_calls
            .lock()
            .unwrap()
            .push((prefix.to_string(), max_keys));
        self.check_failure(prefix)?;
        let max = max_keys as usize;
        let mut matched: Vec<&String> = self
            .paths
            .iter()
            .filter(|p| p.starts_with(prefix))
            .collect();
        let truncated = matched.len() > max;
        matched.truncate(max);
        let objects = matched
            .into_iter()
            .map(|k| crate::bucket::s3_object_for_test(Object::builder().key(k).build()))
            .collect();
        let result = ScanResult {
            prefixes: Vec::new(),
            objects,
            truncated,
        };
        info!(prefix, max_keys, ?result, "MockS3 probed prefix");
        Ok(result)
    }

    async fn check_prefixes<P>(
        &mut self,
        prefixes: P,
        _max_parallelism: usize,
        _stage: &Stage,
    ) -> CheckedPrefixes
    where
        P: IntoIterator<Item = String> + Send + Sync + 'static,
        P::IntoIter: Send + Sync + 'static,
    {
        let prefixes = prefixes.into_iter().collect::<Vec<_>>();
        info!(?prefixes, "MockS3 checking prefixes");
        let mut checked = CheckedPrefixes::default();

        // a prefix is "valid" if any key in the bucket starts with it.
        // Independent of delimiter.
        for prefix in &prefixes {
            if let Err(e) = self.check_failure(prefix) {
                checked.errors.push(e);
            } else if self.paths.iter().any(|k| k.starts_with(prefix)) {
                checked.found.insert(prefix.to_string());
            }
        }

        info!(requested = ?prefixes, existing = ?checked.found, "mocks3 checked prefixes for existence");

        checked
    }

    async fn get_exact(
        &self,
        presult: PrefixSearchResult,
        delimiter: char,
        _status: &LiveStatus,
        matcher: &EntityMatcher,
        tx: &MatchSender,
        _permit: Arc<Semaphore>,
    ) -> Result<()> {
        for prefix in &presult.prefixes {
            // Prefixes ending with delimiter are verified directories
            // from Engine::scan_prefixes
            if prefix.ends_with(delimiter) {
                tx.send_matches(vec![PrefixResult::Prefix(prefix.clone())]);
                continue;
            }
            // For non-delim-suffixed prefixes, emit Object if it's an
            // exact key, Prefix(directory_form) if any key starts with
            // prefix+delim. Both can apply (a key plus a "directory" at
            // the same name, S3 is not a filesystem).
            let mut out: Vec<PrefixResult> = Vec::new();
            if self.paths.iter().any(|k| k == prefix) {
                out.push(PrefixResult::Object(crate::bucket::s3_object_for_test(
                    Object::builder().key(prefix).build(),
                )));
            }
            let directory_form = format!("{prefix}{delimiter}");
            if self.paths.iter().any(|k| k.starts_with(&directory_form)) {
                out.push(PrefixResult::Prefix(directory_form));
            }
            if !out.is_empty() {
                tx.send_matches(out);
            }
        }
        tx.send_matches(
            presult
                .objects
                .into_iter()
                .filter(|o| matcher.is_match(&o.key))
                .map(PrefixResult::Object)
                .collect(),
        );
        Ok(())
    }

    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<EntityMatcher>,
        _status: &LiveStatus,
        tx: &MatchSender,
        _permit: Arc<Semaphore>,
    ) -> Result<()> {
        for prefix in &presult.prefixes {
            let matching: Vec<PrefixResult> = self
                .paths
                .iter()
                .filter(|k| {
                    k.starts_with(prefix.as_str())
                        && matcher.is_match(k)
                        && !presult.listed.covers_key(k, KeyPath::Recursive)
                })
                .map(|k| {
                    PrefixResult::Object(crate::bucket::s3_object_for_test(
                        Object::builder().key(k).build(),
                    ))
                })
                .collect();
            tx.send_matches(matching);
        }
        tx.send_matches(
            presult
                .objects
                .into_iter()
                .filter(|o| matcher.is_match(&o.key))
                .map(PrefixResult::Object)
                .collect(),
        );
        Ok(())
    }
}

#[cfg(test)]
impl MockS3Engine {
    pub fn new(paths: Vec<String>) -> Self {
        Self {
            paths: Arc::new(paths),
            calls: Arc::new(Mutex::new(Vec::new())),
            probe_calls: Arc::new(Mutex::new(Vec::new())),
            force_truncate_prefixes: Arc::new(BTreeSet::new()),
            fail_prefixes: Arc::new(BTreeSet::new()),
            fail_scans: Arc::new(BTreeSet::new()),
        }
    }

    /// Make every engine call for any of `prefixes` fail.
    pub fn with_failures<I>(mut self, prefixes: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.fail_prefixes = Arc::new(prefixes.into_iter().map(Into::into).collect());
        self
    }

    /// Make `scan_prefixes`, and nothing else, fail for any of `prefixes`.
    pub fn with_scan_failures<I>(mut self, prefixes: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.fail_scans = Arc::new(prefixes.into_iter().map(Into::into).collect());
        self
    }

    fn check_failure(&self, prefix: &str) -> Result<()> {
        if self.fail_prefixes.contains(prefix) {
            anyhow::bail!("MockS3 injected failure for {prefix:?}");
        }
        Ok(())
    }

    /// Make `scan_prefixes` return `truncated=true` with no sub-prefixes
    /// for any of `prefixes`, simulating the real `S3Engine`'s
    /// flat-dense page-budget early exit.
    pub fn with_forced_truncation<I>(mut self, prefixes: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.force_truncate_prefixes = Arc::new(prefixes.into_iter().map(Into::into).collect());
        self
    }

    /// Assert the unordered set of (prefix, delimiter) calls equals
    /// `expected`. Use when calls happen in parallel within a round and
    /// ordering is not part of the contract.
    pub fn assert_call_set(&self, expected: &[(impl AsRef<str>, impl AsRef<str>)]) {
        let mut actual: Vec<(String, String)> = self.calls.lock().unwrap().clone();
        actual.sort();
        let mut expected_sorted: Vec<(String, String)> = expected
            .iter()
            .map(|(p, d)| (p.as_ref().to_string(), d.as_ref().to_string()))
            .collect();
        expected_sorted.sort();
        assert!(
            actual == expected_sorted,
            "call set mismatch:\n  got:      {actual:?}\n  expected: {expected_sorted:?}",
        );
    }

    pub fn assert_calls(&self, expected: &[(impl AsRef<str>, impl AsRef<str>)]) {
        info!("MockS3 asserting calls");
        let calls = &self.calls.lock().unwrap();
        for (i, ((actual_prefix, actual_delim), (expected_prefix, expected_delim))) in
            calls.iter().zip(expected).enumerate()
        {
            info!("MockS3 asserting call {i}");
            let i = i + 1;
            assert!(
                actual_prefix == expected_prefix.as_ref(),
                "Call {i}: Got prefix {:?}, expected {:?}. Actual calls: {:#?}",
                actual_prefix,
                expected_prefix.as_ref(),
                self.calls
            );
            assert!(
                actual_delim == expected_delim.as_ref(),
                "Call {i}: Got delimiter {:?}, expected {:?}. Actual calls: {:#?}",
                actual_delim,
                expected_delim.as_ref(),
                self.calls
            );
        }
        assert!(
            calls.len() == expected.len(),
            "Got {} calls, expected {}. Actual calls: {:?}",
            calls.len(),
            expected.len(),
            calls
        );
    }

    pub fn scan_prefixes_inner(&mut self, prefix: &str, delimiter: &str) -> Result<ScanResult> {
        let mut objects = Vec::new();
        // Real S3 returns each `CommonPrefix` once; multiple keys
        // sharing a parent dir don't multiply the listing.
        let mut prefix_set: BTreeSet<String> = BTreeSet::new();
        self.paths
            .iter()
            .filter(|p| p.starts_with(prefix))
            .for_each(|p| {
                let matched_prefix = if let Some(end) = p[prefix.len()..].find(delimiter) {
                    // only return the prefix up to the delimiter
                    p[..prefix.len() + end + 1].to_string()
                } else {
                    p.to_string()
                };
                if matched_prefix.len() == p.len() {
                    objects.push(crate::bucket::s3_object_for_test(
                        Object::builder().key(matched_prefix).build(),
                    ));
                } else {
                    prefix_set.insert(matched_prefix);
                }
            });

        Ok(ScanResult {
            prefixes: prefix_set.into_iter().collect(),
            objects,
            truncated: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;
    use crate::listing::Direct;
    use crate::listing::fake::{FakeKeyspace, FakeRequest};

    /// The flat-dense cutoff gives up after enough pages of the source's
    /// page size to have surfaced `max_prefixes` prefixes.
    #[tokio::test]
    async fn scan_prefixes_flat_dense_cutoff_counts_pages_of_page_size() {
        let keys: Vec<String> = (0..10).map(|i| format!("d/{i:02}")).collect();
        let fake = FakeKeyspace::new(keys, 2);
        let mut engine = S3Engine::new(Direct::new(fake.clone()));

        let result = engine.scan_prefixes("d/", "/", Some(4)).await.unwrap();

        check!(result.truncated);
        check!(result.prefixes.is_empty());
        // 4 prefixes fit in two pages of two entries each.
        check!(result.objects.len() == 4);
        let listings = fake
            .requests()
            .into_iter()
            .filter(|r| matches!(r, FakeRequest::List(_)))
            .count();
        check!(listings == 2);
    }
}
