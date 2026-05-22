use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context as _, Result};
use aws_sdk_s3::types::Object;
use num_format::{Locale, ToFormattedString as _};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace};

#[cfg(test)]
use std::sync::Mutex;
#[cfg(test)]
use tracing::info;

use crate::bucket::Bucket;
use crate::{S3Object, add_atomic, progressln};

use super::{LiveStatus, MatchBatch, PrefixResult, PrefixSearchResult};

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
    ///
    /// `continuation` resumes a prior truncated scan from the S3
    /// `NextContinuationToken` captured in [`ScanResult::continuation`].
    /// `None` starts from scratch.
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
        continuation: Option<&str>,
    ) -> Result<ScanResult>;

    /// Single-page delimiter-less list of `prefix`, capped at `max_keys`.
    ///
    /// Returns up to `max_keys` objects under `prefix`. `truncated` is true
    /// if S3 indicates more results exist. When `truncated` is false the
    /// returned objects are the complete content under `prefix`.
    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult>;

    /// Keep the `prefixes` that have at least one key under them.
    ///
    /// A prefix whose check fails is left out of `found` and its error is
    /// returned in `errors`, so one failure doesn't discard the rest.
    async fn check_prefixes<P>(&mut self, prefixes: P, max_parallelism: usize) -> CheckedPrefixes
    where
        P: IntoIterator<Item = String> + Send + Sync + 'static,
        P::IntoIter: Send + Sync + 'static;

    /// Verify and categorize objects in `presult`.
    ///
    /// For each prefix in `presult`, emit either an Object (if it is a real
    /// key) or a Prefix (if it is a logical prefix only). Prefix output is
    /// canonicalized to end with `delimiter`. Empty prefixes are skipped.
    /// Already-matched objects in `presult.objects` are filtered through
    /// `matcher` and emitted as Objects. Used when the pattern is
    /// "complete" (no `**`).
    ///
    /// `tx` carries `Result<Vec<PrefixResult>>` so spawned per-prefix
    /// tasks can surface mid-stream engine errors in stream order. The
    /// first `Err` is authoritative; callers are expected to fire the
    /// cancel token and drain any trailing items.
    ///
    /// `cancel` is `None` for one-shot CLI calls; when `Some(_)`, each
    /// spawned per-prefix task races against `token.cancelled()` and
    /// exits without emitting further results once the token fires.
    #[allow(clippy::too_many_arguments)]
    async fn get_exact(
        &self,
        presult: PrefixSearchResult,
        delimiter: char,
        status: &LiveStatus,
        matcher: &regex::Regex,
        tx: &UnboundedSender<MatchBatch>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()>;

    /// List all objects under each `presult` prefix which match matcher.
    ///
    ///  Used when the pattern contains `**`.
    ///
    /// `tx` and error semantics match [`Engine::get_exact`].
    ///
    /// `cancel` follows the same semantics as in
    /// [`Engine::get_exact`] — `None` preserves the original CLI
    /// behavior; `Some(_)` lets the caller abort the per-prefix
    /// listings promptly.
    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<regex::Regex>,
        status: &LiveStatus,
        tx: &UnboundedSender<MatchBatch>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()>;
}

#[derive(Debug, Clone)]
pub struct S3Engine {
    bucket: Bucket,
}

impl S3Engine {
    pub fn new(bucket: Bucket) -> Self {
        Self { bucket }
    }
}

async fn list_matching_objects(
    engine: S3Engine,
    prefix: String,
    matcher: Arc<regex::Regex>,
    total_objects: Arc<AtomicUsize>,
    tx: UnboundedSender<MatchBatch>,
) -> Result<()> {
    let mut pages = engine.bucket.list_pages(&prefix, None);
    while let Some(page) = pages.next().await {
        let page = page?;
        if let Some(contents) = page.contents {
            let mut matching_objects = Vec::new();
            total_objects.fetch_add(contents.len(), Ordering::Relaxed);
            for obj in contents {
                if let Some(key) = &obj.key
                    && matcher.is_match(key)
                {
                    matching_objects.push(obj);
                }
            }
            tx.send(Ok(matching_objects
                .into_iter()
                .map(|o| PrefixResult::Object(S3Object::from(o)))
                .collect::<Vec<_>>()))?;
        }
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
    pub objects: Vec<Object>,
    /// True if pagination was halted before the underlying listing was
    /// exhausted. The caller should not assume `prefixes`/`objects` is
    /// the complete content under the scanned prefix.
    pub truncated: bool,
    /// S3 `NextContinuationToken` at the stop point when `truncated`.
    /// `None` when the listing was exhausted or the engine has no token
    /// to surface. Pass it back to [`Engine::scan_prefixes`] as the
    /// `continuation` argument to resume.
    pub continuation: Option<String>,
}

impl std::fmt::Debug for ScanResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanResult")
            .field("prefixes", &self.prefixes)
            .field(
                "objects",
                &self
                    .objects
                    .iter()
                    .map(|o| o.key.as_ref().unwrap())
                    .collect::<Vec<_>>(),
            )
            .field("truncated", &self.truncated)
            .field("continuation", &self.continuation)
            .finish()
    }
}

impl ScanResult {
    pub fn len(&self) -> usize {
        self.prefixes.len() + self.objects.len()
    }

    pub fn for_prefix(prefix: String) -> Self {
        Self {
            prefixes: vec![prefix],
            objects: vec![],
            truncated: false,
            continuation: None,
        }
    }
}

#[async_trait::async_trait]
impl Engine for S3Engine {
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
        continuation: Option<&str>,
    ) -> Result<ScanResult> {
        trace!(
            prefix,
            ?max_prefixes,
            ?continuation,
            "scanning for prefixes within"
        );
        let mut result = ScanResult::default();
        let mut pages = self.bucket.list_pages_from(
            prefix,
            Some(delimiter),
            continuation.map(str::to_owned),
        );
        let mut warning_count = 0;
        let mut warning_inc = 50_000;
        let mut pages_seen = 0usize;
        while let Some(page) = pages.next().await {
            let page = page?;
            pages_seen += 1;
            let page_is_truncated = pages.has_more();
            let next_token = pages.continuation_token();
            if result.len() >= warning_count + warning_inc {
                // Routed through progressln! (not tracing::warn!) so the
                // prefix-discovery spinner is suspended while we print, and
                // the line doesn't get clobbered by the next bar redraw.
                progressln!(
                    "found {} objects and {} prefixes in {prefix} and still discovering more",
                    result.objects.len().to_formatted_string(&Locale::en),
                    result.prefixes.len().to_formatted_string(&Locale::en),
                );
                warning_count += warning_inc;
                if warning_count >= 100_000 {
                    warning_inc = 100_000;
                }
            }
            if let Some(common_prefixes) = page.common_prefixes {
                result
                    .prefixes
                    .extend(common_prefixes.into_iter().filter_map(|p| p.prefix));
            }
            if let Some(contents) = page.contents {
                result.objects.extend(contents);
            }
            if let Some(max) = max_prefixes {
                if result.prefixes.len() >= max {
                    result.prefixes.truncate(max);
                    result.truncated = true;
                    result.continuation = next_token;
                    break;
                }
                // Bail out of flat-dense parents: if we've paged through
                // enough entries to plausibly surface `max` prefixes and
                // none have appeared, further pagination won't help.
                // Only fire when S3 still has more pages — if `page` was
                // the last page, this is the complete listing and the
                // caller can use `result.objects` directly.
                let plausible_pages = max.div_ceil(1000);
                if page_is_truncated && result.prefixes.is_empty() && pages_seen >= plausible_pages
                {
                    result.truncated = true;
                    result.continuation = next_token;
                    break;
                }
            }
        }
        Ok(result)
    }

    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult> {
        trace!(prefix, max_keys, "probing prefix for direct content");
        let response = self
            .bucket
            .list_first_page(prefix, None, Some(max_keys))
            .await
            .with_context(|| format!("listing {}", self.bucket.uri(prefix)))?;
        let truncated = response.is_truncated.unwrap_or(false);
        Ok(ScanResult {
            prefixes: Vec::new(),
            objects: response.contents.unwrap_or_default(),
            truncated,
            continuation: if truncated {
                response.next_continuation_token
            } else {
                None
            },
        })
    }

    // TODO: convert this to take &mut prefixes so that we don't have to
    // reallocate the vector on each call
    async fn check_prefixes<P>(&mut self, prefixes: P, max_parallelism: usize) -> CheckedPrefixes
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

            tokio::spawn(async move {
                let result = engine.bucket.list_first_page(&prefix, None, Some(1)).await;
                drop(permit);

                match result {
                    Ok(response) => {
                        if response.key_count.unwrap_or(0) > 0 {
                            let _ = tx.send(Ok(prefix)).await;
                        }
                    }
                    Err(e) => {
                        let err = anyhow::Error::new(e).context(format!(
                            "checking that {} exists",
                            engine.bucket.uri(&prefix)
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
        matcher: &regex::Regex,
        tx: &UnboundedSender<MatchBatch>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()> {
        for prefix in &presult.prefixes {
            if prefix.is_empty() {
                continue;
            }
            if let Some(token) = &cancel
                && token.is_cancelled()
            {
                debug!("get_exact cancelled before spawning further tasks");
                break;
            }
            // just get the object info for each prefix
            let permit = permit.clone().acquire_owned().await;
            let engine = self.clone();
            let prefix = prefix.clone();
            let tx = tx.clone();
            let task_cancel = cancel.clone();

            status.total_objects.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                // Prefixes that already end with the delimiter came from
                // Engine::scan_prefixes and are verified directories.
                if prefix.ends_with(delimiter) {
                    drop(permit);
                    let _ = tx.send(Ok(vec![PrefixResult::Prefix(prefix)]));
                    return;
                }

                // Check whether the prefix is an exact key, and whether it's
                // also a directory.
                // simple_append's loose verification can produce phantom
                // prefixes which are neither.
                let work = async {
                    let head = engine.bucket.head_object(&prefix).await;
                    let directory_form = format!("{prefix}{delimiter}");
                    let dir_check = engine
                        .bucket
                        .list_first_page(&directory_form, None, Some(1))
                        .await;
                    (head, dir_check, directory_form)
                };
                let Some((head, dir_check, directory_form)) =
                    super::race_cancel(task_cancel.as_ref(), work).await
                else {
                    drop(permit);
                    return;
                };
                drop(permit);
                let bucket = &engine.bucket;

                let mut out: Vec<PrefixResult> = Vec::new();
                match head {
                    Ok(o) => {
                        trace!(prefix, "prefix is actually an object");
                        out.push(PrefixResult::Object(S3Object::from_head_object(
                            prefix.clone(),
                            o,
                        )));
                    }
                    // A candidate that isn't a key is expected: it may be
                    // only a directory, or neither.
                    Err(e)
                        if e.sdk_error()
                            .as_service_error()
                            .is_some_and(|e| e.is_not_found()) => {}
                    Err(e) => {
                        let _ = tx.send(Err(anyhow::Error::new(e).context(format!(
                            "checking whether {} is an object",
                            bucket.uri(&prefix)
                        ))));
                    }
                }
                match dir_check {
                    Ok(resp) if resp.key_count.unwrap_or(0) > 0 => {
                        out.push(PrefixResult::Prefix(directory_form));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let _ = tx.send(Err(anyhow::Error::new(e)
                            .context(format!("listing {}", bucket.uri(&directory_form)))));
                    }
                }
                if !out.is_empty() {
                    let _ = tx.send(Ok(out));
                }
            });
        }
        debug!(
            total_prefixes = presult.prefixes.len(),
            "filtered prefixes from the result set"
        );
        tx.send(Ok(presult
            .objects
            .into_iter()
            .filter(|o| matcher.is_match(o.key.as_ref().unwrap()))
            .map(|o| PrefixResult::Object(S3Object::from(o)))
            .collect()))?;
        Ok(())
    }

    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<regex::Regex>,
        status: &LiveStatus,
        tx: &UnboundedSender<MatchBatch>,
        permit: Arc<Semaphore>,
        cancel: Option<CancellationToken>,
    ) -> Result<()> {
        for prefix in presult.prefixes {
            if let Some(token) = &cancel
                && token.is_cancelled()
            {
                debug!("get_all_children cancelled before spawning further tasks");
                break;
            }
            let engine = self.clone();
            let total_objects = Arc::clone(&status.total_objects);
            let seen_prefixes = Arc::clone(&status.seen_prefixes);
            let matcher = matcher.clone();
            let tx = tx.clone();
            let permit = permit.clone().acquire_owned().await;
            let task_cancel = cancel.clone();

            tokio::spawn(async move {
                let listing =
                    list_matching_objects(engine, prefix, matcher, total_objects, tx.clone());
                let Some(result) = super::race_cancel(task_cancel.as_ref(), listing).await
                else {
                    drop(permit);
                    return;
                };
                drop(permit);
                add_atomic(&seen_prefixes, 1);
                if let Err(e) = result {
                    // The error already names the prefix (see `Pages`). The
                    // receiver is gone only when the consumer stopped
                    // reading on purpose, so there is nobody to tell.
                    let _ = tx.send(Err(e));
                }
            });
        }
        tx.send(Ok(presult
            .objects
            .into_iter()
            .filter(|o| matcher.is_match(o.key.as_ref().unwrap()))
            .map(|o| PrefixResult::Object(S3Object::from(o)))
            .collect()))?;
        Ok(())
    }
}

/// A test engine that simulates a real S3 bucket with a set of paths
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct MockS3Engine {
    pub paths: Arc<Vec<String>>,
    pub calls: Arc<Mutex<Vec<(String, String)>>>, // (prefix, delimiter) pairs
    /// Continuation tokens passed to `scan_prefixes`, in call order.
    /// Used by cache-resume tests; aligned 1:1 with `calls`.
    pub scan_tokens: Arc<Mutex<Vec<Option<String>>>>,
    pub probe_calls: Arc<Mutex<Vec<(String, i32)>>>, // (prefix, max_keys) pairs
    /// Prefixes for which `scan_prefixes` should simulate the real
    /// `S3Engine`'s page-budget guard firing — i.e. return
    /// `truncated=true` with no sub-prefixes, as if the engine had
    /// paged through enough flat content to give up.
    pub force_truncate_prefixes: Arc<BTreeSet<String>>,
    /// Prefixes for which every engine call fails, as if S3 kept
    /// rejecting requests for them.
    pub fail_prefixes: Arc<BTreeSet<String>>,
    /// If set, every `scan_prefixes` / `probe_prefix` call sleeps for
    /// this duration before returning. Used by the cancellation test
    /// to simulate a long-running engine.
    pub call_delay: Option<std::time::Duration>,
    /// If set, every `scan_prefixes` call returns `Err` with this
    /// message. Used to exercise the session's error-status path.
    pub fail_scan_with: Option<String>,
    /// If set, the streaming output paths (`get_exact` /
    /// `get_all_children`) emit one successful batch (if any keys
    /// match the current prefix) and then inject an `Err` carrying
    /// this message. Drives the mid-stream failure tests.
    pub fail_stream_with: Option<String>,
}

#[cfg(test)]
#[async_trait::async_trait]
impl Engine for MockS3Engine {
    async fn scan_prefixes(
        &mut self,
        prefix: &str,
        delimiter: &str,
        max_prefixes: Option<usize>,
        continuation: Option<&str>,
    ) -> Result<ScanResult> {
        let call_idx = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((prefix.to_string(), delimiter.to_string()));
            calls.len() - 1
        };
        self.scan_tokens
            .lock()
            .unwrap()
            .push(continuation.map(str::to_owned));
        self.check_failure(prefix)?;
        if let Some(delay) = self.call_delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(msg) = &self.fail_scan_with {
            return Err(anyhow::anyhow!("{msg}"));
        }
        if self.force_truncate_prefixes.contains(prefix) {
            // Simulate the real engine's flat-dense page-budget guard:
            // empty sub-prefix list with `truncated=true`. Synthesize a
            // continuation token so resume can be tested end-to-end.
            let result = ScanResult {
                prefixes: Vec::new(),
                objects: Vec::new(),
                truncated: true,
                continuation: Some(format!("mock-cont-{call_idx}")),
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
            found.continuation = Some(format!("mock-cont-{call_idx}"));
        }

        info!(prefix, ?found, "MockS3 found prefixes");

        Ok(found)
    }

    async fn probe_prefix(&mut self, prefix: &str, max_keys: i32) -> Result<ScanResult> {
        self.probe_calls
            .lock()
            .unwrap()
            .push((prefix.to_string(), max_keys));
        self.check_failure(prefix)?;
        if let Some(delay) = self.call_delay {
            tokio::time::sleep(delay).await;
        }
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
            .map(|k| Object::builder().key(k).build())
            .collect();
        let result = ScanResult {
            prefixes: Vec::new(),
            objects,
            truncated,
            continuation: None,
        };
        info!(prefix, max_keys, ?result, "MockS3 probed prefix");
        Ok(result)
    }

    async fn check_prefixes<P>(&mut self, prefixes: P, _max_parallelism: usize) -> CheckedPrefixes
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
        matcher: &regex::Regex,
        tx: &UnboundedSender<MatchBatch>,
        _permit: Arc<Semaphore>,
        _cancel: Option<CancellationToken>,
    ) -> Result<()> {
        let mut sent_one = false;
        for prefix in &presult.prefixes {
            if prefix.is_empty() {
                continue;
            }
            if sent_one
                && let Some(msg) = &self.fail_stream_with
            {
                tx.send(Err(anyhow::anyhow!("{msg}")))?;
                return Ok(());
            }
            // Prefixes ending with delimiter are verified directories
            // from Engine::scan_prefixes
            if prefix.ends_with(delimiter) {
                tx.send(Ok(vec![PrefixResult::Prefix(prefix.clone())]))?;
                sent_one = true;
                continue;
            }
            // For non-delim-suffixed prefixes, emit Object if it's an
            // exact key, Prefix(directory_form) if any key starts with
            // prefix+delim. Both can apply (a key plus a "directory" at
            // the same name, S3 is not a filesystem).
            let mut out: Vec<PrefixResult> = Vec::new();
            if self.paths.iter().any(|k| k == prefix) {
                out.push(PrefixResult::Object(S3Object::from(
                    Object::builder().key(prefix).build(),
                )));
            }
            let directory_form = format!("{prefix}{delimiter}");
            if self.paths.iter().any(|k| k.starts_with(&directory_form)) {
                out.push(PrefixResult::Prefix(directory_form));
            }
            if !out.is_empty() {
                tx.send(Ok(out))?;
                sent_one = true;
            }
        }
        tx.send(Ok(presult
            .objects
            .into_iter()
            .filter(|o| matcher.is_match(o.key.as_ref().unwrap()))
            .map(|o| PrefixResult::Object(S3Object::from(o)))
            .collect()))?;
        Ok(())
    }

    async fn get_all_children(
        &self,
        presult: PrefixSearchResult,
        matcher: Arc<regex::Regex>,
        _status: &LiveStatus,
        tx: &UnboundedSender<MatchBatch>,
        _permit: Arc<Semaphore>,
        _cancel: Option<CancellationToken>,
    ) -> Result<()> {
        let mut sent_one = false;
        for prefix in &presult.prefixes {
            let matching: Vec<PrefixResult> = self
                .paths
                .iter()
                .filter(|k| k.starts_with(prefix.as_str()) && matcher.is_match(k))
                .map(|k| PrefixResult::Object(S3Object::from(Object::builder().key(k).build())))
                .collect();
            if sent_one
                && let Some(msg) = &self.fail_stream_with
            {
                tx.send(Err(anyhow::anyhow!("{msg}")))?;
                return Ok(());
            }
            tx.send(Ok(matching))?;
            sent_one = true;
        }
        tx.send(Ok(presult
            .objects
            .into_iter()
            .filter(|o| matcher.is_match(o.key.as_ref().unwrap()))
            .map(|o| PrefixResult::Object(S3Object::from(o)))
            .collect()))?;
        Ok(())
    }
}

#[cfg(test)]
impl MockS3Engine {
    pub fn new(paths: Vec<String>) -> Self {
        Self {
            paths: Arc::new(paths),
            calls: Arc::new(Mutex::new(Vec::new())),
            scan_tokens: Arc::new(Mutex::new(Vec::new())),
            probe_calls: Arc::new(Mutex::new(Vec::new())),
            force_truncate_prefixes: Arc::new(BTreeSet::new()),
            fail_prefixes: Arc::new(BTreeSet::new()),
            call_delay: None,
            fail_scan_with: None,
            fail_stream_after: None,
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

    fn check_failure(&self, prefix: &str) -> Result<()> {
        if self.fail_prefixes.contains(prefix) {
            anyhow::bail!("MockS3 injected failure for {prefix:?}");
        }
        Ok(())
    }

    /// Return the configured error message if the streaming path should
    /// fail given `emitted_so_far` objects have already been forwarded.
    fn fail_stream_after_n_objects(&self, emitted_so_far: usize) -> Option<&str> {
        self.fail_stream_after
            .as_ref()
            .filter(|(threshold, _)| emitted_so_far >= *threshold)
            .map(|(_, m)| m.as_str())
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

    /// Make every `scan_prefixes` / `probe_prefix` call sleep for
    /// `delay` before returning. Used to simulate a long-running engine
    /// in cancellation tests.
    pub fn with_call_delay(mut self, delay: std::time::Duration) -> Self {
        self.call_delay = Some(delay);
        self
    }

    /// Make every `scan_prefixes` call return `Err` with `message`.
    pub fn with_fail_scan(mut self, message: impl Into<String>) -> Self {
        self.fail_scan_with = Some(message.into());
        self
    }

    /// Make the streaming output (`get_exact` / `get_all_children`)
    /// emit `Err(message)` once `threshold` matching Objects have
    /// already been forwarded successfully. The error replaces any
    /// further batches under the remaining prefixes — mirroring how a
    /// real engine surfaces a mid-stream `list_objects_v2` failure.
    pub fn with_fail_stream_after(
        mut self,
        threshold: usize,
        message: impl Into<String>,
    ) -> Self {
        self.fail_stream_after = Some((threshold, message.into()));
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
                    objects.push(Object::builder().key(matched_prefix).build());
                } else {
                    prefix_set.insert(matched_prefix);
                }
            });

        Ok(ScanResult {
            prefixes: prefix_set.into_iter().collect(),
            objects,
            truncated: false,
            continuation: None,
        })
    }
}
