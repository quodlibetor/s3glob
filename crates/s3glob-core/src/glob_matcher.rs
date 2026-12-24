//! A pattern is a glob that knows how to split itself into a prefix and join with a partial prefix

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::{Context as _, Result};
use glob::Glob;
use itertools::Itertools as _;
use regex::Regex;
use regex_automata::{Anchored, Input, MatchKind, hybrid};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tracing::{debug, trace, warn};

mod entity;
use entity::EntityMatcher;

mod engine;
pub use engine::{Engine, S3Engine};

mod frontier;
pub use frontier::PrefixLimit;
use frontier::{Frontier, Stage};

use crate::listing;
use crate::object::S3Object;
use crate::progress;
use crate::progressln;
use crate::run_control::{FailureKind, Lost, RunControl, RunToken};
use crate::spawn::spawn_until_cancelled;

mod glob;

mod lead;
pub use lead::LiteralLead;

mod listed;
pub(crate) use listed::CoverCounts;
use listed::{KeyPath, ListedLevels};

#[cfg(test)]
mod proptests;
#[cfg(test)]
mod session_oracle;

const GLOB_CHARS: &[char] = &['*', '?', '[', '{'];

/// `text` as a pattern that matches it literally: each of `GLOB_CHARS`
/// becomes a one-character class (`*` → `[*]`, `[` → `[[]`), which the
/// parser reads as a literal, since it has no escape character.
/// That holds for the delimiter too: a bracketed delimiter is the delimiter.
pub(crate) fn escape_literal(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        if GLOB_CHARS.contains(&c) {
            escaped.push('[');
            escaped.push(c);
            escaped.push(']');
        } else {
            escaped.push(c);
        }
    }
    escaped
}

/// The pattern a picked match goes into the pattern box as: its `key`,
/// escaped, with `*` appended when the key ends with the delimiter, so a
/// common prefix (or a folder-marker object, which no pattern can match
/// exactly) lists the level below it. ARCHITECTURE.md § TUI § Picking a
/// match.
pub fn pattern_for_match(key: &str, delimiter: char) -> String {
    let mut pattern = escape_literal(key);
    if key.ends_with(delimiter) {
        pattern.push('*');
    }
    pattern
}

/// The default discovery limit: the most prefixes one step of discovery may
/// expand to. ARCHITECTURE.md § *Discovery limits*.
pub const DEFAULT_MAX_PREFIXES: NonZeroUsize = NonZeroUsize::new(100_000).unwrap();

/// Parallelism is determined by the number of prefixes, and 50 is much faster
/// than 1
const DESIRED_MIN_PREFIXES: usize = 25;

/// Single-page LIST cap used for the per-prefix density probe at `**`.
///
/// The most S3 honours for `max-keys`: if a prefix's full content fits in
/// one page we can resolve it in a single round-trip without exploding
/// into per-sub-prefix listings.
const PROBE_MAX_KEYS: i32 = crate::bucket::S3_MAX_KEYS;

/// A thing that knows how to generate and filter S3 prefixes based on a glob pattern
#[derive(Debug, Clone)]
pub struct S3GlobMatcher {
    raw: String,
    delimiter: char,
    parts: Vec<glob::Glob>,
    /// Each part's regex, in order, rendered once over the whole pattern
    /// by [`part_regexes`]. The [`EntityMatcher`] and every partial regex
    /// discovery builds are made of these.
    part_res: Vec<String>,
    entity: EntityMatcher,
    lead: LiteralLead,
    /// See [`Self::asks_for_lead`].
    asks_for_lead: bool,
    max_parallelism: usize,
    min_prefixes: usize,
    max_prefixes: NonZeroUsize,
    probe_max_keys: i32,
    /// True if no further listing needs to be done by the caller
    ///
    /// Generally anything that does not contain a ** will be complete
    is_complete: bool,
    /// Whether `?` and `[!...]` may match the delimiter character.
    ///
    /// When `true` (the user-facing default), `?` compiles to `.` and
    /// `[!abc]` compiles to `[^abc]` — both can match the delimiter,
    /// matching the historical (pre-strict) behavior.
    /// When `false`, both are restricted to a single segment by including
    /// the delimiter in their negated set.
    cross_delim: bool,
}

/// What discovery holds and has not sent, as [`S3GlobMatcher::held_output`]
/// decides it.
struct HeldOutput {
    objects: Vec<S3Object>,
    directories: BTreeSet<String>,
}

#[derive(Debug)]
pub struct PrefixSearchResult {
    pub prefixes: Vec<String>,
    /// Matches discovery found and has not yet sent through the run's
    /// `MatchSender`.
    pub objects: Vec<S3Object>,
    /// Peak size of the candidate prefix set across the whole search,
    /// including intermediate sets pruned away before the next pattern
    /// part. A measure of how wide the search had to fan out; surfaced
    /// to the user by `ls` as "out of N candidates".
    pub max_candidate_prefixes: usize,
    /// The levels discovery's scans listed. The engine drops a key one of
    /// them covers, which that scan already sent.
    pub listed: ListedLevels,
}

/// What the CLI's flags set on a matcher. [`GlobOptions::matcher`] is the
/// one place these settings reach a matcher: the setters it calls are
/// private to this module.
#[derive(Clone, Debug)]
pub struct GlobOptions {
    pub delimiter: char,
    pub cross_delim: bool,
    pub max_prefixes: NonZeroUsize,
    pub min_prefixes: usize,
    pub max_parallelism: usize,
}

impl GlobOptions {
    /// Parse `glob` with these options' delimiter and `cross_delim`, and
    /// set its parallelism and prefix limits.
    pub fn matcher(&self, glob: &str) -> Result<S3GlobMatcher> {
        let Self {
            delimiter,
            cross_delim,
            max_prefixes,
            min_prefixes,
            max_parallelism,
        } = *self;
        let mut matcher =
            S3GlobMatcher::parse(glob.to_owned(), &delimiter.to_string(), cross_delim)?;
        matcher.set_max_parallelism(max_parallelism);
        matcher.set_max_prefixes(max_prefixes);
        matcher.set_min_prefixes(min_prefixes);
        Ok(matcher)
    }
}

/// A scanner takes a glob pattern and can efficiently generate a list of S3
/// prefixes based on it.
impl S3GlobMatcher {
    /// Parse a pattern.
    ///
    /// `cross_delim` controls whether `?` and negated character classes
    /// (`[!...]`) may match the delimiter character. Set `true` for the
    /// historical lax behavior, `false` for strict single-segment.
    pub fn parse(raw: String, delimiter: &str, cross_delim: bool) -> Result<Self> {
        let mut parts = Vec::new();
        let mut remaining = &*raw;
        while !remaining.is_empty() {
            let next_idx = remaining.find(GLOB_CHARS);
            match next_idx {
                Some(idx) => {
                    let next_part = remaining[..idx].to_string();
                    if !next_part.is_empty() {
                        parts.push(glob::Glob::Choice {
                            raw: next_part.clone(),
                            allowed: vec![next_part.clone()],
                        });
                    }
                    let gl = glob::parse_pattern(&remaining[idx..]).context("Parsing pattern")?;
                    remaining = &remaining[idx + gl.pattern_len()..];
                    parts.push(gl);
                }
                None => {
                    parts.push(glob::Glob::Choice {
                        raw: remaining.to_string(),
                        allowed: vec![remaining.to_string()],
                    });
                    break;
                }
            }
        }

        let lead = LiteralLead::of(&parts);
        let asks_for_lead = lead::asks_for_lead(&parts);
        let mut new_parts: Vec<glob::Glob> = Vec::new();
        for part in parts {
            if let Some(last) = new_parts.last_mut() {
                if last.is_choice() && part.is_choice() {
                    last.combine_with(&part);
                } else {
                    new_parts.push(part);
                }
            } else {
                new_parts.push(part);
            }
        }
        if new_parts.last().is_some_and(|p| p.ends_with(delimiter)) {
            new_parts.push(glob::Glob::SyntheticAny);
        }

        debug!(pattern = %raw, parsed = ?new_parts, "parsed pattern");
        let is_complete = new_parts.iter().all(|p| !p.is_recursive());
        let delimiter = delimiter.chars().next().unwrap();
        let part_res = part_regexes(&new_parts, delimiter, cross_delim);
        let entity = EntityMatcher::new(&part_res, delimiter).context("Compiling pattern")?;
        Ok(S3GlobMatcher {
            raw,
            delimiter,
            parts: new_parts,
            part_res,
            entity,
            lead,
            asks_for_lead,
            max_parallelism: 500,
            min_prefixes: DESIRED_MIN_PREFIXES,
            max_prefixes: DEFAULT_MAX_PREFIXES,
            probe_max_keys: PROBE_MAX_KEYS,
            is_complete,
            cross_delim,
        })
    }

    // TODO: this should be a constructor argument, but I don't want to change
    // all the tests right now
    pub(in crate::glob_matcher) fn set_max_parallelism(&mut self, max_parallelism: usize) {
        self.max_parallelism = max_parallelism;
    }

    /// The text every match starts with, up to the pattern's first glob.
    pub fn literal_lead(&self) -> &LiteralLead {
        &self.lead
    }

    /// Whether the first listing is of the literal lead itself, so that one
    /// who may not list that finds nothing. After an alternation it is of
    /// longer texts: `alice/` and `bob/` for `{alice,bob}/*`.
    pub(crate) fn asks_for_lead(&self) -> bool {
        self.asks_for_lead
    }

    /// True if `key`, a key or a common prefix, matches this pattern.
    ///
    /// This is the brute-force oracle equivalent of the prefix-enumeration
    /// algorithm in [`Self::find_prefixes`]: it skips all the S3-listing
    /// optimizations and simply asks the pattern's [`EntityMatcher`].
    #[cfg(test)]
    pub(crate) fn matches_key(&self, key: &str) -> bool {
        self.entity.is_match(key)
    }

    /// Find all S3 prefixes that could match this pattern
    ///
    /// This method works by incrementally building up prefixes and filtering them based on
    /// the pattern parts:
    ///
    /// - For literal parts, it appends them to existing prefixes and queries S3 for matches
    /// - For pattern parts:
    ///   - `*` matches everything, but continues prefix generation
    ///   - `{a,b}` or `[ab]` either filters existing prefixes or generates new ones by appending each alternative
    ///   - `**` stops prefix generation (since it matches any number of path components)
    ///
    /// # Returns
    ///
    /// A list of S3 prefixes that could contain matches for this pattern
    ///
    /// # Example
    ///
    /// For pattern "foo/{bar,baz}*jook/qux*{alpha,beta}/**":
    /// 1. Start with [""]
    /// 2. Append "foo/" -> ["foo/"]
    /// 3. Append alternatives -> ["foo/bar", "foo/baz"]
    /// 4. Search for all folders in ["foo/bar", "foo/baz"]
    /// 4. Append "qux" -> ["foo/bar/qux", "foo/baz/qux"]
    /// 5. Filter by "*" -> keep prefixes whose last component starts with "qux"
    ///
    /// Each failed request is sent through `tx` when it happens, after the
    /// matches found so far (see [`Self::send_discovery_error`]).
    /// Discovery ends early once the run's listing token has fired.
    pub(crate) async fn find_prefixes(
        &self,
        mut engine: impl Engine + Clone,
        tx: &MatchSender,
    ) -> Result<PrefixSearchResult> {
        debug!("finding prefixes for {}", self.raw);
        let prefix_progress = progress::get().spinner(progress::prefix_spinner_style());
        let _prefix_cleanup = progress::ClearOnDrop(&prefix_progress);
        let mut prefixes = Stage::Checked(Frontier::root());
        // What a `**` expansion returns: the prefixes to list in full. No
        // later part extends them, so they are not a `Frontier`.
        let mut listing_roots: Option<BTreeSet<String>> = None;
        let mut objects: Vec<S3Object> = Vec::new();
        // Scanned prefixes that are directory matches themselves (see
        // `scanned_dir_matches`). Kept out of `prefixes`, which is the
        // frontier the next part extends: their scan has already put
        // everything under them into `prefixes` and `objects` (barring a
        // scan that failed).
        let mut dir_matches: BTreeSet<String> = BTreeSet::new();
        let mut objects_updated = false;
        let delimiter = self.delimiter.to_string();
        let mut regex_so_far = "^".to_string();
        let mut prev_part = None;
        let mut part_iter = self.parts.iter().enumerate();
        let mut max_candidate_prefixes = 0;
        // `objects[..flushed]` have already been sent through `tx`.
        let mut flushed = 0;
        // The levels earlier `Any` steps listed (ARCHITECTURE.md § *A
        // listing covers its level, for every later step*).
        let mut listed = ListedLevels::new(self.delimiter);
        for (part_idx, part) in &mut part_iter {
            if tx.token().is_cancelled() {
                debug!("run stopped, ending discovery");
                for prefix in prefixes.as_set() {
                    tx.token().left(&Lost::Subtree(engine.uri(prefix)));
                }
                prefixes.clear();
                break;
            }
            max_candidate_prefixes = max_candidate_prefixes.max(prefixes.len());
            // only included prefixes in trace logs
            trace!(?prefixes, objects = ?objects.iter().map(|o| &o.key).collect::<Vec<_>>(), "scanning for part");
            debug!(%regex_so_far, new_part = %self.part_res[part_idx], prefix_count = prefixes.len(), object_count = objects.len(), "scanning for part");
            prefix_progress.set_position(prefixes.len() as u64);
            // We always want to scan for things including the last part,
            // finding more prefixes in it is guaranteed to be slower than
            // just searching because we have to do an api call to check each
            // prefix, instead of allowing aws to list them for us.
            match part {
                glob::Glob::Recursive => {
                    debug!("reached **, beginning bounded BFS expansion");
                    let initial =
                        match std::mem::replace(&mut prefixes, Stage::Unchecked(BTreeSet::new()))
                            .into_frontier(self.max_prefixes, &self.glob_through(part_idx))
                        {
                            Ok(initial) => initial,
                            Err(limit) => {
                                return Ok(self.stop_discovery(
                                    tx,
                                    &listed,
                                    objects,
                                    flushed,
                                    dir_matches,
                                    BTreeSet::new(),
                                    limit,
                                    max_candidate_prefixes,
                                ));
                            }
                        };
                    let roots = self
                        .expand_recursive_frontier(
                            &engine,
                            initial,
                            &listed,
                            &mut objects,
                            &mut max_candidate_prefixes,
                            tx.token(),
                        )
                        .await?;
                    max_candidate_prefixes = max_candidate_prefixes.max(roots.len());
                    listing_roots = Some(roots);
                    break;
                }
                // Any is the only place where we actually need to hit the
                // engine to scan for prefixes, everything else is either a
                // literal append or a regex filter
                glob::Glob::Any { .. } | glob::Glob::SyntheticAny => {
                    // `step_cost` decides: with `cross_delim` off an `Any`
                    // right after an `Any` doesn't scan, since the last
                    // scan already found every prefix it can match; with
                    // it on, a `?` or `[!x]` may have matched a level's
                    // closing delimiter, so it scans its viable prefixes.
                    let scan_might_help =
                        step_cost(prev_part, part, self.delimiter, self.cross_delim)
                            == StepCost::Scans;
                    // might have no prefixes if we only found objects before any prefixes
                    if scan_might_help && !prefixes.is_empty() {
                        debug!(part = %part.display(), "scanning for keys in an Any");
                        let (scan_tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

                        // Scanning spends requests, so it takes a checked
                        // frontier: an unchecked set is checked here.
                        let scanned = match std::mem::replace(
                            &mut prefixes,
                            Stage::Unchecked(BTreeSet::new()),
                        )
                        .into_frontier(self.max_prefixes, &self.glob_through(part_idx))
                        {
                            Ok(scanned) => scanned,
                            Err(limit) => {
                                return Ok(self.stop_discovery(
                                    tx,
                                    &listed,
                                    objects,
                                    flushed,
                                    dir_matches,
                                    BTreeSet::new(),
                                    limit,
                                    max_candidate_prefixes,
                                ));
                            }
                        };
                        let (scanned, carried) = split_reached(
                            scanned,
                            &format!("{regex_so_far}{}", self.part_res[part_idx]),
                        );
                        let spent = self.any_output_is_spent(part_idx);
                        // What this step lists, fixed before any request:
                        // within the step, coverage comes from these, so
                        // what is dropped and counted doesn't depend on
                        // the order the scans arrive in.
                        let roots = scan_roots(&scanned, self.delimiter);
                        // The roots whose scan returned `Ok`, recorded in
                        // `listed` when the step ends.
                        let mut listed_roots: BTreeSet<String> = BTreeSet::new();
                        let mut new_prefixes = Frontier::empty();
                        // Common prefixes no later step spends requests on.
                        let mut unchecked: BTreeSet<String> = BTreeSet::new();
                        // A carried prefix is what a scan of its parent
                        // already returned for this `Any`: it joins this
                        // step's output like any other scan result, and is
                        // checked before any request of this step is spent.
                        let mut carried = carried.into_set();
                        listed.drop_covered(&roots, &mut carried);
                        if !spent {
                            unchecked.extend(carried);
                        } else if let Err(limit) = new_prefixes.checked_extend(
                            carried.iter().cloned(),
                            self.max_prefixes,
                            &self.glob_through(part_idx),
                        ) {
                            return Ok(self.stop_discovery(
                                tx,
                                &listed,
                                objects,
                                flushed,
                                dir_matches,
                                carried,
                                limit,
                                max_candidate_prefixes,
                            ));
                        }
                        dir_matches.extend(self.scanned_dir_matches(scanned.as_set()));
                        let mut tasks = Vec::new();
                        let semaphore = Arc::new(Semaphore::new(self.max_parallelism));
                        let stage = tx.token().stage();
                        for prefix in roots.iter().cloned() {
                            let client_prefix = prefix.clone();
                            let delimiter = delimiter.clone();
                            let scan_tx = scan_tx.clone();
                            let permit = semaphore.clone().acquire_owned().await;
                            let mut engine = engine.clone();
                            let lost = Lost::Subtree(engine.uri(&client_prefix));

                            let asked_in = stage.clone();
                            let task = spawn_until_cancelled(stage.token(), lost, async move {
                                let scanned =
                                    engine.scan_prefixes(&client_prefix, &delimiter, None).await;
                                listing::end_if_no_answer(&asked_in, &scanned, || {
                                    Lost::Subtree(engine.uri(&client_prefix))
                                });
                                match scanned {
                                    Ok(results) => {
                                        let _ = scan_tx.send(Ok((prefix, results)));
                                    }
                                    Err(e) => {
                                        let _ = scan_tx.send(Err(e));
                                    }
                                }
                                drop(permit);
                            });
                            tasks.push(task);
                        }

                        drop(scan_tx);

                        while let Some(result) = rx.recv().await {
                            let (scanned_prefix, results) = match result {
                                Ok(r) => r,
                                Err(e) => {
                                    // This prefix's subtree is lost; the
                                    // error makes the run fail at the end.
                                    self.send_discovery_error(tx, &objects, &mut flushed, e);
                                    if tx.token().is_cancelled() {
                                        break;
                                    }
                                    continue;
                                }
                            };
                            let result_len = results.len();
                            trace!(
                                scanned_prefix,
                                scanned_results_count = result_len,
                                scanned_results = ?results,
                                "Scanning for any, got result from task"
                            );
                            if !objects_updated {
                                objects_updated = !results.objects.is_empty();
                            }
                            // A key a listed level covers was sent by that
                            // level's listing.
                            objects.extend(results.objects.into_iter().filter(|o| {
                                self.match_obj(o) && !listed.covers_key(&o.key, KeyPath::Scan)
                            }));
                            // A common prefix this step also lists beneath, or
                            // an earlier step listed, is covered: that
                            // listing's keys are in `objects` and its common
                            // prefixes in this step's output. Even a root
                            // whose scan failed covers within the step: its
                            // failure is reported, naming the lost subtree.
                            let mut found_prefixes: BTreeSet<String> =
                                results.prefixes.into_iter().collect();
                            listed.drop_covered(&roots, &mut found_prefixes);
                            listed_roots.insert(scanned_prefix);
                            if !spent {
                                unchecked.extend(found_prefixes);
                            } else if let Err(limit) = new_prefixes.checked_extend(
                                found_prefixes.iter().cloned(),
                                self.max_prefixes,
                                &self.glob_through(part_idx),
                            ) {
                                for task in tasks {
                                    task.abort();
                                }
                                let mut stopped = new_prefixes.into_set();
                                stopped.extend(found_prefixes);
                                return Ok(self.stop_discovery(
                                    tx,
                                    &listed,
                                    objects,
                                    flushed,
                                    dir_matches,
                                    stopped,
                                    limit,
                                    max_candidate_prefixes,
                                ));
                            }
                        }
                        prefixes = if spent {
                            Stage::Checked(new_prefixes)
                        } else {
                            Stage::Unchecked(unchecked)
                        };
                        listed.record(listed_roots);
                    }
                    max_candidate_prefixes = max_candidate_prefixes.max(prefixes.len());
                    if part.is_negated() {
                        // if this part is a negated character class then we should filter
                        let matcher =
                            Regex::new(&format!("{regex_so_far}{}", self.part_res[part_idx]))
                                .unwrap();
                        debug!(regex = %matcher.as_str(), "filtering for negated Any");
                        prefixes.retain(|p| matcher.is_match(p));
                    }
                }
                glob::Glob::Choice { allowed, .. } => {
                    // In an alternation we need to check for two cases:
                    // - we are verifying that the middle of the path matches
                    //   one of the alternatives -- this is just a regex filter
                    //
                    //   This happens when the previous part does _not_
                    //   with the delimiter.
                    //
                    // - we are constructing a new path component from the list of alternaives,
                    //   where we just join each alternative with the
                    //   delimiter.
                    //
                    //   This happens when the previous part ended with
                    //   the delimiter, or the pattern starts with an
                    //   alternation

                    // if there is no previous part
                    let is_simple_append = part_idx == 0;

                    if is_simple_append {
                        debug!(allowed = %allowed.join(","), "simple append");
                        let mut new_prefixes = BTreeSet::new();
                        for prefix in prefixes.as_set() {
                            for alt in allowed {
                                new_prefixes.insert(prefix_join(prefix, alt));
                            }
                        }
                        let mut candidates = match Frontier::checked(
                            new_prefixes,
                            self.max_prefixes,
                            &self.glob_through(part_idx),
                        ) {
                            Ok(candidates) => candidates,
                            Err(limit) => {
                                return Ok(self.stop_discovery(
                                    tx,
                                    &listed,
                                    objects,
                                    flushed,
                                    dir_matches,
                                    BTreeSet::new(),
                                    limit,
                                    max_candidate_prefixes,
                                ));
                            }
                        };
                        max_candidate_prefixes = max_candidate_prefixes.max(candidates.len());
                        let (found, errors) = check_prefixes(
                            &mut engine,
                            prefixes.as_set(),
                            &candidates,
                            self.max_parallelism,
                            tx.token(),
                        )
                        .await;
                        for e in errors {
                            self.send_discovery_error(tx, &objects, &mut flushed, e);
                        }
                        candidates.retain_found(&found);
                        prefixes = Stage::Checked(candidates);
                    } else {
                        let step =
                            ChoiceStep::new(&regex_so_far, &self.part_res[part_idx], allowed);
                        let continues =
                            step_cost(prev_part, part, self.delimiter, self.cross_delim)
                                == StepCost::ChecksOwn;
                        // A prefix is kept when the pattern through this
                        // part can end inside it, and continued when the
                        // pattern before this part can end exactly at it.
                        // Both can hold: `*{,:b}` keeps `a:` and builds
                        // `a:b`.
                        let mut new_prefixes = BTreeSet::new();
                        for prefix in prefixes.as_set() {
                            if step.keeps(prefix) {
                                new_prefixes.insert(prefix.clone());
                            }
                            if continues {
                                new_prefixes.extend(step.continuations(prefix));
                            } else {
                                // `step_cost`'s `Local` claims no head can
                                // end at this prefix's end; the property
                                // tests run with this check on.
                                debug_assert!(
                                    step.continuations(prefix).next().is_none(),
                                    "a Local Choice step would continue {prefix:?}",
                                );
                            }
                        }
                        // A prefix an earlier listing covers reaches only
                        // what that listing already reached. Only a
                        // continued candidate can be covered: the kept ones
                        // are the previous step's output, already dropped
                        // against every level listed so far.
                        let any_covered =
                            listed.drop_covered(&BTreeSet::new(), &mut new_prefixes) > 0;
                        debug_assert!(
                            continues || !any_covered,
                            "a Local Choice step dropped a covered prefix",
                        );
                        trace!(
                            continues,
                            any_covered,
                            ?new_prefixes,
                            "kept and continued prefixes"
                        );

                        if continues {
                            debug!("validating appends and filters");
                            trace!(new_prefixes = ?new_prefixes, new_prefix_count = new_prefixes.len(), "checking appended prefixes");
                            let mut candidates = match Frontier::checked(
                                new_prefixes,
                                self.max_prefixes,
                                &self.glob_through(part_idx),
                            ) {
                                Ok(candidates) => candidates,
                                Err(limit) => {
                                    return Ok(self.stop_discovery(
                                        tx,
                                        &listed,
                                        objects,
                                        flushed,
                                        dir_matches,
                                        BTreeSet::new(),
                                        limit,
                                        max_candidate_prefixes,
                                    ));
                                }
                            };
                            max_candidate_prefixes = max_candidate_prefixes.max(candidates.len());
                            let (found, errors) = check_prefixes(
                                &mut engine,
                                prefixes.as_set(),
                                &candidates,
                                self.max_parallelism,
                                tx.token(),
                            )
                            .await;
                            for e in errors {
                                self.send_discovery_error(tx, &objects, &mut flushed, e);
                            }
                            // With a candidate covered, the step ends with
                            // exactly what it found: the covered matches are
                            // already reached, and bringing back the previous
                            // set would only reach them again.
                            if found.is_empty() && !any_covered {
                                if objects.is_empty() {
                                    debug!("no prefixes matched and no objects exist");
                                    prefixes.clear();
                                    break;
                                }
                                // keep prior prefixes — we already have matched objects
                            } else {
                                candidates.retain_found(&found);
                                prefixes = Stage::Checked(candidates);
                            }
                        } else if !new_prefixes.is_empty() {
                            debug!("no appends, using new prefixes");
                            // Filtering only: `new_prefixes` is a subset.
                            prefixes.retain(|p| new_prefixes.contains(p));
                        } else {
                            debug!("everything was filtered out");
                            let glob_so_far = self.glob_through(part_idx);
                            let max_prefixes = if tracing::enabled!(tracing::Level::DEBUG) {
                                usize::MAX
                            } else {
                                20
                            };
                            let and_more = if prefixes.len() > max_prefixes {
                                format!(
                                    "\n  ...and {} more (run with --verbose to see all)",
                                    prefixes.len() - max_prefixes
                                )
                            } else {
                                String::new()
                            };

                            if !objects_updated || objects.is_empty() {
                                let debug_prefixes = (prefixes.as_set().iter().take(max_prefixes))
                                    .map(crate::stderr_capture::one_line)
                                    .join("\n  ");
                                progressln!(
                                    "Could not continue search in prefixes:\n  {}{}\
                                \n\n\
                                None of the above matched the pattern:\n  {glob_so_far}",
                                    debug_prefixes,
                                    and_more,
                                );
                                prefixes.clear();
                                break;
                            } else {
                                objects_updated = false;
                            }
                        }
                    }
                }
            }

            // clean up state-tracking
            regex_so_far.push_str(&self.part_res[part_idx]);

            prev_part = Some(part);
        }

        let mut candidates = match listing_roots {
            Some(roots) => roots,
            None => prefixes.into_set(),
        };
        if self.is_complete {
            // Every prefix in the final result must match the whole
            // pattern. The Any handler scans subprefixes and adds them all
            // without verifying, this is the last place we check.
            candidates.retain(|p| self.entity.is_match(p));
        }
        let HeldOutput {
            objects,
            directories,
        } = self.held_output(objects, flushed, dir_matches, BTreeSet::new());
        // `get_exact` reports each directory as a directory. A directory
        // that is also a candidate is one element of the union, so it goes
        // out once.
        candidates.extend(directories);
        let prefix_count = candidates.len();
        if !self.is_complete && prefix_count < self.min_prefixes {
            progressln!(
                "Discovered prefixes: {prefix_count:>5} -- see `s3glob help parallelism` if it feels like this run is too slow"
            );
        } else if self.is_complete {
            // For a complete pattern the result is objects found directly
            // during scanning plus candidate prefixes that get_exact will
            // resolve into objects and/or directories.
            let count = prefix_count + objects.len();
            progressln!("Discovered matches: {count:>5}");
        } else {
            progressln!("Discovered prefixes: {prefix_count:>5}");
        }
        Ok(PrefixSearchResult {
            prefixes: candidates.into_iter().collect(),
            objects,
            max_candidate_prefixes,
            listed,
        })
    }

    /// True if a later step will spend requests on the common prefixes the
    /// `Any` at `part_idx` finds, so its scan must check them as they
    /// arrive. ARCHITECTURE.md § *Discovery limits* has the rule.
    ///
    /// Walks the later parts by [`step_cost`]: the first that scans spends
    /// requests on them; the first that checks its own candidates, or the
    /// end of the pattern, means none will (`get_exact` sends
    /// delimiter-ending prefixes, which are all a scan finds, without a
    /// request).
    fn any_output_is_spent(&self, part_idx: usize) -> bool {
        let mut prev = &self.parts[part_idx];
        for part in &self.parts[part_idx + 1..] {
            match step_cost(Some(prev), part, self.delimiter, self.cross_delim) {
                StepCost::Scans => return true,
                StepCost::ChecksOwn => return false,
                StepCost::Local => {}
            }
            prev = part;
        }
        false
    }

    /// The pattern up to and including part `part_idx`.
    fn glob_through(&self, part_idx: usize) -> String {
        self.parts
            .iter()
            .take(part_idx + 1)
            .map(|p| p.raw())
            .join("")
    }

    /// The one decider of what discovery's held state becomes output.
    ///
    /// `objects[..flushed]` were already sent with a discovery error, so
    /// only the rest are returned. Directories are returned only for a
    /// complete pattern: the directory matches found by scans, and those
    /// of `stopped_scan_prefixes` (the common prefixes of a stopped step's
    /// finished scans) that match the whole pattern. A recursive pattern
    /// outputs no directory, at a stop or at the end.
    fn held_output(
        &self,
        mut objects: Vec<S3Object>,
        flushed: usize,
        dir_matches: BTreeSet<String>,
        stopped_scan_prefixes: BTreeSet<String>,
    ) -> HeldOutput {
        let objects = objects.split_off(flushed.min(objects.len()));
        let directories = if self.is_complete {
            dir_matches
                .into_iter()
                .chain(
                    stopped_scan_prefixes
                        .into_iter()
                        .filter(|p| self.entity.is_match(p)),
                )
                .collect()
        } else {
            BTreeSet::new()
        };
        HeldOutput {
            objects,
            directories,
        }
    }

    /// End discovery at a limit: send the held output, then the limit
    /// error, and leave the engine an empty frontier, so nothing stale is
    /// headed or listed and nothing goes out twice.
    #[expect(
        clippy::too_many_arguments,
        reason = "the held state of one find_prefixes call, moved in at its end"
    )]
    fn stop_discovery(
        &self,
        tx: &MatchSender,
        listed: &ListedLevels,
        objects: Vec<S3Object>,
        flushed: usize,
        dir_matches: BTreeSet<String>,
        stopped_scan_prefixes: BTreeSet<String>,
        limit: PrefixLimit,
        max_candidate_prefixes: usize,
    ) -> PrefixSearchResult {
        debug!(%limit, "discovery reached its limit");
        let HeldOutput {
            objects,
            directories,
        } = self.held_output(objects, flushed, dir_matches, stopped_scan_prefixes);
        let held: Vec<PrefixResult> = objects
            .into_iter()
            .map(PrefixResult::Object)
            .chain(directories.into_iter().map(PrefixResult::Prefix))
            .collect();
        if !held.is_empty() {
            tx.send_matches(held);
        }
        tx.send_limit(limit);
        PrefixSearchResult {
            prefixes: Vec::new(),
            objects: Vec::new(),
            max_candidate_prefixes,
            listed: listed.clone(),
        }
    }

    /// Send the matches discovery holds and has not sent yet, then `err`.
    ///
    /// The matches go first so that a fail-fast stop, which drops
    /// everything after the error, keeps what was found before it.
    fn send_discovery_error(
        &self,
        tx: &MatchSender,
        objects: &[S3Object],
        flushed: &mut usize,
        err: anyhow::Error,
    ) {
        let held = objects.get(*flushed..).unwrap_or_default();
        if !held.is_empty() {
            tx.send_matches(held.iter().cloned().map(PrefixResult::Object).collect());
        }
        *flushed = objects.len();
        tx.send_error(err);
    }

    /// Discover, then list what matches, sending everything through `tx`.
    ///
    /// The stream on `tx`'s receiver ends once every task of the run has
    /// finished or been cancelled.
    pub async fn get_objects<E: Engine + Clone>(
        &self,
        engine: E,
        tx: MatchSender,
    ) -> Result<ListResult> {
        let presult = self.find_prefixes(engine.clone(), &tx).await?;
        trace!(?presult.prefixes, "matcher generated prefixes");
        debug!(
            prefix_count = presult.prefixes.len(),
            "matcher generated prefixes"
        );
        let status = LiveStatus {
            total_objects: Arc::new(AtomicUsize::new(0)),
            seen_prefixes: Arc::new(AtomicUsize::new(0)),
        };
        let total_prefixes = presult.prefixes.len();
        let max_candidate_prefixes = presult.max_candidate_prefixes;
        let covered = presult.listed.counts();
        debug!(regex = %self.entity.debug_text(), "full regex");
        if tx.token().is_cancelled() {
            debug!("run stopped during discovery, listing nothing more");
            // Of a run that got no answer; any other is past sending.
            let found = presult.objects.into_iter();
            let mut matches: Vec<PrefixResult> = found
                .filter(|it| self.entity.is_match(&it.key))
                .map(PrefixResult::Object)
                .collect();
            for prefix in presult.prefixes {
                // As `get_exact`: a scan found it, so it is known to exist.
                if self.is_complete() && prefix.ends_with(self.delimiter) {
                    matches.push(PrefixResult::Prefix(prefix));
                } else {
                    tx.token().left(&Lost::Subtree(engine.uri(&prefix)));
                }
            }
            tx.send_matches(matches);
        } else {
            let permit = Arc::new(Semaphore::new(self.max_parallelism));
            if self.is_complete() {
                engine
                    .get_exact(presult, self.delimiter, &status, &self.entity, &tx, permit)
                    .await?;
            } else {
                engine
                    .get_all_children(presult, Arc::new(self.entity.clone()), &status, &tx, permit)
                    .await?;
            }
        }
        drop(tx);
        Ok(ListResult {
            totals: Totals {
                total_prefixes,
                max_candidate_prefixes,
                covered,
            },
            status,
        })
    }

    /// True if no further listing needs to be done by the caller
    pub fn is_complete(&self) -> bool {
        self.is_complete
    }

    /// The prefixes an `Any` part is about to scan that are directory
    /// matches of the whole pattern in their own right.
    ///
    /// Only a prefix ending in the delimiter qualifies. The scan of any
    /// other matching prefix `p` lists the key `p` and the common prefix
    /// `p/`, which reach the output that way.
    fn scanned_dir_matches<'a>(
        &'a self,
        scanned: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = String> + 'a {
        scanned
            .iter()
            .filter(|p| p.ends_with(self.delimiter) && self.entity.is_match(p))
            .cloned()
    }

    /// True if `obj`'s key matches the whole pattern.
    fn match_obj(&self, obj: &S3Object) -> bool {
        self.entity.is_match(&obj.key)
    }

    /// True if the `**` expansion should send `obj`: it matches, and no
    /// level an `Any` step listed covers it (that listing sent it).
    fn match_recursive_obj(&self, obj: &S3Object, listed: &ListedLevels) -> bool {
        self.match_obj(obj) && !listed.covers_key(&obj.key, KeyPath::Recursive)
    }

    /// Bounded BFS prefix expansion at a `**` glob component.
    ///
    /// Expands `initial` one directory level at a time until we reach
    /// `min_prefixes`, exhaust the frontier, or hit `max_prefixes`.
    /// Returns the final settled-plus-frontier set; any objects
    /// resolved along the way are appended to `objects`.
    ///
    /// Each round runs two phases per frontier prefix:
    ///   1. Probe with a single delimiter-less LIST (max_keys =
    ///      probe_max_keys). Non-truncated probes mean the prefix's
    ///      full content fits in one call; matching keys go to
    ///      `objects` and the prefix is dropped. Truncated probes
    ///      queue the prefix for phase 2.
    ///   2. Scan with delimiter and a max-prefixes cap. Truncated
    ///      scans (cap hit or flat-dense parent) settle the parent
    ///      for `get_all_children`. Leaf scans (truncated=false, no
    ///      sub-prefixes) forward their complete content like phase 1
    ///      and drop the prefix. Branch scans replace the parent
    ///      with sub-prefixes and carry direct objects forward.
    async fn expand_recursive_frontier<E: Engine + Clone>(
        &self,
        engine: &E,
        initial: Frontier,
        listed: &ListedLevels,
        objects: &mut Vec<S3Object>,
        max_candidate_prefixes: &mut usize,
        token: &RunToken,
    ) -> Result<BTreeSet<String>> {
        let delimiter = self.delimiter.to_string();
        let probe_max_keys = self.probe_max_keys;
        let mut settled: BTreeSet<String> = BTreeSet::new();
        let mut frontier = covering_prefixes(initial.into_set());

        while settled.len() + frontier.len() < self.min_prefixes && !frontier.is_empty() {
            debug!(
                settled_count = settled.len(),
                frontier_count = frontier.len(),
                min_prefixes = self.min_prefixes,
                "too few prefixes at **, expanding one directory level"
            );

            // Phase 1: parallel probe of the frontier.
            let probe_results = {
                let engine = engine.clone();
                fan_out_per_prefix(&frontier, self.max_parallelism, token, move |prefix| {
                    let mut engine = engine.clone();
                    let lost = Lost::Subtree(engine.uri(&prefix));
                    (lost, async move {
                        engine.probe_prefix(&prefix, probe_max_keys).await
                    })
                })
                .await
            };

            let mut to_scan = BTreeSet::new();
            for (prefix, result) in probe_results {
                let probe = match result {
                    Ok(probe) => probe,
                    // It is named as missing.
                    Err(e) if listing::no_answer(&e).is_some() => continue,
                    Err(e) => {
                        // Expansion only speeds up the listing: listing the
                        // whole prefix later loses nothing, and reports the
                        // error if the prefix is still failing.
                        warn!("{:#}; will list it without expanding", e);
                        settled.insert(prefix);
                        continue;
                    }
                };
                if probe.truncated {
                    to_scan.insert(prefix);
                } else {
                    // Sparse prefix: probe returned complete content.
                    objects.extend(
                        probe
                            .objects
                            .into_iter()
                            .filter(|o| self.match_recursive_obj(o, listed)),
                    );
                }
            }

            if to_scan.is_empty() {
                debug!("all frontier prefixes resolved by probe, stopping");
                frontier.clear();
                break;
            }

            // Phase 2: capped delimiter-aware scan of the dense prefixes.
            let scan_cap = self.max_parallelism;
            let scan_results = {
                let engine = engine.clone();
                let delimiter = delimiter.to_string();
                fan_out_per_prefix(&to_scan, self.max_parallelism, token, move |prefix| {
                    let mut engine = engine.clone();
                    let delimiter = delimiter.clone();
                    let lost = Lost::Subtree(engine.uri(&prefix));
                    let scan = async move {
                        engine
                            .scan_prefixes(&prefix, &delimiter, Some(scan_cap))
                            .await
                    };
                    (lost, scan)
                })
                .await
            };

            let mut new_frontier = BTreeSet::new();
            let mut made_progress = false;
            for (prefix, result) in scan_results {
                let scan_result = match result {
                    Ok(scan_result) => scan_result,
                    Err(e) if listing::no_answer(&e).is_some() => continue,
                    Err(e) => {
                        // See the probe phase above.
                        warn!("{:#}; will list it without expanding", e);
                        settled.insert(prefix);
                        continue;
                    }
                };
                if scan_result.truncated {
                    // Cap hit (too wide) or page-budget exhausted
                    // looking for non-existent sub-prefixes. Either
                    // way, parallel expansion isn't worth it; hand the
                    // parent to get_all_children.
                    debug!(
                        %prefix,
                        sub_prefix_count = scan_result.prefixes.len(),
                        "scan truncated, falling back to parent listing"
                    );
                    settled.insert(prefix);
                } else if scan_result.prefixes.is_empty() {
                    // True leaf with complete content: forward objects
                    // like the probe-resolved sparse path, skipping
                    // the get_all_children re-list entirely.
                    objects.extend(
                        scan_result
                            .objects
                            .into_iter()
                            .filter(|o| self.match_recursive_obj(o, listed)),
                    );
                } else {
                    made_progress = true;
                    new_frontier.extend(scan_result.prefixes);
                    // Direct objects at a branch prefix would be lost
                    // when we drop the parent in favor of its children.
                    // Carry them forward.
                    objects.extend(
                        scan_result
                            .objects
                            .into_iter()
                            .filter(|o| self.match_recursive_obj(o, listed)),
                    );
                }
            }

            if !made_progress {
                debug!("no sub-directories found during ** expansion, stopping");
                frontier.clear();
                break;
            }

            let total_after = settled.len() + new_frontier.len();
            *max_candidate_prefixes = (*max_candidate_prefixes).max(total_after);

            if total_after > self.max_prefixes.get() {
                let cap = self.max_prefixes;
                warn!(
                    new_prefix_count = total_after,
                    "found more than {cap} prefixes during ** expansion, stopping"
                );
                frontier = new_frontier;
                break;
            }

            frontier = new_frontier;
        }

        Ok(settled.into_iter().chain(frontier).collect())
    }

    /// Set the BFS target prefix count at `**`.
    ///
    /// The expansion loop runs while `settled + frontier < min_prefixes`.
    /// Setting this to `0` (or any value the initial frontier already
    /// exceeds) skips the loop entirely, so the `**` falls straight
    /// through to a single-prefix recursive listing in
    /// `get_all_children`.
    pub(in crate::glob_matcher) fn set_min_prefixes(&mut self, min_prefixes: usize) {
        self.min_prefixes = min_prefixes;
    }

    #[cfg(test)]
    fn set_probe_max_keys(&mut self, probe_max_keys: i32) {
        self.probe_max_keys = probe_max_keys;
    }

    /// Set the discovery limit: a step that would expand the frontier to
    /// more than this many prefixes stops discovery with a [`PrefixLimit`].
    pub(in crate::glob_matcher) fn set_max_prefixes(&mut self, max_prefixes: NonZeroUsize) {
        self.max_prefixes = max_prefixes;
    }
}

/// Run `make` over each prefix in parallel, bounded by
/// `max_parallelism`, and return one `(prefix, Result)` per input that
/// finished before `token` fired.
///
/// `make` is called once per prefix with the owned `String` and must
/// produce what that prefix's task would lose if it panicked, and a
/// `Send + 'static` future — the helper does the spawning and
/// `Semaphore`-bounded channel collection.
async fn fan_out_per_prefix<T, F, Fut>(
    prefixes: &BTreeSet<String>,
    max_parallelism: usize,
    token: &RunToken,
    mut make: F,
) -> Vec<(String, Result<T>)>
where
    F: FnMut(String) -> (Lost, Fut),
    Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    if prefixes.is_empty() {
        return Vec::new();
    }
    let (tx, mut rx) = tokio::sync::mpsc::channel(prefixes.len());
    let semaphore = Arc::new(Semaphore::new(max_parallelism));
    let stage = token.stage();
    for prefix in prefixes {
        let prefix = prefix.clone();
        let tx = tx.clone();
        let permit = semaphore.clone().acquire_owned().await;
        let (lost, fut) = make(prefix.clone());
        let (asked_in, name) = (stage.clone(), lost.clone());
        spawn_until_cancelled(stage.token(), lost, async move {
            let result = fut.await;
            listing::end_if_no_answer(&asked_in, &result, || name);
            drop(permit);
            let _ = tx.send((prefix, result)).await;
        });
    }
    drop(tx);
    let mut out = Vec::with_capacity(prefixes.len());
    while let Some(item) = rx.recv().await {
        out.push(item);
    }
    out
}

/// The `new_prefixes` that exist, and the checks that failed.
async fn check_prefixes(
    engine: &mut (impl Engine + Clone),
    prefixes: &BTreeSet<String>,
    candidates: &Frontier,
    max_parallelism: usize,
    token: &RunToken,
) -> (BTreeSet<String>, Vec<anyhow::Error>) {
    let new_prefixes = candidates.as_set().clone();
    if prefixes.is_empty() || new_prefixes.is_empty() {
        debug!("check_prefixes called with no prefixes to build off of or none to check");
        return (BTreeSet::new(), Vec::new());
    }
    let stage = token.stage();
    let checked = engine
        .check_prefixes(new_prefixes.clone(), max_parallelism, &stage)
        .await;
    if let Some(message) = missing_prefixes_message(
        prefixes,
        &new_prefixes,
        &checked.found,
        &checked.errors,
        stage.token(),
    ) {
        progressln!("{message}");
    }
    (checked.found, checked.errors)
}

/// The "do not exist" report, when every checked prefix came back absent.
/// None when a check failed (we can't claim the prefixes don't exist) or
/// the run or its stage has stopped (a cancelled check finds nothing, which says
/// nothing about the bucket).
fn missing_prefixes_message(
    prefixes: &BTreeSet<String>,
    new_prefixes: &BTreeSet<String>,
    found: &BTreeSet<String>,
    errors: &[anyhow::Error],
    token: &RunToken,
) -> Option<String> {
    if !found.is_empty() || !errors.is_empty() || token.is_cancelled() {
        return None;
    }
    let mut message = vec!["Searched for prefixes do not exist in the bucket:".to_string()];
    let new_prefixes = new_prefixes.iter().collect::<Vec<_>>();
    let mut new_idx = 0;
    for prefix in prefixes {
        message.push(format!("  {}", crate::stderr_capture::one_line(prefix)));
        let mut new_prefix = new_prefixes.get(new_idx);
        while new_prefix.is_some()
            && &prefix <= new_prefix.unwrap()
            && new_prefix.unwrap().starts_with(prefix)
        {
            message.push(format!(
                "    INVALID: {}",
                crate::stderr_capture::one_line(&new_prefixes[new_idx][prefix.len()..])
            ));
            new_idx += 1;
            new_prefix = new_prefixes.get(new_idx);
        }
    }
    Some(message.join("\n"))
}

/// Each part's regex, in order: the one rendering [`EntityMatcher`] and
/// discovery's partial regexes are built from. ARCHITECTURE.md § *Glob
/// semantics* has the rule.
///
/// Reads the whole `parts`, never a truncated slice: whether a `*` is a
/// whole component depends on the part after it. A whole `*` (see
/// [`is_whole_component`]) matches one or more non-delimiter characters.
/// A delimiter right after `**` is optional, so `**/*.txt` also matches
/// `x.txt`.
fn part_regexes(parts: &[glob::Glob], delimiter: char, cross_delim: bool) -> Vec<String> {
    let d = delimiter.to_string();
    parts
        .iter()
        .enumerate()
        .map(|(i, part)| {
            if i > 0 && parts[i - 1].is_recursive() && part.is(&d) {
                format!("{}?", glob::literal_regex(&d))
            } else if is_whole_component(parts, i, delimiter) {
                format!("{}+", glob::not_in_regex([delimiter]))
            } else {
                part.re_string(&d, cross_delim)
            }
        })
        .collect()
}

/// True if `parts[i]` is a `*` (written, or the `SyntheticAny` after a
/// trailing delimiter) with a boundary on each side in the parsed parts,
/// so it may not match an empty component.
///
/// A left boundary is the pattern's start or a `Choice` whose every
/// alternative ends with the delimiter (or is empty, with the `Choice`
/// starting the pattern). A right boundary is the pattern's end or a
/// `Choice` whose every alternative starts with the delimiter (or is
/// empty, with the `Choice` ending the pattern). A `Choice` with mixed
/// alternatives is not a boundary: deciding per alternative would need
/// lookaround, which the regex crate lacks. `?` and `[!x]` are `Any`
/// parts, never boundaries, even when `cross_delim` lets them match the
/// delimiter. The `SyntheticAny` after `**/` is exempt, so `a/**/` reads
/// as `a/**` and still matches a folder marker `a/`.
fn is_whole_component(parts: &[glob::Glob], i: usize, delimiter: char) -> bool {
    let is_star = match &parts[i] {
        glob::Glob::Any { raw, not: None } => raw == "*",
        glob::Glob::SyntheticAny => {
            !(i >= 2 && parts[i - 2].is_recursive() && parts[i - 1].is(&delimiter.to_string()))
        }
        glob::Glob::Any { not: Some(_), .. }
        | glob::Glob::Choice { .. }
        | glob::Glob::Recursive => false,
    };
    let left = i == 0
        || matches!(&parts[i - 1], glob::Glob::Choice { allowed, .. }
            if allowed.iter().all(|a| a.ends_with(delimiter) || (a.is_empty() && i == 1)));
    let right = i + 1 == parts.len()
        || matches!(&parts[i + 1], glob::Glob::Choice { allowed, .. }
            if allowed.iter().all(|a| a.starts_with(delimiter) || (a.is_empty() && i + 2 == parts.len())));
    is_star && left && right
}

/// What a discovery step spends requests on, given the part before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepCost {
    /// One request or more per prefix of the frontier it consumes: a
    /// scanning `Any`, or `**`.
    Scans,
    /// Builds candidates locally and spends one existence check per
    /// candidate: a simple append (a `Choice` at part 0), or a `Choice`
    /// after part 0 that continues prefixes.
    ChecksOwn,
    /// Nothing: an `Any` right after an `Any` with `cross_delim` off (it
    /// doesn't scan), or a filter-only `Choice`.
    Local,
}

/// The one classifier of discovery steps by cost; `prev` is `None` at
/// part 0. ARCHITECTURE.md § *Discovery limits* has the table and why
/// `cross_delim` changes it.
fn step_cost(prev: Option<&Glob>, part: &Glob, delimiter: char, cross_delim: bool) -> StepCost {
    match (prev, part) {
        (_, Glob::Recursive) => StepCost::Scans,
        (Some(Glob::Any { .. }), Glob::Any { .. } | Glob::SyntheticAny) => {
            if cross_delim {
                StepCost::Scans
            } else {
                StepCost::Local
            }
        }
        (_, Glob::Any { .. } | Glob::SyntheticAny) => StepCost::Scans,
        (None, Glob::Choice { .. }) => StepCost::ChecksOwn,
        (Some(prev), Glob::Choice { allowed, .. }) => {
            if allowed
                .iter()
                .any(|alt| continues_past_a_delimiter(alt, delimiter))
                || can_match_the_delimiter(prev, delimiter, cross_delim)
            {
                StepCost::ChecksOwn
            } else {
                StepCost::Local
            }
        }
    }
}

/// True if `part` alone can match the delimiter: with `cross_delim` on,
/// a `?` or a negated class that doesn't name it.
fn can_match_the_delimiter(part: &Glob, delimiter: char, cross_delim: bool) -> bool {
    let re = format!(
        "^(?:{})$",
        part.re_string(&delimiter.to_string(), cross_delim)
    );
    // The full pattern regex is built from these strings, a whole `*`
    // narrowed to `[^d]+`, so this builds. If it ever doesn't, the answer is
    // "can match": that makes the next `Choice` continue prefixes, which costs
    // checks, where "can't" would let a `Local` step drop matches.
    Regex::new(&re).map_or(true, |re| re.is_match(&delimiter.to_string()))
}

/// True if `alt` holds a delimiter with text after it.
///
/// A `Choice` after part 0 continues a prefix `p` only where the pattern
/// before it ends exactly at `p`'s end, partway into an alternative
/// ([`ChoiceStep::continuations`]). The prefixes it consumes end in the
/// delimiter, as every scan's common prefixes do, so that point is just
/// after a delimiter of the alternative, unless the part before the
/// `Choice` matched that delimiter itself and the head is empty
/// ([`can_match_the_delimiter`], with `cross_delim` on).
fn continues_past_a_delimiter(alt: &str, delimiter: char) -> bool {
    alt.find(delimiter)
        .is_some_and(|i| i + delimiter.len_utf8() < alt.len())
}

/// The one decider of what a `Choice` after part 0 makes of each prefix
/// it consumes. ARCHITECTURE.md § *Discovery limits* has the rule.
struct ChoiceStep<'a> {
    /// The pattern through this part, matched against a prefix of `p`.
    through: Regex,
    /// The pattern before this part, matched against all of a head of `p`.
    before: Regex,
    allowed: &'a [String],
}

impl<'a> ChoiceStep<'a> {
    /// `regex_before` is the anchored regex for the parts before this one,
    /// `part_re` this part's regex, both in the same `cross_delim`
    /// encoding.
    fn new(regex_before: &str, part_re: &str, allowed: &'a [String]) -> Self {
        Self {
            through: Regex::new(&format!("{regex_before}{part_re}"))
                .expect("whole parts of the full pattern regex, which `parse` compiled"),
            before: Regex::new(&format!("{regex_before}$"))
                .expect("whole parts of the full pattern regex, which `parse` compiled, then `$`"),
            allowed,
        }
    }

    /// True if the pattern through this part can end within `p`, so `p`
    /// stays as it is and later parts match the rest of it.
    fn keeps(&self, p: &str) -> bool {
        self.through.is_match(p)
    }

    /// The candidates that continue `p`: for each alternative `alt` split
    /// into a head and a non-empty tail where `p` ends with the head and
    /// the pattern before this part matches the rest of `p` in full,
    /// `p` + tail. That is the pattern before this part ending exactly at
    /// `p`'s end, partway into `alt`, wherever an earlier scan left the
    /// end of `p`.
    fn continuations<'p>(&'p self, p: &'p str) -> impl Iterator<Item = String> + 'p {
        self.allowed.iter().flat_map(move |alt| {
            alt.char_indices().filter_map(move |(split, _)| {
                let (head, tail) = alt.split_at(split);
                let rest = p.strip_suffix(head)?;
                self.before.is_match(rest).then(|| prefix_join(p, tail))
            })
        })
    }
}

/// Splits the frontier a scanning `Any` is about to list into the
/// prefixes it lists beneath and the ones it carries through unscanned.
///
/// The rule: the `Any` lists beneath `p` iff `p` is *viable* for the
/// pattern through this `Any` (`regex_through_any`, built with the same
/// `cross_delim` encoding as the rest of discovery): some string that
/// starts with `p`, `p` itself included, matches it in full. Otherwise
/// every match of this `Any` ends strictly inside `p`, and `p` is carried
/// as this step's output. That happens when an earlier scan returned a
/// whole level, delimiter included, and a filter since then matched only
/// its start: in `*d*/a/c` the first `*` returns `xdy/`, the `d` keeps
/// it, and the second `*` matches within `xdy`; listing beneath `xdy/`
/// would look one level too deep.
///
/// Viability is closed under prefixes (a prefix of a viable string is
/// viable), so no scanned prefix extends a carried one, and no key is
/// reached twice. [`AnyViability`] decides it; when it can't, the prefix
/// is listed.
fn split_reached(frontier: Frontier, regex_through_any: &str) -> (Frontier, Frontier) {
    let mut viability = AnyViability::new(regex_through_any);
    let carried_set: BTreeSet<String> = frontier
        .as_set()
        .iter()
        .filter(|p| !viability.any_must_list(p))
        .cloned()
        .collect();
    let mut scanned = frontier.clone();
    scanned.retain(|p| !carried_set.contains(p));
    let mut carried = frontier;
    carried.retain(|p| carried_set.contains(p));
    (scanned, carried)
}

/// The most memory one scanning step's viability DFA may hold.
const VIABILITY_CACHE_BYTES: usize = 1 << 20;

/// Decides whether a scanning `Any` lists beneath a prefix: a lazy DFA
/// for the pattern through the `Any`, built once per scanning step.
///
/// The DFA is lazy, with a bounded cache that is never cleared mid-walk, because
/// a run of `?` makes a full DFA grow exponentially. When the DFA can't
/// be built, or its cache is full, the answer is "list": listing beneath
/// a prefix is what discovery did before carrying existed, and it is
/// never wrong, only one level deeper than needed.
struct AnyViability {
    /// `None` when the DFA could not be built.
    lazy: Option<(hybrid::dfa::DFA, hybrid::dfa::Cache)>,
}

/// The lazy DFA can't decide this prefix within its cache.
struct GaveUp;

impl AnyViability {
    fn new(regex_through_any: &str) -> Self {
        Self::with_cache_capacity(regex_through_any, VIABILITY_CACHE_BYTES)
    }

    fn with_cache_capacity(regex_through_any: &str, cache_bytes: usize) -> Self {
        let built = hybrid::dfa::DFA::builder()
            .configure(
                hybrid::dfa::DFA::config()
                    // `All` keeps every match state reachable, so a state
                    // after a match still leads on to longer matches.
                    .match_kind(MatchKind::All)
                    .cache_capacity(cache_bytes)
                    // Give up instead of clearing: a clear would
                    // invalidate the states a walk holds.
                    .minimum_cache_clear_count(Some(0))
                    .minimum_bytes_per_state(None)
                    // A cache too small for even the first states gives
                    // up too, rather than failing the build.
                    .skip_cache_capacity_check(true),
            )
            .build(regex_through_any);
        let lazy = match built {
            Ok(dfa) => {
                let cache = dfa.create_cache();
                Some((dfa, cache))
            }
            Err(e) => {
                debug!(%e, regex = regex_through_any, "no viability DFA; listing every prefix");
                None
            }
        };
        Self { lazy }
    }

    /// True iff the `Any` lists beneath `p`: some string starting with `p`
    /// (`p` included) matches the pattern through this `Any` in full, or
    /// the DFA can't tell.
    fn any_must_list(&mut self, p: &str) -> bool {
        let Some((dfa, cache)) = &mut self.lazy else {
            return true;
        };
        match Self::viable(dfa, cache, p) {
            Ok(viable) => viable,
            Err(GaveUp) => {
                debug!(prefix = p, "viability DFA cache full; listing");
                cache.reset(dfa);
                true
            }
        }
    }

    fn viable(
        dfa: &hybrid::dfa::DFA,
        cache: &mut hybrid::dfa::Cache,
        p: &str,
    ) -> Result<bool, GaveUp> {
        let mut sid = dfa
            .start_state_forward(cache, &Input::new(p).anchored(Anchored::Yes))
            .map_err(|_| GaveUp)?;
        for b in p.bytes() {
            sid = dfa.next_state(cache, sid, b).map_err(|_| GaveUp)?;
            if sid.is_dead() {
                return Ok(false);
            }
        }
        // A DFA reports a match one byte late: `p` itself matches iff the
        // end-of-input transition is a match state. An extension can match
        // iff some byte leads to a live state: every state of a DFA built
        // from a Thompson NFA other than the dead one still reaches a
        // match, since each NFA state lies on a path to one.
        if dfa
            .next_eoi_state(cache, sid)
            .map_err(|_| GaveUp)?
            .is_match()
        {
            return Ok(true);
        }
        for b in 0..=u8::MAX {
            if !dfa.next_state(cache, sid, b).map_err(|_| GaveUp)?.is_dead() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The prefixes an `Any` part scans, so that each key and common prefix
/// at that level is listed once.
///
/// A delimited listing of `p` covers that of `p` + `x` when `x` holds no
/// delimiter ([`listed::level_covers`]): every key under `p` + `x` rolls up
/// to the same entry under `p`. Such a `p` + `x` is dropped. An extension
/// holding the delimiter lists a level further down and is kept. The
/// result is fixed before any request, and is what covers within the step.
fn scan_roots(frontier: &Frontier, delimiter: char) -> BTreeSet<String> {
    let prefixes = frontier.as_set();
    prefixes
        .iter()
        .filter(|p| !listed::level_covers(prefixes, p, delimiter, true))
        .cloned()
        .collect()
}

/// The prefixes to list in full, so that each key under them is listed
/// once: any prefix that extends another in the set is dropped, since
/// listing the shorter one lists everything under the longer one.
fn covering_prefixes(prefixes: BTreeSet<String>) -> BTreeSet<String> {
    let mut covering: BTreeSet<String> = BTreeSet::new();
    // In sorted order a prefix comes before every string that extends it,
    // and those come before any string that doesn't.
    let mut last: Option<String> = None;
    for p in prefixes {
        if last.as_ref().is_some_and(|l| p.starts_with(l.as_str())) {
            continue;
        }
        last = Some(p.clone());
        covering.insert(p);
    }
    covering
}

fn prefix_join(prefix: &str, alt: &str) -> String {
    format!("{prefix}{alt}")
}
// Final listing code

/// One message on a run's match stream.
///
/// An `Err` means some part of the keyspace could not be listed, so the
/// stream as a whole is incomplete. Whether listing continues past it is
/// the run's `RunControl`'s decision; the consumer reads to the end.
pub(crate) type MatchBatch = Result<Vec<PrefixResult>, ListingError>;

/// Why part of a run's keyspace was not listed.
#[derive(Debug)]
pub enum ListingError {
    /// A request failed.
    Request(anyhow::Error),
    /// Discovery stopped at its prefix limit.
    PrefixLimit(PrefixLimit),
}

impl fmt::Display for ListingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(e) if f.alternate() => write!(f, "{e:#}"),
            Self::Request(e) => write!(f, "{e}"),
            Self::PrefixLimit(limit) => write!(f, "{limit}"),
        }
    }
}

impl std::error::Error for ListingError {}

/// The only way a matcher run's producers send matches and errors.
///
/// Built from the run's [`RunControl`]: each error is reported to it as a
/// listing failure, and nothing is forwarded once it says the listing has
/// stopped, so the error that stopped it is the last item.
#[derive(Clone)]
pub struct MatchSender {
    tx: UnboundedSender<MatchBatch>,
    control: RunControl,
}

impl MatchSender {
    pub fn channel(control: &RunControl) -> (Self, UnboundedReceiver<MatchBatch>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        (
            Self {
                tx,
                control: control.clone(),
            },
            rx,
        )
    }

    pub(crate) fn send_matches(&self, matches: Vec<PrefixResult>) {
        self.control.forward_while_listing(|| {
            // A closed receiver is handled below.
            let _ = self.tx.send(Ok(matches));
        });
        self.cancel_if_reader_gone();
    }

    pub(crate) fn send_error(&self, err: anyhow::Error) {
        // The run's end says it, once for all requests, with what is missing
        // (`listing::end_if_no_answer`).
        if let Some(since) = listing::no_answer(&err) {
            self.control.lacks_an_answer(since);
            return;
        }
        self.control.report_and_forward(FailureKind::Listing, || {
            // A closed receiver is handled below.
            let _ = self.tx.send(Err(ListingError::Request(err)));
        });
        self.cancel_if_reader_gone();
    }

    /// Report that discovery stopped at its limit. To `RunControl` it is a
    /// listing failure like any other.
    pub(crate) fn send_limit(&self, limit: PrefixLimit) {
        self.control.report_and_forward(FailureKind::Listing, || {
            // A closed receiver is handled below.
            let _ = self.tx.send(Err(ListingError::PrefixLimit(limit)));
        });
        self.cancel_if_reader_gone();
    }

    /// The reader going away (e.g. `ls | head` closing stdout) is an
    /// outside cancel: nobody will read what the run finds.
    fn cancel_if_reader_gone(&self) {
        if self.tx.is_closed() {
            self.control.cancel();
        }
    }

    /// The listing token every matcher task runs on.
    pub(crate) fn token(&self) -> &RunToken {
        self.control.listing_token()
    }
}

#[derive(Debug)]
pub enum PrefixResult {
    Object(S3Object),
    Prefix(String),
}

impl PrefixResult {
    pub fn kind(&self) -> String {
        match self {
            Self::Object(_) => "OBJ".to_owned(),
            Self::Prefix(_) => "PRE".to_owned(),
        }
    }
    pub fn key(&self) -> String {
        match self {
            Self::Object(obj) => obj.key.clone(),
            Self::Prefix(prefix) => prefix.clone(),
        }
    }
}

pub struct ListResult {
    pub status: LiveStatus,
    pub totals: Totals,
}

pub struct Totals {
    pub total_prefixes: usize,
    /// Carried through from [`PrefixSearchResult::max_candidate_prefixes`].
    pub max_candidate_prefixes: usize,
    /// What coverage dropped over the run ([`ListedLevels`]).
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "read by the population guard in the tests")
    )]
    pub(crate) covered: Arc<CoverCounts>,
}

pub struct LiveStatus {
    pub total_objects: Arc<AtomicUsize>,
    pub seen_prefixes: Arc<AtomicUsize>,
}

/// A run made for a test, and its match stream.
#[cfg(test)]
pub(crate) struct TestRun {
    pub(crate) rx: UnboundedReceiver<MatchBatch>,
    /// [`Totals::max_candidate_prefixes`] of the run.
    pub(crate) max_candidate_prefixes: usize,
    /// [`Totals::covered`] of the run, complete once `rx` has ended.
    pub(crate) covered: Arc<CoverCounts>,
}

#[cfg(test)]
impl S3GlobMatcher {
    /// [`Self::find_prefixes`] in a keep-going run whose stream nobody reads.
    pub(crate) async fn find_prefixes_keep_going(
        &self,
        engine: impl Engine + Clone,
    ) -> Result<PrefixSearchResult> {
        let control = RunControl::new(crate::run_control::ErrorPolicy::KeepGoing);
        let (tx, _rx) = MatchSender::channel(&control);
        self.find_prefixes(engine, &tx).await
    }

    /// [`Self::get_objects`] in a fresh run under `policy`.
    pub(crate) async fn get_objects_with<E: Engine + Clone>(
        &self,
        engine: E,
        policy: crate::run_control::ErrorPolicy,
    ) -> Result<TestRun> {
        let control = RunControl::new(policy);
        let (tx, rx) = MatchSender::channel(&control);
        let result = self.get_objects(engine, tx).await?;
        Ok(TestRun {
            rx,
            max_candidate_prefixes: result.totals.max_candidate_prefixes,
            covered: result.totals.covered,
        })
    }

    pub(crate) async fn get_objects_keep_going<E: Engine + Clone>(
        &self,
        engine: E,
    ) -> Result<TestRun> {
        self.get_objects_with(engine, crate::run_control::ErrorPolicy::KeepGoing)
            .await
    }
}

#[cfg(test)]
mod tests {
    use assert2::{assert, check};

    /// The control: a viable prefix is listed and one that reaches past
    /// the `Any` is carried.
    #[test]
    fn viability_carries_a_prefix_past_the_any() {
        let mut v = AnyViability::new("^[^/]*d[^/]*");
        assert!(v.any_must_list("xd"));
        assert!(!v.any_must_list("xdy/"));
    }

    /// With no DFA, every prefix is listed, as before carrying existed.
    #[test]
    fn viability_lists_when_the_dfa_cannot_be_built() {
        let mut v = AnyViability::new("(");
        assert!(v.lazy.is_none());
        assert!(v.any_must_list("xdy/"));
    }

    /// A DFA whose cache can't hold the walk gives up, and the prefix is
    /// listed.
    #[test]
    fn viability_lists_when_the_dfa_cache_is_full() {
        let mut v = AnyViability::with_cache_capacity("^[^/]*d[^/]*", 0);
        assert!(v.lazy.is_some());
        assert!(v.any_must_list("xdy/"));
    }

    use super::*;
    use crate::assert_scanner_part;
    use crate::glob_matcher::engine::MockS3Engine;
    use crate::listing::Direct;
    use crate::listing::fake::{FakeKeyspace, FakeRequest};
    use crate::logging::setup_logging;
    use tracing::info;

    //
    // find_prefixes tests
    //

    #[tokio::test]
    async fn test_find_prefixes_literal() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/foo/bar".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec!["src/foo/bar".to_string()]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/foo/bar"]);
        let e: &[(&str, &str)] = &[];
        engine.assert_calls(e);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_alternation_no_any() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/{foo,bar}/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/foo/baz".to_string(),
            "src/bar/baz".to_string(),
            "src/qux/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/bar/baz", "src/foo/baz"]);
        let e: &[(&str, &str)] = &[];
        engine.assert_calls(e);
        Ok(())
    }

    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: a test diagnostic print"
    )]
    #[tokio::test]
    async fn test_find_prefixes_alternation_with_any() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/{foo,bar}*/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        println!("scanner_parts for {}:\n{:?}", scanner.raw, scanner.parts);
        let engine = MockS3Engine::new(vec![
            "src/foo/baz".to_string(),
            "src/bar/baz".to_string(),
            "src/foo-quux/baz".to_string(),
            "src/qux/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("src/bar", "/"), ("src/foo", "/")]);
        assert!(prefixes == vec!["src/bar/baz", "src/foo-quux/baz", "src/foo/baz"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_star() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/*/main.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/foo/main.rs".to_string(),
            "src/bar/main.rs".to_string(),
            "src/baz/other.rs".to_string(),
        ]);
        info!(?engine.paths);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/bar/main.rs", "src/foo/main.rs"]);
        engine.assert_calls(&[("src/", "/")]);
        Ok(())
    }

    /// Drain a `get_objects` stream into (matched keys, error count).
    async fn collect_list(mut result: TestRun) -> (Vec<String>, usize) {
        let mut keys = Vec::new();
        let mut errors = 0;
        while let Some(batch) = result.rx.recv().await {
            match batch {
                Ok(batch) => keys.extend(batch.into_iter().map(|r| r.key())),
                Err(_) => errors += 1,
            }
        }
        keys.sort();
        (keys, errors)
    }

    /// A failed page in the middle of a fan-out listing reaches the
    /// consumer as an error, after the matches from the pages before it.
    #[tokio::test]
    async fn real_engine_forwards_a_failed_page_after_earlier_pages() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/**".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let fake = FakeKeyspace::new(["src/a/x.rs", "src/b/x.rs", "src/c/x.rs"], 1);
        fake.fail_page("src/", None, None, 1);

        let (keys, errors) = collect_list(
            scanner
                .get_objects_keep_going(S3Engine::new(Direct::new(fake)))
                .await?,
        )
        .await;
        assert!(keys == vec!["src/a/x.rs"]);
        assert!(errors == 1);
        Ok(())
    }

    fn three_dirs() -> MockS3Engine {
        MockS3Engine::new(vec![
            "src/a/x.rs".to_string(),
            "src/b/x.rs".to_string(),
            "src/c/x.rs".to_string(),
        ])
    }

    #[tokio::test]
    async fn test_discovery_scan_failure_keeps_going() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let scanner = S3GlobMatcher::parse("src/*/*.rs".to_string(), "/", false)?;
        let engine = three_dirs().with_failures(["src/b/"]);

        let (keys, errors) = collect_list(scanner.get_objects_keep_going(engine).await?).await;
        // src/b/ is lost and reported; the rest is still found.
        assert!(keys == vec!["src/a/x.rs", "src/c/x.rs"]);
        assert!(errors == 1);
        Ok(())
    }

    /// A root whose scan failed covers nothing for later steps: in
    /// `{c,cc/c}*/**` the `*`'s scan of `cc/c` fails, and the `**` listing
    /// of `cc/` still finds `cc/cd`, a key in `cc/c`'s level.
    #[tokio::test]
    async fn test_a_failed_scan_covers_nothing_later() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let scanner = S3GlobMatcher::parse("{c,cc/c}*/**".to_string(), "/", false)?;
        let engine = MockS3Engine::new(vec!["cc/c/a".to_string(), "cc/cd".to_string()])
            .with_scan_failures(["cc/c"]);

        let (keys, errors) = collect_list(scanner.get_objects_keep_going(engine).await?).await;
        assert!(keys == vec!["cc/c/a", "cc/cd"], "{keys:?}");
        assert!(errors == 1);
        Ok(())
    }

    /// The `**` expansion drops a key a listed level covers: in
    /// `{c,cc/c}*/**` the probe of `cc/` returns `cc/cd`, which the `*`'s
    /// scan of `cc/c` already sent.
    #[tokio::test]
    async fn test_the_recursive_expansion_drops_covered_keys() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let scanner = S3GlobMatcher::parse("{c,cc/c}*/**".to_string(), "/", false)?;
        let engine = MockS3Engine::new(vec!["cc/c/a".to_string(), "cc/cd".to_string()]);

        let (keys, errors) =
            collect_list(scanner.get_objects_keep_going(engine.clone()).await?).await;
        assert!(keys == vec!["cc/c/a", "cc/cd"], "{keys:?}");
        assert!(errors == 0);
        let probes = engine.probe_calls.lock().unwrap();
        assert!(probes.iter().any(|(p, _)| p == "cc/"), "{probes:?}");
        Ok(())
    }

    /// An appends step whose candidates are all covered, or checked and not
    /// found, ends with an empty frontier rather than the previous one: in
    /// `{c,cc/c}*/[c]*` the `[c]` continues `cc/` only into `cc/c`, which
    /// the first `*` listed, so the second `*` lists nothing beneath `cc/`.
    #[tokio::test]
    async fn test_a_covered_step_keeps_no_previous_prefixes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let scanner = S3GlobMatcher::parse("{c,cc/c}*/[c]*".to_string(), "/", false)?;
        let engine = MockS3Engine::new(vec!["cc/c".to_string(), "cc/cd".to_string()]);

        let (keys, errors) =
            collect_list(scanner.get_objects_keep_going(engine.clone()).await?).await;
        assert!(keys == vec!["cc/c", "cc/cd"], "{keys:?}");
        assert!(errors == 0);
        let calls = engine.calls.lock().unwrap();
        assert!(calls.iter().any(|(p, _)| p == "cc/c"), "{calls:?}");
        assert!(!calls.iter().any(|(p, _)| p == "cc/"), "{calls:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_scan_failure_fail_fast_lists_nothing_more() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let scanner = S3GlobMatcher::parse("src/*/*.rs".to_string(), "/", false)?;
        let engine = three_dirs().with_failures(["src/b/"]);

        let (keys, errors) = collect_list(
            scanner
                .get_objects_with(engine, crate::run_control::ErrorPolicy::FailFast)
                .await?,
        )
        .await;
        // Only what discovery had already found is handed over (at most
        // the siblings scanned before the failure), then the error.
        assert!(!keys.contains(&"src/b/x.rs".to_string()));
        assert!(errors >= 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_discovery_check_failure_keeps_going() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // A leading alternation is checked for existence, not scanned.
        let scanner = S3GlobMatcher::parse("{a,b}/**".to_string(), "/", false)?;
        let engine = MockS3Engine::new(vec!["a/x.rs".to_string(), "b/x.rs".to_string()])
            .with_failures(["b/"]);

        let (keys, errors) = collect_list(scanner.get_objects_keep_going(engine).await?).await;
        assert!(keys == vec!["a/x.rs"]);
        assert!(errors == 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_recursive_expansion_failure_falls_back_to_listing() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // `*` (not a literal) so src/ is found by a scan rather than an
        // existence check, and the first call on src/ is the expansion.
        let mut scanner = S3GlobMatcher::parse("*/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(10);
        // Expansion fails on src/, so src/ is listed whole instead: nothing
        // is lost, so nothing is reported.
        let engine = three_dirs().with_failures(["src/"]);

        let (keys, errors) = collect_list(scanner.get_objects_keep_going(engine).await?).await;
        assert!(keys == vec!["src/a/x.rs", "src/b/x.rs", "src/c/x.rs"]);
        assert!(errors == 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/**/test.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/test.rs".to_string(),
            "src/foo/test.rs".to_string(),
            "src/foo/bar/test.rs".to_string(),
            "src/other.rs".to_string(),
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        // Should stop at src/ since ** matches anything after
        assert!(prefixes == vec!["src/"]);
        let e: &[(&str, &str)] = &[];
        engine.assert_calls(e);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_expands_when_few_prefixes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(3);
        // Force the scan path: pretend the probe always says "more exists"
        // so we drop to delimiter-aware enumeration.
        scanner.set_probe_max_keys(1);
        let engine = MockS3Engine::new(vec![
            "src/bar/test.rs".to_string(),
            "src/baz/test.rs".to_string(),
            "src/foo/test.rs".to_string(),
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        // src/ has 3 sub-dirs: bar/, baz/, foo/ — one expansion round reaches min_prefixes
        assert!(prefixes == vec!["src/bar/", "src/baz/", "src/foo/"]);
        engine.assert_calls(&[("src/", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_expands_multiple_levels() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(3);
        scanner.set_probe_max_keys(1);
        // src/ has only one sub-dir; a second level is needed to reach min_prefixes
        let engine = MockS3Engine::new(vec![
            "src/foo/a/test.rs".to_string(),
            "src/foo/b/test.rs".to_string(),
            "src/foo/c/test.rs".to_string(),
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        // Round 1: src/ → src/foo/ (1 prefix < 3)
        // Round 2: src/foo/ → src/foo/a/, src/foo/b/, src/foo/c/ (3 prefixes >= 3)
        assert!(prefixes == vec!["src/foo/a/", "src/foo/b/", "src/foo/c/"]);
        engine.assert_calls(&[("src/", "/"), ("src/foo/", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_forwards_leaf_objects() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // When a scan returns `truncated=false` with no sub-prefixes
        // the scan already paged through the leaf's complete content.
        // The BFS forwards those objects directly (mirroring the
        // probe-resolved sparse path) and drops the prefix — no need
        // for `get_all_children` to re-list it. This saves one API
        // call per leaf in production.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(3);
        // probe_max_keys=1 forces every prefix's probe to truncate, so
        // leaf classification comes from the scan arm (not probe).
        scanner.set_probe_max_keys(1);
        let paths = vec![
            "src/bar/a/one.rs".to_string(),
            "src/bar/a/two.rs".to_string(),
            "src/foo/one.rs".to_string(),
            "src/foo/two.rs".to_string(),
        ];
        let engine = MockS3Engine::new(paths.clone());

        let presult = scanner.find_prefixes_keep_going(engine.clone()).await?;
        // Round 1: scan(src/) → branch into {src/bar/, src/foo/}.
        // Round 2: scan(src/bar/) → branch (src/bar/a/);
        //          scan(src/foo/) → leaf → forward two .rs files.
        // Round 3: scan(src/bar/a/) → leaf → forward two .rs files.
        // Final: presult.prefixes empty; presult.objects has all four.
        assert!(
            presult.prefixes.is_empty(),
            "leaf forwarding should empty the prefix set, got: {:?}",
            presult.prefixes,
        );
        let mut object_keys: Vec<String> = presult.objects.iter().map(|o| o.key.clone()).collect();
        object_keys.sort();
        let mut expected = paths.clone();
        expected.sort();
        assert!(
            object_keys == expected,
            "expected all four matching keys forwarded;\n  got:      {object_keys:?}\n  expected: {expected:?}",
        );
        // Round 2 spawns scan(src/bar/) and scan(src/foo/) in parallel,
        // so their relative order is non-deterministic.
        engine.assert_call_set(&[
            ("src/", "/"),
            ("src/bar/", "/"),
            ("src/foo/", "/"),
            ("src/bar/a/", "/"),
        ]);

        // End-to-end: with prefixes empty, `get_all_children` does no
        // listing work and just forwards the already-collected objects.
        // Each matching key is emitted exactly once.
        let mut result = scanner
            .get_objects_keep_going(MockS3Engine::new(paths.clone()))
            .await?;
        let mut keys: Vec<String> = Vec::new();
        while let Some(batch) = result.rx.recv().await {
            let batch = batch?;
            for r in batch {
                if let PrefixResult::Object(obj) = r {
                    keys.push(obj.key);
                }
            }
        }
        keys.sort();
        assert!(
            keys == expected,
            "expected each matching key emitted once via leaf forwarding;\n  got:      {keys:?}\n  expected: {expected:?}",
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_no_expansion_when_enough_prefixes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // Start with multiple prefixes before ** — no expansion needed
        let mut scanner = S3GlobMatcher::parse("{a,b,c}/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(3);
        let engine = MockS3Engine::new(vec![
            "a/test.rs".to_string(),
            "b/test.rs".to_string(),
            "c/test.rs".to_string(),
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        // Already 3 prefixes (a/, b/, c/) — no expansion calls needed
        assert!(prefixes == vec!["a/", "b/", "c/"]);
        // check_prefixes is called (for the Choice part), but no scan_prefixes for **
        let calls = engine.calls.lock().unwrap();
        assert!(
            calls.is_empty(),
            "expected no scan_prefixes calls, got: {calls:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_resolves_sparse_via_probe() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // Default probe_max_keys=1000 — small bucket fits in one probe call,
        // no scan is needed.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(25);
        let engine = MockS3Engine::new(vec![
            "src/bar/test.rs".to_string(),
            "src/foo/test.rs".to_string(),
        ]);

        let presult = scanner.find_prefixes_keep_going(engine.clone()).await?;
        // Probe returned 2 keys, not truncated → both resolved directly.
        assert!(presult.prefixes.is_empty());
        let object_keys: Vec<String> = presult.objects.iter().map(|o| o.key.clone()).collect();
        assert!(object_keys.contains(&"src/bar/test.rs".to_string()));
        assert!(object_keys.contains(&"src/foo/test.rs".to_string()));
        // No delimiter-aware scan was needed.
        let scan_calls = engine.calls.lock().unwrap();
        assert!(
            scan_calls.is_empty(),
            "expected no scan_prefixes calls, got: {scan_calls:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_get_objects_recursive_forwards_probe_resolved_objects() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // Regression guard: when the probe phase at `**` resolves a sparse
        // prefix in one call, matching keys are stashed in `presult.objects`
        // and the prefix is dropped from the frontier. `get_all_children`
        // must forward those objects to the output channel — if it ever
        // stops doing so, sparse `**` queries silently return zero matches.
        let scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        let engine = MockS3Engine::new(vec![
            "src/bar/test.rs".to_string(),
            "src/foo/sub/deep.rs".to_string(),
            "src/foo/test.rs".to_string(),
            // non-matching key under the same prefix; must NOT appear
            "src/skip.txt".to_string(),
        ]);

        let mut result = scanner.get_objects_keep_going(engine).await?;

        let mut keys: Vec<String> = Vec::new();
        while let Some(batch) = result.rx.recv().await {
            let batch = batch?;
            for r in batch {
                if let PrefixResult::Object(obj) = r {
                    keys.push(obj.key);
                }
            }
        }
        keys.sort();

        assert!(
            keys == vec![
                "src/bar/test.rs".to_string(),
                "src/foo/sub/deep.rs".to_string(),
                "src/foo/test.rs".to_string(),
            ],
            "expected probe-resolved objects forwarded to channel, got: {keys:?}",
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_get_objects_recursive_no_duplicate_emissions_with_mixed_outcomes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // Regression guard: across rounds of `**` expansion with mixed
        // leaf/branch/truncated outcomes, the final prefix set must
        // not contain both an ancestor and one of its descendants —
        // otherwise `get_all_children` would double-list everything
        // under the descendant.
        //
        // Scenario: `{a,b,c}/**/*.rs` pre-populates the initial frontier
        // with three sibling prefixes so we exercise the BFS without
        // depending on round-1 src/ scan behavior. With probe_max_keys=1
        // and ≥2 keys per prefix every probe truncates; cap=3 so:
        //   Round 1: a/ → leaf (forward 2 objects);
        //            b/ → 1 sub-dir (branch, new_frontier += b/x/);
        //            c/ → 4 sub-dirs (> cap) → truncated (settled).
        //   Round 2: b/x/ → leaf (forward 2 objects); break.
        //   Final: settled={c/}, objects=[a/*, b/x/*]. Only c/ remains
        //   in prefixes — neither it nor its descendants overlap with
        //   anything else in the result.
        let mut scanner = S3GlobMatcher::parse("{a,b,c}/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(10);
        scanner.set_probe_max_keys(1);
        scanner.set_max_parallelism(3);

        let paths = vec![
            "a/file1.rs".to_string(),
            "a/file2.rs".to_string(),
            "b/x/file1.rs".to_string(),
            "b/x/file2.rs".to_string(),
            "c/p/f.rs".to_string(),
            "c/q/f.rs".to_string(),
            "c/r/f.rs".to_string(),
            "c/s/f.rs".to_string(),
        ];

        // Sanity: the scenario actually exercised mixed BFS outcomes
        // — the truncated parent c/ stays in prefixes, the leaves go
        // to objects.
        let presult = scanner
            .find_prefixes_keep_going(MockS3Engine::new(paths.clone()))
            .await?;
        assert!(
            presult.prefixes == vec!["c/".to_string()],
            "expected only the truncated parent in prefixes, got: {:?}",
            presult.prefixes,
        );
        let mut object_keys: Vec<String> = presult.objects.iter().map(|o| o.key.clone()).collect();
        object_keys.sort();
        assert!(
            object_keys
                == vec![
                    "a/file1.rs".to_string(),
                    "a/file2.rs".to_string(),
                    "b/x/file1.rs".to_string(),
                    "b/x/file2.rs".to_string(),
                ],
            "expected leaf-forwarded objects from a/ and b/x/, got: {object_keys:?}",
        );

        // Invariant 1: no element of presult.prefixes is a strict
        // prefix of another. presult.prefixes is sorted, so consecutive
        // pairs suffice — any X that is a strict prefix of any Y is
        // adjacent to *some* Y' it strictly precedes.
        for window in presult.prefixes.windows(2) {
            let (a, b) = (&window[0], &window[1]);
            assert!(
                !(a != b && b.starts_with(a.as_str())),
                "prefix {a:?} is a strict ancestor of {b:?} in {:?}",
                presult.prefixes,
            );
        }

        // Invariant 2: get_objects emits each matching key exactly
        // once. A bug that admitted overlapping prefixes would surface
        // here as duplicate emissions even if invariant 1 missed it.
        let mut result = scanner
            .get_objects_keep_going(MockS3Engine::new(paths.clone()))
            .await?;
        let mut keys: Vec<String> = Vec::new();
        while let Some(batch) = result.rx.recv().await {
            let batch = batch?;
            for r in batch {
                if let PrefixResult::Object(obj) = r {
                    keys.push(obj.key);
                }
            }
        }
        keys.sort();

        let mut expected = paths;
        expected.sort();
        assert!(
            keys == expected,
            "expected each matching key emitted exactly once;\n  got:      {keys:?}\n  expected: {expected:?}",
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_falls_back_when_scan_capped() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // 5 sub-dirs but max_parallelism=2 caps the scan. The mock
        // returns truncated when sub-prefix count exceeds the cap, which
        // triggers the parent-fallback path: the original prefix stays
        // in the final set instead of being replaced by partial children.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(25);
        scanner.set_probe_max_keys(1);
        scanner.set_max_parallelism(2);
        let engine = MockS3Engine::new(vec![
            "src/a/x.rs".to_string(),
            "src/b/x.rs".to_string(),
            "src/c/x.rs".to_string(),
            "src/d/x.rs".to_string(),
            "src/e/x.rs".to_string(),
        ]);

        let presult = scanner.find_prefixes_keep_going(engine.clone()).await?;
        assert!(
            presult.prefixes == vec!["src/"],
            "expected fallback to parent, got prefixes={:?}",
            presult.prefixes,
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_keeps_branch_direct_objects() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // src/foo/ is a *branch*: it has a sub-dir (src/foo/sub/) AND a direct
        // file (src/foo/bar.rs). Both files match `src/**/*.rs`, so neither
        // may be lost when expansion replaces src/foo/ with src/foo/sub/.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(3);
        // Force scan path so we exercise the branch-direct-object case
        // instead of letting the probe resolve everything.
        scanner.set_probe_max_keys(1);
        let paths = vec![
            "src/foo/bar.rs".to_string(),
            "src/foo/sub/baz.rs".to_string(),
        ];

        let presult = scanner
            .find_prefixes_keep_going(MockS3Engine::new(paths.clone()))
            .await?;

        // After expansion, src/foo/ is replaced by src/foo/sub/. For
        // src/foo/bar.rs to remain reachable end-to-end, it must be carried
        // forward in presult.objects (mirroring what the Any arm does).
        let object_keys: Vec<String> = presult.objects.iter().map(|o| o.key.clone()).collect();
        assert!(
            object_keys.iter().any(|k| k == "src/foo/bar.rs"),
            "expected src/foo/bar.rs in presult.objects, prefixes={:?} objects={:?}",
            presult.prefixes,
            object_keys,
        );
        // End-to-end check: both files reachable, neither emitted twice.
        // This is what the test name actually claims — "neither file
        // is lost". Whether src/foo/sub/baz.rs comes through via a
        // covering prefix or via probe-resolved objects depends on the
        // BFS scheduling; either path is correct, but neither file may
        // be missing or duplicated in the output.
        let mut result = scanner
            .get_objects_keep_going(MockS3Engine::new(paths.clone()))
            .await?;
        let mut keys: Vec<String> = Vec::new();
        while let Some(batch) = result.rx.recv().await {
            let batch = batch?;
            for r in batch {
                if let PrefixResult::Object(obj) = r {
                    keys.push(obj.key);
                }
            }
        }
        keys.sort();
        let mut expected = paths;
        expected.sort();
        assert!(
            keys == expected,
            "expected both files emitted exactly once;\n  got:      {keys:?}\n  expected: {expected:?}",
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_stops_at_max_prefixes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // The BFS has a hard cap (`max_prefixes`) that aborts expansion
        // once total prefixes (settled + new_frontier) reach it. Without
        // a test, off-by-one or "forgot to seed `frontier = new_frontier`
        // before break" regressions would silently produce truncated
        // results.
        //
        // Scenario: scan(src/) branches into 10 sub-prefixes. With the
        // BFS cap set to 5, total_after=10 > 5 fires the warn-and-break
        // path which keeps `new_frontier` as the partial result.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        // High enough that we'd otherwise keep expanding past round 1.
        scanner.set_min_prefixes(100);
        scanner.set_probe_max_keys(1);
        scanner.set_max_prefixes(limit(5));
        // Cap the per-scan sub-prefix budget high enough that all 10
        // children come through without scan-level truncation.
        scanner.set_max_parallelism(20);
        let paths: Vec<String> = (0..10)
            .flat_map(|i| vec![format!("src/d{i:02}/a.rs"), format!("src/d{i:02}/b.rs")])
            .collect();
        let engine = MockS3Engine::new(paths);

        let presult = scanner.find_prefixes_keep_going(engine).await?;

        // The cap fired and kept the full new_frontier of 10 sub-dirs.
        assert!(
            presult.prefixes.len() == 10,
            "expected 10 partial-frontier prefixes after cap, got {}: {:?}",
            presult.prefixes.len(),
            presult.prefixes,
        );
        // Every kept prefix is a sub-dir of src/ — confirms we kept the
        // expanded children, not the original frontier.
        for p in &presult.prefixes {
            assert!(
                p.starts_with("src/d") && p.ends_with('/'),
                "unexpected prefix in capped result: {p:?}",
            );
        }
        // The candidate-prefix high-water mark must reflect the
        // cap-trigger value, confirming it's threaded through the
        // recursive BFS expansion.
        assert!(
            presult.max_candidate_prefixes >= 10,
            "max_candidate_prefixes must be ≥ 10 after cap, got {}",
            presult.max_candidate_prefixes,
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_settles_flat_dense_prefix() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // The real `S3Engine::scan_prefixes` fires a page-budget guard
        // (`prefixes.is_empty() && pages_seen >= ceil(max/page_size)`) that
        // returns `truncated=true` with no sub-prefixes for flat-dense
        // parents. The BFS treats that the same as cap-hit truncation
        // — settle the parent and let `get_all_children` re-list it.
        // The mock simulates this via `with_forced_truncation`.
        //
        // Scenario: src/dense/ pretends to be flat-dense (forced
        // truncate). src/sparse/ has one file and is probe-resolvable.
        // The two prefixes exercise different settle paths in the same
        // run.
        let mut scanner = S3GlobMatcher::parse("src/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(10);
        scanner.set_probe_max_keys(1);
        scanner.set_max_parallelism(20);
        let paths = vec![
            "src/dense/f001.rs".to_string(),
            "src/dense/f002.rs".to_string(),
            "src/dense/f003.rs".to_string(),
            "src/sparse/x.rs".to_string(),
        ];
        let engine = MockS3Engine::new(paths.clone()).with_forced_truncation(["src/dense/"]);

        let presult = scanner.find_prefixes_keep_going(engine).await?;

        // src/dense/ must end up settled (not expanded into children
        // and not dropped); src/sparse/ probe-resolves to objects.
        assert!(
            presult.prefixes.contains(&"src/dense/".to_string()),
            "expected src/dense/ settled via flat-dense fallback, got: {:?}",
            presult.prefixes,
        );
        assert!(
            !presult
                .prefixes
                .iter()
                .any(|p| p.starts_with("src/dense/f")),
            "flat-dense prefix must not be expanded into per-file children, got: {:?}",
            presult.prefixes,
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_recursive_mixed_probe_outcomes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        // Within one round, the probe phase classifies each frontier
        // prefix independently: some return non-truncated (sparse →
        // pulled into objects, dropped) and some return truncated
        // (dense → handed to phase-2 scan). All previous tests force
        // every probe to truncate (probe_max_keys=1) or none to. This
        // covers the genuine mix.
        //
        // Scenario: probe_max_keys=2.
        //   a/ has 1 file → 1≤2, probe resolves, dropped from frontier.
        //   b/ has 5 files → 5>2, probe truncates → scan settles as
        //                    leaf (no sub-dirs).
        //   c/ has 3 sub-dirs each with 1 file → 3>2, probe truncates
        //                    → scan branches into 3.
        let mut scanner = S3GlobMatcher::parse("{a,b,c}/**/*.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(10);
        scanner.set_probe_max_keys(2);
        scanner.set_max_parallelism(20);
        let paths = vec![
            "a/only.rs".to_string(),
            "b/f1.rs".to_string(),
            "b/f2.rs".to_string(),
            "b/f3.rs".to_string(),
            "b/f4.rs".to_string(),
            "b/f5.rs".to_string(),
            "c/x/f.rs".to_string(),
            "c/y/f.rs".to_string(),
            "c/z/f.rs".to_string(),
        ];
        let engine = MockS3Engine::new(paths.clone());

        // a/'s probe produced 1 key (objects forwarded); b/ scan empty
        // (settled); c/ scan branched. Round 1 probes all three; later
        // rounds may probe further descendants (c/x/, c/y/, c/z/).
        let presult = scanner.find_prefixes_keep_going(engine.clone()).await?;
        let probes: Vec<String> = engine
            .probe_calls
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _)| p.clone())
            .collect();
        for sibling in ["a/", "b/", "c/"] {
            assert!(
                probes.iter().any(|p| p == sibling),
                "expected probe of {sibling:?} in round 1, got probes: {probes:?}",
            );
        }
        // a/ resolves via probe → not in scan-call set; b/ and c/ do.
        let scan_calls: Vec<String> = engine
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _)| p.clone())
            .collect();
        assert!(
            !scan_calls.contains(&"a/".to_string()),
            "a/ should be probe-resolved, but scan was called for it. scan calls: {scan_calls:?}",
        );
        assert!(
            scan_calls.contains(&"b/".to_string()) && scan_calls.contains(&"c/".to_string()),
            "b/ and c/ both must be scanned. scan calls: {scan_calls:?}",
        );

        // End-to-end: every matching key emitted exactly once.
        let mut result = scanner
            .get_objects_keep_going(MockS3Engine::new(paths.clone()))
            .await?;
        let mut keys: Vec<String> = Vec::new();
        while let Some(batch) = result.rx.recv().await {
            let batch = batch?;
            for r in batch {
                if let PrefixResult::Object(obj) = r {
                    keys.push(obj.key);
                }
            }
        }
        keys.sort();
        let mut expected = paths;
        expected.sort();
        assert!(
            keys == expected,
            "expected each matching key emitted exactly once;\n  got:      {keys:?}\n  expected: {expected:?}",
        );
        // Sanity: presult had a non-trivial mix — at least one settled
        // (b/), one expanded (c/x/, c/y/, c/z/), and a/ pulled into
        // objects. Anchor the test to that mix.
        let object_keys: Vec<String> = presult.objects.iter().map(|o| o.key.clone()).collect();
        assert!(
            object_keys.contains(&"a/only.rs".to_string()),
            "a/only.rs should be in presult.objects via probe resolution, got: {object_keys:?}",
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_character_class() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/[abc]*/zebra.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        assert_scanner_part!(&scanner.parts[0], Choice(vec!["src/a", "src/b", "src/c"]));
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], OneChoice("/zebra.rs"));
        let engine = MockS3Engine::new(vec![
            "src/abc/zebra.rs".to_string(),
            "src/baz/zebra.rs".to_string(),
            "src/cat/zebra.rs".to_string(),
            "src/dog/zebra.rs".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("src/a", "/"), ("src/b", "/"), ("src/c", "/")]);
        assert!(prefixes == vec!["src/abc/zebra.rs", "src/baz/zebra.rs", "src/cat/zebra.rs"]);
        Ok(())
    }

    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: a test diagnostic print"
    )]
    #[tokio::test]
    async fn test_find_prefixes_alternation_then_any() -> Result<()> {
        let mut scanner = S3GlobMatcher::parse("literal/{foo,bar}*/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        println!("scanner_parts for {}:\n{:#?}", scanner.raw, scanner.parts);

        assert_scanner_part!(
            &scanner.parts[0],
            Choice(vec!["literal/foo", "literal/bar"])
        );
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], OneChoice("/baz"));

        let engine = MockS3Engine::new(vec![
            "literal/bar-stuff/baz".to_string(),
            "literal/foo-extra/baz".to_string(),
            "literal/foo/baz".to_string(),
            "literal/other/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("literal/bar", "/"), ("literal/foo", "/")]);
        assert!(
            prefixes
                == vec![
                    "literal/bar-stuff/baz",
                    "literal/foo-extra/baz",
                    "literal/foo/baz",
                ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_alternation_any_literal() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner =
            S3GlobMatcher::parse("literal/{foo,bar}*quux/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(
            &scanner.parts[0],
            Choice(vec!["literal/foo", "literal/bar"])
        );
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], OneChoice("quux/baz"));

        let engine = MockS3Engine::new(vec![
            "literal/foo-quux/baz".to_string(),
            "literal/bar-quux/baz".to_string(),
            // Should be filtered out
            "literal/foo-something-bar/baz".to_string(),
            "literal/other-quux/baz".to_string(),
            "literal/foo-quux-bar/baz".to_string(),
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["literal/bar-quux/baz", "literal/foo-quux/baz"]);
        engine.assert_calls(&[("literal/bar", "/"), ("literal/foo", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_any_then_alternation() -> Result<()> {
        let mut scanner = S3GlobMatcher::parse("literal/*{foo,bar}/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(&scanner.parts[0], OneChoice("literal/"));
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], Choice(vec!["foo/baz", "bar/baz"]));

        let engine = MockS3Engine::new(vec![
            "literal/something-foo/baz".to_string(),
            "literal/other-bar/baz".to_string(),
            "literal/not-match/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("literal/", "/")]);
        assert!(prefixes == vec!["literal/other-bar/baz", "literal/something-foo/baz"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_literal_any_alternation() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner =
            S3GlobMatcher::parse("literal/quux*{foo,bar}/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(&scanner.parts[0], OneChoice("literal/quux"));
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], Choice(vec!["foo/baz", "bar/baz"]));

        let engine = MockS3Engine::new(vec![
            "literal/quux-foo/baz".to_string(),
            "literal/quux-something-bar/baz".to_string(),
            "literal/quux-other/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("literal/quux", "/")]);
        assert!(prefixes == vec!["literal/quux-foo/baz", "literal/quux-something-bar/baz"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_any_after_last_delimiter() -> Result<()> {
        let mut scanner = S3GlobMatcher::parse("literal/baz*/a.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(&scanner.parts[0], OneChoice("literal/baz"));
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], OneChoice("/a.rs"));

        let engine = MockS3Engine::new(vec![
            "literal/baz/a.rs".to_string(),
            "literal/baz-extra/a.rs".to_string(),
            "literal/bazinga/a.rs".to_string(),
            "literal/other/a.rs".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("literal/baz", "/")]);
        assert!(
            prefixes
                == vec![
                    "literal/baz-extra/a.rs",
                    "literal/baz/a.rs",
                    "literal/bazinga/a.rs"
                ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_any_and_character_class() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("literal/baz*[ab]/1.rs".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(&scanner.parts[0], OneChoice("literal/baz"));
        assert_scanner_part!(&scanner.parts[1], Any("*"));
        assert_scanner_part!(&scanner.parts[2], Choice(vec!["a/1.rs", "b/1.rs"]));

        let engine = MockS3Engine::new(vec![
            "literal/baz-a/1.rs".to_string(),
            "literal/baz-extra-b/1.rs".to_string(),
            "literal/baz-c/1.rs".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        engine.assert_calls(&[("literal/baz", "/")]);
        assert!(prefixes == vec!["literal/baz-a/1.rs", "literal/baz-extra-b/1.rs"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_empty_alternative() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/{,tmp}/file".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/file".to_string(),
            "src/tmp/file".to_string(),
            "src/other/file".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/tmp/file"]);
        let e: &[(&str, &str)] = &[];
        engine.assert_calls(e);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_empty_alternative_with_delimiter() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/{,tmp/}file".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/file".to_string(),
            "src/tmp/file".to_string(),
            "src/other/file".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/file", "src/tmp/file"]);
        let e: &[(&str, &str)] = &[];
        engine.assert_calls(e);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_alternation_with_delimiter() -> Result<()> {
        let mut scanner = S3GlobMatcher::parse("src/{foo/bar,baz}/test".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);

        assert_scanner_part!(
            &scanner.parts[0],
            Choice(vec!["src/foo/bar/test", "src/baz/test"])
        );

        let engine = MockS3Engine::new(vec![
            "src/foo/bar/test".to_string(),
            "src/baz/test".to_string(),
            "src/foo/test".to_string(),     // Should be filtered out
            "src/foo/baz/test".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["src/baz/test", "src/foo/bar/test"]);
        let e: &[(&str, &str)] = &[]; // No API calls needed since alternation is static
        engine.assert_calls(e);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_negative_class_start() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("[!a]*/foo".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "b/foo".to_string(),
            "c/foo".to_string(),
            "xyz/foo".to_string(),
            "a/foo".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["b/foo", "c/foo", "xyz/foo"]);
        engine.assert_calls(&[("", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_negative_class_after_wildcard() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("*[!f]oo/*".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "zoo/a".to_string(),
            "boo/a".to_string(),
            "foo/a".to_string(),           // Should be filtered out
            "something/foo/a".to_string(), // Should be filtered out
        ]);

        let objects = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .objects
            .into_iter()
            .map(|o| o.key)
            .collect::<Vec<_>>();
        assert!(objects == vec!["boo/a", "zoo/a"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_negative_class_between_alternations() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("{foo,bar}[!z]*/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "foo-abc/baz".to_string(),
            "bar-def/baz".to_string(),
            "fooz/baz".to_string(),  // Should be filtered out
            "barz/baz".to_string(),  // Should be filtered out
            "other/baz".to_string(), // Should be filtered out
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["bar-def/baz", "foo-abc/baz"]);
        engine.assert_calls(&[("bar", "/"), ("foo", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_multiple_negative_classes() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("[!a]*[!b]/foo".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "c-x/foo".to_string(),
            "d-y/foo".to_string(),
            // filtered out
            "a-b/foo".to_string(), // (both conditions fail)
            "a-x/foo".to_string(), // (first char is a)
            "c-b/foo".to_string(), // (second part starts with b)
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["c-x/foo", "d-y/foo"]);
        engine.assert_calls(&[("", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_negative_class_with_delimiter() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("foo/[!/]/bar".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        assert_scanner_part!(&scanner.parts[0], OneChoice("foo/"));
        assert_scanner_part!(&scanner.parts[1], Any("[!/]"));
        assert_scanner_part!(&scanner.parts[2], OneChoice("/bar"));

        let engine = MockS3Engine::new(vec![
            "foo/x/bar".to_string(),
            "foo/a/bar".to_string(),
            "foo//bar".to_string(),    // Should be filtered out
            "foo/a/b/bar".to_string(), // Should be filtered out (too many segments)
            "foo///bar".to_string(),   // Should be filtered out (the excluded char)
        ]);

        let prefixes = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .prefixes;
        assert!(prefixes == vec!["foo/a/bar", "foo/x/bar"]);
        engine.assert_calls(&[("foo/", "/")]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_complex_negative_pattern() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("*{foo,bar}*[!Z]/baz".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "x-foo-a/baz".to_string(),
            "y-bar-b/baz".to_string(),
            // filtered out
            "x-foo-Z/baz".to_string(), // (ends with Z)
            "y-bar-Z/baz".to_string(), // (ends with Z)
            "x-baz-a/baz".to_string(), // (middle not foo/bar)
        ]);

        // Discovery may hand a match back as an object its scan found or as
        // an exact-key candidate `get_exact` resolves; either way it is found.
        let r = scanner.find_prefixes_keep_going(engine.clone()).await?;
        let found: BTreeSet<String> = r
            .prefixes
            .into_iter()
            .chain(r.objects.into_iter().map(|o| o.key))
            .collect();
        assert_eq!(
            found,
            BTreeSet::from(["x-foo-a/baz".to_string(), "y-bar-b/baz".to_string()])
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_file_any_then_constant() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/*/*zebra".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/foo/1_zebra".to_string(),
            "src/bar/2_zebra".to_string(),
            "src/baz/3_zebra".to_string(),
        ]);

        let objects = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .objects
            .into_iter()
            .map(|o| o.key)
            .collect::<Vec<_>>();
        assert!(objects == vec!["src/bar/2_zebra", "src/baz/3_zebra", "src/foo/1_zebra"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_find_prefixes_sep_const_file_any_constant() -> Result<()> {
        setup_logging(Some("s3glob=trace"));
        let mut scanner = S3GlobMatcher::parse("src/*/1*zebra".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let engine = MockS3Engine::new(vec![
            "src/foo/1_zebra".to_string(),
            "src/bar/2_zebra".to_string(),
            "src/baz/3_zebra".to_string(),
        ]);

        let objects = scanner
            .find_prefixes_keep_going(engine.clone())
            .await?
            .objects
            .into_iter()
            .map(|obj| obj.key);
        assert!(objects.collect::<Vec<_>>() == vec!["src/foo/1_zebra"]);
        assert!(scanner.is_complete());
        Ok(())
    }

    //
    // Helpers
    //

    #[macro_export]
    macro_rules! assert_scanner_part {
        // Helper rule for match testing
        (@test_matches, $re:expr, $expected_matches:expr, !$expected_does_not_match:expr) => {
            for m in $expected_matches {
                assert!($re.is_match(m), "Regex {} failed to match {m:?}", $re.as_str());
            }
            for m in $expected_does_not_match {
                assert!(!$re.is_match(m), "Regex {} unexpectedly matched {m:?}", $re.as_str());
            }
        };

        ($part:expr, Any($expected:expr), $expected_matches:expr, !$expected_does_not_match:expr) => {
            match $part {
                Glob::Any { raw, .. } => {
                    assert!(*raw == $expected);
                    assert_scanner_part!(@test_matches, $part.re("/"), $expected_matches, !$expected_does_not_match);
                }
                other => panic!("Expected Any({:?}), got {:?}", $expected, other),
            }
        };
        ($part:expr, SyntheticAny) => {
            match $part {
                Glob::SyntheticAny => {}
                other => panic!("Expected SyntheticAny, got {:?}", other),
            }
        };
        ($part:expr, Any($expected:expr)) => {{
            let em: &[&str] = &[];
            let ednm: &[&str] = &[];
            assert_scanner_part!($part, Any($expected), em, !ednm);
        }};

        ($part:expr, NegatedAny($expected:expr), $expected_matches:expr, !$expected_does_not_match:expr) => {
            match $part {
                Glob::Any { raw } => {
                    assert!(*raw == $expected);
                    assert_scanner_part!(@test_matches, $part.re("/"), $expected_matches, !$expected_does_not_match);
                }
                other => panic!("Expected Any({:?}), got {:?}", $expected, other),
            }
        };
        ($part:expr, Recursive, $expected_matches:expr) => {
            match $part {
                Glob::Recursive => {
                    let re = $part.re("/");
                    for m in $expected_matches {
                        check!(re.is_match(m), "matching {m:?} against {}", $part.re_string("/", false));
                    }
                }
                other => panic!("Expected Recursive, got {:?}", other),
            }
        };
        ($part:expr, Recursive) => {{
            let em: &[&str] = &[];
            assert_scanner_part!($part, Recursive, em);
        }};
        // convenience rule for testing one-choice patterns
        ($part:expr, OneChoice($expected:expr)) => {
            match $part {
                Glob::Choice{ allowed, .. } => {
                    assert!(allowed.len() == 1);
                    assert!(allowed[0] == $expected);
                },
                other => panic!("Got {:?}, expected Choice([{:?}])", other, $expected),
            }
        };
        ($part:expr, Choice($expected:expr), $expected_matches:expr, !$expected_does_not_match:expr) => {
            match $part {
                Glob::Choice { allowed, .. } => {
                    check!(*allowed == $expected);
                    assert_scanner_part!(@test_matches, $part.re("/"), $expected_matches, !$expected_does_not_match);
                }
                other => panic!("Expected Choice({:?}), got {:?}", $expected, other),
            }
        };
        ($part:expr, Choice($expected:expr)) => {{
            let em: &[&str] = &[];
            let ednm: &[&str] = &[];
            assert_scanner_part!($part, Choice($expected), em, !ednm);
        }};
    }

    /// Drain whatever is already on a match stream: (keys, errors).
    fn drain_now(rx: &mut UnboundedReceiver<MatchBatch>) -> (Vec<String>, Vec<String>) {
        let mut keys = Vec::new();
        let mut errors = Vec::new();
        while let Ok(batch) = rx.try_recv() {
            match batch {
                Ok(batch) => keys.extend(batch.into_iter().map(|r| r.key())),
                Err(e) => errors.push(e.to_string()),
            }
        }
        (keys, errors)
    }

    fn object(key: &str) -> PrefixResult {
        PrefixResult::Object(crate::bucket::s3_object_for_test(
            aws_sdk_s3::types::Object::builder().key(key).build(),
        ))
    }

    #[test]
    fn pattern_for_match_appends_a_star_to_a_prefix_only() {
        check!(pattern_for_match("logs/a*b.txt", '/') == "logs/a[*]b.txt");
        check!(pattern_for_match("logs/{x}/", '/') == "logs/[{]x}/*");
        // A folder marker: no pattern matches exactly it, so it is drilled into.
        check!(pattern_for_match("logs/[old]/", '/') == "logs/[[]old]/*");
        check!(pattern_for_match("a?b|c", '|') == "a[?]b|c");
    }

    /// Under fail-fast the stopping error is the last item forwarded:
    /// later matches and errors are dropped.
    #[test]
    fn match_sender_forwards_nothing_after_the_stopping_error() {
        use crate::run_control::ErrorPolicy;
        let control = RunControl::new(ErrorPolicy::FailFast);
        let (tx, mut rx) = MatchSender::channel(&control);
        tx.send_matches(vec![object("before")]);
        tx.send_error(anyhow::anyhow!("first"));
        tx.send_matches(vec![object("after")]);
        tx.send_error(anyhow::anyhow!("second"));
        let (keys, errors) = drain_now(&mut rx);
        check!(keys == vec!["before"]);
        check!(errors == vec!["first"]);
        check!(tx.token().is_cancelled());
    }

    /// The run's end says that there was no answer, so no error is forwarded. It
    /// does even if no task said so.
    #[test]
    fn match_sender_forwards_no_want_of_an_answer() {
        use crate::listing::PageError;
        use crate::run_control::{ErrorPolicy, StopCause};
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let (tx, mut rx) = MatchSender::channel(&control);
        for prefix in ["a/", "b/"] {
            let err = crate::listing::ListingError::Failed {
                uri: format!("s3://bkt/{prefix}"),
                source: PageError::List(crate::retry::RetryError::unanswered()),
            };
            tx.send_error(anyhow::Error::new(err));
        }
        let (_, errors) = drain_now(&mut rx);
        check!(errors == Vec::<String>::new());
        check!(control.end().cause() == StopCause::NoAnswer);
        check!(!control.root_token().is_cancelled());
    }

    /// An S3 that is silent about some prefixes and keys and answers the rest.
    struct SilentAbout {
        fake: FakeKeyspace,
        about: Vec<String>,
        /// Those whose first connection is lost.
        resets: parking_lot::Mutex<BTreeSet<String>>,
        retrier: crate::retry::Retrier,
    }

    impl SilentAbout {
        /// It has answered something.
        async fn new(about: &[&str]) -> Result<Self> {
            Self::with_keys(&["a/d/k", "b/d/k", "c/d/k"], about).await
        }

        async fn with_keys(keys: &[&str], about: &[&str]) -> Result<Self> {
            let keys: Vec<String> = keys.iter().map(|it| (*it).to_owned()).collect();
            let source = SilentAbout {
                fake: FakeKeyspace::new(keys, 1),
                about: about.iter().map(|it| (*it).to_owned()).collect(),
                resets: parking_lot::Mutex::default(),
                retrier: crate::retry::Retrier::new(100, 10, std::time::Duration::from_secs(20)),
            };
            source
                .answer::<_, aws_sdk_s3::operation::head_object::HeadObjectError>(
                    "a first request",
                    (),
                )
                .await?;
            Ok(source)
        }

        async fn answer<T, E>(&self, what: &str, value: T) -> Result<T, crate::retry::RetryError<E>>
        where
            E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + 'static,
            T: Clone,
        {
            let is_silent = self.about.iter().any(|it| it == what);
            let attempt = || async {
                let is_reset = self.resets.lock().remove(what);
                if is_reset {
                    return crate::retry::reset_attempt().await;
                }
                if is_silent {
                    return crate::retry::silent_attempt().await;
                }
                Ok(value.clone())
            };
            self.retrier.send(attempt).await
        }
    }

    impl crate::listing::PageSource for SilentAbout {
        async fn list_page(
            &self,
            request: &crate::listing::PageRequest,
        ) -> Result<crate::listing::RawPage, crate::listing::PageError> {
            let answer = self.answer(&request.prefix, ()).await;
            answer.map_err(crate::listing::PageError::List)?;
            self.fake.list_page(request).await
        }

        async fn head_object(
            &self,
            key: &str,
        ) -> Result<Option<S3Object>, crate::listing::PageError> {
            let answer = self.answer(&format!("HEAD {key}"), ()).await;
            answer.map_err(crate::listing::PageError::Head)?;
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &crate::listing::BucketIdentity {
            self.fake.identity()
        }
    }

    /// What came of a search beside a silence.
    struct Beside {
        keys: Vec<String>,
        /// As keys: without `HEAD ` and the bucket.
        named: Vec<String>,
        took: std::time::Duration,
        cause: crate::run_control::StopCause,
        /// The run's downloads would be stopped too.
        is_stopped: bool,
    }

    async fn search_beside(
        source: SilentAbout,
        pattern: &str,
        min_prefixes: usize,
        max_parallelism: usize,
    ) -> Result<Beside> {
        let mut scanner = S3GlobMatcher::parse(pattern.to_owned(), "/", false)?;
        scanner.set_min_prefixes(min_prefixes);
        scanner.max_parallelism = max_parallelism;
        search_until(source, scanner, None).await
    }

    /// `ended`: when a download of the same run ends it for want of an answer.
    async fn search_until(
        source: SilentAbout,
        scanner: S3GlobMatcher,
        ended: Option<std::time::Duration>,
    ) -> Result<Beside> {
        crate::stderr_capture::sink_to_buffer();
        let bucket = crate::listing::PageSource::identity(&source).uri("");
        let control = RunControl::new(crate::run_control::ErrorPolicy::KeepGoing);
        let (tx, mut rx) = MatchSender::channel(&control);
        let began = tokio::time::Instant::now();
        let search = scanner.get_objects(S3Engine::new(Direct::new(source)), tx);
        let end = async {
            if let Some(ended) = ended {
                tokio::time::sleep(ended).await;
                control.no_answer_for_test();
            }
        };
        let (searched, ()) = tokio::join!(search, end);
        searched?;
        control.seal();
        control.drained().await;
        let took = began.elapsed();
        let (mut keys, errors) = drain_now(&mut rx);
        keys.sort();
        check!(errors == Vec::<String>::new());
        let end = control.end();
        let (named, more) = end.unfinished().named();
        check!(more == 0);
        Ok(Beside {
            keys,
            named: named
                .map(|uri| uri.trim_start_matches(&bucket).to_owned())
                .collect(),
            took,
            cause: end.cause(),
            is_stopped: control.root_token().is_cancelled(),
        })
    }

    /// Four attempts, and one of the next stage.
    const SOON: std::time::Duration = std::time::Duration::from_secs(5 * 60 + 5);

    /// Requests that go one after the other don't each wait for a silence to end.
    #[rstest::rstest]
    #[case::exists("{a,b,c}/*/k", &["a/", "b/", "c/"])]
    #[case::scan("*/*/k", &["a/", "b/", "c/"])]
    #[case::list("*/**", &["a/", "b/", "c/"])]
    #[case::exact("{a,b,c}/d/k", &["HEAD a/d/k", "HEAD b/d/k", "HEAD c/d/k", "a/d/k/", "b/d/k/", "c/d/k/"])]
    #[tokio::test(start_paused = true)]
    async fn one_silence_is_enough_for_a_listing(
        #[case] pattern: &str,
        #[case] silent: &[&str],
    ) -> Result<()> {
        let source = SilentAbout::new(silent).await?;
        let beside = search_beside(source, pattern, 0, 1).await?;
        check!(beside.took < SOON);
        check!(beside.named.len() == 3);
        Ok(())
    }

    /// Whichever request it is that S3 is silent about: the search names what it
    /// asked for, finds the rest, and leaves the downloads be.
    #[rstest::rstest]
    #[case::exists("{a,b,c}/*/k", 0, 100, &["a/", "b/"], &["c/d/k"])]
    #[case::exists_one("{a,c}/*", 0, 100, &["c/"], &["a/d/"])]
    #[case::scan("*/*/k", 0, 100, &["a/", "b/"], &["c/d/k"])]
    #[case::expand("**", 100, 100, &["a/", "b/"], &["c/d/k"])]
    #[case::list("*/**", 0, 100, &["a/"], &["b/d/k", "c/d/k"])]
    #[case::exact("{a,b,c}/d/k", 0, 100, &["HEAD a/d/k"], &["b/d/k", "c/d/k"])]
    // The keys answered, so they are no part of what is missing.
    #[case::exact_directory("{a,c}/d/k", 0, 100, &["a/d/k/"], &["a/d/k", "c/d/k"])]
    // Those that aren't begun when the silence is given up.
    #[case::list_waits("*/**", 0, 1, &["a/"], &["b/d/k", "c/d/k"])]
    #[case::list_waits_for_two("*/**", 0, 2, &["a/", "b/"], &["c/d/k"])]
    #[case::exact_waits("{a,b,c}/d/k", 0, 1, &["HEAD a/d/k"], &["b/d/k", "c/d/k"])]
    #[tokio::test(start_paused = true)]
    async fn a_listing_with_no_answer_names_what_is_missing(
        #[case] pattern: &str,
        #[case] min_prefixes: usize,
        #[case] max_parallelism: usize,
        #[case] silent: &[&str],
        #[case] found: &[&str],
    ) -> Result<()> {
        let source = SilentAbout::new(silent).await?;
        let beside = search_beside(source, pattern, min_prefixes, max_parallelism).await?;
        check!(beside.took < SOON);
        check!(beside.keys == found);
        let silent: Vec<&str> = (silent.iter().map(|it| it.trim_start_matches("HEAD "))).collect();
        check!(beside.named == silent);
        check!(beside.cause == crate::run_control::StopCause::NoAnswer);
        check!(!beside.is_stopped);
        Ok(())
    }

    /// Each step of a deep pattern asks after what the one before it found, so a
    /// dead server would be waited for at each. One that answers in between is
    /// alive: each of its silences has the whole time.
    #[rstest::rstest]
    #[case::dead(&["a/", "b/d/", "b/e/"], true, &[], &["a/", "b/d/", "b/e/"])]
    #[case::alive(&["a/", "b/d/"], false, &["b/e/f/k"], &["a/", "b/d/"])]
    #[tokio::test(start_paused = true)]
    async fn a_deep_search_waits_once_for_a_dead_server(
        #[case] silent: &[&str],
        #[case] is_stopped: bool,
        #[case] found: &[&str],
        #[case] named: &[&str],
    ) -> Result<()> {
        let keys = ["a/d/f/k", "b/d/f/k", "b/e/f/k"];
        let source = SilentAbout::with_keys(&keys, silent).await?;
        let beside = search_beside(source, "*/*/*/k", 0, 100).await?;
        check!(is_stopped == (beside.took < SOON));
        check!(beside.is_stopped == is_stopped);
        check!(beside.keys == found);
        check!(beside.named == named);
        Ok(())
    }

    /// A run that a download ends while discovery still asks: what discovery found
    /// is listed if it needs no more requests, and else named.
    #[rstest::rstest]
    #[case::frontier("*/*/k", &["a/"], &[], &["a/", "b/p/", "b/q/"])]
    #[case::directories("*/*", &["a/"], &["b/p/", "b/q/"], &["a/"])]
    #[case::expanded("{a,b}/**", &["a/x/"], &[], &["a/x/", "b/"])]
    #[tokio::test(start_paused = true)]
    async fn a_run_that_ends_in_discovery_names_what_it_found(
        #[case] pattern: &str,
        #[case] silent: &[&str],
        #[case] found: &[&str],
        #[case] named: &[&str],
    ) -> Result<()> {
        let keys = ["a/x/1", "a/x/2", "b/p/1", "b/q/1"];
        let source = SilentAbout::with_keys(&keys, silent).await?;
        let mut scanner = S3GlobMatcher::parse(pattern.to_owned(), "/", false)?;
        scanner.max_parallelism = 2;
        // `b/` is then too wide to expand, and `a/` isn't.
        scanner.set_min_prefixes(100);
        scanner.set_probe_max_keys(1);
        let ended = std::time::Duration::from_secs(100);
        let beside = search_until(source, scanner, Some(ended)).await?;
        check!(beside.is_stopped);
        check!(beside.keys == found);
        check!(beside.named == named);
        Ok(())
    }

    /// A connection that is lost at the beginning of a step, after the one before
    /// gave something up, loses nothing.
    #[tokio::test(start_paused = true)]
    async fn a_reset_after_a_silence_is_only_tried_again() -> Result<()> {
        let source = SilentAbout::new(&["c/"]).await?;
        (source.resets.lock()).extend(["a/d/k", "b/d/k"].map(str::to_owned));
        let beside = search_beside(source, "*/*/k", 0, 100).await?;
        check!(beside.keys == ["a/d/k", "b/d/k"]);
        check!(beside.named == ["c/"]);
        check!(!beside.is_stopped);
        Ok(())
    }

    /// Whatever S3 is silent about, each match is listed, or lies under a name.
    #[tokio::test(start_paused = true)]
    async fn beside_a_silence_all_is_listed_or_named() -> Result<()> {
        let keys = ["a/d/k", "a/e/k", "a/k", "b/d/k", "c/d/k", "c/e/f/k"];
        let quiet = [
            "",
            "a/",
            "b/",
            "c/",
            "a/d/",
            "c/e/",
            "HEAD a/k",
            "HEAD b/d/k",
        ];
        let patterns = [
            "**",
            "*/**",
            "*/*/k",
            "{a,b,c}/*/k",
            "{a,b}/{d,e}/k",
            "{a,b,c}/*",
            "a/k",
        ];
        for pattern in patterns {
            let all = SilentAbout::with_keys(&keys, &[]).await?;
            let all = search_beside(all, pattern, 0, 100).await?;
            check!(!all.keys.is_empty() && all.named.is_empty(), "{pattern}");
            for (at, one) in quiet.iter().enumerate() {
                for other in &quiet[at..] {
                    for (min_prefixes, max_parallelism) in [(0, 1), (100, 100)] {
                        let source = SilentAbout::with_keys(&keys, &[one, other]).await?;
                        let beside =
                            search_beside(source, pattern, min_prefixes, max_parallelism).await?;
                        let case =
                            format!("{pattern} {min_prefixes} {max_parallelism} {one:?} {other:?}");
                        let is_told = |key: &&String| {
                            beside.keys.contains(key)
                                || beside.named.iter().any(|it| key.starts_with(it))
                        };
                        let untold: Vec<_> = all.keys.iter().filter(|key| !is_told(key)).collect();
                        check!(untold == Vec::<&String>::new(), "{case}");
                        check!(beside.took < 2 * SOON, "{case}");
                    }
                }
            }
        }
        Ok(())
    }

    /// Keep-going forwards every error, and a cancel stops forwarding.
    #[test]
    fn match_sender_keeps_going_until_cancelled() {
        use crate::run_control::ErrorPolicy;
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let (tx, mut rx) = MatchSender::channel(&control);
        tx.send_error(anyhow::anyhow!("first"));
        tx.send_matches(vec![object("between")]);
        tx.send_error(anyhow::anyhow!("second"));
        control.cancel();
        tx.send_matches(vec![object("after")]);
        tx.send_error(anyhow::anyhow!("third"));
        let (keys, errors) = drain_now(&mut rx);
        check!(keys == vec!["between"]);
        check!(errors == vec!["first", "second"]);
    }

    /// A prefix that holds a line break makes no line of its own.
    #[tokio::test]
    async fn what_is_said_of_a_prefix_is_one_line() -> Result<()> {
        crate::stderr_capture::sink_to_buffer();
        let control = RunControl::new(crate::run_control::ErrorPolicy::KeepGoing);
        let prefixes = BTreeSet::from(["a\nb/".to_owned()]);
        let absent = BTreeSet::from(["a\nb/c\nd".to_owned()]);
        let token = control.listing_token();
        let message = missing_prefixes_message(&prefixes, &absent, &BTreeSet::new(), &[], token);
        check!(
            message.as_deref()
                == Some(
                    "Searched for prefixes do not exist in the bucket:\n  a\u{fffd}b/\n    \
                     INVALID: c\u{fffd}d"
                )
        );
        let scanner = S3GlobMatcher::parse("*x*/k".to_owned(), "/", false)?;
        let engine = MockS3Engine::new(vec!["a\nb/k".to_owned()]);
        scanner.get_objects_keep_going(engine).await?;
        check!(crate::stderr_capture::sink_contents().contains("in prefixes:\n  a\u{fffd}b/\n"));
        Ok(())
    }

    /// A stopped run's empty prefix check reports no missing prefixes; a
    /// running one does.
    #[test]
    fn missing_prefixes_message_only_while_running() {
        use crate::run_control::ErrorPolicy;
        let prefixes = BTreeSet::from(["src/".to_string()]);
        let new_prefixes = BTreeSet::from(["src/a".to_string()]);
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let message = |control: &RunControl| {
            missing_prefixes_message(
                &prefixes,
                &new_prefixes,
                &BTreeSet::new(),
                &[],
                control.listing_token(),
            )
        };
        check!(message(&control).is_some());
        control.cancel();
        check!(message(&control) == None);
    }

    /// A page source that, like a real request, is made at once and
    /// answers only after the caller yields.
    struct YieldingSource {
        fake: FakeKeyspace,
    }

    impl crate::listing::PageSource for YieldingSource {
        async fn list_page(
            &self,
            request: &crate::listing::PageRequest,
        ) -> Result<crate::listing::RawPage, crate::listing::PageError> {
            let page = self.fake.list_page(request).await;
            tokio::task::yield_now().await;
            page
        }

        async fn head_object(
            &self,
            key: &str,
        ) -> Result<Option<S3Object>, crate::listing::PageError> {
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &crate::listing::BucketIdentity {
            self.fake.identity()
        }
    }

    /// Dropping the match stream's receiver (`ls | head`) cancels the run:
    /// the page in flight when the reader went away is the last request.
    #[tokio::test]
    async fn dropping_the_receiver_stops_the_listing() -> Result<()> {
        use crate::run_control::{ErrorPolicy, StopCause};

        let mut scanner = S3GlobMatcher::parse("src/**".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let keys: Vec<String> = (0..10).map(|i| format!("src/{i:02}")).collect();
        let fake = FakeKeyspace::new(keys, 1);
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let (tx, mut rx) = MatchSender::channel(&control);
        scanner
            .get_objects(
                S3Engine::new(Direct::new(YieldingSource { fake: fake.clone() })),
                tx,
            )
            .await?;

        let first = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv()).await?;
        check!(let Some(Ok(_)) = first);
        drop(rx);
        // Long enough for the listing to request every remaining page if
        // nothing stops it.
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }

        check!(control.end().into_parts().0 == StopCause::Cancelled);
        // The first page (which also proved `src/` exists) and the page in
        // flight when the receiver was dropped. Nothing after.
        check!(
            fake.requests().len() == 2,
            "requests: {:?}",
            fake.requests()
        );
        Ok(())
    }

    /// Threads sending matches race a fail-fast error: no match arrives
    /// after the error that stopped the listing. A race can't be forced,
    /// so this catches a send made after the lock is released only most
    /// of the time; the guarantee is that the send happens under the lock.
    #[test]
    fn match_sender_no_match_after_the_stopping_error_under_contention() {
        use crate::run_control::ErrorPolicy;
        const SENDERS: usize = 4;
        for _round in 0..200 {
            let control = RunControl::new(ErrorPolicy::FailFast);
            let (tx, mut rx) = MatchSender::channel(&control);
            let barrier = std::sync::Barrier::new(SENDERS + 1);
            std::thread::scope(|s| {
                for _ in 0..SENDERS {
                    let tx = tx.clone();
                    let barrier = &barrier;
                    s.spawn(move || {
                        barrier.wait();
                        for _ in 0..50 {
                            tx.send_matches(vec![object("m")]);
                        }
                    });
                }
                let tx = tx.clone();
                let barrier = &barrier;
                s.spawn(move || {
                    barrier.wait();
                    tx.send_error(anyhow::anyhow!("stop"));
                });
            });
            let mut seen_error = false;
            let mut after_error = 0;
            while let Ok(batch) = rx.try_recv() {
                match batch {
                    Ok(_) if seen_error => after_error += 1,
                    Ok(_) => {}
                    Err(_) => seen_error = true,
                }
            }
            check!(seen_error);
            check!(after_error == 0);
        }
    }

    /// A page source that parks its `park_at`-th list request (counting
    /// from 0) until `release` is notified, before passing it to the fake.
    struct ParkingSource {
        fake: FakeKeyspace,
        calls: std::sync::atomic::AtomicUsize,
        park_at: usize,
        reached: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl crate::listing::PageSource for ParkingSource {
        async fn list_page(
            &self,
            request: &crate::listing::PageRequest,
        ) -> Result<crate::listing::RawPage, crate::listing::PageError> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == self.park_at {
                self.reached.notify_one();
                self.release.notified().await;
            }
            self.fake.list_page(request).await
        }

        async fn head_object(
            &self,
            key: &str,
        ) -> Result<Option<S3Object>, crate::listing::PageError> {
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &crate::listing::BucketIdentity {
            self.fake.identity()
        }
    }

    /// A cancel mid-listing drops the parked request, and no further page
    /// is requested, even once the request is released.
    #[tokio::test]
    async fn cancel_mid_listing_requests_no_further_page() -> Result<()> {
        use crate::run_control::ErrorPolicy;

        let mut scanner = S3GlobMatcher::parse("src/**".to_string(), "/", false)?;
        scanner.set_min_prefixes(0);
        let keys: Vec<String> = (0..10).map(|i| format!("src/{i:02}")).collect();
        let fake = FakeKeyspace::new(keys, 1);
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        // Request 0 is discovery's existence check of `src/`; requests 1
        // and 2 are the first two pages of the listing of `src/`.
        let park_at = 3;
        let source = ParkingSource {
            fake: fake.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            park_at,
            reached: Arc::clone(&reached),
            release: Arc::clone(&release),
        };
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let (tx, mut rx) = MatchSender::channel(&control);
        scanner
            .get_objects(S3Engine::new(Direct::new(source)), tx)
            .await?;

        tokio::time::timeout(std::time::Duration::from_secs(10), reached.notified()).await?;
        control.cancel();
        // A listing that was not dropped would carry on from here.
        release.notify_one();
        let mut keys_seen = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while let Some(batch) = rx.recv().await {
                keys_seen.extend(batch.into_iter().flatten().map(|r| r.key()));
            }
        })
        .await?;

        // The pages before the cancel were listed and delivered.
        check!(
            keys_seen == vec!["src/00", "src/01"],
            "requests: {:?}",
            fake.requests()
        );
        check!(
            fake.requests().len() == park_at,
            "requests: {:?}",
            fake.requests()
        );
        Ok(())
    }

    /// `(kind key)` of every match of `glob` over `keys`, sorted, through
    /// the real engine in the given `cross_delim` mode.
    async fn list_in_mode(glob: &str, keys: &[&str], cross_delim: bool) -> Result<Vec<String>> {
        list_with_delimiter('/', glob, keys, cross_delim).await
    }

    /// [`list_in_mode`] with any delimiter.
    async fn list_with_delimiter(
        delimiter: char,
        glob: &str,
        keys: &[&str],
        cross_delim: bool,
    ) -> Result<Vec<String>> {
        let scanner = S3GlobMatcher::parse(glob.to_string(), &delimiter.to_string(), cross_delim)?;
        let fake = FakeKeyspace::new(keys.iter().copied(), 1000);
        let engine = S3Engine::new(Direct::new(fake));
        drain(scanner.get_objects_keep_going(engine).await?).await
    }

    /// `(kind key)` of every match of `run`, sorted; an error if it had one.
    async fn drain(mut run: TestRun) -> Result<Vec<String>> {
        let mut got = Vec::new();
        while let Some(batch) = run.rx.recv().await {
            got.extend(
                batch?
                    .into_iter()
                    .map(|r| format!("{} {}", r.kind(), r.key())),
            );
        }
        got.sort();
        Ok(got)
    }

    /// ARCHITECTURE.md § *Glob semantics*: a `*` that is a whole path
    /// component matches one or more characters. Each row runs in both
    /// `cross_delim` modes; `(off, on)` is the output in each.
    #[tokio::test]
    async fn a_star_component_never_matches_an_empty_component() -> Result<()> {
        type Row = (
            &'static str,
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
            &'static [&'static str],
        );
        const FOO: &[&str] = &["OBJ foo/a", "OBJ foo/b", "OBJ foo/c"];
        let rows: &[Row] = &[
            // The `*` ends the pattern: the parent `foo/` is not a match.
            (
                "parent_prefix",
                "foo/*",
                &["foo/a", "foo/b", "foo/c"],
                FOO,
                FOO,
            ),
            // Nor is a folder-marker key `foo/`.
            (
                "folder_marker",
                "foo/*",
                &["foo/", "foo/a"],
                &["OBJ foo/a"],
                &["OBJ foo/a"],
            ),
            // In the middle: `a//b` has an empty second component.
            (
                "empty_middle",
                "a/*/b",
                &["a//b", "a/x/b"],
                &["OBJ a/x/b"],
                &["OBJ a/x/b"],
            ),
            // A trailing delimiter's `SyntheticAny` is a whole `*`.
            (
                "trailing_delimiter",
                "foo/",
                &["foo/", "foo/a"],
                &["OBJ foo/a"],
                &["OBJ foo/a"],
            ),
            // A class is a `Choice`, merged with the literals beside it.
            (
                "class_is_a_literal",
                "foo[/]*",
                &["foo/", "foo/a"],
                &["OBJ foo/a"],
                &["OBJ foo/a"],
            ),
            // Every left alternative ends with the delimiter.
            (
                "brace_left",
                "{a/,b/}*",
                &["a/", "a/x", "b/y"],
                &["OBJ a/x", "OBJ b/y"],
                &["OBJ a/x", "OBJ b/y"],
            ),
            // Every right alternative starts with it: `/a` has an empty
            // first component.
            (
                "brace_right",
                "*{/a,/b}",
                &["/a", "x/a", "x/c"],
                &["OBJ x/a"],
                &["OBJ x/a"],
            ),
            // An empty alternative where the brace starts the pattern.
            (
                "empty_alternative_left",
                "{,a/}*",
                &["/", "a//", "b"],
                &["OBJ b", "PRE a/"],
                &["OBJ b", "PRE a/"],
            ),
            // An empty alternative where the brace ends the pattern.
            (
                "empty_alternative_right",
                "*{/a,}",
                &["/", "/a", "x", "x/a"],
                &["OBJ x", "OBJ x/a", "PRE x/"],
                &["OBJ x", "OBJ x/a", "PRE x/"],
            ),
            // The empty prefix is never a match.
            (
                "star_alone",
                "*",
                &["root.txt", "dir/x"],
                &["OBJ root.txt", "PRE dir/"],
                &["OBJ root.txt", "PRE dir/"],
            ),
            // The delimiter after `**` is optional, so the `*` takes `a`,
            // and the match may be a folder.
            (
                "star_after_recursive_delimiter",
                "**/*",
                &["a/"],
                &["OBJ a/"],
                &["OBJ a/"],
            ),
            // A `*` written after `**/` is whole: the marker `foo/` is out.
            (
                "star_after_recursive",
                "foo/**/*",
                &["foo/", "foo/a"],
                &["OBJ foo/a"],
                &["OBJ foo/a"],
            ),
            // A synthetic `*` after `**/` is exempt: `a/**/` reads as `a/**`.
            (
                "synthetic_after_recursive",
                "a/**/",
                &["a/", "a/x"],
                &["OBJ a/", "OBJ a/x"],
                &["OBJ a/", "OBJ a/x"],
            ),
            // With `cross_delim` on, a `?` that takes the delimiter is not
            // a literal one, so the `*` after it may be empty.
            (
                "question_takes_the_delimiter",
                "a?*",
                &["a/x"],
                &[],
                &["OBJ a/x", "PRE a/"],
            ),
            // Controls: a `*` inside a component, `**`, a literal and a
            // mixed brace still match the empty string.
            (
                "inside_a_component",
                "a*",
                &["a/x"],
                &["PRE a/"],
                &["PRE a/"],
            ),
            (
                "recursive",
                "foo/**",
                &["foo/", "foo/a"],
                &["OBJ foo/", "OBJ foo/a"],
                &["OBJ foo/", "OBJ foo/a"],
            ),
            ("literal", "foo", &["foo/a"], &["PRE foo/"], &["PRE foo/"]),
            (
                "mixed_brace",
                "{a/,b}*",
                &["a/x"],
                &["OBJ a/x", "PRE a/"],
                &["OBJ a/x", "PRE a/"],
            ),
        ];
        let mut wrong = Vec::new();
        for (name, glob, keys, off, on) in rows {
            for (cross_delim, want) in [(false, off), (true, on)] {
                let got = list_in_mode(glob, keys, cross_delim).await?;
                if got != *want {
                    wrong.push(format!(
                        "{name}: {glob:?} over {keys:?} (cross_delim {cross_delim}): got {got:?}, want {want:?}"
                    ));
                }
            }
        }
        // The empty right alternative again, on the matcher itself, so a
        // loss in discovery can't hide a wrong match.
        for cross_delim in [false, true] {
            let m = S3GlobMatcher::parse("*{/a,}".to_owned(), "/", cross_delim)?;
            for key in ["/a", "/"] {
                if m.matches_key(key) {
                    wrong.push(format!(
                        "empty_alternative_right_regex: \"*{{/a,}}\" matches {key:?} (cross_delim {cross_delim})"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    /// ARCHITECTURE.md § *An empty alternative matches an empty name*, in
    /// both engines' `get_exact`.
    #[tokio::test]
    async fn an_empty_alternative_matches_the_folder_with_an_empty_name() -> Result<()> {
        type Row = (
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
        );
        let rows: &[Row] = &[
            ("{bac,}", &["/b"], &["PRE /"]),
            ("{bac,}", &["/"], &["PRE /"]),
            ("{bac,}", &["//b"], &["PRE /"]),
            ("{bac,}", &["b"], &[]),
            ("{bac,}", &["/b", "bac"], &["OBJ bac", "PRE /"]),
            ("{}", &["/b"], &["PRE /"]),
            ("", &["/b"], &["PRE /"]),
            // A whole `*` never matches an empty name, and a recursive
            // pattern outputs keys only.
            ("*", &["/b"], &[]),
            ("**", &["/b"], &["OBJ /b"]),
        ];
        let mut wrong = Vec::new();
        for (glob, keys, want) in rows {
            for cross_delim in [false, true] {
                let real = list_in_mode(glob, keys, cross_delim).await?;
                let mock = MockS3Engine::new(keys.iter().map(|k| (*k).to_owned()).collect());
                let scanner = S3GlobMatcher::parse((*glob).to_owned(), "/", cross_delim)?;
                let mock = drain(scanner.get_objects_keep_going(mock).await?).await?;
                for (engine, got) in [("S3Engine", real), ("MockS3Engine", mock)] {
                    if got != *want {
                        wrong.push(format!(
                            "{engine}: {glob:?} over {keys:?} (cross_delim {cross_delim}): got {got:?}, want {want:?}"
                        ));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    /// The check for the folder with an empty name is one listing and no
    /// head of `""`, and its failure costs only that folder.
    #[tokio::test]
    async fn the_empty_candidate_is_checked_like_the_others() -> Result<()> {
        let scanner = S3GlobMatcher::parse("{bac,}".to_owned(), "/", false)?;
        let run = async |fake: &FakeKeyspace| {
            let engine = S3Engine::new(Direct::new(fake.clone()));
            Ok::<_, anyhow::Error>(
                collect_list(scanner.get_objects_keep_going(engine).await?).await,
            )
        };

        let fake = FakeKeyspace::new(["/b", "bac"], 1000);
        check!(run(&fake).await? == (vec!["/".to_owned(), "bac".to_owned()], 0));
        let (mut heads, mut folder_checks) = (Vec::new(), Vec::new());
        for request in fake.requests() {
            match request {
                FakeRequest::Head(key) => heads.push(key),
                FakeRequest::List(page) if page.prefix == "/" => folder_checks.push(page),
                FakeRequest::List(_) => {}
            }
        }
        check!(heads == vec!["bac"]);
        check!(folder_checks.len() == 1);
        check!(folder_checks[0].max_keys == Some(1));

        let fake = FakeKeyspace::new(["/b", "bac"], 1000);
        fake.fail_page("/", None, Some(1), 0);
        check!(run(&fake).await? == (vec!["bac".to_owned()], 1));
        check!(fake.pending_faults() == 0);
        Ok(())
    }

    /// ARCHITECTURE.md § *A match may be a folder, once*: the table there.
    /// `(off, on)` is the output in each `cross_delim` mode. The oracle
    /// can't check this rule, since it reads the same `EntityMatcher`.
    #[tokio::test]
    async fn a_match_may_be_a_folder_once() -> Result<()> {
        type Row = (
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
            &'static [&'static str],
        );
        let rows: &[Row] = &[
            (
                "a",
                &["a", "a/", "a//"],
                &["OBJ a", "PRE a/"],
                &["OBJ a", "PRE a/"],
            ),
            // A part that takes the delimiter has already named the folder.
            ("[!x]", &["//"], &[], &["PRE /"]),
            ("*/?", &["a///"], &[], &["PRE a//"]),
            ("a?", &["a//"], &[], &["PRE a/"]),
            ("a??", &["a//"], &[], &["PRE a//"]),
            ("a?*", &["a//x"], &[], &["PRE a/"]),
            // So has a part that matches nothing after a delimiter.
            ("a{/,}*", &["a//x"], &["PRE a/"], &["PRE a/"]),
            ("a/{x,}", &["a//x"], &["PRE a/"], &["PRE a/"]),
            ("{a/,b}*", &["a//x"], &["PRE a/"], &["PRE a/"]),
            ("{a/,b}", &["a//x"], &["PRE a/"], &["PRE a/"]),
            // A whole `*` never ends in the delimiter. S3 rolls the marker key
            // `a/b/` up into the common prefix.
            (
                "a/",
                &["a/", "a//", "a/b/", "a/b//"],
                &["PRE a/b/"],
                &["PRE a/b/"],
            ),
            (
                "a/*",
                &["a/", "a//", "a/b/", "a/b//"],
                &["PRE a/b/"],
                &["PRE a/b/"],
            ),
            // `**` takes any number of delimiters.
            (
                "a/**",
                &["a/", "a//", "a/b//"],
                &["OBJ a/", "OBJ a//", "OBJ a/b//"],
                &["OBJ a/", "OBJ a//", "OBJ a/b//"],
            ),
            (
                "a/**/",
                &["a/", "a//", "a/b//"],
                &["OBJ a/", "OBJ a//", "OBJ a/b//"],
                &["OBJ a/", "OBJ a//", "OBJ a/b//"],
            ),
            ("**/*", &["a/", "a//"], &["OBJ a/"], &["OBJ a/"]),
            ("**b?", &["b/", "b//"], &[], &["OBJ b/"]),
        ];
        let mut wrong = Vec::new();
        for (glob, keys, off, on) in rows {
            for (cross_delim, want) in [(false, off), (true, on)] {
                let got = list_in_mode(glob, keys, cross_delim).await?;
                if got != *want {
                    wrong.push(format!(
                        "{glob:?} over {keys:?} (cross_delim {cross_delim}): got {got:?}, want {want:?}"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    /// ARCHITECTURE.md § *The delimiter is any one character*: a delimiter
    /// special to a regex is that character alone, and one special to a
    /// glob is the delimiter when it is in brackets. The output is the same
    /// in both `cross_delim` modes.
    #[tokio::test]
    async fn a_bracketed_delimiter_is_the_delimiter() -> Result<()> {
        type Row = (
            char,
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
        );
        let rows: &[Row] = &[
            (
                '.',
                "a*",
                &["ab", "ab.c", "abX"],
                &["OBJ ab", "OBJ abX", "PRE ab."],
            ),
            ('.', "*.b", &["a.b", "a.bX", "aXb"], &["OBJ a.b"]),
            ('|', "a*", &["ab", "ab|c", "zz"], &["OBJ ab", "PRE ab|"]),
            ('|', "*|b", &["a|b", "a", "b", "zz"], &["OBJ a|b"]),
            (
                '*',
                "foo[*]*",
                &["foo*", "foo*a", "foo*a*b", "foob"],
                &["OBJ foo*a", "PRE foo*a*"],
            ),
            (
                '*',
                "foo[*]",
                &["foo*", "foo*a", "foo*a*b", "foob"],
                &["OBJ foo*a", "PRE foo*a*"],
            ),
            ('*', "foo*", &["foo*a", "foob"], &["OBJ foob", "PRE foo*"]),
            ('*', "**[*]*", &["a", "x*b"], &["OBJ a", "OBJ x*b"]),
            (
                '[',
                "foo[[]*",
                &["foo[", "foo[a", "foo[a[b", "foob"],
                &["OBJ foo[a", "PRE foo[a["],
            ),
        ];
        let mut wrong = Vec::new();
        for (delimiter, glob, keys, want) in rows {
            for cross_delim in [false, true] {
                let got = list_with_delimiter(*delimiter, glob, keys, cross_delim).await?;
                if got != *want {
                    wrong.push(format!(
                        "{glob:?} over {keys:?} by {delimiter:?} (cross_delim {cross_delim}): got {got:?}, want {want:?}"
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        // `[!` starts a negated class, whatever the delimiter.
        assert!(S3GlobMatcher::parse("foo[!]".to_owned(), "!", true).is_err());
        Ok(())
    }

    /// The regex crate refuses it, which is an error and not a panic.
    #[test]
    fn a_pattern_too_large_to_compile_is_an_error() {
        let err = S3GlobMatcher::parse("?".repeat(400_000), "/", true).unwrap_err();
        let err = format!("{err:#}");
        assert!(err.contains("exceeds size limit"), "{err}");
    }

    /// Each match is emitted once, however many of discovery's paths reach
    /// it. A folder-marker key `a/` and the directory `a/` are two matches.
    #[tokio::test]
    async fn each_match_is_emitted_once() -> Result<()> {
        let cases: &[(&str, &[&str], &[&str])] = &[
            // The prefix `a` is the key `a`.
            ("a*", &["a"], &["OBJ a"]),
            // The prefix `a` is the directory `a/`.
            ("a*", &["a/x"], &["PRE a/"]),
            // Both, beside a key the scan finds under the prefix.
            ("a*", &["a", "a/x", "ab"], &["OBJ a", "OBJ ab", "PRE a/"]),
            // Prefixes from an alternation.
            ("{a,b}*", &["a", "b", "b/c"], &["OBJ a", "OBJ b", "PRE b/"]),
            // Prefixes found by an earlier scan, a level down.
            ("a*/b*", &["a/b", "a/b/c"], &["OBJ a/b", "PRE a/b/"]),
            // The marker key `a/` beside the directory `a/` it names. The
            // brace's alternatives disagree about ending in the delimiter,
            // so its `*` may match empty (ARCHITECTURE.md § *Glob
            // semantics*, brace neighbours).
            ("a/{,b}*", &["a/", "a/x"], &["OBJ a/", "OBJ a/x", "PRE a/"]),
            // A directory match is not scanned again by a later `Any`. The
            // empty alternative keeps the trailing `SyntheticAny` from being
            // a whole component, so `ab/` itself matches.
            ("*{a,b}*{/,}", &["ab/a"], &["OBJ ab/a", "PRE ab/"]),
            // Scanning `a` lists everything scanning `aa` would.
            ("{aa,a}[!b]", &["aa"], &["OBJ aa"]),
            // Listing `d` lists everything under `dc` too.
            ("{d,dc}**", &["dc", "dc/x"], &["OBJ dc", "OBJ dc/x"]),
        ];
        let mut wrong = Vec::new();
        for (glob, keys, want) in cases {
            let scanner = S3GlobMatcher::parse(glob.to_string(), "/", false)?;
            let fake = FakeKeyspace::new(keys.iter().copied(), 1000);
            let mut run = scanner
                .get_objects_keep_going(S3Engine::new(Direct::new(fake)))
                .await?;
            let mut got = Vec::new();
            while let Some(batch) = run.rx.recv().await {
                got.extend(
                    batch?
                        .into_iter()
                        .map(|r| format!("{} {}", r.kind(), r.key())),
                );
            }
            got.sort();
            if got != *want {
                wrong.push(format!(
                    "{glob:?} over {keys:?}: got {got:?}, want {want:?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    fn limit(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    /// `(kind key)` of every match, sorted, and the errors.
    async fn list_with_limit(
        glob: &str,
        keys: &[&str],
        max_prefixes: Option<NonZeroUsize>,
    ) -> Result<(Vec<String>, Vec<ListingError>)> {
        let mut scanner = S3GlobMatcher::parse(glob.to_string(), "/", false)?;
        if let Some(max) = max_prefixes {
            scanner.set_max_prefixes(max);
        }
        let fake = FakeKeyspace::new(keys.iter().copied(), 1000);
        let mut run = scanner
            .get_objects_keep_going(S3Engine::new(Direct::new(fake)))
            .await?;
        let mut got = Vec::new();
        let mut errors = Vec::new();
        while let Some(batch) = run.rx.recv().await {
            match batch {
                Ok(batch) => got.extend(
                    batch
                        .into_iter()
                        .map(|r| format!("{} {}", r.kind(), r.key())),
                ),
                Err(e) => errors.push(e),
            }
        }
        got.sort();
        Ok((got, errors))
    }

    /// Discovery that would grow a frontier that later steps spend requests
    /// on past `max_prefixes` sends what it holds, then one `PrefixLimit`
    /// naming the glob so far: the output is a repeat-free part of the full
    /// run's. A frontier only local steps consume is not limited, so those
    /// runs equal the full run with no error. Each `Any` fixture scans one
    /// root, so what is held at a stop doesn't depend on scan order.
    #[tokio::test]
    async fn discovery_stopped_at_max_prefixes_reports_the_limit() -> Result<()> {
        let keys = &[
            "a", "a/x", "aa/x", "ab/x", "b", "bc", "bd/x", "c", "cd", "ce/x", "e/x/1", "e/y",
        ];
        // (glob, limit, `Some((glob named in the error, output))` for a stop,
        // `None` for a run that must equal the full run with no error)
        type Want = Option<(&'static str, &'static [&'static str])>;
        let cases: &[(&str, usize, Want)] = &[
            // An `Any` at the end: its six common prefixes cost nothing more.
            ("*", 2, None),
            // An `Any` followed only by filters (`*.txt`-style).
            ("*d", 1, None),
            ("*{c,d}", 1, None),
            // The `Any` site: a scanning `Any` comes next. The first-level
            // directories don't match `*/*`: its last `*` is a whole
            // component.
            ("*/*", 3, Some(("*", &[]))),
            // The `Any` site: a filter, then a scanning `Any`.
            ("*d/*", 1, Some(("*", &[]))),
            // The same sites, where the stopped scan's common prefixes
            // match the whole pattern and reach the output: the empty
            // alternative keeps the last `*` from being whole.
            (
                "*{/,}*",
                3,
                Some((
                    "*",
                    &[
                        "OBJ a", "OBJ b", "OBJ bc", "OBJ c", "OBJ cd", "PRE a/", "PRE aa/",
                        "PRE ab/", "PRE bd/", "PRE ce/", "PRE e/",
                    ],
                )),
            ),
            ("*d{/,}*", 1, Some(("*", &["OBJ cd", "PRE bd/"]))),
            // An `Any` followed by appends is held unchecked: the appends
            // check their own six candidates, and name the glob through
            // them.
            ("*/x", 3, Some(("*/x", &[]))),
            // The `Any` site: `**` comes next. A recursive pattern sends no
            // directories, and no top-level key matches.
            ("*/**", 2, Some(("*", &[]))),
            // The simple-append site: two constructed prefixes, before any
            // is checked.
            ("{a,b}*", 1, Some(("{a,b}", &[]))),
            // The appends site: the `Any` finds three prefixes, held
            // unchecked, and appending `b` and `c` to each makes six.
            ("a*/{b,c}", 3, Some(("a*/{b,c}", &[]))),
        ];
        let mut wrong = Vec::new();
        for (glob, max, want) in cases {
            let (full, full_errors) = list_with_limit(glob, keys, None).await?;
            assert!(full_errors.is_empty(), "{glob:?}: {full_errors:?}");
            let (got, errors) = list_with_limit(glob, keys, Some(limit(*max))).await?;
            let ok = match want {
                None => errors.is_empty() && got == full,
                Some((want_glob, want_output)) => {
                    let repeated = got.iter().tuple_windows().any(|(a, b)| a == b);
                    let invented = got.iter().any(|m| !full.contains(m));
                    let limit_ok = matches!(
                        errors.as_slice(),
                        [ListingError::PrefixLimit(l)]
                            if l.glob() == *want_glob && l.limit() == limit(*max)
                    );
                    got == *want_output && !repeated && !invented && limit_ok
                }
            };
            if !ok {
                wrong.push(format!(
                    "{glob:?} limit {max}: got {got:?}, errors {errors:?}, full {full:?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }

    /// An appends step that finds nothing while objects are held keeps the
    /// set before it, which its `Any` held unchecked because the appends
    /// check their own candidates. A later scan of that set is checked
    /// first: here five directories against a limit of 2. The appends build
    /// only the two candidates whose prefix ends in `b/`, so they pass the
    /// limit themselves.
    #[tokio::test]
    async fn a_kept_unchecked_set_is_checked_before_it_is_scanned() -> Result<()> {
        let keys = &["q", "ab/k", "cb/k", "d/k", "e/k", "f/k"];
        let (full, full_errors) = list_with_limit("*{q,b/x}*", keys, None).await?;
        assert!(full_errors.is_empty(), "{full_errors:?}");
        assert_eq!(full, ["OBJ q"]);
        let (got, errors) = list_with_limit("*{q,b/x}*", keys, Some(limit(2))).await?;
        assert_eq!(got, ["OBJ q"]);
        assert!(
            matches!(
                errors.as_slice(),
                [ListingError::PrefixLimit(l)] if l.glob() == "*{q,b/x}*" && l.limit() == limit(2)
            ),
            "{errors:?}"
        );
        Ok(())
    }
}
