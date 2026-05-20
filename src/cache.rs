//! In-memory cache of S3 listings keyed by scanned prefix.
//!
//! The cache tracks two things:
//!
//! 1. **`scanned`**: a map from prefix → [`ScanState`]. A prefix is either
//!    fully listed ([`ScanState::Complete`]) or partially listed
//!    ([`ScanState::Partial`]) along with the S3 continuation token (when
//!    available) so a future scan can resume.
//! 2. **`objects`**: a map from S3 object key → [`ObjectMeta`]. Objects are
//!    inserted whenever they're observed, even mid-partial-scan. Duplicate
//!    inserts are last-write-wins.
//!
//! Coverage (`is_covered`) is computed against the `scanned` map alone and
//! honors **`Complete` entries only**: partial scans capture real data but
//! do **not** subsume children for cache-hit purposes. See
//! `tasks/daemon/REQUIREMENTS.md` "Cache invariants".
//!
//! This module is intentionally engine-free; integration with
//! `S3GlobMatcher` lives in task 005 (`CachedEngine`).

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use aws_sdk_s3::primitives::DateTime;

use crate::glob_matcher::PrefixResult;
use crate::{RestoreStatus, S3Object};

/// State of a scan rooted at some prefix.
#[derive(Debug, Clone)]
pub(crate) enum ScanState {
    /// The prefix was listed in full; every object under it is present in
    /// the cache.
    Complete,
    /// Listing started but stopped before exhausting the prefix.
    /// `continuation` carries the S3 `NextContinuationToken` at the stop
    /// point when the engine can supply one; for `**`-style scans that
    /// fan out across many prefixes there is no single token and the
    /// field is `None`.
    Partial {
        continuation: Option<String>,
        reason: PartialReason,
    },
}

/// Why a scan stopped before completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartialReason {
    /// The session's policy cap on results / prefixes / pages was hit.
    PolicyCap,
    /// The page budget allotted to this scan was exhausted.
    PageBudget,
    /// The caller cancelled the scan mid-flight.
    Cancelled,
}

/// Metadata mirroring the fields s3glob reads from an
/// `aws_sdk_s3::types::Object`. The object's key is the map key in the
/// cache, so it's not stored here.
///
/// We keep this distinct from [`crate::S3Object`] so the cache module stays
/// self-contained and avoids requiring `Clone` on the existing struct. The
/// field set is identical (minus `key`).
#[derive(Debug, Clone)]
pub(crate) struct ObjectMeta {
    pub size: i64,
    pub last_modified: DateTime,
    pub etag: Option<String>,
    pub storage_class: Option<String>,
    pub checksum_algorithms: Option<Vec<String>>,
    pub restore_status: Option<RestoreStatus>,
}

impl ObjectMeta {
    fn to_s3_object(&self, key: &str) -> S3Object {
        S3Object {
            key: key.to_owned(),
            size: self.size,
            last_modified: self.last_modified,
            etag: self.etag.clone(),
            storage_class: self.storage_class.clone(),
            checksum_algorithms: self.checksum_algorithms.clone(),
            restore_status: self.restore_status.clone(),
        }
    }
}

/// Summary statistics used by status surfaces (TUI cache pane, daemon
/// `cache_stats` response, etc.).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CacheStats {
    pub objects: usize,
    pub scanned_regions: usize,
}

/// Trait over caches of S3 listings. The MVP implementation
/// ([`InMemoryCache`]) keeps everything in process memory; disk-backed
/// impls are permissible later (see `REQUIREMENTS.md`).
pub(crate) trait Cache: Send + Sync {
    /// Record a scan outcome for `prefix`. A `Complete` state upgrades any
    /// prior `Partial` entry unconditionally. A `Partial` state does **not**
    /// downgrade an existing `Complete` entry — once Complete, always
    /// Complete.
    fn record_scanned(&mut self, prefix: &str, state: ScanState);

    /// Insert (or overwrite) an object's metadata. Inserts that occur
    /// during a `Partial` scan are still queryable via [`Cache::matching`].
    fn insert_object(&mut self, key: String, meta: ObjectMeta);

    /// Whether `key_prefix` is byte-prefixed by some `Complete` scan.
    /// **Partial entries are ignored.** Defined over byte-prefix, so
    /// `foo/` does **not** cover `food/`.
    fn is_covered(&self, key_prefix: &str) -> bool;

    /// Current [`ScanState`] for an exact prefix key, if any.
    fn scan_state(&self, prefix: &str) -> Option<&ScanState>;

    /// Subset of `needed` not already byte-prefixed by some `Complete`
    /// entry. Equivalent to `needed.filter(|p| !is_covered(p))`.
    fn uncovered(&self, needed: &BTreeSet<String>) -> BTreeSet<String>;

    /// Stream objects whose keys match `regex`, in BTreeMap (sorted-key)
    /// order. Wraps cached objects in [`PrefixResult::Object`] so callers
    /// can treat the iterator as if it came straight from the engine.
    fn matching<'a>(
        &'a self,
        regex: &'a regex::Regex,
    ) -> Box<dyn Iterator<Item = PrefixResult> + 'a>;

    /// Snapshot of the `scanned` map for diagnostics / persistence.
    fn scanned_snapshot(&self) -> Vec<(String, ScanState)>;

    fn stats(&self) -> CacheStats;
}

/// Default in-process cache. Two `BTreeMap`s for O(log n) prefix-range
/// queries and deterministic iteration order.
#[derive(Debug, Default)]
pub(crate) struct InMemoryCache {
    scanned: BTreeMap<String, ScanState>,
    objects: BTreeMap<String, ObjectMeta>,
}

impl InMemoryCache {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Cache for InMemoryCache {
    fn record_scanned(&mut self, prefix: &str, state: ScanState) {
        if matches!(
            (self.scanned.get(prefix), &state),
            (Some(ScanState::Complete), ScanState::Partial { .. })
        ) {
            return; // never downgrade Complete
        }
        self.scanned.insert(prefix.to_owned(), state);
    }

    fn insert_object(&mut self, key: String, meta: ObjectMeta) {
        // Last-write-wins; S3 truth is the same key.
        self.objects.insert(key, meta);
    }

    fn is_covered(&self, key_prefix: &str) -> bool {
        // Walk the scanned map backwards from `key_prefix`, returning true
        // on the first `Complete` whose key is a byte-prefix of
        // `key_prefix`. Reverse iteration starting at `<=key_prefix`
        // visits longer-or-equal candidates first, but shorter prefixes
        // also live in this range (e.g. "f" < "foo/bar") — so we must
        // keep scanning past non-prefix entries rather than early-exit.
        // Typically a single step finds the match or proves absence.
        self.scanned
            .range::<str, _>((Bound::Unbounded, Bound::Included(key_prefix)))
            .rev()
            .any(|(q, state)| {
                matches!(state, ScanState::Complete) && key_prefix.starts_with(q.as_str())
            })
    }

    fn scan_state(&self, prefix: &str) -> Option<&ScanState> {
        self.scanned.get(prefix)
    }

    fn uncovered(&self, needed: &BTreeSet<String>) -> BTreeSet<String> {
        needed
            .iter()
            .filter(|p| !self.is_covered(p))
            .cloned()
            .collect()
    }

    fn matching<'a>(
        &'a self,
        regex: &'a regex::Regex,
    ) -> Box<dyn Iterator<Item = PrefixResult> + 'a> {
        Box::new(self.objects.iter().filter_map(|(key, meta)| {
            if regex.is_match(key) {
                Some(PrefixResult::Object(meta.to_s3_object(key)))
            } else {
                None
            }
        }))
    }

    fn scanned_snapshot(&self) -> Vec<(String, ScanState)> {
        self.scanned
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn stats(&self) -> CacheStats {
        CacheStats {
            objects: self.objects.len(),
            scanned_regions: self.scanned.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use regex::Regex;

    fn meta() -> ObjectMeta {
        ObjectMeta {
            size: 42,
            last_modified: DateTime::from_millis(0),
            etag: None,
            storage_class: None,
            checksum_algorithms: None,
            restore_status: None,
        }
    }

    fn partial() -> ScanState {
        ScanState::Partial {
            continuation: None,
            reason: PartialReason::PageBudget,
        }
    }

    #[test]
    fn complete_covers_descendants() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", ScanState::Complete);
        assert!(c.is_covered("foo/"));
        assert!(c.is_covered("foo/bar/baz"));
        assert!(c.is_covered("foo/x"));
    }

    #[test]
    fn partial_does_not_cover_descendants() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", partial());
        assert!(!c.is_covered("foo/"));
        assert!(!c.is_covered("foo/bar/baz"));
        // The scan state is still readable even though coverage is off.
        assert!(matches!(
            c.scan_state("foo/"),
            Some(ScanState::Partial { .. })
        ));
    }

    #[test]
    fn partial_upgrades_to_complete() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", partial());
        assert!(!c.is_covered("foo/bar"));
        c.record_scanned("foo/", ScanState::Complete);
        assert!(c.is_covered("foo/bar"));
        assert!(matches!(c.scan_state("foo/"), Some(ScanState::Complete)));
    }

    #[test]
    fn complete_does_not_downgrade_to_partial() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", ScanState::Complete);
        c.record_scanned("foo/", partial());
        assert!(matches!(c.scan_state("foo/"), Some(ScanState::Complete)));
        assert!(c.is_covered("foo/bar"));
    }

    #[test]
    fn byte_prefix_not_path_prefix() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", ScanState::Complete);
        // Coverage is byte-prefix of the recorded key "foo/", so "food/"
        // is not covered: "food/".starts_with("foo/") is false.
        assert!(!c.is_covered("food/"));
        assert!(c.is_covered("foo/anything"));
    }

    #[test]
    fn is_covered_unknown_prefix() {
        let c = InMemoryCache::new();
        assert!(!c.is_covered("anything"));
    }

    #[test]
    fn is_covered_short_complete_under_long_partial() {
        // A shorter `Complete` entry must still cover children when a
        // longer `Partial` entry shadows it in BTreeMap iteration order.
        let mut c = InMemoryCache::new();
        c.record_scanned("f", ScanState::Complete);
        c.record_scanned("foo/", partial());
        assert!(c.is_covered("foo/bar"));
    }

    #[test]
    fn uncovered_filters_by_complete_entries() {
        let mut c = InMemoryCache::new();
        c.record_scanned("a/", ScanState::Complete);

        let needed: BTreeSet<String> = ["a/", "b/", "a/c/"]
            .into_iter()
            .map(String::from)
            .collect();
        let expected: BTreeSet<String> = ["b/"].into_iter().map(String::from).collect();
        assert_eq!(c.uncovered(&needed), expected);
    }

    #[test]
    fn uncovered_with_partial_returns_everything() {
        let mut c = InMemoryCache::new();
        c.record_scanned("a/", partial());

        let needed: BTreeSet<String> = ["a/", "b/", "a/c/"]
            .into_iter()
            .map(String::from)
            .collect();
        // Partial entries do not contribute coverage.
        assert_eq!(c.uncovered(&needed), needed);
    }

    #[test]
    fn scan_state_unknown_returns_none() {
        let c = InMemoryCache::new();
        assert!(c.scan_state("foo/").is_none());
    }

    #[test]
    fn objects_inserted_during_partial_are_queryable() {
        let mut c = InMemoryCache::new();
        c.record_scanned("foo/", partial());
        c.insert_object("foo/a".to_owned(), meta());
        c.insert_object("foo/b".to_owned(), meta());
        c.insert_object("bar/x".to_owned(), meta());

        let re = Regex::new(r"^foo/").unwrap();
        let keys: Vec<String> = c.matching(&re).map(|r| r.key()).collect();
        assert_eq!(keys, vec!["foo/a".to_owned(), "foo/b".to_owned()]);
    }

    #[test]
    fn duplicate_insert_overwrites_metadata() {
        let mut c = InMemoryCache::new();
        let mut m1 = meta();
        m1.size = 1;
        let mut m2 = meta();
        m2.size = 2;
        c.insert_object("k".to_owned(), m1);
        c.insert_object("k".to_owned(), m2);

        let re = Regex::new(r".*").unwrap();
        let results: Vec<PrefixResult> = c.matching(&re).collect();
        assert_eq!(results.len(), 1);
        match &results[0] {
            PrefixResult::Object(obj) => assert_eq!(obj.size, 2),
            PrefixResult::Prefix(_) => panic!("expected Object"),
        }
    }

    #[test]
    fn matching_iterates_in_sorted_order() {
        let mut c = InMemoryCache::new();
        // Insert out of sorted order.
        for k in ["c", "a", "b", "ab", "aa"] {
            c.insert_object(k.to_owned(), meta());
        }
        let re = Regex::new(r".*").unwrap();
        let keys: Vec<String> = c.matching(&re).map(|r| r.key()).collect();
        assert_eq!(keys, vec!["a", "aa", "ab", "b", "c"]);
    }

    #[test]
    fn stats_counts_objects_and_regions() {
        let mut c = InMemoryCache::new();
        assert_eq!(c.stats().objects, 0);
        assert_eq!(c.stats().scanned_regions, 0);

        c.record_scanned("foo/", ScanState::Complete);
        c.record_scanned("bar/", partial());
        c.insert_object("foo/x".to_owned(), meta());

        let s = c.stats();
        assert_eq!(s.objects, 1);
        assert_eq!(s.scanned_regions, 2);
    }

    #[test]
    fn scanned_snapshot_returns_all_entries() {
        let mut c = InMemoryCache::new();
        c.record_scanned("a/", ScanState::Complete);
        c.record_scanned("b/", partial());
        let snap = c.scanned_snapshot();
        assert_eq!(snap.len(), 2);
        // BTreeMap iteration is sorted.
        assert_eq!(snap[0].0, "a/");
        assert!(matches!(snap[0].1, ScanState::Complete));
        assert_eq!(snap[1].0, "b/");
        assert!(matches!(snap[1].1, ScanState::Partial { .. }));
    }
}
