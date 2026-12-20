//! What a delimited listing already reached. ARCHITECTURE.md § *Discovery
//! limits*, *A listing covers its level, for every later step*, has the
//! rule and the argument that dropping what it covers loses nothing.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The prefixes `L` that could cover `c`: each `c[..i]` whose remainder
/// `c[i..]` holds no delimiter, `c` itself included.
fn covering_levels(c: &str, delimiter: char) -> impl Iterator<Item = &str> {
    let level_start = c.rfind(delimiter).map_or(0, |i| i + delimiter.len_utf8());
    c.char_indices()
        .map(|(i, _)| i)
        .chain(std::iter::once(c.len()))
        .filter(move |i| *i >= level_start)
        .map(move |i| &c[..i])
}

/// True when a delimited listing of some prefix `L` in `levels` returned
/// `c`, or the common prefix holding it: `c` is `L` + `x` and `x` holds no
/// delimiter (`x` may be empty). With `proper`, `x` must be non-empty. The
/// one coverage predicate: every drop goes through it.
pub(super) fn level_covers(
    levels: &BTreeSet<String>,
    c: &str,
    delimiter: char,
    proper: bool,
) -> bool {
    covering_levels(c, delimiter).any(|l| (!proper || l.len() < c.len()) && levels.contains(l))
}

/// How many things coverage dropped, by consumer, over one run. The
/// population guard reads these so no drop is measured over an empty set.
#[derive(Debug, Default)]
pub(crate) struct CoverCounts {
    prefixes: AtomicUsize,
    scan_keys: AtomicUsize,
    recursive_keys: AtomicUsize,
}

impl CoverCounts {
    /// Prefixes a step's output dropped.
    #[cfg(test)]
    pub(crate) fn prefixes(&self) -> usize {
        self.prefixes.load(Ordering::Relaxed)
    }

    /// Keys an `Any` step's scan returned that a listed level covered.
    #[cfg(test)]
    pub(crate) fn scan_keys(&self) -> usize {
        self.scan_keys.load(Ordering::Relaxed)
    }

    /// Keys the `**` path listed that a listed level covered.
    #[cfg(test)]
    pub(crate) fn recursive_keys(&self) -> usize {
        self.recursive_keys.load(Ordering::Relaxed)
    }
}

/// Which listing returned a key that coverage is asked about.
#[derive(Debug, Clone, Copy)]
pub(crate) enum KeyPath {
    /// A later `Any` step's delimited scan.
    Scan,
    /// The `**` expansion's probes and scans, and the engine's full
    /// listing of its roots.
    Recursive,
}

/// The prefixes earlier `Any` steps listed beneath, whose scan returned
/// `Ok`. A step records its roots when it ends; within a step, coverage
/// comes from that step's roots instead (see `find_prefixes`).
#[derive(Debug, Clone)]
pub(crate) struct ListedLevels {
    delimiter: char,
    levels: BTreeSet<String>,
    counts: Arc<CoverCounts>,
}

impl ListedLevels {
    pub(crate) fn new(delimiter: char) -> Self {
        Self {
            delimiter,
            levels: BTreeSet::new(),
            counts: Arc::new(CoverCounts::default()),
        }
    }

    /// Record the roots of a step that has ended, each of which a scan
    /// listed with an `Ok` result.
    pub(crate) fn record(&mut self, roots: impl IntoIterator<Item = String>) {
        self.levels.extend(roots);
    }

    /// True when a listed level, or one of `step_roots`, covers `c`.
    fn covers(&self, step_roots: &BTreeSet<String>, c: &str) -> bool {
        level_covers(&self.levels, c, self.delimiter, false)
            || level_covers(step_roots, c, self.delimiter, false)
    }

    /// Drop from `prefixes` what a listed level, or one of `step_roots`,
    /// covers. Returns how many it dropped.
    pub(crate) fn drop_covered(
        &self,
        step_roots: &BTreeSet<String>,
        prefixes: &mut BTreeSet<String>,
    ) -> usize {
        let before = prefixes.len();
        prefixes.retain(|p| !self.covers(step_roots, p));
        let dropped = before - prefixes.len();
        self.counts.prefixes.fetch_add(dropped, Ordering::Relaxed);
        dropped
    }

    /// True when a listed level covers `key`, which a listing on `path`
    /// returned: that level's listing already sent it, if it matches.
    pub(crate) fn covers_key(&self, key: &str, path: KeyPath) -> bool {
        let covered = level_covers(&self.levels, key, self.delimiter, false);
        if covered {
            let counter = match path {
                KeyPath::Scan => &self.counts.scan_keys,
                KeyPath::Recursive => &self.counts.recursive_keys,
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
        covered
    }

    /// The run's drop counts, shared with every clone.
    pub(crate) fn counts(&self) -> Arc<CoverCounts> {
        Arc::clone(&self.counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn covers(listed: &str, c: &str, delimiter: char) -> bool {
        level_covers(&[listed.to_string()].into(), c, delimiter, false)
    }

    #[test]
    fn level_covers_its_level_only() {
        // An empty `x`, and text without the delimiter.
        assert!(covers("a/b", "a/b", '/'));
        assert!(covers("a/b", "a/bcd", '/'));
        assert!(covers("", "abc", '/'));
        // An `x` holding the delimiter is a deeper level.
        assert!(!covers("a/b", "a/b/", '/'));
        assert!(!covers("a/b", "a/bc/d", '/'));
        assert!(!covers("", "a/", '/'));
        // Not an extension at all.
        assert!(!covers("a/b", "a/c", '/'));
        assert!(!covers("a/bc", "a/b", '/'));
        // A multi-byte delimiter, and multi-byte text.
        assert!(covers("é→x", "é→xyé", '→'));
        assert!(!covers("é→x", "é→xy→", '→'));
        assert!(!covers("é", "é→", '→'));
    }

    #[test]
    fn level_covers_proper_excludes_the_prefix_itself() {
        let levels: BTreeSet<String> = ["a/b".to_string()].into();
        assert!(level_covers(&levels, "a/b", '/', false));
        assert!(!level_covers(&levels, "a/b", '/', true));
        assert!(level_covers(&levels, "a/bc", '/', true));
    }
}
