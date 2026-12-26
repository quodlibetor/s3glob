//! The marked files (ARCHITECTURE.md § TUI § Marking files).
//!
//! A mark is on a file, found by its key: it outlives the rows it was made
//! on. [`can_mark`] is the one decider for whether a row can be marked, and
//! [`Marks`] keeps what the sheet needs of the marked files (their count
//! and size, the searches they are from) as marks come and go, so that no
//! draw walks them.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::driver::Matched;
use super::scroll::Scroll;
use crate::download::CommonDir;
use crate::glob_matcher::{LiteralLead, PrefixResult};
use crate::object::S3Object;

/// A search, as far as its matches need it: its rows and every mark made on
/// them share one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Source {
    pub(crate) glob: String,
    pub(crate) lead: LiteralLead,
}

/// A file that was marked, or previewed, as it was listed then.
#[derive(Debug, Clone, PartialEq)]
pub struct Mark {
    pub(crate) object: S3Object,
    /// The search that it was found by.
    pub(crate) source: Arc<Source>,
}

impl Mark {
    pub fn object(&self) -> &S3Object {
        &self.object
    }
}

/// What a key or a click does to the marks. "The row" is the selected one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Marking {
    /// Space: mark or unmark the row, and move down.
    ToggleAndDown,
    /// A click in the mark column.
    Toggle,
    /// Shift+Down: mark the row and the one below it, and move there.
    RunDown,
    /// Shift+Up.
    RunUp,
}

/// Why a row can't be marked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkRefusal {
    /// A common prefix, which holds no data.
    Prefix,
}

/// The object of a row that can be marked.
pub(crate) fn can_mark(row: &PrefixResult) -> Result<&S3Object, MarkRefusal> {
    match row {
        PrefixResult::Object(object) => Ok(object),
        PrefixResult::Prefix(_) => Err(MarkRefusal::Prefix),
    }
}

/// Every marked file, by key. There is one bucket, so a key is one file.
#[derive(Debug, Default)]
pub struct Marks {
    files: BTreeMap<String, Mark>,
    /// The count and size of `files`.
    total: Matched,
    /// The searches that `files` were marked in, by glob, and how many in
    /// each. Never one with none.
    sources: BTreeMap<String, (Arc<Source>, usize)>,
    /// Marks and searches looked at by reads, to test what a draw costs.
    #[cfg(any(test, feature = "test-support"))]
    looked: std::sync::atomic::AtomicUsize,
}

impl Marks {
    /// Mark `object`, found by `source`. A file already marked stays as it
    /// was marked.
    pub(super) fn add(&mut self, object: &S3Object, source: &Arc<Source>) {
        if self.files.contains_key(&object.key) {
            return;
        }
        self.total.add_object(object);
        self.sources
            .entry(source.glob.clone())
            .or_insert_with(|| (Arc::clone(source), 0))
            .1 += 1;
        let mark = Mark {
            object: object.clone(),
            source: Arc::clone(source),
        };
        self.files.insert(object.key.clone(), mark);
    }

    /// Unmark the file, if it is marked.
    pub(super) fn remove(&mut self, key: &str) {
        let Some(Mark { object, source }) = self.files.remove(key) else {
            return;
        };
        self.total.remove_object(&object);
        if let Some((_, made)) = self.sources.get_mut(&source.glob) {
            *made -= 1;
            if *made == 0 {
                self.sources.remove(&source.glob);
            }
        }
    }

    pub(super) fn clear(&mut self) {
        *self = Marks::default();
    }

    #[cfg(any(test, feature = "test-support"))]
    fn look(&self) {
        self.looked
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How much reads have looked at since this was last asked.
    #[cfg(any(test, feature = "test-support"))]
    pub fn take_looked(&self) -> usize {
        self.looked.swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    pub fn contains(&self, key: &str) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        self.look();
        self.files.contains_key(key)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn total(&self) -> Matched {
        self.total
    }

    /// How many were marked in searches for `glob`.
    pub(crate) fn made_for(&self, glob: &str) -> usize {
        self.sources.get(glob).map_or(0, |(_, made)| *made)
    }

    /// The text that every search's lead starts with, and so every marked
    /// key; `None` with no marks.
    pub(crate) fn lead(&self) -> Option<LiteralLead> {
        let mut leads = self.sources.values().map(|(source, _)| {
            #[cfg(any(test, feature = "test-support"))]
            self.look();
            &source.lead
        });
        let first = leads.next()?.clone();
        Some(leads.fold(first, |shared, lead| shared.shared_with(lead)))
    }

    /// The common directory of every marked key. In sorted keys, what the
    /// first and the last share, all between them do.
    pub(crate) fn common(&self) -> CommonDir {
        let mut common = CommonDir::default();
        let first = self.files.first_key_value();
        for (key, _) in first.into_iter().chain(self.files.last_key_value()) {
            common.add(key);
        }
        common
    }

    /// The marked files, in the order of their keys.
    pub(crate) fn objects(&self) -> impl Iterator<Item = &S3Object> {
        self.marks().map(|mark| &mark.object)
    }

    /// Every walk over the marks is this one.
    fn marks(&self) -> impl Iterator<Item = &Mark> {
        self.files.values().inspect(|_| {
            #[cfg(any(test, feature = "test-support"))]
            self.look();
        })
    }
}

/// One showing of the marked files, numbered by the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ListId(pub(super) u64);

/// The marked files as they were when the list was shown. One unmarked in it
/// keeps its row, so it can be marked again, until the list is left.
#[derive(Debug)]
pub(crate) struct MarkedList {
    pub(super) id: ListId,
    files: Vec<Mark>,
    pub(super) scroll: Scroll,
}

impl MarkedList {
    pub(super) fn of(id: ListId, marks: &Marks) -> Self {
        MarkedList {
            id,
            files: marks.marks().cloned().collect(),
            scroll: Scroll::TOP,
        }
    }

    pub(crate) fn files(&self) -> &[Mark] {
        &self.files
    }
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use proptest::prelude::*;

    use super::*;
    use crate::glob_matcher::{DEFAULT_MAX_PREFIXES, GlobOptions};

    impl Source {
        /// The source of a search for `glob`, its lead read by the real
        /// parser.
        pub(in crate::app) fn of(glob: &str) -> Arc<Source> {
            let options = GlobOptions {
                delimiter: '/',
                cross_delim: false,
                max_prefixes: DEFAULT_MAX_PREFIXES,
                min_prefixes: 0,
                max_parallelism: 1,
            };
            let lead = options.matcher(glob).unwrap().literal_lead().clone();
            Arc::new(Source {
                glob: glob.to_owned(),
                lead,
            })
        }
    }

    /// Each key with globs that find it: leads that share a directory, that
    /// share part of a name, that share nothing, and one that ends inside
    /// `é`, whose first byte `è` has too.
    const FOUND: [(&str, &[&str]); 6] = [
        ("a/b/x", &["a/b/*", "a/*/x", "**"]),
        ("a/b/y", &["a/b/*", "a/b/y"]),
        ("a/bc/z", &["a/b*/z", "a/bc/*"]),
        ("a/é/1", &["a/é/*", "a/é*/1"]),
        ("a/è/1", &["a/è/*", "a/**"]),
        ("q", &["q", "*"]),
    ];

    #[derive(Debug, Clone)]
    enum Step {
        /// Mark the key's row in the search of one of its globs, listed with
        /// this size.
        Mark {
            key: usize,
            glob: prop::sample::Index,
            size: i64,
        },
        Unmark(usize),
        /// Unmark the key and mark it again from a list made before.
        Slip(usize),
        Clear,
    }

    fn step() -> impl Strategy<Value = Step> {
        let key = 0..FOUND.len();
        prop_oneof![
            8 => (key.clone(), any::<prop::sample::Index>(), prop::sample::select(vec![0, 1, 7, 1 << 40]))
                .prop_map(|(key, glob, size)| Step::Mark { key, glob, size }),
            4 => key.clone().prop_map(Step::Unmark),
            2 => key.prop_map(Step::Slip),
            1 => Just(Step::Clear),
        ]
    }

    /// The longest text that ends with `/` and starts every one of `keys`,
    /// by trying each.
    fn common_dir(keys: &[&str]) -> String {
        let Some(first) = keys.first() else {
            return String::new();
        };
        let mut ends = first.match_indices('/').map(|(i, _)| i + 1);
        ends.rfind(|&end| keys.iter().all(|key| key.starts_with(&first[..end])))
            .map_or_else(String::new, |end| first[..end].to_owned())
    }

    proptest! {
        #![proptest_config(crate::proptest_support::config(256))]

        /// What is kept as marks come and go is what a plain list of them,
        /// counted afresh after every step, gives.
        #[test]
        fn prop_marks_match_a_from_scratch_count(steps in prop::collection::vec(step(), 1..40)) {
            // Parsing the globs is most of the work.
            static SOURCES: LazyLock<BTreeMap<&str, Arc<Source>>> = LazyLock::new(|| {
                let globs = FOUND.iter().flat_map(|(_, globs)| *globs);
                globs.map(|glob| (*glob, Source::of(glob))).collect()
            });
            let sources = &*SOURCES;
            let mut marks = Marks::default();
            // Key, size, glob.
            let mut plain: Vec<(&str, i64, &str)> = Vec::new();
            for step in steps {
                match step {
                    Step::Mark { key, glob, size } => {
                        let (key, globs) = FOUND[key];
                        let glob = globs[glob.index(globs.len())];
                        let object = S3Object { size, ..crate::download::fake::object(key) };
                        marks.add(&object, &sources[glob]);
                        if !plain.iter().any(|(marked, ..)| *marked == key) {
                            plain.push((key, size, glob));
                        }
                    }
                    Step::Unmark(key) => {
                        marks.remove(FOUND[key].0);
                        plain.retain(|(marked, ..)| *marked != FOUND[key].0);
                    }
                    Step::Slip(key) => {
                        let list = MarkedList::of(ListId(0), &marks);
                        marks.remove(FOUND[key].0);
                        for Mark { object, source } in list.files() {
                            marks.add(object, source);
                        }
                    }
                    Step::Clear => {
                        marks.clear();
                        plain.clear();
                    }
                }
                plain.sort_unstable();
                let keys: Vec<&str> = plain.iter().map(|(key, ..)| *key).collect();
                let files: Vec<(&str, i64)> =
                    marks.objects().map(|o| (o.key.as_str(), o.size)).collect();
                let want: Vec<(&str, i64)> =
                    plain.iter().map(|(key, size, _)| (*key, *size)).collect();
                prop_assert_eq!(files, want);
                prop_assert_eq!(marks.is_empty(), plain.is_empty());
                let bytes = plain.iter().map(|(_, size, _)| u64::try_from(*size).unwrap()).sum();
                let total = Matched { objects: plain.len(), prefixes: 0, bytes };
                prop_assert_eq!(marks.total(), total);
                for glob in FOUND.iter().flat_map(|(_, globs)| *globs) {
                    let made = plain.iter().filter(|(_, _, by)| by == glob).count();
                    prop_assert_eq!(marks.made_for(glob), made, "{}", glob);
                }
                let common = marks.common();
                prop_assert_eq!(common.as_str(), common_dir(&keys));

                // The lead starts every search's, and one more character
                // would not.
                let leads: Vec<String> = plain
                    .iter()
                    .map(|(_, _, glob)| sources[glob].lead.as_str().to_owned())
                    .collect();
                let lead = marks.lead();
                prop_assert_eq!(lead.is_none(), plain.is_empty());
                if let Some(lead) = lead {
                    let lead = lead.as_str();
                    prop_assert!(leads.iter().all(|other| other.starts_with(lead)), "{:?}", lead);
                    let longer = leads[0][lead.len()..].chars().next().map(|c| format!("{lead}{c}"));
                    prop_assert!(
                        longer.is_none_or(|longer| !leads.iter().all(|other| other.starts_with(&longer))),
                        "{lead:?} is not all of what {leads:?} share"
                    );
                    prop_assert!(keys.iter().all(|key| key.starts_with(lead)));
                }
            }
        }
    }
}
