//! The account's buckets as the start screen's pane has them
//! (ARCHITECTURE.md § The account's buckets).

use crate::connect::Buckets;

/// The buckets that came, and what narrows them.
pub(crate) struct Listed {
    buckets: Buckets,
    /// Empty until the bucket's box is edited.
    narrowed_by: String,
    /// [`narrowed`] by that, which is asked at every frame.
    rows: Vec<usize>,
}

impl Listed {
    pub(super) fn new(buckets: Buckets) -> Self {
        Listed {
            rows: narrowed(buckets.names(), ""),
            narrowed_by: String::new(),
            buckets,
        }
    }

    pub(super) fn narrow(&mut self, by: String) {
        self.rows = narrowed(self.buckets.names(), &by);
        self.narrowed_by = by;
    }

    pub(crate) fn buckets(&self) -> &Buckets {
        &self.buckets
    }

    pub(crate) fn narrowed_by(&self) -> &str {
        &self.narrowed_by
    }

    /// How many are left.
    pub(crate) fn rows(&self) -> usize {
        self.rows.len()
    }

    /// The name on the row at `index`.
    pub(crate) fn row(&self, index: usize) -> Option<&str> {
        let name = self.buckets.names().get(*self.rows.get(index)?)?;
        Some(name)
    }
}

/// Which of `names` have `by` anywhere in them, without regard to case: the one
/// decider.
fn narrowed(names: &[String], by: &str) -> Vec<usize> {
    let by = by.to_lowercase();
    let has = |(_, name): &(usize, &String)| name.to_lowercase().contains(&by);
    let kept = names.iter().enumerate().filter(has);
    kept.map(|(index, _)| index).collect()
}
