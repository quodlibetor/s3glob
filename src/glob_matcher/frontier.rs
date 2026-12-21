//! The prefixes discovery extends at the next pattern part, and the limit
//! on how many it may hold.
//!
//! [`Frontier`] can grow only through [`Frontier::checked`] and
//! [`Frontier::checked_extend`], which refuse a set of more than the limit
//! with a [`PrefixLimit`]. The set is a private field and the type has no
//! `DerefMut`, `Extend`, `FromIterator` or `From<BTreeSet<_>>`, so code
//! outside this module can't grow a frontier past the limit unchecked.
//! ARCHITECTURE.md § *Discovery limits* has the design.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroUsize;

/// A set of at most `limit` prefixes, for the `limit` it was last checked
/// against.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Frontier {
    prefixes: BTreeSet<String>,
}

/// Discovery would have grown its frontier past the limit: the listing may
/// be incomplete.
///
/// Its `Display` names no surface's knob: each surface says how to raise
/// the limit in its own words.
#[derive(Debug, Clone)]
pub(crate) struct PrefixLimit {
    limit: NonZeroUsize,
    glob: String,
    found: usize,
}

impl PrefixLimit {
    /// A limit error as discovery would make it, for tests of how a
    /// surface words one.
    #[cfg(test)]
    pub(crate) fn at(limit: NonZeroUsize, glob: &str, found: usize) -> Self {
        Self {
            limit,
            glob: glob.to_owned(),
            found,
        }
    }

    /// The limit that was exceeded.
    pub(crate) fn limit(&self) -> NonZeroUsize {
        self.limit
    }

    /// The pattern up to and including the part that exceeded the limit.
    #[cfg_attr(
        not(any(test, unix)),
        expect(dead_code, reason = "only the daemon, unix-only, reads it")
    )]
    pub(crate) fn glob(&self) -> &str {
        &self.glob
    }

    /// How many prefixes the refused set would have held: a lower bound on
    /// what the step finds, since some of its scans may have been aborted.
    /// It can depend on the order scans arrive in, so two runs that stop at
    /// the same place can differ here.
    pub(crate) fn found(&self) -> usize {
        self.found
    }
}

impl fmt::Display for PrefixLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "discovery stopped: {:?} expanded to more than {} prefixes to search; the listing may be missing matches",
            self.glob, self.limit
        )
    }
}

impl Frontier {
    /// `{""}`, where discovery starts. One prefix never exceeds a limit.
    pub(crate) fn root() -> Self {
        Self {
            prefixes: BTreeSet::from([String::new()]),
        }
    }

    /// No prefixes, for a step to extend with [`Self::checked_extend`].
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// `prefixes` as a frontier, or the limit error if there are more than
    /// `limit` of them. `glob` is the pattern through the part that built
    /// them.
    pub(crate) fn checked(
        prefixes: BTreeSet<String>,
        limit: NonZeroUsize,
        glob: &str,
    ) -> Result<Self, PrefixLimit> {
        let mut frontier = Self::empty();
        frontier.checked_extend(prefixes, limit, glob)?;
        Ok(frontier)
    }

    /// Add `prefixes`, or leave the frontier unchanged and return the limit
    /// error if it would then hold more than `limit`.
    pub(crate) fn checked_extend(
        &mut self,
        prefixes: impl IntoIterator<Item = String>,
        limit: NonZeroUsize,
        glob: &str,
    ) -> Result<(), PrefixLimit> {
        let new: BTreeSet<String> = prefixes
            .into_iter()
            .filter(|p| !self.prefixes.contains(p))
            .collect();
        let found = self.prefixes.len() + new.len();
        if found > limit.get() {
            return Err(PrefixLimit {
                limit,
                glob: glob.to_owned(),
                found,
            });
        }
        self.prefixes.extend(new);
        Ok(())
    }

    pub(crate) fn retain(&mut self, keep: impl FnMut(&String) -> bool) {
        self.prefixes.retain(keep);
    }

    pub(crate) fn clear(&mut self) {
        self.prefixes.clear();
    }

    /// Keep only the prefixes in `found`, what a `check_prefixes` call
    /// found of them.
    pub(crate) fn retain_found(&mut self, found: &BTreeSet<String>) {
        self.prefixes.retain(|p| found.contains(p));
    }

    pub(crate) fn as_set(&self) -> &BTreeSet<String> {
        &self.prefixes
    }

    pub(crate) fn len(&self) -> usize {
        self.prefixes.len()
    }

    pub(crate) fn into_set(self) -> BTreeSet<String> {
        self.prefixes
    }
}

/// The set discovery holds between parts: a checked [`Frontier`], or a set
/// no later step spends requests on, held unchecked.
///
/// A request-spending consumer takes a `Frontier`, and the only way to one
/// from a `Stage` is [`Stage::into_frontier`], which checks an unchecked
/// set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Stage {
    Checked(Frontier),
    Unchecked(BTreeSet<String>),
}

impl Stage {
    /// The frontier, checking an unchecked set against `limit` first.
    pub(crate) fn into_frontier(
        self,
        limit: NonZeroUsize,
        glob: &str,
    ) -> Result<Frontier, PrefixLimit> {
        match self {
            Self::Checked(frontier) => Ok(frontier),
            Self::Unchecked(set) => Frontier::checked(set, limit, glob),
        }
    }

    pub(crate) fn as_set(&self) -> &BTreeSet<String> {
        match self {
            Self::Checked(frontier) => frontier.as_set(),
            Self::Unchecked(set) => set,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.as_set().len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.as_set().is_empty()
    }

    pub(crate) fn retain(&mut self, keep: impl FnMut(&String) -> bool) {
        match self {
            Self::Checked(frontier) => frontier.retain(keep),
            Self::Unchecked(set) => set.retain(keep),
        }
    }

    pub(crate) fn clear(&mut self) {
        match self {
            Self::Checked(frontier) => frontier.clear(),
            Self::Unchecked(set) => set.clear(),
        }
    }

    pub(crate) fn into_set(self) -> BTreeSet<String> {
        match self {
            Self::Checked(frontier) => frontier.into_set(),
            Self::Unchecked(set) => set,
        }
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;

    fn limit(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    fn set(prefixes: &[&str]) -> BTreeSet<String> {
        prefixes.iter().map(|p| (*p).to_owned()).collect()
    }

    /// The limit is "more than N": N prefixes pass, N + 1 don't, and a
    /// refused extension leaves the frontier as it was.
    #[test]
    fn a_frontier_holds_at_most_its_limit() {
        check!(Frontier::checked(set(&["a", "b"]), limit(2), "g").is_ok());
        let err = Frontier::checked(set(&["a", "b", "c"]), limit(2), "{a,b,c}").unwrap_err();
        check!(err.limit() == limit(2));
        check!(err.glob() == "{a,b,c}");
        check!(err.found() == 3);

        let mut frontier = Frontier::checked(set(&["a"]), limit(2), "g").unwrap();
        // A prefix already present doesn't count twice.
        check!(
            frontier
                .checked_extend(set(&["a", "b"]), limit(2), "g")
                .is_ok()
        );
        // The refused set is what was held and the new ones together.
        let err = frontier
            .checked_extend(set(&["b", "c", "d"]), limit(2), "g")
            .unwrap_err();
        check!(err.found() == 4);
        check!(frontier.as_set() == &set(&["a", "b"]));
        check!(Frontier::root().len() == 1);
    }
}
