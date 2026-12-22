//! The literal lead of a pattern: the text every match starts with, up to
//! the first part that could match more than one text.
//!
//! The field is private to this module, and a lead is made from the parser's
//! parts or from two other leads, never from text. So no caller can pass a
//! pattern's raw text where a lead is meant: in `we[*]rd/*` the first glob is
//! the last `*`, which only the parser knows. ARCHITECTURE.md § *Downloads*
//! has the rule.

use super::glob::Glob;

/// The text of a pattern before its first glob, with escapes read.
#[derive(Debug, Clone)]
pub(crate) struct LiteralLead(String);

impl LiteralLead {
    /// `parts` are the parser's, before adjacent `Choice`s are merged: in
    /// `x/{a/b,a/c}` the first glob is the brace, and its merged texts would
    /// share `x/a/`.
    pub(super) fn of(parts: &[Glob]) -> Self {
        Self(parts.iter().map_while(only_text).collect())
    }

    /// The longest text that both start with: the lead of what either
    /// pattern matches.
    pub(crate) fn shared_with(&self, other: &LiteralLead) -> LiteralLead {
        let same = self.0.chars().zip(other.0.chars());
        let shared = same.take_while(|(a, b)| a == b).map(|(a, _)| a);
        LiteralLead(shared.collect())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The one text `part` matches, or `None` if it could match another.
fn only_text(part: &Glob) -> Option<&str> {
    match part {
        Glob::Choice { raw: _, allowed } => {
            let (first, rest) = allowed.split_first()?;
            rest.iter().all(|alt| alt == first).then_some(first)
        }
        Glob::Any { .. } | Glob::SyntheticAny | Glob::Recursive => None,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        #![proptest_config(crate::proptest_support::config(256))]

        /// Over few characters, so that leads share some; two of them have
        /// their first byte in common.
        #[test]
        fn prop_shared_with_is_a_lead_of_both(a in "[aéè/]{0,6}", b in "[aéè/]{0,6}") {
            let (a, b) = (LiteralLead(a), LiteralLead(b));
            let (shared, other_way) = (a.shared_with(&b), b.shared_with(&a));
            let shared = shared.as_str();
            prop_assert_eq!(other_way.as_str(), shared);
            let longest = (0..=a.0.len())
                .filter_map(|end| a.0.get(..end))
                .rfind(|start| b.0.starts_with(start));
            prop_assert_eq!(Some(shared), longest);
        }
    }
}
