//! The literal lead of a pattern: the text every match starts with, up to
//! the first part that could match more than one text.
//!
//! The field is private to this module and the one constructor takes parsed
//! parts, so no caller can pass a pattern's raw text where a lead is meant:
//! in `we[*]rd/*` the first glob is the last `*`, which only the parser
//! knows. ARCHITECTURE.md § *Downloads* has the rule.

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
