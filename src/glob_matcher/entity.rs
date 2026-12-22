//! The one judge of what a pattern matches.
//!
//! The fields are private to this module, so code outside it can't ask the
//! regex alone, which would miss the folders. ARCHITECTURE.md § *One matcher
//! decides every match*.

use regex::Regex;

/// Decides whether a key or a common prefix matches a pattern.
#[derive(Debug, Clone)]
pub(crate) struct EntityMatcher {
    exact: Regex,
    delimiter: char,
}

impl EntityMatcher {
    /// `part_res` is each part's regex, in order, from `part_regexes`.
    pub(super) fn new(part_res: &[String], delimiter: char) -> Result<Self, regex::Error> {
        Ok(Self {
            exact: Regex::new(&format!("^(?:{})$", part_res.concat()))?,
            delimiter,
        })
    }

    /// True if the pattern matches `entity`, or names the folder `entity`: a
    /// match followed by one delimiter. A match that already ends in the
    /// delimiter doesn't take another, since `p//` is not the folder `p/`
    /// but the one with an empty name inside it.
    pub(super) fn is_match(&self, entity: &str) -> bool {
        self.exact.is_match(entity)
            || entity
                .strip_suffix(self.delimiter)
                .is_some_and(|name| !name.ends_with(self.delimiter) && self.exact.is_match(name))
    }

    /// The regex, for a debug line.
    pub(super) fn debug_text(&self) -> &str {
        self.exact.as_str()
    }
}
