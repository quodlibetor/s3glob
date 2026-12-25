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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteralLead(String);

impl LiteralLead {
    /// `parts` are the parser's, before adjacent `Choice`s are merged: in
    /// `x/{a/b,a/c}` the first glob is the brace, and its merged texts would
    /// share `x/a/`.
    pub(super) fn of(parts: &[Glob]) -> Self {
        Self(parts.iter().map_while(only_text).collect())
    }

    /// The longest text that both start with: the lead of what either
    /// pattern matches.
    pub fn shared_with(&self, other: &LiteralLead) -> LiteralLead {
        let same = self.0.chars().zip(other.0.chars());
        let shared = same.take_while(|(a, b)| a == b).map(|(a, _)| a);
        LiteralLead(shared.collect())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// See `S3GlobMatcher::asks_for_lead`. `parts` as for [`LiteralLead::of`].
pub(super) fn asks_for_lead(parts: &[Glob]) -> bool {
    match parts.iter().find(|part| only_text(part).is_none()) {
        Some(Glob::Choice { .. }) => false,
        Some(Glob::Any { .. } | Glob::SyntheticAny | Glob::Recursive) | None => true,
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
    use crate::glob_matcher::{S3Engine, S3GlobMatcher};
    use crate::listing::fake::FakeKeyspace;
    use crate::listing::{BucketIdentity, Direct, PageError, PageRequest, PageSource, RawPage};
    use crate::object::S3Object;

    /// A store that lets nothing be listed but what starts with `under`. A key
    /// whose name is known can be read.
    struct ListsUnder {
        fake: FakeKeyspace,
        under: String,
    }

    impl PageSource for ListsUnder {
        async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
            if request.prefix.starts_with(&self.under) {
                self.fake.list_page(request).await
            } else {
                Err(PageError::Fake("AccessDenied".to_owned()))
            }
        }

        async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
            self.fake.head_object(key).await
        }

        fn page_size(&self) -> usize {
            self.fake.page_size()
        }

        fn identity(&self) -> &BucketIdentity {
            self.fake.identity()
        }
    }

    fn keys() -> Vec<String> {
        let mut keys = Vec::new();
        for dir in ["", "a/", "b/", "ab/", "a/b/"] {
            keys.extend(["a", "b", "ab"].map(|name| format!("{dir}{name}")));
        }
        keys
    }

    /// Whether the engine finds anything for `glob` in such a store.
    async fn finds(matcher: &S3GlobMatcher, under: &str) -> bool {
        let source = ListsUnder {
            fake: FakeKeyspace::new(keys(), 2),
            under: under.to_owned(),
        };
        let engine = S3Engine::new(Direct::new(source));
        match matcher.get_objects_keep_going(engine).await {
            Ok(mut run) => {
                let mut found = false;
                while let Some(batch) = run.rx.recv().await {
                    found |= batch.is_ok_and(|batch| !batch.is_empty());
                }
                found
            }
            Err(_) => false,
        }
    }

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

        /// Who may not list the lead of a pattern that asks for it finds
        /// nothing, whatever else they may list.
        #[test]
        fn prop_a_denied_lead_is_the_end_of_it(
            parts in prop::collection::vec(prop::sample::select(vec![
                "a", "b", "/", "*", "?", "[ab]", "{a,b}", "{a/,b/}", "{a,a}", "{a,}", "**/",
            ]), 1..5),
            under in prop::sample::select(vec!["a/", "b/", "ab/", "a/b/", "a", "b"]),
        ) {
            let glob = parts.concat();
            let matcher = S3GlobMatcher::parse(glob.clone(), "/", false);
            prop_assume!(matcher.is_ok());
            let matcher = matcher.unwrap();
            let denied = !matcher.literal_lead().as_str().starts_with(under);
            if matcher.asks_for_lead() && denied {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                prop_assert!(!runtime.block_on(finds(&matcher, under)), "{}", glob);
            }
        }
    }
}
