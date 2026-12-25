//! What a record proves about a question: [`ListingRecord::answer`], the
//! one decider for derived answers, by ARCHITECTURE.md's hit table.
//!
//! Grouping into one level and cutting into pages live here and nowhere
//! else; the fake keyspace has its own, written separately, so the
//! oracles never compare the cache against a copy of itself.

use std::sync::Arc;

use super::{HeadRecord, ListingRecord, StoredPage};
#[cfg(any(test, feature = "test-support"))]
use crate::cache::Break;
use crate::cache::{Entry, Question, RecordKey, Tweaks};
use crate::object::S3Object;
use crate::session::ListedAt;

/// The entries S3 would return for a question.
#[derive(Debug, Clone)]
pub(crate) enum Answer {
    /// A listing's pages, with S3's page boundaries.
    Pages(Vec<Arc<[Entry]>>),
    FirstPage {
        objects: Vec<S3Object>,
        truncated: bool,
    },
    AnyKey(bool),
    Head(Option<S3Object>),
}

/// An answer, and the oldest `listed_at` of the pages or head it read.
#[derive(Debug, Clone)]
pub(crate) struct Answered {
    pub answer: Answer,
    pub listed_at: ListedAt,
}

/// The end of a page's proven interval.
#[derive(Clone, Copy)]
enum Upper<'a> {
    Entry(&'a str),
    /// The last page of an Exhausted record proves through the end.
    End,
}

impl ListingRecord {
    /// Whether the record knows `key`: it is Exhausted, or listed as far
    /// as `key`. For a delimited record this counts entries: a common
    /// prefix is known to exist, but nothing under it is.
    fn knows(&self, key: &str) -> bool {
        self.is_exhausted() || self.last().is_some_and(|f| f >= key)
    }

    /// Whether the record covers the run of `prefix` (every string that
    /// starts with it): it is Exhausted, or its last entry sorts after the
    /// whole run.
    fn covers_run(&self, prefix: &str) -> bool {
        self.is_exhausted()
            || self
                .last()
                .is_some_and(|f| f > prefix && !f.starts_with(prefix))
    }

    /// Each page's proven interval `(lo, hi]`, in order. The first page's
    /// starts at the beginning of the request (`lo` = `None`).
    fn intervals(&self) -> impl Iterator<Item = (&StoredPage, Option<&str>, Option<Upper<'_>>)> {
        let count = self.pages.len();
        let exhausted = self.is_exhausted();
        let mut lo: Option<&str> = None;
        self.pages.iter().enumerate().map(move |(i, page)| {
            let start = lo;
            let hi = if exhausted && i + 1 == count {
                Some(Upper::End)
            } else {
                page.last().map(Upper::Entry)
            };
            if let Some(last) = page.last() {
                lo = Some(last);
            }
            (page, start, hi)
        })
    }

    /// The oldest `listed_at` of the pages whose proven interval meets the
    /// run of `prefix`.
    fn age_of_run(&self, prefix: &str) -> Option<ListedAt> {
        let meets = |lo: Option<&str>, hi: Option<Upper<'_>>| {
            let below_end = match hi {
                None => false,
                Some(Upper::End) => true,
                Some(Upper::Entry(hi)) => hi >= prefix && lo.is_none_or(|lo| hi > lo),
            };
            below_end && lo.is_none_or(|lo| lo < prefix || lo.starts_with(prefix))
        };
        self.oldest_where(meets)
    }

    /// The oldest `listed_at` of the pages whose proven interval holds
    /// `key`.
    fn age_of_key(&self, key: &str) -> Option<ListedAt> {
        let meets = |lo: Option<&str>, hi: Option<Upper<'_>>| {
            let reaches = match hi {
                None => false,
                Some(Upper::End) => true,
                Some(Upper::Entry(hi)) => hi >= key,
            };
            reaches && lo.is_none_or(|lo| lo < key)
        };
        self.oldest_where(meets)
    }

    /// The oldest `listed_at` of the pages whose interval `meets`.
    ///
    /// `None` only for a record with no pages. Each caller in
    /// [`Self::answer`] first checks that the record lists as far as the
    /// key or run (`knows`, `covers_run`, or a known entry in the run),
    /// and the pages' intervals tile everything up to the last entry
    /// (`apply`'s order check), with the end of an Exhausted record
    /// after it. So some page meets. `None` makes the answer `None`,
    /// which is always safe: the cache asks S3.
    fn oldest_where(
        &self,
        meets: impl Fn(Option<&str>, Option<Upper<'_>>) -> bool,
    ) -> Option<ListedAt> {
        ListedAt::oldest(
            self.intervals()
                .filter(|(_, lo, hi)| meets(*lo, *hi))
                .map(|(page, _, _)| page.listed_at),
        )
    }

    /// The known entries that start with `prefix`, in order.
    fn run(&self, prefix: &str) -> Vec<&Entry> {
        self.pages
            .iter()
            .flat_map(|p| p.entries.iter())
            .skip_while(|e| e.name() < prefix)
            .take_while(|e| e.name().starts_with(prefix))
            .collect()
    }

    fn all_full(&self) -> bool {
        self.pages.iter().all(|p| p.full)
    }

    /// What this record proves about `question`, or `None`. `None` is
    /// always safe: the cache then asks S3. `key` is this record's key.
    pub(in crate::cache) fn answer(
        &self,
        key: &RecordKey,
        question: &Question,
        page_size: usize,
        #[cfg_attr(
            not(any(test, feature = "test-support")),
            expect(unused_variables, reason = "only test breaks read it")
        )]
        tweaks: Tweaks,
    ) -> Option<Answered> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(broken) = self.broken_answer(key, question, page_size, tweaks) {
            return broken;
        }
        let (answer, listed_at) = match (key, question) {
            (RecordKey::Recursive { prefix: a }, q) => self.answer_recursive(a, q, page_size)?,
            (
                RecordKey::Delimited {
                    prefix: q_prefix,
                    delimiter,
                },
                q,
            ) => self.answer_delimited(q_prefix, delimiter, q, page_size)?,
        };
        Some(Answered {
            answer,
            listed_at: listed_at?,
        })
    }

    /// A deliberately wrong answer, for the oracles' negative controls:
    /// `Some` replaces what [`Self::answer`] decides.
    #[cfg(any(test, feature = "test-support"))]
    fn broken_answer(
        &self,
        key: &RecordKey,
        question: &Question,
        page_size: usize,
        tweaks: Tweaks,
    ) -> Option<Option<Answered>> {
        let answered = |pages, prefix: &str| {
            Some(self.age_of_run(prefix).map(|listed_at| Answered {
                answer: Answer::Pages(pages),
                listed_at,
            }))
        };
        match (key, question) {
            // A recursive record answering a level with every common
            // prefix down the tree.
            (
                RecordKey::Recursive { .. },
                Question::Listing {
                    prefix,
                    delimiter: Some(d),
                },
            ) if tweaks.is(Break::NestedPrefixes) => {
                if !self.covers_run(prefix) {
                    return Some(None);
                }
                answered(
                    cut(nested_levels(prefix, d, &self.run(prefix)), page_size),
                    prefix,
                )
            }
            // One level taken to cover its subtree.
            (RecordKey::Delimited { .. }, Question::Listing { prefix, delimiter })
                if tweaks.is(Break::Subtree) =>
            {
                if !self.is_exhausted() {
                    return Some(None);
                }
                let entries = self
                    .run(prefix)
                    .into_iter()
                    .filter(|e| delimiter.is_some() || matches!(e, Entry::Object(_)))
                    .cloned()
                    .collect();
                answered(cut(entries, page_size), prefix)
            }
            _ => None,
        }
    }

    fn answer_recursive(
        &self,
        a: &str,
        question: &Question,
        page_size: usize,
    ) -> Option<(Answer, Option<ListedAt>)> {
        match question {
            Question::Listing { prefix, delimiter } => {
                if !self.covers_run(prefix) {
                    return None;
                }
                let run = self.run(prefix);
                let pages = match delimiter {
                    // Exactly this record's request, fetched at full size:
                    // S3's own page ends.
                    None if prefix == a && self.all_full() => {
                        self.pages.iter().map(|p| Arc::clone(&p.entries)).collect()
                    }
                    None => cut(run.into_iter().cloned().collect(), page_size),
                    Some(d) => cut(one_level(prefix, d, &run), page_size),
                };
                Some((Answer::Pages(pages), self.age_of_run(prefix)))
            }
            Question::FirstPage { prefix, max_keys } => {
                let n = usize::try_from(*max_keys)
                    .ok()
                    .filter(|n| *n > 0)?
                    .min(page_size);
                let run = self.run(prefix);
                let exactly_n_and_more = prefix == a && !self.is_exhausted() && run.len() == n;
                if !(self.covers_run(prefix) || run.len() > n || exactly_n_and_more) {
                    return None;
                }
                let truncated = run.len() > n || exactly_n_and_more;
                let objects = run.into_iter().take(n).filter_map(object).collect();
                Some((
                    Answer::FirstPage { objects, truncated },
                    self.age_of_run(prefix),
                ))
            }
            Question::AnyKeyUnder { prefix } => {
                if !self.run(prefix).is_empty() {
                    Some((Answer::AnyKey(true), self.age_of_run(prefix)))
                } else if self.covers_run(prefix) {
                    Some((Answer::AnyKey(false), self.age_of_run(prefix)))
                } else {
                    None
                }
            }
            Question::Head { key } => {
                let known = self.run(key).first().is_some_and(|e| e.name() == key);
                (self.knows(key) && !known).then(|| (Answer::Head(None), self.age_of_key(key)))
            }
        }
    }

    fn answer_delimited(
        &self,
        q_prefix: &str,
        d: &str,
        question: &Question,
        page_size: usize,
    ) -> Option<(Answer, Option<ListedAt>)> {
        match question {
            Question::Listing {
                prefix,
                delimiter: Some(asked),
            } => {
                let s = prefix.strip_prefix(q_prefix)?;
                if asked != d || s.contains(d) || !self.covers_run(prefix) {
                    return None;
                }
                let pages = if prefix == q_prefix && self.all_full() {
                    self.pages.iter().map(|p| Arc::clone(&p.entries)).collect()
                } else {
                    cut(self.run(prefix).into_iter().cloned().collect(), page_size)
                };
                Some((Answer::Pages(pages), self.age_of_run(prefix)))
            }
            // A level never proves what is under its common prefixes.
            Question::Listing {
                delimiter: None, ..
            }
            | Question::FirstPage { .. } => None,
            Question::AnyKeyUnder { prefix } => {
                let s = prefix.strip_prefix(q_prefix)?;
                match s.find(d) {
                    None => {
                        if !self.run(prefix).is_empty() {
                            Some((Answer::AnyKey(true), self.age_of_run(prefix)))
                        } else if self.covers_run(prefix) {
                            Some((Answer::AnyKey(false), self.age_of_run(prefix)))
                        } else {
                            None
                        }
                    }
                    Some(i) => {
                        let c = &prefix[..q_prefix.len() + i + d.len()];
                        let rest = &prefix[c.len()..];
                        let has_c = self.has_prefix_entry(c);
                        if rest.is_empty() && has_c {
                            Some((Answer::AnyKey(true), self.age_of_key(c)))
                        } else if !has_c && self.covers_run(c) {
                            Some((Answer::AnyKey(false), self.age_of_run(c)))
                        } else {
                            None
                        }
                    }
                }
            }
            Question::Head { key: k } => {
                let s = k.strip_prefix(q_prefix)?;
                match s.find(d) {
                    None => {
                        let known = self
                            .run(k)
                            .first()
                            .is_some_and(|e| matches!(e, Entry::Object(o) if o.key == *k));
                        (self.knows(k) && !known).then(|| (Answer::Head(None), self.age_of_key(k)))
                    }
                    Some(i) => {
                        let c = &k[..q_prefix.len() + i + d.len()];
                        (!self.has_prefix_entry(c) && self.covers_run(c))
                            .then(|| (Answer::Head(None), self.age_of_run(c)))
                    }
                }
            }
        }
    }

    fn has_prefix_entry(&self, c: &str) -> bool {
        self.run(c)
            .first()
            .is_some_and(|e| matches!(e, Entry::Prefix(p) if p == c))
    }
}

impl HeadRecord {
    /// A head record answers only `Head` of its own key.
    pub(in crate::cache) fn answer(&self, question: &Question) -> Option<Answered> {
        match question {
            Question::Head { .. } => Some(Answered {
                answer: Answer::Head(self.found.clone()),
                listed_at: self.listed_at,
            }),
            Question::Listing { .. }
            | Question::FirstPage { .. }
            | Question::AnyKeyUnder { .. } => None,
        }
    }
}

fn object(entry: &Entry) -> Option<S3Object> {
    match entry {
        Entry::Object(o) => Some(o.clone()),
        Entry::Prefix(_) => None,
    }
}

/// The keys of `run` (all under `prefix`, in order) as one level with
/// delimiter `d`: a key with `d` after `prefix` rolls up into the common
/// prefix ending at its first `d`, emitted once.
fn one_level(prefix: &str, d: &str, run: &[&Entry]) -> Vec<Entry> {
    let mut level: Vec<Entry> = Vec::new();
    for entry in run {
        let name = entry.name();
        let rest = &name[prefix.len()..];
        let grouped = match rest.find(d) {
            Some(i) => Entry::Prefix(name[..prefix.len() + i + d.len()].to_owned()),
            None => (*entry).clone(),
        };
        // Keys sharing a common prefix are adjacent.
        if level
            .last()
            .is_none_or(|last| last.name() != grouped.name())
        {
            level.push(grouped);
        }
    }
    level
}

/// Deliberately wrong (`Break::NestedPrefixes`): every common prefix down
/// the tree, not one level.
#[cfg(any(test, feature = "test-support"))]
fn nested_levels(prefix: &str, d: &str, run: &[&Entry]) -> Vec<Entry> {
    let mut entries: Vec<Entry> = Vec::new();
    let mut prefixes = std::collections::BTreeSet::new();
    for entry in run {
        let rest = &entry.name()[prefix.len()..];
        if !rest.contains(d) {
            entries.push((*entry).clone());
        }
        for (i, _) in rest.match_indices(d) {
            prefixes.insert(format!("{prefix}{}", &rest[..i + d.len()]));
        }
    }
    entries.extend(prefixes.into_iter().map(Entry::Prefix));
    entries.sort_by(|a, b| a.name().cmp(b.name()));
    entries
}

/// Cut entries into pages of `page_size`, counting objects and common
/// prefixes together as S3's `max-keys` does. An empty listing is one
/// empty page.
fn cut(entries: Vec<Entry>, page_size: usize) -> Vec<Arc<[Entry]>> {
    if entries.is_empty() {
        return vec![Arc::from(Vec::new())];
    }
    entries
        .chunks(page_size.max(1))
        .map(|chunk| Arc::from(chunk.to_vec()))
        .collect()
}
