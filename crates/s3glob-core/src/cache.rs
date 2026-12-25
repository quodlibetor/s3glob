//! The session's page-level cache of listings.
//!
//! [`Cache`] owns its [`PageSource`] and keeps listing records and head
//! records. The record logic is the [`record`] submodule, whose only
//! mutating entry point is `apply`. ARCHITECTURE.md § *Session cache* has
//! the design: the record lifecycle, the event table, the hit table, and
//! how a query's `CoverageReport` is written.

mod record;

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use anyhow::Result;
use itertools::Itertools;
use parking_lot::Mutex;

use crate::listing::{
    BucketIdentity, FirstPage, ListedPage, ListingError, ListingSource, Page, PageRequest,
    PageSource, PageStream, Pages, RawPage, page_end,
};
use crate::object::S3Object;
use crate::session::{Clock, CoverageReport, EntryId, ListedAt, SessionCache};
pub use record::CacheStats;
use record::{
    Answer, Answered, Event, HeadEvent, Lease, ListingEvent, NewPage, Records, Resumption,
};
pub(crate) use record::{RegionView, StateKind};

/// What a listing record is keyed by: the request that produced it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RecordKey {
    /// Listings with no delimiter: every key under `prefix`.
    Recursive { prefix: String },
    /// Listings with a delimiter: one level under `prefix`.
    Delimited { prefix: String, delimiter: String },
}

impl RecordKey {
    pub(crate) fn new(prefix: &str, delimiter: Option<&str>) -> Self {
        match delimiter {
            None => Self::Recursive {
                prefix: prefix.to_owned(),
            },
            Some(d) => Self::Delimited {
                prefix: prefix.to_owned(),
                delimiter: d.to_owned(),
            },
        }
    }

    pub(crate) fn prefix(&self) -> &str {
        match self {
            Self::Recursive { prefix } | Self::Delimited { prefix, .. } => prefix,
        }
    }

    pub(crate) fn delimiter(&self) -> Option<&str> {
        match self {
            Self::Recursive { .. } => None,
            Self::Delimited { delimiter, .. } => Some(delimiter),
        }
    }
}

impl fmt::Display for RecordKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recursive { prefix } => write!(f, "{prefix:?}"),
            Self::Delimited { prefix, delimiter } => {
                write!(f, "{prefix:?} with delimiter {delimiter:?}")
            }
        }
    }
}

/// One entry of a listing, in S3 order: an object, or a common prefix
/// (delimited listings only).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Entry {
    Object(S3Object),
    Prefix(String),
}

impl Entry {
    /// What this entry holds: its inline size plus the bytes of the strings
    /// it owns. Allocator overhead is left out.
    pub(crate) fn stored_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Object(o) => o.heap_bytes(),
                Self::Prefix(p) => p.len(),
            }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Object(o) => &o.key,
            Self::Prefix(p) => p,
        }
    }
}

/// Why a question did or did not change the cache, as its `CoverageReport`
/// entry says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recording {
    Recorded,
    /// No page or head was applied: the request failed, or the listing was
    /// dropped, before its first page.
    NoPage,
    /// A single page that reached no further than the record already did.
    NotNewer,
    OrderViolation,
    /// Unreachable: leases are exclusive (row 27).
    StaleLease,
    /// Another query holds the record's lease.
    LeaseHeld,
    DirectoryBucket,
    /// A Hit writes nothing.
    NotApplicable,
}

/// Why a cache passes every question through to its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassThroughReason {
    /// An S3 Express directory bucket, which doesn't list in byte order.
    DirectoryBucket,
    /// A page failed the order check (row 26).
    OrderViolation,
}

impl PassThroughReason {
    pub(crate) fn recording(self) -> Recording {
        match self {
            Self::DirectoryBucket => Recording::DirectoryBucket,
            Self::OrderViolation => Recording::OrderViolation,
        }
    }
}

/// A page that failed the order check: the bucket doesn't list the way
/// the cache's coverage rules rely on, so the cache stops caching.
#[derive(Debug, Clone)]
pub(crate) struct OrderViolation {
    pub key: RecordKey,
    pub why: String,
}

impl fmt::Display for OrderViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "listing {} came back out of order ({}); the session stops caching this bucket",
            self.key, self.why
        )
    }
}

impl std::error::Error for OrderViolation {}

/// A question a `CachedSource` plans before it serves it: one per
/// `ListingSource` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Question {
    Listing {
        prefix: String,
        delimiter: Option<String>,
    },
    FirstPage {
        prefix: String,
        max_keys: i32,
    },
    AnyKeyUnder {
        prefix: String,
    },
    Head {
        key: String,
    },
}

impl Question {
    /// The prefix whose records can answer the question (the key, for a
    /// head).
    fn subject(&self) -> &str {
        match self {
            Self::Listing { prefix, .. }
            | Self::FirstPage { prefix, .. }
            | Self::AnyKeyUnder { prefix } => prefix,
            Self::Head { key } => key,
        }
    }
}

/// How a question was served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeMode {
    /// Replayed from a record; nothing was asked of S3.
    Hit,
    /// A record's stored pages, then S3 from where they end.
    Resume,
    /// S3, from the beginning.
    Miss,
}

/// A deliberately wrong cache, for the oracles' negative controls, chosen
/// through `Cache::with_break`. Test builds only.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Break {
    #[default]
    None,
    /// Answer any listing under `Q` from a complete delimited record of
    /// `Q`, as if one level covered its subtree.
    Subtree,
    /// Answer a delimited listing from a recursive record with every
    /// common prefix down the tree.
    NestedPrefixes,
    /// Replay a listing with its first entry twice.
    DuplicateKey,
    /// Resume with only the first entry of the last stored page.
    DropRestOfPageOnResume,
    /// Report a Hit as listed now.
    FreshAge,
    /// End a listing quietly where it failed.
    SwallowError,
    /// No record ever answers.
    NeverAnswer,
    /// Forward a recursive listing's second live page with no objects.
    DropSecondLivePage,
}

/// Behaviour switches a test can set. Outside test builds it is empty, and
/// every check of it is compiled out.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Tweaks {
    #[cfg(any(test, feature = "test-support"))]
    brk: Break,
}

#[cfg(any(test, feature = "test-support"))]
impl Tweaks {
    pub(crate) fn is(self, brk: Break) -> bool {
        self.brk == brk
    }
}

/// The session cache that caches: listing and head records for one
/// bucket, keyed by its identity, over the source it owns. Clones share
/// the records.
pub struct Cache<S> {
    shared: Arc<Shared<S>>,
}

struct Shared<S> {
    source: Arc<S>,
    clock: Arc<dyn Clock>,
    records: Arc<Mutex<Records>>,
    tweaks: Tweaks,
}

// Not derived: deriving would require `S: Clone`.
impl<S> Clone for Cache<S> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

/// How `plan` serves a listing. A Resume carries its lease, so it can't
/// be built without one.
enum Plan {
    Hit(Answered),
    Resume(Lease, Resumption),
    Miss(Option<Lease>),
}

/// How `plan` serves a single page or a head, which never resume.
enum SinglePlan {
    Hit(Answered),
    Miss(Option<Lease>),
}

/// A plan, and the reason its report entry starts with.
struct Planned<P> {
    plan: P,
    reason: Recording,
}

/// S3 Express directory bucket names end with this; they don't list in
/// byte order.
const DIRECTORY_BUCKET_SUFFIX: &str = "--x-s3";

impl<S: PageSource> Cache<S> {
    pub fn new(source: S, clock: Arc<dyn Clock>) -> Self {
        Self::with_tweaks(source, clock, Tweaks::default())
    }

    /// A deliberately wrong cache, for negative controls.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_break(source: S, clock: Arc<dyn Clock>, brk: Break) -> Self {
        Self::with_tweaks(source, clock, Tweaks { brk })
    }

    fn with_tweaks(source: S, clock: Arc<dyn Clock>, tweaks: Tweaks) -> Self {
        let pass_through = source
            .identity()
            .name
            .ends_with(DIRECTORY_BUCKET_SUFFIX)
            .then_some(PassThroughReason::DirectoryBucket);
        Self {
            shared: Arc::new(Shared {
                source: Arc::new(source),
                clock,
                records: Arc::new(Mutex::new(Records::new(pass_through))),
                tweaks,
            }),
        }
    }

    pub(crate) fn identity(&self) -> &BucketIdentity {
        self.shared.source.identity()
    }

    /// What dates the listings, and so all that a session over it dates.
    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.shared.clock)
    }

    /// The cache's counts, one consistent snapshot: the one source of
    /// them for every surface.
    pub fn stats(&self) -> CacheStats {
        self.shared.records.lock().stats()
    }

    /// One view per listing record, for display. A view carries no
    /// continuation token.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "for the TUI's region view (task 011); only tests read it so far"
        )
    )]
    pub(crate) fn regions(&self) -> Vec<RegionView> {
        self.shared.records.lock().regions()
    }

    fn page_size(&self) -> usize {
        self.shared.source.page_size()
    }

    /// The answer of the record that answers `question`, if any. If several
    /// do, the one whose pages read are newest (by their oldest
    /// `listed_at`) wins. On a tie the first met wins, walking the
    /// subject's prefixes shortest first: at each, the recursive record,
    /// then the delimited records in delimiter order; the head record
    /// last.
    fn best_answer(&self, records: &Records, question: &Question) -> Option<Answered> {
        let tweaks = self.shared.tweaks;
        #[cfg(any(test, feature = "test-support"))]
        if tweaks.is(Break::NeverAnswer) {
            return None;
        }
        let subject = question.subject();
        let page_size = self.page_size();
        let mut best: Option<Answered> = None;
        let mut consider = |answered: Option<Answered>| {
            if let Some(a) = answered {
                best = Some(ListedAt::freshest(best.take(), a, |x| x.listed_at));
            }
        };
        let prefix_ends = subject
            .char_indices()
            .map(|(i, _)| i)
            .chain(std::iter::once(subject.len()));
        for end in prefix_ends {
            let prefix = &subject[..end];
            let recursive = RecordKey::new(prefix, None);
            if let Some(record) = records.listing(&recursive) {
                consider(record.answer(&recursive, question, page_size, tweaks));
            }
            for (key, record) in records.delimited_of(prefix) {
                consider(record.answer(key, question, page_size, tweaks));
            }
        }
        if let Question::Head { key } = question
            && let Some(head) = records.head(key)
        {
            consider(head.answer(question));
        }
        best
    }

    fn plan_listing(&self, question: &Question, key: &RecordKey) -> Planned<Plan> {
        let mut records = self.shared.records.lock();
        if let Some(why) = records.pass_through() {
            return Planned {
                plan: Plan::Miss(None),
                reason: why.recording(),
            };
        }
        if let Some(answered) = self.best_answer(&records, question) {
            return Planned {
                plan: Plan::Hit(answered),
                reason: Recording::NotApplicable,
            };
        }
        let home = Arc::downgrade(&self.shared.records);
        let open = records
            .listing(key)
            .is_some_and(|r| r.state_kind() == StateKind::Open);
        let plan = if open {
            match records.lease_resumed(key, &home) {
                Some((lease, resumption)) => Plan::Resume(lease, resumption),
                None => Plan::Miss(None),
            }
        } else {
            Plan::Miss(records.lease_fresh(key, &home))
        };
        let reason = match &plan {
            Plan::Hit(_) => Recording::NotApplicable,
            Plan::Resume(..) | Plan::Miss(Some(_)) => Recording::NoPage,
            Plan::Miss(None) if records.is_held(key) => Recording::LeaseHeld,
            // Only an Exhausted record that didn't answer, which a test's
            // `Break::NeverAnswer` makes: listed, not recorded.
            Plan::Miss(None) => Recording::NoPage,
        };
        Planned { plan, reason }
    }

    fn plan_single(&self, question: &Question, key: &RecordKey) -> Planned<SinglePlan> {
        let mut records = self.shared.records.lock();
        if let Some(why) = records.pass_through() {
            return Planned {
                plan: SinglePlan::Miss(None),
                reason: why.recording(),
            };
        }
        if let Some(answered) = self.best_answer(&records, question) {
            return Planned {
                plan: SinglePlan::Hit(answered),
                reason: Recording::NotApplicable,
            };
        }
        if question_takes_no_lease(question) {
            return Planned {
                plan: SinglePlan::Miss(None),
                reason: Recording::NoPage,
            };
        }
        let home = Arc::downgrade(&self.shared.records);
        let lease = records.lease_single(key, &home);
        let reason = match (&lease, records.is_held(key)) {
            (None, true) => Recording::LeaseHeld,
            (Some(_), _) | (None, false) => Recording::NoPage,
        };
        Planned {
            plan: SinglePlan::Miss(lease),
            reason,
        }
    }

    fn apply(&self, event: Event) -> record::Applied {
        record::apply(&mut self.shared.records.lock(), event)
    }

    fn report_hit(&self, report: &CoverageReport, id: EntryId, listed_at: ListedAt) {
        #[cfg(any(test, feature = "test-support"))]
        let listed_at = if self.shared.tweaks.is(Break::FreshAge) {
            self.shared.clock.now()
        } else {
            listed_at
        };
        report.observe(id, listed_at);
    }
}

/// Heads are never leased (rows 30 and 31).
fn question_takes_no_lease(question: &Question) -> bool {
    match question {
        Question::Head { .. } => true,
        Question::Listing { .. } | Question::FirstPage { .. } | Question::AnyKeyUnder { .. } => {
            false
        }
    }
}

impl<S: PageSource> SessionCache for Cache<S> {
    type Source = CachedSource<S>;

    fn source(&self, report: &CoverageReport) -> CachedSource<S> {
        CachedSource {
            cache: self.clone(),
            report: report.clone(),
        }
    }
}

/// One query's handle on a [`Cache`]: it plans each question and records
/// how it served it in the query's report.
pub struct CachedSource<S> {
    cache: Cache<S>,
    report: CoverageReport,
}

// Not derived: deriving would require `S: Clone`.
impl<S> Clone for CachedSource<S> {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
            report: self.report.clone(),
        }
    }
}

fn mode_of(plan: &Plan) -> ServeMode {
    match plan {
        Plan::Hit(_) => ServeMode::Hit,
        Plan::Resume(..) => ServeMode::Resume,
        Plan::Miss(_) => ServeMode::Miss,
    }
}

fn single_mode_of(plan: &SinglePlan) -> ServeMode {
    match plan {
        SinglePlan::Hit(_) => ServeMode::Hit,
        SinglePlan::Miss(_) => ServeMode::Miss,
    }
}

/// A page's objects and common prefixes as one sequence in S3 order.
fn entries_of(page: &RawPage) -> Vec<Entry> {
    page.objects
        .iter()
        .cloned()
        .map(Entry::Object)
        .merge_by(
            page.common_prefixes.iter().cloned().map(Entry::Prefix),
            |a, b| a.name() <= b.name(),
        )
        .collect()
}

/// A replayed page as the engine sees it.
fn engine_page(entries: &[Entry]) -> Page {
    let mut objects = Vec::new();
    let mut common_prefixes = Vec::new();
    for entry in entries {
        match entry {
            Entry::Object(o) => objects.push(o.clone()),
            Entry::Prefix(p) => common_prefixes.push(p.clone()),
        }
    }
    Page {
        objects,
        common_prefixes,
    }
}

/// Deliberately wrong (`Break::DuplicateKey`): a replay with its first
/// entry twice.
#[cfg(any(test, feature = "test-support"))]
fn duplicate_first_if_broken(mut pages: Vec<Arc<[Entry]>>, tweaks: Tweaks) -> Vec<Arc<[Entry]>> {
    if tweaks.is(Break::DuplicateKey)
        && let Some(first) = pages.first_mut()
        && let Some(entry) = first.first().cloned()
    {
        let mut doubled = vec![entry];
        doubled.extend(first.iter().cloned());
        *first = doubled.into();
    }
    pages
}

/// An answer of the wrong kind for its question: `answer` gives each
/// question its own kind, so this never happens. A debug build panics.
#[track_caller]
fn wrong_kind(answer: &Answer) -> anyhow::Error {
    let message = format!("the cache answered with the wrong kind: {answer:?}");
    debug_assert!(message.is_empty(), "{message}");
    anyhow::anyhow!(message)
}

impl<S: PageSource> CachedSource<S> {
    /// One delimiter-less page of at most `max_keys` keys, from S3, applied
    /// under `lease` when there is one (rows 18–25).
    ///
    /// `max_keys` is always positive: the engine asks for `PROBE_MAX_KEYS`
    /// (S3's 1000), `any_key_under` asks for 1, and only a test sets
    /// another probe size, which is 1. So the page is never an empty
    /// answer to a request for no keys.
    async fn single_page(
        &self,
        prefix: &str,
        max_keys: i32,
        lease: Option<Lease>,
        id: EntryId,
    ) -> Result<RawPage> {
        let shared = &self.cache.shared;
        let request = PageRequest {
            prefix: prefix.to_owned(),
            delimiter: None,
            max_keys: Some(max_keys),
            position: None,
        };
        let sent = shared.clock.now();
        let result = shared.source.list_page(&request).await;
        if result.is_ok() {
            self.report.observe(id, sent);
        }
        let Some(lease) = lease else {
            return Ok(result?);
        };
        let event = match &result {
            Ok(page) => ListingEvent::Page(NewPage {
                end: page_end(page, None),
                entries: entries_of(page),
                listed_at: sent,
                full: usize::try_from(max_keys).is_ok_and(|n| n >= self.cache.page_size()),
            }),
            Err(_) => ListingEvent::Failed,
        };
        let applied = self.cache.apply(Event::Listing { lease, event });
        if let Some(reason) = applied.reason {
            self.report.set_reason(id, reason);
        }
        // Row 26 on a single page: the error replaces the page.
        if let Some(violation) = applied.violation {
            return Err(violation.into());
        }
        Ok(result?)
    }
}

impl<S: PageSource> ListingSource for CachedSource<S> {
    type Pages = CachedPages<S>;

    fn list_pages(&self, prefix: &str, delimiter: Option<&str>) -> CachedPages<S> {
        let question = Question::Listing {
            prefix: prefix.to_owned(),
            delimiter: delimiter.map(str::to_owned),
        };
        let key = RecordKey::new(prefix, delimiter);
        let Planned { plan, reason } = self.cache.plan_listing(&question, &key);
        let id = self.report.begin(question, mode_of(&plan), reason);
        let shared = &self.cache.shared;
        let (replay, start, lease) = match plan {
            Plan::Hit(Answered { answer, listed_at }) => {
                self.cache.report_hit(&self.report, id, listed_at);
                let pages = match answer {
                    Answer::Pages(pages) => pages,
                    other => {
                        return CachedPages::failed(wrong_kind(&other));
                    }
                };
                #[cfg(any(test, feature = "test-support"))]
                let pages = duplicate_first_if_broken(pages, shared.tweaks);
                return CachedPages {
                    replay: pages.into(),
                    live: None,
                    pending: None,
                };
            }
            Plan::Resume(lease, Resumption { pages, position }) => {
                if let Some(oldest) = ListedAt::oldest(pages.iter().map(|p| p.listed_at())) {
                    self.report.observe(id, oldest);
                }
                #[cfg_attr(
                    not(any(test, feature = "test-support")),
                    expect(unused_mut, reason = "only a test break edits it")
                )]
                let mut replay: VecDeque<Arc<[Entry]>> =
                    pages.iter().map(|p| Arc::clone(p.entries())).collect();
                #[cfg(any(test, feature = "test-support"))]
                if shared.tweaks.is(Break::DropRestOfPageOnResume)
                    && let Some(last) = replay.back_mut()
                {
                    *last = last.iter().take(1).cloned().collect::<Vec<_>>().into();
                }
                (replay, Some(position), Some(lease))
            }
            Plan::Miss(lease) => (VecDeque::new(), None, lease),
        };
        CachedPages {
            replay,
            live: Some(Live {
                pages: Pages::new(Arc::clone(&shared.source), prefix, delimiter, start),
                lease,
                cache: self.cache.clone(),
                report: self.report.clone(),
                id,
                #[cfg(any(test, feature = "test-support"))]
                recursive: delimiter.is_none(),
                #[cfg(any(test, feature = "test-support"))]
                forwarded: 0,
            }),
            pending: None,
        }
    }

    async fn list_first_page(&self, prefix: &str, max_keys: i32) -> Result<FirstPage> {
        let question = Question::FirstPage {
            prefix: prefix.to_owned(),
            max_keys,
        };
        let key = RecordKey::new(prefix, None);
        let Planned { plan, reason } = self.cache.plan_single(&question, &key);
        let id = self.report.begin(question, single_mode_of(&plan), reason);
        match plan {
            SinglePlan::Hit(Answered { answer, listed_at }) => {
                self.cache.report_hit(&self.report, id, listed_at);
                match answer {
                    Answer::FirstPage { objects, truncated } => {
                        Ok(FirstPage { objects, truncated })
                    }
                    other => Err(wrong_kind(&other)),
                }
            }
            SinglePlan::Miss(lease) => {
                let page = self.single_page(prefix, max_keys, lease, id).await?;
                Ok(FirstPage {
                    objects: page.objects,
                    truncated: page.is_truncated,
                })
            }
        }
    }

    async fn any_key_under(&self, prefix: &str) -> Result<bool> {
        let question = Question::AnyKeyUnder {
            prefix: prefix.to_owned(),
        };
        let key = RecordKey::new(prefix, None);
        let Planned { plan, reason } = self.cache.plan_single(&question, &key);
        let id = self.report.begin(question, single_mode_of(&plan), reason);
        match plan {
            SinglePlan::Hit(Answered { answer, listed_at }) => {
                self.cache.report_hit(&self.report, id, listed_at);
                match answer {
                    Answer::AnyKey(any) => Ok(any),
                    other => Err(wrong_kind(&other)),
                }
            }
            SinglePlan::Miss(lease) => {
                Ok(self.single_page(prefix, 1, lease, id).await?.key_count > 0)
            }
        }
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>> {
        let question = Question::Head {
            key: key.to_owned(),
        };
        let record_key = RecordKey::new(key, None);
        let Planned { plan, reason } = self.cache.plan_single(&question, &record_key);
        let id = self.report.begin(question, single_mode_of(&plan), reason);
        match plan {
            SinglePlan::Hit(Answered { answer, listed_at }) => {
                self.cache.report_hit(&self.report, id, listed_at);
                match answer {
                    Answer::Head(found) => Ok(found),
                    other => Err(wrong_kind(&other)),
                }
            }
            SinglePlan::Miss(_) => {
                let shared = &self.cache.shared;
                let sent = shared.clock.now();
                let result = shared.source.head_object(key).await;
                let event = match &result {
                    Ok(found) => {
                        self.report.observe(id, sent);
                        HeadEvent::Answered(found.clone())
                    }
                    Err(_) => HeadEvent::Failed,
                };
                let applied = self.cache.apply(Event::Head {
                    key: key.to_owned(),
                    event,
                    listed_at: sent,
                });
                if let Some(reason) = applied.reason {
                    self.report.set_reason(id, reason);
                }
                Ok(result?)
            }
        }
    }

    fn page_size(&self) -> usize {
        self.cache.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.cache.identity()
    }
}

/// The pages of one listing through the cache: replayed pages first, then
/// live pages from S3, each applied before it is forwarded.
pub struct CachedPages<S> {
    replay: VecDeque<Arc<[Entry]>>,
    live: Option<Live<S>>,
    /// An error to forward next, after which the listing ends: the order
    /// violation that follows its page (row 26).
    pending: Option<anyhow::Error>,
}

struct Live<S> {
    pages: Pages<S>,
    lease: Option<Lease>,
    cache: Cache<S>,
    report: CoverageReport,
    id: EntryId,
    /// The listing has no delimiter; only `Break::DropSecondLivePage` asks.
    #[cfg(any(test, feature = "test-support"))]
    recursive: bool,
    /// Live pages forwarded so far; only `Break::DropSecondLivePage` asks.
    #[cfg(any(test, feature = "test-support"))]
    forwarded: usize,
}

impl<S> CachedPages<S> {
    fn failed(error: anyhow::Error) -> Self {
        Self {
            replay: VecDeque::new(),
            live: None,
            pending: Some(error),
        }
    }
}

impl<S: PageSource> PageStream for CachedPages<S> {
    async fn next(&mut self) -> Option<Result<Page>> {
        if let Some(page) = self.replay.pop_front() {
            return Some(Ok(engine_page(&page)));
        }
        if let Some(error) = self.pending.take() {
            self.live = None;
            return Some(Err(error));
        }
        let live = self.live.as_mut()?;
        let shared = &live.cache.shared;
        let sent = shared.clock.now();
        let listed = match live.pages.next().await? {
            Ok(listed) => listed,
            Err(error) => {
                if let ListingError::Failed { .. } = &error
                    && let Some(lease) = live.lease.take()
                {
                    let applied = live.cache.apply(Event::Listing {
                        lease,
                        event: ListingEvent::Failed,
                    });
                    if let Some(reason) = applied.reason {
                        live.report.set_reason(live.id, reason);
                    }
                }
                // `ListingError::Stuck` maps to no event (row 12a).
                #[cfg(any(test, feature = "test-support"))]
                if shared.tweaks.is(Break::SwallowError) {
                    self.live = None;
                    return None;
                }
                return Some(Err(anyhow::Error::new(error)));
            }
        };
        let ListedPage { page, end } = listed;
        live.report.observe(live.id, sent);
        if let Some(lease) = live.lease.take() {
            let applied = live.cache.apply(Event::Listing {
                lease,
                event: ListingEvent::Page(NewPage {
                    end,
                    entries: entries_of(&page),
                    listed_at: sent,
                    full: true,
                }),
            });
            if let Some(reason) = applied.reason {
                live.report.set_reason(live.id, reason);
            }
            live.lease = applied.lease;
            if let Some(violation) = applied.violation {
                self.pending = Some(violation.into());
            }
        }
        let RawPage {
            objects,
            common_prefixes,
            key_count: _,
            is_truncated: _,
            next_token: _,
        } = page;
        #[cfg(any(test, feature = "test-support"))]
        let objects = {
            live.forwarded += 1;
            let broken = shared.tweaks.is(Break::DropSecondLivePage)
                && live.recursive
                && live.forwarded == 2;
            if broken { Vec::new() } else { objects }
        };
        Some(Ok(Page {
            objects,
            common_prefixes,
        }))
    }

    fn has_more(&self) -> bool {
        !self.replay.is_empty()
            || self.pending.is_some()
            || self.live.as_ref().is_some_and(|l| l.pages.has_more())
    }
}

#[cfg(test)]
mod tests;
