//! Listing records, head records, leases, and [`apply`], the only writer of
//! records.
//!
//! The fields and constructors of [`ListingRecord`] and [`RecordState`]
//! are private to this module, so nothing outside it can make or change
//! what a listing proved. The parent module plans through the read-only
//! accessors and the lease constructors, which check the state they are
//! built from. ARCHITECTURE.md § *How a listing ends, and what it records*
//! has the event table that [`apply`] implements.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;

use super::{Entry, OrderViolation, PassThroughReason, RecordKey, Recording};
use crate::listing::{PageEnd, Position};
use crate::object::S3Object;
use crate::session::ListedAt;

mod answer;

pub(crate) use answer::{Answer, Answered};

/// One page of a record: its entries in S3 order, when its request was
/// sent, and whether it was fetched at the source's full page size.
#[derive(Debug, Clone)]
pub(super) struct StoredPage {
    entries: Arc<[Entry]>,
    listed_at: ListedAt,
    full: bool,
}

impl StoredPage {
    pub(super) fn entries(&self) -> &Arc<[Entry]> {
        &self.entries
    }

    pub(super) fn listed_at(&self) -> ListedAt {
        self.listed_at
    }

    /// The last entry's name, if the page has any.
    fn last(&self) -> Option<&str> {
        self.entries.last().map(Entry::name)
    }
}

/// How an Open record resumes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Resume {
    /// Resumes right after the last entry.
    Token(String),
    /// Resumes with `StartAfter` = the last entry. Recursive records only.
    StartAfter,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordState {
    /// Listed from the start through the last entry; there is more.
    Open(Resume),
    /// Listed from the start through the last entry; there is more, but
    /// no usable way to resume.
    Stopped,
    /// Every entry of the request was listed.
    Exhausted,
}

impl RecordState {
    /// The state after a page that ended `end`, for a lineage that keeps
    /// its position.
    fn after_page(end: &PageEnd) -> Self {
        match end {
            PageEnd::More(token) => Self::Open(Resume::Token(token.clone())),
            PageEnd::Done => Self::Exhausted,
            PageEnd::Stuck => Self::Stopped,
        }
    }

    /// The state after a single page, which keeps no position.
    fn after_single_page(end: &PageEnd) -> Self {
        match end {
            PageEnd::Done => Self::Exhausted,
            PageEnd::More(_) | PageEnd::Stuck => Self::Stopped,
        }
    }

    /// Row 16: the token failed on its first use. A recursive record
    /// resumes with `StartAfter`; a delimited one can't (AWS doesn't
    /// document how `StartAfter` combines with a delimiter), so it stops.
    /// The only way to make `Open(StartAfter)`.
    fn after_token_failed(key: &RecordKey) -> Self {
        match key {
            RecordKey::Recursive { .. } => Self::Open(Resume::StartAfter),
            RecordKey::Delimited { .. } => Self::Stopped,
        }
    }

    fn kind(&self) -> StateKind {
        match self {
            Self::Open(_) => StateKind::Open,
            Self::Stopped => StateKind::Stopped,
            Self::Exhausted => StateKind::Exhausted,
        }
    }
}

/// A record's state, for planning and display; it carries no token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateKind {
    Open,
    Stopped,
    Exhausted,
}

/// What one listing lineage saw, from the beginning of its request.
#[derive(Debug)]
pub(super) struct ListingRecord {
    pages: Vec<StoredPage>,
    state: RecordState,
    /// Changes each time `apply` creates or replaces the record.
    generation: u64,
}

impl ListingRecord {
    pub(super) fn state_kind(&self) -> StateKind {
        self.state.kind()
    }

    pub(super) fn is_exhausted(&self) -> bool {
        self.state == RecordState::Exhausted
    }

    /// `f`: the last entry listed.
    pub(super) fn last(&self) -> Option<&str> {
        self.pages.iter().rev().find_map(StoredPage::last)
    }
}

/// HeadObject's answer for one key.
#[derive(Debug)]
pub(super) struct HeadRecord {
    found: Option<S3Object>,
    listed_at: ListedAt,
}

/// Whether the cache caches. There is no way back from pass-through.
#[derive(Debug, Clone, Copy)]
enum Mode {
    Caching,
    PassThrough(PassThroughReason),
}

/// Every record of one bucket, and who may write which.
#[derive(Debug)]
pub(super) struct Records {
    listings: BTreeMap<RecordKey, ListingRecord>,
    heads: BTreeMap<String, HeadRecord>,
    /// The keys whose lease is out.
    held: BTreeSet<RecordKey>,
    mode: Mode,
    next_generation: u64,
}

/// A record as `regions()` shows it: no continuation token.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "for the TUI's region view (task 011); only tests read it so far"
    )
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RegionView {
    pub key: RecordKey,
    pub state: StateKind,
    /// `f`, the last entry listed.
    pub last: Option<String>,
    pub oldest: Option<ListedAt>,
    pub newest: Option<ListedAt>,
}

/// The cache's counts, as one snapshot taken under the records lock.
/// [`Records::stats`] is the only place they are computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CacheStats {
    /// `None` while caching; otherwise why every question passes through.
    pub pass_through: Option<PassThroughReason>,
    pub open: usize,
    pub stopped: usize,
    pub exhausted: usize,
    pub heads: usize,
    /// Stored pages, over every listing record.
    pub pages: usize,
    /// Stored entries, over every listing record: an object two records
    /// share counts twice. What is stored, not distinct keys.
    pub objects: usize,
    pub prefixes: usize,
    /// What the stored entries and heads hold: each one's inline size plus
    /// the bytes of the strings it owns. Allocator, `Arc` and map overhead
    /// are left out, so it is a lower bound on the heap the cache holds.
    pub stored_bytes: usize,
    /// Over every stored page and head; `None` when there are none.
    pub oldest: Option<ListedAt>,
    pub newest: Option<ListedAt>,
}

/// Where a Resume picks up, and the pages it replays first.
#[derive(Debug)]
pub(super) struct Resumption {
    pub pages: Vec<StoredPage>,
    pub position: Position,
}

impl Records {
    /// Empty records, caching unless `pass_through` says why not.
    pub(super) fn new(pass_through: Option<PassThroughReason>) -> Self {
        Self {
            listings: BTreeMap::new(),
            heads: BTreeMap::new(),
            held: BTreeSet::new(),
            mode: match pass_through {
                None => Mode::Caching,
                Some(why) => Mode::PassThrough(why),
            },
            next_generation: 0,
        }
    }

    pub(super) fn pass_through(&self) -> Option<PassThroughReason> {
        match self.mode {
            Mode::Caching => None,
            Mode::PassThrough(why) => Some(why),
        }
    }

    pub(super) fn listing(&self, key: &RecordKey) -> Option<&ListingRecord> {
        self.listings.get(key)
    }

    /// The delimited records of exactly `prefix`, one per delimiter.
    pub(super) fn delimited_of<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = (&'a RecordKey, &'a ListingRecord)> + 'a {
        let start = RecordKey::Delimited {
            prefix: prefix.to_owned(),
            delimiter: String::new(),
        };
        self.listings.range(start..).take_while(
            move |(k, _)| matches!(k, RecordKey::Delimited { prefix: p, .. } if p == prefix),
        )
    }

    pub(super) fn head(&self, key: &str) -> Option<&HeadRecord> {
        self.heads.get(key)
    }

    pub(super) fn is_held(&self, key: &RecordKey) -> bool {
        self.held.contains(key)
    }

    /// A lease for a listing from the beginning: only over Absent or
    /// Stopped, only while caching, and only if no one holds the key.
    pub(super) fn lease_fresh(
        &mut self,
        key: &RecordKey,
        home: &Weak<Mutex<Records>>,
    ) -> Option<Lease> {
        let generation = match self.listings.get(key) {
            None => None,
            Some(r) if r.state == RecordState::Stopped => Some(r.generation),
            Some(_) => return None,
        };
        self.take(key, LeaseKind::Fresh, generation, home)
    }

    /// A lease to resume an Open record, with what it replays and where
    /// it continues.
    pub(super) fn lease_resumed(
        &mut self,
        key: &RecordKey,
        home: &Weak<Mutex<Records>>,
    ) -> Option<(Lease, Resumption)> {
        let record = self.listings.get(key)?;
        let (via, position) = match &record.state {
            RecordState::Open(Resume::Token(t)) => (Via::Token, Position::Token(t.clone())),
            RecordState::Open(Resume::StartAfter) => (
                Via::StartAfter,
                Position::StartAfter(record.last().unwrap_or_default().to_owned()),
            ),
            RecordState::Stopped | RecordState::Exhausted => return None,
        };
        let resumption = Resumption {
            pages: record.pages.clone(),
            position,
        };
        let generation = Some(record.generation);
        let lease = self.take(key, LeaseKind::Resumed(via), generation, home)?;
        Some((lease, resumption))
    }

    /// A lease for one page from the beginning: over anything but
    /// Exhausted.
    pub(super) fn lease_single(
        &mut self,
        key: &RecordKey,
        home: &Weak<Mutex<Records>>,
    ) -> Option<Lease> {
        let generation = match self.listings.get(key) {
            None => None,
            Some(r) if r.state == RecordState::Exhausted => return None,
            Some(r) => Some(r.generation),
        };
        self.take(key, LeaseKind::Single, generation, home)
    }

    fn take(
        &mut self,
        key: &RecordKey,
        kind: LeaseKind,
        generation: Option<u64>,
        home: &Weak<Mutex<Records>>,
    ) -> Option<Lease> {
        if self.pass_through().is_some() || !self.held.insert(key.clone()) {
            return None;
        }
        Some(Lease {
            key: key.clone(),
            kind,
            seen: false,
            generation,
            home: home.clone(),
            armed: true,
        })
    }

    /// Release a lease that `apply` does not hand back. It is disarmed,
    /// so dropping it doesn't lock the records again.
    fn retire(&mut self, mut lease: Lease) {
        self.held.remove(&lease.key);
        lease.armed = false;
    }

    fn generation(&mut self) -> u64 {
        self.next_generation += 1;
        self.next_generation
    }

    /// The cache's counts. See [`CacheStats`].
    pub(super) fn stats(&self) -> CacheStats {
        let mut stats = CacheStats {
            pass_through: match self.mode {
                Mode::Caching => None,
                Mode::PassThrough(why) => Some(why),
            },
            open: 0,
            stopped: 0,
            exhausted: 0,
            heads: self.heads.len(),
            pages: 0,
            objects: 0,
            prefixes: 0,
            stored_bytes: 0,
            oldest: None,
            newest: None,
        };
        let mut times = Vec::new();
        for record in self.listings.values() {
            match record.state.kind() {
                StateKind::Open => stats.open += 1,
                StateKind::Stopped => stats.stopped += 1,
                StateKind::Exhausted => stats.exhausted += 1,
            }
            for page in &record.pages {
                stats.pages += 1;
                times.push(page.listed_at);
                for entry in page.entries.iter() {
                    stats.stored_bytes += entry.stored_bytes();
                    match entry {
                        Entry::Object(_) => stats.objects += 1,
                        Entry::Prefix(_) => stats.prefixes += 1,
                    }
                }
            }
        }
        for head in self.heads.values() {
            stats.stored_bytes += std::mem::size_of::<Option<S3Object>>()
                + head.found.as_ref().map_or(0, S3Object::heap_bytes);
        }
        times.extend(self.heads.values().map(|h| h.listed_at));
        stats.oldest = ListedAt::oldest(times.iter().copied());
        stats.newest = ListedAt::newest(times);
        stats
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "for the TUI's region view (task 011); only tests read it so far"
        )
    )]
    pub(super) fn regions(&self) -> Vec<RegionView> {
        self.listings
            .iter()
            .map(|(key, record)| RegionView {
                key: key.clone(),
                state: record.state.kind(),
                last: record.last().map(str::to_owned),
                oldest: ListedAt::oldest(record.pages.iter().map(|p| p.listed_at)),
                newest: ListedAt::newest(record.pages.iter().map(|p| p.listed_at)),
            })
            .collect()
    }
}

/// How a lease's lineage started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseKind {
    Fresh,
    Resumed(Via),
    Single,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Via {
    Token,
    StartAfter,
}

/// The right to write one record key. Exclusive per key, not `Clone`, and
/// released when dropped, which also happens on a cancel or a panic.
pub(super) struct Lease {
    key: RecordKey,
    kind: LeaseKind,
    /// This lease has applied a page.
    seen: bool,
    /// The record's generation as this lineage last left it; `None` while
    /// the record is Absent.
    generation: Option<u64>,
    home: Weak<Mutex<Records>>,
    /// False once `apply` has released the key itself.
    armed: bool,
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("key", &self.key)
            .field("kind", &self.kind)
            .field("seen", &self.seen)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // Contract: an armed lease is never dropped while its records are
        // locked, because this locks them again and parking_lot's mutex is
        // not reentrant (it would deadlock). So under the lock, retire a
        // lease before anything that can panic or return early, as
        // `apply` does, and build a lease only to return it, as `plan`
        // does.
        if self.armed
            && let Some(home) = self.home.upgrade()
        {
            home.lock().held.remove(&self.key);
        }
    }
}

/// A page as `apply` records it.
#[derive(Debug)]
pub(super) struct NewPage {
    pub end: PageEnd,
    pub entries: Vec<Entry>,
    pub listed_at: ListedAt,
    pub full: bool,
}

impl NewPage {
    fn stored(self) -> (PageEnd, StoredPage) {
        let Self {
            end,
            entries,
            listed_at,
            full,
        } = self;
        (
            end,
            StoredPage {
                entries: entries.into(),
                listed_at,
                full,
            },
        )
    }
}

#[derive(Debug)]
pub(super) enum ListingEvent {
    Page(NewPage),
    /// A request to the inner source failed after retries.
    Failed,
}

#[derive(Debug)]
pub(super) enum HeadEvent {
    Answered(Option<S3Object>),
    Failed,
}

/// One thing that happened to a request the cache sent.
#[derive(Debug)]
pub(super) enum Event {
    Listing {
        lease: Lease,
        event: ListingEvent,
    },
    /// A HeadObject, which takes no lease. `listed_at` is when its request
    /// was sent.
    Head {
        key: String,
        event: HeadEvent,
        listed_at: ListedAt,
    },
}

/// What `apply` decided. The caller must forward it: the reason to its
/// query's report, the lease to the listing's next page, and the
/// order-violation error to the query.
#[must_use]
#[derive(Debug)]
pub(super) struct Applied {
    /// The entry's new reason; `None` leaves it as it was.
    pub reason: Option<Recording>,
    /// Handed back only after a page that continues the listing.
    pub lease: Option<Lease>,
    /// Row 26: the page failed the order check.
    pub violation: Option<OrderViolation>,
}

/// The only writer of records: what one event does, by the event table.
pub(super) fn apply(records: &mut Records, event: Event) -> Applied {
    match event {
        Event::Listing { lease, event } => apply_listing(records, lease, event),
        Event::Head {
            key,
            event,
            listed_at,
        } => Applied {
            reason: Some(apply_head(records, key, event, listed_at)),
            lease: None,
            violation: None,
        },
    }
}

fn apply_head(
    records: &mut Records,
    key: String,
    event: HeadEvent,
    listed_at: ListedAt,
) -> Recording {
    // Row 29: a head whose answer arrives after the switch takes the
    // switch's reason.
    if let Some(why) = records.pass_through() {
        return why.recording();
    }
    match event {
        // Row 30: the newest request wins, so a slow answer to an older
        // request never overwrites a newer one.
        HeadEvent::Answered(found) => {
            let newer = records
                .heads
                .get(&key)
                .is_none_or(|h| !h.listed_at.is_after(listed_at));
            if newer {
                records.heads.insert(key, HeadRecord { found, listed_at });
            }
            Recording::Recorded
        }
        // Row 31.
        HeadEvent::Failed => Recording::NoPage,
    }
}

/// Refuse an event no lease can carry. Unreachable by construction; a
/// debug build panics so a test finds out. Call it only after the lease
/// is retired: a lease dropped while unwinding would lock the records the
/// caller still holds.
#[track_caller]
fn refuse(why: &str) {
    if cfg!(debug_assertions) {
        panic!("apply refused an unreachable event: {why}");
    }
}

fn apply_listing(records: &mut Records, mut lease: Lease, event: ListingEvent) -> Applied {
    let continues = |event: &ListingEvent, kind: LeaseKind| {
        kind != LeaseKind::Single
            && matches!(
                event,
                ListingEvent::Page(NewPage {
                    end: PageEnd::More(_),
                    ..
                })
            )
    };

    // Row 29: once the cache passes through, nothing is written, also for
    // a lease taken before the switch. Its entry keeps its reason.
    if records.pass_through().is_some() {
        let lease = if continues(&event, lease.kind) {
            Some(lease)
        } else {
            records.retire(lease);
            None
        };
        return Applied {
            reason: None,
            lease,
            violation: None,
        };
    }

    // Row 26: the order check, in release builds too.
    if let ListingEvent::Page(page) = &event {
        let follows = match lease.kind {
            LeaseKind::Single => false,
            LeaseKind::Fresh => lease.seen,
            LeaseKind::Resumed(_) => true,
        };
        let after = follows
            .then(|| {
                records
                    .listings
                    .get(&lease.key)
                    .and_then(ListingRecord::last)
            })
            .flatten()
            .map(str::to_owned);
        if let Err(why) = check_order(&lease.key, after.as_deref(), &page.entries) {
            let key = lease.key.clone();
            records.listings.remove(&key);
            records.mode = Mode::PassThrough(PassThroughReason::OrderViolation);
            records.retire(lease);
            return Applied {
                reason: Some(Recording::OrderViolation),
                lease: None,
                violation: Some(OrderViolation { key, why }),
            };
        }
    }

    // Row 27: leases are exclusive, so the record is as this lineage left
    // it.
    let current = records.listings.get(&lease.key).map(|r| r.generation);
    if current != lease.generation {
        records.retire(lease);
        refuse("row 27: the record's generation differs from the lease's");
        return Applied {
            reason: Some(Recording::StaleLease),
            lease: None,
            violation: None,
        };
    }

    let keep_going = continues(&event, lease.kind);
    let state = records.listings.get(&lease.key).map(|r| r.state.clone());
    let reason = match transition(records, &mut lease, state, event) {
        Ok(reason) => reason,
        Err(why) => {
            records.retire(lease);
            refuse(why);
            return Applied {
                reason: None,
                lease: None,
                violation: None,
            };
        }
    };
    let lease = if keep_going {
        lease.seen = true;
        Some(lease)
    } else {
        records.retire(lease);
        None
    };
    Applied {
        reason,
        lease,
        violation: None,
    }
}

/// The rows of the event table that write, for a lease whose generation
/// matches. Row numbers are ARCHITECTURE.md's. `Err` names a combination
/// no lease can reach.
fn transition(
    records: &mut Records,
    lease: &mut Lease,
    state: Option<RecordState>,
    event: ListingEvent,
) -> Result<Option<Recording>, &'static str> {
    use LeaseKind::{Fresh, Resumed, Single};
    use RecordState::{Exhausted, Open, Stopped};
    match (lease.kind, lease.seen, state, event) {
        // Rows 1–3 and 5–7: a fresh lineage's first page creates the
        // record, or replaces a Stopped one.
        (Fresh, false, None | Some(Stopped), ListingEvent::Page(page)) => {
            let (end, page) = page.stored();
            replace(records, lease, page, RecordState::after_page(&end));
            Ok(Some(Recording::Recorded))
        }
        // Rows 4 and 8.
        (Fresh, false, None | Some(Stopped), ListingEvent::Failed) => Ok(Some(Recording::NoPage)),
        // Rows 9–11 and 13–15: the lineage's next page extends its record.
        (Fresh, true, Some(Open(_)), ListingEvent::Page(page))
        | (Resumed(_), _, Some(Open(_)), ListingEvent::Page(page)) => {
            let (end, page) = page.stored();
            if let Some(record) = records.listings.get_mut(&lease.key) {
                record.pages.push(page);
                record.state = RecordState::after_page(&end);
            }
            Ok(Some(Recording::Recorded))
        }
        // Row 12: the record keeps the last page's position.
        (Fresh | Resumed(_), true, Some(Open(_)), ListingEvent::Failed) => {
            Ok(Some(Recording::Recorded))
        }
        // Row 16: a token that fails on its first use is dropped.
        (Resumed(Via::Token), false, Some(Open(Resume::Token(_))), ListingEvent::Failed) => {
            let next = RecordState::after_token_failed(&lease.key);
            if let Some(record) = records.listings.get_mut(&lease.key) {
                record.state = next;
            }
            Ok(Some(Recording::NoPage))
        }
        // Row 17: `StartAfter` can't go stale, so it is kept.
        (Resumed(Via::StartAfter), false, Some(Open(Resume::StartAfter)), ListingEvent::Failed) => {
            Ok(Some(Recording::NoPage))
        }
        // Rows 18 and 19.
        (Single, _, None, ListingEvent::Page(page)) => {
            let (end, page) = page.stored();
            replace(records, lease, page, RecordState::after_single_page(&end));
            Ok(Some(Recording::Recorded))
        }
        // Rows 20–24: a single page only ever upgrades a record.
        (Single, _, Some(state @ (Stopped | Open(_))), ListingEvent::Page(page)) => {
            let reaches_further = || {
                let old = records
                    .listings
                    .get(&lease.key)
                    .and_then(ListingRecord::last);
                page.entries.last().map(Entry::name) > old
            };
            let upgrade = match (&page.end, state) {
                (PageEnd::Done, Stopped | Open(_)) => true,
                (PageEnd::More(_) | PageEnd::Stuck, Stopped) => reaches_further(),
                (PageEnd::More(_) | PageEnd::Stuck, Open(_)) => false,
                (_, Exhausted) => false,
            };
            if upgrade {
                let (end, page) = page.stored();
                replace(records, lease, page, RecordState::after_single_page(&end));
                Ok(Some(Recording::Recorded))
            } else {
                Ok(Some(Recording::NotNewer))
            }
        }
        // Row 25.
        (Single, _, None | Some(Stopped | Open(_)), ListingEvent::Failed) => {
            Ok(Some(Recording::NoPage))
        }
        // No lease can be built for these: a Fresh lease on Open or
        // Exhausted, a Resumed lease on anything but Open (or with the
        // other `via`), a Single lease on Exhausted, and a lineage that has
        // seen a page on a record it no longer leaves Open (its lease was
        // consumed). Row 12a is among them: no lease survives `Stuck`.
        (Fresh, false, Some(Open(_) | Exhausted), _)
        | (Fresh, true, None | Some(Stopped | Exhausted), _)
        | (Resumed(_), _, None | Some(Stopped | Exhausted), _)
        | (Resumed(Via::Token), false, Some(Open(Resume::StartAfter)), ListingEvent::Failed)
        | (Resumed(Via::StartAfter), false, Some(Open(Resume::Token(_))), ListingEvent::Failed)
        | (Single, _, Some(Exhausted), _) => {
            Err("no lease of this kind can exist over this record")
        }
    }
}

/// Create or replace the lease's record with one page, under a new
/// generation that the lease takes.
fn replace(records: &mut Records, lease: &mut Lease, page: StoredPage, state: RecordState) {
    let generation = records.generation();
    records.listings.insert(
        lease.key.clone(),
        ListingRecord {
            pages: vec![page],
            state,
            generation,
        },
    );
    lease.generation = Some(generation);
}

/// A page's entries must strictly increase in byte order, lie in the
/// request's run, be one level for a delimited request, and come after
/// `after` (the record's last entry) when the page continues it.
fn check_order(key: &RecordKey, after: Option<&str>, entries: &[Entry]) -> Result<(), String> {
    let prefix = key.prefix();
    let mut previous = after;
    for entry in entries {
        let name = entry.name();
        let Some(rest) = name.strip_prefix(prefix) else {
            return Err(format!("{name:?} is outside the prefix"));
        };
        if let Some(p) = previous
            && name <= p
        {
            return Err(format!("{name:?} does not sort after {p:?}"));
        }
        match (key.delimiter(), entry) {
            (None, Entry::Object(_)) => {}
            (None, Entry::Prefix(_)) => {
                return Err(format!(
                    "common prefix {name:?} in a listing with no delimiter"
                ));
            }
            (Some(d), Entry::Object(_)) => {
                if rest.contains(d) {
                    return Err(format!("object {name:?} is below the level"));
                }
            }
            (Some(d), Entry::Prefix(_)) => {
                if rest.find(d).map(|i| i + d.len()) != Some(rest.len()) {
                    return Err(format!("common prefix {name:?} is not one level"));
                }
            }
        }
        previous = Some(name);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
