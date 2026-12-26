//! The cache through its real assembly path, `CachedSource` over a
//! `Cache` over the fake keyspace: the hit table (one named test per
//! answering cell, and an exhaustiveness guard), row 28's held lease, the
//! pass-through cases, and the page-level oracle in [`oracle`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use assert2::check;
use futures::future::BoxFuture;

use super::*;
use crate::listing::Direct;
use crate::listing::fake::FakeKeyspace;
use crate::session::{CoverageEntry, EntryReason};

mod oracle;

/// A clock the test moves by hand, one second at a time.
#[derive(Default)]
pub(super) struct StepClock(AtomicU64);

impl StepClock {
    pub(super) fn advance(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    /// Jump to `secs` after the epoch, back or forward, to set up records
    /// whose ages the plain step order can't reach.
    fn set(&self, secs: u64) {
        self.0.store(secs, Ordering::SeqCst);
    }
}

impl Clock for StepClock {
    fn now(&self) -> ListedAt {
        at(self.0.load(Ordering::SeqCst))
    }
}

/// One `ListingSource` call, so the same question can go to a cached and
/// a direct source.
#[derive(Debug, Clone)]
pub(super) enum Ask {
    List(&'static str, Option<&'static str>),
    First(&'static str, i32),
    Any(&'static str),
    Head(&'static str),
}

/// What a `ListingSource` answered, comparable across sources.
#[derive(Debug, PartialEq)]
pub(super) enum Got {
    /// Each page's objects and common prefixes, and `has_more` after it.
    Pages(Vec<(Vec<S3Object>, Vec<String>, bool)>),
    First(Vec<S3Object>, bool),
    Any(bool),
    Head(Option<S3Object>),
    Failed,
}

pub(super) async fn ask<L: ListingSource>(source: &L, question: &Ask) -> Got {
    match question {
        Ask::List(prefix, delimiter) => {
            let mut pages = source.list_pages(prefix, *delimiter);
            let mut got = Vec::new();
            while let Some(page) = pages.next().await {
                let Ok(Page {
                    objects,
                    common_prefixes,
                }) = page
                else {
                    return Got::Failed;
                };
                got.push((objects, common_prefixes, pages.has_more()));
            }
            Got::Pages(got)
        }
        Ask::First(prefix, max_keys) => match source.list_first_page(prefix, *max_keys).await {
            Ok(FirstPage { objects, truncated }) => Got::First(objects, truncated),
            Err(_) => Got::Failed,
        },
        Ask::Any(prefix) => source
            .any_key_under(prefix)
            .await
            .map_or(Got::Failed, Got::Any),
        Ask::Head(key) => source.head_object(key).await.map_or(Got::Failed, Got::Head),
    }
}

pub(super) struct Fixture {
    pub fake: FakeKeyspace,
    pub cache: Cache<FakeKeyspace>,
    pub clock: Arc<StepClock>,
    keys: Vec<String>,
    page_size: usize,
}

impl Fixture {
    pub(super) fn new(keys: &[&str], page_size: usize, brk: Break) -> Self {
        let fake = FakeKeyspace::new(keys.iter().copied(), page_size);
        let clock = Arc::new(StepClock::default());
        Self {
            cache: Cache::with_break(fake.clone(), Arc::clone(&clock) as Arc<dyn Clock>, brk),
            fake,
            clock,
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
            page_size,
        }
    }

    /// A query's source and its report.
    pub(super) fn source(&self) -> (CachedSource<FakeKeyspace>, CoverageReport) {
        let report = CoverageReport::default();
        (self.cache.source(&report), report)
    }

    /// The same question to an uncached source over the same keys.
    pub(super) async fn direct(&self, question: &Ask) -> Got {
        let fake = FakeKeyspace::new(self.keys.iter().cloned(), self.page_size);
        ask(&Direct::new(fake), question).await
    }
}

/// How the last question of a scenario was served.
#[derive(Debug)]
struct Served {
    entry: CoverageEntry,
    /// When the priming questions were asked.
    primed_at: ListedAt,
    /// The listing records priming left.
    primed: Vec<RecordKey>,
    inner_requests: usize,
    got: Got,
    direct: Got,
}

impl Served {
    fn is_hit(&self) -> bool {
        self.entry.mode == ServeMode::Hit && self.inner_requests == 0
    }
}

/// Prime the cache with `prime`, then ask `question` once more on a new
/// query, and say how it was served.
async fn serve(keys: &[&str], prime: &[Ask], question: Ask, brk: Break) -> Served {
    let fixture = Fixture::new(keys, 2, brk);
    // Prime after the epoch, so an age reported as the epoch shows.
    fixture.clock.advance();
    let primed_at = fixture.clock.now();
    for p in prime {
        let (source, _) = fixture.source();
        assert!(ask(&source, p).await != Got::Failed, "priming {p:?}");
    }
    let primed = fixture.cache.regions().into_iter().map(|r| r.key).collect();
    fixture.clock.advance();
    let before = fixture.fake.requests().len();
    let (source, report) = fixture.source();
    let got = ask(&source, &question).await;
    let inner_requests = fixture.fake.requests().len() - before;
    let entries = report.entries();
    assert!(entries.len() == 1, "{entries:?}");
    Served {
        entry: entries.into_iter().next().unwrap(),
        primed_at,
        primed,
        inner_requests,
        got,
        direct: fixture.direct(&question).await,
    }
}

/// A cell of the hit table: a scenario whose last question one record
/// kind answers, or must not.
type Scenario = fn(Break) -> BoxFuture<'static, Served>;

const KEYS: &[&str] = &[
    "a/1",
    "a/2",
    "a/x/1",
    "b/1",
    "data/a.txt",
    "data/a/x",
    "data/b/z",
];

fn listing_from_recursive(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", None)],
        Ask::List("a/", None),
        brk,
    ))
}

fn delimited_listing_from_recursive(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", None)],
        Ask::List("a/", Some("/")),
        brk,
    ))
}

/// `data/*` then `data/a*`: the narrower level is the entries of the
/// wider one that start with `data/a`.
fn delimited_listing_from_delimited(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("data/", Some("/"))],
        Ask::List("data/a", Some("/")),
        brk,
    ))
}

fn first_page_from_recursive(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", None)],
        Ask::First("a/", 1000),
        brk,
    ))
}

fn any_key_from_recursive(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(KEYS, &[Ask::List("", None)], Ask::Any("c"), brk))
}

fn any_key_from_delimited(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", Some("/"))],
        Ask::Any("a/"),
        brk,
    ))
}

fn head_from_recursive(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(KEYS, &[Ask::List("a/", None)], Ask::Head("a/3"), brk))
}

fn head_from_delimited(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", Some("/"))],
        Ask::Head("c/1"),
        brk,
    ))
}

fn head_from_head_record(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(KEYS, &[Ask::Head("a/1")], Ask::Head("a/1"), brk))
}

fn listing_from_delimited_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", Some("/"))],
        Ask::List("a/", None),
        brk,
    ))
}

fn first_page_from_delimited_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::List("", Some("/"))],
        Ask::First("a/", 1000),
        brk,
    ))
}

fn listing_from_head_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::Head("a/1")],
        Ask::List("a/1", None),
        brk,
    ))
}

fn delimited_listing_from_head_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::Head("a/1")],
        Ask::List("a/1", Some("/")),
        brk,
    ))
}

fn first_page_from_head_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(
        KEYS,
        &[Ask::Head("a/1")],
        Ask::First("a/1", 1000),
        brk,
    ))
}

fn any_key_from_head_never(brk: Break) -> BoxFuture<'static, Served> {
    Box::pin(serve(KEYS, &[Ask::Head("a/1")], Ask::Any("a/1"), brk))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuestionKind {
    Listing,
    DelimitedListing,
    FirstPage,
    AnyKeyUnder,
    Head,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordKind {
    Recursive,
    Delimited,
    Head,
}

const QUESTION_KINDS: [QuestionKind; 5] = [
    QuestionKind::Listing,
    QuestionKind::DelimitedListing,
    QuestionKind::FirstPage,
    QuestionKind::AnyKeyUnder,
    QuestionKind::Head,
];
const RECORD_KINDS: [RecordKind; 3] = [
    RecordKind::Recursive,
    RecordKind::Delimited,
    RecordKind::Head,
];

/// Every `Question` has a kind here, so a new question fails to compile
/// until it is classified below.
fn question_kind(question: &Question) -> QuestionKind {
    match question {
        Question::Listing {
            delimiter: None, ..
        } => QuestionKind::Listing,
        Question::Listing {
            delimiter: Some(_), ..
        } => QuestionKind::DelimitedListing,
        Question::FirstPage { .. } => QuestionKind::FirstPage,
        Question::AnyKeyUnder { .. } => QuestionKind::AnyKeyUnder,
        Question::Head { .. } => QuestionKind::Head,
    }
}

/// The one kind of record priming left: no listing record means only a
/// head record was primed. `None` if the kinds are mixed.
fn primed_kind(keys: &[RecordKey]) -> Option<RecordKind> {
    let kind = |key: &RecordKey| match key {
        RecordKey::Recursive { .. } => RecordKind::Recursive,
        RecordKey::Delimited { .. } => RecordKind::Delimited,
    };
    match keys.split_first() {
        None => Some(RecordKind::Head),
        Some((first, rest)) => {
            let k = kind(first);
            rest.iter().all(|key| kind(key) == k).then_some(k)
        }
    }
}

enum Cell {
    /// The record kind answers some question of this kind: the scenario
    /// must be a Hit.
    Answers(Scenario),
    /// It never does: the scenario must reach S3.
    Never(Scenario),
}

/// The hit table, with no `_` arm: a new kind of question or record fails
/// to compile until its cells are classified.
fn cell(question: QuestionKind, record: RecordKind) -> Cell {
    use QuestionKind as Q;
    use RecordKind as R;
    match (question, record) {
        (Q::Listing, R::Recursive) => Cell::Answers(listing_from_recursive),
        (Q::DelimitedListing, R::Recursive) => Cell::Answers(delimited_listing_from_recursive),
        (Q::DelimitedListing, R::Delimited) => Cell::Answers(delimited_listing_from_delimited),
        (Q::FirstPage, R::Recursive) => Cell::Answers(first_page_from_recursive),
        (Q::AnyKeyUnder, R::Recursive) => Cell::Answers(any_key_from_recursive),
        (Q::AnyKeyUnder, R::Delimited) => Cell::Answers(any_key_from_delimited),
        (Q::Head, R::Recursive) => Cell::Answers(head_from_recursive),
        (Q::Head, R::Delimited) => Cell::Answers(head_from_delimited),
        (Q::Head, R::Head) => Cell::Answers(head_from_head_record),
        (Q::Listing, R::Delimited) => Cell::Never(listing_from_delimited_never),
        (Q::FirstPage, R::Delimited) => Cell::Never(first_page_from_delimited_never),
        (Q::Listing, R::Head) => Cell::Never(listing_from_head_never),
        (Q::DelimitedListing, R::Head) => Cell::Never(delimited_listing_from_head_never),
        (Q::FirstPage, R::Head) => Cell::Never(first_page_from_head_never),
        (Q::AnyKeyUnder, R::Head) => Cell::Never(any_key_from_head_never),
    }
}

/// Each answering cell is a Hit with zero inner requests and S3's answer;
/// each other cell reaches S3. The kinds the scenarios ask are the kinds
/// they are filed under.
#[tokio::test]
async fn hit_table_is_exhaustive() {
    let mut answering = 0;
    for q in QUESTION_KINDS {
        for r in RECORD_KINDS {
            let (served, hits) = match cell(q, r) {
                Cell::Answers(scenario) => {
                    answering += 1;
                    (scenario(Break::None).await, true)
                }
                Cell::Never(scenario) => (scenario(Break::None).await, false),
            };
            check!(question_kind(&served.entry.question) == q, "{q:?} x {r:?}");
            // Priming left only records of the cell's kind, so a Hit came
            // from one of them.
            check!(
                primed_kind(&served.primed) == Some(r),
                "{q:?} x {r:?}: {:?}",
                served.primed
            );
            check!(served.is_hit() == hits, "{q:?} x {r:?}: {served:?}");
            check!(served.got == served.direct, "{q:?} x {r:?}");
        }
    }
    assert!(answering > 0);
}

/// A cache whose `answer` always returns `None` fails every answering
/// cell.
#[tokio::test]
async fn hit_tests_fail_on_a_cache_that_never_answers() {
    for q in QUESTION_KINDS {
        for r in RECORD_KINDS {
            if let Cell::Answers(scenario) = cell(q, r) {
                let served = scenario(Break::NeverAnswer).await;
                check!(!served.is_hit(), "{q:?} x {r:?}");
            }
        }
    }
}

async fn assert_hit(scenario: Scenario) {
    let served = scenario(Break::None).await;
    check!(served.is_hit(), "{served:?}");
    check!(served.entry.reason == EntryReason::Cache(Recording::NotApplicable));
    // Every page the answer reads was listed while priming.
    check!(served.entry.listed_at == Some(served.primed_at));
    check!(served.got == served.direct);
}

/// A record listed over two steps: a Resume and a Hit of the whole
/// listing report its oldest page, and an answer that reads only later
/// pages reports theirs.
#[tokio::test]
async fn an_answer_reports_the_oldest_page_it_reads() {
    let fixture = Fixture::new(&["a/1", "a/2", "a/3", "a/4"], 1, Break::None);
    fixture.clock.advance();
    let first = fixture.clock.now();
    let (source, _) = fixture.source();
    let mut pages = source.list_pages("a/", None);
    assert!(pages.next().await.is_some());
    drop(pages);

    fixture.clock.advance();
    let second = fixture.clock.now();
    let (source, report) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;
    let entry = &report.entries()[0];
    check!(entry.mode == ServeMode::Resume);
    check!(
        entry.listed_at == Some(first),
        "the replayed page is the oldest"
    );

    fixture.clock.advance();
    for (question, want) in [
        (Ask::List("a/", None), first),
        (Ask::List("a/3", None), second),
        (Ask::Head("a/25"), second),
    ] {
        let (source, report) = fixture.source();
        let _ = ask(&source, &question).await;
        let entry = &report.entries()[0];
        check!(entry.mode == ServeMode::Hit, "{question:?}");
        check!(entry.listed_at == Some(want), "{question:?}");
    }
}

/// A Resume that replays pages listed at different times reports the
/// oldest of them: p1 listed at 1, p2 at 2, then a Resume at 3 replays
/// both.
#[tokio::test]
async fn a_resume_reports_the_oldest_page_it_replays() {
    let fixture = Fixture::new(&["a/1", "a/2", "a/3", "a/4"], 1, Break::None);
    for (secs, take) in [(1, 1), (2, 2)] {
        fixture.clock.set(secs);
        let (source, _) = fixture.source();
        let mut pages = source.list_pages("a/", None);
        for _ in 0..take {
            assert!(matches!(pages.next().await, Some(Ok(_))), "at {secs}");
        }
    }
    check!(
        fixture.cache.regions()[0].newest == Some(at(2)),
        "p2 was fetched at 2"
    );

    fixture.clock.set(3);
    let (source, report) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;
    let entry = &report.entries()[0];
    check!(entry.mode == ServeMode::Resume);
    check!(entry.listed_at == Some(at(1)));
}

/// One query that reads `a/` from a record listed at 1 and lists `b/`
/// live at 2 is as old as its `a/` answer.
#[tokio::test]
async fn a_query_is_as_old_as_the_oldest_answer_it_reads() {
    let fixture = Fixture::new(&["a/1", "b/1"], 10, Break::None);
    fixture.clock.set(1);
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;

    fixture.clock.set(2);
    let (source, report) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;
    let _ = ask(&source, &Ask::List("b/", None)).await;
    let modes: Vec<_> = report.entries().iter().map(|e| e.mode).collect();
    check!(modes == [ServeMode::Hit, ServeMode::Miss]);
    check!(report.oldest_listed_at() == Some(at(1)));
}

fn at(secs: u64) -> ListedAt {
    ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
}

/// Two listing records answer `a/`: one listed at 1, before `a/3` was
/// added, and one listed at 2, after. The Hit replays the newer one.
#[tokio::test]
async fn the_newest_of_two_answering_listings_answers() {
    let fixture = Fixture::new(&["a/1", "a/2"], 10, Break::None);
    fixture.clock.set(1);
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;
    fixture.fake.insert("a/3");
    fixture.clock.set(2);
    let (source, report) = fixture.source();
    let _ = ask(&source, &Ask::List("", None)).await;
    check!(
        report.entries()[0].mode == ServeMode::Miss,
        "`\"\"` is listed"
    );

    fixture.clock.set(3);
    let (source, report) = fixture.source();
    let got = ask(&source, &Ask::List("a/", None)).await;
    let entry = &report.entries()[0];
    check!(entry.mode == ServeMode::Hit);
    check!(entry.listed_at == Some(at(2)));
    // S3 now, through the same fake: it holds `a/3`.
    let now = ask(&Direct::new(fixture.fake.clone()), &Ask::List("a/", None)).await;
    check!(got == now);
}

/// A head record and a listing both answer a head of `a/3`: the head saw
/// it, the listing saw it gone. The newer answers; on a tie the listing
/// does, since the head record only wins when strictly newer.
#[tokio::test]
async fn a_head_record_answers_only_when_strictly_newer_than_a_listing() {
    // (when the head was asked, when the listing was asked, the head wins)
    for (head_at, listing_at, head_wins) in [(2, 1, true), (1, 2, false), (1, 1, false)] {
        let fixture = Fixture::new(&["a/1", "a/3"], 10, Break::None);
        let case = format!("head at {head_at}, listing at {listing_at}");
        fixture.clock.set(head_at);
        let (source, _) = fixture.source();
        check!(
            ask(&source, &Ask::Head("a/3")).await != Got::Head(None),
            "{case}"
        );
        fixture.fake.remove("a/3");
        fixture.clock.set(listing_at);
        let (source, report) = fixture.source();
        let _ = ask(&source, &Ask::List("a/", None)).await;
        check!(report.entries()[0].mode == ServeMode::Miss, "{case}");

        fixture.clock.set(3);
        let (source, report) = fixture.source();
        let got = ask(&source, &Ask::Head("a/3")).await;
        let entry = &report.entries()[0];
        check!(entry.mode == ServeMode::Hit, "{case}");
        let (want_found, want_at) = if head_wins {
            (true, head_at)
        } else {
            (false, listing_at)
        };
        check!(
            matches!(got, Got::Head(ref found) if found.is_some() == want_found),
            "{case}: {got:?}"
        );
        check!(entry.listed_at == Some(at(want_at)), "{case}");
    }
}

#[tokio::test]
async fn hit_listing_from_recursive() {
    assert_hit(listing_from_recursive).await;
}

#[tokio::test]
async fn hit_delimited_listing_from_recursive() {
    assert_hit(delimited_listing_from_recursive).await;
}

#[tokio::test]
async fn hit_delimited_listing_from_delimited() {
    assert_hit(delimited_listing_from_delimited).await;
}

#[tokio::test]
async fn hit_first_page_from_recursive() {
    assert_hit(first_page_from_recursive).await;
}

#[tokio::test]
async fn hit_any_key_from_recursive() {
    assert_hit(any_key_from_recursive).await;
}

#[tokio::test]
async fn hit_any_key_from_delimited() {
    assert_hit(any_key_from_delimited).await;
}

#[tokio::test]
async fn hit_head_from_recursive() {
    assert_hit(head_from_recursive).await;
}

#[tokio::test]
async fn hit_head_from_delimited() {
    assert_hit(head_from_delimited).await;
}

#[tokio::test]
async fn hit_head_from_head_record() {
    assert_hit(head_from_head_record).await;
}

/// Row 28: while one query's listing holds a key's lease, another query
/// over the same key is a Miss that records nothing, even where it would
/// otherwise resume, and still gets S3's answer.
#[tokio::test]
async fn row_28_a_held_lease_makes_a_miss_that_records_nothing() {
    let fixture = Fixture::new(&["a/1", "a/2", "a/3", "a/4"], 1, Break::None);

    // An Open record: a listing dropped after its first page.
    let (first, _) = fixture.source();
    let mut dropped = first.list_pages("a/", None);
    assert!(dropped.next().await.is_some());
    drop(dropped);

    // A resume takes the lease and holds it.
    let (resumer, report) = fixture.source();
    let mut resuming = resumer.list_pages("a/", None);
    assert!(resuming.next().await.is_some());
    check!(report.entries()[0].mode == ServeMode::Resume);

    let (other, other_report) = fixture.source();
    let got = ask(&other, &Ask::List("a/", None)).await;
    let entry = &other_report.entries()[0];
    check!(entry.mode == ServeMode::Miss);
    check!(entry.reason == EntryReason::Cache(Recording::LeaseHeld));
    check!(got == fixture.direct(&Ask::List("a/", None)).await);
    let regions = fixture.cache.regions();
    check!(regions.len() == 1);
    check!(
        regions[0].state == StateKind::Open,
        "the lease-held listing wrote nothing"
    );

    // Released on drop: the next query resumes.
    drop(resuming);
    let (next, next_report) = fixture.source();
    let _ = ask(&next, &Ask::List("a/", None)).await;
    check!(next_report.entries()[0].mode == ServeMode::Resume);
}

/// A page source over the fake with another bucket name, or with some
/// pages listed out of order.
#[derive(Clone)]
pub(super) struct Wrapped {
    pub fake: FakeKeyspace,
    identity: BucketIdentity,
    /// Pages for this prefix come back with their objects reversed.
    scramble: Option<&'static str>,
}

impl PageSource for Wrapped {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, crate::listing::PageError> {
        let mut page = self.fake.list_page(request).await?;
        if self.scramble == Some(request.prefix.as_str()) {
            page.objects.reverse();
        }
        Ok(page)
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, crate::listing::PageError> {
        self.fake.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.fake.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        &self.identity
    }
}

fn wrapped(keys: &[&str], name: &str, scramble: Option<&'static str>) -> (Wrapped, Cache<Wrapped>) {
    let fake = FakeKeyspace::new(keys.iter().copied(), 10);
    let mut identity = fake.identity().clone();
    identity.name = name.to_owned();
    let source = Wrapped {
        fake,
        identity,
        scramble,
    };
    let cache = Cache::new(source.clone(), Arc::new(StepClock::default()));
    (source, cache)
}

/// A directory bucket is never cached: every question reaches S3 and says
/// why.
#[tokio::test]
async fn a_directory_bucket_passes_every_question_through() {
    let (source, cache) = wrapped(&["a/1", "a/2"], "bucket--usw2-az1--x-s3", None);
    for _ in 0..2 {
        let report = CoverageReport::default();
        let cached = cache.source(&report);
        let before = source.fake.requests().len();
        check!(ask(&cached, &Ask::List("", None)).await != Got::Failed);
        check!(
            ask(&cached, &Ask::Head("a/1")).await
                == Got::Head(source.fake.head_object("a/1").await.unwrap())
        );
        check!(source.fake.requests().len() - before == 3);
        for entry in report.entries() {
            check!(entry.mode == ServeMode::Miss);
            check!(entry.reason == EntryReason::Cache(Recording::DirectoryBucket));
        }
    }
    check!(cache.regions().is_empty());
}

/// Row 26: an out-of-order listing page is forwarded, then the order
/// error, then the listing ends; the cache passes through from then on,
/// one-way. A single page that fails the check returns the error instead.
#[tokio::test]
async fn an_order_violation_switches_the_cache_to_pass_through() {
    let (source, cache) = wrapped(&["a/1", "a/2", "b/1"], "bucket", Some("a/"));
    let report = CoverageReport::default();
    let cached = cache.source(&report);

    // Cache `b/` first, so the switch has something to stop serving.
    check!(ask(&cached, &Ask::List("b/", None)).await != Got::Failed);

    let mut pages = cached.list_pages("a/", None);
    let page = pages.next().await.unwrap().unwrap();
    check!(
        page.objects.len() == 2,
        "the out-of-order page is forwarded"
    );
    check!(pages.has_more());
    let error = pages.next().await.unwrap().unwrap_err();
    check!(
        error.downcast_ref::<OrderViolation>().is_some(),
        "{error:#}"
    );
    check!(pages.next().await.is_none());
    check!(report.entries()[1].reason == EntryReason::Cache(Recording::OrderViolation));

    // One-way: even the record of `b/` no longer answers.
    let before = source.fake.requests().len();
    check!(ask(&cached, &Ask::List("b/", None)).await != Got::Failed);
    check!(source.fake.requests().len() - before == 1);
    check!(
        cache
            .regions()
            .iter()
            .all(|r| r.key != RecordKey::new("a/", None))
    );
    check!(report.entries()[2].reason == EntryReason::Cache(Recording::OrderViolation));

    // A single page on a fresh cache: the error replaces the page.
    let (_, cache) = wrapped(&["a/1", "a/2"], "bucket", Some("a/"));
    let report = CoverageReport::default();
    let error = cache
        .source(&report)
        .list_first_page("a/", 1000)
        .await
        .unwrap_err();
    check!(
        error.downcast_ref::<OrderViolation>().is_some(),
        "{error:#}"
    );
}

/// What the cache exposes for display carries no continuation token, even
/// for a record that resumes by one.
#[tokio::test]
async fn regions_carry_no_continuation_token() {
    let fixture = Fixture::new(&["a/1", "a/2", "a/3"], 1, Break::None);
    let (source, _) = fixture.source();
    let mut pages = source.list_pages("a/", None);
    assert!(pages.next().await.is_some());
    drop(pages);
    let regions = fixture.cache.regions();
    check!(regions.len() == 1);
    check!(regions[0].state == StateKind::Open);
    // The record does hold a token: a resume sends it.
    let tokens = |requests: Vec<crate::listing::fake::FakeRequest>| {
        requests
            .into_iter()
            .filter(|r| {
                matches!(
                    r,
                    crate::listing::fake::FakeRequest::List(PageRequest {
                        position: Some(crate::listing::Position::Token(_)),
                        ..
                    })
                )
            })
            .count()
    };
    let before = tokens(fixture.fake.requests());
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", None)).await;
    check!(tokens(fixture.fake.requests()) > before);
    check!(!format!("{regions:?}").contains("fake-token"));
}

/// Row 16 then a resume: a stored token that fails on its first use is
/// dropped, and the next listing resumes by key after the last stored
/// entry, with S3's answer.
#[tokio::test]
async fn a_failed_token_resumes_by_key() {
    let fixture = Fixture::new(&["a/1", "a/2", "a/3", "a/4"], 1, Break::None);
    let (source, _) = fixture.source();
    let mut pages = source.list_pages("a/", None);
    assert!(pages.next().await.is_some());
    drop(pages);
    fixture.fake.fail_page("a/", None, None, 1);
    let (source, report) = fixture.source();
    check!(ask(&source, &Ask::List("a/", None)).await == Got::Failed);
    check!(report.entries()[0].mode == ServeMode::Resume);
    let before = fixture.fake.requests().len();
    let (source, report) = fixture.source();
    let got = ask(&source, &Ask::List("a/", None)).await;
    check!(report.entries()[0].mode == ServeMode::Resume);
    let requests = fixture.fake.requests().split_off(before);
    check!(
        matches!(
            requests.first(),
            Some(crate::listing::fake::FakeRequest::List(PageRequest {
                position: Some(crate::listing::Position::StartAfter(_)),
                ..
            }))
        ),
        "{requests:?}"
    );
    check!(got == fixture.direct(&Ask::List("a/", None)).await);
}

/// Repeating a query the cache fully covers makes no request to the inner
/// source, and gives the same results.
#[tokio::test]
async fn a_repeated_covered_query_makes_no_inner_requests() {
    use crate::glob_matcher::S3GlobMatcher;
    use crate::run_control::ErrorPolicy;
    use crate::session::{QueryEvent, Session, SessionOptions, Supersession, TerminalStatus};

    crate::messaging::silence_for_tests();
    let fixture = Fixture::new(&["a/1", "a/2", "a/x/1", "b/1", "b/2/3"], 2, Break::None);
    let session = Session::new(
        Arc::new(fixture.cache.clone()),
        SessionOptions {
            supersession: Supersession::RunConcurrently,
            error_policy: ErrorPolicy::KeepGoing,
        },
    );
    for glob in ["**", "a/*", "*/2/*", "b/?"] {
        let mut runs = Vec::new();
        for _ in 0..2 {
            let before = fixture.fake.requests().len();
            let matcher = S3GlobMatcher::parse(glob.to_owned(), "/", false).unwrap();
            let mut handle = session.query(matcher);
            let mut got = Vec::new();
            while let Some(event) = handle.next().await {
                let QueryEvent::Matches(results) = event else {
                    panic!("{glob:?}: {event:?}");
                };
                got.extend(results.into_iter().map(|r| (r.kind(), r.key())));
            }
            got.sort();
            let TerminalStatus::Completed { report } = handle.finish().await else {
                panic!("{glob:?} did not complete");
            };
            runs.push((
                got,
                fixture.fake.requests().len() - before,
                report.entries(),
            ));
        }
        let [(first, _, _), (again, requests, entries)] = runs.as_slice() else {
            unreachable!("two runs");
        };
        check!(requests == &0, "{glob:?} repeated made inner requests");
        check!(again == first, "{glob:?}");
        check!(
            entries.iter().all(|e| e.mode == ServeMode::Hit),
            "{glob:?}: {entries:?}"
        );
    }
}

/// `stats` counts what is stored, by record state, over pages and heads:
/// a delimited `a/` listed in full at 1 (two pages: three objects and the
/// prefix `a/d/`), a recursive `a/` dropped after its first page at 2, a
/// head of a missing key at 3, and a truncated first page of `c/` at 4.
#[tokio::test]
async fn stats_count_what_is_stored() {
    let fixture = Fixture::new(
        &["a/1", "a/2", "a/3", "a/d/x", "c/1", "c/2"],
        2,
        Break::None,
    );
    check!(
        fixture.cache.stats()
            == CacheStats {
                pass_through: None,
                open: 0,
                stopped: 0,
                exhausted: 0,
                heads: 0,
                pages: 0,
                objects: 0,
                prefixes: 0,
                stored_bytes: 0,
                oldest: None,
                newest: None,
            }
    );

    fixture.clock.set(1);
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::List("a/", Some("/"))).await;
    fixture.clock.set(2);
    let (source, _) = fixture.source();
    let mut pages = source.list_pages("a/", None);
    assert!(matches!(pages.next().await, Some(Ok(_))));
    drop(pages);
    fixture.clock.set(3);
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::Head("b")).await;
    fixture.clock.set(4);
    let (source, _) = fixture.source();
    let _ = ask(&source, &Ask::First("c/", 1)).await;

    check!(
        fixture.cache.stats()
            == CacheStats {
                pass_through: None,
                open: 1,
                stopped: 1,
                exhausted: 1,
                heads: 1,
                pages: 4,
                objects: 6,
                prefixes: 1,
                // Seven entries; their keys hold 22 bytes (`a/1`..`a/3` and
                // `a/d/` delimited, `a/1` and `a/2` recursive, `c/1`), and the
                // fake's objects own no other string. The head of `b` found
                // nothing.
                stored_bytes: 7 * std::mem::size_of::<crate::cache::Entry>()
                    + 22
                    + std::mem::size_of::<Option<crate::object::S3Object>>(),
                oldest: Some(at(1)),
                newest: Some(at(4)),
            }
    );
}
