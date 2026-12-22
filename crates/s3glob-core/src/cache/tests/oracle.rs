//! `prop_cached_source_matches_direct`, the seam oracle: random sequences
//! of `ListingSource` calls against a `CachedSource` and a `Direct` over
//! the same keys, compared page for page.
//!
//! - Listings may be dropped after a random number of pages, and two may
//!   be interleaved over the same or different keys.
//! - Faults are injected into the cached side's fake only. A cached call
//!   that fails must have fired one, and the pages before its error must
//!   be a prefix of the direct side's pages. One that doesn't fail must
//!   equal the direct side exactly.
//! - A Hit makes no inner request, and a Resume's first inner request
//!   carries a position.
//! - Ages: the clock moves once per step, and the test logs when each
//!   inner request was sent. A Miss that read a page reports this step's
//!   time. A Hit or Resume reports an earlier step's time, at which a
//!   record that can answer it was listed: a listing of a prefix of the
//!   question's subject, or a head of its key. Exactly which page is the
//!   oldest an answer reads is pinned by the named age tests beside the
//!   hit tests.
//!
//! The keys never change, so a correct cache always agrees with the
//! direct side; reporting data as fresher than it is after a change is
//! the session oracle's to catch.

use proptest::prelude::*;

use super::*;
use crate::listing::Position;
use crate::listing::fake::FakeRequest;
use crate::session::CoverageEntry;

#[derive(Debug, Clone)]
enum Op {
    List {
        prefix: usize,
        delimited: bool,
        /// Drop the listing after this many pages.
        take: Option<usize>,
    },
    /// The last `List`'s listing again, so that a dropped one resumes.
    Again {
        take: Option<usize>,
    },
    Interleave {
        a: usize,
        b: usize,
        delimited: bool,
        take: Option<usize>,
    },
    First {
        prefix: usize,
        max_keys: i32,
    },
    Any {
        prefix: usize,
    },
    Head {
        key: usize,
    },
    Fault {
        prefix: usize,
        delimited: bool,
        max_keys: Option<i32>,
        start_after: bool,
        page: usize,
    },
    HeadFault {
        key: usize,
    },
    /// A fault on a page of the last `List`'s listing, which an `Again`
    /// then meets: after a token fails, the record resumes by key.
    FaultLast {
        page: usize,
    },
}

#[derive(Debug, Clone)]
struct Case {
    keys: Vec<String>,
    page_size: usize,
    ops: Vec<Op>,
}

fn key_strategy() -> impl Strategy<Value = String> {
    let segment = prop::sample::select(vec!["a", "b", "ab", ""]);
    prop::collection::vec(segment, 1..=4)
        .prop_map(|segments| segments.join("/"))
        .prop_filter("a key is not empty", |k| !k.is_empty())
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let take = prop::sample::select(vec![
        None,
        None,
        Some(0),
        Some(1),
        Some(1),
        Some(2),
        Some(3),
    ]);
    prop_oneof![
        4 => (any::<usize>(), any::<bool>(), take.clone())
            .prop_map(|(prefix, delimited, take)| Op::List { prefix, delimited, take }),
        6 => take.clone().prop_map(|take| Op::Again { take }),
        1 => (any::<usize>(), any::<usize>(), any::<bool>(), take)
            .prop_map(|(a, b, delimited, take)| Op::Interleave { a, b, delimited, take }),
        2 => (any::<usize>(), prop::sample::select(vec![1, 2, 3, 1000]))
            .prop_map(|(prefix, max_keys)| Op::First { prefix, max_keys }),
        2 => any::<usize>().prop_map(|prefix| Op::Any { prefix }),
        2 => any::<usize>().prop_map(|key| Op::Head { key }),
        2 => (
            any::<usize>(),
            any::<bool>(),
            prop::sample::select(vec![None, None, None, Some(1), Some(1000)]),
            prop::bool::weighted(0.25),
            0usize..3,
        )
            .prop_map(|(prefix, delimited, max_keys, start_after, page)| Op::Fault {
                prefix,
                delimited,
                max_keys,
                start_after,
                page,
            }),
        1 => any::<usize>().prop_map(|key| Op::HeadFault { key }),
        3 => prop::sample::select(vec![1, 1, 2]).prop_map(|page| Op::FaultLast { page }),
    ]
}

fn case_strategy() -> impl Strategy<Value = Case> {
    (
        prop::collection::btree_set(key_strategy(), 1..=12),
        1usize..=2,
        prop::collection::vec(op_strategy(), 1..=12),
    )
        .prop_map(|(keys, page_size, ops)| Case {
            keys: keys.into_iter().collect(),
            page_size,
            ops,
        })
}

/// The prefixes questions ask about: few, so that questions repeat and
/// resume, some ending inside a segment, one matching nothing.
const PREFIXES: &[&str] = &["", "a", "a/", "a/b", "ab", "b/", "c"];

type Pages = Vec<(Vec<S3Object>, Vec<String>, bool)>;

/// A listing's pages until it ends, fails or `take` pages have been read.
async fn collect<P: PageStream>(pages: &mut P, take: Option<usize>) -> (Pages, bool) {
    let mut got = Vec::new();
    while take.is_none_or(|t| got.len() < t) {
        match pages.next().await {
            None => break,
            Some(Ok(page)) => got.push((page.objects, page.common_prefixes, pages.has_more())),
            Some(Err(_)) => return (got, true),
        }
    }
    (got, false)
}

/// The cached side's pages agree with the direct side's: exactly, or, if
/// the cached side failed on a fault that fired, as a prefix.
fn check_pages(cached: &(Pages, bool), direct: &(Pages, bool), fired: bool) -> Result<(), String> {
    let (cached_pages, cached_failed) = cached;
    let (direct_pages, direct_failed) = direct;
    if *direct_failed {
        return Err("the direct side failed with no fault injected".to_owned());
    }
    if *cached_failed {
        if !fired {
            return Err("the cached side failed, but no fault fired".to_owned());
        }
        if !direct_pages.starts_with(cached_pages) {
            return Err(format!(
                "before its error the cached side listed {cached_pages:?}, not a prefix of {direct_pages:?}"
            ));
        }
        return Ok(());
    }
    if cached_pages != direct_pages {
        return Err(format!(
            "cached {cached_pages:?}\n  direct {direct_pages:?}"
        ));
    }
    Ok(())
}

/// How often a run reached the behaviours the oracle exists to check.
#[derive(Debug, Default)]
struct Population {
    hits: usize,
    resumes: usize,
    start_after_resumes: usize,
    faults_fired: usize,
}

async fn run_case(case: &Case, brk: Break) -> Result<Population, String> {
    let mut population = Population::default();
    let keys: Vec<&str> = case.keys.iter().map(String::as_str).collect();
    let fixture = Fixture::new(&keys, case.page_size, brk);
    let direct = Direct::new(FakeKeyspace::new(case.keys.iter().cloned(), case.page_size));
    let prefix = |i: usize| PREFIXES[i % PREFIXES.len()];
    let key = |i: usize| case.keys[i % case.keys.len()].as_str();
    let delimiter = |d: bool| d.then_some("/");
    let mut last_list = (0, false);
    // Every inner request, with the step time it was sent at.
    let mut sent_at: Vec<(FakeRequest, ListedAt)> = Vec::new();

    for (step, op) in case.ops.iter().enumerate() {
        fixture.clock.advance();
        let fail = |why: String| Err(format!("step {step} ({op:?}): {why}"));
        let pending = fixture.fake.pending_faults();
        let before = fixture.fake.requests().len();
        let (source, report) = fixture.source();
        let outcome = match op {
            Op::Fault {
                prefix: p,
                delimited,
                max_keys,
                start_after,
                page,
            } => {
                let inject = if *start_after {
                    FakeKeyspace::fail_start_after
                } else {
                    FakeKeyspace::fail_page
                };
                inject(
                    &fixture.fake,
                    prefix(*p),
                    delimiter(*delimited),
                    *max_keys,
                    *page,
                );
                continue;
            }
            Op::HeadFault { key: k } => {
                fixture.fake.fail_head(key(*k));
                continue;
            }
            Op::FaultLast { page } => {
                let (p, d) = (prefix(last_list.0), delimiter(last_list.1));
                fixture.fake.fail_page(p, d, None, *page);
                continue;
            }
            Op::List { .. } | Op::Again { .. } => {
                let take = match op {
                    Op::List {
                        prefix: p,
                        delimited,
                        take,
                    } => {
                        last_list = (*p, *delimited);
                        take
                    }
                    Op::Again { take } => take,
                    _ => unreachable!("matched above"),
                };
                let (p, d) = (prefix(last_list.0), delimiter(last_list.1));
                let cached = collect(&mut source.list_pages(p, d), *take).await;
                let expected = collect(&mut direct.list_pages(p, d), *take).await;
                let fired = fixture.fake.pending_faults() < pending;
                check_pages(&cached, &expected, fired)
            }
            Op::Interleave {
                a,
                b,
                delimited,
                take,
            } => {
                let d = delimiter(*delimited);
                let (pa, pb) = (prefix(*a), prefix(*b));
                let (other, _) = fixture.source();
                let mut ca = source.list_pages(pa, d);
                let mut cb = other.list_pages(pb, d);
                let mut da = direct.list_pages(pa, d);
                let mut db = direct.list_pages(pb, d);
                let mut got = [(Vec::new(), false), (Vec::new(), false)];
                let mut want = [(Vec::new(), false), (Vec::new(), false)];
                // Alternate one page at a time until both have ended.
                let mut live = [true, true];
                while live.iter().any(|l| *l) {
                    for side in 0..2 {
                        if !live[side] || take.is_some_and(|t| got[side].0.len() >= t) {
                            live[side] = false;
                            continue;
                        }
                        let (c, d) = if side == 0 {
                            (&mut ca, &mut da)
                        } else {
                            (&mut cb, &mut db)
                        };
                        let (cp, cf) = collect(c, Some(1)).await;
                        let (dp, df) = collect(d, Some(1)).await;
                        got[side].1 |= cf;
                        want[side].1 |= df;
                        if cp.is_empty() || cf {
                            live[side] = false;
                        }
                        got[side].0.extend(cp);
                        want[side].0.extend(dp);
                    }
                }
                let fired = fixture.fake.pending_faults() < pending;
                check_pages(&got[0], &want[0], fired)
                    .and_then(|()| check_pages(&got[1], &want[1], fired))
            }
            Op::First {
                prefix: p,
                max_keys,
            } => {
                let question = Ask::First(leak(prefix(*p)), *max_keys);
                compare(&source, &direct, &question, &fixture.fake, pending).await
            }
            Op::Any { prefix: p } => {
                let question = Ask::Any(leak(prefix(*p)));
                compare(&source, &direct, &question, &fixture.fake, pending).await
            }
            Op::Head { key: k } => {
                let question = Ask::Head(leak(key(*k)));
                compare(&source, &direct, &question, &fixture.fake, pending).await
            }
        };
        if let Err(why) = outcome {
            return fail(why);
        }
        if fixture.fake.pending_faults() < pending {
            population.faults_fired += 1;
        }
        let now = fixture.clock.now();
        let requests = fixture.fake.requests().split_off(before);
        let earlier = sent_at.len();
        sent_at.extend(requests.iter().map(|r| (r.clone(), now)));
        // Inner requests, for one query's single question (an interleave
        // mixes two queries' requests).
        if matches!(op, Op::Interleave { .. }) {
            continue;
        }
        let entries = report.entries();
        let [entry] = entries.as_slice() else {
            return fail(format!("one question made entries {entries:?}"));
        };
        let fired = fixture.fake.pending_faults() < pending;
        if let Err(why) = check_age(entry, now, &requests, fired, &sent_at[..earlier]) {
            return fail(why);
        }
        match entry.mode {
            ServeMode::Hit if !requests.is_empty() => {
                return fail(format!("a Hit made inner requests {requests:?}"));
            }
            ServeMode::Resume => {
                population.resumes += 1;
                let first = requests.first();
                if matches!(
                    first,
                    Some(FakeRequest::List(PageRequest {
                        position: Some(Position::StartAfter(_)),
                        ..
                    }))
                ) {
                    population.start_after_resumes += 1;
                }
                let positioned = matches!(
                    first,
                    Some(FakeRequest::List(PageRequest {
                        position: Some(Position::Token(_) | Position::StartAfter(_)),
                        ..
                    }))
                );
                // A Resume dropped before its replay ended sends nothing.
                if !positioned && !requests.is_empty() {
                    return fail(format!(
                        "a Resume's first request {first:?} has no position"
                    ));
                }
            }
            ServeMode::Hit => population.hits += 1,
            ServeMode::Miss => {}
        }
    }
    Ok(population)
}

/// The entry's `listed_at` against the step time and the request log.
fn check_age(
    entry: &CoverageEntry,
    now: ListedAt,
    requests: &[FakeRequest],
    fired: bool,
    earlier: &[(FakeRequest, ListedAt)],
) -> Result<(), String> {
    let listed_at = entry.listed_at;
    match entry.mode {
        ServeMode::Miss => {
            if listed_at.is_some_and(|t| t != now) {
                return Err(format!("a Miss at {now:?} reported {listed_at:?}"));
            }
            if listed_at.is_none() && !requests.is_empty() && !fired {
                return Err("a Miss that read a page reported no age".to_owned());
            }
            Ok(())
        }
        ServeMode::Hit | ServeMode::Resume => {
            let Some(t) = listed_at else {
                return Err(format!("a {:?} reported no age", entry.mode));
            };
            let subject = entry.question.subject();
            let could_answer = |request: &FakeRequest| match request {
                FakeRequest::List(r) => subject.starts_with(r.prefix.as_str()),
                FakeRequest::Head(key) => {
                    matches!(&entry.question, Question::Head { key: k } if k == key)
                }
            };
            let listed_then = earlier
                .iter()
                .any(|(request, at)| *at == t && could_answer(request));
            if !now.is_after(t) || !listed_then {
                return Err(format!(
                    "a {:?} at {now:?} reported {t:?}, when nothing that answers it was listed",
                    entry.mode
                ));
            }
            Ok(())
        }
    }
}

/// The question's strings for the duration of the test.
fn leak(s: &str) -> &'static str {
    Box::leak(s.to_owned().into_boxed_str())
}

/// A single-request call agrees with the direct side, or fails on a fault
/// it fired (`pending` is the count of unfired faults before it).
async fn compare(
    source: &CachedSource<FakeKeyspace>,
    direct: &Direct<FakeKeyspace>,
    question: &Ask,
    fake: &FakeKeyspace,
    pending: usize,
) -> Result<(), String> {
    let got = ask(source, question).await;
    let fired = fake.pending_faults() < pending;
    let want = ask(direct, question).await;
    if want == Got::Failed {
        return Err("the direct side failed with no fault injected".to_owned());
    }
    match (got == want, got == Got::Failed) {
        (true, _) => Ok(()),
        (false, true) if fired => Ok(()),
        (false, true) => Err("the cached side failed, but no fault fired".to_owned()),
        (false, false) => Err(format!("cached {got:?}\n  direct {want:?}")),
    }
}

fn run_async<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

proptest! {
    #![proptest_config(crate::proptest_support::config(256))]

    #[test]
    fn prop_cached_source_matches_direct(case in case_strategy()) {
        run_async(run_case(&case, Break::None)).map_err(TestCaseError::fail)?;
    }
}

/// The oracle's populations are not empty: over a fixed seed, its cases
/// reach Hits, Resumes (some by `StartAfter`, after row 16) and fired
/// faults.
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: a test diagnostic print"
)]
#[test]
fn cached_source_oracle_populations() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{RngAlgorithm, TestRng, TestRunner};
    let mut runner = TestRunner::new_with_rng(
        crate::proptest_support::config(1),
        TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]),
    );
    let mut total = Population::default();
    for _ in 0..2000 {
        let case = case_strategy().new_tree(&mut runner).unwrap().current();
        let p = run_async(run_case(&case, Break::None)).unwrap();
        total.hits += p.hits;
        total.resumes += p.resumes;
        total.start_after_resumes += p.start_after_resumes;
        total.faults_fired += p.faults_fired;
    }
    assert!(total.hits > 0, "{total:?}");
    assert!(total.resumes > 0, "{total:?}");
    assert!(total.start_after_resumes > 0, "{total:?}");
    assert!(total.faults_fired > 0, "{total:?}");
    println!("{total:?}");
}
