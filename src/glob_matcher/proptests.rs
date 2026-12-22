//! Property tests for the prefix-enumeration matcher.
//!
//! Both properties run the real `S3Engine` over a `FakeKeyspace` with a
//! small page size. The fake follows S3's documented listing behaviour,
//! folder-marker keys (`a/`) included, and is checked against an
//! S3-compatible reference in the integration suite.
//!
//! The find-prefixes property: for any pattern P and bucket B, every entity
//! in `keys ∪ logical_prefixes(keys)` that the matcher's compiled regex says
//! matches must appear in `find_prefixes`' output. Its comparison
//! normalizes trailing delimiters (`"b"` ≡ `"b/"`) and strips the empty
//! string: `find_prefixes` returns loose internal candidates that
//! `get_exact` resolves later. It asserts no false negatives only;
//! `full_pipeline_equals_oracle` asserts equality.
//!
//! The oracle's universe is `keys ∪ logical_prefixes(keys)`: every
//! delimiter-suffixed proper prefix of a bucket key is a first-class S3
//! entity that the matcher legitimately surfaces.
//!
//! `full_pipeline_equals_oracle` also injects a small discovery limit in
//! about half its cases (ARCHITECTURE.md § *Discovery limits*): a run that
//! reports the limit must give a repeat-free sub-multiset of the run under
//! the default limit, and a run that doesn't must equal it exactly.
//! `prefix_limit_populations` checks that both kinds of run, and runs that
//! reach the `**` expansion cap, actually occur.
//!
//! Limitation: **the oracle uses the matcher's own compiled regex** (via
//! `matches_key`). A bug in the regex builder that's symmetric on both
//! sides won't be caught here. `prop_renaming_the_delimiter_changes_nothing`,
//! `prop_a_negated_class_matches_what_it_does_not_hold` and the
//! example-based unit tests guard the regex builder.
//!
//! Failure regressions are persisted to
//! `proptest-regressions/glob_matcher/proptests.txt` when a property
//! fails. Commit any new file produced by a failing run so the seed is
//! replayed.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use proptest::strategy::ValueTree as _;
use proptest::test_runner::TestRunner;

use super::{CoverCounts, ListingError, S3Engine, S3GlobMatcher};
use crate::listing::Direct;
use crate::listing::fake::FakeKeyspace;
use crate::messaging;

const ALPHA: &[char] = &['a', 'b', 'c', 'd'];

/// A single rendered chunk of a glob pattern. Generating tokens (rather than
/// raw bytes) means every produced pattern is parseable.
#[derive(Debug, Clone)]
enum Tok {
    Literal(String),
    Star,
    Question,
    Class(Vec<char>),
    NegClass(Vec<char>),
    Brace(Vec<String>),
    Recursive,
    Delim(char),
}

impl Tok {
    fn render(&self) -> String {
        match self {
            Tok::Literal(s) => s.clone(),
            Tok::Star => "*".to_string(),
            Tok::Question => "?".to_string(),
            Tok::Class(cs) => format!("[{}]", cs.iter().collect::<String>()),
            Tok::NegClass(cs) => format!("[!{}]", cs.iter().collect::<String>()),
            Tok::Brace(alts) => format!("{{{}}}", alts.join(",")),
            Tok::Recursive => "**".to_string(),
            Tok::Delim(c) => c.to_string(),
        }
    }
}

fn alpha_char_strategy() -> impl Strategy<Value = char> {
    prop::sample::select(ALPHA.to_vec())
}

fn literal_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(alpha_char_strategy(), 1..=3)
        .prop_map(|cs| cs.into_iter().collect::<String>())
}

fn class_chars_strategy() -> impl Strategy<Value = Vec<char>> {
    prop::collection::vec(alpha_char_strategy(), 1..=3).prop_map(|mut v| {
        v.sort();
        v.dedup();
        v
    })
}

/// One brace alternative: mostly a literal, sometimes empty or holding the
/// delimiter (`""`, `/x`, `x/y`, `x/`).
fn brace_alt_strategy(delim: char) -> impl Strategy<Value = String> {
    prop_oneof![
        4 => literal_strategy(),
        1 => Just(String::new()),
        1 => literal_strategy().prop_map(move |l| format!("{delim}{l}")),
        1 => (literal_strategy(), literal_strategy())
            .prop_map(move |(a, b)| format!("{a}{delim}{b}")),
        1 => literal_strategy().prop_map(move |l| format!("{l}{delim}")),
    ]
}

fn brace_alts_strategy(delim: char) -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(brace_alt_strategy(delim), 2..=3)
}

/// Delimiters no part of a pattern or a regex treats specially. The
/// committed seeds replay this strategy; [`SPECIAL`] has the others.
fn delimiter_strategy() -> impl Strategy<Value = char> {
    prop::sample::select(vec!['/', ':'])
}

fn tok_strategy(delim: char) -> impl Strategy<Value = Tok> {
    prop_oneof![
        4 => literal_strategy().prop_map(Tok::Literal),
        2 => Just(Tok::Star),
        1 => Just(Tok::Question),
        2 => class_chars_strategy().prop_map(Tok::Class),
        1 => class_chars_strategy().prop_map(Tok::NegClass),
        2 => brace_alts_strategy(delim).prop_map(Tok::Brace),
        1 => Just(Tok::Recursive),
        3 => Just(Tok::Delim(delim)),
    ]
}

fn pattern_strategy(delim: char) -> impl Strategy<Value = String> {
    prop::collection::vec(tok_strategy(delim), 1..=6)
        .prop_map(|toks| render(&toks))
        .prop_filter("non-empty pattern", |s| !s.is_empty())
}

fn render(toks: &[Tok]) -> String {
    toks.iter().map(Tok::render).collect::<String>()
}

/// An [`overlap_then_scan_strategy`] pattern, and a bucket with keys in
/// the level of its longer alternative, which random keys rarely land in.
fn overlap_pattern_and_bucket_strategy(
    delim: char,
) -> impl Strategy<Value = (String, Vec<String>)> {
    (
        overlap_then_scan_strategy(delim),
        bucket_strategy(delim),
        prop::collection::vec(
            (literal_strategy(), any::<bool>()).prop_map(move |(l, deeper)| {
                if deeper { format!("{delim}{l}") } else { l }
            }),
            1..=3,
        ),
    )
        .prop_map(|((toks, longer), mut bucket, suffixes)| {
            bucket.extend(suffixes.into_iter().map(|s| format!("{longer}{s}")));
            bucket.sort();
            bucket.dedup();
            (render(&toks), bucket)
        })
}

/// A pair of alternatives where one extends the other past a delimiter,
/// a `*` that lists both, then a part and an `Any` or `**` that can list a
/// shorter prefix in the level of one the `*` listed: `{c,cc/c}*/**`,
/// `{c,c/d}*[!x]*`. Random tokens rarely line these up.
///
/// Returns the tokens and the longer alternative.
fn overlap_then_scan_strategy(delim: char) -> impl Strategy<Value = (Vec<Tok>, String)> {
    let middle = prop_oneof![Just(String::new()), literal_strategy()];
    let pair = (literal_strategy(), middle, literal_strategy())
        .prop_map(move |(a, m, b)| (a.clone(), format!("{a}{m}{delim}{b}")));
    let between = prop_oneof![
        Just(Tok::Delim(delim)),
        Just(Tok::Question),
        class_chars_strategy().prop_map(Tok::NegClass),
    ];
    let scan = prop_oneof![Just(Tok::Star), Just(Tok::Recursive)];
    (
        pair,
        between,
        scan,
        prop::collection::vec(tok_strategy(delim), 0..=2),
    )
        .prop_map(|((shorter, longer), between, scan, tail)| {
            let mut toks = vec![
                Tok::Brace(vec![shorter, longer.clone()]),
                Tok::Star,
                between,
                scan,
            ];
            toks.extend(tail);
            (toks, longer)
        })
}

/// A key of one to four segments; about a quarter are folder markers,
/// ending in the delimiter. A segment is sometimes empty, so a key can
/// hold two delimiters in a row or start with one: the empty components
/// a whole-component `*` must not match (ARCHITECTURE.md § *Glob
/// semantics*).
fn key_strategy(delim: char) -> impl Strategy<Value = String> {
    let segment = prop_oneof![
        6 => prop::collection::vec(alpha_char_strategy(), 1..=3)
            .prop_map(|cs| cs.into_iter().collect::<String>()),
        1 => Just(String::new()),
    ];
    (prop::collection::vec(segment, 1..=4), 0..4)
        .prop_map(move |(segs, marker)| {
            let key = segs.join(&delim.to_string());
            if marker == 0 {
                format!("{key}{delim}")
            } else {
                key
            }
        })
        .prop_filter("an S3 key is not empty", |key| !key.is_empty())
}

fn bucket_strategy(delim: char) -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(key_strategy(delim), 1..=20).prop_map(|mut keys| {
        keys.sort();
        keys.dedup();
        keys
    })
}

/// The discovery limit a case runs under, besides the default.
#[derive(Debug, Clone, Copy)]
enum LimitCase {
    /// The default limit only.
    Default,
    /// Also a small limit. With `reach_cap`, the `**` expansion runs (high
    /// `min_prefixes`, one-key probes), so it can reach the limit.
    Small {
        limit: NonZeroUsize,
        reach_cap: bool,
    },
}

/// About half the cases get a small limit; half of those try to reach the
/// `**` cap, enough for `prefix_limit_populations`' cap guard.
fn limit_case_strategy() -> impl Strategy<Value = LimitCase> {
    let limit = (1usize..=8).prop_map(|n| NonZeroUsize::new(n).unwrap());
    // The cap fires once an expansion round finds more than the limit, so
    // the cap cases use the smallest limits.
    let cap_limit = (1usize..=2).prop_map(|n| NonZeroUsize::new(n).unwrap());
    prop_oneof![
        4 => Just(LimitCase::Default),
        2 => cap_limit.prop_map(|limit| LimitCase::Small { limit, reach_cap: true }),
        2 => limit.prop_map(|limit| LimitCase::Small { limit, reach_cap: false }),
    ]
}

#[derive(Debug, Clone)]
struct Case {
    delim: char,
    /// Whether `?` and `[!...]` may match the delimiter (the CLI default).
    cross_delim: bool,
    pattern: String,
    bucket: Vec<String>,
    page_size: usize,
    limit: LimitCase,
}

/// A case over independent patterns and buckets. The seeds in
/// `proptest-regressions/glob_matcher/proptests.txt` replay this exact
/// strategy, so a new shape goes in its own strategy (as
/// [`overlap_case_strategy`] does), leaving this one unchanged.
fn case_strategy() -> impl Strategy<Value = Case> {
    delimiter_strategy().prop_flat_map(|delim| {
        (
            pattern_strategy(delim),
            bucket_strategy(delim),
            1usize..=4,
            limit_case_strategy(),
            any::<bool>(),
        )
            .prop_map(
                move |(pattern, bucket, page_size, limit, cross_delim)| Case {
                    delim,
                    cross_delim,
                    pattern,
                    bucket,
                    page_size,
                    limit,
                },
            )
    })
}

/// A case over [`overlap_pattern_and_bucket_strategy`].
fn overlap_case_strategy() -> impl Strategy<Value = Case> {
    delimiter_strategy().prop_flat_map(|delim| {
        (
            overlap_pattern_and_bucket_strategy(delim),
            1usize..=4,
            limit_case_strategy(),
            any::<bool>(),
        )
            .prop_map(
                move |((pattern, bucket), page_size, limit, cross_delim)| Case {
                    delim,
                    cross_delim,
                    pattern,
                    bucket,
                    page_size,
                    limit,
                },
            )
    })
}

/// Every character special to the glob parser or to the regex crate.
const SPECIAL: &[char] = &[
    '*', '?', '[', '{', ']', '}', ',', '!', '-', '.', '|', '^', '\\', '$', '(', '+', '&', '~', '#',
];

/// A piece of a pattern whose text depends on the delimiter it is written
/// for. A [`Tok`] here holds the delimiter as `/`, and only in a brace.
#[derive(Debug, Clone)]
enum DelimTok {
    Plain(Tok),
    /// The delimiter, in brackets only if it needs them.
    Bare,
    /// The delimiter in brackets, where `!` alone can't be.
    Bracketed,
    /// A class of the delimiter and another character.
    ClassWith(char),
    NegClassWith(char),
}

impl DelimTok {
    /// The text for delimiter `d`. An alternative can't hold a `,` or `}`,
    /// so with one of those as the delimiter a brace that would is `None`.
    fn render(&self, d: char) -> Option<String> {
        Some(match self {
            Self::Plain(Tok::Brace(alts)) => {
                if matches!(d, ',' | '}') && alts.iter().any(|a| a.contains('/')) {
                    return None;
                }
                let alts = alts.iter().map(|a| rename(a, d)).collect();
                Tok::Brace(alts).render()
            }
            Self::Plain(tok) => tok.render(),
            Self::Bare => super::escape_literal(&d.to_string()),
            Self::Bracketed if d == '!' => d.to_string(),
            Self::Bracketed => format!("[{d}]"),
            // A `!` in first place would negate the class.
            Self::ClassWith(c) if d == '!' => format!("[{c}{d}]"),
            Self::ClassWith(c) => format!("[{d}{c}]"),
            Self::NegClassWith(c) => format!("[!{d}{c}]"),
        })
    }
}

fn delim_tok_strategy() -> impl Strategy<Value = DelimTok> {
    prop_oneof![
        6 => tok_strategy('/')
            .prop_filter("the delimiter has its own tokens", |t| !matches!(t, Tok::Delim(_)))
            .prop_map(DelimTok::Plain),
        2 => Just(DelimTok::Bare),
        2 => Just(DelimTok::Bracketed),
        1 => alpha_char_strategy().prop_map(DelimTok::ClassWith),
        1 => alpha_char_strategy().prop_map(DelimTok::NegClassWith),
    ]
}

/// `text` with `d` for the delimiter `/`.
fn rename(text: &str, d: char) -> String {
    text.replace('/', &d.to_string())
}

/// One case written twice: with the delimiter `/`, and with one of
/// [`SPECIAL`].
fn renamed_cases_strategy() -> impl Strategy<Value = (Case, Case)> {
    (
        prop::collection::vec(delim_tok_strategy(), 1..=6),
        bucket_strategy('/'),
        1usize..=4,
        any::<bool>(),
        prop::sample::select(SPECIAL),
    )
        .prop_filter_map(
            "an alternative can't hold this delimiter",
            |(toks, bucket, page_size, cross_delim, special)| {
                let case = |delim: char| {
                    Some(Case {
                        delim,
                        cross_delim,
                        pattern: toks
                            .iter()
                            .map(|t| t.render(delim))
                            .collect::<Option<_>>()?,
                        bucket: bucket.iter().map(|k| rename(k, delim)).collect(),
                        page_size,
                        limit: LimitCase::Default,
                    })
                };
                Some((case('/')?, case(special)?))
            },
        )
}

fn run_async<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fut)
}

/// Bucket keys plus every delimiter-suffixed proper prefix of each key — the
/// set of S3 entities the matcher could legitimately return.
fn logical_universe(bucket: &[String], delimiter: char) -> BTreeSet<String> {
    let mut universe = BTreeSet::new();
    for key in bucket {
        universe.insert(key.clone());
        for (idx, ch) in key.char_indices() {
            if ch == delimiter {
                universe.insert(key[..idx + ch.len_utf8()].to_string());
            }
        }
    }
    universe
}

/// The untriaged allowlist: a disagreement between the pipeline and the
/// regex oracle that is a known, filed loss, named by the task that owns
/// it. Shrink-only: when a task lands, delete its arm, and
/// [`untriaged_losses_stay_parked`] fails until you do.
///
/// Both shapes are empty *edge* components. A key with an empty middle
/// component (`a//b`) is never excused: that is the shape the `*` rule
/// (ARCHITECTURE.md § *Glob semantics*) is about, and every property
/// asserts it here.
fn untriaged_loss(entity: &str, delimiter: char, cross_delim: bool) -> Option<&'static str> {
    if has_empty_middle_component(entity, delimiter) {
        return None;
    }
    let doubled = format!("{delimiter}{delimiter}");
    if cross_delim && entity.ends_with(&doubled) {
        // A `?` or `[!x]` that takes a delimiter matches `p/`; the key
        // `p//` matches too, through the trailing `delimiter?`, and nothing
        // lists beneath `p/` to find it. `p` may itself end in delimiters.
        return Some("034");
    }
    if entity.starts_with(delimiter) {
        // An empty candidate (`{x,}` at part 0) is skipped by `get_exact`,
        // so its directory form `/` is never checked.
        return Some("035");
    }
    None
}

/// True if `entity` has an empty component with a non-empty one after it:
/// two delimiters in a row that are not in the run that ends the entity.
fn has_empty_middle_component(entity: &str, delimiter: char) -> bool {
    let doubled = format!("{delimiter}{delimiter}");
    entity.trim_end_matches(delimiter).contains(&doubled)
}

/// The share of cases that may need the untriaged allowlist: a few, plus
/// one in fifty. Measured at about 5 per 1000 cases for the
/// `check_case` properties and none for `find_prefixes` at
/// `PROPTEST_CASES=1000`; a rise well past that means a new loss is
/// hiding behind an old arm.
const UNTRIAGED_SLACK: usize = 5;
const UNTRIAGED_ONE_IN: usize = 50;

/// How often one property excused a disagreement, across the cases this
/// process has run.
struct Untriaged {
    runs: AtomicUsize,
    excused_runs: AtomicUsize,
}

impl Untriaged {
    const fn new() -> Self {
        Untriaged {
            runs: AtomicUsize::new(0),
            excused_runs: AtomicUsize::new(0),
        }
    }
}

static CHECK_CASE_UNTRIAGED: Untriaged = Untriaged::new();
static FIND_PREFIXES_UNTRIAGED: Untriaged = Untriaged::new();

/// The allowlist's guards, run by every property for every case: no
/// entity with an empty middle component is ever excused, and the cases
/// with an excused disagreement stay a small share of those run.
fn guard_untriaged(
    universe: &BTreeSet<String>,
    delimiter: char,
    cross_delim: bool,
    excused: usize,
    counts: &Untriaged,
) -> Result<(), TestCaseError> {
    for entity in universe {
        if has_empty_middle_component(entity, delimiter) {
            prop_assert!(
                untriaged_loss(entity, delimiter, cross_delim).is_none(),
                "the untriaged allowlist excuses {entity:?}, which has an empty middle component"
            );
        }
    }
    let cases = counts.runs.fetch_add(1, Ordering::Relaxed) + 1;
    let excused_cases = counts
        .excused_runs
        .fetch_add(usize::from(excused > 0), Ordering::Relaxed)
        + usize::from(excused > 0);
    prop_assert!(
        excused_cases <= UNTRIAGED_SLACK + cases / UNTRIAGED_ONE_IN,
        "{excused_cases} of {cases} cases needed the untriaged allowlist"
    );
    Ok(())
}

/// Strip a single trailing delimiter so `"b"` and `"b/"` compare equal.
fn normalize(s: &str, delimiter: char) -> &str {
    s.strip_suffix(delimiter).unwrap_or(s)
}

fn engine(case: &Case) -> S3Engine<Direct<FakeKeyspace>> {
    S3Engine::new(Direct::new(FakeKeyspace::new(
        case.bucket.iter().cloned(),
        case.page_size,
    )))
}

/// The case's matcher, under `limit` if given, in the case's
/// `cross_delim` mode.
fn matcher(case: &Case, limit: Option<NonZeroUsize>) -> Result<S3GlobMatcher, TestCaseError> {
    // The Tok generator always renders a parseable string; a parse failure
    // is a renderer regression.
    let mut matcher = S3GlobMatcher::parse(
        case.pattern.clone(),
        &case.delim.to_string(),
        case.cross_delim,
    )
    .map_err(|e| TestCaseError::fail(format!("parse failed: {e}")))?;
    match case.limit {
        LimitCase::Small {
            reach_cap: true, ..
        } => {
            matcher.set_min_prefixes(100);
            matcher.set_probe_max_keys(1);
        }
        LimitCase::Small {
            reach_cap: false, ..
        }
        | LimitCase::Default => matcher.set_min_prefixes(0),
    }
    if let Some(limit) = limit {
        matcher.set_max_prefixes(limit);
    }
    Ok(matcher)
}

type Multiset = BTreeMap<(String, String), usize>;

/// One run's output as a multiset of (kind, key), and its errors.
struct Run {
    entries: Multiset,
    requests_failed: usize,
    limits: Vec<super::PrefixLimit>,
    max_candidate_prefixes: usize,
    covered: Arc<CoverCounts>,
}

fn run(matcher: &S3GlobMatcher, case: &Case) -> Result<Run, TestCaseError> {
    run_async(async {
        let list = matcher.get_objects_keep_going(engine(case)).await?;
        let max_candidate_prefixes = list.max_candidate_prefixes;
        let mut rx = list.rx;
        let mut out = Run {
            entries: Multiset::new(),
            requests_failed: 0,
            limits: Vec::new(),
            max_candidate_prefixes,
            covered: list.covered,
        };
        while let Some(batch) = rx.recv().await {
            match batch {
                Ok(results) => {
                    for r in results {
                        *out.entries.entry((r.kind(), r.key())).or_default() += 1;
                    }
                }
                Err(ListingError::Request(_)) => out.requests_failed += 1,
                Err(ListingError::PrefixLimit(limit)) => out.limits.push(limit),
            }
        }
        Ok::<_, anyhow::Error>(out)
    })
    .map_err(|e| TestCaseError::fail(format!("get_objects errored: {e}")))
}

fn repeats(entries: &Multiset) -> Vec<&(String, String)> {
    entries
        .iter()
        .filter(|(_, n)| **n > 1)
        .map(|(k, _)| k)
        .collect()
}

/// How a case's small-limit run ended, for `prefix_limit_populations`.
#[derive(Debug, Clone, Copy)]
enum Outcome {
    DefaultOnly,
    Small {
        reported_limit: bool,
        recursive: bool,
        /// It reported nothing, and its candidate set exceeded the limit,
        /// which only the `**` cap can do without the error.
        reached_cap: bool,
    },
}

/// End-to-end equality under the default limit, and the limit rules under
/// a small one.
///
/// The default-limit run drives `get_objects` (`find_prefixes` +
/// `get_exact` / `get_all_children`) and must equal the regex oracle,
/// emitting each (kind, key) once. The oracle mirrors `get_objects`'
/// dispatch on `is_complete()`: complete patterns emit keys and
/// directories (`keys ∪ logical_prefixes` filtered by regex), recursive
/// ones emit keys only.
fn check_case(case: &Case) -> Result<Outcome, TestCaseError> {
    let unlimited = matcher(case, None)?;
    let oracle: BTreeSet<String> = if unlimited.is_complete() {
        logical_universe(&case.bucket, case.delim)
            .into_iter()
            .filter(|s| unlimited.matches_key(s))
            .collect()
    } else {
        case.bucket
            .iter()
            .filter(|k| unlimited.matches_key(k))
            .cloned()
            .collect()
    };
    let full = run(&unlimited, case)?;
    prop_assert!(
        full.requests_failed == 0 && full.limits.is_empty(),
        "the default-limit run failed: {} requests, limits {:?}\n  case: {case:?}",
        full.requests_failed,
        full.limits,
    );
    prop_assert!(
        repeats(&full.entries).is_empty(),
        "full pipeline repeats {:?}\n  case: {case:?}",
        repeats(&full.entries),
    );
    let actual: BTreeSet<String> = full.entries.keys().map(|(_, key)| key.clone()).collect();
    let (excused, missing): (Vec<&String>, Vec<&String>) = oracle
        .difference(&actual)
        .partition(|e| untriaged_loss(e, case.delim, case.cross_delim).is_some());
    let extra: Vec<&String> = actual.difference(&oracle).collect();
    guard_untriaged(
        &logical_universe(&case.bucket, case.delim),
        case.delim,
        case.cross_delim,
        excused.len(),
        &CHECK_CASE_UNTRIAGED,
    )?;
    prop_assert!(
        missing.is_empty() && extra.is_empty(),
        "full pipeline output disagrees with oracle\n  case: {case:?}\n  missing: {missing:?}\n  extra:   {extra:?}",
    );

    let LimitCase::Small { limit, .. } = case.limit else {
        return Ok(Outcome::DefaultOnly);
    };
    let small = run(&matcher(case, Some(limit))?, case)?;
    prop_assert!(
        small.requests_failed == 0 && small.limits.len() <= 1,
        "the small-limit run failed: {} requests, limits {:?}\n  case: {case:?}",
        small.requests_failed,
        small.limits,
    );
    let reported_limit = !small.limits.is_empty();
    if reported_limit {
        prop_assert!(
            repeats(&small.entries).is_empty(),
            "a run stopped at the limit repeats {:?}\n  case: {case:?}",
            repeats(&small.entries),
        );
        let invented: Vec<_> = small
            .entries
            .iter()
            .filter(|(k, n)| full.entries.get(*k).is_none_or(|m| *n > m))
            .collect();
        prop_assert!(
            invented.is_empty(),
            "a run stopped at the limit invents {invented:?}\n  case: {case:?}",
        );
    } else {
        prop_assert!(
            small.entries == full.entries,
            "a run under a small limit that reported nothing differs from the default-limit run\n  case: {case:?}\n  small: {:?}\n  full:  {:?}",
            small.entries,
            full.entries,
        );
    }
    Ok(Outcome::Small {
        reported_limit,
        recursive: !unlimited.is_complete(),
        reached_cap: !reported_limit && small.max_candidate_prefixes > limit.get(),
    })
}

proptest! {
    #![proptest_config(ProptestConfig {
        max_global_rejects: 8192,
        ..crate::proptest_support::config(256)
    })]

    /// Every entity in `keys ∪ logical_prefixes` that the regex says matches
    /// must appear in `find_prefixes`' output (no false negatives).
    ///
    /// We deliberately do *not* assert equality here. `find_prefixes` is
    /// internal and intentionally returns loose results — `simple_append`'s
    /// existence check keeps prefixes alive that may not be real S3
    /// entities (e.g. `"c"` for bucket `["ca"]`). The strict check happens
    /// later in `get_exact`, which is where the equality property does
    /// hold (see `full_pipeline_equals_oracle`).
    #[test]
    fn find_prefixes_returns_every_oracle_match(case in case_strategy()) {
        messaging::silence_for_tests();
        let matcher = matcher(&case, None)?;

        // Recursive patterns (`**`) are skipped here: `find_prefixes`
        // alone returns partial prefixes that the engine's
        // `get_all_children` is responsible for expanding. The
        // end-to-end test (`full_pipeline_equals_oracle`) covers them.
        if !matcher.is_complete() {
            return Ok(());
        }
        let delim = case.delim;

        let universe = logical_universe(&case.bucket, delim);
        let oracle: BTreeSet<String> = universe
            .iter()
            .filter(|s| matcher.matches_key(s))
            .map(|s| normalize(s, delim).to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let result = run_async(matcher.find_prefixes_keep_going(engine(&case)))
            .map_err(|e| TestCaseError::fail(format!("find_prefixes errored: {e}")))?;

        let actual: BTreeSet<String> = result
            .prefixes
            .iter()
            .cloned()
            .chain(result.objects.iter().map(|o| o.key.clone()))
            .map(|s| normalize(&s, delim).to_string())
            .filter(|s| !s.is_empty())
            .collect();

        // A missing entity is excused when some matching entity that
        // normalizes to it is an untriaged loss.
        let (excused, missing): (Vec<&String>, BTreeSet<&String>) = {
            let mut excused = Vec::new();
            let mut missing = BTreeSet::new();
            for m in oracle.difference(&actual) {
                let parked = universe.iter().any(|e| {
                    matcher.matches_key(e)
                        && normalize(e, delim) == m.as_str()
                        && untriaged_loss(e, delim, case.cross_delim).is_some()
                });
                if parked { excused.push(m) } else { missing.insert(m); }
            }
            (excused, missing)
        };
        guard_untriaged(&universe, delim, case.cross_delim, excused.len(), &FIND_PREFIXES_UNTRIAGED)?;
        prop_assert!(
            missing.is_empty(),
            "find_prefixes dropped entities the regex oracle says match\n  case:    {:?}\n  actual:  {:?}\n  oracle:  {:?}\n  missing: {:?}",
            case, actual, oracle, missing,
        );
    }

    /// See [`check_case`].
    #[test]
    fn full_pipeline_equals_oracle(case in case_strategy()) {
        messaging::silence_for_tests();
        check_case(&case)?;
    }

    /// `not_in_regex(set)` matches exactly the characters `set` lacks.
    #[test]
    fn prop_a_negated_class_matches_what_it_does_not_hold(
        set in prop::collection::vec(
            prop_oneof![prop::sample::select(SPECIAL), alpha_char_strategy()], 1..=5),
    ) {
        let re = regex::Regex::new(&format!("^{}$", super::glob::not_in_regex(set.iter().copied())))
            .map_err(|e| TestCaseError::fail(format!("{set:?}: {e}")))?;
        for c in SPECIAL.iter().chain(ALPHA) {
            prop_assert_eq!(re.is_match(&c.to_string()), !set.contains(c), "{:?} {:?}", set, c);
        }
    }

    /// [`check_case`] over overlapping alternatives followed by a scan,
    /// where a listing covers what a later step reaches again.
    #[test]
    fn full_pipeline_equals_oracle_on_overlaps(case in overlap_case_strategy()) {
        messaging::silence_for_tests();
        check_case(&case)?;
    }
}

/// Which character is the delimiter changes nothing: a pattern and keys
/// written with a special one list what they do written with `/`, and both
/// equal the oracle. Unlike the oracle, the `/` run renders no special
/// character, so a wrongly rendered one shows as a difference.
#[test]
fn prop_renaming_the_delimiter_changes_nothing() {
    messaging::silence_for_tests();
    let mut runner = TestRunner::new(ProptestConfig {
        source_file: Some(file!()),
        ..crate::proptest_support::config(256)
    });
    let (cases, with_output) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let result = runner.run(&renamed_cases_strategy(), |(slash, special)| {
        check_case(&slash)?;
        check_case(&special)?;
        let expected: Multiset = run(&matcher(&slash, None)?, &slash)?
            .entries
            .into_iter()
            .map(|((kind, key), n)| ((kind, rename(&key, special.delim)), n))
            .collect();
        let actual = run(&matcher(&special, None)?, &special)?.entries;
        cases.fetch_add(1, Ordering::Relaxed);
        with_output.fetch_add(usize::from(!expected.is_empty()), Ordering::Relaxed);
        prop_assert_eq!(actual, expected, "{:?}\n{:?}", special, slash);
        Ok(())
    });
    if let Err(e) = result {
        panic!("{e}");
    }
    // About a quarter have output; a tenth is far below that spread.
    let (cases, with_output) = (cases.into_inner(), with_output.into_inner());
    assert!(
        with_output * 10 >= cases && with_output > 0,
        "only {with_output} of {cases} cases list anything"
    );
}

/// The populations `full_pipeline_equals_oracle` relies on exist: over a
/// fixed seed, enough small-limit runs complete (so an implementation that
/// always stops can't pass on empty output), enough report the limit (so
/// the stop rules are exercised), and enough recursive ones reach the `**`
/// cap without an error (so its losslessness is exercised).
#[test]
fn prefix_limit_populations() {
    messaging::silence_for_tests();
    const CASES: usize = 600;
    let mut runner = TestRunner::deterministic();
    let strategy = case_strategy();
    let (mut small, mut completed, mut reported) = (0usize, 0usize, 0usize);
    let (mut recursive, mut reached_cap) = (0usize, 0usize);
    for _ in 0..CASES {
        let case = strategy.new_tree(&mut runner).unwrap().current();
        match check_case(&case) {
            Ok(Outcome::DefaultOnly) => {}
            Ok(Outcome::Small {
                reported_limit,
                recursive: is_recursive,
                reached_cap: cap,
            }) => {
                small += 1;
                if reported_limit {
                    reported += 1;
                } else {
                    completed += 1;
                }
                if is_recursive {
                    recursive += 1;
                    if cap {
                        reached_cap += 1;
                    }
                }
            }
            Err(e) => panic!("{e}"),
        }
    }
    let counts = format!(
        "small {small}, completed {completed}, reported {reported}, recursive {recursive}, reached the cap {reached_cap}"
    );
    assert!(small > 0, "{counts}");
    assert!(completed * 4 >= small, "{counts}");
    assert!(reported * 10 >= small, "{counts}");
    assert!(recursive > 0, "{counts}");
    assert!(reached_cap * 10 >= recursive, "{counts}");
}

/// Coverage's drops are measured over populations that exist: over a fixed
/// seed, default-limit runs of [`overlap_case_strategy`] drop covered
/// prefixes, covered keys on a later scan, and covered keys on the `**`
/// path (a later `Any` or `**` whose input holds a shorter prefix in the
/// same level as a listed one).
#[test]
fn coverage_drop_populations() {
    messaging::silence_for_tests();
    const CASES: usize = 300;
    let mut runner = TestRunner::deterministic();
    let strategy = overlap_case_strategy();
    let (mut prefixes, mut scan_keys, mut recursive_keys) = (0usize, 0usize, 0usize);
    for _ in 0..CASES {
        let case = strategy.new_tree(&mut runner).unwrap().current();
        let full = run(&matcher(&case, None).unwrap(), &case).unwrap();
        prefixes += full.covered.prefixes();
        scan_keys += full.covered.scan_keys();
        recursive_keys += full.covered.recursive_keys();
    }
    let counts =
        format!("prefixes {prefixes}, scan keys {scan_keys}, recursive keys {recursive_keys}");
    assert!(
        prefixes > 0 && scan_keys > 0 && recursive_keys > 0,
        "{counts}"
    );
}

/// The widened generators produce the shapes they exist for.
#[test]
fn generators_produce_folder_markers_and_delimiter_alternatives() {
    let mut runner = TestRunner::deterministic();
    let strategy = case_strategy();
    let (mut markers, mut delim_alts, mut empty_alts, mut empty_components) = (0, 0, 0, 0);
    for _ in 0..200 {
        let case = strategy.new_tree(&mut runner).unwrap().current();
        let d = case.delim;
        markers += case.bucket.iter().filter(|k| k.ends_with(d)).count();
        empty_components += case
            .bucket
            .iter()
            .filter(|k| k.starts_with(d) || k.contains(&format!("{d}{d}")))
            .count();
        if case.pattern.contains(&format!("{{{d}")) || case.pattern.contains(&format!(",{d}")) {
            delim_alts += 1;
        }
        if case.pattern.contains("{,") || case.pattern.contains(",,") || case.pattern.contains(",}")
        {
            empty_alts += 1;
        }
    }
    assert!(
        markers > 0 && delim_alts > 0 && empty_alts > 0 && empty_components > 0,
        "{markers} {delim_alts} {empty_alts} {empty_components}"
    );
}

/// An `Any` after a filter does not list beneath a level an earlier scan
/// already returned whole (`split_reached`): in `*d*/a/c` the second `*`
/// matches within `d`, so `d/a/c` is checked, not `d/a/a/c`.
#[test]
fn an_any_after_a_filter_stays_within_the_scanned_level() {
    messaging::silence_for_tests();
    for cross_delim in [false, true] {
        // The bug: the second `*` listed one level too deep.
        check_one(cross_delim, '/', "*d*/a/c", &["d/a/c"]);
        check_one(cross_delim, '/', "*d*/a/c", &["xdy/a/c"]);
        check_one(cross_delim, '/', "*[d]*{/a,/da}/{c,a}", &["d/a/c/"]);
        // A prefix that extends another through an alternative is still
        // listed: its subtree holds matches the shorter one's path can't.
        check_one(cross_delim, '/', "*{/x,}*", &["q/xz", "qz"]);
        check_one(cross_delim, '/', "*{a,a/b}*", &["xa/bzz", "xay", "xa/b"]);
        check_one(cross_delim, '/', "x/*{d,d/e}*", &["x/d/ef"]);
        // Two alternatives reach one key, or one common prefix; each is
        // emitted once, since no listed prefix extends a carried one.
        check_one(
            cross_delim,
            ':',
            "[!c]*b{abb,,:b}*:",
            &["dcb:bba", "c:b:c:c:"],
        );
        check_one(cross_delim, '/', "*{,a/c}*/", &["b/c/x"]);
        check_one(cross_delim, ':', "*{,a:c}*:", &["b:c:"]);
        check_one(cross_delim, '/', "*{,a/c}*/", &["b/c/"]);
    }
    // With `cross_delim` on, `?` and `[!x]` can match the delimiter, so a
    // prefix that a regex for the pattern before the `Any` doesn't match
    // can still be one the `Any` continues from. Cases that fail before
    // task 018 too belong to task 020 and are not here: `a[!x]b*` and
    // `*[!x]b*` over [a/bc], where the filter `b` drops `a/`.
    check_one(true, '/', "*d[!x]*", &["d/c", "xd/yz"]);
    check_one(true, '/', "*d?*/c", &["d/q/c", "d//c"]);
    check_one(true, '/', "*{a,b}[!q]*/z", &["xa/r/z", "xa//z"]);
}

/// A literal after a listed level continues where the pattern before it
/// ends inside that level: in `*{d,d/e}*/q/r` the second `*` lists beneath
/// `xd/` (an extension through `d/e` is viable), and `/q/r` must still be
/// anchored after `xd`, not appended after `xd/q/`.
#[test]
fn a_choice_continues_where_the_pattern_before_it_ends() {
    messaging::silence_for_tests();
    check_each_in_both_modes(
        '/',
        &[
            ("*{d,d/e}*/q/r", &["xd/q/r"]),
            ("*{a,a/b}*/c/d", &["xa/c/d"]),
            // `b/` is a candidate and also what the `*`'s scan of the root
            // returns; continued, it would find `b/a` a second time.
            ("{b/,}*{a,c/d}", &["b/a", "b/c/d"]),
        ],
    );
}

/// A listing covers its level for every later step (`ListedLevels`): in
/// `{c,cc/c}*/[c]` the `*` lists `cc/c`, and `[c]` continues `cc/` into
/// `cc/c` again; and a later listing of a shorter prefix in the same level
/// (`**` or `[!x]` listing `cc/`) meets `cc/cz` again. Each match goes out
/// once.
#[test]
fn a_listing_covers_its_level_for_later_steps() {
    messaging::silence_for_tests();
    check_each_in_both_modes(
        '/',
        &[
            ("{c,cc/c}*/[c]", &["cc/c/"]),
            ("{c,cc/c}*/[c]*", &["cc/c/x", "cc/cz", "cc/c/y/z"]),
            ("{c,cc/c}*/[c]**", &["cc/c/x", "cc/cz"]),
            ("{c,cc/c}*/[c]{/x,}", &["cc/c/x", "cc/c"]),
            ("{c,cc/c}*/[c]z", &["cc/cz"]),
            ("{c,cc/c}*/**", &["cc/cz", "cc/c/a"]),
            ("{c,cc/c}*[!x]**", &["cc/cz", "cc/c/a"]),
            ("{c,cc/c}*?**", &["cc/cz", "cc/c/a"]),
            ("{c,cc/c}*[!x]*", &["cc/c/", "cc/cz", "cc/c/q"]),
        ],
    );
}

/// With `cross_delim` on, a `?` or `[!x]` can consume the delimiter that
/// ends a level a scan returned, so the pattern goes on beneath that level:
/// a later `Any` lists beneath it, and a later `Choice` continues it.
#[test]
fn a_part_that_consumes_the_delimiter_goes_on_beneath_the_level() {
    messaging::silence_for_tests();
    check_each_in_both_modes(
        '/',
        &[
            ("*?b", &["a/b/"]),
            ("*[!a]*", &["a/a/"]),
            ("*?*", &["a/a/"]),
            ("c?*", &["c/a/"]),
            ("a[!x]b*", &["a/bc"]),
            ("[!a]?[!c]", &["b/a/"]),
            ("*?*/*", &["a/a/a/"]),
            // Listing beneath `a/` at the `?` moves the frontier a level
            // down; `/b/z` is still anchored after `a`.
            ("*?*/b/z", &["a/b/z"]),
        ],
    );
}

/// A run of `?` (a hash-width folder) is decided by the bounded lazy DFA
/// (`AnyViability`); a full DFA for it grows exponentially.
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: a test diagnostic print"
)]
#[test]
fn a_run_of_question_marks_is_decided_quickly() {
    messaging::silence_for_tests();
    let pattern = format!("d/*_{}/*.p", "?".repeat(32));
    let keys = [
        "d/x_0123456789abcdef0123456789abcdef/a.p",
        "d/x_0123456789abcdef/a.p",
        "d/y_0123456789abcdef0123456789abcdef/b.q",
    ];
    for cross_delim in [false, true] {
        let started = std::time::Instant::now();
        check_one(cross_delim, '/', &pattern, &keys);
        eprintln!("32 ? cross_delim {cross_delim}: {:?}", started.elapsed());
    }
}

fn check_one(cross_delim: bool, delim: char, pattern: &str, keys: &[&str]) {
    if let Err(e) = check_one_result(cross_delim, delim, pattern, keys) {
        panic!("{e}");
    }
}

/// Every case in both `cross_delim` modes, failing with all the cases that
/// fail rather than the first.
fn check_each_in_both_modes(delim: char, cases: &[(&str, &[&str])]) {
    let failures: Vec<String> = [false, true]
        .into_iter()
        .flat_map(|cross_delim| {
            cases.iter().filter_map(move |(pattern, keys)| {
                check_one_result(cross_delim, delim, pattern, keys).err()
            })
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

fn check_one_result(
    cross_delim: bool,
    delim: char,
    pattern: &str,
    keys: &[&str],
) -> Result<(), String> {
    let case = Case {
        delim,
        cross_delim,
        pattern: pattern.to_string(),
        bucket: keys.iter().map(|k| k.to_string()).collect(),
        page_size: 1,
        limit: LimitCase::Default,
    };
    check_case(&case)
        .map(|_| ())
        .map_err(|e| format!("{pattern} over {keys:?} (cross_delim {cross_delim}): {e}"))
}

// ---------------------------------------------------------------------
// Picking a match into the pattern box (ARCHITECTURE.md § TUI § Picking
// a match)
// ---------------------------------------------------------------------

/// Every character the parser treats specially anywhere, plus letters and
/// the usual delimiter.
const PICK_ALPHABET: &[char] = &['a', 'b', '/', '*', '?', '[', ']', '{', '}', ',', '!', '-'];

/// The usual delimiter, `GLOB_CHARS`, and what else is special in a class.
const PICK_DELIMITERS: &[char] = &['/', '*', '?', '[', '{', ']', '!', '^', '-'];

/// A key holding at least one of `GLOB_CHARS`: a run of the alphabet, one
/// glob character, another run, and sometimes a final delimiter (a common
/// prefix or a folder marker).
fn pick_key(delimiter: char) -> impl Strategy<Value = String> {
    let mut alphabet = PICK_ALPHABET.to_vec();
    alphabet.push(delimiter);
    let run = prop::collection::vec(prop::sample::select(alphabet), 0..6);
    (
        run.clone(),
        prop::sample::select(super::GLOB_CHARS),
        run,
        any::<bool>(),
    )
        .prop_map(move |(before, glob, after, folder)| {
            let mut key: String = before.into_iter().collect();
            key.push(glob);
            key.extend(after);
            if folder && !key.ends_with(delimiter) {
                key.push(delimiter);
            }
            key
        })
}

/// The key and keys near it: the key with each glob character made a
/// letter, one shorter, one longer, and one, two and three levels below.
fn near_keys(key: &str, d: char) -> Vec<String> {
    let mut near = vec![
        key.to_owned(),
        key.chars()
            .map(|c| {
                if super::GLOB_CHARS.contains(&c) {
                    'a'
                } else {
                    c
                }
            })
            .collect(),
        format!("{key}x"),
        format!("{key}{d}"),
        format!("{key}{d}x"),
        format!("{key}{d}x{d}y"),
    ];
    let mut shorter = key.to_owned();
    shorter.pop();
    if !shorter.is_empty() {
        near.push(shorter);
    }
    near
}

/// Whether the pattern picked for `key` should match `near`: for a key
/// not ending in the delimiter, the key itself or the key plus the
/// delimiter (the matcher's rule for a literal pattern); for one ending in
/// it, one or more non-delimiter characters below it, then at most one
/// delimiter: the appended `*` is a whole component, so the folder itself
/// (`k/`) and an empty component under it (`k//`) don't match. `/` here is
/// `delimiter`.
fn picked_should_match(key: &str, near: &str, delimiter: char) -> bool {
    if key.ends_with(delimiter) {
        near.strip_prefix(key).is_some_and(|rest| {
            let rest = rest.strip_suffix(delimiter).unwrap_or(rest);
            !rest.is_empty() && !rest.contains(delimiter)
        })
    } else {
        near == key || near.strip_suffix(delimiter) == Some(key)
    }
}

proptest! {
    #![proptest_config(crate::proptest_support::config(256))]

    /// `pattern_for_match`'s pattern parses to one literal part holding
    /// exactly the key (and `*` when the key ends with the delimiter), and
    /// matches exactly the key among its near keys.
    #[test]
    fn pattern_for_match_matches_exactly_its_key(
        (delimiter, key) in prop::sample::select(PICK_DELIMITERS)
            .prop_flat_map(|d| (Just(d), pick_key(d))),
        cross_delim in any::<bool>(),
    ) {
        prop_assert!(key.contains(super::GLOB_CHARS), "the population holds glob characters: {key}");
        let result = if key.ends_with(delimiter) {
            super::PrefixResult::Prefix(key.clone())
        } else {
            super::PrefixResult::Object(crate::bucket::s3_object_for_test(
                aws_sdk_s3::types::Object::builder().key(&key).build(),
            ))
        };
        let pattern = super::pattern_for_match(&result, delimiter);
        let matcher = S3GlobMatcher::parse(pattern.clone(), &delimiter.to_string(), cross_delim)
            .map_err(|e| TestCaseError::fail(format!("{pattern} for {key:?}: {e:#}")))?;
        match matcher.parts.as_slice() {
            [super::glob::Glob::Choice { allowed, .. }] if !key.ends_with(delimiter) => {
                prop_assert_eq!(allowed, &vec![key.clone()], "{}", pattern);
            }
            [
                super::glob::Glob::Choice { allowed, .. },
                super::glob::Glob::Any { raw, not: None },
            ] if key.ends_with(delimiter) => {
                prop_assert_eq!(allowed, &vec![key.clone()], "{}", pattern);
                prop_assert_eq!(raw.as_str(), "*", "{}", pattern);
            }
            other => {
                let parts: Vec<String> = other.iter().map(super::glob::Glob::display).collect();
                return Err(TestCaseError::fail(format!("{pattern} for {key:?} parsed to {parts:?}")));
            }
        }
        for near in near_keys(&key, delimiter) {
            prop_assert_eq!(
                matcher.matches_key(&near),
                picked_should_match(&key, &near, delimiter),
                "{} for {:?} against {:?} by {:?}", pattern, key, near, delimiter
            );
        }
    }
}

/// Each arm of [`untriaged_loss`] still parks a real loss: its shrunk
/// case's entity matches the regex and the pipeline still misses it. When
/// a task fixes its loss, this fails; delete that arm and its case.
#[test]
fn untriaged_losses_stay_parked() {
    messaging::silence_for_tests();
    /// (task, delimiter, cross_delim, pattern, keys, the missed entity)
    type Parked = (
        &'static str,
        char,
        bool,
        &'static str,
        &'static [&'static str],
        &'static str,
    );
    let parked: &[Parked] = &[
        ("034", ':', true, "[!a]", &["::"], "::"),
        ("034", ':', true, "*:?", &["a:::"], "a:::"),
        ("035", '/', false, "{bac,}", &["/b"], "/"),
    ];
    for (task, delim, cross_delim, pattern, keys, entity) in parked {
        let case = Case {
            delim: *delim,
            cross_delim: *cross_delim,
            pattern: (*pattern).to_owned(),
            bucket: keys.iter().map(|k| (*k).to_owned()).collect(),
            page_size: 1,
            limit: LimitCase::Default,
        };
        let m = matcher(&case, None).unwrap();
        assert!(
            m.matches_key(entity),
            "{task}: {pattern} no longer matches {entity:?}"
        );
        let out = run(&m, &case).unwrap();
        assert!(
            !out.entries.keys().any(|(_, k)| k == entity),
            "task {task} is fixed: {pattern} over {keys:?} now reports {entity:?}; delete its arm of untriaged_loss"
        );
        assert_eq!(untriaged_loss(entity, *delim, *cross_delim), Some(*task));
    }
}
