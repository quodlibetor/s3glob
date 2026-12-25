//! What the tests of every app over the driver share. [`Drive`] is a driver
//! under test with the fakes it runs on: an app says how a key reaches it and
//! what one step of its loop is, and gets the scenarios and the waits. Time is
//! tokio's paused clock, and the cache's is [`TestClock`].

mod start;

pub use start::*;

use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use futures::FutureExt as _;
use tokio_util::sync::CancellationToken;

use super::downloads::{Download, DownloadOf, EntryDownload};
use super::driver::{Config, Driver, Flow, Held, Input, Phase, Selected, Viewport};
use super::input::{HasMarks, Hint, HistoryAt, KeyClass, LiveDownload, Panes, ResultsAt};
use super::input::{ResultsShow, hints};
use super::key::{Key, KeyCode, Modifiers};
use super::line_edit::Keymap;
use super::sheet::{self, Field, SheetSettings, StartRefusal};
use super::state::{App, Focus, LimitShown};
use super::status::Fit;
use crate::cache::Cache;
use crate::connect::{Access, Asked, Variables, found_region};
use crate::download::fake::{FakeS3, names, object};
use crate::glob_matcher::{GlobOptions, PrefixResult};
use crate::listing::fake::FakeKeyspace;
use crate::listing::parked::Parked;
use crate::listing::silent::{Fails, SilentAbout};
use crate::listing::{PageRequest, PageSource};
use crate::object::S3Object;
use crate::run_control::ErrorPolicy;
use crate::session::{Clock, ListedAt, QueryEvent, RunState};
use crate::settings::Settings;

pub fn at(secs: u64) -> ListedAt {
    ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
}

/// What a driver starts from over the fakes: a program's comes from a
/// [`Connected`].
pub fn config<S>(
    cache: &Arc<Cache<S>>,
    s3: &FakeS3,
    bucket: &str,
    glob: &str,
    glob_options: GlobOptions,
    error_policy: ErrorPolicy,
    log: Option<PathBuf>,
) -> Config<S> {
    Config {
        cache: Arc::clone(cache),
        bucket: bucket.to_owned(),
        objects: s3.bucket(),
        max_parallelism: 8,
        glob: glob.to_owned(),
        glob_options,
        error_policy,
        // The fake asks for no credentials.
        access: Access::Unsigned,
        // Nothing for the words, whatever `glob_options` has.
        settings: Settings::plain(),
        asked: plain_region(),
        log,
        keymap: Keymap::Terminal,
        sheet_settings: SheetSettings::default(),
        decode: None,
    }
}

/// The region that is asked where nothing says one.
pub(crate) fn plain_region() -> Asked {
    found_region(&Access::Usual, &Variables::default(), None)
}

/// `config` with the keys of an app in a window; [`config`] gives a terminal's.
pub fn with_keymap<S>(config: Config<S>, keymap: Keymap) -> Config<S> {
    Config { keymap, ..config }
}

/// `config` of a bucket opened with this delimiter.
pub fn with_delimiter<S>(config: Config<S>, delimiter: char) -> Config<S> {
    let Config {
        glob_options,
        settings,
        ..
    } = config;
    Config {
        glob_options: GlobOptions {
            delimiter,
            ..glob_options
        },
        settings: Settings {
            delimiter,
            ..settings
        },
        ..config
    }
}

/// Listing times the cache and the status line read.
pub struct TestClock(AtomicU64);

impl TestClock {
    pub fn set(&self, secs: u64) {
        self.0.store(secs, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now(&self) -> ListedAt {
        at(self.0.load(Ordering::SeqCst))
    }
}

pub fn glob_options(max_prefixes: usize) -> GlobOptions {
    GlobOptions {
        delimiter: '/',
        cross_delim: false,
        max_prefixes: small(max_prefixes),
        min_prefixes: 0,
        max_parallelism: 4,
    }
}

pub fn small(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

pub const KEYS: [&str; 4] = ["foo/a", "foo/b", "foo/c", "bar/x"];

pub const CANCELLED: RunState = RunState::Incomplete(crate::session::Partial::Cancelled);
pub const FAILED: RunState = RunState::Incomplete(crate::session::Partial::Failed);

/// A measure in which each character is this wide.
pub struct Chars(pub(crate) usize);

impl Fit for Chars {
    fn width(&self, text: &str) -> usize {
        self.0 * text.chars().count()
    }

    fn symbols(&self, text: &str) -> Vec<String> {
        text.chars().map(String::from).collect()
    }
}

/// What the driver under test runs on.
pub struct Fixture<S: PageSource> {
    pub clock: Arc<TestClock>,
    pub cache: Arc<Cache<S>>,
    /// What downloads come from.
    pub s3: FakeS3,
}

/// What a [`Fixture`]'s clock starts at.
pub const FIXTURE_NOW: u64 = 1000;

impl<S: PageSource> Fixture<S> {
    /// One with the cache that `cache` makes with its clock.
    pub fn over(cache: impl FnOnce(Arc<dyn Clock>) -> Cache<S>) -> Self {
        let clock = Arc::new(TestClock(AtomicU64::new(FIXTURE_NOW)));
        let cache = Arc::new(cache(Arc::clone(&clock) as Arc<dyn Clock>));
        Fixture {
            clock,
            cache,
            s3: FakeS3::default(),
        }
    }
}

/// What one step woke for, and what the loop does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step<F> {
    pub input: &'static str,
    pub flow: F,
}

/// The name a [`Step`] gives `input`.
pub fn input_name(input: &Input) -> &'static str {
    match input {
        Input::Key { .. } => "key",
        Input::Text { .. } => "text",
        Input::Paste(_) => "paste",
        Input::Press(_) | Input::Click(_) | Input::Wheel { .. } | Input::ScrolledTo { .. } => {
            "mouse"
        }
        Input::Viewport(_) | Input::Other => "other",
        Input::Close => "close",
        Input::AnswerDue => "answer_due",
        Input::Deadline => "deadline",
        Input::Query(QueryEvent::Matches(_)) => "matches",
        Input::Query(QueryEvent::ListingFailed { .. }) => "listing_failed",
        Input::Query(QueryEvent::LimitReached(_)) => "limit_reached",
        Input::StreamEnded => "stream_ended",
        Input::Finished(_) => "finished",
        Input::Past(_) => "past",
        Input::Looked(_) => "looked",
        Input::Progress => "progress",
        Input::Tick => "tick",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PhaseKind {
    Idle,
    Running,
    Ending,
    Ended,
}

pub const PHASES: [PhaseKind; 4] = [
    PhaseKind::Idle,
    PhaseKind::Running,
    PhaseKind::Ending,
    PhaseKind::Ended,
];

/// The name of the current phase, as [`PhaseKind`]'s `Debug` has it.
pub fn phase(h: &impl Drive) -> &'static str {
    match h.app().view().phase() {
        Phase::Idle => "Idle",
        Phase::Running(_) => "Running",
        Phase::Ending(_) => "Ending",
        Phase::Ended(_) => "Ended",
    }
}

/// `foo/` keys, one per page: every page of a `foo/` listing after its
/// first parks.
fn park_late_foo(request: &PageRequest, _n: usize) -> bool {
    request.prefix == "foo/" && request.max_keys.is_none() && request.position.is_some()
}

/// `p/` pages of a recursive listing from this one on park.
pub const PARK_AT: usize = 5;

pub fn park_late_p(request: &PageRequest, n: usize) -> bool {
    request.prefix == "p/"
        && request.delimiter.is_none()
        && request.max_keys.is_none()
        && n >= PARK_AT
}

/// Five directories, each holding `x`, `y` and `z`.
pub fn five_dirs() -> Vec<String> {
    (0..5)
        .flat_map(|i| ["x", "y", "z"].map(|k| format!("d{i}/{k}")))
        .collect()
}

/// Every file under `dir`, relative to it, sorted.
pub fn files(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_owned()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let path = path.strip_prefix(dir).unwrap();
                found.push(path.to_str().unwrap().to_owned());
            }
        }
    }
    found.sort();
    found
}

pub fn file(key: &str, size: i64) -> PrefixResult {
    PrefixResult::Object(S3Object {
        size,
        ..object(key)
    })
}

pub fn prefix(key: &str) -> PrefixResult {
    PrefixResult::Prefix(key.to_owned())
}

/// One of every refusal: a new one fails to compile in [`refusal_index`].
pub fn refusals() -> [StartRefusal; 8] {
    let all = [
        StartRefusal::NoMatchesYet,
        StartRefusal::NoMatches,
        StartRefusal::OnlyPrefixes { prefixes: 1 },
        StartRefusal::RowIsPrefix,
        StartRefusal::NoMarks,
        StartRefusal::ShortestNeedsAll,
        StartRefusal::BadGlob {
            message: "first line\nsecond".to_owned(),
        },
        StartRefusal::NoDestination,
    ];
    let distinct: BTreeSet<usize> = all.iter().map(refusal_index).collect();
    assert_eq!(distinct.len(), all.len());
    all
}

/// Fails to compile when `StartRefusal` gains a variant; add it to
/// [`refusals`] too.
fn refusal_index(refusal: &StartRefusal) -> usize {
    match refusal {
        StartRefusal::NoMatchesYet => 0,
        StartRefusal::NoMatches => 1,
        StartRefusal::OnlyPrefixes { prefixes: _ } => 2,
        StartRefusal::RowIsPrefix => 3,
        StartRefusal::NoMarks => 4,
        StartRefusal::ShortestNeedsAll => 5,
        StartRefusal::BadGlob { message: _ } => 6,
        StartRefusal::NoDestination => 7,
    }
}

/// Why the open sheet can't start, if it can't.
pub fn plan_refusal(h: &impl Drive) -> Option<StartRefusal> {
    sheet::plan(h.app().sheet().unwrap(), h.app().view()).err()
}

pub const RESULTS_SHOW: [ResultsShow; 2] = [ResultsShow::Search, ResultsShow::MarkedList];

pub const LIMIT_SHOWN: [LimitShown; 2] = [LimitShown::No, LimitShown::Yes];

/// Every value of `Panes`.
pub fn all_panes() -> Vec<Panes> {
    let mut all = Vec::new();
    for results_at in [ResultsAt::FirstRow, ResultsAt::Below, ResultsAt::OffScreen] {
        for results in RESULTS_SHOW {
            for history in [HistoryAt::Query, HistoryAt::Marked, HistoryAt::OffScreen] {
                all.push(Panes {
                    results_at,
                    results,
                    history,
                });
            }
        }
    }
    all
}

/// The hints of `focus` with a download running or not, and marks or none.
pub fn every_hint(focus: Focus, shown: LimitShown, panes: Panes) -> Vec<&'static [Hint]> {
    [LiveDownload::No, LiveDownload::Yes]
        .into_iter()
        .flat_map(|live| {
            [HasMarks::No, HasMarks::Yes].map(|marks| hints(focus, shown, panes, live, marks))
        })
        .collect()
}

/// A driver under test, in an app: the core's own tests, or a toolkit's.
#[expect(
    async_fn_in_trait,
    reason = "only tests await these, on one thread, so no caller needs them to be `Send`"
)]
pub trait Drive: Sized {
    type Source: PageSource;
    /// What the app's loop does after an input.
    type Flow;

    /// The app over `fixture`.
    fn on(fixture: Fixture<Self::Source>, config: Config<Self::Source>) -> Self;

    fn fixture(&self) -> &Fixture<Self::Source>;

    fn driver(&self) -> &Driver<Self::Source>;

    fn driver_mut(&mut self) -> &mut Driver<Self::Source>;

    /// Press `key`, for a later step to read.
    fn send_key(&mut self, key: Key);

    /// Wait for the next input, a key that was sent first, and apply it.
    async fn step(&mut self) -> Step<Self::Flow>;

    /// Whether no step is ready now, without letting time pass.
    fn nothing_ready(&mut self) -> bool;

    /// Apply an input of the driver's own that it did not wait for.
    fn feed(&mut self, input: Input) -> Self::Flow;

    // -----------------------------------------------------------------
    // Scenarios
    // -----------------------------------------------------------------

    fn fake(keys: &[&str], page_size: usize) -> (Self, FakeKeyspace)
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        Self::fake_with(
            keys,
            page_size,
            glob_options(10_000),
            ErrorPolicy::KeepGoing,
        )
    }

    fn fake_with(
        keys: &[&str],
        page_size: usize,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> (Self, FakeKeyspace)
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        let fake = FakeKeyspace::new(keys.iter().map(|k| (*k).to_owned()), page_size);
        (Self::over(fake.clone(), glob_options, error_policy), fake)
    }

    fn over(source: Self::Source, glob_options: GlobOptions, error_policy: ErrorPolicy) -> Self {
        Self::starting_with(source, "", glob_options, error_policy)
    }

    /// One whose pattern box starts as `glob`.
    fn starting_with(
        source: Self::Source,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        Self::in_bucket("bkt", source, glob, glob_options, error_policy)
    }

    fn in_bucket(
        bucket: &str,
        source: Self::Source,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        let cache = |clock| Cache::new(source, clock);
        Self::with_cache(bucket, cache, glob, glob_options, error_policy)
    }

    /// One over the cache that `cache` makes with its clock.
    fn with_cache(
        bucket: &str,
        cache: impl FnOnce(Arc<dyn Clock>) -> Cache<Self::Source>,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        Self::with_log(bucket, cache, glob, glob_options, error_policy, None)
    }

    /// As [`Drive::with_cache`], with the query log at `log`.
    fn with_log(
        bucket: &str,
        cache: impl FnOnce(Arc<dyn Clock>) -> Cache<Self::Source>,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
        log: Option<PathBuf>,
    ) -> Self {
        let fixture = Fixture::over(cache);
        let Fixture {
            clock: _,
            cache,
            s3,
        } = &fixture;
        let config = config(cache, s3, bucket, glob, glob_options, error_policy, log);
        Self::on(fixture, config)
    }

    fn parked() -> (Self, FakeKeyspace, Arc<AtomicUsize>, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let keys: Vec<String> = (0..10).map(|i| format!("foo/{i}")).collect();
        let fake = FakeKeyspace::new(keys, 1);
        let (parked, reached, release) = Parked::new(&fake, park_late_foo);
        (
            Self::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing),
            fake,
            reached,
            release,
        )
    }

    /// 100 `p/` keys, one per page, as the daemon's tests have them: `p/**`
    /// lists them recursively, sends its first pages' matches, then parks.
    fn parked_p() -> (Self, Arc<AtomicUsize>, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let keys: Vec<String> = (0..100).map(|i| format!("p/{i:03}")).collect();
        let fake = FakeKeyspace::new(keys, 1);
        let (parked, reached, release) = Parked::new(&fake, park_late_p);
        (
            Self::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing),
            reached,
            release,
        )
    }

    /// [`Drive::parked_p`] brought to `kind` through real inputs. In
    /// `Running`, `p/**` is parked; in `Ending` and `Ended`, the query was
    /// `p/00?`. `Ending` lasts until the next step reads its finish, and a key
    /// sent first is read first.
    async fn in_phase(kind: PhaseKind) -> (Self, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let (mut h, reached, release) = Self::parked_p();
        match kind {
            PhaseKind::Idle => {}
            PhaseKind::Running => {
                h.type_text("p/**").await;
                h.press(KeyCode::Enter).await;
                h.until_parked(&reached, 1).await;
            }
            PhaseKind::Ending => {
                h.type_text("p/00?").await;
                h.press(KeyCode::Enter).await;
                h.step_until(|h| phase(h) == "Ending").await;
            }
            PhaseKind::Ended => {
                h.type_text("p/00?").await;
                h.press(KeyCode::Enter).await;
                h.run_to_end().await;
            }
        }
        assert_eq!(phase(&h), format!("{kind:?}"));
        (h, release)
    }

    /// [`Drive::in_phase`] with a history: its own, and for `Idle` a listed
    /// `p/00?` then an emptied pattern.
    async fn with_history(kind: PhaseKind) -> (Self, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let (mut h, release) = Self::in_phase(kind).await;
        if kind == PhaseKind::Idle {
            h.list("p/00?").await;
            h.backspaces(5).await;
            h.step_until(Self::settled).await;
            assert_eq!(phase(&h), "Idle");
        }
        assert!(!h.app().view().history().is_empty(), "{kind:?}");
        (h, release)
    }

    /// `a/k`, whose first two attempts get no answer, and `b/k`, whose first one S3
    /// asks to come back after 12 s.
    async fn slow_at_first() -> Self
    where
        Self: Drive<Source = SilentAbout>,
    {
        let source = SilentAbout::with_keys(&["a/k", "b/k"], &[]).await;
        let source = source
            .fails_first("a/", &[Fails::Silent, Fails::Silent])
            .fails_first("b/", &[Fails::SlowDown(Duration::from_secs(12))]);
        Self::over(source, glob_options(10_000), ErrorPolicy::KeepGoing)
    }

    /// One over [`five_dirs`] whose queries stop at 2 prefixes.
    fn limited() -> (Self, FakeKeyspace)
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        let keys = five_dirs();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        Self::fake_with(&keys, 100, glob_options(2), ErrorPolicy::KeepGoing)
    }

    /// `keys` listed by `glob`.
    async fn listing(keys: &[&str], glob: &str) -> Self
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        let (mut h, _fake) = Self::fake(keys, 100);
        h.search(glob).await;
        h
    }

    /// `keys` listed by `glob`, with the sheet open.
    async fn sheet_on(keys: &[&str], glob: &str, dir: &Path) -> Self
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        let (mut h, _fake) = Self::fake(keys, 100);
        h.listed(glob, dir).await;
        h.open_sheet().await;
        h
    }

    /// Ten objects `p/<name>-0` and on, one a page, whose recursive listing
    /// has sent the first five and is parked.
    async fn five_of_ten(name: &str, dir: &Path, policy: ErrorPolicy) -> (Self, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let keys: Vec<String> = (0..10).map(|i| format!("p/{name}-{i}")).collect();
        let fake = FakeKeyspace::new(keys, 1);
        let (parked, _reached, release) = Parked::new(&fake, park_late_p);
        let mut h = Self::over(parked, glob_options(10_000), policy);
        h.destination(dir);
        h.type_text("p/**").await;
        h.press(KeyCode::Enter).await;
        h.step_until(|h| h.row_keys().len() == PARK_AT).await;
        assert_eq!(phase(&h), "Running");
        (h, release)
    }

    /// As [`Drive::five_of_ten`], with all, with later matches, started.
    async fn growing_of(name: &str, dir: &Path) -> (Self, CancellationToken)
    where
        Self: Drive<Source = Parked>,
    {
        let (mut h, release) = Self::five_of_ten(name, dir, ErrorPolicy::KeepGoing).await;
        h.open_sheet().await;
        h.press(KeyCode::Right).await;
        h.start().await;
        assert_eq!(h.download(0).state_name(), "Growing");
        (h, release)
    }

    /// `d/whole-1` and `d/held-1` being downloaded: the first is saved and
    /// the second has its first chunk on disk.
    async fn half_saved(dir: &Path) -> Self
    where
        Self: Drive<Source = FakeKeyspace>,
    {
        let mut h = Self::sheet_on(&["d/held-1", "d/whole-1"], "d/*", dir).await;
        h.start().await;
        h.until_received(9).await;
        let on_disk = names(dir);
        assert!(on_disk[0].starts_with(".s3glob-tmp-"), "{on_disk:?}");
        assert_eq!(on_disk[1..], ["whole-1"]);
        h
    }

    // -----------------------------------------------------------------
    // Reading the state
    // -----------------------------------------------------------------

    fn app(&self) -> &App {
        self.driver().app()
    }

    fn row_keys(&self) -> Vec<String> {
        self.app()
            .view()
            .rows()
            .map(|r| r.items().iter().map(PrefixResult::key).collect())
            .unwrap_or_default()
    }

    /// The index of the results' selected row.
    fn selected_file(&self) -> usize {
        self.app().view().results_scroll().selected
    }

    /// The session's history as the driver last read it, newest first:
    /// each entry's glob and state.
    fn history(&self) -> Vec<(&str, RunState)> {
        self.app()
            .view()
            .history()
            .iter()
            .map(|e| (e.glob(), e.state()))
            .collect()
    }

    fn selected_glob(&self) -> Option<String> {
        self.app()
            .view()
            .selected_entry()
            .map(|e| e.glob().to_owned())
    }

    fn marked(&self) -> Vec<&str> {
        self.app()
            .view()
            .marks()
            .objects()
            .map(|o| o.key.as_str())
            .collect()
    }

    fn download(&self, i: usize) -> &Download {
        &self.app().view().downloads()[i]
    }

    /// A task of the live download at `i` that no cancel ends, until this is
    /// dropped: a disk that doesn't answer has one.
    fn hold_download(&self, i: usize) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.download(i).live_run().unwrap().hold_task()
    }

    /// Every finish has been applied: none is pending and the current
    /// query, if any, has ended.
    fn settled(&self) -> bool {
        self.driver().finishing() == 0 && !matches!(phase(self), "Running" | "Ending")
    }

    // -----------------------------------------------------------------
    // Waiting
    // -----------------------------------------------------------------

    /// Steps until `done`, returning the inputs seen; ticks are skipped.
    async fn step_until(&mut self, done: impl Fn(&Self) -> bool) -> Vec<&'static str> {
        let mut seen = Vec::new();
        for _ in 0..500 {
            if done(self) {
                return seen;
            }
            let step = self.step().await;
            if step.input != "tick" {
                seen.push(step.input);
            }
        }
        panic!("not done after 500 steps: {seen:?}");
    }

    /// Apply what comes in the next `secs`, and a tick at their end.
    async fn for_secs(&mut self, secs: u64) {
        let until = tokio::time::Instant::now() + Duration::from_secs(secs);
        while tokio::time::timeout_at(until, self.step()).await.is_ok() {}
        self.feed(Input::Tick);
    }

    async fn run_to_end(&mut self) {
        self.step_until(|h| phase(h) == "Ended" && !h.app().view().typing())
            .await;
    }

    /// Yield until `parked` requests have parked.
    async fn until_parked(&mut self, reached: &AtomicUsize, parked: usize) {
        for _ in 0..1000 {
            if reached.load(Ordering::SeqCst) >= parked {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("no request parked");
    }

    /// Until no query and no debounce is under way.
    async fn until_quiet(&mut self) {
        self.step_until(|h| h.settled() && !h.app().view().typing())
            .await;
    }

    /// Until no download runs.
    async fn until_ended(&mut self) {
        self.step_until(|h| h.app().view().live_downloads() == 0)
            .await;
    }

    /// Until the selected entry's downloads have received `bytes`.
    async fn until_received(&mut self, bytes: u64) {
        self.step_until(|h| {
            matches!(
                h.app().view().selected_download(),
                Some(EntryDownload::Live { received, .. }) if received == bytes
            )
        })
        .await;
    }

    async fn until_limit(&mut self) {
        self.step_until(|h| h.app().limit_box().is_some()).await;
    }

    // -----------------------------------------------------------------
    // Keys
    // -----------------------------------------------------------------

    fn key(&mut self, code: KeyCode) {
        self.send_key(Key::new(code, Modifiers::NONE));
    }

    async fn press(&mut self, code: KeyCode) -> Step<Self::Flow> {
        self.key(code);
        self.step().await
    }

    async fn class(&mut self, class: KeyClass) -> Step<Self::Flow> {
        self.send_key(class.example());
        self.step().await
    }

    /// Type each character, one step each.
    async fn type_text(&mut self, text: &str) {
        for c in text.chars() {
            assert_eq!(self.press(KeyCode::Char(c)).await.input, "key");
        }
    }

    async fn backspaces(&mut self, n: usize) {
        for _ in 0..n {
            assert_eq!(self.press(KeyCode::Backspace).await.input, "key");
        }
    }

    async fn clear_line(&mut self) {
        self.send_key(Key::new(KeyCode::Char('u'), Modifiers::CTRL));
        self.step().await;
    }

    /// Type `pattern`, let the debounce pass, and run the query to its end.
    async fn list(&mut self, pattern: &str) {
        self.type_text(pattern).await;
        self.run_to_end().await;
    }

    async fn focus_on(&mut self, focus: Focus) {
        for _ in Focus::ALL {
            if self.app().focus() == focus {
                return;
            }
            self.press(KeyCode::BackTab).await;
        }
        assert_eq!(self.app().focus(), focus);
    }

    /// Shift-Tab from the pattern box to the history.
    async fn focus_history(&mut self) {
        self.press(KeyCode::BackTab).await;
        assert_eq!(self.app().focus(), Focus::History);
    }

    /// Move the results' selection down to the row whose key is `key`,
    /// from the first row.
    async fn select_row(&mut self, key: &str) {
        assert_eq!(self.app().focus(), Focus::Results);
        let index = self
            .row_keys()
            .iter()
            .position(|k| k == key)
            .unwrap_or_else(|| panic!("{key} not in {:?}", self.row_keys()));
        self.press(KeyCode::Home).await;
        for _ in 0..index {
            self.press(KeyCode::Down).await;
        }
        assert_eq!(self.selected_file(), index);
    }

    /// Type `glob` in place of the pattern, which is never empty on the way,
    /// and list it.
    async fn search(&mut self, glob: &str) {
        self.issue(glob).await;
        self.run_to_end().await;
    }

    async fn issue(&mut self, glob: &str) {
        self.focus_on(Focus::Pattern).await;
        self.press(KeyCode::Home).await;
        self.type_text(glob).await;
        self.send_key(Key::new(KeyCode::Char('k'), Modifiers::CTRL));
        self.step().await;
        assert_eq!(self.app().pattern().value(), glob);
        self.press(KeyCode::Enter).await;
    }

    /// List `glob`, which matches nothing, and have it find `rows`.
    async fn search_finds(&mut self, glob: &str, rows: Vec<PrefixResult>) {
        self.issue(glob).await;
        self.feed(Input::Query(QueryEvent::Matches(rows)));
        self.run_to_end().await;
    }

    // -----------------------------------------------------------------
    // Marks and downloads
    // -----------------------------------------------------------------

    /// Mark the row of `key` with Space.
    async fn mark(&mut self, key: &str) {
        self.focus_on(Focus::Results).await;
        self.select_row(key).await;
        self.press(KeyCode::Char(' ')).await;
        assert!(self.app().view().marks().contains(key), "{key}");
    }

    /// Show the marked files, from the history's first entry.
    async fn show_marked(&mut self) {
        self.focus_on(Focus::History).await;
        self.press(KeyCode::Home).await;
        assert_eq!(self.app().view().history_at(), HistoryAt::Marked);
        self.press(KeyCode::Enter).await;
        assert_eq!(self.app().view().results_show(), ResultsShow::MarkedList);
        assert_eq!(self.app().focus(), Focus::Results);
    }

    /// The next sheet's To names `dir`.
    fn destination(&mut self, dir: &Path) {
        self.driver_mut().set_destination(dir.to_str().unwrap());
    }

    /// List `glob`, with the next sheet's To naming `dir`.
    async fn listed(&mut self, glob: &str, dir: &Path) {
        self.destination(dir);
        self.focus_on(Focus::Pattern).await;
        self.clear_line().await;
        self.type_text(glob).await;
        self.press(KeyCode::Enter).await;
        self.run_to_end().await;
    }

    /// Tab, Enter from the pattern box.
    async fn open_sheet(&mut self) {
        self.focus_on(Focus::Pattern).await;
        self.press(KeyCode::Tab).await;
        self.press(KeyCode::Enter).await;
        assert!(self.app().sheet().is_some());
    }

    /// Move to `field` from the sheet's first one and press Right `n` times.
    async fn choose(&mut self, field: Field, n: usize) {
        while self.app().sheet().unwrap().field() != field {
            self.press(KeyCode::Down).await;
        }
        for _ in 0..n {
            self.press(KeyCode::Right).await;
        }
    }

    /// Enter in the sheet starts a download, and leaves its entry selected.
    async fn start(&mut self) {
        let before = self.app().view().downloads().len();
        let refusal = plan_refusal(&*self);
        self.press(KeyCode::Enter).await;
        assert!(self.app().sheet().is_none(), "{refusal:?}");
        assert_eq!(self.app().view().downloads().len(), before + 1);
        assert_eq!(self.app().focus(), Focus::History);
        match self.download(before).of() {
            DownloadOf::Glob(started) => {
                assert_eq!(self.selected_glob().as_ref(), Some(started));
            }
            DownloadOf::Marked => {
                assert_eq!(self.app().view().history_at(), HistoryAt::Marked);
            }
        }
    }
}

/// An app with nothing of its own: the driver, and the inputs sent to it.
pub struct Direct<S: PageSource> {
    pub(crate) driver: Driver<S>,
    /// Read before the driver is waited for, as an app's own events are.
    pub(crate) sent: VecDeque<Input>,
    pub(crate) fixture: Fixture<S>,
}

impl<S: PageSource> Direct<S> {
    pub(crate) fn new(fixture: Fixture<S>, config: Config<S>, viewport: Viewport) -> Self {
        Direct {
            driver: Driver::new(config, viewport),
            sent: VecDeque::new(),
            fixture,
        }
    }
}

impl<S: PageSource> Drive for Direct<S> {
    type Source = S;
    type Flow = Flow;

    fn on(fixture: Fixture<S>, config: Config<S>) -> Self {
        let viewport = Viewport {
            results: 27,
            history: 13,
            count_line: true,
        };
        Direct::new(fixture, config, viewport)
    }

    fn fixture(&self) -> &Fixture<S> {
        &self.fixture
    }

    fn driver(&self) -> &Driver<S> {
        &self.driver
    }

    fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    fn send_key(&mut self, key: Key) {
        self.sent.push_back(Input::Key {
            key,
            held: Held::No,
            selected: Selected::Nothing,
        });
    }

    async fn step(&mut self) -> Step<Flow> {
        let input = match self.sent.pop_front() {
            Some(input) => input,
            None => self.driver.next_input().await,
        };
        Step {
            input: input_name(&input),
            flow: self.driver.apply(input),
        }
    }

    fn nothing_ready(&mut self) -> bool {
        self.sent.is_empty() && self.driver.next_input().now_or_never().is_none()
    }

    fn feed(&mut self, input: Input) -> Flow {
        self.driver.apply(input)
    }
}
