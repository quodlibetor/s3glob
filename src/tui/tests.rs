//! The layout, the keys, and the query state machine: one test per row
//! of ARCHITECTURE.md § TUI § Queries' transition table, with an
//! exhaustiveness guard over (phase, input, guard case). Each drives a
//! `Screen` and its `Driver` through the real `next_input` and `apply` over a
//! `Session` on a `Cache` over the fake keyspace, on a paused tokio clock. The
//! mouse's are in [`mouse`], what the wheel leaves behind in [`wheel`], the
//! downloads' in [`download`] and the marked files' in [`marks`].

mod download;
mod marks;
mod mouse;
mod wheel;

use std::collections::BTreeSet;
use std::io;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use aws_sdk_s3::primitives::DateTime;
use futures::FutureExt as _;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers, MouseEvent, MouseEventKind,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::clipboard;
use super::driver::{self, Config, DEBOUNCE, Finished, Matched, Phase, PhaseView};
use super::input::{
    HasMarks, Hint, HistoryAt, KEY_CLASSES, KeyClass, KeyOutcome, LiveDownload, Pane, Panes, Quit,
    ResultsAt, ResultsShow, StoredFocus, Then, handle_key, hints,
};
use super::key::Key;
use super::keys;
use super::keys::tests::event_of;
use super::limit::LimitBox;
use super::line_edit::LineBox;
use super::marks::Marking;
use super::render::{TextSelection, draw};
use super::screen::{Flow, Input, Screen};
use super::scroll::{Move, Scroll};
use super::sheet::StartRequest;
use super::state::{App, Focus, LimitShown};
use super::stop::{Stop, StopSignal};
use crate::cache::Cache;
use crate::download::fake::FakeS3;
use crate::glob_matcher::{GlobOptions, PrefixLimit, PrefixResult};
use crate::listing::fake::{FakeKeyspace, FakeRequest};
use crate::listing::parked::Parked;
use crate::listing::{PageRequest, PageSource};
use crate::run_control::{ErrorPolicy, Lost};
use crate::session::{
    Clock, CoverageReport, Failure, ListedAt, Partial, QueryEvent, RunState, TerminalStatus,
};
use s3glob::object::S3Object;

const WIDTH: u16 = 120;
const HEIGHT: u16 = 36;

// ---------------------------------------------------------------------
// Rendering helpers
// ---------------------------------------------------------------------

fn render_at(app: &App, now: ListedAt) -> Buffer {
    render_wide(app, now, WIDTH)
}

fn render_wide(app: &App, now: ListedAt, width: u16) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(width, HEIGHT)).unwrap();
    terminal
        .draw(|frame| draw(frame, app, TextSelection::default(), now))
        .unwrap();
    terminal.backend().buffer().clone()
}

fn render(app: &App) -> Buffer {
    render_at(app, at(0))
}

fn cell(buf: &Buffer, x: u16, y: u16) -> &str {
    buf[(x, y)].symbol()
}

fn row(buf: &Buffer, y: u16) -> String {
    (0..buf.area.width).map(|x| cell(buf, x, y)).collect()
}

/// The column where `needle` starts on row `y`.
fn column_of(buf: &Buffer, y: u16, needle: &str) -> u16 {
    let line = row(buf, y);
    let byte = line
        .find(needle)
        .unwrap_or_else(|| panic!("{needle:?} not on row {y}: {line:?}"));
    u16::try_from(line[..byte].chars().count()).unwrap()
}

fn at(secs: u64) -> ListedAt {
    ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
}

/// A search's results on their first row, or with none.
const NO_ROWS: Panes = Panes {
    results_at: ResultsAt::FirstRow,
    results: ResultsShow::Search,
    history: HistoryAt::Query,
};

fn press_key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

/// The key that `event`, a press, is.
fn pressed(event: KeyEvent) -> Key {
    keys::key(&event).unwrap()
}

/// The release of `code`, which some terminals report.
fn released(code: KeyCode) -> Event {
    Event::Key(KeyEvent {
        code,
        modifiers: KeyModifiers::NONE,
        kind: KeyEventKind::Release,
        state: KeyEventState::NONE,
    })
}

fn press(app: &mut App, code: KeyCode) -> KeyOutcome {
    press_event(app, press_key(code))
}

/// A key in an app with no query, so with no limit control.
fn press_event(app: &mut App, key: KeyEvent) -> KeyOutcome {
    handle_key(
        &mut app.focus,
        &mut app.pattern,
        None,
        NO_ROWS,
        pressed(key),
    )
}

// ---------------------------------------------------------------------
// The layout and the keys
// ---------------------------------------------------------------------

#[test]
fn the_empty_layout_puts_download_beside_the_pattern_and_history_beside_results() {
    let buf = render(&App::new("bkt".to_owned()));

    // The pattern box spans rows 0..=2 from the left edge; it has focus, so
    // it is thick. The Download button starts in the next column and spans
    // the same rows, ending at the right edge.
    assert_eq!(column_of(&buf, 0, "Pattern"), 2);
    let pattern_right = column_of(&buf, 0, "┓");
    assert_eq!(cell(&buf, 0, 2), "┗");
    assert_eq!(cell(&buf, pattern_right, 2), "┛");
    let button_left = pattern_right + 1;
    assert_eq!(cell(&buf, button_left, 0), "┌");
    assert_eq!(cell(&buf, button_left, 2), "└");
    assert_eq!(cell(&buf, WIDTH - 1, 0), "┐");
    assert_eq!(cell(&buf, WIDTH - 1, 2), "┘");
    let label = column_of(&buf, 1, "Download");
    assert!(label > button_left && label + 8 < WIDTH - 1, "{label}");
    assert_eq!(column_of(&buf, 1, "s3://bkt/"), 1);

    // Results and history share the next row; history is the right pane.
    let results = column_of(&buf, 3, "Results");
    let history = column_of(&buf, 3, "History");
    assert!(results < history, "{results} {history}");
    assert!(row(&buf, 4).contains("Type a glob to list s3://bkt/"));
    assert!(row(&buf, 4).contains("No queries yet"));
    assert!(column_of(&buf, 4, "No queries yet") > history - 2);

    // The status block is the last four rows: its status line has the state
    // on the left and the cache on the right, then the key hints.
    assert_eq!(column_of(&buf, HEIGHT - 4, "s3://bkt"), 2);
    let status = row(&buf, HEIGHT - 3);
    assert!(status.starts_with("│type a glob"), "{status:?}");
    assert!(
        status.ends_with("cache 0 B · not listed yet│"),
        "{status:?}"
    );
    assert!(row(&buf, HEIGHT - 2).contains("Ctrl-C quit"));
}

#[test]
fn tab_moves_focus_to_download_and_back_and_the_border_follows() {
    let mut app = App::new("bkt".to_owned());
    let thick_corners = |app: &App| {
        let buf = render(app);
        let button_left = WIDTH - 12;
        (cell(&buf, 0, 0) == "┏", cell(&buf, button_left, 0) == "┏")
    };
    assert_eq!(thick_corners(&app), (true, false));

    assert_eq!(press(&mut app, KeyCode::Tab), KeyOutcome::Nothing);
    assert_eq!(app.focus(), Focus::Download);
    assert_eq!(thick_corners(&app), (false, true));

    press(&mut app, KeyCode::BackTab);
    assert_eq!(app.focus(), Focus::Pattern);
    assert_eq!(thick_corners(&app), (true, false));

    // The arrows cross only at the pattern's end; inside it they move the
    // cursor.
    press(&mut app, KeyCode::Char('a'));
    press(&mut app, KeyCode::Left);
    press(&mut app, KeyCode::Right);
    assert_eq!(app.focus(), Focus::Pattern);
    press(&mut app, KeyCode::Right);
    assert_eq!(app.focus(), Focus::Download);
    press(&mut app, KeyCode::Left);
    assert_eq!(app.focus(), Focus::Pattern);
    assert_eq!(app.pattern.value(), "a");
}

#[test]
fn q_is_text_in_the_pattern_and_quits_elsewhere_and_ctrl_c_always_quits() {
    let mut app = App::new("bkt".to_owned());
    assert_eq!(press(&mut app, KeyCode::Char('q')), KeyOutcome::Edited);
    assert_eq!(app.pattern.value(), "q");
    let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    assert_eq!(press_event(&mut app, ctrl_c), KeyOutcome::Quit(Quit::Now));
    assert_eq!(app.pattern.value(), "q");

    press(&mut app, KeyCode::Tab);
    assert_eq!(
        press(&mut app, KeyCode::Char('q')),
        KeyOutcome::Quit(Quit::Ask)
    );
}

#[test]
fn a_long_wide_pattern_keeps_the_cursor_inside_the_box() {
    let mut terminal = Terminal::new(TestBackend::new(30, HEIGHT)).unwrap();
    let mut app = App::new("b".to_owned());
    for c in "日本語のパターンはとても長いです".chars() {
        press(&mut app, KeyCode::Char(c));
    }
    terminal
        .draw(|frame| draw(frame, &app, TextSelection::default(), at(0)))
        .unwrap();
    let pattern_right = 30 - 12 - 1;
    let cursor = terminal.get_cursor_position().unwrap();
    assert!(cursor.x < pattern_right, "{cursor:?}");
    let buf = terminal.backend().buffer().clone();
    // The last character typed is visible, just before the cursor.
    let text: String = (0..pattern_right)
        .map(|x| buf[(x, 1)].symbol().to_owned())
        .collect();
    assert!(text.contains("す"), "{text:?}");
    assert_eq!(cursor.x, column_of_in(&text, "す") + 2);
}

/// The column of `needle` in `text`, counting each cell once.
fn column_of_in(text: &str, needle: &str) -> u16 {
    let byte = text.find(needle).unwrap();
    // Each wide character takes two cells: itself and an empty cell.
    u16::try_from(text[..byte].chars().count()).unwrap()
}

// ---------------------------------------------------------------------
// The harness
// ---------------------------------------------------------------------

/// Listing times the cache and the status line read.
struct TestClock(AtomicU64);

impl Clock for TestClock {
    fn now(&self) -> ListedAt {
        at(self.0.load(Ordering::SeqCst))
    }
}

fn glob_options(max_prefixes: usize) -> GlobOptions {
    GlobOptions {
        delimiter: '/',
        cross_delim: false,
        max_prefixes: NonZeroUsize::new(max_prefixes).unwrap(),
        min_prefixes: 0,
        max_parallelism: 4,
    }
}

const KEYS: [&str; 4] = ["foo/a", "foo/b", "foo/c", "bar/x"];

struct Harness<S: PageSource> {
    screen: Screen<S>,
    keys: UnboundedSender<io::Result<Event>>,
    events: UnboundedReceiver<io::Result<Event>>,
    stop: UnboundedSender<Stop>,
    stops: UnboundedReceiver<Stop>,
    clock: Arc<TestClock>,
    cache: Arc<Cache<S>>,
    /// What downloads come from.
    s3: FakeS3,
}

/// What one step woke for, and what the loop does next.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Step {
    input: &'static str,
    flow: Flow,
}

fn input_name(input: &Input) -> &'static str {
    match input {
        Input::Stop(_) => "stop",
        Input::Terminal(Event::Key(_)) => "key",
        Input::Terminal(Event::Mouse(_)) => "mouse",
        Input::Terminal(_) => "terminal",
        Input::TerminalEnded => "terminal_ended",
        Input::TerminalError(_) => "terminal_error",
        Input::Driver(driver::Input::Deadline) => "deadline",
        Input::Driver(driver::Input::Query(QueryEvent::Matches(_))) => "matches",
        Input::Driver(driver::Input::Query(QueryEvent::ListingFailed { .. })) => "listing_failed",
        Input::Driver(driver::Input::Query(QueryEvent::LimitReached(_))) => "limit_reached",
        Input::Driver(driver::Input::StreamEnded) => "stream_ended",
        Input::Driver(driver::Input::Finished(_)) => "finished",
        Input::Driver(driver::Input::Progress) => "progress",
        Input::Driver(driver::Input::Tick) => "tick",
        Input::Driver(
            driver::Input::Key { .. }
            | driver::Input::Press
            | driver::Input::Click(_)
            | driver::Input::Wheel { .. }
            | driver::Input::Viewport(_)
            | driver::Input::Other,
        ) => unreachable!("the driver doesn't wait for these"),
    }
}

impl Harness<FakeKeyspace> {
    fn fake(keys: &[&str], page_size: usize) -> (Self, FakeKeyspace) {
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
    ) -> (Self, FakeKeyspace) {
        let fake = FakeKeyspace::new(keys.iter().map(|k| (*k).to_owned()), page_size);
        (Self::over(fake.clone(), glob_options, error_policy), fake)
    }
}

/// `foo/` keys, one per page: every page of a `foo/` listing after its
/// first parks.
fn park_late_foo(request: &PageRequest, _n: usize) -> bool {
    request.prefix == "foo/" && request.max_keys.is_none() && request.position.is_some()
}

impl Harness<Parked> {
    fn parked() -> (Self, FakeKeyspace, Arc<AtomicUsize>, CancellationToken) {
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
}

/// `p/` pages of a recursive listing from this one on park.
const PARK_AT: usize = 5;

fn park_late_p(request: &PageRequest, n: usize) -> bool {
    request.prefix == "p/"
        && request.delimiter.is_none()
        && request.max_keys.is_none()
        && n >= PARK_AT
}

/// 100 `p/` keys, one per page, as the daemon's tests have them: `p/**`
/// lists them recursively, sends its first pages' matches, then parks.
fn parked_p() -> (Harness<Parked>, Arc<AtomicUsize>, CancellationToken) {
    let keys: Vec<String> = (0..100).map(|i| format!("p/{i:03}")).collect();
    let fake = FakeKeyspace::new(keys, 1);
    let (parked, reached, release) = Parked::new(&fake, park_late_p);
    (
        Harness::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing),
        reached,
        release,
    )
}

fn p_keys(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("p/{i:03}")).collect()
}

/// A harness over `parked_p` brought to `kind` through real inputs. In
/// `Running`, `p/**` is parked; in `Ending` and `Ended`, the query was
/// `p/00?`. `Ending` lasts until the next step reads its finish, and a key
/// sent first is read first.
async fn in_phase(kind: PhaseKind) -> (Harness<Parked>, CancellationToken) {
    let (mut h, reached, release) = parked_p();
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

impl<S: PageSource> Harness<S> {
    fn over(source: S, glob_options: GlobOptions, error_policy: ErrorPolicy) -> Self {
        Self::starting_with(source, "", glob_options, error_policy)
    }

    /// A harness whose pattern box starts as `glob`.
    fn starting_with(
        source: S,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        Self::in_bucket("bkt", source, glob, glob_options, error_policy)
    }

    fn in_bucket(
        bucket: &str,
        source: S,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        let cache = |clock| Cache::new(source, clock);
        Self::with_cache(bucket, cache, glob, glob_options, error_policy)
    }

    /// A harness over the cache that `cache` makes with its clock.
    fn with_cache(
        bucket: &str,
        cache: impl FnOnce(Arc<dyn Clock>) -> Cache<S>,
        glob: &str,
        glob_options: GlobOptions,
        error_policy: ErrorPolicy,
    ) -> Self {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let cache = Arc::new(cache(Arc::clone(&clock) as Arc<dyn Clock>));
        let s3 = FakeS3::default();
        let screen = Screen::new(
            Arc::clone(&cache),
            Config {
                bucket: bucket.to_owned(),
                objects: s3.bucket(),
                max_parallelism: 8,
                glob: glob.to_owned(),
                glob_options,
                error_policy,
            },
            clipboard::Env::plain(),
            ratatui::layout::Size::new(WIDTH, HEIGHT),
        );
        let (keys, events) = unbounded();
        let (stop, stops) = unbounded();
        Harness {
            screen,
            keys,
            events,
            stop,
            stops,
            clock,
            cache,
            s3,
        }
    }

    fn app(&self) -> &App {
        self.screen.app()
    }

    fn send(&self, event: Event) {
        self.keys.unbounded_send(Ok(event)).unwrap();
    }

    fn key(&self, code: KeyCode) {
        self.send(Event::Key(press_key(code)));
    }

    async fn step(&mut self) -> Step {
        let input = self
            .screen
            .next_input(&mut self.events, &mut self.stops)
            .await;
        let name = input_name(&input);
        let flow = self.screen.apply(input).unwrap();
        Step { input: name, flow }
    }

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

    /// Whether a step is ready now, without letting time pass.
    fn nothing_ready(&mut self) -> bool {
        self.screen
            .next_input(&mut self.events, &mut self.stops)
            .now_or_never()
            .is_none()
    }

    /// Type each character, one step each.
    async fn type_text(&mut self, text: &str) {
        for c in text.chars() {
            self.key(KeyCode::Char(c));
            assert_eq!(self.step().await.input, "key");
        }
    }

    async fn press(&mut self, code: KeyCode) -> Step {
        self.key(code);
        self.step().await
    }

    async fn backspaces(&mut self, n: usize) {
        for _ in 0..n {
            assert_eq!(self.press(KeyCode::Backspace).await.input, "key");
        }
    }

    /// Type `pattern`, let the debounce pass, and run the query to its end.
    async fn list(&mut self, pattern: &str) {
        self.type_text(pattern).await;
        self.run_to_end().await;
    }

    async fn run_to_end(&mut self) {
        self.step_until(|h| phase(h) == "Ended" && !h.app().view.typing())
            .await;
    }

    fn screen(&self) -> Buffer {
        let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
        let now = self.clock.now();
        terminal.draw(|frame| self.screen.draw(frame, now)).unwrap();
        terminal.backend().buffer().clone()
    }

    fn status(&self) -> String {
        row(&self.screen(), HEIGHT - 3)
    }

    fn results_title(&self) -> String {
        row(&self.screen(), 3)
    }

    fn row_keys(&self) -> Vec<String> {
        self.app()
            .view
            .rows()
            .map(|r| r.items().iter().map(PrefixResult::key).collect())
            .unwrap_or_default()
    }

    /// The session's history as the driver last read it, newest first:
    /// each entry's glob and state.
    fn history(&self) -> Vec<(&str, RunState)> {
        self.app()
            .view
            .history()
            .iter()
            .map(|e| (e.glob(), e.state()))
            .collect()
    }

    /// Every finish has been applied: none is pending and the current
    /// query, if any, has ended. Replaces 012's wait on the log's length.
    fn settled(&self) -> bool {
        self.screen.driver().finishing() == 0 && !matches!(phase(self), "Running" | "Ending")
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
}

fn phase<S: PageSource>(h: &Harness<S>) -> &'static str {
    phase_name(h.app().view.phase())
}

fn phase_name(phase: &Phase) -> &'static str {
    match phase {
        Phase::Idle => "Idle",
        Phase::Running(_) => "Running",
        Phase::Ending(_) => "Ending",
        Phase::Ended(_) => "Ended",
    }
}

const CANCELLED: RunState = RunState::Incomplete(Partial::Cancelled);
const FAILED: RunState = RunState::Incomplete(Partial::Failed);

// ---------------------------------------------------------------------
// The acceptance criterion
// ---------------------------------------------------------------------

/// Rows 6, 16 and 17.
#[tokio::test(start_paused = true)]
async fn typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys() {
    let (mut h, fake) = Harness::fake(&KEYS, 1);
    h.type_text("foo/*").await;
    let typed = Instant::now();
    assert_eq!(phase(&h), "Idle");
    assert!(h.status().starts_with("│…"), "{}", h.status());
    assert!(fake.requests().is_empty());

    assert_eq!(h.step().await.input, "deadline");
    assert_eq!(typed.elapsed(), DEBOUNCE);
    assert_eq!(phase(&h), "Running");
    let seen = h.step_until(|h| phase(h) == "Ended").await;
    assert_eq!(seen.last(), Some(&"finished"), "{seen:?}");
    assert!(seen.contains(&"stream_ended"), "{seen:?}");
    assert!(
        seen.ends_with(&["stream_ended", "finished"]),
        "the stream ends, then its finish: {seen:?}"
    );

    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    let screen = h.screen();
    assert!(
        row(&screen, 3).contains("Results: foo/* · 3 "),
        "{}",
        row(&screen, 3)
    );
    assert!(row(&screen, 4).contains("0B foo/a"), "{}", row(&screen, 4));
    assert!(h.status().starts_with("│3 matches · 0 B"), "{}", h.status());
    assert!(h.status().contains("listed just now"), "{}", h.status());
    assert_eq!(h.history(), [("foo/*", RunState::Complete)]);
}

/// Rows 8 and 21: the old query has sent its first pages' matches, which
/// the TUI has not read, and is parked on a later page; the refinement
/// supersedes it, none of those matches reach the rows, and it ends
/// cancelled.
#[tokio::test(start_paused = true)]
async fn a_refining_key_cancels_the_running_query_and_issues_the_next() {
    let (mut h, reached, release) = parked_p();
    h.type_text("p/**").await;
    assert_eq!(h.step().await.input, "deadline");
    h.until_parked(&reached, 1).await;
    h.backspaces(2).await;
    h.type_text("00?").await;
    tokio::time::advance(DEBOUNCE).await;
    assert_eq!(h.step().await.input, "deadline");
    assert_eq!(
        h.screen.driver().finishing(),
        1,
        "the old handle went to finishing"
    );
    assert!(h.app().view.rows().is_none(), "{:?}", h.row_keys());
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys(), p_keys(0..10));
    let new_owner = h.app().view.rows().unwrap().owner();
    assert_eq!(h.app().view.phase().id(), Some(new_owner));
    h.step_until(Harness::settled).await;
    assert_eq!(
        h.history(),
        [("p/00?", RunState::Complete), ("p/**", CANCELLED)]
    );

    // In `Ending`, the refinement is issued and the old finish, already in
    // flight, becomes another's.
    let (mut e, _release) = in_phase(PhaseKind::Ending).await;
    e.backspaces(1).await;
    e.type_text("1").await;
    tokio::time::advance(DEBOUNCE).await;
    assert_eq!(e.step().await.input, "deadline");
    assert_eq!(phase(&e), "Running");
    assert_eq!(e.app().view.phase().pattern(), Some("p/001"));
    e.run_to_end().await;
    e.step_until(Harness::settled).await;
    assert_eq!(e.row_keys(), ["p/001"]);
    assert_eq!(
        e.history(),
        [("p/001", RunState::Complete), ("p/00?", RunState::Complete)]
    );
}

/// Row 19.
#[tokio::test(start_paused = true)]
async fn a_parse_error_shows_in_the_status_line_and_keeps_the_results() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    h.type_text("{").await;
    h.run_to_end().await;
    assert_eq!(
        h.history(),
        [("foo/*", RunState::Complete)],
        "a parse error never reaches the history"
    );
    assert!(h.status().starts_with("│parse error: "), "{}", h.status());
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    assert!(
        h.results_title().contains("previous results: foo/* "),
        "{}",
        h.results_title()
    );
    // The error stays while the person keeps typing.
    h.type_text("x").await;
    assert!(h.status().starts_with("│parse error: "), "{}", h.status());
}

/// Row 38: a glob the TUI starts with is in the box, cursor at its end,
/// and is issued before any key or the debounce.
#[tokio::test(start_paused = true)]
async fn a_startup_glob_is_issued_at_once() {
    let fake = FakeKeyspace::new(KEYS.iter().map(|k| (*k).to_owned()), 10);
    let mut h = Harness::starting_with(fake, "foo/?", glob_options(10_000), ErrorPolicy::KeepGoing);
    assert_eq!(h.app().pattern.value(), "foo/?");
    assert_eq!(h.app().pattern.cursor(), "foo/?".len());
    assert_eq!(h.app().focus(), Focus::Pattern);
    assert_eq!(phase(&h), "Running", "before any input");
    assert!(!h.app().view.typing(), "no debounce is waiting");
    assert_eq!(h.history(), [("foo/?", RunState::Listing)]);
    let seen = h.step_until(|h| phase(h) == "Ended").await;
    assert!(
        !seen.contains(&"key") && !seen.contains(&"deadline"),
        "{seen:?}"
    );
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    assert_eq!(h.history(), [("foo/?", RunState::Complete)]);
}

/// Row 38: a startup glob that does not parse is in the box with the
/// parse error showing, as if it had been typed.
#[tokio::test(start_paused = true)]
async fn an_invalid_startup_glob_shows_its_parse_error() {
    let fake = FakeKeyspace::new(KEYS.iter().map(|k| (*k).to_owned()), 10);
    let mut h = Harness::starting_with(fake, "{", glob_options(10_000), ErrorPolicy::KeepGoing);
    h.run_to_end().await;
    assert_eq!(h.app().pattern.value(), "{");
    assert!(h.status().starts_with("│parse error: "), "{}", h.status());
    assert_eq!(h.history(), [], "a parse error never reaches the history");
}

/// Row 9: a refinement served from the cache shows the age of what it was
/// served from.
#[tokio::test(start_paused = true)]
async fn a_cache_hit_shows_its_listing_age() {
    let (mut h, fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    assert!(h.status().contains("listed just now"), "{}", h.status());
    let requests = fake.requests().len();
    h.clock.0.store(1180, Ordering::SeqCst);
    h.backspaces(1).await;
    h.list("a*").await;
    assert_eq!(h.app().pattern.value(), "foo/a*");
    assert_eq!(h.row_keys(), ["foo/a"]);
    assert_eq!(fake.requests().len(), requests, "a cache hit asks nothing");
    assert!(h.status().contains("listed 3m ago"), "{}", h.status());
}

// ---------------------------------------------------------------------
// The other rows
// ---------------------------------------------------------------------

/// Row 1, in every phase.
#[tokio::test(start_paused = true)]
async fn an_edit_arms_the_debounce_and_the_next_edit_resets_it() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    h.type_text("f").await;
    assert!(h.app().view.typing());
    tokio::time::advance(DEBOUNCE - Duration::from_millis(50)).await;
    h.type_text("oo/*").await;
    let last_edit = Instant::now();
    // The first deadline would have passed 50 ms after the second edit.
    assert!(h.nothing_ready());
    assert_eq!(h.step().await.input, "deadline");
    assert_eq!(last_edit.elapsed(), DEBOUNCE);
    assert_eq!(phase(&h), "Running");
    h.run_to_end().await;

    h.type_text("x").await;
    assert!(h.app().view.typing(), "an edit in Ended arms it");

    let (mut p, _fake, reached, _release) = Harness::parked();
    p.type_text("foo/*").await;
    assert_eq!(p.step().await.input, "deadline");
    p.until_parked(&reached, 1).await;
    p.type_text("x").await;
    assert_eq!(phase(&p), "Running");
    assert!(p.app().view.typing(), "an edit in Running arms it");

    let (mut e, _release) = in_phase(PhaseKind::Ending).await;
    e.type_text("x").await;
    assert_eq!(phase(&e), "Ending");
    assert!(e.app().view.typing(), "an edit in Ending arms it");
}

/// Rows 2, 3 and 4.
#[tokio::test(start_paused = true)]
async fn an_edit_that_empties_the_pattern_clears_the_results() {
    // Ended (and Idle: the edits on the way down do nothing more).
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    h.backspaces(5).await;
    assert_eq!(phase(&h), "Idle");
    assert!(h.app().view.rows().is_none());
    assert!(!h.app().view.typing());
    h.type_text("x").await;
    h.backspaces(1).await;
    assert!(!h.app().view.typing(), "an edit to empty in Idle disarms");

    // Running: the query is cancelled and finished.
    let (mut p, _fake, reached, _release) = Harness::parked();
    p.type_text("foo/*").await;
    assert_eq!(p.step().await.input, "deadline");
    p.until_parked(&reached, 1).await;
    p.backspaces(5).await;
    assert_eq!(phase(&p), "Idle");
    assert_eq!(p.screen.driver().finishing(), 1);
    p.step_until(Harness::settled).await;
    assert_eq!(p.history(), [("foo/*", CANCELLED)]);
    assert!(p.app().view.rows().is_none());

    // Ending: its finish becomes another's.
    let (mut e, _fake) = Harness::fake(&KEYS, 10);
    e.type_text("foo/*").await;
    e.step_until(|e| phase(e) == "Ending").await;
    e.backspaces(5).await;
    assert_eq!(phase(&e), "Idle");
    e.step_until(Harness::settled).await;
    assert_eq!(phase(&e), "Idle");
    assert_eq!(e.history(), [("foo/*", RunState::Complete)]);
    assert!(e.app().view.rows().is_none());
}

/// Row 5, in every phase: a release, a cursor move and a key on the
/// button change no query.
#[tokio::test(start_paused = true)]
async fn keys_that_leave_the_text_alone_change_no_query() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    for code in [KeyCode::Char('a'), KeyCode::Tab] {
        h.send(released(code));
        h.step().await;
    }
    assert_eq!(h.app().pattern.value(), "");
    assert_eq!(h.app().focus(), Focus::Pattern, "a release acts never");
    assert!(!h.app().view.typing());

    h.list("foo/*").await;
    for code in [KeyCode::Left, KeyCode::Home, KeyCode::Tab, KeyCode::F(5)] {
        assert_eq!(h.press(code).await.flow, Flow::Continue);
    }
    assert_eq!(h.app().focus(), Focus::Download);
    assert_eq!(h.app().pattern.value(), "foo/*");
    assert!(!h.app().view.typing());
    assert_eq!(phase(&h), "Ended");
    assert_eq!(h.history(), [("foo/*", RunState::Complete)]);

    for kind in [PhaseKind::Running, PhaseKind::Ending] {
        let (mut p, _release) = in_phase(kind).await;
        let finishing = p.screen.driver().finishing();
        assert_eq!(p.press(KeyCode::Left).await.input, "key");
        assert_eq!(phase(&p), format!("{kind:?}"));
        assert!(!p.app().view.typing(), "{kind:?}");
        assert_eq!(p.screen.driver().finishing(), finishing, "{kind:?}");
    }
}

/// Row 7, in every phase that has an issued pattern.
#[tokio::test(start_paused = true)]
async fn a_deadline_on_the_issued_pattern_issues_nothing() {
    let (mut h, fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    let requests = fake.requests().len();
    h.type_text("x").await;
    h.backspaces(1).await;
    assert_eq!(h.step().await.input, "deadline");
    assert!(!h.app().view.typing());
    assert_eq!(phase(&h), "Ended");
    assert!(h.nothing_ready());
    assert_eq!(h.history(), [("foo/*", RunState::Complete)]);
    assert_eq!(fake.requests().len(), requests);

    let (mut p, _fake, reached, _release) = Harness::parked();
    p.type_text("foo/*").await;
    assert_eq!(p.step().await.input, "deadline");
    p.until_parked(&reached, 1).await;
    p.type_text("x").await;
    p.backspaces(1).await;
    tokio::time::advance(DEBOUNCE).await;
    assert_eq!(p.step().await.input, "deadline");
    assert_eq!(phase(&p), "Running");
    assert_eq!(
        p.screen.driver().finishing(),
        0,
        "the running query was kept"
    );

    // The deadline comes before the finish in the select, so it is read
    // while the query is still `Ending`.
    let (mut e, _release) = in_phase(PhaseKind::Ending).await;
    e.type_text("x").await;
    e.backspaces(1).await;
    tokio::time::advance(DEBOUNCE).await;
    assert_eq!(e.step().await.input, "deadline");
    assert_eq!(phase(&e), "Ending");
}

/// Rows 10 and 11: Enter issues at once, in every phase; on an empty
/// pattern (only ever `Idle`) it does nothing.
#[tokio::test(start_paused = true)]
async fn enter_issues_at_once_even_for_the_same_pattern() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    assert_eq!(h.press(KeyCode::Enter).await.input, "key");
    assert_eq!(phase(&h), "Idle", "Enter on an empty pattern does nothing");
    h.type_text("foo/*").await;
    h.press(KeyCode::Enter).await;
    assert_eq!(phase(&h), "Running");
    assert!(!h.app().view.typing());
    h.run_to_end().await;
    h.press(KeyCode::Enter).await;
    assert_eq!(phase(&h), "Running", "the same pattern again");
    assert_eq!(
        h.history(),
        [("foo/*", RunState::Listing)],
        "one entry per glob"
    );
    h.run_to_end().await;
    assert_eq!(h.history(), [("foo/*", RunState::Complete)]);

    let (mut p, _fake, reached, release) = Harness::parked();
    p.type_text("foo/*").await;
    p.press(KeyCode::Enter).await;
    p.until_parked(&reached, 1).await;
    p.press(KeyCode::Enter).await;
    assert_eq!(
        p.screen.driver().finishing(),
        1,
        "the old handle went to finishing"
    );
    release.cancel();
    p.run_to_end().await;
    p.step_until(Harness::settled).await;
    assert_eq!(
        p.history(),
        [("foo/*", RunState::Complete)],
        "the superseded run's cancel does not overwrite the newer run"
    );

    let (mut e, _release) = in_phase(PhaseKind::Ending).await;
    e.press(KeyCode::Enter).await;
    assert_eq!(phase(&e), "Running", "Enter in Ending");
}

/// Rows 12 and 13: the first pages' matches arrive while a later page is
/// parked; once released, the rest append. The next query's first match
/// replaces them.
#[tokio::test(start_paused = true)]
async fn the_first_matches_replace_the_rows_and_later_ones_append() {
    let (mut h, reached, release) = parked_p();
    h.type_text("p/**").await;
    h.step_until(|h| h.app().view.rows().is_some()).await;
    h.until_parked(&reached, 1).await;
    let first = h.row_keys();
    assert!(!first.is_empty() && first.len() < 100, "{first:?}");
    assert_eq!(first, p_keys(0..first.len()));
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys(), p_keys(0..100));
    let owner = h.app().view.rows().unwrap().owner();

    h.backspaces(2).await;
    h.type_text("09?").await;
    h.step_until(|h| h.app().view.rows().is_some_and(|r| r.owner() != owner))
        .await;
    h.run_to_end().await;
    assert_eq!(h.row_keys(), p_keys(90..100));
}

/// Rows 14 and 15.
#[tokio::test(start_paused = true)]
async fn listing_failures_and_the_limit_show_while_listing() {
    let (mut h, fake) = Harness::fake(&KEYS, 1);
    fake.fail_page("foo/", Some("/"), None, 1);
    h.type_text("foo/*").await;
    h.step_until(|h| {
        matches!(h.app().view.phase().view(), super::driver::PhaseView::Listing(p) if !p.failures.is_empty())
    })
    .await;
    assert!(h.status().contains("1 listing error"), "{}", h.status());

    let keys: Vec<String> = (0..5).map(|i| format!("d{i}/x")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut l, _fake) = Harness::fake_with(&keys, 10, glob_options(2), ErrorPolicy::KeepGoing);
    l.type_text("*/x").await;
    l.step_until(|l| {
        matches!(
            l.app().view.phase().view(),
            super::driver::PhaseView::Listing(_)
        ) && l.app().view.limit_hit()
    })
    .await;
    assert!(
        l.status()
            .starts_with("│listing · 0 matches · prefix limit "),
        "{}",
        l.status()
    );
}

/// The status line's size is the sum over every batch, of objects alone.
#[test]
fn matched_adds_up_batches_and_counts_prefixes_apart() {
    let object = |key: &str, size: i64| {
        PrefixResult::Object(S3Object {
            key: key.to_owned(),
            size,
            last_modified: DateTime::from_secs(0),
            etag: None,
            storage_class: None,
            checksum_algorithms: None,
            restore_status: None,
        })
    };
    let mut matched = Matched::default();
    matched.add(&[object("a", 5), PrefixResult::Prefix("b/".to_owned())]);
    matched.add(&[object("c", 7)]);
    assert_eq!(
        matched,
        Matched {
            objects: 2,
            prefixes: 1,
            bytes: 12
        }
    );
    assert_eq!(matched.total(), 3);
}

/// Row 17's other case.
#[tokio::test(start_paused = true)]
async fn a_query_with_no_matches_empties_the_results() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    h.backspaces(5).await;
    h.list("zzz/*").await;
    assert_eq!(h.row_keys(), Vec::<String>::new());
    assert!(
        h.results_title().contains("Results: zzz/* · 0 "),
        "{}",
        h.results_title()
    );
    assert!(h.status().starts_with("│0 matches"), "{}", h.status());
}

/// Row 18.
#[tokio::test(start_paused = true)]
async fn an_incomplete_query_says_why() {
    let (mut h, fake) = Harness::fake(&KEYS, 1);
    fake.fail_page("foo/", Some("/"), None, 1);
    h.list("foo/*").await;
    let status = h.status();
    assert!(
        status.contains("· incomplete · 1 listing error: "),
        "{status}"
    );
    assert!(
        h.results_title().contains("· incomplete"),
        "{}",
        h.results_title()
    );
    assert_eq!(h.history(), [("foo/*", FAILED)]);
}

/// Row 24, in every phase: a tick reads a stale cache size and changes
/// nothing else.
#[tokio::test(start_paused = true)]
async fn a_tick_refreshes_a_stale_cache_size_and_nothing_else() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    assert_eq!(h.app().cache_bytes, 0);
    h.list("foo/*").await;
    assert_eq!(h.app().cache_bytes, 0, "a finish only marks the size stale");
    assert_eq!(h.step().await.input, "tick");
    let stored = h.cache.stats().stored_bytes;
    assert!(stored > 0);
    assert_eq!(h.app().cache_bytes, stored);
    assert_eq!(phase(&h), "Ended");

    // A tick is applied directly: in `Ending` the finish is always ready
    // before it.
    for kind in PHASES {
        let (mut p, _release) = in_phase(kind).await;
        assert_eq!(
            p.screen.apply(Input::Driver(driver::Input::Tick)).unwrap(),
            Flow::Continue
        );
        assert_eq!(phase(&p), format!("{kind:?}"));
        assert!(!p.app().view.typing(), "{kind:?}");
    }
}

fn other_events() -> [Event; 3] {
    [
        Event::FocusGained,
        Event::FocusLost,
        Event::Paste("bar/*".to_owned()),
    ]
}

/// Row 26, in every phase.
#[tokio::test(start_paused = true)]
async fn other_terminal_events_change_nothing() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        let pattern = h.app().pattern.value().to_owned();
        let history = h.app().view.history().to_vec();
        for event in other_events() {
            h.send(event);
            assert_eq!(
                h.step().await,
                Step {
                    input: "terminal",
                    flow: Flow::Continue
                }
            );
        }
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert_eq!(h.app().pattern.value(), pattern);
        assert!(!h.app().view.typing());
        assert_eq!(h.app().view.history(), history);
    }
}

/// Row 27, in every phase.
#[tokio::test(start_paused = true)]
async fn ctrl_c_quits_from_the_download_button() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        h.press(KeyCode::Tab).await;
        assert_eq!(h.app().focus(), Focus::Download);
        h.send(Event::Key(KeyEvent::new(
            KeyCode::Char('c'),
            KeyModifiers::CONTROL,
        )));
        assert_eq!(h.step().await.flow, Flow::Quit, "{kind:?}");
    }
}

/// Row 27: dropping the driver at quit cancels the running query.
#[tokio::test(start_paused = true)]
async fn quitting_cancels_the_running_query() {
    let (mut h, fake, reached, release) = Harness::parked();
    h.type_text("foo/*").await;
    h.press(KeyCode::Enter).await;
    h.until_parked(&reached, 1).await;
    h.send(Event::Key(KeyEvent::new(
        KeyCode::Char('c'),
        KeyModifiers::CONTROL,
    )));
    assert_eq!(h.step().await.flow, Flow::Quit);
    drop(h);
    let requests = fake.requests().len();
    release.cancel();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fake.requests().len(), requests, "no page after the quit");
}

/// Row 28, in every phase.
#[tokio::test(start_paused = true)]
async fn the_input_ending_quits() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        h.keys.close_channel();
        assert_eq!(
            h.step().await,
            Step {
                input: "terminal_ended",
                flow: Flow::Quit
            },
            "{kind:?}"
        );
    }
}

/// Row 29, in every phase.
#[tokio::test(start_paused = true)]
async fn an_input_error_ends_the_loop_with_it() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        h.keys
            .unbounded_send(Err(io::Error::other("tty gone")))
            .unwrap();
        let input = h.screen.next_input(&mut h.events, &mut h.stops).await;
        let err = h.screen.apply(input).unwrap_err();
        assert_eq!(err.to_string(), "tty gone", "{kind:?}");
    }
}

/// Row 29a, in every phase: a stop is an error that says why, and is read
/// before a key already waiting.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_loop_with_its_reason() {
    let stops = [
        (Stop::Signal(StopSignal::Hangup), "stopped by SIGHUP"),
        (Stop::Signal(StopSignal::Interrupt), "stopped by SIGINT"),
        (Stop::Signal(StopSignal::Terminate), "stopped by SIGTERM"),
        (Stop::InputEnded, "the terminal's input ended"),
    ];
    for (stop, says) in stops {
        for kind in PHASES {
            let (mut h, _release) = in_phase(kind).await;
            h.key(KeyCode::Char('x'));
            h.stop.unbounded_send(stop).unwrap();
            let input = h.screen.next_input(&mut h.events, &mut h.stops).await;
            let err = h.screen.apply(input).unwrap_err();
            assert_eq!(err.to_string(), says, "{kind:?}");
        }
    }
}

/// Row 21, in every phase: another query's finish changes neither the
/// phase nor the rows, and the TUI keeps no history of its own: the
/// session recorded that run. It is applied directly, since the phase a
/// real superseded finish lands in depends on scheduling.
#[tokio::test(start_paused = true)]
async fn another_querys_finish_changes_neither_the_phase_nor_the_rows() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        let rows = h.row_keys();
        let history = h.app().view.history().to_vec();
        let other = Finished::sample(TerminalStatus::Cancelled {
            report: CoverageReport::default(),
        });
        assert_eq!(
            h.screen
                .apply(Input::Driver(driver::Input::Finished(other)))
                .unwrap(),
            Flow::Continue
        );
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert_eq!(h.row_keys(), rows, "{kind:?}");
        assert_eq!(h.app().view.history(), history, "{kind:?}");
    }
}

// ---------------------------------------------------------------------
// Focus and scrolling (task 013)
// ---------------------------------------------------------------------

/// Fails to compile when `Focus` gains a variant; add it to `Focus::ALL`.
fn focus_index(focus: Focus) -> usize {
    match focus {
        Focus::Pattern => 0,
        Focus::Download => 1,
        Focus::Limit => 2,
        Focus::Results => 3,
        Focus::History => 4,
    }
}

const LIMIT_SHOWN: [LimitShown; 2] = [LimitShown::No, LimitShown::Yes];

fn small(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// The limit control of a query that stopped at 5 with 6 found, holding
/// `text` with the cursor moved left from the end `left` times.
fn limit_box(text: &str, left: usize) -> LimitBox {
    let mut limit = LimitBox::new(PrefixLimit::at(small(5), "*", 6));
    limit.apply(&pressed(KeyEvent::new(
        KeyCode::Char('u'),
        KeyModifiers::CONTROL,
    )));
    for c in text.chars() {
        limit.apply(&pressed(press_key(KeyCode::Char(c))));
    }
    for _ in 0..left {
        limit.apply(&pressed(press_key(KeyCode::Left)));
    }
    assert_eq!(limit.text().value(), text);
    limit
}

/// 011's deferral: Shift-Tab is `prev`, which undoes `next`, and visits
/// every control shown; Tab follows `next` until the results, where it
/// picks. The limit control is in the order only while it is shown.
#[test]
fn focus_cycle_visits_every_control_and_shift_tab_reverses_it() {
    use Focus as F;
    for (i, focus) in Focus::ALL.into_iter().enumerate() {
        assert_eq!(focus_index(focus), i, "Focus::ALL is in Tab order");
    }
    for (shown, want_tab, want_back) in [
        (
            LimitShown::No,
            vec![F::Download, F::Results, F::Results],
            vec![F::Download, F::Pattern, F::History, F::Results],
        ),
        (
            LimitShown::Yes,
            vec![F::Download, F::Limit, F::Results, F::Results],
            vec![F::Limit, F::Download, F::Pattern, F::History, F::Results],
        ),
    ] {
        for focus in Focus::ALL {
            if focus == F::Limit && shown == LimitShown::No {
                continue;
            }
            assert_eq!(focus.next(shown).prev(shown), focus, "{shown:?}");
            assert_eq!(focus.prev(shown).next(shown), focus, "{shown:?}");
        }
        let mut limit = match shown {
            LimitShown::Yes => Some(limit_box("50", 0)),
            LimitShown::No => None,
        };
        let mut focus = StoredFocus::new(F::Pattern);
        let mut pattern = LineBox::default();
        let mut press = |focus: &mut StoredFocus, code| {
            let key = press_key(code);
            let outcome = handle_key(focus, &mut pattern, limit.as_mut(), NO_ROWS, pressed(key));
            (focus.get(shown), outcome)
        };
        let mut tab = Vec::new();
        for _ in &want_tab {
            let from = focus.get(shown);
            let (at, outcome) = press(&mut focus, KeyCode::Tab);
            tab.push(at);
            let want = match from {
                F::Results => KeyOutcome::Pick(Then::Run),
                F::Pattern | F::Download | F::Limit | F::History => KeyOutcome::Nothing,
            };
            assert_eq!(outcome, want, "{shown:?} {from:?}");
        }
        assert_eq!(tab, want_tab, "{shown:?}");
        let mut back = Vec::new();
        for _ in &want_back {
            let (at, outcome) = press(&mut focus, KeyCode::BackTab);
            back.push(at);
            assert_eq!(outcome, KeyOutcome::Nothing);
        }
        assert_eq!(back, want_back, "{shown:?}");
        focus = StoredFocus::new(F::History);
        assert_eq!(
            press(&mut focus, KeyCode::Tab),
            (F::Pattern, KeyOutcome::Nothing),
            "Tab from the history wraps to the pattern box"
        );
    }
}

/// Forty keys `k/00`..`k/39`, more than the results pane holds.
fn forty_keys() -> Vec<String> {
    (0..40).map(|i| format!("k/{i:02}")).collect()
}

/// The first row inside the results pane.
const RESULTS_TOP: u16 = 4;
/// The results pane's rows at 120x36: 36 less the pattern (3), the status
/// block (4) and the pane's borders (2).
const RESULTS_ROWS: u16 = 27;

/// The key on each results row of `buf`, or the row's text if none.
fn results_rows(buf: &Buffer) -> Vec<String> {
    (RESULTS_TOP..RESULTS_TOP + RESULTS_ROWS)
        .map(|y| {
            let line = row(buf, y);
            let inner: String = line.chars().skip(1).take(78).collect();
            inner
                .split_whitespace()
                .last()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// The results row drawn reversed, if any.
fn selected_row(buf: &Buffer) -> Option<u16> {
    (RESULTS_TOP..RESULTS_TOP + RESULTS_ROWS).find(|&y| {
        buf[(5, y)]
            .modifier
            .contains(ratatui::style::Modifier::REVERSED)
    })
}

/// Row 30 for the results: each move key, the view following, and the
/// "… and N more" line counting only the rows below the view.
#[tokio::test(start_paused = true)]
async fn the_results_scroll_and_the_more_line_counts_only_rows_below() {
    let keys = forty_keys();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut h, _fake) = Harness::fake(&keys, 10);
    h.list("k/??").await;
    let more = |h: &Harness<FakeKeyspace>| {
        row(&h.screen(), RESULTS_TOP + RESULTS_ROWS - 1)
            .split("… and ")
            .nth(1)
            .and_then(|r| r.split(' ').next().map(str::to_owned))
    };
    let first_shown = |h: &Harness<FakeKeyspace>| results_rows(&h.screen())[0].clone();
    // Unfocused: from the top, no selection drawn, 26 rows and the count
    // of the 14 below.
    assert_eq!(first_shown(&h), "k/00");
    assert_eq!(more(&h).as_deref(), Some("14"));
    assert_eq!(selected_row(&h.screen()), None);

    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    assert_eq!(h.app().focus(), Focus::Results);
    assert_eq!(selected_row(&h.screen()), Some(RESULTS_TOP));

    let mut moves = Vec::new();
    for (code, selected, first, below) in [
        // End: the last row, drawn at the bottom; nothing below.
        (KeyCode::End, 39, "k/13", None),
        (KeyCode::Home, 0, "k/00", Some("14")),
        (KeyCode::Char('j'), 1, "k/00", Some("14")),
        (KeyCode::Down, 2, "k/00", Some("14")),
        // A page is the height less one; the view moves only as far as
        // it must.
        (KeyCode::PageDown, 28, "k/03", Some("11")),
        (KeyCode::Char('k'), 27, "k/03", Some("11")),
        (KeyCode::Up, 26, "k/03", Some("11")),
        (KeyCode::PageUp, 0, "k/00", Some("14")),
    ] {
        assert_eq!(h.press(code).await.input, "key");
        let scroll = h.app().view.results_scroll();
        moves.push((code, scroll.selected, first_shown(&h), more(&h)));
        let at = selected_row(&h.screen()).unwrap();
        assert_eq!(
            results_rows(&h.screen())[usize::from(at - RESULTS_TOP)],
            format!("k/{selected:02}"),
            "{code:?}"
        );
        assert_eq!(
            (scroll.selected, first_shown(&h), more(&h)),
            (selected, first.to_owned(), below.map(str::to_owned)),
            "{code:?}"
        );
    }
    assert_eq!(moves.len(), 8);
}

/// 26 rows of 100 `p/` keys fit; pages from the 41st park, so forty rows
/// arrive first.
fn park_from_41st(request: &PageRequest, n: usize) -> bool {
    request.prefix == "p/" && request.delimiter.is_none() && request.max_keys.is_none() && n >= 40
}

/// A harness over 100 `p/` keys whose forty first rows have arrived, the
/// rest parked, with the results focused and `pages` PgDn pressed.
async fn forty_arrived_then_paged(pages: usize) -> (Harness<Parked>, CancellationToken) {
    let keys: Vec<String> = (0..100).map(|i| format!("p/{i:03}")).collect();
    let fake = FakeKeyspace::new(keys, 1);
    let (parked, reached, release) = Parked::new(&fake, park_from_41st);
    let mut h = Harness::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing);
    h.type_text("p/**").await;
    h.press(KeyCode::Enter).await;
    h.until_parked(&reached, 1).await;
    h.step_until(|h| h.row_keys().len() == 40).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    for _ in 0..pages {
        h.press(KeyCode::PageDown).await;
    }
    (h, release)
}

/// The selected row's screen line and key.
fn selected_line_and_key(buf: &Buffer) -> (u16, String) {
    let line = selected_row(buf).unwrap();
    (
        line,
        results_rows(buf)[usize::from(line - RESULTS_TOP)].clone(),
    )
}

/// Rows arriving while the view is scrolled keep the selected row on its
/// screen line, and only the count below grows; except once: when the
/// count line first appears under a view that showed the last row, the
/// window moves down one and the selection stays visible above it.
#[tokio::test(start_paused = true)]
async fn arriving_rows_keep_the_selected_row_in_place() {
    // Mid-list: the count line is already there.
    let (mut h, release) = forty_arrived_then_paged(1).await;
    let (line, key) = selected_line_and_key(&h.screen());
    let scroll = h.app().view.results_scroll();
    assert!(scroll.offset > 0, "scrolled: {scroll:?}");
    assert!(row(&h.screen(), RESULTS_TOP + RESULTS_ROWS - 1).contains("… and "));
    assert_eq!(key, format!("p/{:03}", scroll.selected));
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 100);
    let after = h.screen();
    assert_eq!(selected_line_and_key(&after), (line, key));
    assert_eq!(h.app().view.results_scroll(), scroll);
    let below = 100 - scroll.offset - usize::from(RESULTS_ROWS - 1);
    let count = row(&after, RESULTS_TOP + RESULTS_ROWS - 1);
    assert!(count.contains(&format!("… and {below} more")), "{count}");

    // At the bottom: the view showed the last row, with no count line.
    let (mut b, release) = forty_arrived_then_paged(2).await;
    let (line, key) = selected_line_and_key(&b.screen());
    assert_eq!(key, "p/039");
    assert_eq!(line, RESULTS_TOP + RESULTS_ROWS - 1, "on the last row");
    release.cancel();
    b.run_to_end().await;
    let after = b.screen();
    assert_eq!(selected_line_and_key(&after), (line - 1, key));
    assert!(
        row(&after, line).contains("… and "),
        "{}",
        row(&after, line)
    );
    // The shifted window is stored, not only drawn: Up moves the highlight
    // up one line and the content stays.
    let shown = results_rows(&after);
    b.press(KeyCode::Up).await;
    let moved = b.screen();
    assert_eq!(
        selected_line_and_key(&moved),
        (line - 2, "p/038".to_owned())
    );
    assert_eq!(results_rows(&moved), shown, "the content stays put");
}

/// Rows that change hands start at the top: at the new query's first
/// match, not when it is issued.
#[tokio::test(start_paused = true)]
async fn a_new_query_resets_the_selection_to_the_top() {
    let keys = forty_keys();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut h, _fake) = Harness::fake(&keys, 10);
    h.list("k/??").await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::End).await;
    let scrolled = h.app().view.results_scroll();
    assert_eq!(scrolled.selected, 39);
    h.press(KeyCode::BackTab).await;
    h.press(KeyCode::BackTab).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.backspaces(2).await;
    h.type_text("3?").await;
    assert_eq!(h.step().await.input, "deadline");
    assert_eq!(phase(&h), "Running");
    assert_eq!(
        h.app().view.results_scroll(),
        scrolled,
        "the previous rows keep their place until new rows replace them"
    );
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 10);
    assert_eq!(h.app().view.results_scroll(), Scroll::TOP);
}

/// Row 25, in every phase: a resize re-follows the selection with the new
/// pane height, and changes no query.
#[tokio::test(start_paused = true)]
async fn a_resize_keeps_the_selection_in_view() {
    let keys = forty_keys();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut h, _fake) = Harness::fake(&keys, 10);
    h.list("k/??").await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::End).await;
    assert_eq!(h.app().view.results_scroll().offset, 13);
    // 20 rows: 11 inside the results pane; the last row selected shows
    // at its bottom.
    h.send(Event::Resize(WIDTH, 20));
    assert_eq!(h.step().await.input, "terminal");
    assert_eq!(h.app().view.results_scroll().offset, 29);
    let mut small = Terminal::new(TestBackend::new(WIDTH, 20)).unwrap();
    small.draw(|f| h.screen.draw(f, at(0))).unwrap();
    assert!(row(small.backend().buffer(), 14).contains("k/39"));
    // Growing again leaves the view where it is: the selection is in it.
    h.send(Event::Resize(WIDTH, HEIGHT));
    h.step().await;
    assert_eq!(h.app().view.results_scroll().offset, 29);

    for kind in PHASES {
        let (mut p, _release) = in_phase(kind).await;
        p.send(Event::Resize(80, 24));
        assert_eq!(p.step().await.input, "terminal");
        assert_eq!(phase(&p), format!("{kind:?}"));
        assert!(!p.app().view.typing(), "{kind:?}");
    }
}

// ---------------------------------------------------------------------
// The history pane (task 013)
// ---------------------------------------------------------------------

/// The first column inside the history pane, 40 wide at the right.
const HISTORY_LEFT: u16 = WIDTH - 39;

/// The history pane's text on row `y`, inside its border.
fn history_text(buf: &Buffer, y: u16) -> String {
    let text: String = (HISTORY_LEFT..WIDTH - 1).map(|x| cell(buf, x, y)).collect();
    text.trim_end().to_owned()
}

/// The rows of the history pane drawn reversed: the selected entry's two.
fn history_selected(buf: &Buffer) -> Vec<u16> {
    (RESULTS_TOP..RESULTS_TOP + RESULTS_ROWS)
        .filter(|&y| {
            buf[(HISTORY_LEFT, y)]
                .modifier
                .contains(ratatui::style::Modifier::REVERSED)
        })
        .collect()
}

impl<S: PageSource> Harness<S> {
    /// Shift-Tab from the pattern box to the history.
    async fn focus_history(&mut self) {
        self.press(KeyCode::BackTab).await;
        assert_eq!(self.app().focus(), Focus::History);
    }

    fn selected_glob(&self) -> Option<String> {
        self.app()
            .view
            .selected_entry()
            .map(|e| e.glob().to_owned())
    }
}

/// A harness over `parked_p` in `kind` with a history: `in_phase`'s, and
/// for `Idle` a listed `p/00?` then an emptied pattern.
async fn with_history(kind: PhaseKind) -> (Harness<Parked>, CancellationToken) {
    let (mut h, release) = in_phase(kind).await;
    if kind == PhaseKind::Idle {
        h.list("p/00?").await;
        h.backspaces(5).await;
        h.step_until(Harness::settled).await;
        assert_eq!(phase(&h), "Idle");
    }
    assert!(!h.app().view.history().is_empty(), "{kind:?}");
    (h, release)
}

/// Rows 30 and 31 for the history: the entries come from the session,
/// newest first, each with its glob, match count and age; the move keys
/// select; Enter recalls into the pattern box, in every phase. While a
/// query runs, its entry counts what the driver counted.
#[tokio::test(start_paused = true)]
async fn the_history_lists_queries_newest_first_and_enter_recalls_one() {
    let (mut h, _fake) = Harness::fake(&KEYS, 1);
    assert_eq!(history_text(&h.screen(), RESULTS_TOP), "No queries yet");
    h.type_text("foo/*").await;
    let mut checked = 0;
    while phase(&h) != "Ended" {
        h.step().await;
        if let PhaseView::Listing(progress) = h.app().view.phase().view() {
            assert_eq!(
                h.app().view.history()[0].matches(),
                progress.matched.total()
            );
            checked += 1;
        }
    }
    assert!(checked > 1, "the query ran over several steps: {checked}");
    h.clock.0.store(1042, Ordering::SeqCst);
    h.backspaces(5).await;
    h.list("bar/*").await;

    assert_eq!(h.app().view.history(), h.screen.driver().session_history());
    let screen = h.screen();
    let lines: Vec<String> = (RESULTS_TOP..RESULTS_TOP + 4)
        .map(|y| history_text(&screen, y))
        .collect();
    assert_eq!(
        lines,
        [
            "bar/*",
            "  1 match · just now",
            "foo/*",
            "  3 matches · 42s ago"
        ]
    );
    assert!(
        history_selected(&screen).is_empty(),
        "drawn only with focus"
    );

    h.focus_history().await;
    let newest = vec![RESULTS_TOP, RESULTS_TOP + 1];
    let older = vec![RESULTS_TOP + 2, RESULTS_TOP + 3];
    assert_eq!(
        history_selected(&h.screen()),
        newest,
        "the newest by default"
    );
    for (code, want) in [
        (KeyCode::Char('j'), &older),
        (KeyCode::Char('k'), &newest),
        (KeyCode::Down, &older),
        (KeyCode::Up, &newest),
        (KeyCode::End, &older),
        (KeyCode::Home, &newest),
        (KeyCode::PageDown, &older),
    ] {
        assert_eq!(h.press(code).await.input, "key");
        assert_eq!(&history_selected(&h.screen()), want, "{code:?}");
    }
    assert_eq!(phase(&h), "Ended", "a move changes no query");

    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    assert_eq!(h.app().pattern.value(), "foo/*");
    assert_eq!(h.app().pattern.cursor(), 5, "the cursor at the end");
    assert!(h.app().view.typing(), "a recall arms the debounce");
    assert_eq!(h.step().await.input, "deadline");
    h.run_to_end().await;
    assert_eq!(
        h.history(),
        [("foo/*", RunState::Complete), ("bar/*", RunState::Complete)]
    );
    assert_eq!(
        h.selected_glob().as_deref(),
        Some("foo/*"),
        "the selection follows its entry to the top"
    );

    for kind in PHASES {
        let (mut p, _release) = with_history(kind).await;
        p.focus_history().await;
        let glob = p.selected_glob().unwrap();
        p.press(KeyCode::Enter).await;
        assert_eq!(p.app().focus(), Focus::Pattern, "{kind:?}");
        assert_eq!(p.app().pattern.value(), glob, "{kind:?}");
        assert!(p.app().view.typing(), "{kind:?}");
        assert_eq!(phase(&p), format!("{kind:?}"));
    }
}

/// The selected entry is a non-match that the next settled query folds
/// away: the selection falls to the newest entry (*History § Selection*).
#[tokio::test(start_paused = true)]
async fn a_selected_entry_that_folds_away_selects_the_newest() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    h.list("foo/?").await;
    h.backspaces(5).await;
    h.list("zz?").await;
    assert_eq!(
        h.history(),
        [("zz?", RunState::Complete), ("foo/?", RunState::Complete)]
    );
    h.focus_history().await;
    h.press(KeyCode::Home).await;
    assert_eq!(h.selected_glob().as_deref(), Some("zz?"));

    h.press(KeyCode::Tab).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.backspaces(3).await;
    h.list("bar/?").await;
    assert_eq!(
        h.history(),
        [("bar/?", RunState::Complete), ("foo/?", RunState::Complete)]
    );
    assert_eq!(h.selected_glob().as_deref(), Some("bar/?"));
}

/// Rows 18 and 33: a listing that fails partway leaves an entry marked
/// incomplete; `r` issues it again at once, in every phase, and the
/// cache resumes it where it stopped.
#[tokio::test(start_paused = true)]
async fn an_incomplete_entry_is_marked_and_r_resumes_it_from_the_cache() {
    let (mut h, fake) = Harness::fake(&KEYS, 1);
    fake.fail_page("foo/", Some("/"), None, 1);
    h.list("foo/*").await;
    assert_eq!(h.history(), [("foo/*", FAILED)]);
    let state = history_text(&h.screen(), RESULTS_TOP + 1);
    assert!(state.ends_with(" · incomplete · just now"), "{state}");

    let requests = fake.requests().len();
    h.backspaces(5).await;
    h.focus_history().await;
    assert_eq!(h.press(KeyCode::Char('r')).await.input, "key");
    assert_eq!(phase(&h), "Running", "r issues at once");
    assert_eq!(h.app().pattern.value(), "foo/*");
    h.run_to_end().await;

    let listings: Vec<Option<crate::listing::Position>> = fake.requests()[requests..]
        .iter()
        .filter_map(|r| match r {
            FakeRequest::List(PageRequest {
                prefix,
                delimiter,
                max_keys: None,
                position,
            }) if prefix == "foo/" && delimiter.as_deref() == Some("/") => Some(position.clone()),
            _ => None,
        })
        .collect();
    assert!(!listings.is_empty(), "the rerun listed foo/");
    assert!(
        listings.iter().all(Option::is_some),
        "resumed, never from the start: {listings:?}"
    );
    assert_eq!(h.history(), [("foo/*", RunState::Complete)]);
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    assert_eq!(
        history_text(&h.screen(), RESULTS_TOP + 1),
        "  3 matches · just now"
    );

    for kind in PHASES {
        let (mut p, _release) = with_history(kind).await;
        p.focus_history().await;
        let glob = p.selected_glob().unwrap();
        p.press(KeyCode::Char('r')).await;
        assert_eq!(phase(&p), "Running", "{kind:?}");
        assert_eq!(p.app().view.phase().pattern(), Some(glob.as_str()));
        assert_eq!(p.app().pattern.value(), glob, "{kind:?}");
        assert_eq!(p.app().focus(), Focus::History, "{kind:?}");
    }
}

/// Rows 32, 34 and 42, in every phase: with no entry, Enter only moves
/// focus and `r`, `d` and `x` do nothing. A parse error is the only way past `Idle` that
/// leaves the history empty.
#[tokio::test(start_paused = true)]
async fn recall_and_rerun_on_an_empty_history_do_nothing() {
    for kind in PHASES {
        let (mut h, _fake) = Harness::fake(&KEYS, 1);
        if kind != PhaseKind::Idle {
            h.type_text("{").await;
            h.press(KeyCode::Enter).await;
        }
        match kind {
            PhaseKind::Idle | PhaseKind::Running => {}
            PhaseKind::Ending => {
                h.step_until(|h| phase(h) == "Ending").await;
            }
            PhaseKind::Ended => h.run_to_end().await,
        }
        h.focus_history().await;
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert!(h.app().view.history().is_empty(), "{kind:?}");
        let pattern = h.app().pattern.value().to_owned();
        let finishing = h.screen.driver().finishing();

        for command in ['r', 'd', 'x'] {
            assert_eq!(h.press(KeyCode::Char(command)).await.input, "key");
            assert_eq!(phase(&h), format!("{kind:?}"), "{command} issues nothing");
            assert_eq!(h.screen.driver().finishing(), finishing, "{kind:?}");
            assert_eq!(h.app().focus(), Focus::History);
            assert!(h.app().sheet.is_none(), "{kind:?}");
        }

        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().focus(), Focus::Pattern, "{kind:?}");
        assert_eq!(h.app().pattern.value(), pattern, "{kind:?}");
        assert!(!h.app().view.typing(), "{kind:?}");
        assert_eq!(phase(&h), format!("{kind:?}"));
    }
}

/// The limit control's text in the key table: `RAISES` is above the limit
/// in force, `REFUSED` is not.
const RAISES: &str = "50";
const REFUSED: &str = "03";

/// The focus a key leaves and what it returns: the key table, written
/// out. A new control, key class, `ResultsAt` or `LimitShown` fails to
/// compile here. `limit_text` is the limit control's, read only there.
fn key_row(
    focus: Focus,
    class: KeyClass,
    panes: Panes,
    shown: LimitShown,
    limit_text: &str,
) -> (Focus, KeyOutcome) {
    use Focus as F;
    use KeyClass as K;
    use KeyOutcome as O;
    let pane = |focus| match focus {
        F::History => Pane::History,
        F::Pattern | F::Download | F::Limit | F::Results => Pane::Results,
    };
    let step = |class| match class {
        K::Up | K::ShiftUp | K::K => Move::Up,
        K::Down | K::CtrlDown | K::ShiftDown | K::J => Move::Down,
        K::PageUp => Move::PageUp,
        K::PageDown => Move::PageDown,
        K::Home => Move::Home,
        _ => Move::End,
    };
    let at_top = match panes.results_at {
        ResultsAt::FirstRow => true,
        ResultsAt::Below | ResultsAt::OffScreen => false,
    };
    let past_download = match shown {
        LimitShown::Yes => F::Limit,
        LimitShown::No => F::Results,
    };
    let before_results = match shown {
        LimitShown::Yes => F::Limit,
        LimitShown::No => F::Download,
    };
    // A selected row that the wheel left off screen is only shown.
    match (focus, class) {
        (F::Results, K::Tab | K::Enter | K::Space | K::ShiftUp | K::ShiftDown)
            if panes.results_at == ResultsAt::OffScreen =>
        {
            return (focus, O::Show(Pane::Results));
        }
        (F::History, K::Enter | K::R | K::D | K::X) if panes.history == HistoryAt::OffScreen => {
            return (focus, O::Show(Pane::History));
        }
        _ => {}
    }
    let off = "returned above";
    match (focus, class) {
        (_, K::CtrlC) => (focus, O::Quit(Quit::Now)),
        (F::Results, K::Tab) => (F::Results, O::Pick(Then::Run)),
        (F::Pattern, K::Tab) => (F::Download, O::Nothing),
        (F::Download, K::Tab) => (past_download, O::Nothing),
        (F::Limit, K::Tab) => (F::Results, O::Nothing),
        (F::History, K::Tab) => (F::Pattern, O::Nothing),
        (F::Pattern, K::BackTab) => (F::History, O::Nothing),
        (F::Download, K::BackTab) => (F::Pattern, O::Nothing),
        (F::Limit, K::BackTab) => (F::Download, O::Nothing),
        (F::Results, K::BackTab) => (before_results, O::Nothing),
        (F::History, K::BackTab) => (F::Results, O::Nothing),
        (F::Pattern | F::Limit, K::Down | K::CtrlDown | K::ShiftDown) => {
            (F::Results, O::Move(Pane::Results, Move::Home))
        }
        (F::Pattern, K::Right | K::CtrlRight) => (F::Download, O::Nothing),
        (F::Pattern, K::Enter) => (F::Pattern, O::RunNow),
        (
            F::Pattern,
            K::Q
            | K::R
            | K::D
            | K::X
            | K::J
            | K::K
            | K::Char
            | K::Space
            | K::Digit
            | K::ShiftChar
            | K::Backspace,
        ) => (F::Pattern, O::Edited),
        (
            F::Pattern,
            K::RightNotAtEnd
            | K::Left
            | K::LeftNotAtStart
            | K::CtrlLeft
            | K::Up
            | K::ShiftUp
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End
            | K::CtrlChar
            | K::AltChar
            | K::Esc
            | K::Unused,
        ) => (F::Pattern, O::Nothing),
        (F::Limit, K::Right | K::CtrlRight) => (F::Results, O::Nothing),
        (F::Limit, K::Left | K::CtrlLeft) => (F::Download, O::Nothing),
        (F::Limit, K::Enter) if limit_text == RAISES => (F::Pattern, O::Raise(small(50))),
        // The keys the box takes change it, not the queries.
        (
            F::Limit,
            K::Enter
            | K::RightNotAtEnd
            | K::LeftNotAtStart
            | K::R
            | K::D
            | K::X
            | K::Esc
            | K::Space
            | K::J
            | K::K
            | K::Up
            | K::ShiftUp
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End
            | K::Char
            | K::Digit
            | K::ShiftChar
            | K::CtrlChar
            | K::AltChar
            | K::Backspace
            | K::Unused,
        ) => (F::Limit, O::Nothing),
        (F::Download, K::Left | K::LeftNotAtStart | K::CtrlLeft) => (F::Pattern, O::Nothing),
        (F::Download, K::Right | K::RightNotAtEnd | K::CtrlRight) if shown == LimitShown::Yes => {
            (F::Limit, O::Nothing)
        }
        (F::Limit | F::Download | F::Results | F::History, K::Q) => (focus, O::Quit(Quit::Ask)),
        // The pattern is "ab": an empty one is
        // `an_empty_pattern_downloads_nothing`'s.
        (F::Download, K::Enter) => (F::Download, O::OpenSheet),
        (
            F::Download,
            K::R | K::D | K::X | K::J | K::K | K::Char | K::Space | K::Digit | K::ShiftChar,
        ) => (F::Pattern, O::Edited),
        (
            F::Download,
            K::Right
            | K::RightNotAtEnd
            | K::CtrlRight
            | K::CtrlChar
            | K::AltChar
            | K::Up
            | K::ShiftUp
            | K::Down
            | K::CtrlDown
            | K::ShiftDown
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End
            | K::Esc
            | K::Backspace
            | K::Unused,
        ) => (F::Download, O::Nothing),
        (F::Results, K::Up | K::K) if at_top => (F::Pattern, O::Nothing),
        (F::Results, K::ShiftUp) => (F::Results, O::Mark(Marking::RunUp)),
        (F::Results, K::ShiftDown) => (F::Results, O::Mark(Marking::RunDown)),
        (F::Results, K::Space) => (F::Results, O::Mark(Marking::ToggleAndDown)),
        (F::Results, K::Esc) => (F::Results, O::Back),
        (F::History, K::ShiftUp | K::ShiftDown) => (focus, O::Move(Pane::History, step(class))),
        (
            F::Results | F::History,
            K::Up
            | K::K
            | K::Down
            | K::CtrlDown
            | K::J
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End,
        ) => (focus, O::Move(pane(focus), step(class))),
        (F::Results, K::Right | K::RightNotAtEnd | K::CtrlRight) => (F::History, O::Nothing),
        (F::Results, K::Enter) => (F::Pattern, O::Pick(Then::Edit)),
        (F::History, K::Left | K::LeftNotAtStart | K::CtrlLeft) => (F::Results, O::Nothing),
        (F::History, K::Enter) => match panes.history {
            HistoryAt::Query => (F::Pattern, O::Recall),
            HistoryAt::Marked => (F::Results, O::ShowMarked),
            HistoryAt::OffScreen => unreachable!("{off}"),
        },
        (F::History, K::R) => match panes.history {
            HistoryAt::Query => (F::History, O::Rerun),
            HistoryAt::Marked => (F::History, O::Nothing),
            HistoryAt::OffScreen => unreachable!("{off}"),
        },
        (F::Results, K::D) => match panes.results {
            ResultsShow::Search => (F::Results, O::OpenSheet),
            ResultsShow::MarkedList => (F::Results, O::OpenMarkedSheet),
        },
        (F::History, K::D) => match panes.history {
            HistoryAt::Query => (F::History, O::OpenSheetForEntry),
            HistoryAt::Marked => (F::History, O::OpenMarkedSheet),
            HistoryAt::OffScreen => unreachable!("{off}"),
        },
        (F::History, K::X) => (F::History, O::CancelDownloads),
        (F::Results, K::R | K::X)
        | (F::History, K::Space)
        | (F::Results | F::History, K::Char | K::Digit | K::ShiftChar) => (F::Pattern, O::Edited),
        // The pattern box takes a printable key only with no modifier but
        // Shift.
        (F::Results | F::History, K::CtrlChar | K::AltChar)
        | (F::History, K::Esc)
        | (F::Results, K::Left | K::LeftNotAtStart | K::CtrlLeft | K::Backspace | K::Unused)
        | (F::History, K::Right | K::RightNotAtEnd | K::CtrlRight | K::Backspace | K::Unused) => {
            (focus, O::Nothing)
        }
    }
}

const LIVE_DOWNLOAD: [LiveDownload; 2] = [LiveDownload::No, LiveDownload::Yes];

const RESULTS_SHOW: [ResultsShow; 2] = [ResultsShow::Search, ResultsShow::MarkedList];

const HAS_MARKS: [HasMarks; 2] = [HasMarks::No, HasMarks::Yes];

/// Every value of `Panes`.
fn all_panes() -> Vec<Panes> {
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
fn every_hint(focus: Focus, shown: LimitShown, panes: Panes) -> Vec<&'static [Hint]> {
    LIVE_DOWNLOAD
        .into_iter()
        .flat_map(|live| HAS_MARKS.map(|marks| hints(focus, shown, panes, live, marks)))
        .collect()
}

/// What a key did, for the key table.
struct Did {
    focus: Focus,
    outcome: KeyOutcome,
    pattern: LineBox,
    /// The limit control's text after the key, if it was shown.
    limit: Option<String>,
}

/// `class`'s key in `focus`. In a text box the cursor is where the class
/// says, or else at the end of the pattern and inside the limit; the
/// pattern's is at the start while focus is elsewhere, so a printable key
/// that moves there shows it is typed at the end.
fn did(focus: Focus, class: KeyClass, panes: Panes, shown: LimitShown, limit_text: &str) -> Did {
    let cursor = if focus == Focus::Pattern && class != KeyClass::RightNotAtEnd {
        2
    } else {
        0
    };
    let mut pattern = LineBox::with_cursor("ab", cursor);
    let left = match class {
        KeyClass::Right | KeyClass::CtrlRight => 0,
        KeyClass::Left | KeyClass::CtrlLeft => limit_text.len(),
        KeyClass::CtrlC
        | KeyClass::Tab
        | KeyClass::BackTab
        | KeyClass::RightNotAtEnd
        | KeyClass::LeftNotAtStart
        | KeyClass::Enter
        | KeyClass::Q
        | KeyClass::R
        | KeyClass::D
        | KeyClass::X
        | KeyClass::Esc
        | KeyClass::Space
        | KeyClass::J
        | KeyClass::K
        | KeyClass::Up
        | KeyClass::Down
        | KeyClass::CtrlDown
        | KeyClass::ShiftUp
        | KeyClass::ShiftDown
        | KeyClass::PageUp
        | KeyClass::PageDown
        | KeyClass::Home
        | KeyClass::End
        | KeyClass::Char
        | KeyClass::Digit
        | KeyClass::ShiftChar
        | KeyClass::CtrlChar
        | KeyClass::AltChar
        | KeyClass::Backspace
        | KeyClass::Unused => 1,
    };
    let mut limit = match shown {
        LimitShown::Yes => Some(limit_box(limit_text, left)),
        LimitShown::No => None,
    };
    let mut stored = StoredFocus::new(focus);
    let outcome = handle_key(
        &mut stored,
        &mut pattern,
        limit.as_mut(),
        panes,
        pressed(event_of(class.example())),
    );
    Did {
        focus: stored.get(shown),
        outcome,
        pattern,
        limit: limit.map(|l| l.text().value().to_owned()),
    }
}

/// Every focus against every key class, over every value of `Panes`, with
/// the limit control hidden and shown, and its text accepted and refused,
/// goes through `handle_key` and lands where the key table says. Then every
/// key a focus's hints name does something there, and lands on the control
/// its words name.
#[test]
fn key_table_is_exhaustive() {
    let mut raises = 0;
    for shown in LIMIT_SHOWN {
        for focus in Focus::ALL {
            // `a_stored_limit_focus_without_its_box_is_the_pattern_box`
            // has the hidden control.
            if focus == Focus::Limit && shown == LimitShown::No {
                continue;
            }
            for &class in KEY_CLASSES {
                for panes in all_panes() {
                    for text in [RAISES, REFUSED] {
                        let case = format!("{focus:?} {class:?} {panes:?} {shown:?} {text:?}");
                        let got = did(focus, class, panes, shown, text);
                        assert_eq!(
                            (got.focus, got.outcome.clone()),
                            key_row(focus, class, panes, shown, text),
                            "{case}"
                        );
                        if matches!(got.outcome, KeyOutcome::Raise(_)) {
                            raises += 1;
                        }
                        if got.outcome == KeyOutcome::Edited && focus != Focus::Pattern {
                            assert!(got.pattern.value().starts_with("ab"), "{case}");
                            assert_eq!(got.pattern.cursor(), 3, "typed at the end: {case}");
                        }
                        if focus == Focus::Results
                            && got.focus == Focus::Pattern
                            && got.outcome == KeyOutcome::Nothing
                        {
                            assert_eq!(got.pattern.cursor(), 0, "Up keeps the cursor: {case}");
                        }
                        // Only a digit and a delete change the limit's text.
                        let edits = focus == Focus::Limit
                            && matches!(class, KeyClass::Digit | KeyClass::Backspace);
                        assert_eq!(
                            got.limit.is_some_and(|after| after != text),
                            edits,
                            "{case}"
                        );
                    }
                }
            }
        }
    }
    assert!(raises > 0);
    let mut hinted = 0;
    for shown in LIMIT_SHOWN {
        for focus in Focus::ALL {
            if focus == Focus::Limit && shown == LimitShown::No {
                continue;
            }
            for panes in all_panes() {
                let named = every_hint(focus, shown, panes).into_iter().flatten();
                for Hint { keys, words, to } in named {
                    for &class in *keys {
                        hinted += 1;
                        let got = did(focus, class, panes, shown, RAISES);
                        let case = format!("{focus:?} {words:?} {class:?} {panes:?} {shown:?}");
                        match to {
                            Some(to) => assert_eq!(got.focus, *to, "{case}"),
                            None => assert!(
                                got.focus != focus
                                    || got.outcome != KeyOutcome::Nothing
                                    || (focus == Focus::Limit
                                        && got.limit.as_deref() != Some(RAISES)),
                                "the key does nothing: {case}"
                            ),
                        }
                    }
                }
            }
        }
    }
    assert!(hinted > 0);
}

/// With no glob there is nothing to download, so `d` and Enter on the
/// button lead to where one is typed.
#[test]
fn an_empty_pattern_downloads_nothing() {
    for (focus, code) in [
        (Focus::Download, KeyCode::Enter),
        (Focus::Results, KeyCode::Char('d')),
    ] {
        let mut stored = StoredFocus::new(focus);
        let mut pattern = LineBox::default();
        let key = press_key(code);
        let outcome = handle_key(&mut stored, &mut pattern, None, NO_ROWS, pressed(key));
        assert_eq!(outcome, KeyOutcome::Nothing, "{focus:?}");
        assert_eq!(stored.get(LimitShown::No), Focus::Pattern, "{focus:?}");
        assert_eq!(pattern.value(), "");
    }
}

/// A limit control that goes while it has focus leaves the person in the
/// pattern box, where every key acts as it does there.
#[test]
fn a_stored_limit_focus_without_its_box_is_the_pattern_box() {
    let stored = StoredFocus::new(Focus::Limit);
    assert_eq!(stored.get(LimitShown::Yes), Focus::Limit);
    assert_eq!(stored.get(LimitShown::No), Focus::Pattern);
    for (code, want, text) in [
        (KeyCode::Char('x'), KeyOutcome::Edited, "abx"),
        (KeyCode::Enter, KeyOutcome::RunNow, "ab"),
    ] {
        let mut focus = StoredFocus::new(Focus::Limit);
        let mut pattern = LineBox::with_cursor("ab", 2);
        let key = press_key(code);
        let outcome = handle_key(&mut focus, &mut pattern, None, NO_ROWS, pressed(key));
        assert_eq!((outcome, pattern.value()), (want, text));
        assert_eq!(
            focus.get(LimitShown::Yes),
            Focus::Pattern,
            "the stored focus is the pattern box's"
        );
    }
}

// ---------------------------------------------------------------------
// The exhaustiveness guard
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PhaseKind {
    Idle,
    Running,
    Ending,
    Ended,
}

const PHASES: [PhaseKind; 4] = [
    PhaseKind::Idle,
    PhaseKind::Running,
    PhaseKind::Ending,
    PhaseKind::Ended,
];

/// Fails to compile when `Phase` gains a variant; add it to `PHASES` too.
#[expect(dead_code, reason = "exists for its exhaustive match")]
fn phase_kind(phase: &Phase) -> PhaseKind {
    match phase {
        Phase::Idle => PhaseKind::Idle,
        Phase::Running(_) => PhaseKind::Running,
        Phase::Ending(_) => PhaseKind::Ending,
        Phase::Ended(_) => PhaseKind::Ended,
    }
}

/// An input, split by every guard that splits a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Case {
    KeyNothing,
    EditNonEmpty,
    EditEmpty,
    EnterNonEmpty,
    EnterEmpty,
    MoveResults,
    MoveHistory,
    Show,
    RecallNonEmpty,
    RecallEmpty,
    RerunNonEmpty,
    RerunEmpty,
    PickRunRows,
    PickRunNoRows,
    PickEditRows,
    PickEditNoRows,
    Raise,
    OpenSheetOtherPattern,
    OpenSheetSamePattern,
    Mark,
    ShowMarked,
    Back,
    OpenMarkedSheet,
    EntrySheetNonEmpty,
    EntrySheetEmpty,
    StartDownload,
    CancelDownloads,
    Quit,
    QuitAsks,
    Resize,
    OtherTerminalEvent,
    Mouse,
    Stop,
    TerminalEnded,
    TerminalError,
    DeadlineSamePattern,
    DeadlineOtherPattern,
    MatchesRowsOwnedByAnother,
    MatchesRowsOwnedByThis,
    ListingFailed,
    LimitReached,
    StreamEnded,
    FinishedCurrentCompleted,
    FinishedCurrentCancelled,
    FinishedCurrentIncomplete,
    FinishedCurrentInvalidGlob,
    FinishedOther,
    Progress,
    Tick,
}

fn key_outcomes() -> [KeyOutcome; 22] {
    [
        KeyOutcome::Nothing,
        KeyOutcome::Edited,
        KeyOutcome::RunNow,
        KeyOutcome::Move(Pane::Results, Move::Up),
        KeyOutcome::Move(Pane::History, Move::Up),
        KeyOutcome::Show(Pane::Results),
        KeyOutcome::Show(Pane::History),
        KeyOutcome::Recall,
        KeyOutcome::Rerun,
        KeyOutcome::Pick(Then::Run),
        KeyOutcome::Pick(Then::Edit),
        KeyOutcome::Raise(NonZeroUsize::MIN),
        KeyOutcome::Mark(Marking::Toggle),
        KeyOutcome::ShowMarked,
        KeyOutcome::Back,
        KeyOutcome::OpenMarkedSheet,
        KeyOutcome::OpenSheet,
        KeyOutcome::OpenSheetForEntry,
        KeyOutcome::StartDownload(StartRequest::sample()),
        KeyOutcome::CancelDownloads,
        KeyOutcome::Quit(Quit::Now),
        KeyOutcome::Quit(Quit::Ask),
    ]
}

fn key_cases(outcome: KeyOutcome) -> Vec<Case> {
    match outcome {
        KeyOutcome::Nothing => vec![Case::KeyNothing],
        KeyOutcome::Edited => vec![Case::EditNonEmpty, Case::EditEmpty],
        KeyOutcome::RunNow => vec![Case::EnterNonEmpty, Case::EnterEmpty],
        KeyOutcome::Move(Pane::Results, _) => vec![Case::MoveResults],
        KeyOutcome::Move(Pane::History, _) => vec![Case::MoveHistory],
        KeyOutcome::Show(Pane::Results | Pane::History) => vec![Case::Show],
        KeyOutcome::Recall => vec![Case::RecallNonEmpty, Case::RecallEmpty],
        KeyOutcome::Rerun => vec![Case::RerunNonEmpty, Case::RerunEmpty],
        KeyOutcome::Pick(Then::Run) => vec![Case::PickRunRows, Case::PickRunNoRows],
        KeyOutcome::Pick(Then::Edit) => vec![Case::PickEditRows, Case::PickEditNoRows],
        KeyOutcome::Raise(_) => vec![Case::Raise],
        KeyOutcome::Mark(_) => vec![Case::Mark],
        KeyOutcome::ShowMarked => vec![Case::ShowMarked],
        KeyOutcome::Back => vec![Case::Back],
        KeyOutcome::OpenMarkedSheet => vec![Case::OpenMarkedSheet],
        KeyOutcome::OpenSheet => vec![Case::OpenSheetOtherPattern, Case::OpenSheetSamePattern],
        KeyOutcome::OpenSheetForEntry => vec![Case::EntrySheetNonEmpty, Case::EntrySheetEmpty],
        KeyOutcome::StartDownload(_) => vec![Case::StartDownload],
        KeyOutcome::CancelDownloads => vec![Case::CancelDownloads],
        KeyOutcome::Quit(Quit::Now) => vec![Case::Quit],
        KeyOutcome::Quit(Quit::Ask) => vec![Case::Quit, Case::QuitAsks],
    }
}

fn finished_cases(status: &TerminalStatus) -> Vec<Case> {
    let current = match status {
        TerminalStatus::Completed { report: _ } => Case::FinishedCurrentCompleted,
        TerminalStatus::Cancelled { report: _ } => Case::FinishedCurrentCancelled,
        TerminalStatus::Failed(Failure::Incomplete {
            messages: _,
            lost: _,
            limit: _,
            report: _,
        }) => Case::FinishedCurrentIncomplete,
        TerminalStatus::Failed(Failure::InvalidGlob { message: _ }) => {
            Case::FinishedCurrentInvalidGlob
        }
    };
    vec![current, Case::FinishedOther]
}

fn input_cases(input: &Input) -> Vec<Case> {
    match input {
        Input::Terminal(event) => match event {
            Event::Key(_) => key_outcomes().into_iter().flat_map(key_cases).collect(),
            Event::Resize(..) => vec![Case::Resize],
            Event::Mouse(_) => vec![Case::Mouse],
            Event::FocusGained | Event::FocusLost | Event::Paste(_) => {
                vec![Case::OtherTerminalEvent]
            }
        },
        Input::Stop(_) => vec![Case::Stop],
        Input::TerminalEnded => vec![Case::TerminalEnded],
        Input::TerminalError(_) => vec![Case::TerminalError],
        Input::Driver(driver::Input::Deadline) => {
            vec![Case::DeadlineSamePattern, Case::DeadlineOtherPattern]
        }
        Input::Driver(driver::Input::Query(event)) => match event {
            QueryEvent::Matches(_) => vec![
                Case::MatchesRowsOwnedByAnother,
                Case::MatchesRowsOwnedByThis,
            ],
            QueryEvent::ListingFailed { message: _ } => vec![Case::ListingFailed],
            QueryEvent::LimitReached(_) => vec![Case::LimitReached],
        },
        Input::Driver(driver::Input::StreamEnded) => vec![Case::StreamEnded],
        Input::Driver(driver::Input::Finished(done)) => finished_cases(done.status()),
        Input::Driver(driver::Input::Progress) => vec![Case::Progress],
        Input::Driver(driver::Input::Tick) => vec![Case::Tick],
        // What `Screen` makes of the terminal events above.
        Input::Driver(driver::Input::Key { .. }) => {
            key_outcomes().into_iter().flat_map(key_cases).collect()
        }
        Input::Driver(
            driver::Input::Press | driver::Input::Click(_) | driver::Input::Wheel { .. },
        ) => vec![Case::Mouse],
        Input::Driver(driver::Input::Viewport(_)) => vec![Case::Resize],
        Input::Driver(driver::Input::Other) => vec![Case::OtherTerminalEvent],
    }
}

/// One value of every input variant (and of every `TerminalStatus`).
fn sample_inputs() -> Vec<Input> {
    let report = CoverageReport::default;
    let mouse = MouseEvent {
        kind: MouseEventKind::Moved,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::NONE,
    };
    vec![
        Input::Terminal(Event::Key(press_key(KeyCode::Enter))),
        Input::Terminal(Event::Resize(1, 1)),
        Input::Terminal(Event::FocusGained),
        Input::Terminal(Event::FocusLost),
        Input::Terminal(Event::Mouse(mouse)),
        Input::Terminal(Event::Paste(String::new())),
        Input::Stop(Stop::InputEnded),
        Input::TerminalEnded,
        Input::TerminalError(io::Error::other("x")),
        Input::Driver(driver::Input::Deadline),
        Input::Driver(driver::Input::Query(QueryEvent::Matches(Vec::new()))),
        Input::Driver(driver::Input::Query(QueryEvent::ListingFailed {
            message: String::new(),
        })),
        Input::Driver(driver::Input::Query(QueryEvent::LimitReached(
            PrefixLimit::at(NonZeroUsize::MIN, "x", 2),
        ))),
        Input::Driver(driver::Input::StreamEnded),
        Input::Driver(driver::Input::Finished(Finished::sample(
            TerminalStatus::Completed { report: report() },
        ))),
        Input::Driver(driver::Input::Finished(Finished::sample(
            TerminalStatus::Cancelled { report: report() },
        ))),
        Input::Driver(driver::Input::Finished(Finished::sample(
            TerminalStatus::Failed(Failure::Incomplete {
                messages: Vec::new(),
                lost: vec![Lost::Query],
                limit: None,
                report: report(),
            }),
        ))),
        Input::Driver(driver::Input::Finished(Finished::sample(
            TerminalStatus::Failed(Failure::InvalidGlob {
                message: String::new(),
            }),
        ))),
        Input::Driver(driver::Input::Progress),
        Input::Driver(driver::Input::Tick),
    ]
}

/// Every (phase, case) with the test that pins its row, or why it can't
/// happen.
fn classified() -> Vec<(PhaseKind, Case, &'static str)> {
    use Case as C;
    use PhaseKind as P;
    let all = [P::Idle, P::Running, P::Ending, P::Ended];
    let mut table = Vec::new();
    let mut each = |phases: &[PhaseKind], case: Case, test: &'static str| {
        for p in phases {
            table.push((*p, case, test));
        }
    };
    each(
        &all,
        C::EditNonEmpty,
        "an_edit_arms_the_debounce_and_the_next_edit_resets_it",
    );
    each(
        &all,
        C::EditEmpty,
        "an_edit_that_empties_the_pattern_clears_the_results",
    );
    each(
        &all,
        C::KeyNothing,
        "keys_that_leave_the_text_alone_change_no_query",
    );
    each(
        &[P::Idle],
        C::DeadlineSamePattern,
        "unreachable: Idle has no issued pattern to equal",
    );
    each(
        &[P::Idle],
        C::DeadlineOtherPattern,
        "typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys",
    );
    each(
        &[P::Running, P::Ending, P::Ended],
        C::DeadlineSamePattern,
        "a_deadline_on_the_issued_pattern_issues_nothing",
    );
    each(
        &[P::Running, P::Ending],
        C::DeadlineOtherPattern,
        "a_refining_key_cancels_the_running_query_and_issues_the_next",
    );
    each(
        &[P::Ended],
        C::DeadlineOtherPattern,
        "a_cache_hit_shows_its_listing_age",
    );
    each(
        &all,
        C::EnterNonEmpty,
        "enter_issues_at_once_even_for_the_same_pattern",
    );
    each(
        &[P::Idle],
        C::EnterEmpty,
        "enter_issues_at_once_even_for_the_same_pattern",
    );
    each(
        &[P::Running, P::Ending, P::Ended],
        C::EnterEmpty,
        "unreachable: the edit that empties the pattern goes to Idle (rows 2-4)",
    );
    each(
        &[P::Running],
        C::MatchesRowsOwnedByAnother,
        "the_first_matches_replace_the_rows_and_later_ones_append",
    );
    each(
        &[P::Running],
        C::MatchesRowsOwnedByThis,
        "the_first_matches_replace_the_rows_and_later_ones_append",
    );
    each(
        &[P::Running],
        C::ListingFailed,
        "listing_failures_and_the_limit_show_while_listing",
    );
    each(
        &[P::Running],
        C::LimitReached,
        "listing_failures_and_the_limit_show_while_listing",
    );
    each(
        &[P::Running],
        C::StreamEnded,
        "typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys",
    );
    each(
        &[P::Ending],
        C::FinishedCurrentCompleted,
        "typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys",
    );
    each(
        &[P::Ending],
        C::FinishedCurrentIncomplete,
        "an_incomplete_query_says_why",
    );
    each(
        &[P::Ending],
        C::FinishedCurrentInvalidGlob,
        "a_parse_error_shows_in_the_status_line_and_keeps_the_results",
    );
    each(
        &[P::Ending],
        C::FinishedCurrentCancelled,
        "unreachable: nothing cancels the current query without replacing it (row 20)",
    );
    each(
        &all,
        C::FinishedOther,
        "another_querys_finish_changes_neither_the_phase_nor_the_rows",
    );
    each(
        &[P::Idle, P::Ending, P::Ended],
        C::MatchesRowsOwnedByAnother,
        "unreachable: only Running holds a handle (row 22)",
    );
    each(
        &[P::Idle, P::Ending, P::Ended],
        C::MatchesRowsOwnedByThis,
        "unreachable: only Running holds a handle (row 22)",
    );
    each(
        &[P::Idle, P::Ending, P::Ended],
        C::ListingFailed,
        "unreachable: only Running holds a handle (row 22)",
    );
    each(
        &[P::Idle, P::Ending, P::Ended],
        C::LimitReached,
        "unreachable: only Running holds a handle (row 22)",
    );
    each(
        &[P::Idle, P::Ending, P::Ended],
        C::StreamEnded,
        "unreachable: only Running holds a handle (row 22)",
    );
    for case in [
        C::FinishedCurrentCompleted,
        C::FinishedCurrentCancelled,
        C::FinishedCurrentIncomplete,
        C::FinishedCurrentInvalidGlob,
    ] {
        each(
            &[P::Idle, P::Running, P::Ended],
            case,
            "unreachable: only Ending has a current finish (row 23)",
        );
    }
    each(
        &all,
        C::Tick,
        "a_tick_refreshes_a_stale_cache_size_and_nothing_else",
    );
    each(&all, C::Resize, "a_resize_keeps_the_selection_in_view");
    each(
        &all,
        C::MoveResults,
        "the_results_scroll_and_the_more_line_counts_only_rows_below",
    );
    each(
        &all,
        C::MoveHistory,
        "the_history_lists_queries_newest_first_and_enter_recalls_one",
    );
    each(
        &all,
        C::Show,
        "a_key_shows_an_off_screen_row_before_it_acts",
    );
    each(
        &all,
        C::RecallNonEmpty,
        "the_history_lists_queries_newest_first_and_enter_recalls_one",
    );
    each(
        &all,
        C::RerunNonEmpty,
        "an_incomplete_entry_is_marked_and_r_resumes_it_from_the_cache",
    );
    each(
        &all,
        C::RecallEmpty,
        "recall_and_rerun_on_an_empty_history_do_nothing",
    );
    each(
        &all,
        C::RerunEmpty,
        "recall_and_rerun_on_an_empty_history_do_nothing",
    );
    each(
        &all,
        C::OtherTerminalEvent,
        "other_terminal_events_change_nothing",
    );
    each(&all, C::Mouse, "mouse_table_is_exhaustive");
    each(
        &all,
        C::PickRunRows,
        "tab_in_the_results_runs_the_match_and_drills_down",
    );
    each(
        &all,
        C::PickEditRows,
        "enter_in_the_results_puts_the_match_in_the_pattern_to_edit",
    );
    each(
        &all,
        C::PickRunNoRows,
        "picking_from_empty_results_does_nothing",
    );
    each(
        &all,
        C::PickEditNoRows,
        "picking_from_empty_results_does_nothing",
    );
    each(
        &[P::Running, P::Ending, P::Ended],
        C::Raise,
        "raising_the_limit_reruns_the_glob_and_requests_only_the_rest",
    );
    each(
        &[P::Idle],
        C::Raise,
        "unreachable: Idle has no query, so the control is hidden (row 33b)",
    );
    each(
        &all,
        C::OpenSheetOtherPattern,
        "opening_the_sheet_issues_the_pattern_in_the_box",
    );
    each(
        &[P::Running, P::Ending, P::Ended],
        C::OpenSheetSamePattern,
        "download_from_the_matches_writes_the_files_and_shows_them_on_the_entry",
    );
    each(
        &[P::Idle],
        C::OpenSheetSamePattern,
        "unreachable: Idle has no issued pattern to equal (row 39)",
    );
    each(
        &all,
        C::EntrySheetNonEmpty,
        "d_in_the_history_downloads_that_entry",
    );
    each(
        &all,
        C::EntrySheetEmpty,
        "recall_and_rerun_on_an_empty_history_do_nothing",
    );
    each(&all, C::Mark, "marks_and_esc_change_no_query");
    each(&all, C::Back, "marks_and_esc_change_no_query");
    each(&all, C::ShowMarked, "marks_and_esc_change_no_query");
    each(&all, C::OpenMarkedSheet, "marks_and_esc_change_no_query");
    for case in [C::StartDownload, C::CancelDownloads, C::Progress] {
        each(&all, case, "download_table_is_exhaustive");
    }
    each(
        &all,
        C::QuitAsks,
        "q_asks_before_stopping_a_download_and_ctrl_c_does_not",
    );
    each(&all, C::Quit, "ctrl_c_quits_from_the_download_button");
    each(&all, C::Stop, "a_stop_ends_the_loop_with_its_reason");
    each(&all, C::TerminalEnded, "the_input_ending_quits");
    each(
        &all,
        C::TerminalError,
        "an_input_error_ends_the_loop_with_it",
    );
    table
}

#[test]
fn query_table_is_exhaustive() {
    let cases: BTreeSet<Case> = sample_inputs().iter().flat_map(input_cases).collect();
    let mut want = BTreeSet::new();
    for phase in PHASES {
        for case in &cases {
            want.insert((phase, *case));
        }
    }
    let table = classified();
    let mut got = BTreeSet::new();
    for (phase, case, _) in &table {
        assert!(
            got.insert((*phase, *case)),
            "{phase:?} {case:?} classified twice"
        );
    }
    let missing: Vec<_> = want.difference(&got).collect();
    let extra: Vec<_> = got.difference(&want).collect();
    assert!(missing.is_empty(), "unclassified: {missing:?}");
    assert!(extra.is_empty(), "classified but not an input: {extra:?}");
}

// ---------------------------------------------------------------------
// Picking a match into the pattern (task 028)
// ---------------------------------------------------------------------

impl<S: PageSource> Harness<S> {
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
        assert_eq!(self.app().view.results_scroll().selected, index);
    }

    fn selected(&self) -> usize {
        self.app().view.results_scroll().selected
    }
}

/// Down from the pattern box selects the first row, wherever an earlier
/// visit left the selection; Up on the first row returns, and the pattern
/// box keeps its cursor.
#[tokio::test(start_paused = true)]
async fn down_from_the_pattern_selects_the_first_row_and_up_returns_with_the_cursor_kept() {
    let (mut h, _fake) = Harness::fake(&KEYS, 10);
    // No rows yet: Down still moves focus, and Up comes straight back.
    h.press(KeyCode::Down).await;
    assert_eq!(h.app().focus(), Focus::Results);
    h.press(KeyCode::Up).await;
    assert_eq!(h.app().focus(), Focus::Pattern);

    h.list("foo/*").await;
    h.press(KeyCode::Left).await;
    h.press(KeyCode::Left).await;
    assert_eq!(h.app().pattern.cursor(), 3);

    h.press(KeyCode::Down).await;
    assert_eq!((h.app().focus(), h.selected()), (Focus::Results, 0));
    h.press(KeyCode::End).await;
    assert_eq!(h.selected(), 2);
    h.press(KeyCode::Up).await;
    assert_eq!(
        (h.app().focus(), h.selected()),
        (Focus::Results, 1),
        "Up below the top moves"
    );
    h.press(KeyCode::Char('k')).await;
    assert_eq!((h.app().focus(), h.selected()), (Focus::Results, 0));
    h.press(KeyCode::Up).await;
    assert_eq!(
        h.app().focus(),
        Focus::Pattern,
        "Up on the first row returns"
    );
    assert_eq!(h.app().pattern.value(), "foo/*");
    assert_eq!(h.app().pattern.cursor(), 3, "the cursor where it was");

    // Leave the selection low and come back by Shift-Tab: Down still
    // selects the first row, with a modifier too.
    h.press(KeyCode::Down).await;
    h.press(KeyCode::End).await;
    h.press(KeyCode::BackTab).await;
    h.press(KeyCode::BackTab).await;
    assert_eq!((h.app().focus(), h.selected()), (Focus::Pattern, 2));
    h.send(Event::Key(KeyEvent::new(
        KeyCode::Down,
        KeyModifiers::CONTROL,
    )));
    h.step().await;
    assert_eq!((h.app().focus(), h.selected()), (Focus::Results, 0));
    assert_eq!(phase(&h), "Ended", "moving focus issues nothing");
}

/// Row 35: Tab in the results puts the selected match in the pattern,
/// runs it at once and keeps focus in the results; a prefix goes in with
/// `*`, so Down and Tab drill into a tree, and glob characters in a key
/// are escaped, so the real engine lists exactly that key.
#[tokio::test(start_paused = true)]
async fn tab_in_the_results_runs_the_match_and_drills_down() {
    let keys = [
        "logs/a*b.txt",
        "logs/aXb.txt",
        "logs/2026/01/x.gz",
        "logs/2026/02/y.gz",
    ];
    let (mut h, fake) = Harness::fake(&keys, 10);
    h.list("logs/*").await;
    h.press(KeyCode::Down).await;
    h.select_row("logs/2026/").await;
    let requests = fake.requests().len();
    h.press(KeyCode::Tab).await;
    assert_eq!(h.app().pattern.value(), "logs/2026/*");
    assert_eq!(
        h.app().pattern.cursor(),
        "logs/2026/*".len(),
        "cursor at the end"
    );
    assert_eq!(phase(&h), "Running", "issued at once");
    assert!(!h.app().view.typing());
    assert_eq!(h.app().focus(), Focus::Results);
    h.run_to_end().await;
    assert!(
        fake.requests()[requests..].iter().any(|r| matches!(
            r,
            FakeRequest::List(PageRequest { prefix, .. }) if prefix == "logs/2026/"
        )),
        "{:?}",
        fake.requests()
    );
    // The folder's children, and no row for the folder itself: the `*`
    // after it is a whole component.
    let mut rows = h.row_keys();
    rows.sort();
    assert_eq!(rows, ["logs/2026/01/", "logs/2026/02/"]);
    assert_eq!(h.selected(), 0, "the new rows start at the first row");

    // Down to a child, Tab: one more level.
    h.select_row("logs/2026/02/").await;
    h.press(KeyCode::Tab).await;
    assert_eq!(h.app().pattern.value(), "logs/2026/02/*");
    h.run_to_end().await;
    assert!(
        h.row_keys().contains(&"logs/2026/02/y.gz".to_owned()),
        "{:?}",
        h.row_keys()
    );

    // A key holding a glob character is escaped: the pattern matches that
    // key and not its neighbour.
    let (mut e, _fake) = Harness::fake(&keys, 10);
    e.list("logs/a?b.txt").await;
    assert_eq!(e.row_keys().len(), 2, "{:?}", e.row_keys());
    e.press(KeyCode::Down).await;
    e.select_row("logs/a*b.txt").await;
    e.press(KeyCode::Tab).await;
    assert_eq!(e.app().pattern.value(), "logs/a[*]b.txt");
    e.run_to_end().await;
    assert_eq!(e.row_keys(), ["logs/a*b.txt"]);

    // Running: the pick supersedes the query in flight.
    let (mut r, _release) = in_phase(PhaseKind::Running).await;
    r.step_until(|h| h.app().view.rows().is_some()).await;
    r.press(KeyCode::Down).await;
    r.press(KeyCode::Tab).await;
    assert_eq!(r.app().pattern.value(), "p/000");
    assert_eq!(phase(&r), "Running");
    assert_eq!(
        r.screen.driver().finishing(),
        1,
        "the old handle went to finishing"
    );

    // Ending: the rows are there and the pick issues.
    let (mut g, _release) = in_phase(PhaseKind::Ending).await;
    g.press(KeyCode::Down).await;
    g.press(KeyCode::Tab).await;
    assert_eq!(g.app().pattern.value(), "p/000");
    assert_eq!(phase(&g), "Running", "Tab in Ending");
}

/// Row 36: Enter in the results puts the selected match in the pattern
/// box to edit: focus moves there, cursor at the end, and nothing runs,
/// not even a deadline armed by typing just before, until an edit or
/// Enter.
#[tokio::test(start_paused = true)]
async fn enter_in_the_results_puts_the_match_in_the_pattern_to_edit() {
    let (mut h, fake) = Harness::fake(&KEYS, 10);
    h.list("foo/*").await;
    h.type_text("x").await;
    assert!(h.app().view.typing(), "an edit armed the deadline");
    h.press(KeyCode::Down).await;
    h.select_row("foo/b").await;
    let requests = fake.requests().len();
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    assert_eq!(h.app().pattern.value(), "foo/b");
    assert_eq!(h.app().pattern.cursor(), 5, "cursor at the end");
    assert!(!h.app().view.typing(), "the deadline is cleared");
    tokio::time::advance(DEBOUNCE * 2).await;
    while !h.nothing_ready() {
        // Only the one-second tick may wake the loop.
        assert_eq!(h.step().await.input, "tick");
    }
    assert_eq!(phase(&h), "Ended");
    assert_eq!(fake.requests().len(), requests, "nothing issued");

    // An edit arms the debounce again, and it issues the edited text.
    h.type_text("x").await;
    assert_eq!(h.step().await.input, "deadline");
    assert_eq!(phase(&h), "Running");
    h.run_to_end().await;

    // Or Enter in the pattern box issues the pick as it is: list foo/*
    // again, pick its first row and run it unedited.
    h.backspaces(2).await;
    h.list("?").await;
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    h.press(KeyCode::Down).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().pattern.value(), "foo/a");
    assert_eq!(phase(&h), "Ended");
    h.press(KeyCode::Enter).await;
    assert_eq!(phase(&h), "Running");
    h.run_to_end().await;
    assert_eq!(h.row_keys(), ["foo/a"], "the picked text is what ran");
    assert!(
        h.history().iter().any(|(glob, _)| *glob == "foo/a"),
        "{:?}",
        h.history()
    );

    // Running and Ending: the pattern changes, the phase does not.
    let (mut r, _release) = in_phase(PhaseKind::Running).await;
    r.step_until(|h| h.app().view.rows().is_some()).await;
    r.press(KeyCode::Down).await;
    r.press(KeyCode::Enter).await;
    assert_eq!((phase(&r), r.app().pattern.value()), ("Running", "p/000"));
    assert_eq!(
        r.screen.driver().finishing(),
        0,
        "the running query keeps running"
    );

    let (mut g, _release) = in_phase(PhaseKind::Ending).await;
    g.press(KeyCode::Down).await;
    g.press(KeyCode::Enter).await;
    assert_eq!((phase(&g), g.app().pattern.value()), ("Ending", "p/000"));
}

/// Row 37: with no rows, or rows with no items, Tab and Enter in the
/// results pick nothing; Enter still moves focus to the pattern box.
#[tokio::test(start_paused = true)]
async fn picking_from_empty_results_does_nothing() {
    for kind in PHASES {
        let (mut h, _fake) = Harness::fake(&KEYS, 1);
        match kind {
            PhaseKind::Idle => {}
            // Right after Enter no match has arrived: no rows.
            PhaseKind::Running => {
                h.type_text("foo/*").await;
                h.press(KeyCode::Enter).await;
            }
            // A query with no matches has no rows until it finishes, and
            // then rows with no items.
            PhaseKind::Ending => {
                h.type_text("zzz/*").await;
                h.press(KeyCode::Enter).await;
                h.step_until(|h| phase(h) == "Ending").await;
            }
            PhaseKind::Ended => h.list("zzz/*").await,
        }
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert!(h.row_keys().is_empty(), "{kind:?}");
        let pattern = h.app().pattern.value().to_owned();
        let finishing = h.screen.driver().finishing();
        h.press(KeyCode::Down).await;

        h.press(KeyCode::Tab).await;
        assert_eq!(h.app().focus(), Focus::Results, "{kind:?}");
        assert_eq!(phase(&h), format!("{kind:?}"), "Tab issues nothing");
        assert_eq!(h.screen.driver().finishing(), finishing, "{kind:?}");
        assert_eq!(h.app().pattern.value(), pattern, "{kind:?}");

        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().focus(), Focus::Pattern, "{kind:?}");
        assert_eq!(h.app().pattern.value(), pattern, "{kind:?}");
        assert_eq!(phase(&h), format!("{kind:?}"));
    }
}

// ---------------------------------------------------------------------
// The limit control (task 038)
// ---------------------------------------------------------------------

/// Five directories, each holding `x`, `y` and `z`.
fn five_dirs() -> Vec<String> {
    (0..5)
        .flat_map(|i| ["x", "y", "z"].map(|k| format!("d{i}/{k}")))
        .collect()
}

/// A harness over `five_dirs` whose queries stop at 2 prefixes.
fn limited() -> (Harness<FakeKeyspace>, FakeKeyspace) {
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    Harness::fake_with(&keys, 100, glob_options(2), ErrorPolicy::KeepGoing)
}

impl<S: PageSource> Harness<S> {
    /// The limit control as drawn: its text between its borders' words.
    fn limit_drawn(&self) -> Option<[String; 3]> {
        let screen = self.screen();
        let top = row(&screen, 0);
        let drawn = top.contains(" Raise ");
        assert_eq!(drawn, self.app().limit_box().is_some(), "{top}");
        drawn.then(|| limit_columns(&screen))
    }

    async fn until_limit(&mut self) {
        self.step_until(|h| h.app().limit_box().is_some()).await;
    }

    async fn clear_line(&mut self) {
        self.send(Event::Key(KeyEvent::new(
            KeyCode::Char('u'),
            KeyModifiers::CONTROL,
        )));
        self.step().await;
    }
}

/// The 20 columns inside the limit control's box, on its three rows,
/// trimmed of blanks and border lines.
fn limit_columns(buf: &Buffer) -> [String; 3] {
    let right = usize::from(buf.area.width) - 12 - 1;
    [0, 1, 2].map(|y| {
        let inner: String = row(buf, y).chars().skip(right - 20).take(20).collect();
        inner
            .trim_matches(|c: char| c == '─' || c == '━' || c == ' ')
            .to_owned()
    })
}

/// Row 33a, in every phase it can happen in: Tab, Tab, Enter raises the
/// limit and issues the same glob, which asks only for what the stopped run
/// didn't.
#[tokio::test(start_paused = true)]
async fn raising_the_limit_reruns_the_glob_and_requests_only_the_rest() {
    for kind in [PhaseKind::Running, PhaseKind::Ending, PhaseKind::Ended] {
        let (mut h, fake) = limited();
        h.type_text("*/x").await;
        h.press(KeyCode::Enter).await;
        h.until_limit().await;
        h.step_until(|h| phase(h) == format!("{kind:?}")).await;
        assert_eq!(
            h.limit_drawn().unwrap(),
            ["Raise 2 to", "20", "5+ found"],
            "{kind:?}"
        );
        let stopped = fake.requests();
        assert_eq!(stopped.len(), 1, "only the root's listing: {stopped:?}");

        h.press(KeyCode::Tab).await;
        h.press(KeyCode::Tab).await;
        assert_eq!(h.app().focus(), Focus::Limit);
        h.press(KeyCode::Enter).await;
        assert_eq!(phase(&h), "Running", "{kind:?}");
        assert_eq!(h.app().focus(), Focus::Pattern);
        assert_eq!(h.app().pattern.value(), "*/x");
        assert_eq!(h.limit_drawn(), None, "{kind:?}");
        h.run_to_end().await;
        h.step_until(Harness::settled).await;

        let rest = fake.requests().split_off(stopped.len());
        assert!(!rest.contains(&stopped[0]), "{rest:?}");
        assert_eq!(rest.len(), 10, "a check and a head a directory: {rest:?}");
        assert_eq!(h.row_keys(), ["d0/x", "d1/x", "d2/x", "d3/x", "d4/x"]);
        assert_eq!(h.history(), [("*/x", RunState::Complete)]);
        assert_eq!(h.limit_drawn(), None, "{kind:?}");
        assert!(h.status().starts_with("│5 matches · 0 B "), "{kind:?}");
    }
}

fn park_d0(request: &PageRequest, _n: usize) -> bool {
    request.prefix == "d0/"
}

/// The control is there for the stopped query whose glob is in the pattern
/// box, and at no other time.
#[tokio::test(start_paused = true)]
async fn the_limit_control_shows_only_for_the_stopped_query_in_the_box() {
    let keys = (0..25).map(|i| format!("d{}/e{}/x", i / 5, i % 5));
    let fake = FakeKeyspace::new(keys, 100);
    let (parked, reached, release) = Parked::new(&fake, park_d0);
    let mut h = Harness::over(parked, glob_options(2), ErrorPolicy::KeepGoing);
    h.type_text("*/*/*").await;
    assert_eq!(h.limit_drawn(), None, "nothing issued");
    h.press(KeyCode::Enter).await;
    assert_eq!(h.limit_drawn(), None, "not stopped yet");
    // Neither Tab, Right nor Shift-Tab finds it.
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Right).await;
    assert_eq!(h.app().focus(), Focus::Download);
    for want in [
        Focus::Pattern,
        Focus::History,
        Focus::Results,
        Focus::Download,
    ] {
        h.press(KeyCode::BackTab).await;
        assert_eq!(h.app().focus(), want);
    }
    h.press(KeyCode::BackTab).await;

    // The stop shows it, and leaves focus where it was.
    h.until_limit().await;
    assert_eq!(h.limit_drawn().unwrap(), ["Raise 2 to", "20", "5+ found"]);
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.run_to_end().await;

    // An edit hides it; undoing the edit brings it back.
    h.type_text("x").await;
    assert_eq!(h.limit_drawn(), None, "the box holds another glob");
    h.backspaces(1).await;
    assert!(h.limit_drawn().is_some());

    // Shift-Tab, then Right, reach it.
    for want in [
        Focus::History,
        Focus::Results,
        Focus::Limit,
        Focus::Download,
    ] {
        h.press(KeyCode::BackTab).await;
        assert_eq!(h.app().focus(), want);
    }
    h.press(KeyCode::Right).await;
    assert_eq!(h.app().focus(), Focus::Limit);

    // Hidden while the raised re-run lists, and back when it stops at the
    // second `*`, naming the raised limit.
    h.press(KeyCode::Enter).await;
    h.until_parked(&reached, 1).await;
    assert_eq!(phase(&h), "Running");
    assert_eq!(h.limit_drawn(), None, "the re-run is listing");
    release.cancel();
    h.run_to_end().await;
    assert_eq!(
        h.limit_drawn().unwrap(),
        ["Raise 20 to", "200", "25+ found"]
    );

    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    h.run_to_end().await;
    assert_eq!(h.limit_drawn(), None, "the re-run completed");
    assert_eq!(h.row_keys().len(), 25);
}

/// Tab, Enter from the pattern box is the download gesture, whenever the
/// control appears: a raise can't be taken back.
#[tokio::test(start_paused = true)]
async fn tab_enter_from_the_pattern_never_raises() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Appears {
        Never,
        BeforeTab,
        BetweenTabAndEnter,
    }
    for appears in [
        Appears::Never,
        Appears::BeforeTab,
        Appears::BetweenTabAndEnter,
    ] {
        let (mut h, fake) = limited();
        h.type_text(if appears == Appears::Never {
            "d0/*"
        } else {
            "*/x"
        })
        .await;
        h.press(KeyCode::Enter).await;
        match appears {
            Appears::Never => h.run_to_end().await,
            Appears::BeforeTab => h.until_limit().await,
            Appears::BetweenTabAndEnter => assert!(h.app().limit_box().is_none()),
        }
        h.press(KeyCode::Tab).await;
        if appears == Appears::BetweenTabAndEnter {
            h.until_limit().await;
        }
        assert_eq!(h.app().focus(), Focus::Download, "{appears:?}");
        assert_eq!(h.limit_drawn().is_some(), appears != Appears::Never);
        let query = h.app().view.phase().id();
        h.press(KeyCode::Enter).await;
        assert!(h.app().sheet.is_some(), "{appears:?}");
        assert_eq!(h.app().focus(), Focus::Download, "{appears:?}");
        assert_eq!(h.app().view.phase().id(), query, "{appears:?}: issued");
        let requests = fake.requests().len();
        h.run_to_end().await;
        assert_eq!(fake.requests().len(), requests, "{appears:?}");
    }
}

/// Row 5 in the limit control: a text that is no limit says why, and Enter
/// there runs nothing.
#[tokio::test(start_paused = true)]
async fn a_refused_limit_runs_nothing_and_says_why() {
    let (mut h, fake) = limited();
    h.list("*/x").await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Char('x')).await;
    assert_eq!(h.limit_drawn().unwrap()[1], "20", "a letter is ignored");
    let query = h.app().view.phase().id();
    let requests = fake.requests().len();
    let past_usize = format!("{}0", usize::MAX);
    for (text, why) in [
        ("", "type a number"),
        ("0", "not over 2"),
        ("2", "not over 2"),
        (past_usize.as_str(), "too large"),
    ] {
        h.clear_line().await;
        h.type_text(text).await;
        assert_eq!(h.app().limit_box().unwrap().text().value(), text);
        assert_eq!(h.limit_drawn().unwrap()[2], why, "{text:?}");
        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().focus(), Focus::Limit, "{text:?}");
        assert_eq!(h.app().view.phase().id(), query, "{text:?}");
        assert!(!h.app().view.typing(), "{text:?}: no debounce");
    }
    assert_eq!(fake.requests().len(), requests);
    // The next number up is a limit.
    h.clear_line().await;
    h.type_text("3").await;
    assert_eq!(h.limit_drawn().unwrap()[2], "5+ found");
    h.press(KeyCode::Enter).await;
    assert_ne!(h.app().view.phase().id(), query);
}

/// The limit is the TUI's: a raise holds for a new glob, and for an entry
/// an earlier limit stopped.
#[tokio::test(start_paused = true)]
async fn a_raised_limit_holds_for_later_queries() {
    let (mut h, _fake) = limited();
    h.list("*/y").await;
    h.backspaces(1).await;
    h.list("x").await;
    assert_eq!(h.history(), [("*/x", FAILED), ("*/y", FAILED)]);
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    h.run_to_end().await;

    h.backspaces(1).await;
    h.list("z").await;
    assert_eq!(h.app().pattern.value(), "*/z");
    assert_eq!(h.row_keys().len(), 5);

    h.focus_history().await;
    h.press(KeyCode::End).await;
    assert_eq!(h.selected_glob().as_deref(), Some("*/y"));
    h.press(KeyCode::Char('r')).await;
    h.run_to_end().await;
    assert_eq!(h.row_keys(), ["d0/y", "d1/y", "d2/y", "d3/y", "d4/y"]);
    assert_eq!(
        h.history(),
        ["*/y", "*/z", "*/x"].map(|glob| (glob, RunState::Complete))
    );
}

/// On an 80-column terminal the hints of every control are whole, with the
/// limit control shown and without.
#[tokio::test(start_paused = true)]
async fn every_controls_hints_fit_80_columns() {
    let (mut h, _fake) = limited();
    let mut seen = Vec::new();
    for shown in LIMIT_SHOWN {
        if shown == LimitShown::Yes {
            h.type_text("*/x").await;
            h.run_to_end().await;
        }
        assert_eq!(LimitShown::of(h.app().limit_box()), shown);
        let first = h.app().focus();
        loop {
            let focus = h.app().focus();
            // The widest frame leaves 78 columns.
            let words = |hints: &[Hint]| {
                let words: Vec<&str> = hints.iter().map(|h| h.words).collect();
                words.join(" · ")
            };
            for hints in all_panes()
                .into_iter()
                .flat_map(|panes| every_hint(focus, shown, panes))
            {
                let words = words(hints);
                assert!(words.chars().count() <= 78, "{focus:?}: {words}");
            }
            let line = row(&render_wide(h.app(), h.clock.now(), 80), HEIGHT - 2);
            let now = words(every_hint(focus, shown, NO_ROWS)[0]);
            assert!(line.contains(&now), "{focus:?}: {line}");
            seen.push((shown == LimitShown::Yes, focus));
            h.press(KeyCode::BackTab).await;
            if h.app().focus() == first {
                break;
            }
        }
    }
    assert_eq!(seen.len(), 2 * Focus::ALL.len() - 1, "{seen:?}");
}

/// On an 80-column terminal nothing of the control or the status it
/// explains is cut, and the Download button doesn't move.
#[tokio::test(start_paused = true)]
async fn the_limit_control_fits_80_columns() {
    let (mut h, _fake) = limited();
    let screen = |h: &Harness<FakeKeyspace>| render_wide(h.app(), h.clock.now(), 80);
    let button = |buf: &Buffer| column_of(buf, 1, "Download");
    let hidden = button(&screen(&h));

    // 1.5 MB of matches, then a stop at a nine-digit limit.
    let nine = small(999_999_999);
    h.type_text("*/x").await;
    h.press(KeyCode::Enter).await;
    let half = |key: &str| {
        PrefixResult::Object(S3Object {
            key: key.to_owned(),
            size: 750_000,
            last_modified: DateTime::from_secs(0),
            etag: None,
            storage_class: None,
            checksum_algorithms: None,
            restore_status: None,
        })
    };
    let matches = QueryEvent::Matches(vec![half("a"), half("b")]);
    h.screen
        .apply(Input::Driver(driver::Input::Query(matches)))
        .unwrap();
    h.run_to_end().await;
    assert_eq!(h.step().await.input, "tick");
    h.clock.0.fetch_add(42, Ordering::SeqCst);
    let status = row(&screen(&h), HEIGHT - 3);
    assert!(
        status.starts_with("│2 matches · 1.50 MB · incomplete · prefix limit "),
        "{status}"
    );
    assert!(status.contains(" cache "), "{status}");
    assert!(status.ends_with(" · listed 42s ago│"), "{status}");

    h.press(KeyCode::Enter).await;
    let hit = PrefixLimit::at(nine, "*/x", nine.get());
    h.screen
        .apply(Input::Driver(driver::Input::Query(
            QueryEvent::LimitReached(hit),
        )))
        .unwrap();
    let shown = screen(&h);
    assert_eq!(button(&shown), hidden);
    assert_eq!(cell(&shown, 80 - 12, 0), "┌");
    assert_eq!(cell(&shown, 80 - 12 - 1, 0), "┐", "the control's corner");
    assert_eq!(
        limit_columns(&shown),
        ["Raise 999999999 to", "9999999990", "999999999+ found"]
    );
    assert!(row(&shown, 1).contains("s3://bkt/*/x"));

    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Tab).await;
    assert_eq!(h.app().focus(), Focus::Limit);
    for (text, why) in [
        (String::new(), "type a number"),
        (format!("{}0", usize::MAX), "too large"),
        ("1".to_owned(), "not over 999999999"),
    ] {
        h.clear_line().await;
        h.type_text(&text).await;
        assert_eq!(limit_columns(&screen(&h))[2], why);
    }
}

/// At 80 columns a long bucket name is cut, and says so, before the glob
/// loses its room; the glob's hidden start and end are marked; and the
/// cursor stays in the pattern box, with the limit control and without.
#[tokio::test(start_paused = true)]
async fn a_long_bucket_name_leaves_the_glob_its_room() {
    const GLOB: &str = "2013/05/20/K*/*_2358*.gz.tmp";
    const WHOLE: &str = "s3://abcdefghijklmnopqrstuvwxyzabcd/2013/05/20/K*/*_2358*.gz.tmp";
    // (bucket length, control shown, then with the cursor at the glob's end
    // and at its start: the text in the box and the cursor's column in it)
    let cut = [
        (
            "s3://abcdefghijklmnopqrstuvwxyzabcdefghi…/…5/20/K*/*_2358*.gz.tmp",
            65,
        ),
        (
            "s3://abcdefghijklmnopqrstuvwxyzabcdefghi…/2013/05/20/K*/*_2358*.g…",
            42,
        ),
    ];
    let cut_more = [
        ("s3://abcdefghijklm…/…5/20/K*/*_2358*.gz.tmp", 43),
        ("s3://abcdefghijklm…/2013/05/20/K*/*_2358*.g…", 20),
    ];
    for (len, shown, want) in [
        (30, false, [(WHOLE, 64), (WHOLE, 36)]),
        (38, false, cut),
        (63, false, cut),
        (30, true, cut_more),
        (38, true, cut_more),
        (63, true, cut_more),
    ] {
        let bucket: String = ('a'..='z').cycle().take(len).collect();
        let fake = FakeKeyspace::new(five_dirs(), 100);
        let options = glob_options(2);
        let mut h = Harness::in_bucket(&bucket, fake, GLOB, options, ErrorPolicy::KeepGoing);
        if shown {
            let hit = PrefixLimit::at(small(2), "*", 5);
            h.screen
                .apply(Input::Driver(driver::Input::Query(
                    QueryEvent::LimitReached(hit),
                )))
                .unwrap();
        }
        for (key, (text, column)) in [KeyCode::End, KeyCode::Home].into_iter().zip(want) {
            let case = format!("{len} {shown} {key:?}");
            h.press(key).await;
            let mut terminal = Terminal::new(TestBackend::new(80, HEIGHT)).unwrap();
            terminal.draw(|frame| h.screen.draw(frame, at(0))).unwrap();
            let line = row(terminal.backend().buffer(), 1);
            let inside = if shown { 44 } else { 66 };
            let boxed: String = line.chars().take(inside + 2).collect();
            assert_eq!(boxed, format!("┃{text:<inside$}┃"), "{case}");
            let cursor = terminal.get_cursor_position().unwrap();
            assert_eq!((cursor.x, cursor.y), (column + 1, 1), "{case}");
        }
    }
}
