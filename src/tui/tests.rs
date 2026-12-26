//! What a terminal shows and sends: the layout, the drawn panes and controls,
//! and what the loop does with each input of the terminal's. The query state
//! machine and the keys are tested in `s3glob::app::tests`, which has their
//! tables. Each test here drives a `Screen` and its `Driver` through the real
//! `next_input` and `apply`. The way back's are in [`back`], the mouse's in
//! [`mouse`], what the wheel leaves behind in [`wheel`], the downloads' in
//! [`download`], a preview's in [`look`] and the marked files' in [`marks`].

mod back;
mod download;
mod help;
mod look;
mod marks;
mod mouse;
mod start;
mod wheel;

use std::io;
use std::time::Duration;

use aws_sdk_s3::primitives::DateTime;
use futures::FutureExt as _;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::event::{
    Event, KeyEvent, KeyEventKind, KeyModifiers, MouseEvent, MouseEventKind,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::clipboard;
use super::keys::tests::event_of;
use super::render::{TextSelection, draw};
use super::screen::{Flow, Input, Screen};
use super::stop::Stop;
use crate::listing::fake::FakeKeyspace;
use crate::listing::parked::Parked;
use crate::listing::{PageRequest, PageSource};
use crate::session::{Clock as _, ListedAt, QueryEvent, RunState};
use s3glob::app::driver::{self, Config, DEBOUNCE, Driver, PhaseView};
use s3glob::app::input::{Hint, HistoryAt, KeyClass, Pane, ResultsShow};
use s3glob::app::key::{Key, KeyCode, Modifiers};
use s3glob::app::scroll::Scroll;
use s3glob::app::state::{App, Focus, LimitShown};
use s3glob::app::status;
use s3glob::app::testing::*;
use s3glob::glob_matcher::{PrefixLimit, PrefixResult};
use s3glob::object::S3Object;
use s3glob::run_control::ErrorPolicy;
use s3glob::stop::StopSignal;

const WIDTH: u16 = 120;

const HEIGHT: u16 = 36;

/// A tape is recorded in the person's own environment.
#[test]
fn every_tape_turns_the_history_off() {
    let demo = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("demo");
    let mut checked = 0;
    for tape in std::fs::read_dir(demo).unwrap() {
        let tape = tape.unwrap().path();
        let text = std::fs::read_to_string(&tape).unwrap();
        if text.contains("s3glob tui") {
            let off = |line: &str| line.trim() == r#"Env S3GLOB_HISTORY "false""#;
            assert!(text.lines().any(off), "{}", tape.display());
            checked += 1;
        }
    }
    assert!(checked > 0);
}

// ---------------------------------------------------------------------
// Rendering helpers
// ---------------------------------------------------------------------

fn render_wide(app: &App, now: ListedAt, width: u16) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(width, HEIGHT)).unwrap();
    terminal
        .draw(|frame| draw(frame, app, TextSelection::default(), None, None, now))
        .unwrap();
    terminal.backend().buffer().clone()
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

/// The event of pressing `code`.
fn press_key(code: KeyCode) -> KeyEvent {
    event_of(Key::new(code, Modifiers::NONE))
}

/// The release of `code`, which some terminals report.
fn released(code: KeyCode) -> Event {
    Event::Key(KeyEvent {
        kind: KeyEventKind::Release,
        ..press_key(code)
    })
}

// ---------------------------------------------------------------------
// The layout and the keys
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_empty_layout_puts_download_beside_the_pattern_and_history_beside_results() {
    let (h, _fake) = Harness::fake(&[], 1);
    let buf = h.screen();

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

#[tokio::test(start_paused = true)]
async fn a_long_wide_pattern_keeps_the_cursor_inside_the_box() {
    let mut terminal = Terminal::new(TestBackend::new(30, HEIGHT)).unwrap();
    let fake = FakeKeyspace::new(Vec::<String>::new(), 1);
    let mut h = Harness::in_bucket("b", fake, "", glob_options(9), ErrorPolicy::KeepGoing);
    h.type_text("日本語のパターンはとても長いです").await;
    terminal
        .draw(|frame| draw(frame, h.app(), TextSelection::default(), None, None, at(0)))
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

struct Harness<S: PageSource> {
    screen: Screen<S>,
    keys: UnboundedSender<io::Result<Event>>,
    events: UnboundedReceiver<io::Result<Event>>,
    stop: UnboundedSender<Stop>,
    stops: UnboundedReceiver<Stop>,
    fixture: Fixture<S>,
}

fn screen_input_name(input: &Input) -> &'static str {
    match input {
        Input::Stop(_) => "stop",
        Input::Terminal(Event::Key(_)) => "key",
        Input::Terminal(Event::Mouse(_)) => "mouse",
        Input::Terminal(_) => "terminal",
        Input::TerminalEnded => "terminal_ended",
        Input::TerminalError(_) => "terminal_error",
        Input::Driver(input) => input_name(input),
    }
}

impl<S: PageSource> Drive for Harness<S> {
    type Source = S;
    type Flow = Flow;

    fn on(fixture: Fixture<S>, config: Config<S>) -> Self {
        let screen = Screen::new(
            config,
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
            fixture,
        }
    }

    fn fixture(&self) -> &Fixture<S> {
        &self.fixture
    }

    fn driver(&self) -> &Driver<S> {
        self.screen.driver()
    }

    fn driver_mut(&mut self) -> &mut Driver<S> {
        self.screen.driver_mut()
    }

    fn send_key(&mut self, key: Key) {
        self.send(Event::Key(event_of(key)));
    }

    async fn step(&mut self) -> Step<Flow> {
        let input = self
            .screen
            .next_input(&mut self.events, &mut self.stops)
            .await;
        let name = screen_input_name(&input);
        let flow = self.screen.apply(input).unwrap();
        Step { input: name, flow }
    }

    fn nothing_ready(&mut self) -> bool {
        self.screen
            .next_input(&mut self.events, &mut self.stops)
            .now_or_never()
            .is_none()
    }

    fn feed(&mut self, input: driver::Input) -> Flow {
        self.screen.apply(Input::Driver(input)).unwrap()
    }
}

/// A person's second press of a key comes about this long after the first.
const SECOND_PRESS: Duration = Duration::from_millis(200);

impl<S: PageSource> Harness<S> {
    /// Press the key that asked the question again, and wait until that answers.
    async fn press_again(&mut self, code: KeyCode) -> Flow {
        tokio::time::advance(SECOND_PRESS).await;
        self.key(code);
        loop {
            let Step { input, flow } = self.step().await;
            if input == "answer_due" {
                return flow;
            }
            assert_eq!(flow, Flow::Continue, "{input}");
        }
    }

    fn send(&self, event: Event) {
        self.keys.unbounded_send(Ok(event)).unwrap();
    }

    fn screen(&self) -> Buffer {
        let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
        let now = self.fixture.clock.now();
        terminal.draw(|frame| self.screen.draw(frame, now)).unwrap();
        terminal.backend().buffer().clone()
    }

    fn status(&self) -> String {
        row(&self.screen(), HEIGHT - 3)
    }

    fn results_title(&self) -> String {
        row(&self.screen(), 3)
    }
}

/// At 80 columns, until S3 answers.
#[tokio::test(start_paused = true)]
async fn the_status_line_says_why_a_search_waits() {
    let mut h = Harness::slow_at_first().await;
    let says = |h: &Harness<_>, want: &str| {
        let mut terminal = Terminal::new(TestBackend::new(80, HEIGHT)).unwrap();
        terminal.draw(|frame| h.screen.draw(frame, at(0))).unwrap();
        let line = row(terminal.backend().buffer(), HEIGHT - 3);
        assert!(line.starts_with(&format!("│{want} ")), "{want}: {line}");
    };
    h.issue("a/*").await;
    says(&h, "listing · 0 matches");
    h.for_secs(7).await;
    says(&h, "listing · no answer for 7s · 0 matches");
    h.for_secs(63).await;
    let again = "listing · no answer for 70s, trying again · 0 matches";
    says(&h, again);
    h.run_to_end().await;
    says(&h, "1 match · 0 B");
    h.issue("b/*").await;
    h.for_secs(7).await;
    let slow = "listing · S3 asks to slow down, trying again in 5s · 0 matches";
    says(&h, slow);
    h.run_to_end().await;
    says(&h, "1 match · 0 B");
}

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

// ---------------------------------------------------------------------
// The other rows
// ---------------------------------------------------------------------

fn other_events() -> [(Event, &'static str); 4] {
    [
        (Event::FocusGained, "terminal"),
        (Event::FocusLost, "terminal"),
        (released(KeyCode::Char('a')), "key"),
        (released(KeyCode::Tab), "key"),
    ]
}

/// Rows 5 and 26, in every phase: a key's release and what isn't a key.
#[tokio::test(start_paused = true)]
async fn other_terminal_events_change_nothing() {
    for kind in PHASES {
        let (mut h, _release) = Harness::in_phase(kind).await;
        let pattern = h.app().pattern().value().to_owned();
        let history = h.app().view().history().to_vec();
        for (event, input) in other_events() {
            h.send(event);
            assert_eq!(
                h.step().await,
                Step {
                    input,
                    flow: Flow::Continue
                }
            );
        }
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert_eq!(h.app().pattern().value(), pattern);
        assert_eq!(h.app().focus(), Focus::Pattern);
        assert!(!h.app().view().typing());
        assert_eq!(h.app().view().history(), history);
    }
}

/// What it then does is the core's to test. Here it goes to the box, and what it says
/// comes in the place of what was said of a copy.
#[tokio::test(start_paused = true)]
async fn a_paste_is_an_input_and_ends_the_notice_of_a_copy() {
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.list("foo/*").await;
    for (focus, long) in [(Focus::Results, false), (Focus::Pattern, true)] {
        h.focus_on(focus).await;
        h.drag((32, 4), (33, 4)).await;
        assert!(
            h.hint_line().starts_with("sent 1 line"),
            "{}",
            h.hint_line()
        );
        h.send(Event::Paste("a".repeat(5000)));
        let input = "terminal";
        let flow = Flow::Continue;
        assert_eq!(h.step().await, Step { input, flow });
        assert_eq!(h.app().pattern().value(), "foo/*");
        let says = if long { "Too long: " } else { "sent 1 line" };
        assert!(h.hint_line().starts_with(says), "{}", h.hint_line());
    }
}

/// The test of what the loop does with `input` in every phase, for the inputs
/// that aren't the driver's own, whose table is `query_table_is_exhaustive`.
fn test_of(input: &Input) -> Option<&'static str> {
    match input {
        Input::Stop(_) => Some("a_stop_ends_the_loop_with_its_reason"),
        Input::TerminalEnded => Some("the_input_ending_quits"),
        Input::TerminalError(_) => Some("an_input_error_ends_the_loop_with_it"),
        Input::Terminal(event) => match event {
            Event::Resize(..) => Some("a_resize_keeps_the_selection_in_view"),
            Event::FocusGained | Event::FocusLost => Some("other_terminal_events_change_nothing"),
            Event::Paste(_) => Some("a_paste_is_an_input_and_ends_the_notice_of_a_copy"),
            Event::Key(_) | Event::Mouse(_) => None,
        },
        Input::Driver(_) => None,
    }
}

#[test]
fn every_input_of_the_terminal_has_its_test() {
    for input in [
        Input::Stop(Stop::InputEnded),
        Input::TerminalEnded,
        Input::TerminalError(io::Error::other("x")),
        Input::Terminal(Event::Resize(1, 1)),
        Input::Terminal(Event::FocusGained),
        Input::Terminal(Event::FocusLost),
        Input::Terminal(Event::Paste(String::new())),
    ] {
        let test = test_of(&input).unwrap();
        let written = include_str!("tests.rs").contains(&format!("async fn {test}()"));
        assert!(written, "no test {test}");
    }
}

/// The core's tables name the tests here that hold a row by what is drawn. The
/// core can't see this package's tests, so a renamed one is found from here.
#[test]
fn every_test_the_core_names_in_the_tui_is_here() {
    let tables = [
        include_str!("../../crates/s3glob-core/src/app/tests.rs"),
        include_str!("../../crates/s3glob-core/src/app/tests/download.rs"),
    ];
    let here = [
        include_str!("tests.rs"),
        include_str!("tests/download.rs"),
        include_str!("tests/marks.rs"),
        include_str!("tests/mouse.rs"),
        include_str!("tests/wheel.rs"),
    ];
    for table in tables {
        let named: Vec<&str> = table
            .split("\"in the TUI: ")
            .skip(1)
            .filter_map(|rest| rest.split('"').next())
            .filter(|name| !name.is_empty())
            .collect();
        assert!(!named.is_empty(), "the tables' marker has changed");
        for name in named {
            let written = here
                .iter()
                .any(|file| file.contains(&format!("fn {name}()")));
            assert!(written, "no test {name}");
        }
    }
}

/// Row 28, in every phase.
#[tokio::test(start_paused = true)]
async fn the_input_ending_quits() {
    for kind in PHASES {
        let (mut h, _release) = Harness::in_phase(kind).await;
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
        let (mut h, _release) = Harness::in_phase(kind).await;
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
            let (mut h, _release) = Harness::in_phase(kind).await;
            h.key(KeyCode::Char('x'));
            h.stop.unbounded_send(stop).unwrap();
            let input = h.screen.next_input(&mut h.events, &mut h.stops).await;
            let err = h.screen.apply(input).unwrap_err();
            assert_eq!(err.to_string(), says, "{kind:?}");
        }
    }
}

// ---------------------------------------------------------------------
// Focus and scrolling (task 013)
// ---------------------------------------------------------------------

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
        let scroll = h.app().view().results_scroll();
        moves.push((code, scroll.selected(), first_shown(&h), more(&h)));
        let at = selected_row(&h.screen()).unwrap();
        assert_eq!(
            results_rows(&h.screen())[usize::from(at - RESULTS_TOP)],
            format!("k/{selected:02}"),
            "{code:?}"
        );
        assert_eq!(
            (scroll.selected(), first_shown(&h), more(&h)),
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
    let scroll = h.app().view().results_scroll();
    assert!(scroll.offset() > 0, "scrolled: {scroll:?}");
    assert!(row(&h.screen(), RESULTS_TOP + RESULTS_ROWS - 1).contains("… and "));
    assert_eq!(key, format!("p/{:03}", scroll.selected()));
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 100);
    let after = h.screen();
    assert_eq!(selected_line_and_key(&after), (line, key));
    assert_eq!(h.app().view().results_scroll(), scroll);
    let below = 100 - scroll.offset() - usize::from(RESULTS_ROWS - 1);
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
    assert_eq!(h.app().view().results_scroll().offset(), 13);
    // 20 rows: 11 inside the results pane; the last row selected shows
    // at its bottom.
    h.send(Event::Resize(WIDTH, 20));
    assert_eq!(h.step().await.input, "terminal");
    assert_eq!(h.app().view().results_scroll().offset(), 29);
    let mut small = Terminal::new(TestBackend::new(WIDTH, 20)).unwrap();
    small.draw(|f| h.screen.draw(f, at(0))).unwrap();
    assert!(row(small.backend().buffer(), 14).contains("k/39"));
    // Growing again leaves the view where it is: the selection is in it.
    h.send(Event::Resize(WIDTH, HEIGHT));
    h.step().await;
    assert_eq!(h.app().view().results_scroll().offset(), 29);

    for kind in PHASES {
        let (mut p, _release) = Harness::in_phase(kind).await;
        p.send(Event::Resize(80, 24));
        assert_eq!(p.step().await.input, "terminal");
        assert_eq!(phase(&p), format!("{kind:?}"));
        assert!(!p.app().view().typing(), "{kind:?}");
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
        if let PhaseView::Listing(progress) = h.app().view().phase().view() {
            assert_eq!(
                h.app().view().history()[0].matches(),
                progress.matched.total()
            );
            checked += 1;
        }
    }
    assert!(checked > 1, "the query ran over several steps: {checked}");
    h.fixture().clock.set(1042);
    h.backspaces(5).await;
    h.list("bar/*").await;

    assert_eq!(h.app().view().history(), h.driver().session_history());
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
    assert_eq!(h.app().pattern().value(), "foo/*");
    assert_eq!(h.app().pattern().cursor(), 5, "the cursor at the end");
    assert!(h.app().view().typing(), "a recall arms the debounce");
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
        let (mut p, _release) = Harness::with_history(kind).await;
        p.focus_history().await;
        let glob = p.selected_glob().unwrap();
        p.press(KeyCode::Enter).await;
        assert_eq!(p.app().focus(), Focus::Pattern, "{kind:?}");
        assert_eq!(p.app().pattern().value(), glob, "{kind:?}");
        assert!(p.app().view().typing(), "{kind:?}");
        assert_eq!(phase(&p), format!("{kind:?}"));
    }
}

// ---------------------------------------------------------------------
// The exhaustiveness guard
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// Picking a match into the pattern (task 028)
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// The limit control (task 038)
// ---------------------------------------------------------------------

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

/// On an 80-column terminal the hints of every control are whole, with the
/// limit control shown and without.
#[tokio::test(start_paused = true)]
async fn every_controls_hints_fit_80_columns() {
    let (mut h, _fake) = Harness::limited();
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
            let line = row(
                &render_wide(h.app(), h.fixture().clock.now(), 80),
                HEIGHT - 2,
            );
            let now = words(status::current_hints(h.app()));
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

/// On an 80-column terminal a pane with no rows wraps what is too long, a
/// parse error here, and cuts nothing.
#[tokio::test(start_paused = true)]
async fn what_stands_in_place_of_rows_is_whole_at_80_columns() {
    let (mut h, _fake) = Harness::fake(&["a"], 10);
    h.list("a[b").await;
    let said = status::instead_of_rows(h.app()).unwrap();
    let buf = render_wide(h.app(), h.fixture().clock.now(), 80);
    let pane =
        super::render::inside(super::render::layout(buf.area, LimitShown::No).pane(Pane::Results));
    let shown: Vec<String> = (pane.y..pane.bottom())
        .map(|y| (pane.x..pane.right()).map(|x| cell(&buf, x, y)).collect())
        .collect();
    assert!(said[0].words.chars().count() > usize::from(pane.width));
    let words = |text: &str| -> String { text.split_whitespace().collect() };
    assert_eq!(words(&shown.concat()), words(&said[0].words));
}

/// On an 80-column terminal nothing of the control or the status it
/// explains is cut, and the Download button doesn't move.
#[tokio::test(start_paused = true)]
async fn the_limit_control_fits_80_columns() {
    let (mut h, _fake) = Harness::limited();
    let screen = |h: &Harness<FakeKeyspace>| render_wide(h.app(), h.fixture().clock.now(), 80);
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
    h.feed(driver::Input::Query(matches));
    h.run_to_end().await;
    assert_eq!(h.step().await.input, "tick");
    h.fixture().clock.set(1042);
    let status = row(&screen(&h), HEIGHT - 3);
    assert!(
        status.starts_with("│2 matches · 1.50 MB · incomplete · prefix limit "),
        "{status}"
    );
    assert!(status.contains(" cache "), "{status}");
    assert!(status.ends_with(" · listed 42s ago│"), "{status}");

    h.press(KeyCode::Enter).await;
    let hit = PrefixLimit::at(nine, "*/x", nine.get());
    h.feed(driver::Input::Query(QueryEvent::LimitReached(hit)));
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
            h.feed(driver::Input::Query(QueryEvent::LimitReached(hit)));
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
