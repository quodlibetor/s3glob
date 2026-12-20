//! The layout and the keys.

use std::time::{Duration, SystemTime};

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::input::{KeyOutcome, handle_key};
use super::render::draw;
use super::state::{App, Focus};
use crate::session::ListedAt;

const WIDTH: u16 = 120;
const HEIGHT: u16 = 36;

fn render(app: &App) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
    terminal.draw(|frame| draw(frame, app, at(0))).unwrap();
    terminal.backend().buffer().clone()
}

fn cell(buf: &Buffer, x: u16, y: u16) -> &str {
    buf[(x, y)].symbol()
}

fn row(buf: &Buffer, y: u16) -> String {
    (0..WIDTH).map(|x| cell(buf, x, y)).collect()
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

fn press_key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::NONE)
}

fn press(app: &mut App, code: KeyCode) -> KeyOutcome {
    handle_key(&mut app.focus, &mut app.pattern, press_key(code))
}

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
    assert_eq!(app.focus, Focus::Download);
    assert_eq!(thick_corners(&app), (false, true));

    press(&mut app, KeyCode::Tab);
    assert_eq!(app.focus, Focus::Pattern);
    assert_eq!(thick_corners(&app), (true, false));

    // The arrows cross only at the pattern's end; inside it they move the
    // cursor.
    press(&mut app, KeyCode::Char('a'));
    press(&mut app, KeyCode::Left);
    press(&mut app, KeyCode::Right);
    assert_eq!(app.focus, Focus::Pattern);
    press(&mut app, KeyCode::Right);
    assert_eq!(app.focus, Focus::Download);
    press(&mut app, KeyCode::Left);
    assert_eq!(app.focus, Focus::Pattern);
    assert_eq!(app.pattern.value(), "a");
}

#[test]
fn q_is_text_in_the_pattern_and_quits_elsewhere_and_ctrl_c_always_quits() {
    let mut app = App::new("bkt".to_owned());
    assert_eq!(press(&mut app, KeyCode::Char('q')), KeyOutcome::Edited);
    assert_eq!(app.pattern.value(), "q");
    let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    assert_eq!(
        handle_key(&mut app.focus, &mut app.pattern, ctrl_c),
        KeyOutcome::Quit
    );
    assert_eq!(app.pattern.value(), "q");

    press(&mut app, KeyCode::Tab);
    assert_eq!(press(&mut app, KeyCode::Char('q')), KeyOutcome::Quit);
}
