//! The start screen in cells: what is drawn where, and what a click on a cell
//! is. What the screen then does is tested in the core.

use ratatui::crossterm::event::MouseButton;
use ratatui::layout::{Position, Rect, Size};

use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use crate::tui::line_view::Columns;
use crate::tui::render;
use crate::tui::start::{Input, StartScreen};
use s3glob::app::driver::DOUBLE_CLICK;
use s3glob::app::line_edit::Keymap;
use s3glob::app::start::{Action, Flow, StartFocus, StartViewport};
use s3glob::app::testing::start as begin;

/// A screen that has read [`LOG`], and has two profiles.
async fn screen(width: u16, height: u16) -> (StartScreen, StartProbe) {
    let (mut start, mut probe) = begin(true, false, Keymap::Terminal, StartViewport::default());
    let profiles = ["company-production-administrator", "work"];
    probe.read(&mut start, LOG, &profiles).await;
    (StartScreen::over(start, Size { width, height }), probe)
}

fn drawn(screen: &StartScreen, size: Size) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(size.width, size.height)).unwrap();
    let now = at(START_NOW);
    terminal.draw(|frame| screen.draw(frame, now)).unwrap();
    let buffer = terminal.backend().buffer();
    (0..size.height)
        .map(|y| (0..size.width).map(|x| buffer[(x, y)].symbol()).collect())
        .collect()
}

fn mouse(screen: &mut StartScreen, kind: MouseEventKind, column: u16, row: u16) -> Flow {
    let event = MouseEvent {
        kind,
        column,
        row,
        modifiers: KeyModifiers::NONE,
    };
    screen.apply(Input::Terminal(Event::Mouse(event))).unwrap()
}

/// What a press and a release of the left button do, and what a release alone,
/// or on another cell, doesn't.
#[tokio::test(start_paused = true)]
async fn a_click_is_on_what_is_drawn_there() {
    let size = Size::new(80, 24);
    // The row of `noaa-goes16`, the second.
    let (goes, logs) = (5, 4);
    let find = |lines: &[String], what: &str, y: u16| {
        let line = &lines[usize::from(y)];
        let byte = line
            .find(what)
            .unwrap_or_else(|| panic!("{what} in {line}"));
        u16::try_from(line[..byte].chars().count()).unwrap()
    };
    let (mut screen, mut probe) = screen(80, 24).await;
    let lines = drawn(&screen, size);
    assert!(
        lines[usize::from(goes)].contains("noaa-goes16"),
        "{lines:?}"
    );
    let said = |screen: &StartScreen| status::sign_in_words(screen.state(), &Columns, 40);

    // The arrows change the choice, and the rest of the control only takes the
    // keys.
    let (left, right) = (find(&lines, "◂", 1), find(&lines, "▸", 1));
    mouse(&mut screen, LEFT_DOWN, right, 1);
    assert_eq!(said(&screen), "company-production-administrator");
    mouse(&mut screen, LEFT_DOWN, left + 5, 1);
    assert_eq!(said(&screen), "company-production-administrator");
    assert_eq!(screen.state().focus(), StartFocus::SignIn);
    mouse(&mut screen, LEFT_DOWN, left, 1);
    assert_eq!(said(&screen), "AWS default");
    mouse(&mut screen, LEFT_DOWN, 5, 1);
    assert_eq!(screen.state().focus(), StartFocus::Box);

    // The button's own corners, and the cells beside them.
    let open = columns_of("Open", &lines);
    for (x, focus) in [
        (open.start - 1, StartFocus::Box),
        (open.end, StartFocus::SignIn),
    ] {
        mouse(&mut screen, LEFT_DOWN, x, 0);
        assert_eq!(screen.state().focus(), focus, "{x}");
    }
    for (x, y) in [
        (open.start, 0),
        (open.end - 1, 0),
        (open.start, 2),
        (open.end - 1, 2),
    ] {
        mouse(&mut screen, LEFT_DOWN, x, y);
        assert!(status::start_message(screen.state(), &Columns, 78).len() == 1);
        assert_eq!(screen.state().focus(), StartFocus::Box);
        for code in [KeyCode::Char('x'), KeyCode::Backspace] {
            let key = Event::Key(press_key(code));
            screen.apply(Input::Terminal(key)).unwrap();
        }
        assert!(status::start_message(screen.state(), &Columns, 78).is_empty());
    }

    // A row opens when it is let go on the row it was pressed on.
    for (press, release) in [
        (Some(goes), logs),
        (None, goes),
        (Some(1), goes),
        (Some(20), 20),
        (Some(3), 3),
    ] {
        if let Some(y) = press {
            mouse(&mut screen, LEFT_DOWN, 10, y);
        }
        mouse(&mut screen, LEFT_DRAG, 10, release);
        mouse(&mut screen, LEFT_UP, 10, release);
        assert!(probe.attempted().is_none(), "{press:?} to {release}");
    }
    let other = MouseButton::Right;
    mouse(&mut screen, MouseEventKind::Down(other), 10, goes);
    mouse(&mut screen, MouseEventKind::Up(other), 10, goes);
    assert!(probe.attempted().is_none());
    mouse(&mut screen, LEFT_DOWN, 10, goes);
    mouse(&mut screen, LEFT_UP, 60, goes);
    assert!(probe.attempted().is_some());
    assert!(screen.state().text().value().starts_with("noaa-goes16/ABI"));
    // The release is no click on Stop, and a press there is one.
    tokio::time::advance(DOUBLE_CLICK).await;
    mouse(&mut screen, LEFT_UP, open.start, 1);
    assert!(screen.state().is_connecting());
    mouse(&mut screen, LEFT_DOWN, open.start, 1);
    assert!(!screen.state().is_connecting());
}

/// Where the button with this word is.
fn columns_of(word: &str, lines: &[String]) -> std::ops::Range<u16> {
    let button = format!("│ {word} │");
    let line = &lines[1];
    let from = line[..line.find(&button).unwrap()].chars().count();
    let from = u16::try_from(from).unwrap();
    from..from + u16::try_from(button.chars().count()).unwrap()
}

/// Open becomes Stop, and nothing else of its row moves; at 52 columns too. In a
/// narrower terminal the box has what is left.
#[tokio::test(start_paused = true)]
async fn the_button_changes_only_its_word() {
    for width in [80, 52] {
        let size = Size::new(width, 24);
        let (mut screen, _probe) = screen(width, 24).await;
        for code in [KeyCode::Char('b'), KeyCode::Tab, KeyCode::Tab] {
            let key = Event::Key(press_key(code));
            screen.apply(Input::Terminal(key)).unwrap();
        }
        assert_eq!(screen.state().focus(), StartFocus::Button);
        // The thick frame is what says that it has the keys.
        let focused = drawn(&screen, size);
        assert!(focused[1].contains("┃ Open ┃"), "{focused:?}");
        let esc = Event::Key(press_key(KeyCode::Esc));
        screen.apply(Input::Terminal(esc)).unwrap();
        let before = drawn(&screen, size);
        let open = columns_of("Open", &before);
        mouse(&mut screen, LEFT_DOWN, open.start, 1);
        assert_eq!(screen.state().action(), Action::Stop);
        let after = drawn(&screen, size);
        assert_eq!(columns_of("Stop", &after), open);
        let thin = |line: &String| line.replace(['┃', '│'], "|").replace('▏', " ");
        assert_eq!(
            thin(&after[1]).trim_end(),
            thin(&before[1]).replace("Open", "Stop").trim_end()
        );
    }
    for width in 0..52 {
        let (screen, _probe) = screen(width, 24).await;
        drawn(&screen, Size::new(width, 24));
    }
}

/// A click that comes as the bucket opens is on none of the next screen's
/// controls that start something: that is Download.
#[tokio::test(start_paused = true)]
async fn nothing_that_starts_lies_under_the_button() {
    for width in 52..=200 {
        let (screen, _probe) = screen(width, 24).await;
        let size = Size::new(width, 24);
        let open = columns_of("Open", &drawn(&screen, size));
        let button = Rect::new(open.start, 0, open.end - open.start, 3);
        for limit in [LimitShown::No, LimitShown::Yes] {
            let next = render::layout(Rect::from((Position::ORIGIN, size)), limit);
            assert!(!next.download.intersects(button), "{width} {limit:?}");
            let covered = next.pattern.union(next.limit);
            assert_eq!(covered.intersection(button), button, "{width} {limit:?}");
        }
    }
}

/// The rows stay under the pointer of a list that the wheel turned.
#[tokio::test(start_paused = true)]
async fn the_wheel_turns_the_list_under_the_pointer() {
    // Three rows, the last of which counts the rest.
    let (mut screen, mut probe) = screen(80, 11).await;
    let size = Size::new(80, 11);
    let rows = |screen: &StartScreen| drawn(screen, size)[4..7].join("\n");
    let first = rows(&screen);
    assert!(
        first.contains("logs/2026-*/*.gz") && first.contains("… and 3 older"),
        "{first}"
    );
    mouse(&mut screen, MouseEventKind::ScrollDown, 10, 1);
    assert_eq!(rows(&screen), first);
    mouse(&mut screen, MouseEventKind::ScrollDown, 10, 5);
    let last = rows(&screen);
    assert!(
        last.contains("scratch/tmp/*") && !last.contains("older"),
        "{last}"
    );
    let line = last
        .lines()
        .position(|line| line.contains("team-data"))
        .unwrap();
    let y = 4 + u16::try_from(line).unwrap();
    mouse(&mut screen, LEFT_DOWN, 10, y);
    mouse(&mut screen, LEFT_UP, 10, y);
    assert!(probe.attempted().is_some());
    assert_eq!(screen.state().text().value(), "team-data/exports/**");
}

/// A frame of each part, after a refusal: the message, the choice cut to its
/// control, and the rows with what is said of them at the right.
#[tokio::test(start_paused = true)]
async fn the_start_screen_is_drawn() {
    let size = Size::new(80, 14);
    let (mut screen, mut probe) = screen(80, 14).await;
    for code in [
        KeyCode::Tab,
        KeyCode::Right,
        KeyCode::Down,
        KeyCode::Down,
        KeyCode::Enter,
    ] {
        screen
            .apply(Input::Terminal(Event::Key(press_key(code))))
            .unwrap();
    }
    let connecting = drawn(&screen, size);
    assert_eq!(
        connecting[11].trim_matches(['│', ' ']),
        "Connecting to s3://noaa-goes16…"
    );
    assert!(
        connecting[5].starts_with("│> noaa-goes16"),
        "{connecting:?}"
    );
    // `NoCredentials`.
    probe.attempted().unwrap().refuse(0);
    let answered = screen
        .next_input(
            &mut futures::stream::pending(),
            &mut futures::stream::pending(),
        )
        .await;
    screen.apply(answered).unwrap();
    let expected = "\
┏ Bucket, or bucket/glob ━━━━━━━━━━━━━━━━━━━━━━┓┌──────┐┌ Sign in with ────────┐
┃…adC/2026/001/*/OR_ABI-L1b-RadC-M6C01_G16*.nc ┃│ Open ││◂   no credentials   ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
┌ Recent searches · 5 ─────────────────────────────────────────────────────────┐
│  logs/2026-*/*.gz                                     42 matches · ran 1h ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  logs/2025-12-*/api/**/error-*.json.gz              1204 matches · ran 5h ago│
│… and 2 older                                                                 │
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│No AWS credentials were found                                                 │
│Choose a profile, or “no credentials” for a public bucket (Tab, then ←→)      │
│Enter: try again · ↓: recent · Tab: sign in · Ctrl-C quit                     │
└──────────────────────────────────────────────────────────────────────────────┘";
    assert_eq!(drawn(&screen, size).join("\n"), expected);
}

/// On a low terminal the foot's empty lines go first, and then the list's rows;
/// a message is never what goes.
#[tokio::test(start_paused = true)]
async fn a_low_terminal_keeps_what_is_said() {
    let parts = |height: u16| async move {
        let (mut screen, mut probe) = screen(80, height).await;
        let size = Size::new(80, height);
        let list = |screen: &StartScreen| {
            let rows = |line: &&String| line.contains(" matches · ") || line.contains(" older");
            drawn(screen, size).iter().filter(rows).count()
        };
        let choosing = list(&screen);
        for code in [KeyCode::Char('b'), KeyCode::Enter] {
            screen
                .apply(Input::Terminal(Event::Key(press_key(code))))
                .unwrap();
        }
        probe.attempted().unwrap().refuse(0);
        let answered = screen
            .next_input(
                &mut futures::stream::pending(),
                &mut futures::stream::pending(),
            )
            .await;
        screen.apply(answered).unwrap();
        let text = drawn(&screen, size).join("\n");
        assert!(
            text.contains("No AWS credentials were found"),
            "{height}: {text}"
        );
        assert!(text.contains("Choose a profile, or"), "{height}: {text}");
        assert!(text.contains("Enter: try again"), "{height}: {text}");
        let left = list(&screen);
        if left > 0 {
            // The core knows of the lines that went.
            for _ in 0..2 {
                mouse(&mut screen, MouseEventKind::ScrollDown, 10, 4);
            }
            let last = drawn(&screen, size).join("\n");
            assert!(last.contains("scratch/tmp/*"), "{height}: {last}");
        }
        (choosing, left)
    };
    assert_eq!(parts(15).await, (5, 5));
    assert_eq!(parts(13).await, (5, 3));
    assert_eq!(parts(11).await, (3, 1));
    assert_eq!(parts(9).await, (1, 0));
}
