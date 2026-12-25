//! The start screen in cells: what is drawn where, and what a click on a cell
//! is. What the screen then does is tested in the core.

use std::sync::Arc;

use clap::Parser as _;
use ratatui::crossterm::event::MouseButton;
use ratatui::layout::{Position, Rect, Size};

use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use crate::tui::line_view::Columns;
use crate::tui::render;
use crate::tui::start::{Input, StartScreen};
use s3glob::app::driver::DOUBLE_CLICK;
use s3glob::app::line_edit::Keymap;
use s3glob::app::start::{self, Action, Field, Flow, StartBox, StartFocus, StartViewport};
use s3glob::app::testing::{start as begin, start_with_flags, wrong_region};
use s3glob::bucket::Bucket;
use s3glob::connect::Profiles;
use s3glob::options::GuiOpts;
use s3glob::session::WallClock;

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
    let (goes, logs) = (6, 5);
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
        (Some(4), 4),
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
        for code in [
            KeyCode::Char('b'),
            KeyCode::Tab,
            KeyCode::BackTab,
            KeyCode::Right,
        ] {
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
            assert!(!next.back.intersects(button), "{width} {limit:?}");
            assert!(!next.download.intersects(button), "{width} {limit:?}");
            let covered = next.pattern.union(next.limit);
            assert_eq!(covered.intersection(button), button, "{width} {limit:?}");
        }
    }
}

/// Nor is the second click of two on Back on anything of the start screen's.
#[tokio::test(start_paused = true)]
async fn nothing_that_starts_lies_under_back() {
    let (mut screen, mut probe) = screen(80, 24).await;
    for height in 10..=40 {
        for width in [52, 80, 100, 200] {
            let size = Size::new(width, height);
            screen.resized(size);
            let whole = Rect::from((Position::ORIGIN, size));
            let back = render::layout(whole, LimitShown::No).back;
            assert_eq!(back.height, 1);
            for at in back.positions() {
                mouse(&mut screen, LEFT_DOWN, at.x, at.y);
                mouse(&mut screen, LEFT_UP, at.x, at.y);
                assert!(probe.attempted().is_none(), "{size} {at}");
                assert_eq!(screen.state().focus(), StartFocus::Box, "{size} {at}");
            }
        }
    }
}

/// The rows stay under the pointer of a list that the wheel turned.
#[tokio::test(start_paused = true)]
async fn the_wheel_turns_the_list_under_the_pointer() {
    // Three rows, the last of which counts the rest.
    let (mut screen, mut probe) = screen(80, 12).await;
    let size = Size::new(80, 12);
    let rows = |screen: &StartScreen| drawn(screen, size)[5..8].join("\n");
    let first = rows(&screen);
    assert!(
        first.contains("logs/2026-*/*.gz") && first.contains("… and 3 older"),
        "{first}"
    );
    mouse(&mut screen, MouseEventKind::ScrollDown, 10, 1);
    assert_eq!(rows(&screen), first);
    mouse(&mut screen, MouseEventKind::ScrollDown, 10, 6);
    let last = rows(&screen);
    assert!(
        last.contains("scratch/tmp/*") && !last.contains("older"),
        "{last}"
    );
    let line = last
        .lines()
        .position(|line| line.contains("team-data"))
        .unwrap();
    let y = 5 + u16::try_from(line).unwrap();
    mouse(&mut screen, LEFT_DOWN, 10, y);
    mouse(&mut screen, LEFT_UP, 10, y);
    assert!(probe.attempted().is_some());
    assert_eq!(screen.state().text().value(), "team-data/exports/**");
}

/// A frame of each part, after a refusal: the message, the choice cut to its
/// control, and the rows with what is said of them at the right.
#[tokio::test(start_paused = true)]
async fn the_start_screen_is_drawn() {
    let size = Size::new(80, 15);
    let (mut screen, mut probe) = screen(80, 15).await;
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
        connecting[12].trim_matches(['│', ' ']),
        "Connecting to s3://noaa-goes16…"
    );
    assert!(
        connecting[6].starts_with("│> noaa-goes16"),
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
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃…adC/2026/001/*/OR_ABI-L1b-RadC-M6C01_G16*.nc ┃│ Open ││◂   no credentials   ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter                                        
┌ Recent searches · 5 ─────────────────────────────────── List buckets: Ctrl-L ┐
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

/// The label of the list is a click on what it says, and the border beside it is
/// none. A bucket opens as a search does, let go where it was pressed. In a narrow
/// terminal the title has the border.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_lists_label_is_on_what_it_says() {
    const LIST: &str = "List buckets: Ctrl-L";
    const BACK: &str = "Recent searches: Ctrl-L";
    let size = Size::new(80, 24);
    let (mut screen, mut probe) = screen(80, 24).await;
    let at = place(&drawn(&screen, size), LIST);
    let width = u16::try_from(LIST.len()).unwrap();
    for (x, asks) in [(at.0 - 3, false), (at.0 + width - 1, true)] {
        mouse(&mut screen, LEFT_DOWN, x, at.1);
        assert_eq!(screen.state().is_connecting(), asks, "{x}");
        mouse(&mut screen, LEFT_UP, x, at.1);
    }
    let hostile = "a\u{1b}]0;b\u{7}";
    probe.asked_for_buckets().unwrap().answer(&["zz", hostile]);
    hear(&mut screen).await;
    let lines = drawn(&screen, size);
    assert!(lines[4].starts_with("┌ Buckets · 2 ─"), "{lines:?}");
    assert!(lines[4].ends_with(&format!(" {BACK} ┐")), "{lines:?}");
    assert!(lines[5].starts_with("│  a�]0;b� "), "{lines:?}");
    tokio::time::advance(DOUBLE_CLICK).await;
    for (press, release, opens) in [(5, 6, false), (6, 6, true)] {
        mouse(&mut screen, LEFT_DOWN, 10, press);
        mouse(&mut screen, LEFT_UP, 10, release);
        assert_eq!(probe.attempted().is_some(), opens);
    }
    assert_eq!(screen.state().text().value(), "zz/");
    press(&mut screen, KeyCode::Esc);
    tokio::time::advance(DOUBLE_CLICK).await;
    let (x, y) = place(&drawn(&screen, size), BACK);
    mouse(&mut screen, LEFT_DOWN, x, y);
    assert!(drawn(&screen, size)[4].starts_with("┌ Recent searches · 5 ─"));
    // Where there is room for a part, there is none.
    let (narrow, _probe) = self::screen(46, 24).await;
    let size = Size::new(46, 24);
    let lines = drawn(&narrow, size).join("\n");
    assert!(lines.contains("List buckets: Ctrl-L"), "{lines}");
    let (narrow, _probe) = self::screen(43, 24).await;
    let lines = drawn(&narrow, Size::new(43, 24)).join("\n");
    assert!(lines.contains("Recent searches · 5 ─"), "{lines}");
    assert!(!lines.contains("List buckets"), "{lines}");
}

/// On the normal screen too a bucket's name is marked as in its row, where a
/// character that turns the text around would be read otherwise.
#[tokio::test(start_paused = true)]
async fn the_words_beside_a_helper_mark_a_name() {
    let (mut screen, mut probe) = screen(80, 24).await;
    let ctrl_l = KeyEvent {
        modifiers: KeyModifiers::CONTROL,
        ..press_key(KeyCode::Char('l'))
    };
    screen.apply(Input::Terminal(Event::Key(ctrl_l))).unwrap();
    let asked = probe.asked_for_buckets().unwrap();
    asked.answer(&["\u{202e}evil"]);
    hear(&mut screen).await;
    press(&mut screen, KeyCode::Down);
    press(&mut screen, KeyCode::Enter);
    let _attempt = probe.attempted().unwrap();
    let words = screen.lent_words();
    assert!(
        words.starts_with("Connecting to s3://\u{fffd}evil: "),
        "{words:?}"
    );
}

/// Until the attempt has answered.
async fn hear(screen: &mut StartScreen) {
    while screen.state().is_connecting() {
        let input = screen
            .next_input(
                &mut futures::stream::pending(),
                &mut futures::stream::pending(),
            )
            .await;
        screen.apply(input).unwrap();
    }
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
                mouse(&mut screen, MouseEventKind::ScrollDown, 10, 5);
            }
            let last = drawn(&screen, size).join("\n");
            assert!(last.contains("scratch/tmp/*"), "{height}: {last}");
        }
        (choosing, left)
    };
    assert_eq!(parts(16).await, (5, 5));
    assert_eq!(parts(14).await, (5, 3));
    assert_eq!(parts(12).await, (3, 1));
    assert_eq!(parts(10).await, (1, 0));
}

fn press(screen: &mut StartScreen, code: KeyCode) {
    let key = Event::Key(press_key(code));
    screen.apply(Input::Terminal(key)).unwrap();
}

/// Where `what` begins, by row and column.
fn place(lines: &[String], what: &str) -> (u16, u16) {
    let at = lines.iter().enumerate().find_map(|(y, line)| {
        let before = &line[..line.find(what)?];
        Some((before.chars().count(), y))
    });
    let (x, y) = at.unwrap_or_else(|| panic!("{what} in {lines:?}"));
    (u16::try_from(x).unwrap(), u16::try_from(y).unwrap())
}

/// The options closed, open, and closed with something changed.
#[tokio::test(start_paused = true)]
async fn two_rows_at_80_columns() {
    let size = Size::new(80, 24);
    let (mut screen, _probe) = screen(80, 24).await;
    for _ in 0..2 {
        press(&mut screen, KeyCode::Tab);
    }
    let rows = |screen: &StartScreen| {
        let lines = drawn(screen, size);
        let rows = lines[3..].iter().take_while(|line| !line.starts_with('┌'));
        rows.map(|line| line.trim_end().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(&screen), [" >▸ Options  endpoint, region, delimiter"]);
    press(&mut screen, KeyCode::Right);
    press(&mut screen, KeyCode::Right);
    assert_eq!(
        rows(&screen),
        [
            "  ▾ Options >Endpoint [AWS, unless set elsewhere     ]  Region [us-east-1      ]",
            "  Bucket in ◂ auto (host name) ▸  Delimiter [/ ]  ? and [!a] ◂    match it    ▸",
        ]
    );
    for c in "http://minio:9000".chars() {
        press(&mut screen, KeyCode::Char(c));
    }
    assert_eq!(
        rows(&screen),
        [
            "  ▾ Options >Endpoint [http://minio:9000             ]  Region [us-east-1      ]",
            "  Bucket in ◂    auto (path)   ▸  Delimiter [/ ]  ? and [!a] ◂    match it    ▸",
        ]
    );
    let (x, y) = place(&drawn(&screen, size), "Options");
    mouse(&mut screen, LEFT_DOWN, x, y);
    assert_eq!(rows(&screen), [" >▸ Options  endpoint http://minio:9000"]);
}

/// The region that an empty field means is another's text: a part of it doesn't
/// pass for the whole, and nothing in it is left out without a mark.
#[tokio::test(start_paused = true)]
async fn an_empty_region_is_cut_and_marked() {
    let size = Size::new(80, 24);
    for (region, shown) in [
        ("us-east-1", "Region [us-east-1      ]"),
        ("my-company-datacenter-number-1", "Region [my-company-dat…]"),
        ("a\u{7}b", "Region [a\u{fffd}b            ]"),
    ] {
        let (mut start, mut probe) = begin(true, false, Keymap::Terminal, StartViewport::default());
        let profiles = Profiles::for_test("default", &[("default", Some(region))]);
        probe.read_all(&mut start, LOG, profiles).await;
        let mut screen = StartScreen::over(start, size);
        let (x, y) = place(&drawn(&screen, size), "Options");
        mouse(&mut screen, LEFT_DOWN, x, y);
        let text = drawn(&screen, size).join("\n");
        assert!(text.contains(shown), "{region:?}: {text}");
    }
}

/// The bucket's place changes only its own words: nothing else of a frame
/// moves.
#[tokio::test(start_paused = true)]
async fn a_choice_changes_only_its_word() {
    let size = Size::new(80, 24);
    let (mut screen, _probe) = screen(80, 24).await;
    let (x, y) = place(&drawn(&screen, size), "Options");
    mouse(&mut screen, LEFT_DOWN, x, y);
    let lines = drawn(&screen, size);
    let (left, y) = place(&lines, "Bucket in");
    let row = &lines[usize::from(y)];
    let right = row.chars().position(|c| c == '▸').unwrap();
    let blank = |screen: &StartScreen| {
        let mut lines = drawn(screen, size);
        let line = &mut lines[usize::from(y)];
        let word = usize::from(left) + "Bucket in ◂".chars().count()..right;
        *line = line
            .chars()
            .enumerate()
            .map(|(x, c)| if word.contains(&x) { ' ' } else { c })
            .collect();
        lines
    };
    let right = u16::try_from(right).unwrap();
    mouse(&mut screen, LEFT_DOWN, right, y);
    let before = blank(&screen);
    let mut words = Vec::new();
    for _ in 0..3 {
        words.push(status::field_words(screen.state(), Field::BucketIn));
        mouse(&mut screen, LEFT_DOWN, right, y);
        assert_eq!(blank(&screen), before);
    }
    assert_eq!(words, ["path", "host name", "auto (host name)"]);
}

/// Every option takes a click on its label and its edges, at each number of
/// rows, and the list under them is still clicked where it is drawn.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_options_is_on_what_is_drawn_there() {
    for (width, rows) in [
        (181, 1),
        (180, 2),
        (79, 2),
        (78, 3),
        (58, 3),
        (57, 4),
        (47, 4),
        (46, 5),
    ] {
        let size = Size::new(width, 24);
        let (mut screen, mut probe) = screen(width, 24).await;
        let (x, y) = place(&drawn(&screen, size), "▸ Options");
        assert_eq!(y, 3);
        // All of the closed line is the control.
        for x in [x, 0, width - 1] {
            mouse(&mut screen, LEFT_DOWN, x, y);
            assert!(screen.state().shows_fields(), "{width} {x}");
            let (x, y) = place(&drawn(&screen, size), "▾ Options");
            mouse(&mut screen, LEFT_DOWN, x, y);
            assert!(!screen.state().shows_fields(), "{width} {x}");
        }
        mouse(&mut screen, LEFT_DOWN, x, y);
        let lines = drawn(&screen, size);
        assert_eq!(place(&lines, "┌ Recent").1, 3 + rows, "{lines:#?}");
        for (field, ends) in [
            (Field::Endpoint, ']'),
            (Field::Region, ']'),
            (Field::BucketIn, '▸'),
            (Field::Delimiter, ']'),
            (Field::CrossDelim, '▸'),
        ] {
            let (x, y) = place(&lines, status::field_label(field));
            let row = lines[usize::from(y)].chars().skip(x.into());
            let end = row.clone().position(|c| c == ends);
            let end = x + u16::try_from(end.expect("whole in its row")).unwrap();
            for x in [x, end] {
                mouse(&mut screen, LEFT_DOWN, 1, 1);
                assert_eq!(screen.state().focus(), StartFocus::Box);
                mouse(&mut screen, LEFT_DOWN, x, y);
                let focus = screen.state().focus();
                assert_eq!(focus, StartFocus::Field(field), "{width} {x}");
            }
        }
        let words = |screen: &StartScreen| status::field_words(screen.state(), Field::BucketIn);
        assert_eq!(words(&screen), "path");
        let (x, y) = place(&lines, "Bucket in ◂");
        mouse(&mut screen, LEFT_DOWN, x + 10, y);
        assert_eq!(words(&screen), "auto (host name)");
        mouse(&mut screen, LEFT_DOWN, x + 13, y);
        assert_eq!(words(&screen), "auto (host name)");

        let (x, y) = place(&lines, "noaa-goes16");
        mouse(&mut screen, LEFT_DOWN, x, y);
        mouse(&mut screen, LEFT_UP, x, y);
        assert!(probe.attempted().is_some());
        assert!(screen.state().text().value().starts_with("noaa-goes16/ABI"));
    }
}

/// What the foot says of a control that helps is a click on it, on the line that
/// names it and nowhere else.
#[tokio::test(start_paused = true)]
async fn a_click_on_a_refusal_goes_to_what_helps() {
    let size = Size::new(80, 24);
    for (line, helps) in [(0, false), (1, false), (2, true), (3, false), (4, false)] {
        let (mut screen, mut probe) = screen(80, 24).await;
        press(&mut screen, KeyCode::Char('b'));
        press(&mut screen, KeyCode::Enter);
        probe.attempted().unwrap().refuse(wrong_region());
        let answered = screen
            .next_input(
                &mut futures::stream::pending(),
                &mut futures::stream::pending(),
            )
            .await;
        screen.apply(answered).unwrap();
        let (_, foot) = place(&drawn(&screen, size), "┌ s3glob");
        mouse(&mut screen, LEFT_DOWN, 10, foot + line);
        let region = StartFocus::Field(Field::Region);
        assert_eq!(screen.state().focus() == region, helps, "{line}");
        assert_eq!(
            screen.state().box_with_keys() == Some(StartBox::Region),
            helps
        );
    }
}

/// On a low terminal the list goes before the options, and what has the keys is
/// always drawn.
#[tokio::test(start_paused = true)]
async fn what_has_the_keys_is_drawn_on_a_low_terminal() {
    for height in 7..=24 {
        let size = Size::new(45, height);
        let (mut screen, _probe) = screen(45, height).await;
        mouse(&mut screen, LEFT_DOWN, 5, 3);
        assert_eq!(screen.state().shows_fields(), height >= 7);
        for field in Field::ALL {
            press(&mut screen, KeyCode::Tab);
            assert_eq!(screen.state().focus(), StartFocus::Field(field));
            let lines = drawn(&screen, size);
            let label = format!(">{}", status::field_label(field));
            let (_, y) = place(&lines, &label);
            assert!(y >= 3, "{lines:?}");
            let hidden = Field::ALL.into_iter().any(|field| {
                !lines
                    .iter()
                    .any(|it| it.contains(status::field_label(field)))
            });
            let list = lines.iter().any(|line| line.contains("Recent"));
            assert!(!(hidden && list), "{lines:#?}");
        }
    }
}

/// The bucket `text` that an app with these flags has opened.
pub(super) async fn opened(flags: &[&str], text: &str) -> Driver<Bucket> {
    let viewport = StartViewport::default();
    let (mut start, mut probe) = start_with_flags(flags, false, Keymap::Terminal, viewport);
    for code in text.chars().map(KeyCode::Char).chain([KeyCode::Enter]) {
        let (key, held) = (Key::new(code, Modifiers::NONE), driver::Held::No);
        start.apply(start::Input::Key { key, held });
    }
    let opts = GuiOpts::parse_from(["s3glob-gui"]).global;
    probe.attempted().unwrap().answer(opts);
    let answered = start.next_input().await;
    let Flow::Open(opened) = start.apply(answered) else {
        panic!("it opens");
    };
    let clock = Arc::new(WallClock);
    let config = opened.connected.into_config(clock, Keymap::Terminal);
    Driver::new(config, driver::Viewport::default())
}

/// An open bucket's name has what it was opened with after it, inside its frame.
#[tokio::test(start_paused = true)]
async fn an_open_bucket_says_its_settings() {
    let size = Size::new(100, 24);
    let flags = ["--region=garage", "--force-path-style", "--delimiter=\t"];
    for (flags, frame) in [
        (&[][..], "┌ s3://bkt ───"),
        (
            &flags,
            "┌ s3://bkt · region garage · bucket in the path · delimiter “\u{FFFD}” ───",
        ),
    ] {
        let driver = opened(flags, "bkt").await;
        let mut terminal = Terminal::new(TestBackend::new(size.width, size.height)).unwrap();
        let (app, text) = (driver.app(), TextSelection::default());
        terminal
            .draw(|frame| draw(frame, app, text, None, None, at(0)))
            .unwrap();
        let line = row(terminal.backend().buffer(), size.height - 4);
        assert!(
            line.starts_with(frame) && line.ends_with("─ ◂ Back: Ctrl-O ┐"),
            "{line}"
        );
    }
}
