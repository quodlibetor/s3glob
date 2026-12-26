//! The help in the window: that it is drawn whole, that the mouse reaches it and nothing
//! under it, and that the keys stay the core's. What it does is tested in the core.

use gpui::{Modifiers, MouseButton, MouseDownEvent};
use s3glob::app::help::{HelpOf, HelpTab, examples, lead, places};
use s3glob::app::start::{Start, StartFocus};

use super::start::{Choosing, LINUX, with};
use super::text::struck;
use super::*;

/// The open help lies in the window.
fn is_whole(open: Bounds<Pixels>, width: f32, height: f32) -> bool {
    open.left() >= px(0.)
        && open.top() >= px(0.)
        && open.right() <= px(width)
        && open.bottom() <= px(height)
}

fn assert_says(seen: &Seen, of: HelpOf, tab: HelpTab, os: OperatingSystem) {
    assert_says_with(seen, of, tab, os, '/');
}

fn assert_says_with(seen: &Seen, of: HelpOf, tab: HelpTab, os: OperatingSystem, delimiter: char) {
    let lines = seen.lines_in("help-open");
    let mut wanted = Vec::new();
    match tab {
        HelpTab::Patterns => {
            wanted.push(lead(of, delimiter));
            for example in examples(delimiter) {
                wanted.extend([example.pattern, example.finds.to_owned()]);
            }
        }
        HelpTab::Keys => {
            for place in places(of, keymap(os)) {
                wanted.push(place.title.to_owned());
                for (keys, does) in place.rows {
                    wanted.extend([keys, does.to_owned()]);
                }
            }
        }
    }
    assert!(!wanted.is_empty());
    let mut rest = lines.iter();
    for words in &wanted {
        assert!(rest.any(|line| line == words), "{words}: {lines:#?}");
    }
    assert_eq!(seen.focused(), "help-open");
}

#[tokio::test(start_paused = true)]
async fn the_help_of_an_open_bucket_is_whole_and_takes_the_mouse() {
    let keys: Vec<String> = (10..30).map(|n| format!("d/{n}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = Harness::listing(&keys, "d/*").await;
    h.act(|cx, _| cx.simulate_resize(size(px(800.), px(500.))));
    h.focus_on(Focus::Results).await;
    // Lower than the help.
    let row = h.at("result-12").center();

    h.click("help");
    assert_eq!(h.app().help(), Some(HelpTab::Patterns));
    assert_says(&h.see(), HelpOf::Bucket, HelpTab::Patterns, SYSTEM.get());
    assert!(is_whole(h.at("help-open"), 800., 500.));
    h.click("help-Keys");
    assert_says(&h.see(), HelpOf::Bucket, HelpTab::Keys, SYSTEM.get());
    assert!(is_whole(h.at("help-open"), 800., 500.));

    // A press beside it closes it and is nothing else; then the next is one.
    let before = (h.selected_file(), h.app().focus());
    h.click_at(row);
    assert_eq!(h.app().help(), None);
    assert_eq!((h.selected_file(), h.app().focus()), before);
    assert_eq!(h.find("help-open"), None);
    h.click("help");
    assert_eq!(h.app().help(), Some(HelpTab::Patterns));
    // So does one on its button.
    h.click("help");
    assert_eq!(h.app().help(), None);
    h.click_at(row);
    assert_eq!(h.selected_file(), 12);

    // A tab that was pressed keeps no key.
    h.press(KeyCode::Char('?')).await;
    assert_eq!(h.app().help(), Some(HelpTab::Keys));
    h.click("help-Patterns");
    h.press(KeyCode::Char('x')).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().help(), Some(HelpTab::Patterns));
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().help(), None);
    h.press(KeyCode::Up).await;
    assert_eq!(h.selected_file(), 11);
}

#[tokio::test(start_paused = true)]
async fn the_help_of_the_start_screen_is_whole_and_gives_the_keys_back() {
    for os in [OperatingSystem::Linux, OperatingSystem::Mac] {
        let mut window = with(os, Some(""), false, std::future::pending()).await;
        window.cx.simulate_resize(size(px(800.), px(500.)));
        let tab = |window: &mut Choosing| window.state(|start| start.help());
        // In a text box a `?` is text, and F1 is the help everywhere.
        window.strike("a ? f1");
        assert_eq!(tab(&mut window), Some(HelpTab::Patterns));
        assert_eq!(window.text(), "a?");
        let seen = Seen::of(&mut window.cx);
        assert_says(&seen, HelpOf::Start, HelpTab::Patterns, os);
        window.strike("tab");
        let seen = Seen::of(&mut window.cx);
        assert_says(&seen, HelpOf::Start, HelpTab::Keys, os);
        let open = window.cx.debug_bounds("help-open").unwrap();
        assert!(is_whole(open, 800., 500.));
        // Typed by the platform, and composed: neither reaches the box.
        window.strike("z escape y");
        assert_eq!(tab(&mut window), None);
        assert_eq!(window.text(), "a?y");

        // A list of the library's has the keys, and gets them again.
        window.strike("tab");
        assert_eq!(Seen::of(&mut window.cx).focused(), "sign-in");
        window.strike("?");
        assert_eq!(tab(&mut window), Some(HelpTab::Keys));
        window.strike("down enter");
        assert_eq!(tab(&mut window), Some(HelpTab::Keys));
        window.click("help-Patterns");
        window.strike("escape");
        assert_eq!(Seen::of(&mut window.cx).focused(), "sign-in");
        window.strike("tab");
        assert!(!window.state(|start| start.has_keys(StartFocus::SignIn)));

        // A click opens it, and what is beside it hears of none.
        window.cx.simulate_resize(size(px(1600.), px(700.)));
        let at = window.state(Start::focus);
        window.click("help");
        assert_eq!(tab(&mut window), Some(HelpTab::Patterns));
        window.click("open");
        assert_eq!(tab(&mut window), None);
        assert!(window.attempted().is_none());
        assert_eq!(window.state(Start::focus), at);
    }
}

/// Both screens, with the delimiter that the options say.
#[tokio::test(start_paused = true)]
async fn the_help_has_the_delimiter_in_use() {
    let os = LINUX;
    let mut window = with(os, Some(""), false, std::future::pending()).await;
    window.click("options");
    window.click("delimiter");
    window.strike("backspace | f1");
    let seen = Seen::of(&mut window.cx);
    assert_says_with(&seen, HelpOf::Start, HelpTab::Patterns, os, '|');
    window.strike("escape");
    window.click("bucket");
    window.strike("b k t enter");
    let attempt = window.begun();
    attempt.answer(GuiOpts::parse_from(["s3glob-gui"]).global);
    wait_for(&mut window.cx, "Type a glob to list s3://bkt/").await;
    window.strike("f1");
    let seen = Seen::of(&mut window.cx);
    assert_says_with(&seen, HelpOf::Bucket, HelpTab::Patterns, os, '|');
}

/// The popover takes the focus before it asks the core, which refuses it once the start
/// screen connects. A key that is pressed while nothing drawn has the focus is lost.
#[tokio::test(start_paused = true)]
async fn a_refused_help_leaves_the_focus() {
    let mut h = Harness::listing(&["d/a"], "d/*").await;
    h.focus_on(Focus::Pattern).await;
    h.press(KeyCode::F1).await;
    h.press(KeyCode::Esc).await;
    h.click("help");
    assert_eq!(h.app().help(), Some(HelpTab::Patterns));
    h.press(KeyCode::Esc).await;
    h.type_text("x").await;
    assert_eq!(h.app().pattern().value(), "d/*x");
    // A double click is one.
    let position = h.at("help").center();
    for open in [Some(HelpTab::Patterns), None] {
        for click_count in [1, 2] {
            h.act(|cx, _| {
                cx.simulate_event(MouseDownEvent {
                    button: MouseButton::Left,
                    position,
                    click_count,
                    ..MouseDownEvent::default()
                });
                cx.simulate_mouse_up(position, MouseButton::Left, Modifiers::none());
            });
            assert_eq!(h.app().help(), open, "{click_count}");
        }
    }
    h.type_text("y").await;
    assert_eq!(h.app().pattern().value(), "d/*xy");

    let mut window = with(LINUX, Some(""), false, std::future::pending()).await;
    let tab = |window: &mut Choosing| window.state(|start| start.help());
    window.strike("f1 escape");
    window.click("help");
    assert_eq!(tab(&mut window), Some(HelpTab::Patterns));
    window.strike("escape a");
    // Before the frame that has a cover over the button.
    let position = window.place("help");
    window.cx.update(|window, cx| {
        window.dispatch_keystroke(struck("enter"), cx);
        let button = MouseButton::Left;
        let press = MouseDownEvent {
            button,
            position,
            click_count: 1,
            ..MouseDownEvent::default()
        };
        window.dispatch_event(PlatformInput::MouseDown(press), cx);
    });
    let _attempt = window.begun();
    assert_eq!(tab(&mut window), None);
    window.strike("escape");
    assert!(!window.state(Start::is_connecting));
    window.strike("b");
    assert_eq!(window.text(), "ab");
    let at = window.place("help");
    for open in [Some(HelpTab::Patterns), None] {
        for count in [1, 2] {
            window.click_nth(at, count);
            assert_eq!(tab(&mut window), open, "{count}");
        }
    }
    window.strike("c");
    assert_eq!(window.text(), "abc");
}
