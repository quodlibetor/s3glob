//! The clipboard and the text boxes' menu (ARCHITECTURE.md § *The clipboard*).

use gpui::{ClipboardItem, MouseButton, Point, point};

use super::text::{LEFT, LIMIT, Line, PATTERN, SYSTEMS, TO, boxes, line, struck};
use super::*;
use crate::keys::{Clip, clipboard, opens_menu, opens_palette};
use s3glob::app::driver::Refused;

const RIGHT: MouseButton = MouseButton::Right;

impl<S: PageSource + 'static> Harness<S> {
    pub(super) fn copied(&mut self) -> Option<String> {
        self.act(|cx, _| cx.read_from_clipboard()?.text())
    }

    pub(super) fn has_copied(&mut self, text: &str) {
        let item = ClipboardItem::new_string(text.to_owned());
        self.act(|cx, _| cx.write_to_clipboard(item));
    }

    pub(super) fn press_button(&mut self, button: MouseButton, at: Point<Pixels>) {
        self.act(|cx, _| cx.simulate_mouse_down(at, button, gpui::Modifiers::none()));
        self.act(|cx, _| cx.simulate_mouse_up(at, button, gpui::Modifiers::none()));
    }

    /// The items of the open menu, and whether each can be chosen.
    fn menu(&mut self) -> Vec<(String, bool)> {
        self.act(|cx, _| read_aloud(cx));
        let seen = self.see();
        let nodes = seen.0["nodes"].as_object().unwrap().values();
        let mut items: Vec<_> = nodes
            .map(|node| &node["aria"])
            .filter(|aria| aria["role"] == "MenuItem")
            .collect();
        items.sort_by_key(|aria| aria["position_in_set"].as_u64());
        let item = |aria: &Value| {
            let label = aria["label"].as_str().unwrap().to_owned();
            (label, aria["on_action"].is_array())
        };
        items.into_iter().map(item).collect()
    }

    fn can_choose(&mut self) -> Vec<String> {
        let items = self.menu().into_iter();
        items
            .filter(|(_, can)| *can)
            .map(|(item, _)| item)
            .collect()
    }

    /// Choose an item of the open menu by the keys.
    pub(super) fn choose_item(&mut self, item: &str) {
        let items = self.can_choose();
        let nth = items.iter().position(|has| has == item);
        for _ in 0..=nth.unwrap_or_else(|| panic!("no {item} in {items:?}")) {
            self.strike("down");
        }
        self.strike("enter");
    }
}

/// Written by hand: ARCHITECTURE.md § *The keys* names the sources.
fn by_hand(os: OperatingSystem) -> Vec<(&'static str, Clip)> {
    use Clip::{Copy, Cut, Paste};
    let mut rows = match os {
        OperatingSystem::Mac => return vec![("cmd-c", Copy), ("cmd-x", Cut), ("cmd-v", Paste)],
        OperatingSystem::Windows | OperatingSystem::Linux => vec![
            ("ctrl-c", Copy),
            ("ctrl-x", Cut),
            ("ctrl-v", Paste),
            ("ctrl-insert", Copy),
            ("shift-delete", Cut),
            ("shift-insert", Paste),
        ],
        os => panic!("{os:?} has no list"),
    };
    if os == OperatingSystem::Linux {
        rows.extend([("copy", Copy), ("cut", Cut), ("paste", Paste)]);
    }
    rows
}

/// Every chord of these keys that `is` says yes to.
fn chords(is: impl Fn(&Keystroke) -> bool) -> Vec<Keystroke> {
    let names = "abcdefghijklmnopqrstuvwxyz0123456789"
        .split("")
        .filter(|name| !name.is_empty())
        .chain(["insert", "delete", "backspace", "copy", "cut", "paste"])
        .chain(["menu", "f9", "f10", "space", "enter"]);
    let mut found = Vec::new();
    for name in names {
        for bits in 0..32_u8 {
            let modifiers = gpui::Modifiers {
                control: bits & 1 != 0,
                alt: bits & 2 != 0,
                shift: bits & 4 != 0,
                platform: bits & 8 != 0,
                function: bits & 16 != 0,
            };
            let stroke = chord(modifiers, name);
            if is(&stroke) {
                found.push(stroke);
            }
        }
    }
    found
}

fn sorted(mut names: Vec<String>) -> Vec<String> {
    names.sort();
    names
}

/// Each key of each system's list, by its keyboard's own events, in each box.
#[tokio::test(start_paused = true)]
async fn the_clipboards_keys_do_as_on_their_system() {
    let dir = TempDir::new().unwrap();
    for os in SYSTEMS {
        SYSTEM.set(os);
        let rows = by_hand(os);
        for (id, mut h) in boxes(dir.path()).await {
            for &(stroke, clip) in &rows {
                let case = format!("{stroke} in {id:?} on {os:?}");
                let does = |h: &mut Harness<_>, from: Line, has: &str| {
                    h.has_copied(has);
                    h.put(id, from);
                    h.strike(stroke);
                    (h.text(id), h.copied().unwrap())
                };
                let selected = || line("12345", 3, 1);
                let nothing = || line("12345", 2, 2);
                let (all, none, empty) = match clip {
                    Clip::Copy => ((selected(), "23"), (nothing(), "78"), (selected(), "23")),
                    Clip::Cut => (
                        (line("145", 1, 1), "23"),
                        (nothing(), "78"),
                        (line("145", 1, 1), "23"),
                    ),
                    Clip::Paste => (
                        (line("17845", 3, 3), "78"),
                        (line("1278345", 4, 4), "78"),
                        (selected(), "\r\n"),
                    ),
                };
                let owned = |(line, clip): (Line, &str)| (line, clip.to_owned());
                assert_eq!(does(&mut h, selected(), "78"), owned(all), "{case}");
                assert_eq!(does(&mut h, nothing(), "78"), owned(none), "{case}");
                assert_eq!(does(&mut h, selected(), "\r\n"), owned(empty), "{case}");
            }
        }
        let listed = rows.iter().map(|(stroke, _)| struck(stroke).unparse(os));
        let found = chords(|stroke| clipboard(stroke, os).is_some());
        let found = found.iter().map(|stroke| stroke.unparse(os)).collect();
        assert_eq!(sorted(found), sorted(listed.collect()), "{os:?}");
    }
}

/// A pasted text goes in whole, but for its line ends: none of them is an Enter. One
/// that is too long doesn't go in, and the window says so.
#[tokio::test(start_paused = true)]
async fn a_paste_is_one_edit_on_one_line() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        h.put(id, line("12", 1, 1));
        h.has_copied("3\ta\r\n4\n");
        h.strike("ctrl-v");
        let want = if id == LIMIT { "1342" } else { "13\ta42" };
        assert_eq!(h.text(id).0, want, "{id:?}");
        assert_eq!(h.app().box_with_keys(), Some(id));
        h.strike("ctrl-z");
        assert_eq!(h.text(id), line("12", 1, 1), "{id:?}");
        h.has_copied(&"3".repeat(5000));
        h.strike("ctrl-v");
        assert_eq!(h.text(id), line("12", 1, 1), "{id:?}");
        assert_eq!(h.app().view().refused(), Some(Refused::TooLong), "{id:?}");
    }
}

/// A cut deletes nothing while the app ends, so it copies nothing either.
#[tokio::test(start_paused = true)]
async fn a_cut_does_nothing_while_the_app_ends() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.focus_on(Focus::Pattern).await;
    let selected = line("12345", 3, 1);
    h.put(PATTERN, selected.clone());
    h.has_copied("9");
    let _held = h.is_stopped(dir.path());
    h.strike("ctrl-x");
    assert_eq!(h.text(PATTERN), selected);
    assert_eq!(h.copied().unwrap(), "9");
}

/// `C-k` copies what it kills, and nothing else but a copy or a cut does.
#[tokio::test(start_paused = true)]
async fn a_kill_is_copied_and_no_other_edit_is() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        h.has_copied("9");
        h.put(id, line("12345", 3, 3));
        h.strike("ctrl-u ctrl-z ctrl-shift-z end ctrl-k");
        assert_eq!(h.copied().unwrap(), "9", "{id:?}");
        h.strike("home shift-right ctrl-k");
        assert_eq!(h.copied().unwrap(), "4", "{id:?}");
        // By itself, though the kill buffer has it joined to the first.
        h.strike("ctrl-k");
        assert_eq!(h.copied().unwrap(), "5", "{id:?}");
        h.strike("ctrl-z");
        assert_eq!(h.copied().unwrap(), "5", "{id:?}");
        h.strike("ctrl-u ctrl-y");
        assert_eq!(h.copied().unwrap(), "5", "{id:?}");
    }
}

/// The results' selected row is copied by its key, and the clipboard has no
/// other use outside the boxes.
#[tokio::test(start_paused = true)]
async fn the_results_copy_their_rows_key() {
    let key = "d/a\tb\u{200B}\u{202E}.gz";
    let (mut h, _fake) = Harness::fake(&[key, "d/x"], 10);
    h.search("d/*").await;
    for focus in Focus::ALL {
        if focus == Focus::Limit {
            continue;
        }
        h.focus_on(focus).await;
        h.put(PATTERN, line("d/*", 3, 3));
        for stroke in ["ctrl-c", "ctrl-x", "ctrl-v"] {
            h.has_copied("9");
            let before = h.app().pattern().value().to_owned();
            h.strike(stroke);
            let copies = (focus, stroke) == (Focus::Results, "ctrl-c");
            let want = if copies { key } else { "9" };
            assert_eq!(h.copied().unwrap(), want, "{stroke} in {focus:?}");
            if focus != Focus::Pattern {
                assert_eq!(h.app().pattern().value(), before, "{stroke} in {focus:?}");
            }
            assert_eq!(h.app().focus(), focus);
        }
    }
}

/// The menu has what can be done, does it, and gives the keys back.
#[tokio::test(start_paused = true)]
async fn the_menu_does_what_its_items_say() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        let everything = ["Undo", "Redo", "Cut", "Copy", "Paste", "Select all"];
        // Nothing has been done in a box that is new.
        h.strike("menu");
        let can = h.can_choose();
        assert!(!can.is_empty() && !can.concat().contains("do"), "{can:?}");
        h.strike("escape");
        h.has_copied("78");
        for (item, want, copied) in [
            ("Cut", line("145", 1, 1), "23"),
            ("Copy", line("12345", 1, 3), "23"),
            ("Paste", line("17845", 3, 3), "78"),
            ("Select all", line("12345", 0, 5), "78"),
            ("Undo", line("1", 1, 1), "78"),
        ] {
            h.has_copied("78");
            h.put(id, line("1", 1, 1));
            h.put(id, line("12345", 1, 3));
            let at = h.place(id, 1);
            h.press_button(RIGHT, at);
            let names: Vec<_> = h.menu().into_iter().map(|(name, _)| name).collect();
            assert_eq!(names, everything);
            // On what is selected, the press leaves it so.
            assert_eq!(h.text(id), line("12345", 1, 3), "{id:?}");
            h.choose_item(item);
            assert_eq!(h.text(id), want, "{item} in {id:?}");
            assert_eq!(h.copied().unwrap(), copied, "{item} in {id:?}");
            assert!(h.menu().is_empty());
            // The keys are the box's again.
            h.strike("end backspace");
            assert_eq!(h.text(id).0, want.0[..want.0.len() - 1], "{item} in {id:?}");
        }
        h.put(id, line("12", 2, 2));
        h.strike("backspace ctrl-z");
        assert_eq!(h.text(id).0, "12");
        let at = h.place(id, 0);
        h.press_button(RIGHT, at);
        // Off the selection the press moves the cursor.
        assert_eq!(h.text(id), line("12", 0, 0), "{id:?}");
        assert_eq!(h.can_choose(), ["Undo", "Redo", "Paste", "Select all"]);
        h.choose_item("Redo");
        assert_eq!(h.text(id).0, "1", "{id:?}");
    }
}

/// An item is chosen by the mouse, too, and a press beside the menu only
/// closes it.
#[tokio::test(start_paused = true)]
async fn the_mouse_chooses_from_the_menu() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        h.put(id, line("1", 1, 1));
        h.put(id, line("12345", 1, 1));
        let at = h.place(id, 3);
        h.press_button(RIGHT, at);
        assert_eq!(h.text(id), line("12345", 3, 3), "{id:?}");
        // Undo is the first, and the menu's corner is at the pointer.
        h.press_button(LEFT, point(at.x + px(20.), at.y + px(16.)));
        assert_eq!(h.text(id).0, "1", "{id:?}");
        assert!(h.menu().is_empty());

        h.put(id, line("12345", 1, 1));
        h.press_button(RIGHT, at);
        let before = h.lines();
        for elsewhere in ["status", "pattern"] {
            let at = h.at(elsewhere).center();
            h.press_button(LEFT, at);
            assert!(h.menu().is_empty(), "{elsewhere}");
            assert_eq!(h.text(id), line("12345", 3, 3), "{elsewhere}");
            assert_eq!(h.app().box_with_keys(), Some(id), "{elsewhere}");
            let at = h.place(id, 3);
            h.press_button(RIGHT, at);
        }
        assert_eq!(h.lines(), before);
    }
}

/// Which keys open it, and that no other key reaches a box meanwhile.
#[tokio::test(start_paused = true)]
async fn the_menus_keys() {
    let dir = TempDir::new().unwrap();
    for os in SYSTEMS {
        SYSTEM.set(os);
        let opens: &[&str] = match os {
            OperatingSystem::Mac => &[],
            _ => &["menu", "shift-f10"],
        };
        let found = chords(|stroke| opens_menu(stroke, os));
        let found = found.iter().map(|stroke| stroke.unparse(os)).collect();
        let listed = opens.iter().map(|stroke| struck(stroke).unparse(os));
        assert_eq!(sorted(found), sorted(listed.collect()));
        for (id, mut h) in boxes(dir.path()).await {
            for stroke in ["menu", "shift-f10"] {
                h.put(id, line("12", 0, 1));
                h.strike(stroke);
                assert_eq!(!h.menu().is_empty(), opens.contains(&stroke), "{os:?}");
                if !opens.contains(&stroke) {
                    continue;
                }
                assert_eq!(h.text(id), line("12", 0, 1), "{stroke}");
                h.write("7");
                h.strike("backspace ctrl-v ctrl-z left");
                assert_eq!(h.text(id), line("12", 0, 1), "{stroke}");
                h.strike("escape");
                assert!(h.menu().is_empty());
                assert_eq!(h.app().box_with_keys(), Some(id), "Esc was the menu's");
                h.strike("backspace");
                assert_eq!(h.text(id), line("2", 0, 0), "{stroke}");
            }
        }
    }
}

/// A Mac's Ctrl-click is its right click, and elsewhere it is a click.
#[tokio::test(start_paused = true)]
async fn ctrl_click_opens_the_menu_on_a_mac() {
    let dir = TempDir::new().unwrap();
    for os in SYSTEMS {
        SYSTEM.set(os);
        for (id, mut h) in boxes(dir.path()).await {
            h.put(id, line("12", 0, 0));
            let at = h.place(id, 1);
            h.act(|cx, _| cx.simulate_mouse_down(at, LEFT, gpui::Modifiers::control()));
            h.act(|cx, _| cx.simulate_mouse_up(at, LEFT, gpui::Modifiers::control()));
            assert_eq!(h.text(id), line("12", 1, 1), "{os:?}");
            assert_eq!(!h.menu().is_empty(), os == OperatingSystem::Mac, "{os:?}");
        }
    }
}

/// The menu acts on a text that is whole, and what was composed is a step.
#[tokio::test(start_paused = true)]
async fn the_menu_opens_on_a_settled_text() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        if id == LIMIT {
            continue;
        }
        for by_key in [true, false] {
            h.put(id, line("ab", 1, 1));
            h.compose(id, "é");
            let at = h.place(id, 3);
            if by_key {
                h.strike("menu");
            } else {
                h.press_button(RIGHT, at);
            }
            assert_eq!(h.text(id).0, "aéb", "{id:?}");
            h.choose_item("Undo");
            assert_eq!(h.text(id), line("ab", 1, 1), "{id:?}");
            h.frames();
        }
        h.compose(id, "é");
        h.strike("ctrl-v");
        assert!(h.text(id).0.starts_with("aé"), "{id:?}");
    }
}

/// The menu closes when its box loses the keys, and it never keeps them.
#[tokio::test(start_paused = true)]
async fn the_menu_goes_with_its_boxs_keys() {
    let dir = TempDir::new().unwrap();
    // The window loses them, and closing it asks.
    let mut h = Harness::half_saved(dir.path()).await;
    h.focus_on(Focus::Pattern).await;
    h.put(PATTERN, line("a", 1, 1));
    h.strike("menu");
    h.act(|cx, _| cx.update(|window, _| window.activate_window()));
    h.act(|cx, _| cx.deactivate_window());
    assert!(h.menu().is_empty());
    h.act(|cx, _| cx.update(|window, _| window.activate_window()));
    h.strike("backspace");
    assert_eq!(h.text(PATTERN), line("", 0, 0));
    h.strike("menu");
    h.act(|cx, _| assert!(!cx.simulate_close()));
    assert!(h.app().view().asked().is_some());
    h.strike("n");
    assert_eq!(h.app().view().asked(), None);
    assert_eq!(h.text(PATTERN), line("", 0, 0));

    // The limit's box goes while its menu is open: another search has begun.
    let (mut h, _) = Harness::limited();
    h.search("*/x").await;
    h.focus_on(Focus::Limit).await;
    h.strike("menu");
    assert!(!h.menu().is_empty());
    let act = s3glob::app::line_edit::TextAct::Replace {
        range: 0..0,
        text: "z".to_owned(),
    };
    h.feed(Input::Text {
        text_box: PATTERN,
        act,
    });
    while h.app().text_box(LIMIT).is_some() {
        h.step().await;
    }
    assert!(h.menu().is_empty());
    let before = h.app().focus();
    h.strike("tab");
    assert_ne!(h.app().focus(), before, "the keys are nobody's");
}

#[test]
fn a_macs_palette_has_one_chord() {
    for os in SYSTEMS {
        let found = chords(|stroke| opens_palette(stroke, os));
        let found: Vec<_> = found.iter().map(|stroke| stroke.unparse(os)).collect();
        let want: &[&str] = match os {
            OperatingSystem::Mac => &["ctrl-cmd-space"],
            _ => &[],
        };
        assert_eq!(found, want, "{os:?}");
    }
}

/// A test's window has no palette, and says so by a panic.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "not implemented")]
async fn a_macs_palette_is_asked_for() {
    SYSTEM.set(OperatingSystem::Mac);
    let (mut h, _fake) = Harness::fake(&["d/x"], 10);
    h.strike("ctrl-cmd-space");
}

/// The one box that is over the sheet's cover, and nothing else is.
#[tokio::test(start_paused = true)]
async fn with_the_sheet_open_the_mouse_reaches_to_alone() {
    let dir = TempDir::new().unwrap();
    let [_, _, (_, mut h)] = boxes(dir.path()).await;
    h.put(TO, line("abc", 1, 1));
    let before = (h.lines(), h.text(PATTERN));
    for elsewhere in ["pattern", "download", "status", "plan", "history-list"] {
        for button in [LEFT, RIGHT] {
            let at = h.at(elsewhere).center();
            h.press_button(button, at);
            assert_eq!((h.lines(), h.text(PATTERN)), before, "{elsewhere}");
            assert!(h.menu().is_empty(), "{elsewhere}");
        }
    }
    h.strike("down");
    assert_eq!(h.app().box_with_keys(), None);
    let at = h.place(TO, 2);
    h.press_button(LEFT, at);
    assert_eq!(h.app().box_with_keys(), Some(TO));
    assert_eq!(h.text(TO), line("abc", 2, 2));
}
