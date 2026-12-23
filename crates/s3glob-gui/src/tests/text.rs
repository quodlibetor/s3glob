//! The text boxes, by the window's own events and by what the core holds after
//! them (ARCHITECTURE.md § *What holds it*). Nothing here looks into the box,
//! but for what an input method does and is told, by `text_box::testing`.

use std::ops::Range;

use gpui::{
    Context, MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, Point, Window, point,
};
use s3glob::app::line_edit::{TextAct, is_edit_key, word_at};
use s3glob::app::state::BoxId;
use s3glob::listing::parked::Parked;

use super::*;
use crate::text_box::TextBox;
use crate::text_box::testing::{Caret, Told};

pub(super) const PATTERN: BoxId = BoxId::Pattern;
pub(super) const LIMIT: BoxId = BoxId::Limit;
pub(super) const TO: BoxId = BoxId::To;
pub(super) const LEFT: MouseButton = MouseButton::Left;

/// A box's text, the end of its selection that the cursor isn't at, and the
/// cursor.
pub(super) type Line = (String, usize, usize);

pub(super) fn line(text: &str, anchor: usize, head: usize) -> Line {
    (text.to_owned(), anchor, head)
}

impl<S: PageSource + 'static> Harness<S> {
    pub(super) fn text(&self, id: BoxId) -> Line {
        let line = self.app().text_box(id).unwrap();
        (line.value().to_owned(), line.anchor(), line.cursor())
    }

    /// Set a box's text and its selection, as its own box would.
    pub(super) fn put(&mut self, text_box: BoxId, (text, anchor, head): Line) {
        let whole = 0..usize::MAX;
        let replace = TextAct::Replace { range: whole, text };
        self.feed(Input::Text {
            text_box,
            act: replace,
        });
        let act = TextAct::Select { anchor, head };
        self.feed(Input::Text { text_box, act });
    }

    /// Press the keys that gpui has these names for, with what they type.
    pub(super) fn strike(&mut self, strokes: &str) {
        self.act(|cx, _| {
            let window = cx.window_handle();
            for stroke in strokes.split(' ') {
                cx.dispatch_keystroke(window, struck(stroke));
            }
        });
    }

    /// A key goes down, or is held and repeats. Whether the platform is left to
    /// type it, which it doesn't do here.
    fn press_down(&mut self, stroke: &str, is_held: bool) -> bool {
        !self.act(|cx, _| takes_held(cx, SYSTEM.get(), struck(stroke), is_held))
    }

    pub(super) fn write(&mut self, text: &str) {
        self.act(|cx, _| write(cx, text));
    }

    /// Do to a box what an input method does.
    pub(super) fn ime<R>(
        &mut self,
        id: BoxId,
        act: impl FnOnce(&mut TextBox, &mut Window, &mut Context<TextBox>) -> R,
    ) -> R {
        self.act(|cx, screen| {
            let text_box = screen.read_with(cx, |screen, _| screen.text_box_of(id));
            cx.update(|window, cx| text_box.update(cx, |this, cx| act(this, window, cx)))
        })
    }

    pub(super) fn compose(&mut self, id: BoxId, text: &str) {
        self.ime(id, |this, window, cx| {
            this.compose(None, text, None, window, cx);
        });
    }

    pub(super) fn commit(&mut self, id: BoxId, text: &str) {
        self.ime(id, |this, window, cx| this.commit(None, text, window, cx));
    }

    pub(super) fn told(&mut self, id: BoxId) -> Told {
        self.ime(id, |this, window, cx| this.told(window, cx).unwrap())
    }

    pub(super) fn accepts(&mut self, id: BoxId) -> bool {
        self.ime(id, |this, window, cx| this.accepts(window, cx))
    }

    /// What was asked for at the next frame, done as the platform begins it.
    pub(super) fn frame(&mut self) -> usize {
        self.act(|cx, _| cx.update(|window, cx| window.simulate_next_frame(cx)))
    }

    pub(super) fn frames(&mut self) {
        while self.frame() > 0 {}
    }

    fn caret(&mut self, id: BoxId) -> Caret {
        self.ime(id, |this, _, cx| this.caret(cx).unwrap())
    }

    /// On the character numbered `at` of a box, near its left edge.
    pub(super) fn place(&mut self, id: BoxId, at: usize) -> Point<Pixels> {
        let caret = self.caret(id);
        let x = self.ime(id, |this, _, _| this.x_of(at).unwrap());
        point(x + px(1.), caret.line.center().y)
    }

    /// Hold the left button down at the first place, and go over the others.
    pub(super) fn hold(&mut self, clicks: usize, shift: bool, places: &[Point<Pixels>]) {
        let modifiers = gpui::Modifiers {
            shift,
            ..gpui::Modifiers::none()
        };
        self.act(|cx, _| {
            cx.simulate_event(MouseDownEvent {
                button: LEFT,
                position: places[0],
                modifiers,
                click_count: clicks,
                first_mouse: false,
            });
        });
        for &to in &places[1..] {
            self.move_to(to, Some(LEFT));
        }
    }

    pub(super) fn move_to(&mut self, position: Point<Pixels>, pressed_button: Option<MouseButton>) {
        self.act(|cx, _| {
            cx.simulate_event(MouseMoveEvent {
                position,
                pressed_button,
                modifiers: gpui::Modifiers::none(),
            });
        });
    }

    fn release(&mut self, position: Point<Pixels>) {
        self.act(|cx, _| {
            cx.simulate_event(MouseUpEvent {
                button: LEFT,
                position,
                modifiers: gpui::Modifiers::none(),
                click_count: 1,
            });
        });
    }

    /// Press, the moves and the release.
    pub(super) fn drag(&mut self, clicks: usize, shift: bool, places: &[Point<Pixels>]) {
        self.hold(clicks, shift, places);
        self.release(places[places.len() - 1]);
    }

    /// A signal ends the app, which waits for a download's file in `dir` for as
    /// long as what this returns is held.
    pub(super) fn is_stopped(&mut self, dir: &Path) -> DiskFault {
        let held = DiskFault::hold(Disk::Remove, dir);
        let exit = Exit::Stopped(StopSignal::Terminate);
        self.act(|cx, screen| {
            cx.update(|window, cx| screen.update(cx, |screen, cx| screen.end(exit, window, cx)));
            assert!(screen.read_with(cx, |screen, _| screen.is_ending()));
        });
        held
    }

    fn tick(&mut self) {
        self.act(|cx, _| cx.executor().advance_clock(Duration::from_millis(50)));
    }
}

/// A keystroke with what the key types on a US keyboard, as its platform says
/// it: a Mac's Option types another character, which must not reach a box.
pub(super) fn struck(stroke: &str) -> Keystroke {
    let mut stroke = Keystroke::parse_with_os(stroke, SYSTEM.get()).unwrap();
    let gpui::Modifiers {
        control,
        alt,
        platform,
        ..
    } = stroke.modifiers;
    if alt && SYSTEM.get() == OperatingSystem::Mac && stroke.key.len() == 1 {
        stroke.key_char = Some("¬".to_owned());
    } else if stroke.key.len() == 1 && !control && !platform {
        let typed = stroke.key.clone();
        stroke.key_char = Some(typed);
    }
    stroke
}

/// Three windows, for the three boxes: each has the keys in its own.
pub(super) async fn boxes(dir: &Path) -> [(BoxId, Harness<FakeKeyspace>); 3] {
    let (mut pattern, _) = Harness::fake(&["d/x"], 10);
    pattern.focus_on(Focus::Pattern).await;
    let (mut limit, _) = Harness::limited();
    limit.search("*/x").await;
    limit.focus_on(Focus::Limit).await;
    let mut to = Harness::sheet_on(&["d/x"], "d/*", dir).await;
    to.choose(Field::To, 0).await;
    [(PATTERN, pattern), (LIMIT, limit), (TO, to)]
}

// ---------------------------------------------------------------------
// The keys
// ---------------------------------------------------------------------

/// What a key does to a line, in words of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Does {
    /// Move there, and with Shift select to there.
    Go(Stop),
    /// So with Shift. Alone it goes to another control.
    Leaves(Stop),
    Delete(Stop),
    Kill,
    PutBack,
    SelectAll,
    Undo,
    Redo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    Back,
    Forward,
    WordBack,
    WordForward,
    Start,
    End,
}

/// Written by hand from each system's own lists, and not from `EDITS`:
/// ARCHITECTURE.md § *The keys* names them.
fn by_hand(os: OperatingSystem) -> Vec<(&'static str, Does)> {
    use Does::{Delete, Go, Kill, Leaves, PutBack, Redo, SelectAll, Undo};
    use Stop::{Back, End, Forward, Start, WordBack, WordForward};
    let mut rows = vec![
        ("left", Go(Back)),
        ("ctrl-b", Go(Back)),
        ("right", Go(Forward)),
        ("ctrl-f", Go(Forward)),
        ("alt-left", Go(WordBack)),
        ("alt-b", Go(WordBack)),
        ("alt-right", Go(WordForward)),
        ("alt-f", Go(WordForward)),
        ("home", Go(Start)),
        ("up", Go(Start)),
        ("ctrl-p", Go(Start)),
        ("end", Go(End)),
        ("ctrl-e", Go(End)),
        ("down", Leaves(End)),
        ("ctrl-n", Leaves(End)),
        ("backspace", Delete(Back)),
        ("shift-backspace", Delete(Back)),
        ("ctrl-h", Delete(Back)),
        ("delete", Delete(Forward)),
        ("ctrl-d", Delete(Forward)),
        ("alt-backspace", Delete(WordBack)),
        ("ctrl-w", Delete(WordBack)),
        ("alt-delete", Delete(WordForward)),
        ("ctrl-delete", Delete(WordForward)),
        ("alt-d", Delete(WordForward)),
        ("ctrl-u", Delete(Start)),
        ("ctrl-k", Kill),
    ];
    rows.extend(match os {
        OperatingSystem::Mac => vec![
            ("ctrl-alt-b", Go(WordBack)),
            ("ctrl-alt-f", Go(WordForward)),
            ("cmd-left", Go(Start)),
            ("ctrl-a", Go(Start)),
            ("ctrl-left", Go(Start)),
            ("cmd-up", Go(Start)),
            ("alt-up", Go(Start)),
            ("cmd-right", Go(End)),
            ("ctrl-right", Go(End)),
            ("cmd-down", Go(End)),
            ("alt-down", Go(End)),
            ("cmd-a", SelectAll),
            ("ctrl-backspace", Delete(Back)),
            ("shift-delete", Delete(Forward)),
            ("ctrl-alt-backspace", Delete(WordBack)),
            ("cmd-backspace", Delete(Start)),
            ("cmd-delete", Delete(End)),
            ("ctrl-y", PutBack),
            ("cmd-z", Undo),
            ("cmd-shift-z", Redo),
        ],
        OperatingSystem::Windows => vec![
            ("ctrl-a", SelectAll),
            ("ctrl-z", Undo),
            ("ctrl-y", Redo),
            ("ctrl-shift-z", Redo),
        ],
        OperatingSystem::Linux => vec![
            ("ctrl-a", Go(Start)),
            ("ctrl-/", SelectAll),
            ("ctrl-shift-backspace", Delete(Start)),
            ("ctrl-y", PutBack),
            ("ctrl-z", Undo),
            ("ctrl-shift-z", Redo),
        ],
        os => panic!("{os:?} has no list"),
    });
    if os != OperatingSystem::Mac {
        rows.extend([
            ("ctrl-left", Go(WordBack)),
            ("ctrl-right", Go(WordForward)),
            ("ctrl-home", Go(Start)),
            ("ctrl-up", Go(Start)),
            ("ctrl-end", Go(End)),
            ("ctrl-down", Go(End)),
            ("ctrl-backspace", Delete(WordBack)),
        ]);
    }
    rows
}

/// A text with what a box can hold, and where the moves from its character 8
/// stop: back, forward, a word back, and a word forward to its end and to the
/// next one's start.
struct Sample {
    text: &'static str,
    at: usize,
    word_back: usize,
    word_end: usize,
    next_word: usize,
}

fn sample(id: BoxId) -> Sample {
    match id {
        BoxId::Pattern | BoxId::To => Sample {
            text: "logs/2026-*/a.gz",
            at: 7,
            word_back: 5,
            word_end: 9,
            next_word: 12,
        },
        BoxId::Limit => Sample {
            text: "1234567",
            at: 3,
            word_back: 0,
            word_end: 7,
            next_word: 7,
        },
    }
}

impl Sample {
    fn stop(&self, stop: Stop, os: OperatingSystem) -> usize {
        match stop {
            Stop::Back => self.at - 1,
            Stop::Forward => self.at + 1,
            Stop::WordBack => self.word_back,
            Stop::WordForward if os == OperatingSystem::Windows => self.next_word,
            Stop::WordForward => self.word_end,
            Stop::Start => 0,
            Stop::End => self.text.len(),
        }
    }

    /// The text without `range`.
    fn without(&self, range: Range<usize>) -> String {
        self.text[..range.start].to_owned() + &self.text[range.end..]
    }
}

pub(super) const SYSTEMS: [OperatingSystem; 3] = [
    OperatingSystem::Mac,
    OperatingSystem::Windows,
    OperatingSystem::Linux,
];

/// Every row of each system's list, by its keyboard's own events, in each of
/// the boxes, and with Shift where that selects. `EDITS` has no other row.
#[tokio::test(start_paused = true)]
async fn every_key_does_as_on_its_system() {
    let dir = TempDir::new().unwrap();
    for os in SYSTEMS {
        SYSTEM.set(os);
        let rows = by_hand(os);
        for (id, mut h) in boxes(dir.path()).await {
            for &(stroke, does) in &rows {
                a_key_does(&mut h, id, os, stroke, does);
                assert!(h.app().box_with_keys() == Some(id), "{stroke} left {id:?}");
            }
        }
        the_table_has_these_rows(os, &rows);
    }
}

fn a_key_does(
    h: &mut Harness<FakeKeyspace>,
    id: BoxId,
    os: OperatingSystem,
    stroke: &str,
    does: Does,
) {
    let case = format!("{stroke} in {id:?} on {os:?}");
    let sample = sample(id);
    let Sample { text, at, .. } = sample;
    let start = || line(text, at, at);
    let deleted = |to: usize| {
        let range = at.min(to)..at.max(to);
        line(&sample.without(range.clone()), range.start, range.start)
    };
    h.put(id, start());
    match does {
        Does::Go(stop) | Does::Leaves(stop) => {
            let to = sample.stop(stop, os);
            // Alone these leave To, as they leave a pane's first row.
            let leaves =
                matches!(does, Does::Leaves(_)) || (id == TO && matches!(stroke, "up" | "ctrl-p"));
            if !leaves {
                h.strike(stroke);
                assert_eq!(h.text(id), line(text, to, to), "{case}");
                h.put(id, start());
            }
            h.strike(&format!("shift-{stroke}"));
            assert_eq!(h.text(id), line(text, at, to), "shift-{case}");
        }
        Does::Delete(stop) => {
            h.strike(stroke);
            assert_eq!(h.text(id), deleted(sample.stop(stop, os)), "{case}");
        }
        Does::Kill => {
            h.strike(stroke);
            assert_eq!(h.text(id), deleted(text.len()), "{case}");
        }
        Does::PutBack => {
            h.strike("home ctrl-k");
            h.put(id, start());
            h.strike(stroke);
            let whole = [&text[..at], text, &text[at..]].concat();
            let to = at + text.len();
            assert_eq!(h.text(id), line(&whole, to, to), "{case}");
        }
        Does::SelectAll => {
            h.strike(stroke);
            assert_eq!(h.text(id), line(text, 0, text.len()), "{case}");
        }
        Does::Undo => {
            h.write("55");
            h.strike(stroke);
            assert_eq!(h.text(id), start(), "{case}");
        }
        Does::Redo => {
            h.write("55");
            let written = h.text(id);
            let act = TextAct::Undo;
            h.feed(Input::Text { text_box: id, act });
            assert_eq!(h.text(id), start(), "{case}");
            h.strike(stroke);
            assert_eq!(h.text(id), written, "{case}");
        }
    }
}

/// Over every key with every modifier: a key is a line edit if a row has it, or
/// has it without its Shift.
fn the_table_has_these_rows(os: OperatingSystem, rows: &[(&str, Does)]) {
    let pressed = |stroke: &str| crate::keys::key(&struck(stroke), os).unwrap();
    let mut listed: Vec<Key> = Vec::new();
    for (stroke, does) in rows {
        listed.push(pressed(stroke));
        if matches!(does, Does::Go(_) | Does::Leaves(_)) {
            listed.push(pressed(&format!("shift-{stroke}")));
        }
    }
    let letters = ('a'..='z')
        .chain('A'..='Z')
        .chain("1234567890/*[]-=".chars());
    let codes = letters.map(KeyCode::Char).chain([
        KeyCode::Char(' '),
        KeyCode::Backspace,
        KeyCode::Delete,
        KeyCode::Enter,
        KeyCode::Tab,
        KeyCode::BackTab,
        KeyCode::Esc,
        KeyCode::Up,
        KeyCode::Down,
        KeyCode::Left,
        KeyCode::Right,
        KeyCode::Home,
        KeyCode::End,
        KeyCode::PageUp,
        KeyCode::PageDown,
        KeyCode::Other,
    ]);
    for code in codes {
        for bits in 0..16_u8 {
            let modifiers = Modifiers {
                ctrl: bits & 1 != 0,
                alt: bits & 2 != 0,
                shift: bits & 4 != 0,
                sup: bits & 8 != 0,
                ..Modifiers::NONE
            };
            // Shift is what makes a letter a capital.
            if let KeyCode::Char(c) = code
                && c.is_ascii_alphabetic()
                && c.is_ascii_uppercase() != modifiers.shift
            {
                continue;
            }
            let key = Key::new(code, modifiers);
            let known = listed.contains(&key);
            assert_eq!(is_edit_key(&key, keymap(os)), known, "{key:?} on {os:?}");
        }
    }
}

/// The keys that aren't a box's, alone: with another modifier they stay in it,
/// so that a chord for the end of the text can't leave it.
#[tokio::test(start_paused = true)]
async fn the_keys_that_leave_a_box_do_so_alone() {
    let dir = TempDir::new().unwrap();
    let to_field = |h: &Harness<_>| h.app().sheet().map(|sheet| sheet.field());
    for os in SYSTEMS {
        SYSTEM.set(os);
        for (stroke, from_pattern, from_limit, from_to) in [
            ("down", Focus::Results, Focus::Results, Some(Field::Paths)),
            ("ctrl-n", Focus::Results, Focus::Results, Some(Field::Paths)),
            ("up", Focus::Pattern, Focus::Limit, Some(Field::What)),
            ("ctrl-p", Focus::Pattern, Focus::Limit, Some(Field::What)),
            ("tab", Focus::Download, Focus::Results, Some(Field::Paths)),
            (
                "shift-tab",
                Focus::History,
                Focus::Download,
                Some(Field::What),
            ),
            ("escape", Focus::Pattern, Focus::Limit, None),
        ] {
            for (id, mut h) in boxes(dir.path()).await {
                h.strike(stroke);
                match id {
                    BoxId::Pattern => assert_eq!(h.app().focus(), from_pattern, "{stroke}"),
                    BoxId::Limit => assert_eq!(h.app().focus(), from_limit, "{stroke}"),
                    BoxId::To => assert_eq!(to_field(&h), from_to, "{stroke}"),
                }
            }
        }
        // At an end, and only with nothing selected there.
        for (id, mut h) in boxes(dir.path()).await {
            h.put(id, line("123", 0, 3));
            for strokes in ["shift-right", "right", "alt-right"] {
                h.strike(strokes);
                assert_eq!(h.app().box_with_keys(), Some(id), "{strokes} in {id:?}");
            }
            h.strike("right");
            // To is a field among others, which Up and Down go to.
            let stays = id == TO;
            assert_eq!(h.app().box_with_keys() == Some(id), stays, "{id:?}");
        }
    }
}

/// AltGr's characters are typed, as is a Mac's Option, and what is typed where
/// no box has the keys starts a glob.
#[tokio::test(start_paused = true)]
async fn what_a_layout_types_is_typed() {
    let typed = |modifiers, key: &str, typed: &str| Keystroke {
        modifiers,
        key: key.to_owned(),
        key_char: Some(typed.to_owned()),
    };
    let alt = gpui::Modifiers::alt();
    let control = true;
    let alt_gr = gpui::Modifiers { control, ..alt };
    let shift = true;
    let alt_gr_shift = gpui::Modifiers { shift, ..alt_gr };
    let none = gpui::Modifiers::none();
    for (os, stroke) in [
        (OperatingSystem::Windows, typed(alt_gr, "8", "[")),
        (OperatingSystem::Windows, typed(alt_gr_shift, "8", "[")),
        (OperatingSystem::Mac, typed(alt, "5", "[")),
        (OperatingSystem::Linux, typed(none, "[", "[")),
    ] {
        SYSTEM.set(os);
        let (mut h, _fake) = Harness::fake(&["a/b"], 10);
        for focus in [Focus::Pattern, Focus::History] {
            h.put(PATTERN, line("a", 0, 0));
            h.focus_on(focus).await;
            h.act(|cx, _| {
                let window = cx.window_handle();
                cx.dispatch_keystroke(window, stroke.clone());
            });
            // At the end from elsewhere, and where the cursor is in the box.
            // Windows' AltGr has Ctrl in it, which types nothing from the panes.
            let want = match (focus, os) {
                (Focus::Pattern, _) => "[a",
                (_, OperatingSystem::Windows) => "a",
                _ => "a[",
            };
            assert_eq!(h.text(PATTERN).0, want, "{os:?} in {focus:?}");
        }
    }
}

/// The screen's listener hears of a key that is left to the platform, too, and
/// must leave it.
#[tokio::test(start_paused = true)]
async fn a_key_that_is_let_through_is_the_platforms_alone() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        if id == LIMIT {
            continue;
        }
        h.put(id, line("a", 1, 1));
        assert!(h.press_down("x", false), "{id:?} took it");
        assert_eq!(h.text(id), line("a", 1, 1), "{id:?}");
        h.write("x");
        assert_eq!(h.text(id), line("ax", 2, 2), "{id:?}");
    }
}

/// A platform's text doesn't say that its key is held, so the repeats of an
/// answer, and those of a key that a question comes up under, are stopped.
#[tokio::test(start_paused = true)]
async fn a_held_key_types_nothing_into_a_question_or_its_answer() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.focus_on(Focus::Pattern).await;
    h.put(PATTERN, line("a", 1, 1));
    assert!(h.press_down("x", true), "no question is up yet");
    h.compose(PATTERN, "é");
    h.act(|cx, _| assert!(!cx.simulate_close()));
    // The input method would get the answer otherwise.
    assert_eq!(h.text(PATTERN), line("aé", 2, 2));
    h.frames();
    let asked = |h: &Harness<_>| h.app().view().asked().is_some();
    assert!(!h.press_down("x", true));
    assert!(!h.press_down("ctrl-u", true));
    assert!(asked(&h));
    assert!(!h.press_down("n", false));
    assert!(!asked(&h));
    assert!(!h.press_down("n", true));
    assert!(!h.press_down("backspace", true));
    assert_eq!(h.text(PATTERN), line("aé", 2, 2));
    // Another press types again.
    assert!(h.press_down("n", false));
    assert!(!h.press_down("backspace", false));
    assert_eq!(h.text(PATTERN), line("a", 1, 1));
}

// ---------------------------------------------------------------------
// Composing
// ---------------------------------------------------------------------

/// The core has nothing of a composition until it is done, whatever arrives
/// meanwhile, and then all of it at once.
#[tokio::test(start_paused = true)]
async fn what_is_composed_goes_to_the_core_once_it_is_done() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::<Parked>::growing_of("x", dir.path()).await;
    h.focus_on(Focus::Pattern).await;
    let start = line("p/**", 4, 4);
    assert_eq!(h.text(PATTERN), start);
    let told = |text: &str, composed, selected| Told {
        text: text.to_owned(),
        composed,
        selected,
    };
    h.compose(PATTERN, "n");
    release.cancel();
    h.ime(PATTERN, |this, window, cx| {
        this.compose(None, "𠮷ほ", Some(2..3), window, cx);
    });
    assert_eq!(h.told(PATTERN), told("p/**𠮷ほ", Some(4..7), 6..7));
    // The download and the listing go on.
    let mut seen = Vec::new();
    while seen.len() < 6 {
        let next = tokio::time::timeout(Duration::from_millis(400), h.driver.next_input()).await;
        let Ok(input) = next else { break };
        seen.push(input_name(&input));
        h.feed(input);
        assert_eq!(h.told(PATTERN), told("p/**𠮷ほ", Some(4..7), 6..7));
    }
    assert!(seen.contains(&"matches"), "{seen:?}");
    assert_eq!(h.text(PATTERN), start);
    assert!(!h.app().view().typing(), "the core was told of it");
    h.commit(PATTERN, "日本");
    assert_eq!(h.text(PATTERN), line("p/**日本", 6, 6));
    assert!(h.app().view().typing());
    assert_eq!(h.told(PATTERN), told("p/**日本", None, 6..6));
    // It is one step.
    h.strike("ctrl-z");
    assert_eq!(h.text(PATTERN), start);
}

/// It is in the selection's place, which is there again when it is cancelled.
#[tokio::test(start_paused = true)]
async fn a_cancelled_composition_leaves_no_trace() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    let start = line("abcdef", 4, 2);
    h.put(PATTERN, start.clone());
    h.compose(PATTERN, "x");
    assert_eq!(h.told(PATTERN).text, "abxef");
    for _ in 0..2 {
        // The second is Windows' and Wayland's, with nothing to cancel.
        h.commit(PATTERN, "");
        assert_eq!(h.text(PATTERN), start);
    }
    h.compose(PATTERN, "x");
    h.compose(PATTERN, "");
    assert_eq!(h.text(PATTERN), start);
    assert_eq!(h.told(PATTERN).composed, None);
    // The platform's own delete names what it deletes.
    h.ime(PATTERN, |this, window, cx| {
        this.commit(Some(2..4), "", window, cx);
    });
    assert_eq!(h.text(PATTERN), line("abef", 2, 2));
    // Neither did a step to undo.
    h.strike("ctrl-z");
    assert_eq!(h.text(PATTERN), start);
}

/// The platform can name what the text goes in place of: a word composed
/// again, or an accent for the letter whose key is held.
#[tokio::test(start_paused = true)]
async fn a_platform_can_say_what_its_text_replaces() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    // `𠮷` is two units.
    h.put(PATTERN, line("𠮷bcdef", 6, 6));
    h.ime(PATTERN, |this, window, cx| {
        this.commit(Some(2..3), "é", window, cx);
    });
    assert_eq!(h.text(PATTERN), line("𠮷écdef", 2, 2));
    h.ime(PATTERN, |this, window, cx| {
        this.compose(Some(3..5), "x", None, window, cx);
    });
    assert_eq!(h.told(PATTERN).text, "𠮷éxef");
    assert_eq!(h.told(PATTERN).composed, Some(3..4));
    // More than is composed: it is part of it from now on.
    h.ime(PATTERN, |this, window, cx| {
        this.compose(Some(2..3), "yz", Some(1..1), window, cx);
    });
    assert_eq!(h.told(PATTERN).text, "𠮷yzxef");
    assert_eq!(h.told(PATTERN).composed, Some(2..5));
    assert_eq!(h.told(PATTERN).selected, 3..3);
    h.ime(PATTERN, |this, window, cx| {
        this.commit(Some(4..6), "w", window, cx);
    });
    assert_eq!(h.text(PATTERN), line("𠮷yzwf", 4, 4));
}

/// A key or a press ends it and keeps it, and then acts. So does the window's
/// losing the keys.
#[tokio::test(start_paused = true)]
async fn what_ends_a_composition_keeps_it() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    h.put(PATTERN, line("ab", 1, 1));
    h.compose(PATTERN, "é");
    // A dead key belongs to it.
    h.strike("dead_acute");
    assert_eq!(h.told(PATTERN).composed, Some(1..2));
    h.strike("left");
    assert_eq!(h.text(PATTERN), line("aéb", 1, 1));
    h.frames();

    for button in [LEFT, MouseButton::Right] {
        h.put(PATTERN, line("ab", 2, 2));
        h.compose(PATTERN, "é");
        let at = h.at("status").center();
        h.act(|cx, _| cx.simulate_mouse_down(at, button, gpui::Modifiers::none()));
        h.act(|cx, _| cx.simulate_mouse_up(at, button, gpui::Modifiers::none()));
        assert_eq!(h.text(PATTERN), line("abé", 3, 3), "{button:?}");
        h.frames();
    }

    // As gpui does itself at a press on macOS and Linux: nothing is owed then.
    h.put(PATTERN, line("ab", 2, 2));
    h.compose(PATTERN, "é");
    h.ime(PATTERN, TextBox::unmark);
    assert_eq!(h.text(PATTERN), line("abé", 3, 3));
    assert!(h.accepts(PATTERN));

    h.put(PATTERN, line("ab", 2, 2));
    h.compose(PATTERN, "é");
    h.act(|cx, _| cx.update(|window, _| window.activate_window()));
    h.act(|cx, _| cx.deactivate_window());
    assert_eq!(h.text(PATTERN), line("abé", 3, 3));
}

/// The platform hears that a composition was ended, by a box that takes no text
/// for a whole frame, and where the caret is each time it has moved.
#[tokio::test(start_paused = true)]
async fn the_platform_hears_of_the_box() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    h.put(PATTERN, line("ab", 2, 2));
    h.frames();
    // A held arrow ends nothing, so nothing is owed. It moves the caret.
    h.strike("left");
    assert!(h.accepts(PATTERN));
    assert_eq!(h.frame(), 1, "told of the caret");
    assert_eq!(h.frame(), 0, "and once");
    h.strike("f5");
    assert_eq!(h.frame(), 0, "it hasn't moved");

    h.compose(PATTERN, "é");
    h.frames();
    h.strike("left");
    for frames in 0..2 {
        assert!(!h.accepts(PATTERN), "after {frames}");
        // The input method says it again, and that is not typed twice.
        h.commit(PATTERN, "é");
        h.compose(PATTERN, "é");
        assert_eq!(h.told(PATTERN).composed, None);
        // A draw is no frame of the platform's.
        h.act(|cx, _| cx.update(|window, _| window.refresh()));
        assert!(!h.accepts(PATTERN), "after {frames} and a draw");
        h.frame();
    }
    assert!(h.accepts(PATTERN));
    assert_eq!(h.text(PATTERN).0, "aéb");
    // A key typed meanwhile is not lost.
    h.compose(PATTERN, "x");
    h.strike("end y");
    assert_eq!(h.text(PATTERN).0, "axéby");
    h.frames();

    // The limit takes keys and no text.
    let (mut h, _fake) = Harness::limited();
    h.search("*/x").await;
    h.focus_on(Focus::Limit).await;
    assert!(!h.accepts(LIMIT));
    let before = h.text(LIMIT);
    h.commit(LIMIT, "5");
    h.compose(LIMIT, "5");
    assert_eq!(h.text(LIMIT), before);
    assert_eq!(h.told(LIMIT).composed, None);
}

// ---------------------------------------------------------------------
// The mouse, and what is drawn
// ---------------------------------------------------------------------

/// Everything a key can have: a tab, line ends, characters that aren't seen,
/// wide ones, and one of two characters.
const ODD: &str = "a\nb\tc\u{200B}d\u{2028}e名f e\u{301}g\u{202E}h\r\ni";

/// A press puts the cursor at the nearest place, on either side of whatever is
/// drawn, and a double press on either half of a character has its word.
#[tokio::test(start_paused = true)]
async fn the_cursor_is_where_it_is_drawn() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    for text in ["logs/2024-*/a.gz", ODD] {
        let len = text.chars().count();
        h.put(PATTERN, line(text, 0, 0));
        // Inside the letter with an accent there is no place.
        let stops: Vec<usize> = (0..=len)
            .filter(|at| text.chars().nth(*at) != Some('\u{301}'))
            .collect();
        let places: Vec<_> = stops.iter().map(|at| h.place(PATTERN, *at)).collect();
        for i in 1..stops.len() {
            let (from, to) = (stops[i - 1], stops[i]);
            let (left, right) = (places[i - 1], places[i]);
            assert!(right.x > left.x, "{to} in {text:?}");
            let end = point(right.x - px(2.), right.y);
            for (place, gap) in [(left, from), (end, to)] {
                h.drag(1, false, &[place]);
                assert_eq!(h.text(PATTERN), line(text, gap, gap));
                assert_eq!(h.caret(PATTERN).x, h.place(PATTERN, gap).x - px(1.));
                h.drag(2, false, &[place]);
                let Range { start, end } = word_at(text, from);
                assert_eq!(h.text(PATTERN), line(text, start, end), "{from}");
            }
        }
        // The bucket before the text, the padding and all after it.
        let frame = h.at("pattern");
        let y = frame.center().y;
        let (before, after) = (
            point(frame.left() + px(3.), y),
            point(frame.right() - px(3.), y),
        );
        h.drag(1, false, &[after]);
        assert_eq!(h.text(PATTERN), line(text, len, len));
        h.drag(1, false, &[before]);
        assert_eq!(h.text(PATTERN), line(text, 0, 0));
    }
}

/// The caret stays in view, with no gap at the text's end, and the platform is
/// told the place where it is drawn.
#[tokio::test(start_paused = true)]
async fn a_long_text_scrolls_with_the_cursor() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    h.act(|cx, _| cx.simulate_resize(size(px(900.), px(700.))));
    h.put(PATTERN, line(&"0123456789".repeat(40), 400, 400));
    let check = |h: &mut Harness<_>, stroke: &str| {
        let Caret { x, line, scrolled } = h.caret(PATTERN);
        assert!(x >= line.left() - px(0.01), "{stroke}: {x:?} in {line:?}");
        assert!(x + px(2.) <= line.right() + px(0.01), "{stroke}: {x:?}");
        let head = h.text(PATTERN).2;
        let told = h.ime(PATTERN, |this, window, cx| {
            this.told_place(head, window, cx).unwrap()
        });
        assert!((told - x).abs() < px(0.01), "{stroke}: {told:?} and {x:?}");
        scrolled
    };
    let most = check(&mut h, "at first");
    assert!(most > px(1000.));
    for (stroke, scrolled) in [
        ("left", most),
        ("home", px(0.)),
        ("right", px(0.)),
        ("shift-end", most),
        ("ctrl-left", px(0.)),
        ("end", most),
    ] {
        h.strike(stroke);
        assert_eq!(check(&mut h, stroke), scrolled, "{stroke}");
    }
    // What is deleted leaves no gap, and a wider window shows more.
    h.strike("backspace");
    assert!(check(&mut h, "backspace") < most);
    h.act(|cx, _| cx.simulate_resize(size(px(1200.), px(700.))));
    assert!(check(&mut h, "wider") < most - px(100.));
}

/// A drag selects from where it began, by characters or by words, and Shift
/// moves the end at the cursor.
#[tokio::test(start_paused = true)]
async fn the_mouse_selects() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        if id == LIMIT {
            h.put(id, line("1234567", 0, 0));
            let places: Vec<_> = (0..=7).map(|at| h.place(id, at)).collect();
            for (clicks, over, want) in [
                (1, vec![5, 2], (5, 2)),
                (2, vec![3], (0, 7)),
                (3, vec![3], (0, 7)),
            ] {
                let over: Vec<_> = over.into_iter().map(|at: usize| places[at]).collect();
                h.drag(clicks, false, &over);
                assert_eq!(h.text(id), line("1234567", want.0, want.1));
            }
            continue;
        }
        let text = "logs/2024-*/a.gz";
        h.put(id, line(text, 0, 0));
        let places: Vec<_> = (0..=16).map(|at| h.place(id, at)).collect();
        for (clicks, shift, over, want) in [
            (1, false, vec![2, 4, 7], (2, 7)),
            (1, false, vec![7, 4, 2], (7, 2)),
            (1, true, vec![10], (7, 10)),
            (1, true, vec![3, 1], (7, 1)),
            (2, false, vec![6], (5, 9)),
            (2, false, vec![6, 13], (5, 16)),
            (2, false, vec![6, 1], (9, 0)),
            (2, false, vec![6, 1, 7], (5, 9)),
            (2, false, vec![9], (9, 10)),
            (3, false, vec![6], (0, 16)),
            (3, false, vec![6, 2], (0, 16)),
        ] {
            let over: Vec<_> = over.into_iter().map(|at: usize| places[at]).collect();
            let case = format!("{clicks} {shift} in {id:?}");
            h.drag(clicks, shift, &over);
            assert_eq!(h.text(id), line(text, want.0, want.1), "{case} {want:?}");
        }
    }
}

/// Past an edge a drag goes on while the mouse rests there, until the release,
/// wherever that is.
#[tokio::test(start_paused = true)]
async fn a_drag_past_an_edge_goes_on_until_it_ends() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    let text = "0123456789".repeat(40);
    let start = line(&text, 0, 0);
    h.put(PATTERN, start.clone());
    let from = h.place(PATTERN, 3);
    let past = point(h.caret(PATTERN).line.right() + px(15.), from.y + px(200.));
    let head = |h: &Harness<_>| h.text(PATTERN).2;
    type End = fn(&mut Harness<FakeKeyspace>, Point<Pixels>);
    let ends: [(&str, End); 5] = [
        ("release", |h, past| h.release(past)),
        ("a release that never came", |h, past| h.move_to(past, None)),
        ("a key", |h, _| h.strike("f5")),
        ("another text", |h, _| {
            let act = TextAct::Replace {
                range: 0..1,
                text: String::new(),
            };
            let text_box = PATTERN;
            h.feed(Input::Text { text_box, act });
        }),
        ("the window lost the keys", |h, _| {
            h.act(|cx, _| cx.update(|window, _| window.activate_window()));
            h.act(|cx, _| cx.deactivate_window());
        }),
    ];
    for (what, end) in ends {
        h.put(PATTERN, start.clone());
        h.hold(1, false, &[from, past]);
        let first = head(&h);
        for _ in 0..40 {
            h.tick();
        }
        assert!(head(&h) > first + 10, "{what}: {first}");
        assert_eq!(h.text(PATTERN).1, 3);
        end(&mut h, past);
        let last = head(&h);
        for _ in 0..5 {
            h.tick();
        }
        assert_eq!(head(&h), last, "{what}");
        h.release(past);
    }
    // Back inside it only follows the mouse.
    h.put(PATTERN, start);
    h.hold(1, false, &[from, past, from]);
    let last = head(&h);
    h.tick();
    assert_eq!(head(&h), last);
}

/// A signal ends the app at any moment. While it stops the downloads no box has
/// the keys: a drag selects no more, and what is composed goes at the next frame.
#[tokio::test(start_paused = true)]
async fn what_is_half_done_ends_with_the_app() {
    for composes in [false, true] {
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        h.focus_on(Focus::Pattern).await;
        h.put(PATTERN, line("abcdef", 0, 0));
        let places = [1, 3, 5].map(|at| h.place(PATTERN, at));
        h.hold(1, false, &places[..2]);
        if composes {
            h.compose(PATTERN, "x");
            assert!(h.told(PATTERN).composed.is_some());
        }
        let _held = h.is_stopped(dir.path());
        h.act(|cx, _| cx.update(|window, _| window.refresh()));
        h.move_to(places[2], Some(LEFT));
        assert_eq!(h.text(PATTERN), line("abcdef", 1, 3));
        assert_eq!(h.told(PATTERN).composed, None);
    }
}

/// Undo leaves every box as it was when it was opened.
#[tokio::test(start_paused = true)]
async fn a_new_box_has_no_history() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        if id == PATTERN {
            continue;
        }
        let first = h.text(id);
        assert!(!first.0.is_empty());
        h.strike("ctrl-z");
        assert_eq!(h.text(id), first, "{id:?}");
        h.write("5");
        h.strike("ctrl-z ctrl-z");
        assert_eq!(h.text(id), first, "{id:?}");
    }
    let keys = pages_of_100(&["d/x"]);
    let Looped { mut cx, screen, .. } = looped(keys, "d/*", None, Handle::current());
    let window = cx.window_handle();
    cx.dispatch_keystroke(window, struck("ctrl-z"));
    let text = |cx: &mut VisualTestContext| {
        screen.read_with(cx, |screen, _| {
            screen.driver().app().pattern().value().to_owned()
        })
    };
    assert_eq!(text(&mut cx), "d/*");
}
