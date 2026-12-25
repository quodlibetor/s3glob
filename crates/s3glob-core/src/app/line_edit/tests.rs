//! The terminal's line-editing keymap's table test, and its product guard; then
//! selection, undo and the kill buffer. The other systems' keys are tested
//! through a window's own events, in `s3glob-gui`.

use super::{
    Applied, EDITS, Key, KeyCode, Keymap, LineBox, MAX_BYTES, Modifiers, TYPES, TextAct, request,
    word_at,
};

/// The box every row starts from: the cursor sits inside `2026`, between
/// `20` and `26`, so every motion and delete has something to act on.
const TEXT: &str = "logs/2026-*/a.gz";
const CURSOR: usize = 7;

/// The characters of the guard's key set.
const CHARS: &[char] = &[
    'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r', 's',
    't', 'u', 'v', 'w', 'x', 'y', 'z', '1', '/', '*',
];

/// The guard's other keys: special keys and the arrows.
const SPECIAL: &[KeyCode] = &[
    KeyCode::Backspace,
    KeyCode::Delete,
    KeyCode::Enter,
    KeyCode::Tab,
    KeyCode::Esc,
    KeyCode::Home,
    KeyCode::End,
    KeyCode::PageUp,
    KeyCode::PageDown,
    KeyCode::Other,
    KeyCode::Left,
    KeyCode::Right,
    KeyCode::Up,
    KeyCode::Down,
];

const NONE: Modifiers = Modifiers::NONE;
const CTRL: Modifiers = Modifiers::CTRL;
const ALT: Modifiers = Modifiers::ALT;
const META: Modifiers = Modifiers::META;
const SUPER: Modifiers = Modifiers::SUPER;
const SHIFT: Modifiers = Modifiers::SHIFT;
const CTRL_ALT: Modifiers = Modifiers::CTRL_ALT;
const CTRL_ALT_SHIFT: Modifiers = Modifiers {
    shift: true,
    ..CTRL_ALT
};
const TERMINAL: Keymap = Keymap::Terminal;

/// Every modifier set a binding uses or a terminal sends alone; Ctrl+Alt
/// is how Windows reports AltGr, which types a character.
const MODIFIERS: &[Modifiers] = &[
    NONE,
    CTRL,
    ALT,
    META,
    SUPER,
    SHIFT,
    CTRL_ALT,
    CTRL_ALT_SHIFT,
];

/// What a row's keys do to `TEXT` with the cursor at `CURSOR`.
#[derive(Debug, Clone, Copy)]
enum Effect {
    /// Insert the key's character at the cursor.
    Insert,
    /// The text becomes this, with the cursor here.
    Edit(&'static str, usize),
    /// The text stays; the cursor moves here.
    Move(usize),
}

/// The keys a row covers.
#[derive(Debug, Clone, Copy)]
enum Keys {
    /// Every character of `CHARS`, with one modifier set.
    AnyChar(Modifiers),
    One(KeyCode, Modifiers),
}

impl Keys {
    fn covers(self, code: KeyCode, modifiers: Modifiers) -> bool {
        match self {
            Keys::AnyChar(m) => matches!(code, KeyCode::Char(_)) && m == modifiers,
            Keys::One(c, m) => c == code && m == modifiers,
        }
    }

    fn keys(self) -> Vec<(KeyCode, Modifiers)> {
        match self {
            Keys::AnyChar(m) => CHARS.iter().map(|&c| (KeyCode::Char(c), m)).collect(),
            Keys::One(c, m) => vec![(c, m)],
        }
    }
}

fn c(ch: char) -> KeyCode {
    KeyCode::Char(ch)
}

/// One row per binding: what `EDITS` and `TYPES` should do.
fn rows() -> Vec<(Keys, Effect)> {
    use Effect::{Edit, Insert, Move};
    use Keys::{AnyChar, One};
    let prev_char = Edit("logs/226-*/a.gz", 6);
    let next_char = Edit("logs/206-*/a.gz", 7);
    let prev_word_deleted = Edit("logs/26-*/a.gz", 5);
    let next_word_deleted = Edit("logs/20a.gz", 7);
    let to_start_deleted = Edit("26-*/a.gz", 0);
    vec![
        // Typing; Ctrl+Alt is AltGr on Windows.
        (AnyChar(NONE), Insert),
        (AnyChar(SHIFT), Insert),
        (AnyChar(CTRL_ALT), Insert),
        (AnyChar(CTRL_ALT_SHIFT), Insert),
        // Characters.
        (One(KeyCode::Left, NONE), Move(6)),
        (One(c('b'), CTRL), Move(6)),
        (One(KeyCode::Right, NONE), Move(8)),
        (One(c('f'), CTRL), Move(8)),
        (One(KeyCode::Backspace, NONE), prev_char),
        (One(KeyCode::Backspace, SHIFT), prev_char),
        (One(c('h'), CTRL), prev_char),
        (One(KeyCode::Delete, NONE), next_char),
        (One(c('d'), CTRL), next_char),
        // Words.
        (One(KeyCode::Left, CTRL), Move(5)),
        (One(KeyCode::Left, ALT), Move(5)),
        (One(c('b'), ALT), Move(5)),
        (One(c('b'), META), Move(5)),
        (One(KeyCode::Right, CTRL), Move(12)),
        (One(KeyCode::Right, ALT), Move(12)),
        (One(c('f'), ALT), Move(12)),
        (One(c('f'), META), Move(12)),
        (One(c('w'), CTRL), prev_word_deleted),
        (One(KeyCode::Backspace, ALT), prev_word_deleted),
        (One(KeyCode::Backspace, META), prev_word_deleted),
        (One(KeyCode::Backspace, CTRL), prev_word_deleted),
        (One(KeyCode::Delete, CTRL), next_word_deleted),
        (One(KeyCode::Delete, ALT), next_word_deleted),
        (One(c('d'), ALT), next_word_deleted),
        (One(c('d'), META), next_word_deleted),
        // The line.
        (One(KeyCode::Home, NONE), Move(0)),
        (One(KeyCode::Home, CTRL), Move(0)),
        (One(c('a'), CTRL), Move(0)),
        (One(KeyCode::Left, SUPER), Move(0)),
        (One(KeyCode::End, NONE), Move(16)),
        (One(KeyCode::End, CTRL), Move(16)),
        (One(c('e'), CTRL), Move(16)),
        (One(KeyCode::Right, SUPER), Move(16)),
        (One(c('u'), CTRL), to_start_deleted),
        (One(KeyCode::Backspace, SUPER), to_start_deleted),
        (One(c('k'), CTRL), Edit("logs/20", 7)),
        // Nothing killed yet, so nothing to yank; the kill-buffer cases
        // below put something there.
        (One(c('y'), CTRL), Move(CURSOR)),
    ]
}

fn key(code: KeyCode, modifiers: Modifiers) -> Key {
    Key::new(code, modifiers)
}

/// The whole guard's product: `CHARS` and `SPECIAL` × `MODIFIERS`.
fn product() -> Vec<(KeyCode, Modifiers)> {
    let codes = CHARS.iter().map(|&ch| c(ch)).chain(SPECIAL.iter().copied());
    codes
        .flat_map(|code| MODIFIERS.iter().map(move |&m| (code, m)))
        .collect()
}

#[test]
fn line_editing_keys_do_what_they_say() {
    let rows = rows();
    let product = product();

    // The guard: a combination the keymap binds is covered by exactly one
    // row, and one it leaves unbound by none. So a binding added, dropped or
    // moved fails until a row says what it does.
    let mut bound = 0;
    for &(code, modifiers) in &product {
        let covering = rows
            .iter()
            .filter(|(keys, _)| keys.covers(code, modifiers))
            .count();
        match request(&key(code, modifiers), TERMINAL) {
            Some(_) => {
                bound += 1;
                assert_eq!(
                    covering, 1,
                    "{modifiers:?} {code:?} is bound: one row must cover it"
                );
            }
            None => assert_eq!(
                covering, 0,
                "{modifiers:?} {code:?} is unbound, yet a row covers it"
            ),
        }
    }
    assert!(bound > 0, "the product holds bound keys");
    // Every binding is in the product, so the loop above checked its row.
    for &(code, modifiers, _, keymaps) in EDITS {
        if !keymaps.contains(&TERMINAL) {
            continue;
        }
        assert!(
            product.contains(&(code, modifiers)),
            "{modifiers:?} {code:?} of EDITS is outside the guard's key set"
        );
    }
    for modifiers in TYPES {
        assert!(MODIFIERS.contains(modifiers), "{modifiers:?} of TYPES");
    }

    // The rows: each key does what its row says.
    for (keys, effect) in &rows {
        for (code, modifiers) in keys.keys() {
            let mut line = LineBox::with_cursor(TEXT, CURSOR);
            let applied = line.apply(&key(code, modifiers), TERMINAL);
            let (text, cursor) = match *effect {
                Effect::Insert => {
                    let KeyCode::Char(ch) = code else {
                        panic!("an insert row covers characters only")
                    };
                    let mut text = TEXT.to_owned();
                    text.insert(CURSOR, ch);
                    (text, CURSOR + 1)
                }
                Effect::Edit(text, cursor) => (text.to_owned(), cursor),
                Effect::Move(cursor) => (TEXT.to_owned(), cursor),
            };
            let expected = if text == TEXT {
                Applied::Unchanged
            } else {
                Applied::Changed
            };
            assert_eq!(
                (line.value(), line.cursor(), applied),
                (text.as_str(), cursor, expected),
                "{modifiers:?} {code:?}"
            );
        }
    }
}

#[test]
fn the_kill_buffer_is_the_librarys_and_replace_keeps_it() {
    let ctrl = |ch| key(c(ch), CTRL);

    // C-k then C-y brings the killed text back.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    assert_eq!(line.apply(&ctrl('k'), TERMINAL), Applied::Changed);
    assert_eq!(line.apply(&ctrl('y'), TERMINAL), Applied::Changed);
    assert_eq!(line.value(), TEXT);

    // `replace` keeps the kill buffer: kill, replace, yank.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'), TERMINAL);
    line.replace("foo/".to_owned());
    assert_eq!(
        (line.value(), line.cursor()),
        ("foo/", 4),
        "the cursor at the end"
    );
    line.apply(&ctrl('y'), TERMINAL);
    assert_eq!(line.value(), "foo/26-*/a.gz");

    // `replace` ends a run of kills: a kill after it starts the buffer
    // afresh rather than joining the kill before it.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'), TERMINAL);
    line.replace("x/y".to_owned());
    line.apply(&ctrl('w'), TERMINAL);
    line.apply(&ctrl('y'), TERMINAL);
    assert_eq!(line.value(), "x/y");

    // Known library behaviour: C-k at the end, after a request that is not
    // a kill (here End), kills the empty text, leaves the text alone
    // (`Unchanged`, though the library reports a change), and empties the
    // buffer.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'), TERMINAL);
    line.apply(&key(KeyCode::End, NONE), TERMINAL);
    assert_eq!(line.apply(&ctrl('k'), TERMINAL), Applied::Unchanged);
    assert_eq!(
        line.apply(&ctrl('y'), TERMINAL),
        Applied::Unchanged,
        "the buffer is empty"
    );

    // Known library behaviour: C-u joins onto a kill before it (prepended),
    // so C-k then C-u yanks back the whole text...
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'), TERMINAL);
    line.apply(&ctrl('u'), TERMINAL);
    line.apply(&ctrl('y'), TERMINAL);
    assert_eq!(line.value(), TEXT, "{}", line.value());

    // ...but does not count as a kill itself, so C-u then C-k keeps only
    // the second.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('u'), TERMINAL);
    line.apply(&ctrl('k'), TERMINAL);
    line.apply(&ctrl('y'), TERMINAL);
    assert_eq!(line.value(), "26-*/a.gz", "{}", line.value());
}

/// Do a key on `line` as it is on a Mac, whose `C-k` copies.
fn mac(line: &mut LineBox, code: KeyCode, modifiers: Modifiers) -> Applied {
    line.apply(&key(code, modifiers), Keymap::Mac)
}

/// A box with `text` whose characters from `anchor` to `head` are selected.
fn selecting(text: &str, anchor: usize, head: usize) -> LineBox {
    let mut line = LineBox::new(text.to_owned());
    assert_eq!(
        line.act(TextAct::Select { anchor, head }),
        Applied::Unchanged
    );
    line
}

/// The text, the selection's still end, and the cursor.
fn now(line: &LineBox) -> (&str, usize, usize) {
    (line.value(), line.anchor(), line.cursor())
}

#[test]
fn every_edit_does_to_a_selection_what_the_table_says() {
    use KeyCode::{Backspace, Delete, End, Home, Left, Right};
    let shift_alt = Modifiers { shift: true, ..ALT };
    for (code, modifiers, want) in [
        // A move ends it: at its ends for one character, or from the cursor.
        (Left, NONE, (TEXT, 5, 5)),
        (Right, NONE, (TEXT, 9, 9)),
        (Left, ALT, (TEXT, 0, 0)),
        (Right, ALT, (TEXT, 9, 9)),
        (Home, NONE, (TEXT, 0, 0)),
        (End, NONE, (TEXT, 16, 16)),
        // Shift moves the end at the cursor.
        (Left, SHIFT, (TEXT, 9, 4)),
        (Right, shift_alt, (TEXT, 9, 9)),
        (End, SHIFT, (TEXT, 9, 16)),
        // What is typed takes its place, and any deletion is of it alone.
        (c('x'), NONE, ("logs/x-*/a.gz", 6, 6)),
        (Backspace, NONE, ("logs/-*/a.gz", 5, 5)),
        (Delete, NONE, ("logs/-*/a.gz", 5, 5)),
        (Backspace, ALT, ("logs/-*/a.gz", 5, 5)),
        (Delete, ALT, ("logs/-*/a.gz", 5, 5)),
        (c('u'), CTRL, ("logs/-*/a.gz", 5, 5)),
        (Delete, SUPER, ("logs/-*/a.gz", 5, 5)),
        (c('a'), SUPER, (TEXT, 0, 16)),
        // With an empty kill buffer there is nothing to put in its place.
        (c('y'), CTRL, (TEXT, 9, 5)),
    ] {
        // `2026`, the cursor at its start.
        let mut line = selecting(TEXT, 9, 5);
        mac(&mut line, code, modifiers);
        assert_eq!(now(&line), want, "{modifiers:?} {code:?}");
        // None of them filled the kill buffer.
        let before = line.value().to_owned();
        mac(&mut line, c('y'), CTRL);
        assert_eq!(line.value(), before, "{modifiers:?} {code:?} killed");
    }
}

#[test]
fn what_was_killed_takes_a_selections_place() {
    let mut line = LineBox::with_cursor(TEXT, 12);
    mac(&mut line, c('k'), CTRL);
    line.act(TextAct::Select { anchor: 0, head: 4 });
    assert_eq!(mac(&mut line, c('y'), CTRL), Applied::Changed);
    assert_eq!(now(&line), ("a.gz/2026-*/", 4, 4));
}

/// `request` would take the first of two.
#[test]
fn no_chord_has_two_rows_on_one_system() {
    for (i, (code, modifiers, _, keymaps)) in EDITS.iter().enumerate() {
        for (other, others, _, theirs) in &EDITS[..i] {
            assert!(
                (code, modifiers) != (other, others) || keymaps.iter().all(|k| !theirs.contains(k)),
                "{modifiers:?} {code:?}"
            );
        }
    }
}

#[test]
fn a_kill_gives_the_clipboard_its_own_text_and_the_buffer_all() {
    let killed = |text: &str| Applied::Killed(text.to_owned());
    // After a deleted word: the buffer has both, and the clipboard this one.
    let mut line = LineBox::with_cursor(TEXT, 9);
    assert_eq!(mac(&mut line, KeyCode::Backspace, ALT), Applied::Changed);
    assert_eq!(mac(&mut line, c('k'), CTRL), killed("-*/a.gz"));
    assert_eq!(now(&line), ("logs/", 5, 5));
    // At the end it does nothing: the buffer still has it.
    for _ in 0..2 {
        // After another key, or the buffer would only be joined to.
        mac(&mut line, KeyCode::End, NONE);
        assert_eq!(mac(&mut line, c('k'), CTRL), Applied::Unchanged);
        mac(&mut line, KeyCode::End, NONE);
        assert_eq!(mac(&mut line, KeyCode::Delete, SUPER), Applied::Unchanged);
    }
    assert_eq!(mac(&mut line, c('y'), CTRL), Applied::Changed);
    assert_eq!(line.value(), TEXT);

    // A selection is what is killed.
    let mut line = selecting(TEXT, 9, 5);
    assert_eq!(mac(&mut line, c('k'), CTRL), killed("2026"));
    assert_eq!(now(&line), ("logs/-*/a.gz", 5, 5));
    mac(&mut line, KeyCode::End, NONE);
    mac(&mut line, c('y'), CTRL);
    assert_eq!(line.value(), "logs/-*/a.gz2026");

    // The same edit without a copy, and in a terminal.
    let mut line = LineBox::with_cursor(TEXT, 5);
    assert_eq!(mac(&mut line, KeyCode::Delete, SUPER), Applied::Changed);
    let mut line = LineBox::with_cursor(TEXT, 5);
    assert_eq!(line.apply(&key(c('k'), CTRL), TERMINAL), Applied::Changed);
}

#[test]
fn a_word_forward_stops_where_the_system_has_it() {
    for (keymap, stops) in [
        (Keymap::Terminal, [5, 12, 16]),
        (Keymap::Windows, [5, 12, 16]),
        (Keymap::Mac, [4, 9, 16]),
        (Keymap::Linux, [4, 9, 16]),
    ] {
        let (right, delete) = (key(KeyCode::Right, ALT), key(KeyCode::Delete, ALT));
        let mut line = LineBox::with_cursor(TEXT, 0);
        for at in stops {
            line.apply(&right, keymap);
            assert_eq!(line.cursor(), at, "{keymap:?}");
        }
        // A deletion goes as far, and the kills join.
        let mut line = LineBox::with_cursor(TEXT, 0);
        for at in stops {
            assert_eq!(line.apply(&delete, keymap), Applied::Changed);
            let left: String = TEXT.chars().skip(at).collect();
            assert_eq!(line.value(), left, "{keymap:?}");
        }
        assert_eq!(line.apply(&delete, keymap), Applied::Unchanged);
    }
    // They do join, where the library's own request isn't used.
    let mut line = LineBox::with_cursor(TEXT, 0);
    mac(&mut line, KeyCode::Delete, ALT);
    mac(&mut line, KeyCode::Delete, ALT);
    assert_eq!(line.value(), "-*/a.gz");
    mac(&mut line, c('y'), CTRL);
    assert_eq!(now(&line), (TEXT, 9, 9));
}

#[test]
fn a_double_press_selects_what_is_under_it() {
    for (text, at, want) in [
        (TEXT, 0, 0..4),
        (TEXT, 3, 0..4),
        (TEXT, 4, 4..5),
        (TEXT, 8, 5..9),
        (TEXT, 10, 10..11),
        (TEXT, 13, 12..16),
        (TEXT, 16, 12..16),
        (TEXT, 99, 12..16),
        ("a   b", 2, 1..4),
        ("a/", 5, 1..2),
        ("", 0, 0..0),
    ] {
        assert_eq!(word_at(text, at), want, "{text:?} {at}");
    }
}

/// A place where nothing is selected is no end of a selection, however it was
/// come to.
#[test]
fn an_edit_after_a_cursor_that_was_put_selects_nothing() {
    let put = |line: &mut LineBox| {
        line.act(TextAct::Select { anchor: 3, head: 3 });
    };
    let shifted = |line: &mut LineBox| {
        mac(line, KeyCode::Left, SHIFT);
        mac(line, KeyCode::Right, SHIFT);
    };
    let undone = |line: &mut LineBox| {
        mac(line, c('x'), NONE);
        line.act(TextAct::Undo);
    };
    for come in [put, shifted, undone] {
        for (code, want) in [(KeyCode::Backspace, ("lo", 2, 2)), (c('w'), ("logw", 4, 4))] {
            let mut line = LineBox::with_cursor("log", 3);
            come(&mut line);
            mac(&mut line, code, NONE);
            assert_eq!(now(&line), want);
        }
    }
}

/// How Windows, and a terminal on it, says AltGr.
#[test]
fn ctrl_with_alt_types_only_where_it_is_alt_gr() {
    for (keymap, want) in [
        (Keymap::Terminal, "["),
        (Keymap::Windows, "["),
        (Keymap::Mac, ""),
        (Keymap::Linux, ""),
    ] {
        for modifiers in [CTRL_ALT, CTRL_ALT_SHIFT] {
            let mut line = LineBox::default();
            line.apply(&key(c('['), modifiers), keymap);
            assert_eq!(line.value(), want, "{modifiers:?} {keymap:?}");
        }
    }
}

/// Undo and redo, by keys, with what each step holds.
#[test]
fn a_step_is_a_stretch_of_typing_or_one_other_change() {
    let undo = |line: &mut LineBox| line.act(TextAct::Undo);
    let redo = |line: &mut LineBox| line.act(TextAct::Redo);
    let mut line = LineBox::new("ab".to_owned());
    assert_eq!(undo(&mut line), Applied::Unchanged);
    for ch in ['x', 'y'] {
        mac(&mut line, c(ch), NONE);
    }
    // As a platform gives typed text.
    line.act(TextAct::Replace {
        range: 4..4,
        text: "e\u{301}".to_owned(),
    });
    mac(&mut line, KeyCode::Backspace, NONE);
    mac(&mut line, KeyCode::Backspace, NONE);
    mac(&mut line, KeyCode::Left, NONE);
    mac(&mut line, c('z'), NONE);
    mac(&mut line, KeyCode::Home, NONE);
    mac(&mut line, c('h'), NONE);
    mac(&mut line, c('a'), SUPER);
    mac(&mut line, c('w'), NONE);
    mac(&mut line, c('v'), NONE);
    line.replace("a whole one".to_owned());
    let states = [
        ("ab", 2, 2),
        ("abxye\u{301}", 6, 6),
        ("abx", 2, 2),
        ("abzx", 0, 0),
        ("habzx", 0, 5),
        ("wv", 2, 2),
    ];
    for want in states.iter().rev() {
        assert_eq!(undo(&mut line), Applied::Changed);
        assert_eq!(now(&line), *want);
    }
    assert_eq!(undo(&mut line), Applied::Unchanged);
    for want in ["abxye\u{301}", "abx", "abzx", "habzx", "wv", "a whole one"] {
        assert_eq!(redo(&mut line), Applied::Changed);
        assert_eq!(line.value(), want);
    }
    assert_eq!(redo(&mut line), Applied::Unchanged);
    // A new change ends what could be redone, and a stretch after undo is new.
    undo(&mut line);
    mac(&mut line, c('!'), NONE);
    assert_eq!(redo(&mut line), Applied::Unchanged);
    undo(&mut line);
    assert_eq!(line.value(), "wv");
}

#[test]
fn a_box_keeps_a_hundred_steps() {
    let mut line = LineBox::new(String::new());
    for i in 0..150 {
        line.replace(i.to_string());
    }
    let undone = (0..150).take_while(|_| line.act(TextAct::Undo) == Applied::Changed);
    assert_eq!(undone.count(), 100);
    assert_eq!(line.value(), "49");
}

/// Every way to put text in is refused whole at the limit, and changes nothing.
#[test]
fn an_edit_past_the_limit_is_refused_whole() {
    let typed = |line: &mut LineBox, ch| line.apply(&key(c(ch), NONE), TERMINAL);
    let paste = |line: &mut LineBox, text: &str| line.act(TextAct::Paste(text.to_owned()));
    // The last two bytes, which one `é` is.
    let mut line = LineBox::new("k".repeat(MAX_BYTES - 2));
    assert_eq!(paste(&mut line, "abc"), Applied::TooLong);
    assert_eq!(typed(&mut line, 'é'), Applied::Changed);
    assert_eq!(line.value().len(), MAX_BYTES);

    // `C-u` fills the kill buffer with the one character.
    let full = LineBox::new(format!("x{}", "k".repeat(MAX_BYTES - 1)));
    let mut line = full;
    line.act(TextAct::Select { anchor: 1, head: 1 });
    line.apply(&key(c('u'), CTRL), TERMINAL);
    typed(&mut line, 'y');
    line.act(TextAct::Select { anchor: 5, head: 5 });
    let before = line.state();
    let steps = line.past.len();
    let put = |text: &str| TextAct::Replace {
        range: 0..1,
        text: text.to_owned(),
    };
    for refused in [
        typed(&mut line, 'z'),
        paste(&mut line, "z"),
        paste(&mut line, &"z".repeat(1 << 20)),
        line.act(put("zz")),
        line.apply(&key(c('y'), CTRL), TERMINAL),
    ] {
        assert_eq!(refused, Applied::TooLong);
    }
    assert_eq!((line.state(), line.past.len()), (before, steps));
    // In the place of as much there is room, and of a selection.
    assert_eq!(line.act(put("z")), Applied::Changed);
    line.act(TextAct::Select { anchor: 0, head: 9 });
    assert_eq!(paste(&mut line, "123456789"), Applied::Changed);
}

/// The program's own texts can be longer; an edit makes them shorter and never
/// longer, and undo brings all of one back.
#[test]
fn a_longer_text_of_the_programs_can_be_shortened() {
    let long = "k".repeat(2 * MAX_BYTES);
    let mut replaced = LineBox::default();
    replaced.replace(long.clone());
    for mut line in [LineBox::new(long.clone()), replaced] {
        assert_eq!(line.value(), long);
        assert_eq!(line.apply(&key(c('z'), NONE), TERMINAL), Applied::TooLong);
        let backspace = key(KeyCode::Backspace, NONE);
        assert_eq!(line.apply(&backspace, TERMINAL), Applied::Changed);
        assert_eq!(line.value().len(), long.len() - 1);
        line.act(TextAct::Undo);
        assert_eq!(line.value(), long);
    }
}

/// No line end of a paste gets into a box, and what has nothing else leaves the
/// selection.
#[test]
fn a_paste_is_put_on_one_line() {
    let mut line = selecting("12345", 1, 3);
    let paste = |line: &mut LineBox, text: &str| line.act(TextAct::Paste(text.to_owned()));
    for nothing in ["", "\r", "\n\r\n"] {
        assert_eq!(paste(&mut line, nothing), Applied::Unchanged);
        assert_eq!(now(&line), ("12345", 1, 3));
    }
    assert_eq!(paste(&mut line, "\na\r\nb\tc\rd\n"), Applied::Changed);
    assert_eq!(now(&line), ("1ab\tcd45", 6, 6));
    line.act(TextAct::Undo);
    assert_eq!(now(&line), ("12345", 1, 3));
}
