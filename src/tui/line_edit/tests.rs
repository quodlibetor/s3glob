//! The line-editing keymap's table test, and its product guard.

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::{ADDED, Applied, LineBox, request};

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
    KeyCode::Insert,
    KeyCode::F(1),
    KeyCode::Left,
    KeyCode::Right,
    KeyCode::Up,
    KeyCode::Down,
];

const NONE: KeyModifiers = KeyModifiers::NONE;
const CTRL: KeyModifiers = KeyModifiers::CONTROL;
const ALT: KeyModifiers = KeyModifiers::ALT;
const META: KeyModifiers = KeyModifiers::META;
const SUPER: KeyModifiers = KeyModifiers::SUPER;
const SHIFT: KeyModifiers = KeyModifiers::SHIFT;
const CTRL_ALT: KeyModifiers = KeyModifiers::CONTROL.union(KeyModifiers::ALT);

/// Every modifier set a binding uses or a terminal sends alone; Ctrl+Alt
/// is how Windows reports AltGr, which the library inserts.
const MODIFIERS: &[KeyModifiers] = &[NONE, CTRL, ALT, META, SUPER, SHIFT, CTRL_ALT];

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
    AnyChar(KeyModifiers),
    One(KeyCode, KeyModifiers),
}

impl Keys {
    fn covers(self, code: KeyCode, modifiers: KeyModifiers) -> bool {
        match self {
            Keys::AnyChar(m) => matches!(code, KeyCode::Char(_)) && m == modifiers,
            Keys::One(c, m) => c == code && m == modifiers,
        }
    }

    fn keys(self) -> Vec<(KeyCode, KeyModifiers)> {
        match self {
            Keys::AnyChar(m) => CHARS.iter().map(|&c| (KeyCode::Char(c), m)).collect(),
            Keys::One(c, m) => vec![(c, m)],
        }
    }
}

fn c(ch: char) -> KeyCode {
    KeyCode::Char(ch)
}

/// One row per binding the TUI relies on, from `ADDED` and from the
/// library's own map.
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
        // Characters.
        (One(KeyCode::Left, NONE), Move(6)),
        (One(c('b'), CTRL), Move(6)),
        (One(KeyCode::Right, NONE), Move(8)),
        (One(c('f'), CTRL), Move(8)),
        (One(KeyCode::Backspace, NONE), prev_char),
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
        (One(c('a'), CTRL), Move(0)),
        (One(KeyCode::Left, SUPER), Move(0)),
        (One(KeyCode::End, NONE), Move(16)),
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

fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

/// The whole guard's product: `CHARS` and `SPECIAL` × `MODIFIERS`.
fn product() -> Vec<(KeyCode, KeyModifiers)> {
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
    // row, and one it leaves unbound by none. So a library upgrade that
    // adds, drops or moves a binding fails until a row says what it does.
    let mut bound = 0;
    for &(code, modifiers) in &product {
        let covering = rows
            .iter()
            .filter(|(keys, _)| keys.covers(code, modifiers))
            .count();
        match request(&key(code, modifiers)) {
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
    // Every addition is in the product, so the loop above checked its row.
    for &(code, modifiers, _) in ADDED {
        assert!(
            product.contains(&(code, modifiers)),
            "ADDED's {modifiers:?} {code:?} is outside the guard's key set"
        );
    }

    // The rows: each key does what its row says.
    for (keys, effect) in &rows {
        for (code, modifiers) in keys.keys() {
            let mut line = LineBox::with_cursor(TEXT, CURSOR);
            let applied = line.apply(&key(code, modifiers));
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
    assert_eq!(line.apply(&ctrl('k')), Applied::Changed);
    assert_eq!(line.apply(&ctrl('y')), Applied::Changed);
    assert_eq!(line.value(), TEXT);

    // `replace` keeps the kill buffer: kill, replace, yank.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'));
    line.replace("foo/".to_owned());
    assert_eq!(
        (line.value(), line.cursor()),
        ("foo/", 4),
        "the cursor at the end"
    );
    line.apply(&ctrl('y'));
    assert_eq!(line.value(), "foo/26-*/a.gz");

    // `replace` ends a run of kills: a kill after it starts the buffer
    // afresh rather than joining the kill before it.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'));
    line.replace("x/y".to_owned());
    line.apply(&ctrl('w'));
    line.apply(&ctrl('y'));
    assert_eq!(line.value(), "x/y");

    // Known library behaviour: C-k at the end, after a request that is not
    // a kill (here End), kills the empty text, leaves the text alone
    // (`Unchanged`, though the library reports a change), and empties the
    // buffer.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'));
    line.apply(&key(KeyCode::End, NONE));
    assert_eq!(line.apply(&ctrl('k')), Applied::Unchanged);
    assert_eq!(
        line.apply(&ctrl('y')),
        Applied::Unchanged,
        "the buffer is empty"
    );

    // Known library behaviour: C-u joins onto a kill before it (prepended),
    // so C-k then C-u yanks back the whole text...
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('k'));
    line.apply(&ctrl('u'));
    line.apply(&ctrl('y'));
    assert_eq!(line.value(), TEXT, "{}", line.value());

    // ...but does not count as a kill itself, so C-u then C-k keeps only
    // the second.
    let mut line = LineBox::with_cursor(TEXT, CURSOR);
    line.apply(&ctrl('u'));
    line.apply(&ctrl('k'));
    line.apply(&ctrl('y'));
    assert_eq!(line.value(), "26-*/a.gz", "{}", line.value());
}
