//! Keys to state changes. The one decider for what a key does, and the
//! only writer of focus.

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use super::line_edit::{Applied, LineBox};
use super::scroll::Move;
use super::state::Focus;

/// A pane with a selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Pane {
    Results,
    History,
}

/// What a picked match does once it is in the pattern box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Then {
    /// Tab: issue it at once; focus stays in the results.
    Run,
    /// Enter: focus moves to the pattern box to edit it; nothing runs.
    Edit,
}

/// What a key asks of the query state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyOutcome {
    /// Nothing for the queries: a focus move, a cursor move, an ignored key.
    Nothing,
    /// The pattern's text changed.
    Edited,
    /// Enter in the pattern box: issue the pattern now.
    RunNow,
    /// Move a pane's selection.
    Move(Pane, Move),
    /// Enter in the history: put the selected glob in the pattern box.
    Recall,
    /// `r` in the history: issue the selected glob now.
    Rerun,
    /// Tab or Enter in the results: put the selected match in the pattern
    /// box.
    Pick(Then),
    Quit,
}

/// Where the results' selection is, for Up's row: on the first row (or
/// there are no rows), Up leaves the results for the pattern box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResultsAt {
    FirstRow,
    Below,
}

/// Apply `key` to the focus and the pattern (ARCHITECTURE.md § TUI § Focus
/// and keys has the table).
///
/// Ctrl-C quits from anywhere. `q` quits only while focus is outside the
/// pattern box: in it, `q` is part of a glob. Shift-Tab moves to the
/// previous control everywhere; Tab to the next, except in the results,
/// where it picks. Arrows cross controls only where they have no other
/// use. A key that changes the text is `Edited`; one that only moves the
/// cursor is `Nothing`.
pub(crate) fn handle_key(
    focus: &mut Focus,
    pattern: &mut LineBox,
    results_at: ResultsAt,
    key: KeyEvent,
) -> KeyOutcome {
    // Some terminals (Windows) also report releases; a key acts once.
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Nothing;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return KeyOutcome::Quit;
    }
    match (*focus, key.code) {
        (Focus::Results, KeyCode::Tab) => return KeyOutcome::Pick(Then::Run),
        (_, KeyCode::Tab) => *focus = focus.next(),
        (_, KeyCode::BackTab) => *focus = focus.prev(),
        // The crossing keys match any modifiers: no line edit binds Down,
        // and a modified Right at the end has nothing left to move over.
        (Focus::Pattern, KeyCode::Down) => {
            *focus = Focus::Results;
            return KeyOutcome::Move(Pane::Results, Move::Home);
        }
        (Focus::Pattern, KeyCode::Right) if at_end(pattern) => *focus = Focus::Download,
        (Focus::Pattern, KeyCode::Enter) => return KeyOutcome::RunNow,
        (Focus::Pattern, _) => return edit(pattern, key),
        (Focus::Download, KeyCode::Left) => *focus = Focus::Pattern,
        (Focus::Download | Focus::Results | Focus::History, KeyCode::Char('q')) => {
            return KeyOutcome::Quit;
        }
        // The button is disabled until downloads are wired.
        (Focus::Download, _) => {}
        (Focus::Results, code) => {
            let up = matches!(code, KeyCode::Up | KeyCode::Char('k'));
            if up && results_at == ResultsAt::FirstRow {
                // The pattern box keeps its cursor: leaving it changed nothing.
                *focus = Focus::Pattern;
                return KeyOutcome::Nothing;
            }
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(Pane::Results, step);
            }
            match code {
                KeyCode::Right => *focus = Focus::History,
                // Focus moves even with nothing to pick.
                KeyCode::Enter => {
                    *focus = Focus::Pattern;
                    return KeyOutcome::Pick(Then::Edit);
                }
                _ => return type_into_pattern(focus, pattern, key),
            }
        }
        (Focus::History, code) => {
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(Pane::History, step);
            }
            match code {
                KeyCode::Left => *focus = Focus::Results,
                // Focus moves even with no entry to recall.
                KeyCode::Enter => {
                    *focus = Focus::Pattern;
                    return KeyOutcome::Recall;
                }
                KeyCode::Char('r') => return KeyOutcome::Rerun,
                _ => return type_into_pattern(focus, pattern, key),
            }
        }
    }
    KeyOutcome::Nothing
}

/// The move a key makes in a pane with a selection.
fn selection_move(code: KeyCode) -> Option<Move> {
    match code {
        KeyCode::Up | KeyCode::Char('k') => Some(Move::Up),
        KeyCode::Down | KeyCode::Char('j') => Some(Move::Down),
        KeyCode::PageUp => Some(Move::PageUp),
        KeyCode::PageDown => Some(Move::PageDown),
        KeyCode::Home => Some(Move::Home),
        KeyCode::End => Some(Move::End),
        _ => None,
    }
}

/// A printable character with no command in a pane moves focus to the
/// pattern box and is typed there, so typing starts a new ls. Any other
/// key does nothing.
fn type_into_pattern(focus: &mut Focus, pattern: &mut LineBox, key: KeyEvent) -> KeyOutcome {
    let printable =
        matches!(key.code, KeyCode::Char(_)) && (key.modifiers - KeyModifiers::SHIFT).is_empty();
    if !printable {
        return KeyOutcome::Nothing;
    }
    *focus = Focus::Pattern;
    // The cursor goes to the end first, so the key extends the glob.
    pattern.go_to_end();
    edit(pattern, key)
}

fn edit(pattern: &mut LineBox, key: KeyEvent) -> KeyOutcome {
    match pattern.apply(&key) {
        Applied::Changed => KeyOutcome::Edited,
        Applied::Unchanged | Applied::Unbound => KeyOutcome::Nothing,
    }
}

fn at_end(pattern: &LineBox) -> bool {
    pattern.cursor() == pattern.value().chars().count()
}

/// Declares `KeyClass` and `KEY_CLASSES` from one list, so the list holds
/// every variant by construction.
macro_rules! key_classes {
    ($($(#[$meta:meta])* $class:ident),* $(,)?) => {
        /// A class of key, one per row of ARCHITECTURE.md § TUI § Focus
        /// and keys. The key hints name keys by class, so a test can check
        /// that each hinted key does something where it is hinted.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "some classes only exist for the key table's test")
        )]
        pub(crate) enum KeyClass {
            $($(#[$meta])* $class),*
        }

        #[cfg(test)]
        pub(crate) const KEY_CLASSES: &[KeyClass] = &[$(KeyClass::$class),*];
    };
}

key_classes!(
    Release,
    CtrlC,
    Tab,
    BackTab,
    Right,
    /// Right in the pattern box with the cursor before the end.
    RightNotAtEnd,
    CtrlRight,
    Left,
    Enter,
    Q,
    R,
    J,
    K,
    Up,
    Down,
    CtrlDown,
    PageUp,
    PageDown,
    Home,
    End,
    Char,
    ShiftChar,
    CtrlChar,
    AltChar,
    Backspace,
    Unused,
);

#[cfg(test)]
impl KeyClass {
    /// A representative key of the class.
    pub(crate) fn example(self) -> KeyEvent {
        use ratatui::crossterm::event::KeyEventState;
        let plain = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let ctrl = |code| KeyEvent::new(code, KeyModifiers::CONTROL);
        match self {
            KeyClass::Release => KeyEvent {
                code: KeyCode::Char('x'),
                modifiers: KeyModifiers::NONE,
                kind: KeyEventKind::Release,
                state: KeyEventState::NONE,
            },
            KeyClass::CtrlC => ctrl(KeyCode::Char('c')),
            KeyClass::ShiftChar => KeyEvent::new(KeyCode::Char('X'), KeyModifiers::SHIFT),
            KeyClass::CtrlChar => ctrl(KeyCode::Char('x')),
            KeyClass::AltChar => KeyEvent::new(KeyCode::Char('x'), KeyModifiers::ALT),
            KeyClass::CtrlRight => ctrl(KeyCode::Right),
            KeyClass::CtrlDown => ctrl(KeyCode::Down),
            KeyClass::Tab => plain(KeyCode::Tab),
            KeyClass::BackTab => plain(KeyCode::BackTab),
            KeyClass::Right | KeyClass::RightNotAtEnd => plain(KeyCode::Right),
            KeyClass::Left => plain(KeyCode::Left),
            KeyClass::Enter => plain(KeyCode::Enter),
            KeyClass::Q => plain(KeyCode::Char('q')),
            KeyClass::R => plain(KeyCode::Char('r')),
            KeyClass::J => plain(KeyCode::Char('j')),
            KeyClass::K => plain(KeyCode::Char('k')),
            KeyClass::Up => plain(KeyCode::Up),
            KeyClass::Down => plain(KeyCode::Down),
            KeyClass::PageUp => plain(KeyCode::PageUp),
            KeyClass::PageDown => plain(KeyCode::PageDown),
            KeyClass::Home => plain(KeyCode::Home),
            KeyClass::End => plain(KeyCode::End),
            KeyClass::Char => plain(KeyCode::Char('x')),
            KeyClass::Backspace => plain(KeyCode::Backspace),
            KeyClass::Unused => plain(KeyCode::F(5)),
        }
    }
}

/// The key hints for a focus: the classes each names, and its words.
/// `key_table_is_exhaustive` checks that every named class does something
/// in that focus.
pub(crate) fn hints(focus: Focus) -> &'static [(&'static [KeyClass], &'static str)] {
    use KeyClass as K;
    const MOVES: &[KeyClass] = &[
        K::Up,
        K::Down,
        K::J,
        K::K,
        K::PageUp,
        K::PageDown,
        K::Home,
        K::End,
    ];
    match focus {
        Focus::Pattern => &[
            (&[K::Char], "type a glob"),
            (&[K::Enter], "Enter: list now"),
            (&[K::Down], "↓: matches"),
            (&[K::Tab, K::Right], "Tab or → at the end: Download"),
            (&[K::CtrlC], "Ctrl-C quit"),
        ],
        Focus::Download => &[
            (&[K::Left], "←: pattern"),
            (&[K::Tab], "Tab: results"),
            (&[K::Q], "q quit"),
            (&[K::CtrlC], "Ctrl-C quit"),
        ],
        Focus::Results => &[
            (MOVES, "↑↓ j k PgUp PgDn Home End: move"),
            (&[K::Tab], "Tab: use and run"),
            (&[K::Enter], "Enter: use and edit"),
            (&[K::Right], "→: history"),
            (&[K::Char], "type: new glob"),
            (&[K::Q], "q quit"),
        ],
        Focus::History => &[
            (MOVES, "↑↓ j k PgUp PgDn Home End: move"),
            (&[K::Enter], "Enter: recall"),
            (&[K::R], "r: run again"),
            (&[K::Left], "←: results"),
            (&[K::Q], "q quit"),
        ],
    }
}
