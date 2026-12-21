//! Keys to state changes. The one decider for what a key does, and the
//! only writer of focus.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tui_input::Input;
use tui_input::backend::crossterm::EventHandler as _;

use super::scroll::Move;
use super::state::Focus;

/// A pane with a selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Pane {
    Results,
    History,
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
    Quit,
}

/// Apply `key` to the focus and the pattern (ARCHITECTURE.md § TUI § Focus
/// and keys has the table).
///
/// Ctrl-C quits from anywhere. `q` quits only while focus is outside the
/// pattern box: in it, `q` is part of a glob. Tab and Shift-Tab cycle
/// focus. Arrows cross controls only where they have no other use. A key
/// that changes the text is `Edited`; one that only moves the cursor is
/// `Nothing`.
pub(crate) fn handle_key(focus: &mut Focus, pattern: &mut Input, key: KeyEvent) -> KeyOutcome {
    // Some terminals (Windows) also report releases; a key acts once.
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Nothing;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return KeyOutcome::Quit;
    }
    match (*focus, key.code) {
        (_, KeyCode::Tab) => *focus = focus.next(),
        (_, KeyCode::BackTab) => *focus = focus.prev(),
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
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(Pane::Results, step);
            }
            match code {
                KeyCode::Right => *focus = Focus::History,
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
fn type_into_pattern(focus: &mut Focus, pattern: &mut Input, key: KeyEvent) -> KeyOutcome {
    let printable =
        matches!(key.code, KeyCode::Char(_)) && (key.modifiers - KeyModifiers::SHIFT).is_empty();
    if !printable {
        return KeyOutcome::Nothing;
    }
    *focus = Focus::Pattern;
    // The cursor goes to the end first, so the key extends the glob.
    pattern.handle(tui_input::InputRequest::GoToEnd);
    edit(pattern, key)
}

fn edit(pattern: &mut Input, key: KeyEvent) -> KeyOutcome {
    let changed = pattern.handle_event(&Event::Key(key));
    if changed.is_some_and(|c| c.value) {
        KeyOutcome::Edited
    } else {
        KeyOutcome::Nothing
    }
}

fn at_end(pattern: &Input) -> bool {
    pattern.cursor() == pattern.value().chars().count()
}
