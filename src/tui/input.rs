//! Keys to state changes. The one decider for what a key does.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tui_input::Input;
use tui_input::backend::crossterm::EventHandler as _;

use super::state::Focus;

/// What a key asks of the query state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyOutcome {
    /// Nothing for the queries: a focus move, a cursor move, an ignored key.
    Nothing,
    /// The pattern's text changed.
    Edited,
    /// Enter in the pattern box: issue the pattern now.
    RunNow,
    Quit,
}

/// Apply `key` to the focus and the pattern.
///
/// Ctrl-C quits from anywhere. `q` quits only while focus is outside the
/// pattern box: in it, `q` is part of a glob. Tab and Shift-Tab move focus.
/// Right at the end of the pattern moves to the Download button and Left
/// on the button moves back, so inside the pattern the arrows still move
/// the cursor. A key that changes the text is `Edited`; one that only moves
/// the cursor is `Nothing`.
pub(crate) fn handle_key(focus: &mut Focus, pattern: &mut Input, key: KeyEvent) -> KeyOutcome {
    // Some terminals (Windows) also report releases; a key acts once.
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Nothing;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return KeyOutcome::Quit;
    }
    match (*focus, key.code) {
        (_, KeyCode::Tab | KeyCode::BackTab) => *focus = focus.next(),
        (Focus::Pattern, KeyCode::Right) if at_end(pattern) => *focus = Focus::Download,
        (Focus::Pattern, KeyCode::Enter) => return KeyOutcome::RunNow,
        (Focus::Pattern, _) => {
            let changed = pattern.handle_event(&Event::Key(key));
            if changed.is_some_and(|c| c.value) {
                return KeyOutcome::Edited;
            }
        }
        (Focus::Download, KeyCode::Left) => *focus = Focus::Pattern,
        (Focus::Download, KeyCode::Char('q')) => return KeyOutcome::Quit,
        // The button is disabled until downloads are wired.
        (Focus::Download, _) => {}
    }
    KeyOutcome::Nothing
}

fn at_end(pattern: &Input) -> bool {
    pattern.cursor() == pattern.value().chars().count()
}
