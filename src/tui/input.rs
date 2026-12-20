//! Keys to state changes. The one decider for what a key does.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tui_input::backend::crossterm::EventHandler as _;

use super::state::{App, Focus};

/// What the event loop does after a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Continue,
    Quit,
}

/// Apply `key` to `app`.
///
/// Ctrl-C quits from anywhere. `q` quits only while focus is outside the
/// pattern box: in it, `q` is part of a glob. Tab and Shift-Tab move focus.
/// Right at the end of the pattern moves to the Download button and Left
/// on the button moves back, so inside the pattern the arrows still move
/// the cursor.
pub(crate) fn handle_key(app: &mut App, key: KeyEvent) -> Outcome {
    // Some terminals (Windows) also report releases; a key acts once.
    if key.kind != KeyEventKind::Press {
        return Outcome::Continue;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return Outcome::Quit;
    }
    match (app.focus, key.code) {
        (_, KeyCode::Tab | KeyCode::BackTab) => app.focus = app.focus.next(),
        (Focus::Pattern, KeyCode::Right) if at_end(app) => app.focus = Focus::Download,
        (Focus::Pattern, _) => {
            app.pattern.handle_event(&Event::Key(key));
        }
        (Focus::Download, KeyCode::Left) => app.focus = Focus::Pattern,
        (Focus::Download, KeyCode::Char('q')) => return Outcome::Quit,
        // The button is disabled until downloads are wired.
        (Focus::Download, _) => {}
    }
    Outcome::Continue
}

fn at_end(app: &App) -> bool {
    app.pattern.cursor() == app.pattern.value().chars().count()
}
