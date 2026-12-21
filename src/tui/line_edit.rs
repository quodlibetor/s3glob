//! The text box every TUI text box is, and its line-editing keymap:
//! `tui-input`'s own key map plus `ADDED`, a small table of the keys it
//! misses. ARCHITECTURE.md § TUI § Line editing.
//!
//! `LineBox`'s `Input` is private here, and clippy's `disallowed-methods`
//! bans the `tui-input` calls that change an `Input` or map a key, so a
//! box's text changes only through `LineBox::apply` (a key),
//! `LineBox::replace` (a whole new text) and `LineBox::go_to_end`.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use tui_input::{Input, InputRequest};

/// The keys `tui-input`'s map misses, and two it gets wrong for a shell
/// user (`C-u`, Meta-`d`). Consulted before the library's map, with the
/// modifiers matched exactly.
pub(crate) const ADDED: &[(KeyCode, KeyModifiers, InputRequest)] = &[
    (
        KeyCode::Char('d'),
        KeyModifiers::CONTROL,
        InputRequest::DeleteNextChar,
    ),
    // crossterm reports an Esc-prefixed key as ALT; the library binds
    // these on META only, which crossterm reports only under the kitty
    // protocol.
    (
        KeyCode::Char('b'),
        KeyModifiers::ALT,
        InputRequest::GoToPrevWord,
    ),
    (
        KeyCode::Char('f'),
        KeyModifiers::ALT,
        InputRequest::GoToNextWord,
    ),
    (
        KeyCode::Char('d'),
        KeyModifiers::ALT,
        InputRequest::DeleteNextWord,
    ),
    // The library deletes the previous word here, the opposite of emacs.
    (
        KeyCode::Char('d'),
        KeyModifiers::META,
        InputRequest::DeleteNextWord,
    ),
    // macOS Option-arrows from terminals that send xterm modifiers.
    (KeyCode::Left, KeyModifiers::ALT, InputRequest::GoToPrevWord),
    (
        KeyCode::Right,
        KeyModifiers::ALT,
        InputRequest::GoToNextWord,
    ),
    (
        KeyCode::Backspace,
        KeyModifiers::CONTROL,
        InputRequest::DeletePrevWord,
    ),
    (
        KeyCode::Delete,
        KeyModifiers::ALT,
        InputRequest::DeleteNextWord,
    ),
    // Cmd under the kitty protocol.
    (KeyCode::Left, KeyModifiers::SUPER, InputRequest::GoToStart),
    (KeyCode::Right, KeyModifiers::SUPER, InputRequest::GoToEnd),
    (
        KeyCode::Backspace,
        KeyModifiers::SUPER,
        InputRequest::DeleteFromStart,
    ),
    // The library deletes the whole line; readline, and macOS's
    // Cmd-Backspace (which terminals that translate it send as `C-u`),
    // delete to the start.
    (
        KeyCode::Char('u'),
        KeyModifiers::CONTROL,
        InputRequest::DeleteFromStart,
    ),
];

/// The edit a key asks for: a key in `ADDED`, else `tui-input`'s own map.
/// The one decider for which key is which line edit.
pub(crate) fn request(key: &KeyEvent) -> Option<InputRequest> {
    if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
        return None;
    }
    let added = ADDED
        .iter()
        .find(|(code, modifiers, _)| *code == key.code && *modifiers == key.modifiers);
    if let Some(&(_, _, request)) = added {
        return Some(request);
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the one use of the library's key map, after ADDED"
    )]
    let library = tui_input::backend::crossterm::to_input_request(&Event::Key(*key));
    library
}

/// What a key did to a box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The text differs from before the key.
    Changed,
    /// The key is bound, and the text is the same: a cursor move, or a
    /// delete with nothing to delete.
    Unchanged,
    /// Neither `ADDED` nor the library maps the key.
    Unbound,
}

/// A one-line text box.
#[derive(Debug, Default)]
pub(crate) struct LineBox {
    input: Input,
}

impl LineBox {
    /// A box holding `text` with the cursor at `cursor`, for tests.
    #[cfg(test)]
    pub(crate) fn with_cursor(text: &str, cursor: usize) -> Self {
        #[expect(
            clippy::disallowed_methods,
            reason = "line_edit builds the Input a test box starts from"
        )]
        let input = Input::new(text.to_owned()).with_cursor(cursor);
        LineBox { input }
    }

    /// Apply `key` as a line edit. `Changed` is decided by comparing the
    /// text, not by `StateChanged::value`, which `DeleteTillEnd` reports as
    /// true with the cursor already at the end.
    pub(crate) fn apply(&mut self, key: &KeyEvent) -> Applied {
        let Some(request) = request(key) else {
            return Applied::Unbound;
        };
        let before = self.input.value().to_owned();
        self.handle(request);
        if self.input.value() == before {
            Applied::Unchanged
        } else {
            Applied::Changed
        }
    }

    /// Replace the whole text, cursor at the end. The kill buffer is kept
    /// (`Input::new` would empty it), and a run of kills ends, so the next
    /// kill does not join text that no longer sits beside it.
    pub(crate) fn replace(&mut self, text: String) {
        let input = std::mem::take(&mut self.input);
        #[expect(
            clippy::disallowed_methods,
            reason = "replace is the one writer of a whole new text"
        )]
        let replaced = input.with_value(text);
        self.input = replaced;
        // `GoToEnd` resets the library's "last request was a cut" mark,
        // whatever it returns.
        self.handle(InputRequest::GoToEnd);
    }

    /// Move the cursor to the end; the text is unchanged.
    pub(crate) fn go_to_end(&mut self) {
        self.handle(InputRequest::GoToEnd);
    }

    pub(crate) fn value(&self) -> &str {
        self.input.value()
    }

    /// The cursor, in characters from the start.
    pub(crate) fn cursor(&self) -> usize {
        self.input.cursor()
    }

    /// The cursor's display column.
    pub(crate) fn visual_cursor(&self) -> usize {
        self.input.visual_cursor()
    }

    /// The first display column shown in a box `width` columns wide.
    pub(crate) fn visual_scroll(&self, width: usize) -> usize {
        self.input.visual_scroll(width)
    }

    fn handle(&mut self, request: InputRequest) {
        #[expect(
            clippy::disallowed_methods,
            reason = "LineBox is the one caller of Input::handle"
        )]
        let _changed = self.input.handle(request);
    }
}

#[cfg(test)]
mod tests;
