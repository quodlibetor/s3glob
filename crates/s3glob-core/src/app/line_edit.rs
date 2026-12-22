//! The text box every text box of an app is, over `tui-input`, and its line-editing
//! keymap, `EDITS`. ARCHITECTURE.md § TUI § Line editing.
//!
//! `LineBox`'s `Input` is private here, and clippy's `disallowed-methods`
//! bans the `tui-input` calls that change an `Input`, so a box's text changes
//! only through `LineBox::apply` (a key), `LineBox::replace` (a whole new
//! text) and `LineBox::go_to_end`.

use tui_input::{Input, InputRequest};

use super::key::{Key, KeyCode, Modifiers};

/// Every key that is a line edit but the ones that type their character, with
/// the modifiers matched exactly. Emacs's keys, a shell's and each platform's
/// own, in every form a common terminal sends them.
pub(crate) const EDITS: &[(KeyCode, Modifiers, InputRequest)] = &[
    // Characters.
    (KeyCode::Left, NONE, InputRequest::GoToPrevChar),
    (KeyCode::Char('b'), CTRL, InputRequest::GoToPrevChar),
    (KeyCode::Right, NONE, InputRequest::GoToNextChar),
    (KeyCode::Char('f'), CTRL, InputRequest::GoToNextChar),
    (KeyCode::Backspace, NONE, InputRequest::DeletePrevChar),
    (KeyCode::Char('h'), CTRL, InputRequest::DeletePrevChar),
    (KeyCode::Delete, NONE, InputRequest::DeleteNextChar),
    (KeyCode::Char('d'), CTRL, InputRequest::DeleteNextChar),
    // Words. crossterm reports an Esc-prefixed key as Alt, and Meta only
    // under the kitty protocol.
    (KeyCode::Left, CTRL, InputRequest::GoToPrevWord),
    (KeyCode::Left, ALT, InputRequest::GoToPrevWord),
    (KeyCode::Char('b'), ALT, InputRequest::GoToPrevWord),
    (KeyCode::Char('b'), META, InputRequest::GoToPrevWord),
    (KeyCode::Right, CTRL, InputRequest::GoToNextWord),
    (KeyCode::Right, ALT, InputRequest::GoToNextWord),
    (KeyCode::Char('f'), ALT, InputRequest::GoToNextWord),
    (KeyCode::Char('f'), META, InputRequest::GoToNextWord),
    (KeyCode::Char('w'), CTRL, InputRequest::DeletePrevWord),
    (KeyCode::Backspace, ALT, InputRequest::DeletePrevWord),
    (KeyCode::Backspace, META, InputRequest::DeletePrevWord),
    (KeyCode::Backspace, CTRL, InputRequest::DeletePrevWord),
    (KeyCode::Delete, CTRL, InputRequest::DeleteNextWord),
    (KeyCode::Delete, ALT, InputRequest::DeleteNextWord),
    (KeyCode::Char('d'), ALT, InputRequest::DeleteNextWord),
    (KeyCode::Char('d'), META, InputRequest::DeleteNextWord),
    // The line. Super is Cmd, under the kitty protocol. `C-u` deletes to the
    // start, as in readline: terminals that translate Cmd-Backspace send it.
    (KeyCode::Home, NONE, InputRequest::GoToStart),
    (KeyCode::Char('a'), CTRL, InputRequest::GoToStart),
    (KeyCode::Left, SUPER, InputRequest::GoToStart),
    (KeyCode::End, NONE, InputRequest::GoToEnd),
    (KeyCode::Char('e'), CTRL, InputRequest::GoToEnd),
    (KeyCode::Right, SUPER, InputRequest::GoToEnd),
    (KeyCode::Char('u'), CTRL, InputRequest::DeleteFromStart),
    (KeyCode::Backspace, SUPER, InputRequest::DeleteFromStart),
    (KeyCode::Char('k'), CTRL, InputRequest::DeleteTillEnd),
    (KeyCode::Char('y'), CTRL, InputRequest::Yank),
];

/// The modifiers a character is typed with. `CTRL_ALT` is AltGr.
const TYPES: &[Modifiers] = &[NONE, SHIFT, Modifiers::CTRL_ALT];

const NONE: Modifiers = Modifiers::NONE;
const SHIFT: Modifiers = Modifiers::SHIFT;
const CTRL: Modifiers = Modifiers::CTRL;
const ALT: Modifiers = Modifiers::ALT;
const META: Modifiers = Modifiers::META;
const SUPER: Modifiers = Modifiers::SUPER;

/// The edit a key asks for: its row in [`EDITS`], or the character it types.
/// The one decider for which key is which line edit.
pub(crate) fn request(key: &Key) -> Option<InputRequest> {
    let row = EDITS
        .iter()
        .find(|(code, modifiers, _)| *code == key.code && *modifiers == key.modifiers);
    match (row, key.code) {
        (Some(&(_, _, request)), _) => Some(request),
        (None, KeyCode::Char(c)) if TYPES.contains(&key.modifiers) => {
            Some(InputRequest::InsertChar(c))
        }
        (None, _) => None,
    }
}

/// Whether `key` is an edit other than typing its character. An app asks where
/// one press can be both, as Option with a letter is on a Mac.
pub fn is_edit_key(key: &Key) -> bool {
    EDITS
        .iter()
        .any(|(code, modifiers, _)| *code == key.code && *modifiers == key.modifiers)
}

/// What a key did to a box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The text differs from before the key.
    Changed,
    /// The key is bound, and the text is the same: a cursor move, or a
    /// delete with nothing to delete.
    Unchanged,
    /// The key is no line edit.
    Unbound,
}

/// A one-line text box.
#[derive(Debug, Default)]
pub struct LineBox {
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
    pub(crate) fn apply(&mut self, key: &Key) -> Applied {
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

    pub fn value(&self) -> &str {
        self.input.value()
    }

    /// The cursor, in characters from the start.
    pub fn cursor(&self) -> usize {
        self.input.cursor()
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
