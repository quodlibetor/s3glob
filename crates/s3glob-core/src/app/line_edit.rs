//! The text box every text box of an app is, over `tui-input`, and its line-editing
//! keymap, `EDITS`. ARCHITECTURE.md § TUI § Line editing, and § The shared app
//! core § What the GUI adds, for the systems' own keys, selection and undo.
//!
//! `LineBox`'s `Input` is private here, and clippy's `disallowed-methods`
//! bans the `tui-input` calls that change an `Input`, so a box's text changes
//! only through `LineBox::apply` (a key), `LineBox::act` (what an app's own box
//! did, and a paste), `LineBox::replace` (a whole new text) and
//! `LineBox::go_to_end`.

use std::collections::VecDeque;
use std::ops::Range;

use tui_input::{Input, InputRequest};
use unicode_segmentation::UnicodeSegmentation as _;

use super::key::{Key, KeyCode, Modifiers};

/// Whose keys edit a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keymap {
    /// What terminals send for every system's keys. It has none that selects
    /// or undoes.
    Terminal,
    Mac,
    Windows,
    Linux,
}

impl Keymap {
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Keymap; 4] = [
        Keymap::Terminal,
        Keymap::Mac,
        Keymap::Windows,
        Keymap::Linux,
    ];
}

/// What a key does to a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Edit {
    Move(To),
    /// Move the end of the selection that the cursor is at. No row has it: it
    /// is Shift with a row that moves.
    Select(To),
    /// The text to there goes to the kill buffer, but for one character.
    Delete(To),
    /// Delete to the end, for the kill buffer and the clipboard.
    Kill,
    /// Put the kill buffer in.
    Yank,
    SelectAll,
    Undo,
    Redo,
    Insert(char),
}

/// Where a move, a selection or a deletion goes from the cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum To {
    PrevChar,
    NextChar,
    PrevWord,
    /// The next word's start or the word's end, as the system has it.
    NextWord,
    Start,
    End,
}

/// The keymaps that have a row.
const ALL: &[Keymap] = &[
    Keymap::Terminal,
    Keymap::Mac,
    Keymap::Windows,
    Keymap::Linux,
];
const TERMINAL: &[Keymap] = &[Keymap::Terminal];
const MAC: &[Keymap] = &[Keymap::Mac];
const WINDOWS: &[Keymap] = &[Keymap::Windows];
const LINUX: &[Keymap] = &[Keymap::Linux];
/// Those of a window.
const WINDOWED: &[Keymap] = &[Keymap::Mac, Keymap::Windows, Keymap::Linux];
const PC: &[Keymap] = &[Keymap::Windows, Keymap::Linux];
/// Super is Cmd, which a terminal sends under the kitty protocol.
const CMD: &[Keymap] = &[Keymap::Terminal, Keymap::Mac];
const NOT_MAC: &[Keymap] = &[Keymap::Terminal, Keymap::Windows, Keymap::Linux];
const NOT_WINDOWS: &[Keymap] = &[Keymap::Terminal, Keymap::Mac, Keymap::Linux];

/// Every key that is a line edit but the ones that type their character, with
/// the modifiers matched exactly: emacs's keys, a shell's, and each system's
/// own. The terminal's are in every form a common one sends them.
pub(crate) const EDITS: &[(KeyCode, Modifiers, Edit, &[Keymap])] = &[
    // Characters.
    (KeyCode::Left, NONE, Edit::Move(To::PrevChar), ALL),
    (KeyCode::Char('b'), CTRL, Edit::Move(To::PrevChar), ALL),
    (KeyCode::Right, NONE, Edit::Move(To::NextChar), ALL),
    (KeyCode::Char('f'), CTRL, Edit::Move(To::NextChar), ALL),
    (KeyCode::Backspace, NONE, Edit::Delete(To::PrevChar), ALL),
    (KeyCode::Backspace, SHIFT, Edit::Delete(To::PrevChar), ALL),
    (KeyCode::Backspace, CTRL, Edit::Delete(To::PrevChar), MAC),
    (KeyCode::Char('h'), CTRL, Edit::Delete(To::PrevChar), ALL),
    (KeyCode::Delete, NONE, Edit::Delete(To::NextChar), ALL),
    // Elsewhere it cuts.
    (KeyCode::Delete, SHIFT, Edit::Delete(To::NextChar), MAC),
    (KeyCode::Char('d'), CTRL, Edit::Delete(To::NextChar), ALL),
    // Words. crossterm reports an Esc-prefixed key as Alt, and Meta only
    // under the kitty protocol.
    (KeyCode::Left, CTRL, Edit::Move(To::PrevWord), NOT_MAC),
    (KeyCode::Left, ALT, Edit::Move(To::PrevWord), ALL),
    (KeyCode::Char('b'), ALT, Edit::Move(To::PrevWord), ALL),
    (KeyCode::Char('b'), META, Edit::Move(To::PrevWord), TERMINAL),
    (KeyCode::Char('b'), CTRL_ALT, Edit::Move(To::PrevWord), MAC),
    (KeyCode::Right, CTRL, Edit::Move(To::NextWord), NOT_MAC),
    (KeyCode::Right, ALT, Edit::Move(To::NextWord), ALL),
    (KeyCode::Char('f'), ALT, Edit::Move(To::NextWord), ALL),
    (KeyCode::Char('f'), META, Edit::Move(To::NextWord), TERMINAL),
    (KeyCode::Char('f'), CTRL_ALT, Edit::Move(To::NextWord), MAC),
    (KeyCode::Char('w'), CTRL, Edit::Delete(To::PrevWord), ALL),
    (KeyCode::Backspace, ALT, Edit::Delete(To::PrevWord), ALL),
    (
        KeyCode::Backspace,
        META,
        Edit::Delete(To::PrevWord),
        TERMINAL,
    ),
    (
        KeyCode::Backspace,
        CTRL,
        Edit::Delete(To::PrevWord),
        NOT_MAC,
    ),
    (
        KeyCode::Backspace,
        CTRL_ALT,
        Edit::Delete(To::PrevWord),
        MAC,
    ),
    (KeyCode::Delete, CTRL, Edit::Delete(To::NextWord), ALL),
    (KeyCode::Delete, ALT, Edit::Delete(To::NextWord), ALL),
    (KeyCode::Char('d'), ALT, Edit::Delete(To::NextWord), ALL),
    (
        KeyCode::Char('d'),
        META,
        Edit::Delete(To::NextWord),
        TERMINAL,
    ),
    // The line. `C-u` deletes to the start, as in readline: terminals that
    // translate Cmd-Backspace send it.
    (KeyCode::Home, NONE, Edit::Move(To::Start), ALL),
    (KeyCode::Home, CTRL, Edit::Move(To::Start), NOT_MAC),
    (KeyCode::Char('a'), CTRL, Edit::Move(To::Start), NOT_WINDOWS),
    (KeyCode::Left, SUPER, Edit::Move(To::Start), CMD),
    (KeyCode::Left, CTRL, Edit::Move(To::Start), MAC),
    (KeyCode::End, NONE, Edit::Move(To::End), ALL),
    (KeyCode::End, CTRL, Edit::Move(To::End), NOT_MAC),
    (KeyCode::Char('e'), CTRL, Edit::Move(To::End), ALL),
    (KeyCode::Right, SUPER, Edit::Move(To::End), CMD),
    (KeyCode::Right, CTRL, Edit::Move(To::End), MAC),
    // A line has nothing above or below it, so they go to its ends. Alone some
    // leave the box: `input`'s rows come first.
    (KeyCode::Up, NONE, Edit::Move(To::Start), WINDOWED),
    (KeyCode::Char('p'), CTRL, Edit::Move(To::Start), WINDOWED),
    (KeyCode::Up, CTRL, Edit::Move(To::Start), PC),
    (KeyCode::Up, SUPER, Edit::Move(To::Start), MAC),
    (KeyCode::Up, ALT, Edit::Move(To::Start), MAC),
    (KeyCode::Down, NONE, Edit::Move(To::End), WINDOWED),
    (KeyCode::Char('n'), CTRL, Edit::Move(To::End), WINDOWED),
    (KeyCode::Down, CTRL, Edit::Move(To::End), PC),
    (KeyCode::Down, SUPER, Edit::Move(To::End), MAC),
    (KeyCode::Down, ALT, Edit::Move(To::End), MAC),
    (KeyCode::Char('u'), CTRL, Edit::Delete(To::Start), ALL),
    (KeyCode::Backspace, SUPER, Edit::Delete(To::Start), CMD),
    (
        KeyCode::Backspace,
        CTRL_SHIFT,
        Edit::Delete(To::Start),
        LINUX,
    ),
    (KeyCode::Delete, SUPER, Edit::Delete(To::End), MAC),
    // A terminal has no clipboard for it.
    (KeyCode::Char('k'), CTRL, Edit::Delete(To::End), TERMINAL),
    (KeyCode::Char('k'), CTRL, Edit::Kill, WINDOWED),
    (KeyCode::Char('y'), CTRL, Edit::Yank, NOT_WINDOWS),
    // All of it, and back.
    (KeyCode::Char('a'), CTRL, Edit::SelectAll, WINDOWS),
    (KeyCode::Char('a'), SUPER, Edit::SelectAll, MAC),
    (KeyCode::Char('/'), CTRL, Edit::SelectAll, LINUX),
    (KeyCode::Char('z'), CTRL, Edit::Undo, PC),
    (KeyCode::Char('z'), SUPER, Edit::Undo, MAC),
    (KeyCode::Char('Z'), CTRL_SHIFT, Edit::Redo, PC),
    (KeyCode::Char('y'), CTRL, Edit::Redo, WINDOWS),
    (KeyCode::Char('Z'), SUPER_SHIFT, Edit::Redo, MAC),
];

const NONE: Modifiers = Modifiers::NONE;
const SHIFT: Modifiers = Modifiers::SHIFT;
const CTRL: Modifiers = Modifiers::CTRL;
const ALT: Modifiers = Modifiers::ALT;
const META: Modifiers = Modifiers::META;
const SUPER: Modifiers = Modifiers::SUPER;
const CTRL_ALT: Modifiers = Modifiers::CTRL_ALT;
const CTRL_SHIFT: Modifiers = Modifiers {
    shift: true,
    ..Modifiers::CTRL
};
const SUPER_SHIFT: Modifiers = Modifiers {
    shift: true,
    ..Modifiers::SUPER
};

/// AltGr, as Windows says it, with Shift: a layout's fourth character.
const CTRL_ALT_SHIFT: Modifiers = Modifiers {
    shift: true,
    ..Modifiers::CTRL_ALT
};

/// The modifiers a character is typed with. `CTRL_ALT` is AltGr.
const TYPES: &[Modifiers] = &[NONE, SHIFT, CTRL_ALT, CTRL_ALT_SHIFT];

/// The edit a key asks for: its row in [`EDITS`], a selection to where the row
/// without Shift goes, or the character it types. The one decider for which key
/// is which line edit.
pub(crate) fn request(key: &Key, keymap: Keymap) -> Option<Edit> {
    if let Some(edit) = row(key, keymap) {
        return Some(edit);
    }
    if let Some(Edit::Move(to)) = without_shift(key, keymap).and_then(|key| row(&key, keymap)) {
        return Some(Edit::Select(to));
    }
    match key.code {
        // AltGr is a modifier of its own there, so these are Ctrl and Alt.
        KeyCode::Char(_)
            if matches!(key.modifiers, CTRL_ALT | CTRL_ALT_SHIFT)
                && matches!(keymap, Keymap::Mac | Keymap::Linux) =>
        {
            None
        }
        KeyCode::Char(c) if TYPES.contains(&key.modifiers) => Some(Edit::Insert(c)),
        _ => None,
    }
}

fn row(key: &Key, keymap: Keymap) -> Option<Edit> {
    EDITS
        .iter()
        .find(|(code, modifiers, _, keymaps)| {
            *code == key.code && *modifiers == key.modifiers && keymaps.contains(&keymap)
        })
        .map(|(_, _, edit, _)| *edit)
}

/// `key` as it is without the Shift that selects, which a terminal has not.
fn without_shift(key: &Key, keymap: Keymap) -> Option<Key> {
    if keymap == Keymap::Terminal || !key.modifiers.shift {
        return None;
    }
    let code = match key.code {
        KeyCode::Char(c) => KeyCode::Char(c.to_ascii_lowercase()),
        code => code,
    };
    let modifiers = Modifiers {
        shift: false,
        ..key.modifiers
    };
    Some(Key::new(code, modifiers))
}

/// Whether `key` selects all of a text. An app asks where the text is no box's.
pub fn selects_all(key: &Key, keymap: Keymap) -> bool {
    row(key, keymap) == Some(Edit::SelectAll)
}

/// Whether `key` is an edit other than typing its character. An app asks where
/// one press can be both, as Option with a letter is on a Mac.
pub fn is_edit_key(key: &Key, keymap: Keymap) -> bool {
    match request(key, keymap) {
        Some(Edit::Insert(_)) | None => false,
        Some(
            Edit::Move(_)
            | Edit::Select(_)
            | Edit::Delete(_)
            | Edit::Kill
            | Edit::Yank
            | Edit::SelectAll
            | Edit::Undo
            | Edit::Redo,
        ) => true,
    }
}

/// How long an edit can make a text, in bytes of UTF-8: ARCHITECTURE.md § The
/// shared app core § A paste, and how long a text is.
pub const MAX_BYTES: usize = 4096;

/// What an app's own text box did to a text. Positions count characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextAct {
    /// Put a pasted text in the selection's place, without its line ends: a box
    /// is one line. With nothing left of it, do nothing.
    Paste(String),
    /// Put `text` in the place of `range`.
    Replace {
        range: Range<usize>,
        text: String,
    },
    /// The selection, with the cursor at `head`; the cursor alone when they
    /// are equal.
    Select {
        anchor: usize,
        head: usize,
    },
    Undo,
    Redo,
}

/// The characters selected by a double press on the one numbered `at`: the word
/// or the run of spaces that has it, or itself. The last past the end.
pub fn word_at(text: &str, at: usize) -> Range<usize> {
    let mut last = 0..0;
    for part in text.split_word_bounds() {
        last = last.end..last.end + part.chars().count();
        if at < last.end {
            break;
        }
    }
    last
}

/// Whether a segment of a text is a word: `tui-input`'s rule, which it keeps
/// private.
fn is_word(part: &str) -> bool {
    part.chars()
        .any(|c| !c.is_whitespace() && !c.is_ascii_punctuation())
}

/// Where a move forward by a word stops on the systems that stop at its end.
fn word_stop(text: &str, from: usize) -> usize {
    let mut end = 0;
    for part in text.split_word_bounds() {
        end += part.chars().count();
        if end > from && is_word(part) {
            break;
        }
    }
    end
}

/// The characters of `text` in `range`.
fn part(text: &str, range: Range<usize>) -> String {
    text.chars().skip(range.start).take(range.len()).collect()
}

/// What a key or an act did to a box.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The text differs from before the key.
    Changed,
    /// So it does, and this went out of it for the clipboard.
    Killed(String),
    /// The key is bound, and the text is the same: a cursor move, or a
    /// delete with nothing to delete.
    Unchanged,
    /// The key is no line edit.
    Unbound,
    /// The text would have become too long, so the box is as it was.
    TooLong,
}

/// A box as undo brings it back.
#[derive(Debug, Clone, PartialEq, Eq)]
struct State {
    text: String,
    anchor: usize,
    cursor: usize,
}

/// Changes that are one undo step while they follow on each other.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Run {
    /// A step of its own.
    #[default]
    Alone,
    Typing,
    DeletingBack,
    DeletingForward,
}

/// How many undo steps a box keeps.
const KEPT: usize = 100;

/// A one-line text box.
#[derive(Debug, Default)]
pub struct LineBox {
    input: Input,
    /// The end of the selection that the cursor isn't at, and never the
    /// cursor's own place, which an edit would leave behind as one.
    anchor: Option<usize>,
    /// The states before the last steps, the oldest first, and those undone.
    past: VecDeque<State>,
    future: Vec<State>,
    /// What the last step goes on with.
    run: Run,
}

impl LineBox {
    /// A box that holds `text`, the cursor at its end and nothing to undo.
    pub(crate) fn new(text: String) -> Self {
        let mut line = LineBox::default();
        let end = text.chars().count();
        line.set(text, end);
        line
    }

    /// As [`Self::new`], with all of it selected.
    pub(crate) fn selected(text: String) -> Self {
        let mut line = LineBox::new(text);
        line.select_from(0);
        line
    }

    /// A box holding `text` with the cursor at `cursor`, for tests.
    #[cfg(test)]
    pub(crate) fn with_cursor(text: &str, cursor: usize) -> Self {
        let mut line = LineBox::default();
        line.set(text.to_owned(), cursor);
        line
    }

    /// Apply `key` as a line edit. `Changed` is decided by comparing the
    /// text, not by `StateChanged::value`, which `DeleteTillEnd` reports as
    /// true with the cursor already at the end.
    pub(crate) fn apply(&mut self, key: &Key, keymap: Keymap) -> Applied {
        let Some(edit) = request(key, keymap) else {
            return Applied::Unbound;
        };
        let selected = self.selection();
        match edit {
            Edit::Move(to) => {
                self.run = Run::Alone;
                match to {
                    To::PrevChar if !selected.is_empty() => self.go(selected.start),
                    To::NextChar if !selected.is_empty() => self.go(selected.end),
                    to => self.go_to(to, keymap),
                }
                self.anchor = None;
                Applied::Unchanged
            }
            Edit::Select(to) => {
                let anchor = self.anchor();
                self.run = Run::Alone;
                self.go_to(to, keymap);
                self.select_from(anchor);
                Applied::Unchanged
            }
            Edit::SelectAll => self.act(TextAct::Select {
                anchor: 0,
                head: self.len(),
            }),
            Edit::Undo => self.act(TextAct::Undo),
            Edit::Redo => self.act(TextAct::Redo),
            Edit::Insert(c) => self.edit(Run::Typing, |line| {
                if selected.is_empty() {
                    line.handle(InputRequest::InsertChar(c));
                } else {
                    line.put(selected, &c.to_string());
                }
            }),
            Edit::Delete(to) => {
                let run = match to {
                    To::PrevChar => Run::DeletingBack,
                    To::NextChar => Run::DeletingForward,
                    To::PrevWord | To::NextWord | To::Start | To::End => Run::Alone,
                };
                self.edit(run, |line| {
                    if selected.is_empty() {
                        line.delete(to, keymap);
                    } else {
                        line.put(selected, "");
                    }
                })
            }
            Edit::Kill => {
                let killed = if selected.is_empty() {
                    self.cursor()..self.len()
                } else {
                    selected
                };
                let text = part(self.value(), killed.clone());
                match self.edit(Run::Alone, |line| line.kill(killed)) {
                    Applied::Changed => Applied::Killed(text),
                    other => other,
                }
            }
            Edit::Yank => {
                // An empty kill buffer takes no selection's place.
                if yanks_nothing(&self.input) {
                    self.handle(InputRequest::Yank);
                    return Applied::Unchanged;
                }
                self.edit(Run::Alone, |line| {
                    if !selected.is_empty() {
                        line.put(selected, "");
                    }
                    line.handle(InputRequest::Yank);
                })
            }
        }
    }

    /// Do what an app's own box did. What of it is past the end is cut there.
    pub(crate) fn act(&mut self, act: TextAct) -> Applied {
        let len = self.len();
        match act {
            TextAct::Replace { range, text } => {
                let end = range.end.min(len);
                let range = range.start.min(end)..end;
                // Whatever puts one in, it is as if it were typed.
                let run = if text.graphemes(true).count() == 1 {
                    Run::Typing
                } else {
                    Run::Alone
                };
                self.edit(run, |line| line.put(range, &text))
            }
            TextAct::Paste(mut text) => {
                text.retain(|c| !matches!(c, '\r' | '\n'));
                if text.is_empty() {
                    return Applied::Unchanged;
                }
                let range = self.selection();
                self.act(TextAct::Replace { range, text })
            }
            TextAct::Select { anchor, head } => {
                self.run = Run::Alone;
                self.go(head);
                self.select_from(anchor.min(len));
                Applied::Unchanged
            }
            TextAct::Undo => {
                let state = self.past.pop_back();
                self.restore(state, |line, now| line.future.push(now))
            }
            TextAct::Redo => {
                let state = self.future.pop();
                self.restore(state, |line, now| line.past.push_back(now))
            }
        }
    }

    /// Replace the whole text, cursor at the end. The kill buffer is kept
    /// (`Input::new` would empty it), and a run of kills ends, so the next
    /// kill does not join text that no longer sits beside it. The program's own
    /// texts can be of any length.
    pub(crate) fn replace(&mut self, text: String) {
        let before = self.state();
        let end = text.chars().count();
        self.set(text, end);
        self.go(end);
        self.anchor = None;
        self.keep(before, Run::Alone);
    }

    /// Move the cursor to the end; the text is unchanged.
    pub(crate) fn go_to_end(&mut self) {
        self.run = Run::Alone;
        self.anchor = None;
        self.handle(InputRequest::GoToEnd);
    }

    pub fn value(&self) -> &str {
        self.input.value()
    }

    /// The cursor, in characters from the start.
    pub fn cursor(&self) -> usize {
        self.input.cursor()
    }

    /// The end of the selection that the cursor isn't at, or the cursor.
    pub fn anchor(&self) -> usize {
        self.anchor.unwrap_or(self.cursor())
    }

    /// The characters selected: none, at the cursor, when nothing is.
    pub fn selection(&self) -> Range<usize> {
        let (anchor, cursor) = (self.anchor(), self.cursor());
        anchor.min(cursor)..anchor.max(cursor)
    }

    /// The text selected, if any is.
    pub fn selected_text(&self) -> Option<String> {
        let selected = self.selection();
        (!selected.is_empty()).then(|| part(self.value(), selected))
    }

    pub fn can_undo(&self) -> bool {
        !self.past.is_empty()
    }

    pub fn can_redo(&self) -> bool {
        !self.future.is_empty()
    }

    /// Select from `anchor` to the cursor.
    fn select_from(&mut self, anchor: usize) {
        self.anchor = (anchor != self.cursor()).then_some(anchor);
    }

    fn len(&self) -> usize {
        self.value().chars().count()
    }

    fn state(&self) -> State {
        State {
            text: self.value().to_owned(),
            anchor: self.anchor(),
            cursor: self.cursor(),
        }
    }

    /// Go back or on to `state`, if there is one, having kept what there is now.
    fn restore(&mut self, state: Option<State>, keep: impl FnOnce(&mut Self, State)) -> Applied {
        self.run = Run::Alone;
        let Some(state) = state else {
            return Applied::Unchanged;
        };
        let now = self.state();
        let same = now.text == state.text;
        keep(self, now);
        self.show(state);
        if same {
            Applied::Unchanged
        } else {
            Applied::Changed
        }
    }

    /// Be as in `state`.
    fn show(&mut self, state: State) {
        let State {
            text,
            anchor,
            cursor,
        } = state;
        self.set(text, cursor);
        self.go(cursor);
        self.select_from(anchor);
    }

    /// Do `act`, but not if the text would become too long: the one decider for
    /// that. One that is too long already can be made shorter.
    fn edit(&mut self, run: Run, act: impl FnOnce(&mut Self)) -> Applied {
        let before = self.state();
        act(self);
        let len = self.value().len();
        if len > MAX_BYTES && len > before.text.len() {
            self.show(before);
            self.run = Run::Alone;
            return Applied::TooLong;
        }
        self.keep(before, run)
    }

    /// Keep what there was `before` a change, as an undo step or as part of the
    /// last one: after every change of the text but undo and redo.
    fn keep(&mut self, before: State, run: Run) -> Applied {
        if self.value() == before.text {
            self.run = Run::Alone;
            return Applied::Unchanged;
        }
        if run == Run::Alone || run != self.run {
            if self.past.len() == KEPT {
                self.past.pop_front();
            }
            self.past.push_back(before);
        }
        self.future.clear();
        self.run = run;
        Applied::Changed
    }

    /// Put `text` in the place of `range`, the cursor after it.
    fn put(&mut self, range: Range<usize>, text: &str) {
        let value = self.value();
        let mut whole = part(value, 0..range.start);
        whole.push_str(text);
        whole.extend(value.chars().skip(range.end));
        let cursor = range.start + text.chars().count();
        self.set(whole, cursor);
        self.go(cursor);
        self.anchor = None;
    }

    /// Delete from the cursor to `to`.
    fn delete(&mut self, to: To, keymap: Keymap) {
        let request = match to {
            To::PrevChar => InputRequest::DeletePrevChar,
            To::NextChar => InputRequest::DeleteNextChar,
            To::PrevWord => InputRequest::DeletePrevWord,
            To::NextWord if stops_at_word_end(keymap) => {
                let cursor = self.cursor();
                return self.kill(cursor..word_stop(self.value(), cursor));
            }
            To::NextWord => InputRequest::DeleteNextWord,
            To::Start => InputRequest::DeleteFromStart,
            // The library would empty the kill buffer. In a terminal it may.
            To::End if self.cursor() == self.len() && keymap != Keymap::Terminal => return,
            To::End => InputRequest::DeleteTillEnd,
        };
        self.handle(request);
    }

    /// Delete `range` into the kill buffer, as the library does the text to the
    /// end: joined to a kill just before it.
    fn kill(&mut self, range: Range<usize>) {
        // The library would empty the kill buffer.
        if range.is_empty() {
            return;
        }
        let value = self.value();
        let head = part(value, 0..range.end);
        let tail: String = value.chars().skip(range.end).collect();
        self.set(head, range.start);
        self.handle(InputRequest::DeleteTillEnd);
        let whole = format!("{}{tail}", self.value());
        // Not `go`, after which the next kill would not join this one.
        self.set(whole, range.start);
        self.anchor = None;
    }

    /// Move the cursor to `to`.
    fn go_to(&mut self, to: To, keymap: Keymap) {
        let request = match to {
            To::PrevChar => InputRequest::GoToPrevChar,
            To::NextChar => InputRequest::GoToNextChar,
            To::PrevWord => InputRequest::GoToPrevWord,
            To::NextWord if stops_at_word_end(keymap) => {
                InputRequest::SetCursor(word_stop(self.value(), self.cursor()))
            }
            To::NextWord => InputRequest::GoToNextWord,
            To::Start => InputRequest::GoToStart,
            To::End => InputRequest::GoToEnd,
        };
        self.handle(request);
    }

    fn go(&mut self, cursor: usize) {
        self.handle(InputRequest::SetCursor(cursor));
    }

    /// Set the text and the cursor; the kill buffer and a run of kills stay.
    fn set(&mut self, text: String, cursor: usize) {
        let input = std::mem::take(&mut self.input);
        #[expect(
            clippy::disallowed_methods,
            reason = "set is the one writer of a whole text"
        )]
        let set = input.with_value(text).with_cursor(cursor);
        self.input = set;
    }

    fn handle(&mut self, request: InputRequest) {
        #[expect(
            clippy::disallowed_methods,
            reason = "LineBox is the one caller of Input::handle"
        )]
        let _changed = self.input.handle(request);
    }
}

/// Whether a move forward by a word stops at its end, or at the next one's
/// start.
fn stops_at_word_end(keymap: Keymap) -> bool {
    match keymap {
        Keymap::Mac | Keymap::Linux => true,
        Keymap::Terminal | Keymap::Windows => false,
    }
}

/// Whether the kill buffer is empty, which the library doesn't tell.
fn yanks_nothing(input: &Input) -> bool {
    #[expect(clippy::disallowed_methods, reason = "it is a copy that is asked")]
    let changed = input.clone().handle(InputRequest::Yank);
    changed.is_none()
}

#[cfg(test)]
mod tests;
