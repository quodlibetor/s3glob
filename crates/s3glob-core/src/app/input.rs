//! Keys and clicks to state changes. [`handle_key`] is the one decider for
//! what a key does, [`handle_sheet_key`] while the download sheet is open,
//! [`handle_look_key`] while a preview is, [`help::handle_key`] while the help is,
//! [`look`] for the click that opens a preview, and [`handle_click`] for what a click
//! on a control does. Nothing else writes the focus: [`StoredFocus::set`] is private to this module.

use std::num::NonZeroUsize;

use super::downloads::EntryDownload;
use super::driver::{Question, QuitBy};
use super::help::{self, HelpDoes, HelpTab};
use super::key::{Key, KeyCode, Modifiers};
use super::limit::LimitBox;
use super::line_edit::{Applied, Keymap, LineBox};
use super::look::{DownloadBy, Look, offers};
use super::marks::Marking;
use super::scroll::Move;
use super::sheet::{self, Plan, SheetOutcome, StartRefusal, StartRequest, What};
use super::state::{Focus, LimitShown, Over};

/// The focus as last set. The limit control can go while it has focus, so
/// the focus is read only through [`StoredFocus::get`], which knows whether
/// the control is there.
#[derive(Debug)]
pub(crate) struct StoredFocus(Focus);

impl StoredFocus {
    pub(crate) fn new(focus: Focus) -> Self {
        StoredFocus(focus)
    }

    /// The control that has focus: a hidden limit control reads as the
    /// pattern box.
    pub(crate) fn get(&self, limit: LimitShown) -> Focus {
        match (self.0, limit) {
            (Focus::Limit, LimitShown::No) => Focus::Pattern,
            (focus, LimitShown::Yes | LimitShown::No) => focus,
        }
    }

    fn set(&mut self, focus: Focus) {
        self.0 = focus;
    }
}

/// A click that moves the focus or presses the button.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Click<'a> {
    Pattern,
    /// It holds the control's box, which there is only while it is shown.
    Limit(#[expect(dead_code, reason = "having it proves that the control is shown")] &'a LimitBox),
    /// The Download button. It holds the pattern box, since an empty
    /// pattern has nothing to download.
    Download(&'a LineBox),
    /// On an item of a pane.
    Row(Pane),
    /// In the mark column, on a row of the results.
    Mark,
}

/// Move the focus to the control that was clicked. Its text, cursor and
/// selected item are left as they are. The Download button opens the sheet;
/// Enter on it comes here too, so the two can't differ.
pub(crate) fn handle_click(focus: &mut StoredFocus, click: Click) -> KeyOutcome {
    let (to, outcome) = match click {
        Click::Pattern => (Focus::Pattern, KeyOutcome::Nothing),
        Click::Limit(_) => (Focus::Limit, KeyOutcome::Nothing),
        // A glob is what is missing.
        Click::Download(pattern) if pattern.value().is_empty() => {
            (Focus::Pattern, KeyOutcome::Nothing)
        }
        Click::Download(_) => (Focus::Download, KeyOutcome::OpenSheet),
        Click::Row(Pane::Results) => (Focus::Results, KeyOutcome::Nothing),
        Click::Row(Pane::History) => (Focus::History, KeyOutcome::Nothing),
        Click::Mark => (Focus::Results, KeyOutcome::Mark(Marking::Toggle)),
    };
    focus.set(to);
    outcome
}

/// A pane with a selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Pane {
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

/// How a key asks to quit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Quit {
    /// Ctrl-C.
    Now,
    /// `q`: a running download is asked about first.
    Ask,
}

/// What a key, or a click on a control, asks of the driver.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum KeyOutcome {
    /// Nothing for the queries: a focus move, a cursor move, an ignored key.
    Nothing,
    /// The pattern's text changed.
    Edited,
    /// So it did, and this went out of it for the clipboard.
    Killed(String),
    /// This went out of another text for the clipboard.
    Copy(String),
    /// A text would have become too long, so it is as it was.
    TooLong,
    /// Enter in the pattern box: issue the pattern now.
    RunNow,
    /// Move a pane's selection.
    Move(Pane, Move),
    /// A key that acts on a pane's selected row, which the wheel has left
    /// off screen: bring it back, and do nothing else.
    Show(Pane),
    /// Enter in the history: put the selected glob in the pattern box.
    Recall,
    /// `r` in the history: issue the selected glob now.
    Rerun,
    /// Tab or Enter in the results: put the selected match in the pattern
    /// box.
    Pick(Then),
    /// Enter in the limit control: raise the prefix limit to this and issue
    /// the pattern now. The number is always `LimitBox::raised`'s.
    Raise(NonZeroUsize),
    /// Mark or unmark rows of the results.
    Mark(Marking),
    /// Esc in the results: `QueryView::esc_does` says what it takes away.
    Back,
    /// Ctrl-O: go back to the start screen.
    Leave,
    /// Enter on the history's Marked entry: show the marked files in the
    /// results.
    ShowMarked,
    /// Open the download sheet with a glob in the pattern box, which it is
    /// about unless the marked files are shown.
    OpenSheet,
    /// `d` in the marked list or on the Marked entry: open it on the marked
    /// files.
    OpenMarkedSheet,
    /// `d` in the history: open it on the selected entry's glob.
    OpenSheetForEntry,
    /// Enter in the sheet.
    StartDownload(StartRequest),
    /// Preview the selected row of the results.
    Look,
    /// Close the preview, or stop what was asked for in it.
    CloseLook,
    /// Read on past the preview's limit. It is offered.
    ReadOn,
    /// `d` in the preview: open the sheet for its file. That is offered.
    OpenSheetForLook,
    /// Move the preview's text.
    Scroll(Move),
    /// `x` in the history: stop the selected entry's downloads.
    CancelDownloads,
    OpenHelp(HelpTab),
    /// What a key does to the open help.
    InHelp(HelpDoes),
    Quit(Quit),
}

impl KeyOutcome {
    /// The pane whose selected row this acts on, which must then be on
    /// screen. A move only starts from the row, and shows where it lands.
    fn needs_row(&self) -> Option<Pane> {
        match self {
            KeyOutcome::Pick(Then::Run | Then::Edit)
            | KeyOutcome::Look
            | KeyOutcome::Mark(Marking::ToggleAndDown | Marking::RunDown | Marking::RunUp) => {
                Some(Pane::Results)
            }
            KeyOutcome::Recall
            | KeyOutcome::Rerun
            | KeyOutcome::OpenSheetForEntry
            | KeyOutcome::CancelDownloads => Some(Pane::History),
            KeyOutcome::Nothing
            | KeyOutcome::Edited
            | KeyOutcome::Killed(_)
            | KeyOutcome::Copy(_)
            | KeyOutcome::TooLong
            | KeyOutcome::RunNow
            | KeyOutcome::Move(_, _)
            | KeyOutcome::Show(_)
            | KeyOutcome::Raise(_)
            // Whoever gives this has the row on screen, as a click does.
            | KeyOutcome::Mark(Marking::Toggle)
            | KeyOutcome::Back
            | KeyOutcome::Leave
            // Whoever gives these two has the Marked entry on screen:
            // `HistoryAt::Marked` says so.
            | KeyOutcome::ShowMarked
            | KeyOutcome::OpenMarkedSheet
            | KeyOutcome::OpenSheet
            | KeyOutcome::StartDownload(_)
            | KeyOutcome::CloseLook
            | KeyOutcome::ReadOn
            | KeyOutcome::OpenSheetForLook
            | KeyOutcome::Scroll(_)
            | KeyOutcome::OpenHelp(_)
            | KeyOutcome::InHelp(_)
            | KeyOutcome::Quit(_) => None,
        }
    }

    /// This, or only to show the row it acts on, if that is off screen.
    fn on_screen(self, panes: Panes) -> Self {
        match self.needs_row() {
            Some(pane) if panes.off_screen(pane) => KeyOutcome::Show(pane),
            Some(_) | None => self,
        }
    }
}

/// Where the results' selection is: on the first row (or there are no
/// rows), Up leaves the results for the pattern box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResultsAt {
    FirstRow,
    Below,
    /// Any row, the first included, that the wheel has left off screen.
    OffScreen,
}

/// What the results pane shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultsShow {
    /// The rows of a search, if there are any.
    Search,
    MarkedList,
}

/// Which kind of entry the history's selection is on; `Query` with none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryAt {
    Query,
    /// The marked files' entry.
    Marked,
    /// Either, left off screen by the wheel.
    OffScreen,
}

/// What the panes hold, as far as a key's meaning turns on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Panes {
    pub(crate) results_at: ResultsAt,
    pub(crate) results: ResultsShow,
    pub(crate) history: HistoryAt,
}

impl Panes {
    /// Whether the wheel has left `pane`'s selected row off screen.
    pub(super) fn off_screen(self, pane: Pane) -> bool {
        match pane {
            Pane::Results => self.results_at == ResultsAt::OffScreen,
            Pane::History => self.history == HistoryAt::OffScreen,
        }
    }
}

/// Apply `key` to the focus and the pattern (ARCHITECTURE.md § TUI § Focus
/// and keys has the table).
///
/// Ctrl-C quits from anywhere, and [`goes_back`] has the key that goes back to
/// the start screen from anywhere, and [`help::opened_by`] those that open the help.
/// `q` quits only while focus is outside the
/// pattern box: in it, `q` is part of a glob. On the Download button `q` is
/// the only command that is a printable character, so a glob can be typed
/// there. Shift-Tab moves to the previous control everywhere; Tab to the
/// next, except in the results, where it picks. Arrows cross controls only
/// where they have no other use. A key that changes the pattern is
/// `Edited`; one that only moves the cursor, or edits the limit control, is
/// `Nothing`. `limit` is the limit control, `None` while it is hidden.
///
/// In a pane with height, no key acts on a selected row that is off screen:
/// it only shows the row, and the next press acts.
pub(crate) fn handle_key(
    focus: &mut StoredFocus,
    pattern: &mut LineBox,
    limit: Option<&mut LimitBox>,
    panes: Panes,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    let at = focus.get(LimitShown::of(limit.as_deref()));
    let outcome = key_outcome(focus, pattern, limit, panes, keymap, key).on_screen(panes);
    if let KeyOutcome::Show(_) = outcome {
        // All that such an outcome has changed.
        focus.set(at);
    }
    outcome
}

/// Preview the selected row of the results: for `p` there, and for the click that
/// does what it does.
pub(super) fn look(panes: Panes) -> KeyOutcome {
    KeyOutcome::Look.on_screen(panes)
}

/// What `key` does with every selected row on screen.
fn key_outcome(
    focus: &mut StoredFocus,
    pattern: &mut LineBox,
    limit: Option<&mut LimitBox>,
    panes: Panes,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    if key.is_ctrl_c() {
        return KeyOutcome::Quit(Quit::Now);
    }
    if goes_back(key, keymap) {
        return KeyOutcome::Leave;
    }
    let Panes {
        results_at,
        results,
        history,
    } = panes;
    let shown = LimitShown::of(limit.as_deref());
    let at = focus.get(shown);
    // A control that went while it had focus doesn't get it back when it
    // comes again: the person has been typing in the pattern box.
    focus.set(at);
    let in_text_box = matches!(at, Focus::Pattern | Focus::Limit);
    if let Some(tab) = help::opened_by(&key, in_text_box) {
        return KeyOutcome::OpenHelp(tab);
    }
    let code = match at {
        Focus::Pattern => match leaves_box(&key, keymap) {
            Some(code) => code,
            None => return edit(pattern, key, keymap),
        },
        // `q` is no edit of a number.
        Focus::Limit if key.code != KeyCode::Char('q') => match leaves_box(&key, keymap) {
            Some(code) => code,
            None => return edit_limit(limit, &key, keymap),
        },
        Focus::Limit | Focus::Download | Focus::Results | Focus::History => key.code,
    };
    match (at, code) {
        (Focus::Results, KeyCode::Tab) => return KeyOutcome::Pick(Then::Run),
        (_, KeyCode::Tab) => focus.set(at.next(shown)),
        (_, KeyCode::BackTab) => focus.set(at.prev(shown)),
        (Focus::Pattern | Focus::Limit, KeyCode::Down) => {
            focus.set(Focus::Results);
            return KeyOutcome::Move(Pane::Results, Move::Home);
        }
        (Focus::Pattern, KeyCode::Right) if at_end(pattern) => focus.set(at.next(shown)),
        (Focus::Pattern, KeyCode::Enter) => return KeyOutcome::RunNow,
        (Focus::Pattern, _) => return edit(pattern, key, keymap),
        (Focus::Download, KeyCode::Left) => focus.set(at.prev(shown)),
        (Focus::Download, KeyCode::Right) if shown == LimitShown::Yes => {
            focus.set(at.next(shown));
        }
        (Focus::Limit | Focus::Download | Focus::Results | Focus::History, KeyCode::Char('q')) => {
            return KeyOutcome::Quit(Quit::Ask);
        }
        (Focus::Download, KeyCode::Enter) => {
            return handle_click(focus, Click::Download(pattern));
        }
        (Focus::Download, _) => return type_into_pattern(focus, pattern, key, keymap),
        (Focus::Limit, code) => {
            // `StoredFocus::get` gives `Limit` only with a box.
            let Some(limit) = limit else {
                return KeyOutcome::Nothing;
            };
            match code {
                KeyCode::Right if at_end(limit.text()) => focus.set(at.next(shown)),
                KeyCode::Left if at_start(limit.text()) => focus.set(at.prev(shown)),
                KeyCode::Enter => {
                    // The control already shows why a text is refused.
                    if let Ok(raised) = limit.raised() {
                        // Not left here: a second Enter pressed by habit
                        // would raise the limit again.
                        focus.set(Focus::Pattern);
                        return KeyOutcome::Raise(raised);
                    }
                }
                _ => return edit_limit(Some(limit), &key, keymap),
            }
        }
        (Focus::Results, KeyCode::Char(' ')) if key.modifiers.at_most_shift() => {
            return KeyOutcome::Mark(Marking::ToggleAndDown);
        }
        // Before the plain arrows, so that Shift+Up on the first row stays.
        (Focus::Results, KeyCode::Down) if key.modifiers == Modifiers::SHIFT => {
            return KeyOutcome::Mark(Marking::RunDown);
        }
        (Focus::Results, KeyCode::Up) if key.modifiers == Modifiers::SHIFT => {
            return KeyOutcome::Mark(Marking::RunUp);
        }
        (Focus::Results, KeyCode::Esc) => return KeyOutcome::Back,
        (Focus::Results, code) => {
            let up = matches!(code, KeyCode::Up | KeyCode::Char('k'));
            if up && results_at == ResultsAt::FirstRow {
                // The pattern box keeps its cursor: leaving it changed nothing.
                focus.set(Focus::Pattern);
                return KeyOutcome::Nothing;
            }
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(Pane::Results, step);
            }
            match code {
                KeyCode::Right => focus.set(Focus::History),
                // Focus moves even with nothing to pick.
                KeyCode::Enter => {
                    focus.set(Focus::Pattern);
                    return KeyOutcome::Pick(Then::Edit);
                }
                KeyCode::Char('p') if key.modifiers == Modifiers::NONE => return look(panes),
                KeyCode::Char('d') if key.modifiers == Modifiers::NONE => match results {
                    ResultsShow::MarkedList => return KeyOutcome::OpenMarkedSheet,
                    ResultsShow::Search if pattern.value().is_empty() => {
                        focus.set(Focus::Pattern);
                    }
                    ResultsShow::Search => return KeyOutcome::OpenSheet,
                },
                _ => return type_into_pattern(focus, pattern, key, keymap),
            }
        }
        (Focus::History, code) => {
            if let Some(step) = selection_move(code) {
                return KeyOutcome::Move(Pane::History, step);
            }
            match code {
                KeyCode::Left => focus.set(Focus::Results),
                KeyCode::Enter => match history {
                    HistoryAt::Marked => {
                        focus.set(Focus::Results);
                        return KeyOutcome::ShowMarked;
                    }
                    // Focus moves even with no entry to recall.
                    HistoryAt::Query | HistoryAt::OffScreen => {
                        focus.set(Focus::Pattern);
                        return KeyOutcome::Recall;
                    }
                },
                KeyCode::Char('r') => match history {
                    // It is no query, and `r` is a command all the same.
                    HistoryAt::Marked => {}
                    HistoryAt::Query | HistoryAt::OffScreen => return KeyOutcome::Rerun,
                },
                KeyCode::Char('d') if key.modifiers == Modifiers::NONE => {
                    return match history {
                        HistoryAt::Marked => KeyOutcome::OpenMarkedSheet,
                        HistoryAt::Query | HistoryAt::OffScreen => KeyOutcome::OpenSheetForEntry,
                    };
                }
                KeyCode::Char('x') if key.modifiers == Modifiers::NONE => {
                    return KeyOutcome::CancelDownloads;
                }
                _ => return type_into_pattern(focus, pattern, key, keymap),
            }
        }
    }
    KeyOutcome::Nothing
}

/// Whether `key` goes back to the start screen, from every control. In the open
/// sheet or preview, which Esc closes first, no key does. A Mac's menu has a key for it, so
/// with those keys this is none.
fn goes_back(key: Key, keymap: Keymap) -> bool {
    match keymap {
        Keymap::Terminal | Keymap::Linux | Keymap::Windows => key.is_ctrl_o(),
        Keymap::Mac => false,
    }
}

/// Apply `key` to the open download sheet, and close it when the key does
/// that. Its opener kept the focus, so closing alone gives it back.
pub(crate) fn handle_sheet_key(
    focus: &mut StoredFocus,
    pattern: &mut LineBox,
    over: &mut Over,
    choices: &[What],
    plan: Result<Plan, StartRefusal>,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    let Over::Sheet(sheet) = over else {
        return KeyOutcome::Nothing;
    };
    let outcome = match sheet::handle_key(sheet, choices, plan, keymap, key) {
        SheetOutcome::Stay => return KeyOutcome::Nothing,
        SheetOutcome::Copy(text) => return KeyOutcome::Copy(text),
        SheetOutcome::TooLong => return KeyOutcome::TooLong,
        SheetOutcome::Quit => return KeyOutcome::Quit(Quit::Now),
        SheetOutcome::Close => KeyOutcome::Nothing,
        SheetOutcome::Start(request) => {
            // Where the download is shown.
            focus.set(Focus::History);
            KeyOutcome::StartDownload(request)
        }
        SheetOutcome::Type => type_into_pattern(focus, pattern, key, keymap),
    };
    *over = Over::Nothing;
    outcome
}

/// What `key` does while a preview is open: V8 to V10 and V21 to V28 of ARCHITECTURE.md §
/// TUI § Previewing a file. A character that is no command closes it and is typed, as
/// over the sheet: a glob typed in the results can begin with `p`, and a `d` further on
/// would open the sheet, where Enter downloads. Any other key leaves the focus where it was.
pub(crate) fn handle_look_key(
    focus: &mut StoredFocus,
    pattern: &mut LineBox,
    over: &mut Over,
    keymap: Keymap,
    key: Key,
) -> KeyOutcome {
    let Over::Look(look) = over else {
        return KeyOutcome::Nothing;
    };
    if key.is_ctrl_c() {
        return KeyOutcome::Quit(Quit::Now);
    }
    if key.is_ctrl_r() {
        return read_on(look);
    }
    let step = match key.code {
        KeyCode::Esc => return KeyOutcome::CloseLook,
        KeyCode::Char('d') if key.modifiers == Modifiers::NONE => {
            return match offers(look).download {
                Some(DownloadBy::KeyOrClick) => KeyOutcome::OpenSheetForLook,
                Some(DownloadBy::Click) | None => KeyOutcome::Nothing,
            };
        }
        KeyCode::Char(' ') if key.modifiers.at_most_shift() => Some(Move::PageDown),
        // `p` can still be down from the opening, and a held `q` would go on to quit.
        KeyCode::Char('p' | 'q') => None,
        KeyCode::Char(c) if key.modifiers.at_most_shift() && !matches!(c, 'j' | 'k') => {
            // What it reads can have taken minutes, and `d` does nothing meanwhile.
            if look.is_asked() {
                look.type_over();
                return KeyOutcome::Nothing;
            }
            *over = Over::Nothing;
            return type_into_pattern(focus, pattern, key, keymap);
        }
        code => selection_move(code),
    };
    match step {
        Some(step) if look.scrolls() => KeyOutcome::Scroll(step),
        Some(_) | None => KeyOutcome::Nothing,
    }
}

/// Read on in `look`, by Ctrl-R or a click on what says it.
pub(super) fn read_on(look: &Look) -> KeyOutcome {
    match offers(look).read_on {
        Some(_) => KeyOutcome::ReadOn,
        None => KeyOutcome::Nothing,
    }
}

/// Download the file of `look`, by `d` or a click on what says it.
pub(super) fn look_download(look: &Look) -> KeyOutcome {
    match offers(look).download {
        Some(DownloadBy::KeyOrClick | DownloadBy::Click) => KeyOutcome::OpenSheetForLook,
        None => KeyOutcome::Nothing,
    }
}

/// The move a key makes in a pane with a selection.
pub(super) fn selection_move(code: KeyCode) -> Option<Move> {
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

/// An answer to a question.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Says {
    /// Do what the question names, which loses something.
    Yes,
    No,
}

/// What `key` answers to `question`, if it is an answer wherever the focus is.
/// `q` is one only where it is a command, and Esc clears the marks only in the
/// results. As text, `n` would become part of the glob, and the search that this
/// starts ends a download's later matches; Esc would close an open sheet.
///
/// Ctrl-O doesn't answer the question that it asked: a terminal can't tell that
/// it is held.
pub(super) fn answers(question: Question, key: &Key) -> Option<Says> {
    let yes = match question {
        Question::ClearMarks => return None,
        Question::Quit(QuitBy::Key) => None,
        // `q` can't be typed in a text box, where the window can be closed.
        Question::Quit(QuitBy::Window) | Question::Leave => Some(Says::Yes),
    };
    match key.code {
        KeyCode::Esc => Some(Says::No),
        KeyCode::Char('n' | 'N') if key.modifiers.at_most_shift() => Some(Says::No),
        KeyCode::Char('y' | 'Y') if key.modifiers.at_most_shift() => yes,
        _ => None,
    }
}

/// A printable character with no command where it lands moves focus to the
/// pattern box and is typed there, so typing starts a new ls. Any other
/// key does nothing.
fn type_into_pattern(
    focus: &mut StoredFocus,
    pattern: &mut LineBox,
    key: Key,
    keymap: Keymap,
) -> KeyOutcome {
    if !matches!(key.code, KeyCode::Char(_)) || !key.modifiers.at_most_shift() {
        return KeyOutcome::Nothing;
    }
    focus.set(Focus::Pattern);
    // The cursor goes to the end first, so the key extends the glob.
    pattern.go_to_end();
    edit(pattern, key, keymap)
}

fn edit(pattern: &mut LineBox, key: Key, keymap: Keymap) -> KeyOutcome {
    pattern_outcome(pattern.apply(&key, keymap))
}

/// What the queries make of what was done to the pattern.
pub(super) fn pattern_outcome(applied: Applied) -> KeyOutcome {
    match applied {
        Applied::Changed => KeyOutcome::Edited,
        Applied::Killed(text) => KeyOutcome::Killed(text),
        Applied::TooLong => KeyOutcome::TooLong,
        Applied::Unchanged | Applied::Unbound => KeyOutcome::Nothing,
    }
}

fn edit_limit(limit: Option<&mut LimitBox>, key: &Key, keymap: Keymap) -> KeyOutcome {
    match limit.map(|limit| limit.apply(key, keymap)) {
        Some(Applied::Killed(text)) => KeyOutcome::Copy(text),
        Some(Applied::TooLong) => KeyOutcome::TooLong,
        Some(Applied::Changed | Applied::Unchanged | Applied::Unbound) | None => {
            KeyOutcome::Nothing
        }
    }
}

/// The key that `key`, pressed in a text box, may leave the box or act as: the
/// one decider. `None` is that it can only edit.
///
/// In a terminal any modifiers do: no line edit there binds Down, and a
/// modified Right at the end has nothing left to move over. In a window those
/// go to the text's end or select, and emacs's `C-n` and `C-p` are Down and Up.
pub(super) fn leaves_box(key: &Key, keymap: Keymap) -> Option<KeyCode> {
    if keymap == Keymap::Terminal {
        return Some(key.code);
    }
    match key.code {
        KeyCode::Char('n') if key.modifiers == Modifiers::CTRL => Some(KeyCode::Down),
        KeyCode::Char('p') if key.modifiers == Modifiers::CTRL => Some(KeyCode::Up),
        // Some platforms report its Shift, and some don't.
        KeyCode::BackTab if key.modifiers.at_most_shift() => Some(KeyCode::BackTab),
        KeyCode::Tab
        | KeyCode::Enter
        | KeyCode::Esc
        | KeyCode::Up
        | KeyCode::Down
        | KeyCode::Left
        | KeyCode::Right
            if key.modifiers == Modifiers::NONE =>
        {
            Some(key.code)
        }
        _ => None,
    }
}

/// Whether the cursor is at the end, and no selection has it there.
pub(super) fn at_end(text: &LineBox) -> bool {
    text.selection().is_empty() && text.cursor() == text.value().chars().count()
}

/// As [`at_end`], at the start.
pub(super) fn at_start(text: &LineBox) -> bool {
    text.selection().is_empty() && text.cursor() == 0
}

/// Declares `KeyClass` and `KEY_CLASSES` from one list, so the list holds
/// every variant by construction.
macro_rules! key_classes {
    ($($(#[$meta:meta])* $class:ident),* $(,)?) => {
        /// A class of key, one per row of ARCHITECTURE.md § TUI § Focus
        /// and keys. The key hints name keys by class, so a test can check
        /// that each hinted key does something where it is hinted.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum KeyClass {
            $($(#[$meta])* $class),*
        }

        #[cfg(test)]
        pub(crate) const KEY_CLASSES: &[KeyClass] = &[$(KeyClass::$class),*];
    };
}

key_classes!(
    CtrlC,
    CtrlO,
    CtrlL,
    CtrlR,
    Tab,
    BackTab,
    Right,
    /// Right in a text box with the cursor before the end.
    RightNotAtEnd,
    CtrlRight,
    Left,
    /// Left in a text box with the cursor past the start.
    LeftNotAtStart,
    CtrlLeft,
    Enter,
    Q,
    R,
    D,
    /// The preview's, in the results.
    P,
    E,
    X,
    J,
    K,
    Up,
    Down,
    CtrlDown,
    ShiftUp,
    ShiftDown,
    PageUp,
    PageDown,
    Home,
    End,
    Esc,
    Space,
    /// A letter that is no command anywhere.
    Char,
    Digit,
    ShiftChar,
    CtrlChar,
    AltChar,
    /// Super, which is Cmd, with a letter that is a command with any modifier.
    SuperChar,
    Backspace,
    F1,
    Question,
    Unused,
);

#[cfg(any(test, feature = "test-support"))]
impl KeyClass {
    /// A representative key of the class.
    pub fn example(self) -> Key {
        let plain = |code| Key::new(code, Modifiers::NONE);
        let ctrl = |code| Key::new(code, Modifiers::CTRL);
        match self {
            KeyClass::CtrlC => ctrl(KeyCode::Char('c')),
            KeyClass::CtrlO => ctrl(KeyCode::Char('o')),
            KeyClass::CtrlL => ctrl(KeyCode::Char('l')),
            KeyClass::CtrlR => ctrl(KeyCode::Char('r')),
            KeyClass::ShiftChar => Key::new(KeyCode::Char('X'), Modifiers::SHIFT),
            KeyClass::CtrlChar => ctrl(KeyCode::Char('x')),
            KeyClass::AltChar => Key::new(KeyCode::Char('x'), Modifiers::ALT),
            // Of those letters, the one that is a command in the most places.
            KeyClass::SuperChar => Key::new(KeyCode::Char('q'), Modifiers::SUPER),
            KeyClass::CtrlRight => ctrl(KeyCode::Right),
            KeyClass::CtrlDown => ctrl(KeyCode::Down),
            KeyClass::ShiftUp => Key::new(KeyCode::Up, Modifiers::SHIFT),
            KeyClass::ShiftDown => Key::new(KeyCode::Down, Modifiers::SHIFT),
            KeyClass::Tab => plain(KeyCode::Tab),
            KeyClass::BackTab => plain(KeyCode::BackTab),
            KeyClass::Right | KeyClass::RightNotAtEnd => plain(KeyCode::Right),
            KeyClass::Left | KeyClass::LeftNotAtStart => plain(KeyCode::Left),
            KeyClass::CtrlLeft => ctrl(KeyCode::Left),
            KeyClass::Enter => plain(KeyCode::Enter),
            KeyClass::Q => plain(KeyCode::Char('q')),
            KeyClass::R => plain(KeyCode::Char('r')),
            KeyClass::D => plain(KeyCode::Char('d')),
            KeyClass::P => plain(KeyCode::Char('p')),
            KeyClass::E => plain(KeyCode::Char('e')),
            KeyClass::X => plain(KeyCode::Char('x')),
            KeyClass::J => plain(KeyCode::Char('j')),
            KeyClass::K => plain(KeyCode::Char('k')),
            KeyClass::Up => plain(KeyCode::Up),
            KeyClass::Down => plain(KeyCode::Down),
            KeyClass::PageUp => plain(KeyCode::PageUp),
            KeyClass::PageDown => plain(KeyCode::PageDown),
            KeyClass::Home => plain(KeyCode::Home),
            KeyClass::End => plain(KeyCode::End),
            KeyClass::Esc => plain(KeyCode::Esc),
            KeyClass::Space => plain(KeyCode::Char(' ')),
            KeyClass::Char => plain(KeyCode::Char('a')),
            KeyClass::Digit => plain(KeyCode::Char('7')),
            KeyClass::Backspace => plain(KeyCode::Backspace),
            KeyClass::F1 => plain(KeyCode::F1),
            KeyClass::Question => Key::new(KeyCode::Char('?'), Modifiers::SHIFT),
            KeyClass::Unused => plain(KeyCode::Other),
        }
    }
}

/// One entry of a focus's key hints.
#[derive(Debug, Clone, Copy)]
pub struct Hint {
    /// The keys the words name.
    pub(crate) keys: &'static [KeyClass],
    pub words: &'static str,
    /// The control the words say the key goes to, if they name one.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "`key_table_is_exhaustive` checks the words by it")
    )]
    pub(crate) to: Option<Focus>,
}

impl Hint {
    /// Whether it is for Ctrl-C alone, which quits only in a terminal: an app
    /// that keeps the key from the driver leaves the hint out.
    pub fn is_ctrl_c(&self) -> bool {
        matches!(self.keys, [KeyClass::CtrlC])
    }

    /// Words for keys that do something where they are pressed.
    pub(super) const fn acts(keys: &'static [KeyClass], words: &'static str) -> Hint {
        Hint {
            keys,
            words,
            to: None,
        }
    }

    /// Words that name `to` as where the keys go.
    const fn goes(keys: &'static [KeyClass], words: &'static str, to: Focus) -> Hint {
        Hint {
            keys,
            words,
            to: Some(to),
        }
    }
}

/// Whether the history's selected entry has a download running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LiveDownload {
    Yes,
    No,
}

impl LiveDownload {
    pub(crate) fn of(entry: Option<&EntryDownload>) -> Self {
        match entry {
            Some(EntryDownload::Live { .. }) => LiveDownload::Yes,
            Some(EntryDownload::Ended { .. }) | None => LiveDownload::No,
        }
    }
}

/// Whether any file is marked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HasMarks {
    Yes,
    No,
}

/// The key hints for a focus. `key_table_is_exhaustive` checks that every
/// named key does something in that focus, and goes where its words say.
pub(crate) fn hints(
    focus: Focus,
    limit: LimitShown,
    panes: Panes,
    live: LiveDownload,
    marks: HasMarks,
) -> &'static [Hint] {
    use KeyClass as K;
    let Panes {
        results_at,
        results,
        history,
    } = panes;
    // The paging keys move too; naming them would cut the line at 80
    // columns.
    const MOVES: Hint = Hint::acts(&[K::Up, K::Down, K::J, K::K], "↑↓ j k: move");
    const Q_QUITS: Hint = Hint::acts(&[K::Q], "q quit");
    const START: Hint = Hint::acts(&[K::Enter], "Enter: download");
    const DOWNLOAD: Hint = Hint::acts(&[K::D], "d: download");
    const NEW_GLOB: Hint = Hint::acts(&[K::Char], "type: new glob");
    const RECALL: Hint = Hint::acts(&[K::Enter], "Enter: recall");
    const RERUN: Hint = Hint::acts(&[K::R], "r: rerun");
    const CANCEL: Hint = Hint::acts(&[K::X], "x: cancel download");
    const RUN: Hint = Hint::acts(&[K::Tab], "Tab: run");
    const EDIT: Hint = Hint::acts(&[K::Enter], "Enter: edit");
    const MARK: Hint = Hint::acts(&[K::Space], "Space: mark");
    const SHOW: Hint = Hint::goes(&[K::Enter], "Enter: show marked", Focus::Results);
    const SHOW_ROW: Hint = Hint::acts(
        &[K::Space, K::Tab, K::Enter],
        "Space Tab Enter: show selected row",
    );
    const SHOW_ENTRY: Hint = Hint::acts(
        &[K::Enter, K::R, K::D, K::X],
        "Enter r d x: show selected entry",
    );
    const TO_RESULTS: Hint = Hint::goes(&[K::Left], "←: results", Focus::Results);
    const TO_PATTERN: Hint = Hint::goes(&[K::Left], "←: pattern", Focus::Pattern);
    const TAB_TO_RESULTS: Hint = Hint::goes(&[K::Tab], "Tab: results", Focus::Results);
    match focus {
        Focus::Pattern => {
            const {
                &[
                    Hint::acts(&[K::Char], "type a glob"),
                    Hint::acts(&[K::Enter], "Enter: list now"),
                    Hint::goes(&[K::Down], "↓: matches", Focus::Results),
                    Hint::goes(&[K::Tab], "Tab: Download", Focus::Download),
                    Hint::acts(&[K::CtrlC], "Ctrl-C quit"),
                ]
            }
        }
        Focus::Limit => {
            const {
                &[
                    Hint::acts(&[K::Enter], "Enter: raise, rerun (more requests)"),
                    Hint::acts(&[K::Digit], "type: edit"),
                    TAB_TO_RESULTS,
                    Q_QUITS,
                ]
            }
        }
        Focus::Download => match limit {
            LimitShown::No => const { &[START, TO_PATTERN, TAB_TO_RESULTS, NEW_GLOB, Q_QUITS] },
            LimitShown::Yes => {
                const {
                    &[
                        START,
                        TO_PATTERN,
                        Hint::goes(
                            &[K::Tab, K::Right],
                            "Tab or →: raise the limit",
                            Focus::Limit,
                        ),
                        Q_QUITS,
                    ]
                }
            }
        },
        Focus::Results if results_at == ResultsAt::OffScreen => {
            const { &[MOVES, SHOW_ROW, DOWNLOAD, Q_QUITS] }
        }
        Focus::Results => match (results, marks) {
            (ResultsShow::Search, HasMarks::No) => {
                const { &[MOVES, MARK, RUN, EDIT, DOWNLOAD, Q_QUITS] }
            }
            (ResultsShow::Search, HasMarks::Yes) => {
                const {
                    &[
                        MARK,
                        Hint::acts(&[K::ShiftUp, K::ShiftDown], "Shift+↑↓: mark run"),
                        Hint::acts(&[K::Esc], "Esc: clear marks"),
                        DOWNLOAD,
                        Q_QUITS,
                    ]
                }
            }
            (ResultsShow::MarkedList, HasMarks::Yes | HasMarks::No) => {
                const {
                    &[
                        Hint::acts(&[K::Space], "Space: unmark"),
                        RUN,
                        EDIT,
                        DOWNLOAD,
                        Hint::acts(&[K::Esc], "Esc: back"),
                        Q_QUITS,
                    ]
                }
            }
        },
        Focus::History => match (history, live) {
            (HistoryAt::OffScreen, LiveDownload::Yes | LiveDownload::No) => {
                const { &[MOVES, SHOW_ENTRY, TO_RESULTS, Q_QUITS] }
            }
            (HistoryAt::Marked, LiveDownload::No) => const { &[MOVES, SHOW, DOWNLOAD, Q_QUITS] },
            (HistoryAt::Marked, LiveDownload::Yes) => const { &[MOVES, SHOW, CANCEL, Q_QUITS] },
            (HistoryAt::Query, LiveDownload::No) => {
                const { &[MOVES, RECALL, RERUN, DOWNLOAD, TO_RESULTS, Q_QUITS] }
            }
            (HistoryAt::Query, LiveDownload::Yes) => {
                const { &[MOVES, RECALL, RERUN, CANCEL, Q_QUITS] }
            }
        },
    }
}
