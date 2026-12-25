//! What an app shows and where focus is. Rendering reads it; input and
//! the driver change it.

use super::downloads::DownloadOf;
use super::driver::{HistoryItem, QueryView};
use super::help::{self, HelpTab};
use super::input::{StoredFocus, answers};
use super::key::Key;
use super::limit::LimitBox;
use super::line_edit::{Edit, Keymap, LineBox, request};
use super::look::Look;
use super::sheet::{Field, Sheet};
use crate::connect::Asked;
use crate::settings::Settings;

/// The control that keys go to. Keys and clicks move it (`app::input`, its
/// only writer); the focused control draws a thick border.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Focus {
    /// The glob pattern box: printable keys edit the pattern.
    Pattern,
    /// The Download button beside the pattern box.
    Download,
    /// The prefix limit's number box, between the two: there only while the
    /// current query stopped at the limit.
    Limit,
    /// The results pane: keys move its selection.
    Results,
    /// The history pane: keys select, recall and re-run past queries.
    History,
}

impl Focus {
    /// Every control, in Tab order.
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Focus; 5] = [
        Focus::Pattern,
        Focus::Download,
        Focus::Limit,
        Focus::Results,
        Focus::History,
    ];

    /// The next control in Tab order: left to right, top to bottom, but
    /// for the limit control, which comes after the Download button it is
    /// drawn to the left of. It appears by itself, and Tab, Enter from the
    /// pattern box must stay the download gesture when it does.
    pub(crate) fn next(self, limit: LimitShown) -> Self {
        match self {
            Focus::Pattern => Focus::Download,
            Focus::Download => match limit {
                LimitShown::Yes => Focus::Limit,
                LimitShown::No => Focus::Results,
            },
            Focus::Limit => Focus::Results,
            Focus::Results => Focus::History,
            Focus::History => Focus::Pattern,
        }
    }

    /// The previous control: Shift-Tab, which undoes `next`.
    pub(crate) fn prev(self, limit: LimitShown) -> Self {
        match self {
            Focus::Pattern => Focus::History,
            Focus::Download => Focus::Pattern,
            Focus::Limit => Focus::Download,
            Focus::Results => match limit {
                LimitShown::Yes => Focus::Limit,
                LimitShown::No => Focus::Download,
            },
            Focus::History => Focus::Results,
        }
    }
}

/// Whether the limit control is on the screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitShown {
    Yes,
    No,
}

impl LimitShown {
    /// Shown exactly when there is a box to show.
    pub fn of(limit: Option<&LimitBox>) -> Self {
        match limit {
            Some(_) => LimitShown::Yes,
            None => LimitShown::No,
        }
    }
}

/// A text box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoxId {
    Pattern,
    Limit,
    /// The sheet's.
    To,
}

/// What covers the lists: one thing. It has the keys, and of the mouse only what is
/// in it.
pub(crate) enum Over {
    Nothing,
    Sheet(Box<Sheet>),
    Look(Box<Look>),
    Help(HelpTab),
}

pub struct App {
    /// Whose keys edit the texts.
    pub(super) keymap: Keymap,
    /// The bucket every pattern is matched in.
    pub(super) bucket: String,
    /// The endpoint it is at, as a `Place` has it, whoever named it; `None` is
    /// AWS's own.
    pub(super) endpoint: Option<String>,
    /// What it was opened with.
    pub(super) settings: Settings,
    /// The region that was asked first.
    pub(super) asked: Asked,
    /// Read it through [`App::focus`].
    pub(super) focus: StoredFocus,
    /// The glob, relative to the bucket.
    pub(super) pattern: LineBox,
    /// `CacheStats::stored_bytes`, as of the last read.
    pub(super) cache_bytes: usize,
    pub(super) over: Over,
    /// The queries' and the downloads' state: written only by
    /// `Driver::apply`.
    pub(super) view: QueryView,
}

impl App {
    pub(crate) fn new(
        bucket: String,
        endpoint: Option<String>,
        settings: Settings,
        asked: Asked,
        keymap: Keymap,
    ) -> Self {
        App {
            keymap,
            bucket,
            endpoint,
            settings,
            asked,
            focus: StoredFocus::new(Focus::Pattern),
            pattern: LineBox::default(),
            cache_bytes: 0,
            over: Over::Nothing,
            view: QueryView::default(),
        }
    }

    /// The bucket every pattern is matched in.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The pattern box.
    pub fn pattern(&self) -> &LineBox {
        &self.pattern
    }

    /// The download sheet, while it is open.
    pub fn sheet(&self) -> Option<&Sheet> {
        match &self.over {
            Over::Sheet(sheet) => Some(sheet),
            Over::Nothing | Over::Look(_) | Over::Help(_) => None,
        }
    }

    /// The preview of a file, while it is open.
    pub fn look(&self) -> Option<&Look> {
        match &self.over {
            Over::Look(look) => Some(look),
            Over::Nothing | Over::Sheet(_) | Over::Help(_) => None,
        }
    }

    /// The tab that the help shows, while it is open.
    pub fn help(&self) -> Option<HelpTab> {
        match self.over {
            Over::Help(tab) => Some(tab),
            Over::Nothing | Over::Sheet(_) | Over::Look(_) => None,
        }
    }

    /// The key that opens the help now.
    pub fn help_key(&self) -> &'static str {
        help::opener(self.box_with_keys().is_some())
    }

    /// The delimiter that the patterns are read with.
    pub fn delimiter(&self) -> char {
        self.settings.delimiter
    }

    pub fn keymap(&self) -> Keymap {
        self.keymap
    }

    /// Whether the control that previews the selected row is there: the results
    /// have the keys and a row, on screen or not.
    pub fn offers_look(&self) -> bool {
        self.has_keys(Focus::Results) && self.view.results_len() > 0
    }

    /// The queries' and the downloads' state.
    pub fn view(&self) -> &QueryView {
        &self.view
    }

    /// The control that has focus.
    pub fn focus(&self) -> Focus {
        self.focus.get(LimitShown::of(self.limit_box()))
    }

    /// Whether `control` has the keys, and so is drawn as focused. While the
    /// sheet, a preview or the help is open its opener keeps the focus, but the keys go to
    /// what is open.
    pub fn has_keys(&self, control: Focus) -> bool {
        matches!(self.over, Over::Nothing) && self.focus() == control
    }

    /// The text of a box, while it is shown.
    pub fn text_box(&self, id: BoxId) -> Option<&LineBox> {
        match id {
            BoxId::Pattern => Some(&self.pattern),
            BoxId::Limit => self.limit_box().map(LimitBox::text),
            BoxId::To => self.sheet().map(Sheet::to),
        }
    }

    /// The box that has the keys, if one does.
    pub fn box_with_keys(&self) -> Option<BoxId> {
        match (&self.over, self.focus()) {
            (Over::Sheet(sheet), _) => (sheet.field() == Field::To).then_some(BoxId::To),
            (Over::Look(_) | Over::Help(_), _) => None,
            (Over::Nothing, Focus::Pattern) => Some(BoxId::Pattern),
            (Over::Nothing, Focus::Limit) => Some(BoxId::Limit),
            (Over::Nothing, Focus::Download | Focus::Results | Focus::History) => None,
        }
    }

    /// Whether `key` types its character into the box that has the keys, so
    /// that an app may let its platform compose it: the one decider. The
    /// limit takes digits alone, since a letter is a command there.
    pub fn types_in_box(&self, key: &Key) -> bool {
        let takes_text = match self.box_with_keys() {
            Some(BoxId::Pattern | BoxId::To) => true,
            Some(BoxId::Limit) | None => false,
        };
        // It answers the question, and types nothing.
        let asked = self.view.asked();
        let answers = asked.is_some_and(|question| answers(question, key).is_some());
        let types = matches!(request(key, self.keymap), Some(Edit::Insert(_)));
        takes_text && types && !answers
    }

    /// What Copy puts on the clipboard: the one decider.
    pub fn copied(&self) -> Option<String> {
        if let Some(id) = self.box_with_keys() {
            return self.text_box(id)?.selected_text();
        }
        if !self.has_keys(Focus::Results) {
            return None;
        }
        self.view.shown_selected_key().map(str::to_owned)
    }

    /// What the downloads are of at the entry where the person is: the
    /// history's selected one, while the history has the focus.
    pub(super) fn at_entry(&self) -> Option<DownloadOf> {
        if self.focus() != Focus::History {
            return None;
        }
        self.view.selected_item().map(HistoryItem::download_of)
    }

    /// What the downloads are of that the status line is about: those of
    /// [`App::at_entry`], while nothing is asked.
    pub(super) fn followed(&self) -> Option<DownloadOf> {
        self.at_entry().filter(|_| self.view.asked().is_none())
    }

    /// Whether a press, a click or the wheel does anything to the lists and the
    /// controls beside them. The open sheet, preview or help covers the rows, and a click
    /// elsewhere would move the focus from under it.
    pub fn takes_mouse(&self) -> bool {
        matches!(self.over, Over::Nothing)
    }

    /// The limit control, while it is shown.
    pub fn limit_box(&self) -> Option<&LimitBox> {
        self.view.limit_box(self.pattern.value())
    }
}
