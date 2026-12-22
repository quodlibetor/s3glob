//! What an app shows and where focus is. Rendering reads it; input and
//! the driver change it.

use super::downloads::DownloadOf;
use super::driver::{HistoryItem, QueryView};
use super::input::StoredFocus;
use super::limit::LimitBox;
use super::line_edit::LineBox;
use super::sheet::Sheet;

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

pub struct App {
    /// The bucket every pattern is matched in.
    pub(super) bucket: String,
    /// Read it through [`App::focus`].
    pub(super) focus: StoredFocus,
    /// The glob, relative to the bucket.
    pub(super) pattern: LineBox,
    /// `CacheStats::stored_bytes`, as of the last read.
    pub(super) cache_bytes: usize,
    /// The download sheet, while it is open: keys go to it, and the mouse
    /// does nothing.
    pub(super) sheet: Option<Sheet>,
    /// The queries' and the downloads' state: written only by
    /// `Driver::apply`.
    pub(super) view: QueryView,
}

impl App {
    pub(crate) fn new(bucket: String) -> Self {
        App {
            bucket,
            focus: StoredFocus::new(Focus::Pattern),
            pattern: LineBox::default(),
            cache_bytes: 0,
            sheet: None,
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
        self.sheet.as_ref()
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
    /// sheet is open its opener keeps the focus, but the keys go to the sheet.
    pub fn has_keys(&self, control: Focus) -> bool {
        self.sheet.is_none() && self.focus() == control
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

    /// Whether a press, a click or the wheel does anything. The open sheet
    /// covers the rows, and a click elsewhere would move the focus from under
    /// it.
    pub fn takes_mouse(&self) -> bool {
        self.sheet.is_none()
    }

    /// The limit control, while it is shown.
    pub fn limit_box(&self) -> Option<&LimitBox> {
        self.view.limit_box(self.pattern.value())
    }
}
