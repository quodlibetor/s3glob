//! What the TUI shows and where focus is. Rendering reads it; input and
//! the driver change it.

use super::driver::QueryView;
use super::limit::LimitBox;
use super::line_edit::LineBox;

/// The control that keys go to. Tab, Shift-Tab and some arrow keys move
/// it (`input::handle_key`, its only writer); the focused control draws a
/// thick border.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Focus {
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
    #[cfg(test)]
    pub(crate) const ALL: [Focus; 5] = [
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
pub(crate) enum LimitShown {
    Yes,
    No,
}

impl LimitShown {
    /// Shown exactly when there is a box to show.
    pub(crate) fn of(limit: Option<&LimitBox>) -> Self {
        match limit {
            Some(_) => LimitShown::Yes,
            None => LimitShown::No,
        }
    }
}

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

    pub(crate) fn set(&mut self, focus: Focus) {
        self.0 = focus;
    }
}

pub(crate) struct App {
    /// The bucket every pattern is matched in.
    pub(crate) bucket: String,
    /// Read it through [`App::focus`].
    pub(crate) focus: StoredFocus,
    /// The glob, relative to the bucket.
    pub(crate) pattern: LineBox,
    /// `CacheStats::stored_bytes`, as of the last read.
    pub(crate) cache_bytes: usize,
    /// The queries' state: written only by `Driver::apply`.
    pub(crate) view: QueryView,
}

impl App {
    pub(crate) fn new(bucket: String) -> Self {
        App {
            bucket,
            focus: StoredFocus::new(Focus::Pattern),
            pattern: LineBox::default(),
            cache_bytes: 0,
            view: QueryView::default(),
        }
    }

    /// The control that has focus.
    pub(crate) fn focus(&self) -> Focus {
        self.focus.get(LimitShown::of(self.limit_box()))
    }

    /// The limit control, while it is shown.
    pub(crate) fn limit_box(&self) -> Option<&LimitBox> {
        self.view.limit_box(self.pattern.value())
    }
}
