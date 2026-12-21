//! What the TUI shows and where focus is. Rendering reads it; input and
//! the driver change it.

use super::driver::QueryView;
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
    /// The results pane: keys move its selection.
    Results,
    /// The history pane: keys select, recall and re-run past queries.
    History,
}

impl Focus {
    /// Every control, in Tab order.
    #[cfg(test)]
    pub(crate) const ALL: [Focus; 4] = [
        Focus::Pattern,
        Focus::Download,
        Focus::Results,
        Focus::History,
    ];

    /// The next control in Tab order: left to right, top to bottom.
    pub(crate) fn next(self) -> Self {
        match self {
            Focus::Pattern => Focus::Download,
            Focus::Download => Focus::Results,
            Focus::Results => Focus::History,
            Focus::History => Focus::Pattern,
        }
    }

    /// The previous control: Shift-Tab, which undoes `next`.
    pub(crate) fn prev(self) -> Self {
        match self {
            Focus::Pattern => Focus::History,
            Focus::Download => Focus::Pattern,
            Focus::Results => Focus::Download,
            Focus::History => Focus::Results,
        }
    }
}

pub(crate) struct App {
    /// The bucket every pattern is matched in.
    pub(crate) bucket: String,
    pub(crate) focus: Focus,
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
            focus: Focus::Pattern,
            pattern: LineBox::default(),
            cache_bytes: 0,
            view: QueryView::default(),
        }
    }
}
