//! What the TUI shows and where focus is. Rendering reads it; input and
//! the driver change it.

use tui_input::Input;

use super::driver::QueryView;

/// The control that keys go to. Tab and the arrow keys move it; the
/// rendered control draws a thick border while it has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Focus {
    /// The glob pattern box: printable keys edit the pattern.
    Pattern,
    /// The Download button beside the pattern box.
    Download,
}

impl Focus {
    /// The next control in Tab order. With two controls, Shift-Tab's order
    /// is the same.
    pub(crate) fn next(self) -> Self {
        match self {
            Focus::Pattern => Focus::Download,
            Focus::Download => Focus::Pattern,
        }
    }
}

pub(crate) struct App {
    /// The bucket every pattern is matched in.
    pub(crate) bucket: String,
    pub(crate) focus: Focus,
    /// The glob, relative to the bucket.
    pub(crate) pattern: Input,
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
            pattern: Input::default(),
            cache_bytes: 0,
            view: QueryView::default(),
        }
    }
}
