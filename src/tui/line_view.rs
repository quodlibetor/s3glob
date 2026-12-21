//! What a text box shows of its line: the one decider for the bucket
//! prefix, the `…` markers, the visible text and the cursor's column.
//! ARCHITECTURE.md § TUI § The pattern box.

use ratatui::buffer::CellWidth as _;
use ratatui::style::{Style, Stylize as _};
use ratatui::text::{Line, Span};

/// The columns the glob keeps beside a long bucket name, cursor and markers
/// included. A date path and a file glob fit.
const MIN_TEXT: usize = 24;
/// The fewest columns that can show a character three columns wide, with the
/// cursor on it, between two markers.
const LEAST_TEXT: usize = 5;

/// Stands for what is hidden on its side.
const HIDDEN: &str = "…";
/// A bucket prefix with its end hidden.
const SHORT_END: &str = "…/";

/// One line of a text box.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LineView {
    /// `s3://bucket/`, cut to end in `…/` when it doesn't fit.
    prefix: String,
    /// Text before `text` is hidden, and a marker says so.
    before: bool,
    text: String,
    /// Text after `text` is hidden, and a marker says so.
    after: bool,
    /// The cursor's column, from the start of the line.
    cursor: usize,
}

impl LineView {
    /// `text`, with the cursor on its character number `cursor` (its length
    /// for the end), in a box `width` columns wide, after the prefix of
    /// `bucket` if there is one.
    ///
    /// The cursor is inside the box at any width but 0. Everything hidden is
    /// marked at any width of `LEAST_TEXT` columns and, with a bucket, two
    /// more for its shortened prefix.
    pub(crate) fn new(bucket: Option<&str>, text: &str, cursor: usize, width: usize) -> Self {
        let prefix = bucket.map_or_else(String::new, |bucket| prefix(bucket, width));
        let room = width.saturating_sub(columns(&prefix));
        let cells = Cells::new(text, cursor);
        let (before, shown, after) = cells.window(room);
        let left = columns(&prefix) + usize::from(before);
        // With no room for the cursor's own character it sits on a marker.
        let at = cells.cursor.min(shown.end);
        LineView {
            cursor: left + cells.width(shown.start..at),
            prefix,
            before,
            text: cells.symbols[shown].concat(),
            after,
        }
    }

    pub(crate) fn cursor(&self) -> usize {
        self.cursor
    }

    /// The line to draw, all but the text dim.
    pub(crate) fn line(&self) -> Line<'_> {
        let marker = |hidden: bool| if hidden { HIDDEN } else { "" }.dark_gray();
        Line::from(vec![
            self.prefix.as_str().dark_gray(),
            marker(self.before),
            Span::from(self.text.as_str()),
            marker(self.after),
        ])
    }
}

/// The columns ratatui draws `text` in. `unicode-width` alone gives fewer
/// for a halfwidth kana with a voiced mark.
fn columns(text: &str) -> usize {
    usize::from(text.cell_width())
}

/// The bucket's prefix in a box `width` columns wide: whole if that leaves
/// the text `MIN_TEXT` columns, else cut to leave them. In a box too narrow
/// for that it is `…/`, or nothing when even that would crowd out the text.
fn prefix(bucket: &str, width: usize) -> String {
    let whole = format!("s3://{bucket}/");
    let room = width.saturating_sub(MIN_TEXT);
    if columns(&whole) <= room {
        return whole;
    }
    if width < LEAST_TEXT + columns(SHORT_END) {
        return String::new();
    }
    let room = room.saturating_sub(columns(SHORT_END));
    let mut short = String::new();
    for c in whole.chars() {
        short.push(c);
        if columns(&short) > room {
            short.pop();
            break;
        }
    }
    short + SHORT_END
}

/// A text as it is drawn: one symbol a grapheme, split by the same rule the
/// terminal's cells are filled by.
struct Cells {
    symbols: Vec<String>,
    /// The cursor's symbol; `symbols.len()` at the end of the text.
    cursor: usize,
}

impl Cells {
    fn new(text: &str, cursor: usize) -> Self {
        // ratatui leaves control characters out, which would hide them
        // unmarked and shift the cursor.
        let text: String = text
            .chars()
            .map(|c| if c.is_control() { '\u{FFFD}' } else { c })
            .collect();
        let mut symbols: Vec<String> = Span::from(text)
            .styled_graphemes(Style::new())
            .map(|g| g.symbol.to_owned())
            .collect();
        let mut chars = 0;
        let cursor = symbols
            .iter()
            .position(|symbol| {
                chars += symbol.chars().count();
                chars > cursor
            })
            .unwrap_or(symbols.len());
        // Nor does it draw a character that takes no column.
        for symbol in &mut symbols {
            if columns(symbol) == 0 {
                *symbol = '\u{FFFD}'.to_string();
            }
        }
        Cells { symbols, cursor }
    }

    fn width(&self, range: std::ops::Range<usize>) -> usize {
        self.symbols[range].iter().map(|s| columns(s)).sum()
    }

    /// What `room` columns show: whether the start is hidden, the symbols
    /// shown, and whether the end is hidden. The start stays in view as long
    /// as the cursor does with it.
    fn window(&self, room: usize) -> (bool, std::ops::Range<usize>, bool) {
        let len = self.symbols.len();
        // At the end the cursor takes a column of its own.
        let end_cursor = usize::from(self.cursor == len);
        let past_cursor = (self.cursor + 1).min(len);
        for start in 0..=self.cursor {
            let left = usize::from(start > 0);
            if left + self.width(start..len) + end_cursor <= room {
                return (start > 0, start..len, false);
            }
            // The end is hidden, so its marker takes a column.
            let mut used = left + self.width(start..past_cursor) + 1;
            if past_cursor == len || used > room {
                continue;
            }
            let mut end = past_cursor;
            while end < len && used + self.width(end..end + 1) <= room {
                used += self.width(end..end + 1);
                end += 1;
            }
            return (start > 0, start..end, true);
        }
        // Not even the cursor's character fits between the markers it needs.
        let before = self.cursor > 0 && room > 1;
        (before, self.cursor..self.cursor, len > 0)
    }
}

#[cfg(test)]
mod tests;
