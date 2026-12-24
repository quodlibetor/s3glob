//! An open preview, drawn in the place of both lists (ARCHITECTURE.md § TUI §
//! Previewing a file), and how far its text is scrolled, which only the screen
//! knows.

use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Stylize as _;
use ratatui::text::Line;
use ratatui::widgets::{Block, Clear, Paragraph};

use super::line_view::Columns;
use super::render::{at_right_end, inside, wrapped};
use s3glob::app::look::{self, Look, Place, Wrapped};
use s3glob::app::scroll::{Move, Wheel};
use s3glob::app::status;

/// Closes the preview, in its top border.
const CLOSE: &str = " Close: Esc ";
/// The columns that the key has at the least beside [`CLOSE`], its spaces too.
const LEAST_KEY: usize = 6;

/// A preview's text in rows, and which are shown.
pub(crate) struct Scrolled {
    text: Wrapped,
    /// The width of its rows.
    width: usize,
    /// How many are shown.
    height: usize,
    /// Where the last scroll put the first row. A resize leaves it, or each width on the
    /// way of one would move the text to the start of a row, and so back.
    place: Option<Place>,
    /// The first that is shown: the one with `place`, or an earlier one if the rest
    /// don't fill the height.
    first: usize,
}

impl Scrolled {
    /// The text of `open` drawn in `area`, `None` while it has none, where `held` had
    /// it. A resize shows the character that the last scroll put first.
    ///
    /// `held` must be of the same preview: a new one has no text at first, and so
    /// drops what was held.
    pub(crate) fn check(held: Option<Self>, open: &Look, area: Rect) -> Option<Self> {
        let passage = open.passage()?;
        let inner = inside(area);
        let width = usize::from(inner.width);
        let height = usize::from(inner.height).saturating_sub(above(open, width).len());
        let mut scrolled = match held {
            Some(held) if held.width == width => held,
            held => Scrolled {
                text: passage.wrap(width, &Columns),
                width,
                height,
                place: held.and_then(|held| held.place),
                first: 0,
            },
        };
        scrolled.height = height;
        let first = scrolled
            .place
            .map_or(0, |place| scrolled.text.row_of(place));
        scrolled.first = scrolled.filling(first);
        Some(scrolled)
    }

    /// Apply a key's move. A page is what is shown.
    pub(crate) fn step(&mut self, step: Move) {
        let page = self.height.max(1);
        self.to(match step {
            Move::Up => self.first.saturating_sub(1),
            Move::Down => self.first + 1,
            Move::PageUp => self.first.saturating_sub(page),
            Move::PageDown => self.first + page,
            Move::Home => 0,
            Move::End => self.text.len(),
        });
    }

    pub(crate) fn wheel(&mut self, wheel: Wheel) {
        self.to(match wheel {
            Wheel::Up(rows) => self.first.saturating_sub(rows),
            Wheel::Down(rows) => self.first + rows,
        });
    }

    /// Scroll to the row `first`.
    fn to(&mut self, first: usize) {
        self.first = self.filling(first);
        self.place = self.text.place(self.first);
    }

    /// `first`, or the first of the last rows that fill the height.
    fn filling(&self, first: usize) -> usize {
        first.min(self.text.len().saturating_sub(self.height))
    }

    fn shown(&self) -> impl Iterator<Item = &str> {
        (self.first..)
            .take(self.height)
            .map_while(|row| self.text.row(row))
    }
}

/// Where [`CLOSE`] is, of a preview in `area`: nowhere on a terminal so narrow that
/// the key has no room beside it.
fn close_in(area: Rect) -> Option<Rect> {
    at_right_end(CLOSE, area, LEAST_KEY)
}

pub(crate) fn close_at(area: Rect, at: Position) -> bool {
    close_in(area).is_some_and(|close| close.contains(at))
}

/// The lines above a preview's text: what is said of the file, why it can't be shown
/// with what S3 said, and a blank one.
fn above(open: &Look, width: usize) -> Vec<Line<'static>> {
    let dim = |line: String| Line::from(line).dark_gray();
    let mut lines = Vec::new();
    if let Some(heading) = look::heading(open) {
        lines.extend(wrapped(&heading, width).into_iter().map(dim));
        lines.push(Line::default());
    }
    if let Some(refusal) = open.refusal() {
        let words = wrapped(look::refusal_words(refusal), width);
        lines.extend(words.into_iter().map(Line::from));
        // What a server sends is drawn as a key is: `wrapped` marks what it hides.
        if let Some(said) = refusal.said() {
            lines.extend(wrapped(said, width).into_iter().map(dim));
        }
    }
    lines
}

/// Draw `open` in `area`, in `block`, with its text as far as it is `scrolled`.
pub(crate) fn draw(
    frame: &mut Frame,
    open: &Look,
    scrolled: Option<&Scrolled>,
    block: Block,
    area: Rect,
) {
    let close = close_in(area);
    let taken = close.map_or(0, |close| usize::from(close.width));
    // Inside the corners, with a space on either side.
    let room = usize::from(area.width).saturating_sub(taken + 4);
    // A key's end says the most.
    let key = status::last_lines(open.key(), &Columns, room, 1).concat();
    let block = block.title(format!(" {key} "));
    let mut lines = above(open, usize::from(block.inner(area).width));
    if let Some(scrolled) = scrolled {
        lines.extend(scrolled.shown().map(|row| Line::from(row.to_owned())));
    }
    frame.render_widget(Clear, area);
    frame.render_widget(Paragraph::new(lines).block(block), area);
    if let Some(close) = close {
        frame.render_widget(CLOSE, close);
    }
}
