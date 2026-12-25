//! An open preview, drawn in the place of both lists (ARCHITECTURE.md § TUI §
//! Previewing a file), and how far its text or its list is scrolled, which only the screen
//! knows.

use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Stylize as _;
use ratatui::text::Line;
use ratatui::widgets::{Block, Clear, Paragraph};

use super::line_view::{Columns, columns};
use super::render::{at_right_end, inside, wrapped};
use s3glob::app::driver::Target;
use s3glob::app::look::{self, Look, Place, Row, Trouble, Wrapped};
use s3glob::app::scroll::{Move, Wheel};
use s3glob::app::state::App;
use s3glob::app::status;

/// The columns that the key has at the least beside [`close_words`], its spaces too.
const LEAST_KEY: usize = 6;

/// The words in the bottom border that open the sheet for the file.
const DOWNLOAD: &str = " Download: d ";
/// How much of the border stays at the right of what is offered.
const BESIDE_OFFERS: u16 = 2;

/// The columns of an entry's date and time, of its date alone, and of its size with much
/// space before it and with little.
const DATE_AND_TIME: usize = 20;
const DATE: usize = 10;
const SIZE: usize = 16;
const TIGHT_SIZE: usize = 10;
/// The columns between a size and a name.
const GAP: usize = 2;
/// How many columns a name has at the least while something else can give way.
const LEAST_NAME: usize = 20;

/// The rows of a preview's text or list, and which are shown.
pub(crate) struct Scrolled {
    rows: Rows,
    /// How many are shown.
    height: usize,
    /// The first that is shown: the one that the last scroll put there, or an earlier one
    /// if the rest don't fill the height.
    first: usize,
}

enum Rows {
    Text {
        text: Wrapped,
        /// The width of its rows.
        width: usize,
        /// Where the last scroll put the first row. A resize leaves it, or each width on
        /// the way of one would move the text to the start of a row, and so back.
        place: Option<Place>,
    },
    /// A list has one row for each entry, at every width.
    List {
        len: usize,
        /// The row that the last scroll put first.
        place: usize,
    },
}

impl Scrolled {
    /// The text or the list of `open` drawn in `area`, `None` while it has none, where
    /// `held` had it. A resize shows the character that the last scroll put first, and
    /// a list that has grown the same entry.
    ///
    /// `held` must be of the same preview: a new one has neither at first, and so
    /// drops what was held.
    pub(crate) fn check(held: Option<Self>, open: &Look, area: Rect) -> Option<Self> {
        let inner = inside(area);
        let width = usize::from(inner.width);
        let held = held.map(|held| held.rows);
        let (rows, first) = if let Some(entries) = open.entries() {
            let place = match held {
                Some(Rows::List { len: _, place }) => place,
                Some(Rows::Text { .. }) | None => 0,
            };
            let len = entries.len();
            (Rows::List { len, place }, place)
        } else {
            let passage = open.passage()?;
            let (text, place) = match held {
                Some(Rows::Text {
                    text,
                    width: as_wide,
                    place,
                }) if as_wide == width => (text, place),
                Some(Rows::Text { place, .. }) => (passage.wrap(width, &Columns), place),
                Some(Rows::List { .. }) | None => (passage.wrap(width, &Columns), None),
            };
            let first = place.map_or(0, |place| text.row_of(place));
            (Rows::Text { text, width, place }, first)
        };
        let mut scrolled = Scrolled {
            rows,
            height: usize::from(inner.height).saturating_sub(above(open, width).len()),
            first: 0,
        };
        scrolled.first = scrolled.filling(first);
        Some(scrolled)
    }

    /// How many rows there are.
    fn len(&self) -> usize {
        match &self.rows {
            Rows::Text { text, .. } => text.len(),
            Rows::List { len, place: _ } => *len,
        }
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
            Move::End => self.len(),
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
        match &mut self.rows {
            Rows::Text { text, place, .. } => *place = text.place(self.first),
            Rows::List { len: _, place } => *place = self.first,
        }
    }

    /// `first`, or the first of the last rows that fill the height.
    fn filling(&self, first: usize) -> usize {
        first.min(self.len().saturating_sub(self.height))
    }

    /// The rows of `open` that are shown, in `width`.
    fn shown(&self, open: &Look, width: usize) -> Vec<String> {
        let shown = (self.first..).take(self.height);
        match &self.rows {
            Rows::Text { text, .. } => {
                let rows = shown.map_while(|row| text.row(row));
                rows.map(str::to_owned).collect()
            }
            Rows::List { .. } => {
                let row = |row| open.entries()?.row(row, &Columns);
                shown.map_while(row).map(|it| entry(&it, width)).collect()
            }
        }
    }
}

/// How many columns an entry's date and its size have in rows of `width`. The name matters
/// the most: for it the time gives way first, then the date, then the space before the
/// size. The width alone decides, so all rows are aligned and stay so while the list
/// grows or is scrolled.
fn columns_in(width: usize) -> (usize, usize) {
    [(DATE_AND_TIME, SIZE), (DATE, SIZE), (0, SIZE)]
        .into_iter()
        .find(|(date, size)| date + size + GAP + LEAST_NAME <= width)
        .unwrap_or((0, TIGHT_SIZE))
}

/// An entry of a list, on one line: the end of a name says the most.
fn entry(row: &Row, width: usize) -> String {
    let Row { date, size, name } = row;
    let (for_date, for_size) = columns_in(width);
    let date = match for_date {
        0 => "",
        DATE => date.split_once('T').map_or("", |(date, _)| date),
        _ => date,
    };
    let before = format!("{date:for_date$}{size:>for_size$}{:GAP$}", "");
    let room = width.saturating_sub(columns(&before));
    before + &status::last_lines(name, &Columns, room, 1).concat()
}

/// What Esc does, in the top border.
fn close_words(open: &Look) -> &'static str {
    if open.is_asked() {
        " Stop: Esc "
    } else {
        " Close: Esc "
    }
}

/// Where [`close_words`] are, of a preview in `area`: nowhere on a terminal so narrow
/// that the key has no room beside them.
fn close_in(open: &Look, area: Rect) -> Option<Rect> {
    at_right_end(close_words(open), area, LEAST_KEY)
}

/// What the preview `open` in `area` offers, in its bottom border: the words, where they
/// are, and what a click on them is. Reading on gives way first where they have no room
/// beside each other and `beside` columns: the keys work all the same.
fn offers_in(open: &Look, area: Rect, beside: usize) -> Vec<(String, Rect, Target)> {
    let look::Offers { read_on, download } = look::offers(open);
    let read_on = read_on.map(|what| (format!(" {what}: Ctrl-R "), Target::ReadOn));
    let download = download.map(|by| {
        let words = match by {
            look::DownloadBy::KeyOrClick => DOWNLOAD,
            look::DownloadBy::Click => " Download ",
        };
        (words.to_owned(), Target::DownloadLooked)
    });
    let Some(mut border) = area.rows().next_back() else {
        return Vec::new();
    };
    border.width = border.width.saturating_sub(BESIDE_OFFERS);
    let mut offered = Vec::new();
    for (words, target) in download.into_iter().chain(read_on) {
        // A bit of the border stays, to tell each from what is beside it.
        let Some(place) = at_right_end(&words, border, beside + 1) else {
            break;
        };
        border.width = place.x.saturating_sub(border.x);
        offered.push((words, place, target));
    }
    offered
}

/// The hints for what `open` in `area` offers and has no room for in its border: with
/// their sizes where `width` columns have room for these and `others` too.
pub(crate) fn hints(
    app: &App,
    open: &Look,
    area: Rect,
    beside: usize,
    others: usize,
    width: usize,
) -> Vec<String> {
    let named = offers_in(open, area, beside);
    let mut hints = status::offer_hints(app);
    hints.retain(|hint| !named.iter().any(|(_, _, target)| *target == hint.target));
    let full: Vec<String> = hints.iter().map(ToString::to_string).collect();
    let taken: usize = full
        .iter()
        .map(|hint| columns(hint) + columns(status::SEPARATOR))
        .sum();
    if taken + others <= width {
        full
    } else {
        hints.iter().map(|hint| hint.short.to_owned()).collect()
    }
}

/// Which control of the preview in `area` is at `at`. `beside` is what
/// [`offers_in`] says.
pub(crate) fn control_at(open: &Look, area: Rect, beside: usize, at: Position) -> Option<Target> {
    if close_in(open, area).is_some_and(|close| close.contains(at)) {
        return Some(Target::CloseLook);
    }
    let mut offered = offers_in(open, area, beside).into_iter();
    offered
        .find(|(_, place, _)| place.contains(at))
        .map(|(_, _, target)| target)
}

/// The lines above a preview's text or list: what is said of the file, why there is not
/// more of it, with what S3 said, and a blank one.
fn above(open: &Look, width: usize) -> Vec<Line<'static>> {
    let dim = |line: String| Line::from(line).dark_gray();
    let mut lines = Vec::new();
    if let Some(heading) = look::heading(open) {
        lines.extend(wrapped(&heading, width).into_iter().map(dim));
        lines.push(Line::default());
    }
    let Trouble { words, said } = open.trouble();
    if let Some(words) = words {
        lines.extend(wrapped(words, width).into_iter().map(Line::from));
    }
    // What a server sends is drawn as a key is: `wrapped` marks what it hides.
    if let Some(said) = said {
        lines.extend(wrapped(said, width).into_iter().map(dim));
    }
    let is_under = open.entries().is_some() || open.passage().is_some();
    if is_under && (words.is_some() || said.is_some()) {
        lines.push(Line::default());
    }
    lines
}

/// Draw `open` in `area`, in `block`, with its text as far as it is `scrolled`. The
/// block has `beside` columns of its own in the bottom border.
pub(crate) fn draw(
    frame: &mut Frame,
    open: &Look,
    scrolled: Option<&Scrolled>,
    block: Block,
    beside: usize,
    area: Rect,
) {
    let close = close_in(open, area);
    let taken = close.map_or(0, |close| usize::from(close.width));
    // Inside the corners, with a space on either side.
    let room = usize::from(area.width).saturating_sub(taken + 4);
    // A key's end says the most.
    let key = status::last_lines(open.key(), &Columns, room, 1).concat();
    let block = block.title(format!(" {key} "));
    let width = usize::from(block.inner(area).width);
    let mut lines = above(open, width);
    if let Some(scrolled) = scrolled {
        lines.extend(scrolled.shown(open, width).into_iter().map(Line::from));
    }
    frame.render_widget(Clear, area);
    frame.render_widget(Paragraph::new(lines).block(block), area);
    if let Some(close) = close {
        frame.render_widget(close_words(open), close);
    }
    for (words, place, _) in offers_in(open, area, beside) {
        frame.render_widget(words, place);
    }
}
