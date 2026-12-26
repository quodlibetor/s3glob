//! The options in cells: the line under the box, and the fields in the rows that
//! `start::flow` gives them. Each has a gap before it, whose second cell marks
//! what has the keys.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Style, Stylize as _};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use super::super::line_view::{Columns, LineView, columns};
use super::ARROW_WIDTH;
use s3glob::app::line_edit::LineBox;
use s3glob::app::start::{self, Field, Start, StartFocus, Target, Turn};
use s3glob::app::status;

const GAP: usize = 2;
/// Brackets around so many characters.
const REGION_BOX: usize = 15 + 2;
const LEAST_ENDPOINT_BOX: usize = 20 + 2;
/// Its character, and the cursor after it.
const DELIMITER_BOX: usize = 2 + 2;

/// Where the options are drawn, in as many rows as they were given.
#[derive(Debug, Clone, Default)]
pub(super) struct Options {
    /// The name, and closed what is said after it.
    line: Rect,
    /// Each with the gap before it.
    fields: Vec<(Field, Rect)>,
}

/// The columns of the options' name, with the gap before it.
fn name_width() -> usize {
    GAP + 2 + columns(status::OPTIONS)
}

/// The columns of what is before a field's value.
fn before_value(field: Field) -> usize {
    GAP + columns(status::field_label(field)) + 1
}

/// The columns that a field needs of rows that are `whole` wide, as
/// [`start::flow`] asks.
fn width(field: Field, whole: usize) -> usize {
    let choices = status::field_choices(field).iter();
    let widest = choices.map(|words| columns(words)).max().unwrap_or(0);
    before_value(field)
        + match field {
            Field::Endpoint => name_width() + start::least_endpoint(whole, LEAST_ENDPOINT_BOX),
            Field::Region => REGION_BOX,
            Field::Delimiter => DELIMITER_BOX,
            Field::BucketIn | Field::CrossDelim => 2 * usize::from(ARROW_WIDTH) + widest,
        }
}

/// The rows that the options take of a screen that is `whole` wide: the fields
/// in each, and none on a closed line.
pub(super) fn rows(start: &Start, whole: u16) -> Vec<Vec<Field>> {
    if !start.shows_fields() {
        return vec![Vec::new()];
    }
    let whole = whole.into();
    start::flow(whole, |field| width(field, whole))
}

/// Those of `rows` that `room` is enough for. The one with the keys goes last,
/// and before it the line's, which is the first.
pub(super) fn kept(start: &Start, rows: Vec<Vec<Field>>, room: u16) -> Vec<Vec<Field>> {
    let has_keys = |row: &Vec<Field>| {
        let mut fields = row.iter();
        fields.any(|field| start.focus() == StartFocus::Field(*field))
    };
    let keys = rows.iter().position(has_keys);
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by_key(|row| (Some(*row) != keys, *row));
    order.truncate(room.into());
    let rows = rows.into_iter().enumerate();
    let rows = rows.filter(|(row, _)| order.contains(row));
    rows.map(|(_, fields)| fields).collect()
}

fn cells(width: usize) -> u16 {
    u16::try_from(width).unwrap_or(u16::MAX)
}

impl Options {
    /// Those of `rows` in `area`, which has a line for each.
    pub(super) fn placed(rows: &[Vec<Field>], area: Rect) -> Self {
        let mut options = Options::default();
        let whole = usize::from(area.width);
        for (fields, row) in rows.iter().zip(area.rows()) {
            if fields.is_empty() {
                options.line = row;
            }
            let part = |from: usize, width: usize| {
                let x = row.x.saturating_add(cells(from));
                let width = cells(width);
                Rect { x, width, ..row }.intersection(row)
            };
            let used: usize = fields.iter().map(|field| width(*field, whole)).sum();
            let mut from = 0;
            for field in fields {
                let mut width = width(*field, whole);
                if *field == Field::Endpoint {
                    // It takes what its row has left.
                    width = width + whole.saturating_sub(used) - name_width();
                    options.line = part(from, name_width());
                    from += name_width();
                }
                options.fields.push((*field, part(from, width)));
                from += width;
            }
        }
        options
    }

    pub(super) fn target(&self, at: Position) -> Option<Target> {
        if self.line.contains(at) {
            return Some(Target::Options);
        }
        let mut fields = self.fields.iter();
        let (field, area) = fields.find(|(_, area)| area.contains(at))?;
        let field = *field;
        if field.text_box().is_some() {
            return Some(Target::Field(field));
        }
        let [_, left, _, right] = parts(field, *area);
        Some(if left.contains(at) {
            Target::Turn(field, Turn::Previous)
        } else if right.contains(at) {
            Target::Turn(field, Turn::Next)
        } else {
            Target::Field(field)
        })
    }

    pub(super) fn draw(&self, frame: &mut Frame, start: &Start) {
        let style = if start.is_connecting() {
            Style::new().dark_gray()
        } else {
            Style::new()
        };
        let mark = |focus| if start.has_keys(focus) { " >" } else { "  " };
        let arrow = if start.shows_fields() { "▾" } else { "▸" };
        let name = format!("{}{arrow} {}", mark(StartFocus::Options), status::OPTIONS);
        let room = usize::from(self.line.width).saturating_sub(name_width() + GAP);
        let (words, changed) = status::options_words(start, &Columns, room);
        let words = Span::from(words);
        let words = if changed { words } else { words.dark_gray() };
        let line = Line::from(vec![name.into(), "  ".into(), words]);
        frame.render_widget(Paragraph::new(line).style(style), self.line);
        for (field, area) in &self.fields {
            let label = status::field_label(*field);
            let label = format!("{}{label} ", mark(StartFocus::Field(*field)));
            let [before, left, value, right] = parts(*field, *area);
            frame.render_widget(Paragraph::new(label).style(style), before);
            let edges = match field.text_box() {
                Some(text_box) => {
                    let has_keys = start.has_keys(StartFocus::Field(*field));
                    let empty = status::field_empty(start, *field);
                    draw_text(
                        frame,
                        start.text_of(text_box),
                        &empty,
                        has_keys,
                        value,
                        style,
                    );
                    ["[", "]"]
                }
                None => {
                    let words = Paragraph::new(status::field_words(start, *field));
                    frame.render_widget(words.centered().style(style), value);
                    ["◂ ", " ▸"]
                }
            };
            for (edge, area) in edges.into_iter().zip([left, right]) {
                frame.render_widget(Paragraph::new(edge).style(style), area);
            }
        }
    }
}

/// What is before the value, its left edge or arrow, the value and its right one.
fn parts(field: Field, area: Rect) -> [Rect; 4] {
    let edge = match field.text_box() {
        Some(_) => 1,
        None => ARROW_WIDTH,
    };
    Layout::horizontal([
        Constraint::Length(cells(before_value(field))),
        Constraint::Length(edge),
        Constraint::Fill(1),
        Constraint::Length(edge),
    ])
    .areas(area)
}

/// The text of a field, or the start of `empty` while it has none, and the
/// cursor while it has the keys. No key of a terminal selects a part of one.
fn draw_text(
    frame: &mut Frame,
    text: &LineBox,
    empty: &str,
    has_keys: bool,
    area: Rect,
    style: Style,
) {
    if text.value().is_empty() {
        let view = LineView::new(None, empty, 0, area.width.into());
        frame.render_widget(Paragraph::new(view.line()).dark_gray(), area);
    } else {
        let view = LineView::new(None, text.value(), text.cursor(), area.width.into());
        let line = match text.selected_text() {
            Some(_) => view.line().reversed(),
            None => view.line(),
        };
        frame.render_widget(Paragraph::new(line).style(style), area);
    }
    if has_keys && !area.is_empty() {
        let view = LineView::new(None, text.value(), text.cursor(), area.width.into());
        let x = area.x.saturating_add(cells(view.cursor()));
        frame.set_cursor_position(Position::new(x, area.y));
    }
}
