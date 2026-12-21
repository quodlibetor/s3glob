//! Draws [`App`]. Reads state only; the words come from `status`.
//!
//! ```text
//! ┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓┌──────────┐
//! ┃ s3://bucket/glob                             ┃│ Download │
//! ┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
//! ┌ Results ─────────────────────────┐┌ History ─────────────┐
//! │                                  ││ No queries yet       │
//! └──────────────────────────────────┘└──────────────────────┘
//! ┌ s3://bucket ───────────────────────────────────────────────┐
//! │ type a glob                    cache 0 B · not listed yet  │
//! │ key hints                                                  │
//! └────────────────────────────────────────────────────────────┘
//! ```
//!
//! While the limit control is shown it sits between the pattern box and the
//! Download button, in columns the pattern box gives up.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::style::{Color, Modifier, Style, Stylize as _};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph};

use super::driver::QueryView;
use super::input::{self, Pane};
use super::limit::LimitBox;
use super::line_edit::LineBox;
use super::line_view::{LineView, columns, graphemes};
use super::scroll::Window;
use super::select::{Selection, runs};
use super::state::{App, Focus, LimitShown};
use super::status;
use crate::session::ListedAt;

/// The pattern row's height: a border, one line of text, a border. The
/// Download button is the same height so it adds no row.
const PATTERN_HEIGHT: u16 = 3;
const DOWNLOAD_WIDTH: u16 = 12;
/// Fits both borders' words for a limit of nine digits.
const LIMIT_WIDTH: u16 = 22;
const HISTORY_WIDTH: u16 = 40;
/// The status block: a border, the status line, the key hints, a border.
const STATUS_HEIGHT: u16 = 4;

/// Where each control is drawn.
pub(crate) struct Areas {
    pub(crate) pattern: Rect,
    /// The limit control, empty while it is hidden.
    pub(crate) limit: Rect,
    pub(crate) download: Rect,
    pub(crate) results: Rect,
    pub(crate) history: Rect,
    pub(crate) status: Rect,
}

impl Areas {
    /// The control whose area, border included, `at` is in; `None` on the
    /// status block. A hidden limit control has no cell.
    pub(crate) fn control_at(&self, at: Position) -> Option<Focus> {
        let Areas {
            pattern,
            limit,
            download,
            results,
            history,
            status: _,
        } = *self;
        [
            (pattern, Focus::Pattern),
            (limit, Focus::Limit),
            (download, Focus::Download),
            (results, Focus::Results),
            (history, Focus::History),
        ]
        .into_iter()
        .find_map(|(area, control)| area.contains(at).then_some(control))
    }

    pub(crate) fn pane(&self, pane: Pane) -> Rect {
        match pane {
            Pane::Results => self.results,
            Pane::History => self.history,
        }
    }
}

/// The screen's geometry: the one decider, for drawing, and for the
/// driver's pane heights and the mouse.
pub(crate) fn layout(area: Rect, limit: LimitShown) -> Areas {
    let [top, middle, status] = Layout::vertical([
        Constraint::Length(PATTERN_HEIGHT),
        Constraint::Fill(1),
        Constraint::Length(STATUS_HEIGHT),
    ])
    .areas(area);
    let limit_width = match limit {
        LimitShown::Yes => LIMIT_WIDTH,
        LimitShown::No => 0,
    };
    let [pattern, limit, download] = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Length(limit_width),
        Constraint::Length(DOWNLOAD_WIDTH),
    ])
    .areas(top);
    let [results, history] =
        Layout::horizontal([Constraint::Fill(1), Constraint::Length(HISTORY_WIDTH)]).areas(middle);
    Areas {
        pattern,
        limit,
        download,
        results,
        history,
        status,
    }
}

/// The part of a pane's area inside its border.
pub(crate) fn inside(pane: Rect) -> Rect {
    Block::bordered().inner(pane)
}

/// The rows one item of `pane` takes: a match one, an entry its glob and
/// its state.
pub(crate) fn rows_each(pane: Pane) -> u16 {
    match pane {
        Pane::Results => 1,
        Pane::History => 2,
    }
}

/// The capacity in items, rounded down, of `pane` drawn in `area`.
pub(crate) fn pane_height(pane: Pane, area: Rect) -> usize {
    usize::from(inside(area).height / rows_each(pane))
}

/// An item's line: what is before its text, which can't be selected, and
/// the text, which can.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shown {
    /// A match's date and size columns; empty for an entry.
    pub(crate) lead: String,
    /// A match's key or an entry's glob, whole. A character that would not
    /// be drawn is a mark in it, so all of it can be seen; a line break is
    /// one of those.
    pub(crate) text: String,
}

/// The items in `pane`'s window, `height` items high: the one source of
/// their text, for drawing and for selecting.
pub(crate) fn shown(view: &QueryView, pane: Pane, height: usize) -> Vec<Shown> {
    let marked = |text: &str| graphemes(text).into_iter().map(|g| g.symbol).collect();
    match pane {
        Pane::Results => {
            let Some(rows) = view.rows() else {
                return Vec::new();
            };
            let window = rows.scroll().window(rows.items().len(), height);
            let sizes = crate::decimal_format();
            rows.items()[window.items()]
                .iter()
                .map(|item| {
                    let crate::MatchColumns { date, size, key } = crate::match_columns(item, sizes);
                    Shown {
                        lead: format!("{:>20}  {size:>7}  ", date.unwrap_or_default()),
                        text: marked(key),
                    }
                })
                .collect()
        }
        Pane::History => {
            let window = view.history_scroll().window(view.history().len(), height);
            view.history()[window.items()]
                .iter()
                .map(|entry| Shown {
                    lead: String::new(),
                    text: marked(entry.glob()),
                })
                .collect()
        }
    }
}

/// `item` as a line `width` columns wide, a text that doesn't fit ending in
/// `…`. It is reversed while the item is `selected`, and the characters
/// numbered in `highlight`, the text selected with the mouse, the other way
/// round.
fn item_line(
    item: &Shown,
    width: u16,
    selected: bool,
    highlight: Option<(usize, usize)>,
) -> Line<'static> {
    let Shown { lead, text } = item;
    let mut spans = vec![Span::from(lead.clone())];
    let (from, to) = highlight.unwrap_or_default();
    for run in runs(text, usize::from(width).saturating_sub(columns(lead))) {
        let span = Span::from(run.symbol);
        spans.push(if from <= run.first && run.last < to {
            if selected {
                span.not_reversed()
            } else {
                span.reversed()
            }
        } else {
            span
        });
    }
    let line = Line::from(spans);
    if selected { line.reversed() } else { line }
}

/// The highlighted characters of each of the pane's lines. A frame of a size
/// the driver hasn't been told of has none: other lines may be in it.
fn highlights(view: &QueryView, pane: Pane, screen: Rect) -> Vec<(usize, usize, usize)> {
    view.selection()
        .filter(|selection| selection.pane() == pane && view.size() == Size::from(screen))
        .map(Selection::highlight)
        .unwrap_or_default()
}

fn highlight_of(highlights: &[(usize, usize, usize)], line: usize) -> Option<(usize, usize)> {
    highlights
        .iter()
        .find_map(|&(at, from, to)| (at == line).then_some((from, to)))
}

pub(crate) fn draw(frame: &mut Frame, app: &App, now: ListedAt) {
    let limit_box = app.limit_box();
    let Areas {
        pattern,
        limit,
        download,
        results,
        history,
        status: bottom,
    } = layout(frame.area(), LimitShown::of(limit_box));

    draw_pattern(frame, app, pattern);
    if let Some(limit_box) = limit_box {
        draw_limit(frame, app, limit_box, limit);
    }
    draw_download(frame, app, download);
    draw_results(frame, app, results);
    draw_history(frame, app, now, history);
    draw_status(frame, app, now, bottom);
}

/// The rows, as `ls` shows them; dim while they are an earlier query's.
/// The window comes from the rows' scroll; the rows below it are counted
/// on the last line.
fn draw_results(frame: &mut Frame, app: &App, area: Rect) {
    let (title, dim) = status::results_title(app);
    let focused = app.focus() == Focus::Results;
    let block = control_block(focused).title(title);
    let Some(rows) = app.view.rows() else {
        frame.render_widget(
            Paragraph::new(format!("Type a glob to list s3://{}/", app.bucket).dark_gray())
                .block(block),
            area,
        );
        return;
    };
    let scroll = rows.scroll();
    let height = pane_height(Pane::Results, area);
    let Window { offset, more, .. } = scroll.window(rows.items().len(), height);
    let highlights = highlights(&app.view, Pane::Results, frame.area());
    let width = inside(area).width;
    let mut lines: Vec<Line> = shown(&app.view, Pane::Results, height)
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let selected = focused && offset + i == scroll.selected;
            item_line(item, width, selected, highlight_of(&highlights, i))
        })
        .collect();
    if more > 0 {
        lines.push(Line::from(format!("… and {more} more")).dark_gray());
    }
    let mut paragraph = Paragraph::new(lines).block(block);
    if dim {
        paragraph = paragraph.dark_gray();
    }
    frame.render_widget(paragraph, area);
}

/// The session's history, newest first, two lines an entry; the entries
/// below the window are counted on the last line.
fn draw_history(frame: &mut Frame, app: &App, now: ListedAt, area: Rect) {
    let focused = app.focus() == Focus::History;
    let block = control_block(focused).title(" History ");
    let entries = app.view.history();
    if entries.is_empty() {
        frame.render_widget(
            Paragraph::new("No queries yet".dark_gray()).block(block),
            area,
        );
        return;
    }
    let scroll = app.view.history_scroll();
    let height = pane_height(Pane::History, area);
    let window = scroll.window(entries.len(), height);
    let Window { offset, more, .. } = window;
    let highlights = highlights(&app.view, Pane::History, frame.area());
    let width = inside(area).width;
    let items = shown(&app.view, Pane::History, height);
    let mut lines: Vec<Line> = Vec::with_capacity(2 * items.len() + 1);
    for (i, (item, entry)) in items.iter().zip(&entries[window.items()]).enumerate() {
        let selected = focused && offset + i == scroll.selected;
        let state = Line::from(status::history_state(entry, now)).dark_gray();
        lines.push(item_line(
            item,
            width,
            selected,
            highlight_of(&highlights, i),
        ));
        lines.push(if selected { state.reversed() } else { state });
    }
    if more > 0 {
        lines.push(Line::from(format!("… and {more} older")).dark_gray());
    }
    frame.render_widget(Paragraph::new(lines).block(block), area);
}

/// A control's frame: thick and coloured while it has focus, so focus is
/// visible without colour too.
fn control_block(focused: bool) -> Block<'static> {
    if focused {
        Block::bordered()
            .border_type(BorderType::Thick)
            .border_style(Style::new().fg(Color::Cyan))
    } else {
        Block::bordered()
    }
}

fn draw_pattern(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus() == Focus::Pattern;
    let block = control_block(focused).title(" Pattern ");
    let bucket = Some(app.bucket.as_str());
    draw_line_box(frame, block, bucket, &app.pattern, focused, area);
}

fn draw_limit(frame: &mut Frame, app: &App, limit: &LimitBox, area: Rect) {
    let focused = app.focus() == Focus::Limit;
    let (above, below) = status::limit_words(limit);
    let block = control_block(focused)
        .title(format!(" {above} "))
        .title_bottom(format!(" {below} "));
    draw_line_box(frame, block, None, limit.text(), focused, area);
}

/// A text box in `block`, after the prefix of `bucket`, and the cursor
/// while it is `focused`.
fn draw_line_box(
    frame: &mut Frame,
    block: Block,
    bucket: Option<&str>,
    text: &LineBox,
    focused: bool,
    area: Rect,
) {
    let inner = block.inner(area);
    let view = LineView::new(
        bucket,
        text.value(),
        text.cursor(),
        usize::from(inner.width),
    );
    frame.render_widget(Paragraph::new(view.line()).block(block), area);
    if focused && inner.width > 0 {
        let cursor = u16::try_from(view.cursor()).unwrap_or(u16::MAX);
        frame.set_cursor_position(Position::new(inner.x.saturating_add(cursor), inner.y));
    }
}

/// Always a Download button. Disabled until downloads are wired.
fn draw_download(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus() == Focus::Download;
    let mut label = Style::new().fg(Color::DarkGray);
    if focused {
        label = label.add_modifier(Modifier::BOLD);
    }
    frame.render_widget(
        Paragraph::new(Span::styled("Download", label))
            .centered()
            .block(control_block(focused)),
        area,
    );
}

fn draw_status(frame: &mut Frame, app: &App, now: ListedAt, area: Rect) {
    let block = Block::bordered().title(format!(" s3://{} ", app.bucket));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let [status, hints] =
        Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(inner);
    let (left, right) = status::words(&status::line(app, now));
    let [left_area, right_area] = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Length(u16::try_from(right.chars().count()).unwrap_or(u16::MAX)),
    ])
    .areas(status);
    frame.render_widget(Paragraph::new(left), left_area);
    frame.render_widget(Paragraph::new(right).right_aligned(), right_area);
    if let Some(notice) = app.view.selection().and_then(Selection::notice) {
        frame.render_widget(Paragraph::new(status::copy_words(notice)), hints);
        return;
    }
    let hint = input::hints(app.focus(), LimitShown::of(app.limit_box()))
        .iter()
        .map(|hint| hint.words)
        .collect::<Vec<_>>()
        .join(" · ");
    frame.render_widget(Paragraph::new(hint.dark_gray()), hints);
}
