//! Draws [`App`] and the text selected in it. Reads state only; the words come from `status`.
//!
//! ```text
//! ┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓┌──────────┐
//! ┃ s3://bucket/glob                             ┃│ Download │
//! ┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
//! ┌ Results ─────────────────────────┐┌ History ─────────────┐
//! │                                  ││ No queries yet       │
//! └──────────────────────────────────┘└──────────────────────┘
//! ┌ s3://bucket · settings ──────────────────── ◂ Back: Ctrl-O ┐
//! │ type a glob                    cache 0 B · not listed yet  │
//! │ key hints                                                  │
//! └────────────────────────────────────────────────────────────┘
//! ```
//!
//! While the limit control is shown it sits between the pattern box and the
//! Download button, in columns the pattern box gives up. The open download
//! sheet is drawn in the results' place, and an open preview in both lists'.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::style::{Color, Style, Stylize as _};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph};

use super::help::{self, Help};
use super::line_view::{Columns, LineView, columns, graphemes};
use super::look::{self, Scrolled};
use super::select::{Selection, copy_words, runs};
use crate::session::ListedAt;
use s3glob::app::downloads;
use s3glob::app::driver::{HistoryItem, QueryView, ResultsRow};
use s3glob::app::input::{Pane, Says};
use s3glob::app::limit::LimitBox;
use s3glob::app::line_edit::LineBox;
use s3glob::app::scroll::Window;
use s3glob::app::sheet::{self, Field, Sheet};
use s3glob::app::state::{App, Focus, LimitShown};
use s3glob::app::status::{self, LimitWords, StatusWords};
use s3glob::columns::{MatchColumns, decimal_format, match_columns, object_columns};

/// The pattern row's height: a border, one line of text, a border. The
/// Download button is the same height so it adds no row.
const PATTERN_HEIGHT: u16 = 3;
const DOWNLOAD_WIDTH: u16 = 12;
/// Fits both borders' words for a limit of nine digits.
const LIMIT_WIDTH: u16 = 22;
const HISTORY_WIDTH: u16 = 40;
/// The results' mark column: `*` on a marked row, and a space.
const MARK_WIDTH: u16 = 2;
/// The status block: a border, the status line, the key hints, a border.
const STATUS_HEIGHT: u16 = 4;
/// Goes back to the start screen, in the status block's top border.
const BACK: &str = " ◂ Back: Ctrl-O ";
/// Previews the selected row, in the results' bottom border.
const PREVIEW: &str = " Preview: p ";
/// What the bucket's name has at the least, beside [`BACK`].
const LEAST_NAME: u16 = 12;

/// What a cell can be a part of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Control {
    Focus(Focus),
    /// It never has the keys.
    Back,
}

/// Where each control is drawn.
pub(crate) struct Areas {
    pub(crate) pattern: Rect,
    /// The limit control, empty while it is hidden.
    pub(crate) limit: Rect,
    pub(crate) download: Rect,
    pub(crate) results: Rect,
    pub(crate) history: Rect,
    pub(crate) status: Rect,
    /// [`BACK`], in the status block's border: empty on a terminal so narrow
    /// that the bucket's name has no room beside it.
    pub(crate) back: Rect,
}

impl Areas {
    /// The control whose area, border included, `at` is in; `None` on the
    /// rest of the status block. A hidden limit control has no cell.
    pub(crate) fn control_at(&self, at: Position) -> Option<Control> {
        let Areas {
            pattern,
            limit,
            download,
            results,
            history,
            status: _,
            back,
        } = *self;
        [
            (pattern, Control::Focus(Focus::Pattern)),
            (limit, Control::Focus(Focus::Limit)),
            (download, Control::Focus(Focus::Download)),
            (results, Control::Focus(Focus::Results)),
            (history, Control::Focus(Focus::History)),
            (back, Control::Back),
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

    /// What an open preview or the help takes: the place of both lists.
    pub(crate) fn look(&self) -> Rect {
        self.results.union(self.history)
    }
}

/// The screen's geometry: the one decider, for drawing, and for the pane
/// heights the driver is told and the mouse.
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
        back: back_in(status),
    }
}

/// Where [`BACK`] is in the status block's top border: before its right corner.
fn back_in(status: Rect) -> Rect {
    let width = u16::try_from(columns(BACK)).unwrap_or(u16::MAX);
    // The corners, and the space on either side of the name.
    if status.height == 0 || status.width < width + LEAST_NAME + 4 {
        return Rect::ZERO;
    }
    Rect {
        x: status.right() - 1 - width,
        y: status.y,
        width,
        height: 1,
    }
}

/// `words` at the right end of a frame's border, whose line is the top one of
/// `border`, when that has `beside` columns more between its corners.
pub(super) fn at_right_end(words: &str, border: Rect, beside: usize) -> Option<Rect> {
    let width = columns(words);
    if border.height == 0 || usize::from(border.width) < width + beside + 2 {
        return None;
    }
    let width = u16::try_from(width).ok()?;
    Some(Rect {
        x: border.right() - 1 - width,
        width,
        height: 1,
        ..border
    })
}

/// Where [`PREVIEW`] is in the bottom border of the results, drawn in `area`:
/// `None` while there is nothing for it to preview, and where the marks' count
/// leaves it no room.
pub(crate) fn preview_in(app: &App, area: Rect) -> Option<Rect> {
    if !app.offers_look() {
        return None;
    }
    // A bit of the border stays, to tell the two apart.
    let beside = marks_title(app).map_or(0, |marks| columns(&marks) + 1);
    let bottom = area.rows().next_back()?;
    at_right_end(PREVIEW, bottom, beside)
}

/// Which answer `at` is on, of the question on the status line, whose block is in
/// `area`. The words between the answers are none.
pub(crate) fn answer_at(app: &App, area: Rect, at: Position) -> Option<Says> {
    let inside = inside(area);
    let line = Rect {
        height: 1,
        ..inside
    }
    .intersection(inside);
    let words = status::question(app)?;
    if !line.contains(at) {
        return None;
    }
    let mut from = usize::from(line.x);
    for (words, says) in words.parts() {
        let to = from + columns(&words);
        if (from..to).contains(&usize::from(at.x)) {
            return says;
        }
        from = to + columns(status::SEPARATOR);
    }
    None
}

/// The part of a pane's area inside its border.
pub(crate) fn inside(pane: Rect) -> Rect {
    Block::bordered().inner(pane)
}

/// Whether `at` is in the mark column of `pane` drawn in `area`. Only the
/// results have one.
pub(crate) fn in_mark_column(pane: Pane, area: Rect, at: Position) -> bool {
    let column = Rect {
        width: MARK_WIDTH,
        ..inside(area)
    };
    match pane {
        Pane::Results => column.intersection(inside(area)).contains(at),
        Pane::History => false,
    }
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
    /// A match's mark, date and size columns; empty for a query's entry,
    /// and all of the marked files' one.
    pub(crate) lead: String,
    /// A match's key or a query's glob, whole. A character that would not
    /// be drawn is a mark in it, so all of it can be seen; a line break is
    /// one of those.
    pub(crate) text: String,
}

/// The items in `pane`'s window, `height` items high: the one source of
/// their text, for drawing and for selecting.
pub(crate) fn shown(view: &QueryView, pane: Pane, height: usize) -> Vec<Shown> {
    let drawn = |text: &str| graphemes(text).into_iter().map(|g| g.symbol).collect();
    match pane {
        Pane::Results => {
            let window = view.results_scroll().window(view.results_len(), height);
            let sizes = decimal_format();
            window
                .items()
                .filter_map(|i| view.results_row(i))
                .map(|row| {
                    let MatchColumns { date, size, key } = match row {
                        ResultsRow::Match(item) => match_columns(item, sizes),
                        ResultsRow::Marked(mark) => object_columns(mark.object(), sizes),
                    };
                    // `MARK_WIDTH` columns, then the rest.
                    let mark = if view.marks().contains(key) {
                        "* "
                    } else {
                        "  "
                    };
                    Shown {
                        lead: format!("{mark}{:>20} {size:>7} ", date.unwrap_or_default()),
                        text: drawn(key),
                    }
                })
                .collect()
        }
        Pane::History => {
            let window = view.history_scroll().window(view.history_len(), height);
            window
                .items()
                .filter_map(|i| view.history_item(i))
                .map(|item| match item {
                    // Not text that can be selected, or it could be taken
                    // for a glob.
                    HistoryItem::Marked => Shown {
                        lead: status::marked_words(view.marks().total()),
                        text: String::new(),
                    },
                    HistoryItem::Query(entry) => Shown {
                        lead: String::new(),
                        text: drawn(entry.glob()),
                    },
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
/// the TUI hasn't been told of has none: other lines may be in it.
fn highlights(text: TextSelection, pane: Pane, screen: Rect) -> Vec<(usize, usize, usize)> {
    text.selection
        .filter(|selection| selection.pane() == pane && text.size == Size::from(screen))
        .map(Selection::highlight)
        .unwrap_or_default()
}

fn highlight_of(highlights: &[(usize, usize, usize)], line: usize) -> Option<(usize, usize)> {
    highlights
        .iter()
        .find_map(|&(at, from, to)| (at == line).then_some((from, to)))
}

/// The text selected with the mouse, and the size of the screen whose lines it
/// is over.
#[derive(Clone, Copy, Default)]
pub(crate) struct TextSelection<'a> {
    pub(crate) size: Size,
    pub(crate) selection: Option<&'a Selection>,
}

/// Draw `app`. `scrolled` is the text of the open preview, if it has one, and `help` the
/// open help.
pub(crate) fn draw(
    frame: &mut Frame,
    app: &App,
    text: TextSelection,
    scrolled: Option<&Scrolled>,
    help: Option<Help>,
    now: ListedAt,
) {
    let limit_box = app.limit_box();
    let Areas {
        pattern,
        limit,
        download,
        results,
        history,
        status: bottom,
        back,
    } = layout(frame.area(), LimitShown::of(limit_box));
    let lists = results.union(history);

    draw_pattern(frame, app, pattern);
    if let Some(limit_box) = limit_box {
        draw_limit(frame, app, limit_box, limit);
    }
    draw_download(frame, app, download);
    if let Some(open) = app.look() {
        let block = results_block(app, true);
        look::draw(frame, open, scrolled, block, marks_columns(app), lists);
    } else {
        match app.sheet() {
            Some(sheet) => draw_sheet(frame, app, sheet, results),
            None => draw_results(frame, app, text, results),
        }
        draw_history(frame, app, text, now, history);
        if let Some(help) = help {
            help.draw(frame, lists);
        }
    }
    // Esc closes the sheet, the preview or the help first.
    let back = app.takes_mouse().then_some(back);
    draw_status(
        frame,
        app,
        text,
        now,
        lists,
        bottom,
        back.unwrap_or_default(),
    );
}

/// A control's frame in the results' place, with the marks counted on its
/// bottom border.
fn results_block(app: &App, focused: bool) -> Block<'static> {
    let block = control_block(focused);
    match marks_title(app) {
        Some(words) => block.title_bottom(words),
        None => block,
    }
}

fn marks_title(app: &App) -> Option<String> {
    let words = status::marks_words(app.view().marks().total())?;
    Some(format!(" {words} "))
}

/// How much of a bottom border the marks' count takes.
pub(super) fn marks_columns(app: &App) -> usize {
    marks_title(app).map_or(0, |marks| columns(&marks))
}

/// The rows, as `ls` shows them, after their marks; dim while they are an
/// earlier query's. The window comes from their scroll; the rows below it
/// are counted on the last line.
fn draw_results(frame: &mut Frame, app: &App, text: TextSelection, area: Rect) {
    let (title, dim) = status::results_title(app);
    let focused = app.has_keys(Focus::Results);
    let block = results_block(app, focused).title(title);
    if let Some(said) = status::instead_of_rows(app) {
        let width = usize::from(inside(area).width);
        let lines: Vec<Line> = said
            .iter()
            .flat_map(|said| wrapped(&said.words, width))
            .map(|line| Line::from(line).dark_gray())
            .collect();
        frame.render_widget(Paragraph::new(lines).block(block), area);
        return;
    }
    let scroll = app.view().results_scroll();
    let height = pane_height(Pane::Results, area);
    let Window { offset, more, .. } = scroll.window(app.view().results_len(), height);
    let highlights = highlights(text, Pane::Results, frame.area());
    let width = inside(area).width;
    let mut lines: Vec<Line> = shown(app.view(), Pane::Results, height)
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let selected = focused && offset + i == scroll.selected();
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
    if let Some(preview) = preview_in(app, area) {
        frame.render_widget(PREVIEW, preview);
    }
}

/// The marked files' entry, then the session's history, newest first, two
/// lines an entry; the entries below the window are counted on the last line.
fn draw_history(frame: &mut Frame, app: &App, text: TextSelection, now: ListedAt, area: Rect) {
    let focused = app.has_keys(Focus::History);
    let block = control_block(focused).title(" History ");
    if app.view().history_len() == 0 {
        frame.render_widget(
            Paragraph::new(status::no_queries().words.dark_gray()).block(block),
            area,
        );
        return;
    }
    let scroll = app.view().history_scroll();
    let height = pane_height(Pane::History, area);
    let window = scroll.window(app.view().history_len(), height);
    let Window { offset, more, .. } = window;
    let highlights = highlights(text, Pane::History, frame.area());
    let width = inside(area).width;
    let items = shown(app.view(), Pane::History, height);
    let mut lines: Vec<Line> = Vec::with_capacity(2 * items.len() + 1);
    let entries = window.items().filter_map(|i| app.view().history_item(i));
    for (i, (item, entry)) in items.iter().zip(entries).enumerate() {
        let selected = focused && offset + i == scroll.selected();
        let download = downloads::of_entry(app.view().downloads(), &entry.download_of());
        let download = download.as_ref();
        let width_of_words = usize::from(width);
        let words = match entry {
            HistoryItem::Marked => status::marked_state(download, &Columns, width_of_words),
            HistoryItem::Query(entry) => {
                status::history_state(entry, download, now, &Columns, width_of_words)
            }
        };
        let state = Line::from(words).dark_gray();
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
pub(super) fn control_block(focused: bool) -> Block<'static> {
    if focused {
        Block::bordered()
            .border_type(BorderType::Thick)
            .border_style(Style::new().fg(Color::Cyan))
    } else {
        Block::bordered()
    }
}

/// The pattern box's title.
const PATTERN: &str = " Pattern ";

/// Where the words that open the help are, in the border of the pattern box in `area`:
/// `None` under the sheet or a preview, where nothing opens it.
pub(crate) fn help_in(app: &App, area: Rect) -> Option<Rect> {
    let opens = app.takes_mouse() || app.help().is_some();
    opens
        .then(|| help::opener_in(app.help_key(), area, columns(PATTERN)))
        .flatten()
}

fn draw_pattern(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.has_keys(Focus::Pattern);
    let block = control_block(focused).title(PATTERN);
    let bucket = Some(app.bucket());
    draw_line_box(frame, block, bucket, app.pattern(), focused, area);
    if let Some(place) = help_in(app, area) {
        frame.render_widget(help::opener(app.help_key()), place);
    }
}

fn draw_limit(frame: &mut Frame, app: &App, limit: &LimitBox, area: Rect) {
    let focused = app.has_keys(Focus::Limit);
    let LimitWords { label, note } = status::limit_words(limit);
    let block = control_block(focused)
        .title(format!(" {label} "))
        .title_bottom(format!(" {} ", note.words));
    draw_line_box(frame, block, None, limit.text(), focused, area);
}

/// A text box in `block`, after the prefix of `bucket`, and the cursor
/// while it is `focused`.
pub(super) fn draw_line_box(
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

fn draw_download(frame: &mut Frame, app: &App, area: Rect) {
    let focused = app.has_keys(Focus::Download);
    let label = Span::from("Download");
    let label = if focused { label.bold() } else { label };
    frame.render_widget(
        Paragraph::new(label)
            .centered()
            .block(control_block(focused)),
        area,
    );
}

/// The columns of a field's label.
const LABEL_WIDTH: usize = 8;

/// The download sheet, in `area`: its fields, with the directory that To names
/// under it, then what a start would do or why it can't. When the area is too
/// short the previews go first, then the count of those not shown, then the
/// blank line, then the line about overwriting, then the directory.
fn draw_sheet(frame: &mut Frame, app: &App, sheet: &Sheet, area: Rect) {
    let block = results_block(app, true).title(" Download ");
    let inner = block.inner(area);
    let width = usize::from(inner.width);
    let plan = sheet::plan(sheet, app.view());

    let mut lines: Vec<Line> = Field::ALL
        .into_iter()
        .map(|field| field_line(app, sheet, field, width))
        .collect();
    let said = wrapped(
        &match &plan {
            Ok(plan) => status::plan_words(plan.total(), plan.set(), plan.elsewhere()),
            Err(refusal) => sheet::refusal_words(refusal),
        },
        width,
    );
    let mut room = usize::from(inner.height).saturating_sub(lines.len() + said.len());
    let mut take = |lines: usize| {
        let fits = lines <= room;
        if fits {
            room -= lines;
        }
        fits
    };
    if let Some(directory) = sheet.directory() {
        let room = width.saturating_sub(LABEL_WIDTH);
        let directory = directory.to_string_lossy();
        let directory = status::last_lines(&directory, &Columns, room, status::DIRECTORY_LINES);
        if take(directory.len()) {
            let under_to = to_row() + 1;
            let directory = directory
                .into_iter()
                .map(|line| Line::from(format!("{:LABEL_WIDTH$}{line}", "")).dark_gray());
            lines.splice(under_to..under_to, directory);
        }
    }
    let overwrites = plan.is_ok() && take(1);
    let blank = take(1);
    if blank {
        lines.push(Line::default());
    }
    lines.extend(said.into_iter().map(Line::from));
    if overwrites {
        lines.push(Line::from(sheet::OVERWRITES));
    }
    if let Ok(plan) = &plan {
        let preview = plan.preview(room);
        for line in &preview.lines {
            let words = line.words();
            let cursor = if line.keeps_end() {
                words.chars().count()
            } else {
                0
            };
            let mut spans = vec![Span::from("→ ")];
            spans.extend(cut(words, cursor, width.saturating_sub(2)).spans);
            lines.push(Line::from(spans).dark_gray());
        }
        if let Some(more) = preview.more {
            lines.push(Line::from(format!("… and {more} more")).dark_gray());
        }
    }
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(Paragraph::new(lines).block(block), area);

    if sheet.field() == Field::To && width > LABEL_WIDTH {
        let to = to_view(sheet, width);
        let column = u16::try_from(LABEL_WIDTH + to.cursor()).unwrap_or(u16::MAX);
        let row = u16::try_from(to_row()).unwrap_or(u16::MAX);
        frame.set_cursor_position(Position::new(
            inner.x.saturating_add(column),
            inner.y.saturating_add(row),
        ));
    }
}

/// To's line in the sheet.
fn to_row() -> usize {
    Field::ALL.iter().position(|f| *f == Field::To).unwrap_or(0)
}

/// `text` in `width` columns with the character at `cursor` in view, a
/// hidden end marked.
fn cut(text: &str, cursor: usize, width: usize) -> Line<'static> {
    let view = LineView::new(None, text, cursor, width);
    let spans = view.line().spans;
    Line::from(
        spans
            .into_iter()
            .map(|span| Span::styled(span.content.into_owned(), span.style))
            .collect::<Vec<_>>(),
    )
}

fn to_view(sheet: &Sheet, width: usize) -> LineView {
    let to = sheet.to();
    let width = width.saturating_sub(LABEL_WIDTH);
    LineView::new(None, to.value(), to.cursor(), width)
}

/// A field of the sheet: its label and its value, between `‹ ›` when the
/// arrows change it.
fn field_line(app: &App, sheet: &Sheet, field: Field, width: usize) -> Line<'static> {
    let focused = sheet.field() == field;
    let label = Span::from(format!("{:<LABEL_WIDTH$}", field.label()));
    let mut spans = vec![if focused { label.bold() } else { label }];
    let changes = sheet.arrows_change(field, app.view());
    let room = width.saturating_sub(LABEL_WIDTH + if changes { 4 } else { 0 });
    let value = match field {
        Field::To => {
            let view = to_view(sheet, width);
            for span in view.line().spans {
                let span = Span::styled(span.content.into_owned(), span.style);
                spans.push(if sheet.untouched() {
                    span.reversed()
                } else {
                    span
                });
            }
            return Line::from(spans);
        }
        Field::What => {
            let name = sheet::what_words(sheet, app.view());
            cut(&name, name.chars().count(), room)
        }
        Field::Paths => Line::from(sheet.paths_words()),
        Field::Flatten => Line::from(sheet.flatten_words()),
    };
    if changes {
        spans.push(Span::from("‹ "));
    }
    spans.extend(value.spans);
    if changes {
        spans.push(Span::from(" ›"));
    }
    Line::from(spans)
}

/// `text` in lines of at most `width` columns, broken at spaces. A ` · `
/// stays with the words before it, and a word too long for a line is broken.
pub(super) fn wrapped(text: &str, width: usize) -> Vec<String> {
    let marked: String = graphemes(text).into_iter().map(|g| g.symbol).collect();
    let mut lines = vec![String::new()];
    let glued = marked.replace(" · ", "\u{a0}· ");
    for word in glued.split(' ') {
        let word = word.replace('\u{a0}', " ");
        let line = lines.last_mut().map_or(0, |line| columns(line));
        let space = usize::from(line > 0);
        if line + space + columns(&word) <= width {
            if let Some(last) = lines.last_mut() {
                last.push_str(if space > 0 { " " } else { "" });
                last.push_str(&word);
            }
            continue;
        }
        if line > 0 {
            lines.push(String::new());
        }
        for symbol in graphemes(&word) {
            let full = lines
                .last()
                .is_some_and(|line| columns(line) + columns(&symbol.symbol) > width);
            if full {
                lines.push(String::new());
            }
            if let Some(last) = lines.last_mut() {
                last.push_str(&symbol.symbol);
            }
        }
    }
    lines
}

/// The status block, with [`BACK`] in the part `back` of its border, which has
/// its room before the bucket's words have theirs. A preview is in `lists`.
fn draw_status(
    frame: &mut Frame,
    app: &App,
    text: TextSelection,
    now: ListedAt,
    lists: Rect,
    area: Rect,
    back: Rect,
) {
    // Inside the corners, with a space on either side.
    let room = usize::from((area.width - back.width).saturating_sub(4));
    let name = status::bucket_words(app, &Columns, room);
    let name: String = graphemes(&name).into_iter().map(|g| g.symbol).collect();
    let block = Block::bordered().title(format!(" {name} "));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    frame.render_widget(BACK, back);
    let [status, hints] =
        Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).areas(inner);
    let StatusWords { left, right } =
        status::words(&status::line(app, now), &Columns, usize::from(inner.width));
    let right: String = right.into_iter().map(|said| said.words).collect();
    let [left_area, right_area] = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Length(u16::try_from(columns(&right)).unwrap_or(u16::MAX)),
    ])
    .areas(status);
    frame.render_widget(Paragraph::new(left.words), left_area);
    frame.render_widget(Paragraph::new(right).right_aligned(), right_area);
    if let Some(notice) = text.selection.and_then(Selection::notice) {
        frame.render_widget(Paragraph::new(copy_words(notice)), hints);
        return;
    }
    if let Some(refused) = app.view().refused() {
        frame.render_widget(Paragraph::new(status::refused_words(refused)), hints);
        return;
    }
    let hint = status::current_hints(app)
        .iter()
        .map(|hint| hint.words)
        .collect::<Vec<_>>()
        .join(status::SEPARATOR);
    let mut words = app.look().map_or_else(Vec::new, |open| {
        let (beside, room) = (marks_columns(app), usize::from(hints.width));
        look::hints(app, open, lists, beside, columns(&hint), room)
    });
    words.extend((!hint.is_empty()).then_some(hint));
    let words = words.join(status::SEPARATOR);
    frame.render_widget(Paragraph::new(words.dark_gray()), hints);
}
