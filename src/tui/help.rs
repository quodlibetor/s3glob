//! The help in cells, over the lists of either screen (ARCHITECTURE.md § TUI § The
//! help), and how far it is scrolled, which only the terminal knows. Its words are
//! the core's.

use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Stylize as _;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};

use super::line_view::{Columns, columns};
use super::render::{at_right_end, control_block, inside, wrapped};
use s3glob::app::help::{self, HelpClick, HelpOf, HelpTab, Place};
use s3glob::app::line_edit::Keymap;
use s3glob::app::scroll::{Move, Wheel};
use s3glob::app::status::Fit as _;

const CLOSE: &str = " Close: Esc ";
const MORE: &str = " ↑↓: more ";
/// The columns between a key or a pattern and its words, and between the two columns
/// of places.
const GAP: usize = 2;
/// The least that a column of places has.
const LEAST_PLACE: usize = 38;

/// The words that open it, for the top border of a box.
pub(super) fn opener(key: &str) -> String {
    format!(" Help: {key} ")
}

/// Where [`opener`] is in the border of the box in `area`, whose title is `title` wide:
/// nowhere without room beside that.
pub(super) fn opener_in(key: &str, area: Rect, title: usize) -> Option<Rect> {
    // A bit of the border stays, to tell the two apart.
    at_right_end(&opener(key), area, title + 1)
}

/// The open help.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Help {
    of: HelpOf,
    delimiter: char,
    tab: HelpTab,
    /// The first line that is shown.
    first: usize,
}

impl Help {
    /// The help of `of` on `tab`, while it is open, in `area`. It is where `held` had it,
    /// if that is of the same tab.
    pub(super) fn check(
        held: Option<Self>,
        of: HelpOf,
        delimiter: char,
        tab: Option<HelpTab>,
        area: Rect,
    ) -> Option<Self> {
        let tab = tab?;
        let first = held.filter(|held| held.tab == tab).map_or(0, |it| it.first);
        let mut help = Help {
            of,
            delimiter,
            tab,
            first: 0,
        };
        help.to(first, area);
        Some(help)
    }

    fn to(&mut self, first: usize, area: Rect) {
        self.first = first.min(self.beyond(area));
    }

    /// How many lines `area` has no room for.
    fn beyond(&self, area: Rect) -> usize {
        let inner = inside(area);
        let lines = self.lines(inner.width.into());
        lines.len().saturating_sub(inner.height.into())
    }

    pub(super) fn step(&mut self, step: Move, area: Rect) {
        let page = usize::from(inside(area).height).max(1);
        let first = match step {
            Move::Up => self.first.saturating_sub(1),
            Move::Down => self.first + 1,
            Move::PageUp => self.first.saturating_sub(page),
            Move::PageDown => self.first + page,
            Move::Home => 0,
            Move::End => usize::MAX,
        };
        self.to(first, area);
    }

    pub(super) fn wheel(&mut self, wheel: Wheel, area: Rect) {
        let first = match wheel {
            Wheel::Up(rows) => self.first.saturating_sub(rows),
            Wheel::Down(rows) => self.first + rows,
        };
        self.to(first, area);
    }

    fn lines(&self, width: usize) -> Vec<Line<'static>> {
        match self.tab {
            HelpTab::Patterns => patterns(self.of, self.delimiter, width),
            HelpTab::Keys => keys(self.of, width),
        }
    }

    pub(super) fn draw(&self, frame: &mut Frame, area: Rect) {
        let lines = self.lines(inside(area).width.into());
        let beyond = self.beyond(area);
        let first = self.first.min(beyond);
        let shown: Vec<Line> = lines.into_iter().skip(first).collect();
        frame.render_widget(Clear, area);
        frame.render_widget(Paragraph::new(shown).block(control_block(true)), area);
        for (tab, place) in tabs_in(area) {
            let words = Span::from(tab_words(tab));
            let words = if tab == self.tab {
                words.reversed()
            } else {
                words
            };
            frame.render_widget(words, place);
        }
        if let Some(close) = close_in(area) {
            frame.render_widget(CLOSE, close);
        }
        let more = area.rows().next_back().filter(|_| beyond > 0);
        if let Some(more) = more.and_then(|border| at_right_end(MORE, border, 0)) {
            frame.render_widget(MORE, more);
        }
    }
}

fn tab_words(tab: HelpTab) -> String {
    format!(" {} ", tab.words())
}

/// Where the tabs are in the top border of `area`.
fn tabs_in(area: Rect) -> Vec<(HelpTab, Rect)> {
    let mut border = Rect {
        height: area.height.min(1),
        ..area
    };
    border.x += 1;
    border.width = border.width.saturating_sub(2);
    let mut tabs = Vec::new();
    for tab in HelpTab::ALL {
        let width = u16::try_from(columns(&tab_words(tab))).unwrap_or(u16::MAX);
        let place = Rect { width, ..border }.intersection(border);
        tabs.push((tab, place));
        // One column of the border between them.
        let taken = (place.width + 1).min(border.width);
        border.x += taken;
        border.width -= taken;
    }
    tabs
}

fn close_in(area: Rect) -> Option<Rect> {
    let tabs: usize = HelpTab::ALL
        .map(|tab| columns(&tab_words(tab)) + 1)
        .iter()
        .sum();
    at_right_end(CLOSE, area, tabs)
}

/// What a click on a cell of the open help in `area` is, if it is on a control.
pub(super) fn click_at(area: Rect, at: Position) -> Option<HelpClick> {
    if close_in(area).is_some_and(|close| close.contains(at)) {
        return Some(HelpClick::Close);
    }
    let on = tabs_in(area)
        .into_iter()
        .find(|(_, place)| place.contains(at));
    on.map(|(tab, _)| HelpClick::Show(tab))
}

/// `named` and the words for it, which go on below themselves.
fn entry(named: &str, words: &str, beside: usize, width: usize) -> Vec<Line<'static>> {
    let mut named = named.to_owned();
    let words = wrapped(words, width.saturating_sub(beside).max(1));
    let line = |words: String| {
        let named = std::mem::take(&mut named);
        Line::from(vec![format!("{named:beside$}").bold(), words.into()])
    };
    words.into_iter().map(line).collect()
}

fn patterns(of: HelpOf, delimiter: char, width: usize) -> Vec<Line<'static>> {
    let mut lines: Vec<Line> = wrapped(&help::lead(of, delimiter), width)
        .into_iter()
        .map(Line::from)
        .collect();
    lines.push(Line::default());
    // A tab, say, for a delimiter would not be drawn as it is.
    let rows =
        help::examples(delimiter).map(|it| (Columns.symbols(&it.pattern).concat(), it.finds));
    let widest = rows.iter().map(|(pattern, _)| columns(pattern)).max();
    let beside = widest.unwrap_or_default() + GAP;
    for (pattern, finds) in rows {
        lines.extend(entry(&pattern, finds, beside, width));
    }
    lines
}

fn keys(of: HelpOf, width: usize) -> Vec<Line<'static>> {
    let places = help::places(of, Keymap::Terminal);
    let named = places.iter().flat_map(|place| &place.rows);
    let widest = named.map(|(keys, _)| columns(keys)).max();
    let beside = widest.unwrap_or_default() + GAP;
    let column = width.saturating_sub(GAP) / 2;
    if column < LEAST_PLACE {
        return stacked(&places, beside, width);
    }
    // The places keep their order, and go where the higher column is the lowest.
    let halves = (0..=places.len()).map(|at| {
        let (left, right) = places.split_at(at);
        let half = |places| stacked(places, beside, column);
        (half(left), half(right))
    });
    let (left, right) = halves
        .min_by_key(|(left, right)| left.len().max(right.len()))
        .unwrap_or_default();
    let height = left.len().max(right.len());
    let or_blank = |half: Vec<Line<'static>>| {
        let blank = std::iter::repeat_with(Line::default);
        half.into_iter().chain(blank).take(height)
    };
    let beside = |(mut left, right): (Line<'static>, Line<'static>)| {
        let gap = (column + GAP).saturating_sub(left.width());
        left.push_span(" ".repeat(gap));
        left.spans.extend(right.spans);
        left
    };
    or_blank(left).zip(or_blank(right)).map(beside).collect()
}

/// `places` one below the other.
fn stacked(places: &[Place], beside: usize, width: usize) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for Place { title, rows } in places {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        lines.push(Line::from(title.dark_gray()));
        for (keys, words) in rows {
            lines.extend(entry(keys, words, beside, width));
        }
    }
    lines
}
