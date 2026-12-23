//! The terminal's side of `app::agreement`: a key is the event that a terminal
//! sends for it, and the facts are read from the cells, their styles and where
//! the terminal's cursor is. Nothing here asks the core what it holds.

use assert_fs::TempDir;
use ratatui::buffer::Cell;
use ratatui::layout::{Position, Rect, Size};
use ratatui::style::{Color, Modifier};

use super::*;
use crate::tui::line_view::Columns;
use crate::tui::screen::viewport;
use crate::tui::start::{Input as StartInput, StartScreen, viewport as start_viewport};
use s3glob::app::agreement::{
    At, BUCKET_NOW, Drawn, Facts, Shows, Text, Which, agrees, hints_in, options_value,
    shows_every_character, value,
};
use s3glob::app::driver::Viewport;
use s3glob::app::line_edit::Keymap;
use s3glob::app::sheet::Field;
use s3glob::app::start::{self, Start, StartFocus, StartViewport};

/// Wide enough that no line is cut, and too low for all the rows of the states
/// that scroll.
const SIZE: Size = Size::new(240, 17);

/// Low enough that the searches scroll.
const START_SIZE: Size = Size::new(240, 12);

/// What a terminal shows: the cells, and its cursor.
struct Seen {
    cells: Buffer,
    cursor: Option<Position>,
}

/// A frame, by its corners and lines.
struct Boxed {
    area: Rect,
    thick: bool,
    title: String,
}

impl Seen {
    fn of(size: Size, draw: impl FnOnce(&mut ratatui::Frame)) -> Seen {
        let mut terminal = Terminal::new(TestBackend::new(size.width, size.height)).unwrap();
        // It stays there unless it is shown: no text is in a corner.
        let corner = Position::ORIGIN;
        terminal.set_cursor_position(corner).unwrap();
        terminal.draw(draw).unwrap();
        let cursor = terminal.get_cursor_position().unwrap();
        Seen {
            cells: terminal.backend().buffer().clone(),
            cursor: (cursor != corner).then_some(cursor),
        }
    }

    fn boxes(&self) -> Vec<Boxed> {
        let area = self.cells.area;
        let all = (0..area.height).flat_map(|y| (0..area.width).map(move |x| (x, y)));
        let corners = all.filter_map(|(x, y)| match cell(&self.cells, x, y) {
            "┏" => Some((x, y, true, ["┓", "┗"])),
            "┌" => Some((x, y, false, ["┐", "└"])),
            _ => None,
        });
        corners
            .map(|(left, top, thick, [right, bottom])| {
                let is = |x, y, corner| cell(&self.cells, x, y) == corner;
                let end = (left..area.width).find(|x| is(*x, top, right)).unwrap();
                let foot = (top..area.height).find(|y| is(left, *y, bottom)).unwrap();
                let title = self.words(left + 1..end, top);
                Boxed {
                    area: Rect::new(left, top, end - left + 1, foot - top + 1),
                    thick,
                    title: title.trim_matches(['─', '━', ' ']).to_owned(),
                }
            })
            .collect()
    }

    fn words(&self, columns: std::ops::Range<u16>, y: u16) -> String {
        columns.map(|x| cell(&self.cells, x, y)).collect()
    }

    /// The lines inside `area`'s border, each with its row.
    fn lines(&self, area: Rect) -> Vec<(u16, String)> {
        let rows = area.y + 1..area.bottom() - 1;
        rows.map(|y| (y, self.words(area.x + 1..area.right() - 1, y)))
            .collect()
    }

    /// Whether the first cell that has something on it in this row of `area`
    /// has `style`.
    fn has(&self, style: Modifier, area: Rect, y: u16) -> bool {
        let row = (area.x + 1..area.right() - 1).map(|x| &self.cells[(x, y)]);
        let mut row = row.skip_while(|cell: &&Cell| cell.symbol() == " ");
        row.next().is_some_and(|cell| cell.modifier.contains(style))
    }

    /// The text of the box that begins at `from` and ends before column `end`.
    fn text(&self, from: Position, end: u16) -> Text {
        let line = self.words(from.x..end, from.y);
        let mut value = line.trim_end().to_owned();
        let cursor = self.cursor.filter(|at| {
            let columns = from.x..end;
            at.y == from.y && columns.contains(&at.x)
        });
        let cursor = cursor.map(|at| usize::from(at.x - from.x));
        // A space at the end is seen by where the cursor is.
        while cursor.is_some_and(|at| at > value.len()) {
            value.push(' ');
        }
        let reversed = |x: &u16| {
            let cell = &self.cells[(*x, from.y)];
            cell.modifier.contains(Modifier::REVERSED)
        };
        let count = (from.x..end).filter(reversed).count();
        let first = (from.x..end).find(reversed).unwrap_or(from.x);
        let first = usize::from(first - from.x);
        Text {
            value,
            cursor,
            selected: first..first + count,
        }
    }
}

/// The word between a value's arrows, if it has them.
fn value_in(line: &str, arrows: [char; 2]) -> String {
    let line = line.trim();
    match line.strip_prefix(arrows[0]) {
        Some(rest) => value(rest.strip_suffix(arrows[1]).unwrap().trim(), true),
        None => value(line, false),
    }
}

fn facts(seen: &Seen) -> Facts {
    let mut facts = Facts::default();
    for Boxed { area, thick, title } in seen.boxes() {
        let lines = seen.lines(area);
        let reversed = |y| seen.has(Modifier::REVERSED, area, y);
        let control = |focus| Some(At::Control(focus));
        let inside = |skip: usize| {
            let x = area.x + 1 + u16::try_from(skip).unwrap();
            (Position::new(x, area.y + 1), area.right() - 1)
        };
        let has_keys = match title.as_str() {
            "Pattern" => {
                let bucket = "s3://bkt/";
                assert!(lines[0].1.starts_with(bucket), "{lines:?}");
                let (from, end) = inside(bucket.len());
                let text = seen.text(from, end);
                facts.texts.insert(0, (At::Control(Focus::Pattern), text));
                control(Focus::Pattern)
            }
            title if title.starts_with("Raise ") => {
                let (from, end) = inside(0);
                let text = seen.text(from, end);
                facts.texts.push((At::Control(Focus::Limit), text));
                control(Focus::Limit)
            }
            "" => {
                let word = lines[0].1.trim().to_owned();
                if word == "Download" {
                    control(Focus::Download)
                } else {
                    let button = At::Start(StartFocus::Button);
                    facts.values.push((button, word));
                    Some(button)
                }
            }
            "History" => {
                let at = At::Control(Focus::History);
                // Two lines an entry, the first of which names it.
                for [(first, name), (second, _)] in lines.as_chunks().0 {
                    let selected = reversed(*first);
                    assert_eq!(selected, reversed(*second), "half of {name:?}");
                    if selected {
                        facts.selected.push((at, name.trim().to_owned()));
                    }
                }
                Some(at)
            }
            "Download" => sheet(seen, area, &lines, &mut facts),
            "s3://bkt" => {
                let status = lines[0].1.clone();
                let (left, right) = status.split_once("  ").unwrap_or((&status, ""));
                facts.said.push(left.trim().to_owned());
                facts.beside = right.trim().to_owned();
                facts.hints = hints_in(lines[1].1.trim());
                None
            }
            status::START_BOX => {
                let (from, end) = inside(0);
                let at = At::Start(StartFocus::Box);
                facts.texts.push((at, seen.text(from, end)));
                Some(at)
            }
            status::SIGN_IN => {
                let at = At::Start(StartFocus::SignIn);
                facts.values.push((at, value_in(&lines[0].1, ['◂', '▸'])));
                Some(at)
            }
            title if title.starts_with("Recent searches") => {
                let at = At::Start(StartFocus::List);
                for (_, line) in lines.iter().filter(|(y, _)| reversed(*y)) {
                    let row = line.strip_prefix("> ").unwrap();
                    let (search, _) = row.split_once("  ").unwrap();
                    facts.selected.push((at, search.to_owned()));
                }
                Some(at)
            }
            "s3glob" => {
                let (hints, said) = lines.split_last().unwrap();
                let said = said.iter().map(|(_, line)| line.trim());
                let said = said.filter(|line| !line.is_empty());
                facts.said.extend(said.map(str::to_owned));
                facts.hints = hints_in(hints.1.trim());
                None
            }
            _ => {
                let key = |line: &str| line.split_whitespace().last().unwrap().to_owned();
                let at = At::Control(Focus::Results);
                let chosen = lines.iter().filter(|(y, _)| reversed(*y));
                let rows = chosen.map(|(_, line)| (at, key(line)));
                facts.selected.extend(rows);
                let marked = lines.iter().filter(|(_, line)| line.starts_with("* "));
                facts.marked.extend(marked.map(|(_, line)| key(line)));
                Some(at)
            }
        };
        if thick {
            facts.keys.extend(has_keys);
        }
    }
    options(seen, &mut facts);
    facts
}

/// Read the options of a start screen, which are in no frame and at this width
/// in one row. A `>` before one says that it has the keys.
fn options(seen: &Seen, facts: &mut Facts) {
    let area = seen.cells.area;
    let row = |y| seen.words(0..area.width, y);
    let is_options = |y: &u16| {
        row(*y)
            .chars()
            .skip(4)
            .collect::<String>()
            .starts_with(status::OPTIONS)
    };
    let Some(y) = (0..area.height).find(is_options) else {
        return;
    };
    let line = row(y);
    let shown = cell(&seen.cells, 2, y) == "▾";
    let keys = |x: u16| cell(&seen.cells, x - 1, y) == ">";
    let at = At::Start(StartFocus::Options);
    if keys(2) {
        facts.keys.push(at);
    }
    let after = 4 + u16::try_from(status::OPTIONS.len()).unwrap();
    if !shown {
        let words = seen.words(after..area.width, y);
        facts.values.push((at, options_value(words.trim(), false)));
        return;
    }
    facts.values.push((at, options_value("", true)));
    let connecting = facts.values.iter().any(|(_, word)| word == "Stop");
    for field in start::Field::ALL {
        let label = format!("{} ", status::field_label(field));
        let before = line[..line.find(&label).unwrap()].chars().count();
        let x = u16::try_from(before).unwrap();
        let at = At::Start(StartFocus::Field(field));
        if keys(x) {
            facts.keys.push(at);
        }
        let from = x + u16::try_from(label.len()).unwrap() + 1;
        let ends = if field.text_box().is_some() {
            "]"
        } else {
            "▸"
        };
        let end = (from..area.width).find(|x| cell(&seen.cells, *x, y) == ends);
        let end = end.unwrap();
        if field.text_box().is_some() {
            let mut text = seen.text(Position::new(from, y), end);
            // What it means while it is empty is dim, as all is while a bucket
            // is opened. Then only what nobody types there tells.
            let dim = seen.cells[(from, y)].fg == Color::DarkGray
                && (!connecting || field == start::Field::Endpoint);
            if dim && text.value == status::field_empty(field) {
                text.value.clear();
            }
            facts.texts.push((at, text));
        } else {
            let words = seen.words(from - 1..end + 1, y);
            facts.values.push((at, value_in(&words, ['◂', '▸'])));
        }
    }
}

/// Read the sheet's fields, and say which has the keys: its label is bold.
fn sheet(seen: &Seen, area: Rect, lines: &[(u16, String)], facts: &mut Facts) -> Option<At> {
    let mut keys = None;
    for field in Field::ALL {
        let label = field.label();
        let (y, line) = lines
            .iter()
            .find(|(_, line)| line.starts_with(label))
            .unwrap();
        if seen.has(Modifier::BOLD, area, *y) {
            assert_eq!(keys, None, "two fields have the keys");
            keys = Some(At::Field(field));
        }
        // The values are in one column.
        let from = 8;
        if field == Field::To {
            let from = Position::new(area.x + 1 + from, *y);
            let text = seen.text(from, area.right() - 1);
            facts.texts.push((At::Field(field), text));
        } else {
            let words = line.chars().skip(from.into()).collect::<String>();
            facts
                .values
                .push((At::Field(field), value_in(&words, ['‹', '›'])));
        }
    }
    keys
}

struct Tui;

impl Shows for Tui {
    fn keymap(&self) -> Keymap {
        Keymap::Terminal
    }

    fn viewport(&self) -> Viewport {
        viewport(SIZE)
    }

    fn start_viewport(&self, start: &Start) -> StartViewport {
        start_viewport(start, START_SIZE)
    }

    fn press(&mut self, driver: Driver<Parked>, key: Key) -> Drawn {
        let mut screen = Screen::over(driver, clipboard::Env::plain(), SIZE);
        let event = Event::Key(event_of(key));
        match screen.apply(Input::Terminal(event)).unwrap() {
            Flow::Quit => Drawn::Ended,
            Flow::Continue | Flow::Copy { .. } => {
                let seen = Seen::of(SIZE, |frame| screen.draw(frame, at(BUCKET_NOW)));
                Drawn::Screen(Box::new(facts(&seen)))
            }
        }
    }

    fn press_at_start(&mut self, start: Start, key: Key) -> Drawn {
        let mut screen = StartScreen::over(start, START_SIZE);
        let event = Event::Key(event_of(key));
        match screen.apply(StartInput::Terminal(event)).unwrap() {
            start::Flow::Quit => Drawn::Ended,
            start::Flow::Continue
            | start::Flow::Copy(_)
            | start::Flow::LendTerminal
            | start::Flow::Open(_)
            | start::Flow::Fail(_) => {
                let seen = Seen::of(START_SIZE, |frame| screen.draw(frame, at(START_NOW)));
                Drawn::Screen(Box::new(facts(&seen)))
            }
        }
    }
}

async fn agree(which: Which) {
    let dir = TempDir::new().unwrap();
    // The terminal's keys are the measure, so nothing is listed for it.
    agrees(&mut Tui, dir.path(), which, &[], &[]).await;
}

#[tokio::test(start_paused = true)]
async fn the_results_show_what_the_core_has_after_every_key() {
    agree(Which::Results).await;
}

#[tokio::test(start_paused = true)]
async fn a_search_shows_what_the_core_has_after_every_key() {
    agree(Which::Search).await;
}

#[tokio::test(start_paused = true)]
async fn a_download_shows_what_the_core_has_after_every_key() {
    agree(Which::Download).await;
}

#[tokio::test(start_paused = true)]
async fn the_start_screen_shows_what_the_core_has_after_every_key() {
    agree(Which::Start).await;
}

#[test]
fn a_cut_line_shows_every_character() {
    shows_every_character(&Columns);
}
