//! The start screen in cells: `s3glob tui` with no bucket (ARCHITECTURE.md §
//! The start screen). What is on it and what each key and click does is the
//! core's, [`Start`]. Here are where its parts are drawn, and which of them a
//! cell belongs to.

use std::io;

use futures_util::stream::{Stream, StreamExt as _};
use ratatui::Frame;
use ratatui::crossterm::event::{Event, MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::{Constraint, Layout, Position, Rect, Size};
use ratatui::style::Stylize as _;
use ratatui::text::Line;
use ratatui::widgets::{Block, Paragraph};

use super::help::{self, Help};
use super::keys;
use super::line_view::{Columns, columns};
use super::render::{control_block, draw_line_box, inside, wrapped};
use super::stop::Stop;
use crate::session::ListedAt;
use options::Options;
use s3glob::app::driver::Held;
use s3glob::app::help::{HelpClick, HelpOf};
use s3glob::app::scroll::Wheel;
use s3glob::app::start::{
    self, Action, Flow, PaneAct, Start, StartFocus, StartViewport, Target, Turn,
};
use s3glob::app::status;

mod options;

const BOX_HEIGHT: u16 = 3;
/// The button's borders, and a space inside each.
const AROUND_WORD: u16 = 4;
/// The sign-in control: this, or as many tenths of a wide screen, for the long
/// names that profiles have.
const SIGN_IN_WIDTH: u16 = 24;
const SIGN_IN_TENTHS: u16 = 3;
const SIGN_IN_WIDEST: u16 = 44;
/// The control's arrow and the space beside it.
const ARROW_WIDTH: u16 = 2;
/// The foot: a border, the lines of a message, the key hints, a border.
const MESSAGE_LINES: u16 = 2;
/// A list with its border: with the rows that it has before the foot has empty
/// lines, and with one.
const LOW_LIST: u16 = 7;
const LEAST_LIST: u16 = 3;
/// What marks the selected row, without colour too.
const SELECTED: &str = "> ";
const WHEEL_ROWS: usize = 3;

/// One thing the loop woke for.
pub(super) enum Input {
    Stop(Stop),
    Terminal(Event),
    TerminalEnded,
    TerminalError(io::Error),
    Start(start::Input),
}

/// Where each part is drawn.
#[derive(Debug, Clone)]
struct Areas {
    text: Rect,
    button: Rect,
    sign_in: Rect,
    options: Options,
    /// Empty without a list, or without room for one.
    list: Rect,
    foot: Rect,
}

fn whole(size: Size) -> Rect {
    Rect::from((Position::ORIGIN, size))
}

/// How much of the list a terminal of this size shows: less while there is
/// something to say below it.
pub(super) fn viewport(start: &Start, size: Size) -> StartViewport {
    StartViewport {
        rows: usize::from(inside(areas_in(start, whole(size)).list).height),
        count_line: true,
    }
}

fn areas_in(start: &Start, area: Rect) -> Areas {
    let message = message_lines(start, area).len();
    let message = u16::try_from(message).unwrap_or(MESSAGE_LINES);
    layout(start, area, message)
}

fn message_lines(start: &Start, area: Rect) -> Vec<String> {
    let width = usize::from(inside(area).width);
    status::start_message(start, &Columns, width)
        .into_iter()
        .map(|said| said.words)
        .collect()
}

/// The screen's geometry, with a message of so many lines: the one decider, for
/// drawing, the list's height and the mouse. On a low screen the foot's empty
/// lines go before the list's last rows, then the list, and then the options.
fn layout(start: &Start, area: Rect, message: u16) -> Areas {
    let below = area.height.saturating_sub(BOX_HEIGHT);
    let options = options::rows(start, area.width);
    let options = options::kept(start, options, below.saturating_sub(message + 3));
    let height = u16::try_from(options.len()).unwrap_or(u16::MAX);
    let below = below.saturating_sub(height);
    let least = if start.has_list() { LOW_LIST } else { 0 };
    let spare = below.saturating_sub(least + message + 3);
    let foot = message + 3 + spare.min(MESSAGE_LINES.saturating_sub(message));
    let list = if start.has_list() {
        below.saturating_sub(foot)
    } else {
        0
    };
    let [top, rows, list, foot, _] = Layout::vertical([
        Constraint::Length(BOX_HEIGHT),
        Constraint::Length(height),
        // A border alone says nothing.
        Constraint::Length(if list < LEAST_LIST { 0 } else { list }),
        Constraint::Length(foot),
        Constraint::Fill(1),
    ])
    .areas(area);
    let sign_in = (area.width / 10 * SIGN_IN_TENTHS).clamp(SIGN_IN_WIDTH, SIGN_IN_WIDEST);
    // The box gives up what they need.
    let [text, button, sign_in] = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Length(button_width()),
        Constraint::Length(sign_in),
    ])
    .areas(top);
    Areas {
        text,
        button,
        sign_in,
        options: Options::placed(&options, rows),
        list,
        foot,
    }
}

fn box_title() -> String {
    format!(" {} ", status::START_BOX)
}

/// Where the words that open the help are, in the border of the box in `area`: `None`
/// while something connects, when nothing opens it.
fn help_in(start: &Start, area: Rect) -> Option<Rect> {
    let opens = !start.is_connecting();
    opens
        .then(|| help::opener_in(start.help_key(), area, columns(&box_title())))
        .flatten()
}

/// Where the open help is: from the box to the foot, or on a screen so low that this is
/// next to nothing, to the end.
fn help_area(areas: &Areas, size: Size) -> Rect {
    let top = areas.text.bottom();
    let to_foot = areas.foot.y.saturating_sub(top);
    let height = if to_foot < LOW_LIST {
        size.height.saturating_sub(top)
    } else {
        to_foot
    };
    Rect::new(0, top, size.width, height)
}

/// What the list's top border has at its right end.
struct Label {
    words: String,
    act: PaneAct,
    area: Rect,
}

/// The title on the top border of the list at `area`, and the label if there is
/// room for both: the one decider, for drawing and the mouse.
fn list_border(start: &Start, area: Rect) -> (String, Option<Label>) {
    let title = |width: usize| {
        let words = status::pane_title(start, &Columns, width.saturating_sub(2));
        format!(" {words} ")
    };
    let border = inside(area).width;
    let label = start
        .pane_act()
        .filter(|_| !area.is_empty())
        .and_then(|act| {
            let words = format!(" {}: Ctrl-L ", status::pane_act_words(act));
            let width = u16::try_from(columns(&words)).ok()?;
            // Some of the border is seen between them.
            let left = border.checked_sub(width + 1)?;
            let title = title(left.into());
            let area = Rect::new(area.right() - 1 - width, area.y, width, 1);
            let label = Label { words, act, area };
            (columns(&title) <= left.into()).then_some((title, label))
        });
    match label {
        Some((title, label)) => (title, Some(label)),
        None => (title(border.into()), None),
    }
}

/// The button's width, which is one for both words.
fn button_width() -> u16 {
    let words = [Action::Open, Action::Stop].map(|action| columns(status::action_words(action)));
    let widest = words.into_iter().max().unwrap_or_default();
    AROUND_WORD + u16::try_from(widest).unwrap_or_default()
}

/// The core's screen, with what only the terminal knows of it.
pub(super) struct StartScreen {
    start: Start,
    size: Size,
    /// What a click on the row would be on that the left button went down on.
    pressed: Option<Target>,
    /// The open help, checked after every input.
    help: Option<Help>,
}

impl StartScreen {
    /// `size` is the terminal's.
    pub(super) fn over(start: Start, size: Size) -> Self {
        let mut screen = StartScreen {
            start,
            size,
            pressed: None,
            help: None,
        };
        let _shown = screen.resized(size);
        screen
    }

    #[cfg(test)]
    pub(super) fn state(&self) -> &Start {
        &self.start
    }

    /// The terminal has this size now.
    pub(super) fn resized(&mut self, size: Size) -> Flow {
        self.size = size;
        let viewport = viewport(&self.start, size);
        self.start.apply(start::Input::Viewport(viewport))
    }

    fn areas(&self) -> Areas {
        areas_in(&self.start, whole(self.size))
    }

    /// Wait for the next input, in the order of `Screen::next_input`, and for
    /// its reasons.
    pub(super) async fn next_input<E, T>(&mut self, events: &mut E, stops: &mut T) -> Input
    where
        E: Stream<Item = io::Result<Event>> + Unpin,
        T: Stream<Item = Stop> + Unpin,
    {
        tokio::select! {
            biased;
            Some(stop) = stops.next() => Input::Stop(stop),
            event = events.next() => match event {
                Some(Ok(event)) => Input::Terminal(event),
                Some(Err(e)) => Input::TerminalError(e),
                None => Input::TerminalEnded,
            },
            input = self.start.next_input() => Input::Start(input),
        }
    }

    pub(super) fn apply(&mut self, input: Input) -> io::Result<Flow> {
        let flow = match input {
            Input::Stop(stop) => return Err(io::Error::other(stop)),
            Input::TerminalEnded => Flow::Quit,
            Input::TerminalError(e) => return Err(e),
            Input::Terminal(event) => self.on_event(&event),
            Input::Start(input) => self.start.apply(input),
        };
        // A message may take rows from the list of a low screen.
        let flow = if matches!(flow, Flow::Continue) {
            self.resized(self.size)
        } else {
            flow
        };
        let area = help_area(&self.areas(), self.size);
        let (delimiter, tab) = (self.start.delimiter(), self.start.help());
        self.help = Help::check(self.help, HelpOf::Start, delimiter, tab, area);
        if let Flow::Scroll(step) = flow {
            if let Some(help) = &mut self.help {
                help.step(step, area);
            }
            return Ok(Flow::Continue);
        }
        Ok(flow)
    }

    /// While the terminal is lent: let the program run that needs it, and wait
    /// until the attempt that runs it is over. A signal ends that, and Ctrl-C is
    /// one here. The terminal is neither read nor drawn on.
    pub(super) async fn lent<T>(&mut self, stops: &mut T) -> io::Result<Flow>
    where
        T: Stream<Item = Stop> + Unpin,
    {
        let mut flow = self.start.apply(start::Input::TerminalLent);
        while matches!(flow, Flow::Continue) && self.start.is_connecting() {
            let input = tokio::select! {
                biased;
                Some(stop) = stops.next() => return Err(io::Error::other(stop)),
                input = self.start.next_input() => input,
            };
            flow = self.start.apply(input);
        }
        Ok(flow)
    }

    pub(super) fn lent_words(&self) -> String {
        status::lent_words(&self.start, &Columns)
    }

    fn on_event(&mut self, event: &Event) -> Flow {
        let input = match event {
            Event::Key(event) => match keys::key(event) {
                Some(key) => {
                    self.pressed = None;
                    start::Input::Key {
                        key,
                        held: Held::Unknown,
                    }
                }
                None => start::Input::Other,
            },
            &Event::Resize(width, height) => return self.resized(Size { width, height }),
            Event::Mouse(event) => self.on_mouse(event),
            Event::Paste(text) => start::Input::Paste(text.clone()),
            Event::FocusGained | Event::FocusLost => start::Input::Other,
        };
        self.start.apply(input)
    }

    /// What an event of the mouse is. A row is clicked by a press and a release
    /// on it, and the rest by the press.
    fn on_mouse(&mut self, event: &MouseEvent) -> start::Input {
        let MouseEvent {
            kind,
            column,
            row,
            // A terminal that keeps Shift for itself sends no event.
            modifiers: _,
        } = *event;
        let at = Position::new(column, row);
        let click =
            |target: Option<Target>| target.map_or(start::Input::Other, start::Input::Click);
        let areas = self.areas();
        if kind == MouseEventKind::Down(MouseButton::Left)
            && help_in(&self.start, areas.text).is_some_and(|opener| opener.contains(at))
        {
            return click(Some(Target::Help(HelpClick::Open)));
        }
        if let Some(open) = &mut self.help {
            let area = help_area(&areas, self.size);
            let within = area.contains(at);
            match kind {
                MouseEventKind::Down(MouseButton::Left) => {
                    return click(help::click_at(area, at).map(Target::Help));
                }
                MouseEventKind::ScrollUp if within => open.wheel(Wheel::Up(WHEEL_ROWS), area),
                MouseEventKind::ScrollDown if within => open.wheel(Wheel::Down(WHEEL_ROWS), area),
                _ => {}
            }
            return start::Input::Other;
        }
        match kind {
            MouseEventKind::Down(MouseButton::Left) => {
                self.pressed = self.row_at(at);
                click(self.control_at(at))
            }
            MouseEventKind::Up(MouseButton::Left) => {
                let released = self.row_at(at);
                let clicked = self.pressed.take();
                click(clicked.filter(|row| Some(row) == released.as_ref()))
            }
            MouseEventKind::ScrollUp if areas.list.contains(at) => {
                start::Input::Wheel(Wheel::Up(WHEEL_ROWS))
            }
            MouseEventKind::ScrollDown if areas.list.contains(at) => {
                start::Input::Wheel(Wheel::Down(WHEEL_ROWS))
            }
            MouseEventKind::Down(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Drag(_)
            | MouseEventKind::Up(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Moved
            | MouseEventKind::ScrollUp
            | MouseEventKind::ScrollDown
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => start::Input::Other,
        }
    }

    /// The box, the button, the control or one of its arrows, the options, the
    /// label of the list, or what the foot says of a control that helps.
    fn control_at(&self, at: Position) -> Option<Target> {
        let Areas {
            text,
            button,
            sign_in,
            options,
            list,
            foot,
        } = self.areas();
        if text.contains(at) {
            return Some(Target::Box);
        }
        if button.contains(at) {
            return Some(Target::Button(self.start.action()));
        }
        if foot.contains(at) {
            let line = usize::from(at.y).checked_sub(usize::from(foot.y) + 1)?;
            let helps = status::remedy_line(&self.start) == Some(line);
            let remedy = self.start.remedy().filter(|_| helps);
            return remedy.map(Target::Remedy);
        }
        if let (_, Some(label)) = list_border(&self.start, list)
            && label.area.contains(at)
        {
            return Some(Target::Pane(label.act));
        }
        if !sign_in.contains(at) {
            return options.target(at);
        }
        let inner = inside(sign_in);
        Some(if !inner.contains(at) {
            Target::SignIn
        } else if at.x < inner.x + ARROW_WIDTH {
            Target::Change(Turn::Previous)
        } else if at.x + ARROW_WIDTH >= inner.right() {
            Target::Change(Turn::Next)
        } else {
            Target::SignIn
        })
    }

    fn row_at(&self, at: Position) -> Option<Target> {
        let inner = inside(self.areas().list);
        if !inner.contains(at) {
            return None;
        }
        let window = self
            .start
            .scroll()
            .window(self.start.rows(), inner.height.into());
        let line = usize::from(at.y - inner.y);
        let index = window.items().nth(line)?;
        self.start.row_target(index)
    }

    pub(super) fn draw(&self, frame: &mut Frame, now: ListedAt) {
        let areas = areas_in(&self.start, frame.area());
        let help_area = help_area(&areas, frame.area().into());
        let Areas {
            text,
            button,
            sign_in,
            options,
            list,
            foot,
        } = areas;
        let has_keys = |focus| self.start.has_keys(focus);
        let typing = has_keys(StartFocus::Box);
        let block = control_block(typing).title(box_title());
        draw_line_box(frame, block, None, self.start.text(), typing, text);
        if let Some(place) = help_in(&self.start, text) {
            frame.render_widget(help::opener(self.start.help_key()), place);
        }
        let word = Paragraph::new(status::action_words(self.start.action()))
            .centered()
            .block(control_block(has_keys(StartFocus::Button)));
        frame.render_widget(word, button);
        self.draw_sign_in(frame, has_keys(StartFocus::SignIn), sign_in);
        options.draw(frame, &self.start);
        if !list.is_empty() {
            self.draw_list(frame, has_keys(StartFocus::List), now, list);
        }
        self.draw_foot(frame, foot);
        if let Some(help) = self.help {
            help.draw(frame, help_area);
        }
    }

    fn draw_sign_in(&self, frame: &mut Frame, focused: bool, area: Rect) {
        let block = control_block(focused).title(format!(" {} ", status::SIGN_IN));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let [left, name, right] = Layout::horizontal([
            Constraint::Length(ARROW_WIDTH),
            Constraint::Fill(1),
            Constraint::Length(ARROW_WIDTH),
        ])
        .areas(inner);
        let words = status::sign_in_words(&self.start, &Columns, name.width.into());
        frame.render_widget(Paragraph::new(words).centered(), name);
        if self.start.sign_in_changes() {
            frame.render_widget(Paragraph::new("◂ "), left);
            frame.render_widget(Paragraph::new(" ▸"), right);
        }
    }

    /// The searches or the account's buckets, each on a line with what is said of
    /// it at the right; the rows below the window are counted on the last line.
    fn draw_list(&self, frame: &mut Frame, focused: bool, now: ListedAt, area: Rect) {
        let (title, label) = list_border(&self.start, area);
        let label = label.map(|label| Line::from(label.words).right_aligned());
        let block = control_block(focused).title(title);
        let block = match label {
            Some(label) => block.title(label),
            None => block,
        };
        let inner = block.inner(area);
        let width = usize::from(inner.width);
        if let Some(words) = status::no_rows(&self.start) {
            let lines: Vec<Line> = wrapped(&words, width)
                .into_iter()
                .map(|line| Line::from(line).dark_gray())
                .collect();
            frame.render_widget(Paragraph::new(lines).block(block), area);
            return;
        }
        let scroll = self.start.scroll();
        let window = scroll.window(self.start.rows(), inner.height.into());
        let marked = self.start.focus() == StartFocus::List;
        let room = width.saturating_sub(columns(SELECTED));
        let mut lines: Vec<Line> = window
            .items()
            .filter_map(|index| {
                let (search, words) =
                    status::row_words(&self.start, index, now, &Columns, &Columns, room)?;
                let gap = room.saturating_sub(columns(&search) + columns(&words));
                let selected = marked && index == scroll.selected();
                let mark = if selected { SELECTED } else { "  " };
                let line = Line::from(vec![
                    mark.into(),
                    search.into(),
                    " ".repeat(gap).into(),
                    words.dark_gray(),
                ]);
                Some(if selected { line.reversed() } else { line })
            })
            .collect();
        if window.more > 0 {
            let below = status::rows_below(&self.start, window.more);
            lines.push(Line::from(below).dark_gray());
        }
        frame.render_widget(Paragraph::new(lines).block(block), area);
    }

    /// The message, and the keys on the last line.
    fn draw_foot(&self, frame: &mut Frame, area: Rect) {
        let block = Block::bordered().title(" s3glob ");
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let [message, hints] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(inner);
        let lines: Vec<Line> = message_lines(&self.start, frame.area())
            .into_iter()
            .map(Line::from)
            .collect();
        frame.render_widget(Paragraph::new(lines), message);
        let hint = status::start_hints(&self.start)
            .iter()
            .map(|hint| hint.words)
            .collect::<Vec<_>>()
            .join(" · ");
        frame.render_widget(Paragraph::new(hint.dark_gray()), hints);
    }
}
