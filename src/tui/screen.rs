//! The terminal's side of the TUI: the driver, and what only a screen of
//! cells has, its size and the text selected with the mouse (ARCHITECTURE.md
//! § TUI § The mouse).
//!
//! [`Screen::next_input`] waits for the terminal, a stop or the driver, and
//! [`Screen::apply`] turns a terminal event into the driver's inputs: which
//! key it is, and which control or row a cell belongs to. What those do is
//! `Driver::apply`'s.

use std::io;

use futures_util::stream::{Stream, StreamExt as _};
use ratatui::Frame;
use ratatui::crossterm::event::{Event, MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::{Position, Rect, Size};
use tui_panel_select::ClipboardMode;

use super::clipboard;
use super::help::{self, Help};
use super::keys;
use super::look::{self, Scrolled};
use super::render::{self, Control, Shown, TextSelection};
use super::select::{Act, Button, PaneText, Selection};
use super::stop::Stop;
use crate::listing::PageSource;
use crate::session::ListedAt;
use s3glob::app::driver::{self, AnswerRef, Config, Driver, PressOn, Selected, Target, Viewport};
use s3glob::app::help::{HelpClick, HelpOf};
use s3glob::app::input::Pane;
use s3glob::app::scroll::Wheel;
use s3glob::app::state::{App, Focus, LimitShown};

/// How far one turn of the wheel scrolls a pane, in screen rows.
const WHEEL_ROWS: u16 = 3;

/// One thing the loop woke for.
pub(crate) enum Input {
    /// The TUI must end, whatever it is doing.
    Stop(Stop),
    Terminal(Event),
    /// The terminal's event stream ended.
    TerminalEnded,
    TerminalError(io::Error),
    /// The driver's own.
    Driver(driver::Input),
}

/// What the loop does after an input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Flow {
    Continue,
    /// Send this to the clipboard, then go on.
    Copy {
        text: String,
        mode: ClipboardMode,
    },
    /// Leave the bucket for the start screen, with this in its box.
    Back(String),
    Quit,
}

pub(crate) struct Screen<S: PageSource> {
    driver: Driver<S>,
    /// The terminal's. `render::layout` of it says where the panes are and
    /// how many items they hold.
    size: Size,
    /// The text selected with the mouse, checked after every input.
    selection: Option<Selection>,
    /// The text of the open preview, checked after every input.
    scrolled: Option<Scrolled>,
    /// The open help, checked after every input.
    help: Option<Help>,
    /// What decides how a copy reaches the clipboard.
    clipboard: clipboard::Env,
}

impl<S: PageSource> Screen<S> {
    /// Must be called inside a tokio runtime. `size` is the terminal's.
    pub(crate) fn new(config: Config<S>, clipboard: clipboard::Env, size: Size) -> Self {
        Self::over(Driver::new(config, viewport(size)), clipboard, size)
    }

    /// A screen of `driver`, which has the terminal's [`viewport`].
    pub(super) fn over(driver: Driver<S>, clipboard: clipboard::Env, size: Size) -> Self {
        Screen {
            driver,
            size,
            selection: None,
            scrolled: None,
            help: None,
            clipboard,
        }
    }

    pub(crate) fn app(&self) -> &App {
        self.driver.app()
    }

    pub(crate) fn draw(&self, frame: &mut Frame, now: ListedAt) {
        let text = TextSelection {
            size: self.size,
            selection: self.selection.as_ref(),
        };
        let scrolled = self.scrolled.as_ref();
        render::draw(frame, self.app(), text, scrolled, self.help, now);
    }

    /// As [`Driver::close`].
    pub(crate) fn close(&mut self) -> impl Future<Output = ()> + Send + use<S> {
        self.driver.close()
    }

    /// Wait for the next input. A stop comes first: it must not wait behind
    /// a stream of keys. The terminal comes next, so typing stays
    /// responsive under a stream of matches. Every arm is cancel-safe.
    pub(crate) async fn next_input<E, T>(&mut self, events: &mut E, stops: &mut T) -> Input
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
            input = self.driver.next_input() => Input::Driver(input),
        }
    }

    /// Apply `input`, then check the text selection against the lines as
    /// they are now, and the preview's text against what is open.
    pub(crate) fn apply(&mut self, input: Input) -> io::Result<Flow> {
        let flow = match input {
            Input::Stop(stop) => return Err(io::Error::other(stop)),
            Input::TerminalEnded => return Ok(Flow::Quit),
            Input::TerminalError(e) => return Err(e),
            Input::Terminal(event) => self.on_event(event),
            Input::Driver(input) => self.send(input),
        };
        self.check_selection();
        let area = self.look_area();
        let open = self.driver.app().look();
        self.scrolled = open.and_then(|open| Scrolled::check(self.scrolled.take(), open, area));
        let app = self.driver.app();
        let (delimiter, tab) = (app.delimiter(), app.help());
        self.help = Help::check(self.help, HelpOf::Bucket, delimiter, tab, area);
        Ok(flow)
    }

    fn send(&mut self, input: driver::Input) -> Flow {
        match self.driver.apply(input) {
            driver::Flow::Continue => Flow::Continue,
            driver::Flow::Back(text) => Flow::Back(text),
            driver::Flow::Quit => Flow::Quit,
            driver::Flow::Scroll(step) => {
                let area = self.look_area();
                if let Some(help) = &mut self.help {
                    help.step(step, area);
                }
                if let Some(scrolled) = &mut self.scrolled {
                    scrolled.step(step);
                }
                Flow::Continue
            }
            // None of a terminal's keys gives it.
            driver::Flow::Copy(text) => Flow::Copy {
                mode: clipboard::mode(&self.clipboard, &text),
                text,
            },
        }
    }

    fn on_event(&mut self, event: Event) -> Flow {
        match event {
            Event::Key(event) => {
                let Some(key) = keys::key(&event) else {
                    return self.send(driver::Input::Other);
                };
                let selected = self.selected();
                self.selection = None;
                self.send(driver::Input::Key {
                    key,
                    held: driver::Held::Unknown,
                    selected,
                })
            }
            Event::Resize(width, height) => {
                let size = Size { width, height };
                // A new width moves the `…` of a cut line, so a selection
                // could come to end inside what it hides.
                if size != self.size {
                    self.selection = None;
                }
                self.size = size;
                self.send(driver::Input::Viewport(viewport(size)))
            }
            Event::Mouse(event) => self.on_mouse(event),
            Event::Paste(text) => {
                // As a key in a box does. A notice of a copy would be in the place of
                // the words that the text is too long.
                if self.app().box_with_keys().is_some() {
                    self.selection = None;
                }
                self.send(driver::Input::Paste(text))
            }
            Event::FocusGained | Event::FocusLost => self.send(driver::Input::Other),
        }
    }

    /// Whether the mouse has hold of a pane's text.
    fn selected(&self) -> Selected {
        match self.selection {
            Some(_) => Selected::InPane,
            None => Selected::Nothing,
        }
    }

    /// Apply a mouse event (ARCHITECTURE.md § TUI § The mouse has the table).
    fn on_mouse(&mut self, event: MouseEvent) -> Flow {
        let MouseEvent {
            kind,
            column,
            row,
            // A terminal that keeps Shift for itself sends no event.
            modifiers: _,
        } = event;
        let at = Position::new(column, row);
        if kind == MouseEventKind::Down(MouseButton::Left)
            && let Some(answer) = self.answer_at(at)
        {
            self.selection = None;
            // The press alone changes nothing that the loop has to hear of.
            self.send(driver::Input::Press(PressOn::Answer));
            return self.send(driver::Input::Click(Target::Answer(answer)));
        }
        if self.app().look().is_some() {
            return self.on_look_mouse(kind, at);
        }
        let limit = LimitShown::of(self.app().limit_box());
        let opener = render::help_in(self.app(), areas(self.size, limit).pattern);
        let opener = opener.filter(|opener| opener.contains(at));
        if opener.is_some() && kind == MouseEventKind::Down(MouseButton::Left) {
            self.selection = None;
            return self.send(driver::Input::Click(Target::Help(HelpClick::Open)));
        }
        if self.app().help().is_some() {
            return self.on_help_mouse(kind, at);
        }
        if !self.app().takes_mouse() {
            return self.send(driver::Input::Other);
        }
        let preview = render::preview_in(self.app(), pane_area(self.size, Pane::Results));
        // A control that takes no drag acts on the press.
        let (pane, control) = match areas(self.size, limit).control_at(at) {
            _ if preview.is_some_and(|preview| preview.contains(at)) => (None, Some(Target::Look)),
            Some(Control::Focus(focus)) => match focus {
                Focus::Results => (Some(Pane::Results), None),
                Focus::History => (Some(Pane::History), None),
                Focus::Pattern => (None, Some(Target::Pattern)),
                Focus::Limit => (None, Some(Target::Limit)),
                Focus::Download => (None, Some(Target::Download)),
            },
            Some(Control::Back) => (None, Some(Target::Back)),
            None => (None, None),
        };
        match kind {
            MouseEventKind::Down(MouseButton::Left) => {
                let flow = self.on_button(Button::Press(pane), at);
                match control {
                    Some(control) => self.send(driver::Input::Click(control)),
                    None => flow,
                }
            }
            MouseEventKind::Drag(MouseButton::Left) => self.on_button(Button::Drag, at),
            MouseEventKind::Up(MouseButton::Left) => self.on_button(Button::Release, at),
            MouseEventKind::ScrollUp => self.on_wheel(pane, Wheel::Up),
            MouseEventKind::ScrollDown => self.on_wheel(pane, Wheel::Down),
            MouseEventKind::Down(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Drag(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Up(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Moved
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => self.send(driver::Input::Other),
        }
    }

    /// Apply a mouse event that is on no answer while a preview is open.
    fn on_look_mouse(&mut self, kind: MouseEventKind, at: Position) -> Flow {
        let area = self.look_area();
        let app = self.driver.app();
        let control = app
            .look()
            .and_then(|open| look::control_at(open, area, render::marks_columns(app), at));
        let mut turn = |wheel: fn(usize) -> Wheel| {
            if area.contains(at)
                && let Some(scrolled) = &mut self.scrolled
            {
                scrolled.wheel(wheel(usize::from(WHEEL_ROWS)));
            }
        };
        let input = match kind {
            MouseEventKind::Down(MouseButton::Left) => match control {
                Some(control) => {
                    if control == Target::ReadOn {
                        // The press alone changes nothing that the loop has to hear of.
                        self.send(driver::Input::Press(PressOn::ReadOn));
                    }
                    driver::Input::Click(control)
                }
                None => driver::Input::Other,
            },
            MouseEventKind::ScrollUp => {
                turn(Wheel::Up);
                driver::Input::Other
            }
            MouseEventKind::ScrollDown => {
                turn(Wheel::Down);
                driver::Input::Other
            }
            MouseEventKind::Down(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Drag(_)
            | MouseEventKind::Up(_)
            | MouseEventKind::Moved
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => driver::Input::Other,
        };
        self.send(input)
    }

    /// Apply a mouse event that is on no answer while the help is open.
    fn on_help_mouse(&mut self, kind: MouseEventKind, at: Position) -> Flow {
        let area = self.look_area();
        let mut turn = |wheel: Wheel| {
            if let Some(help) = self.help.as_mut().filter(|_| area.contains(at)) {
                help.wheel(wheel, area);
            }
        };
        let mut input = driver::Input::Other;
        match kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if let Some(click) = help::click_at(area, at) {
                    input = driver::Input::Click(Target::Help(click));
                }
            }
            MouseEventKind::ScrollUp => turn(Wheel::Up(WHEEL_ROWS.into())),
            MouseEventKind::ScrollDown => turn(Wheel::Down(WHEEL_ROWS.into())),
            MouseEventKind::Down(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Drag(_)
            | MouseEventKind::Up(_)
            | MouseEventKind::Moved
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => {}
        }
        self.send(input)
    }

    /// Where an open preview or the help is.
    fn look_area(&self) -> Rect {
        areas(self.size, LimitShown::No).look()
    }

    /// The answer whose words are at `at`.
    fn answer_at(&self, at: Position) -> Option<AnswerRef> {
        let status = areas(self.size, LimitShown::No).status;
        let says = render::answer_at(self.app(), status, at)?;
        self.app().view().answer(says)
    }

    /// Apply an event of the left button to the text selection, and tell the
    /// driver of it.
    fn on_button(&mut self, button: Button, at: Position) -> Flow {
        // The lines are read before the driver has the event, since any
        // input refreshes the history, which can move its rows.
        let held = self.selection.take();
        let text = |pane| self.pane_text(pane);
        let (selection, act) = Selection::on_mouse(held, button, at, text, &self.clipboard);
        self.selection = selection;
        let input = match (&act, button) {
            (Act::Click(pane, line), _) => self
                .target(*pane, *line, at)
                .map_or(driver::Input::Other, driver::Input::Click),
            (Act::Nothing | Act::Copy { .. }, Button::Press(_)) => {
                driver::Input::Press(PressOn::Elsewhere)
            }
            (Act::Nothing | Act::Copy { .. }, Button::Drag | Button::Release) => {
                driver::Input::Other
            }
        };
        let flow = self.send(input);
        match act {
            Act::Copy { text, mode } => Flow::Copy { text, mode },
            Act::Nothing | Act::Click(_, _) => flow,
        }
    }

    /// What a click at `at`, on this line of the pane's window, is on.
    fn target(&self, pane: Pane, line: usize, at: Position) -> Option<Target> {
        let view = self.app().view();
        let row = view.row_ref(pane, view.scroll(pane).offset() + line)?;
        Some(
            if render::in_mark_column(pane, pane_area(self.size, pane), at) {
                Target::Mark(row)
            } else {
                Target::Row(row)
            },
        )
    }

    fn on_wheel(&mut self, pane: Option<Pane>, wheel: impl Fn(usize) -> Wheel) -> Flow {
        self.send(match pane {
            Some(pane) => driver::Input::Wheel {
                pane,
                wheel: wheel(usize::from(WHEEL_ROWS / render::rows_each(pane))),
            },
            None => driver::Input::Other,
        })
    }

    fn shown(&self, pane: Pane) -> Vec<Shown> {
        render::shown(self.app().view(), pane, pane_height(self.size, pane))
    }

    /// The lines of a pane that can be selected, and where they are.
    fn pane_text(&self, pane: Pane) -> PaneText {
        PaneText {
            inner: render::inside(pane_area(self.size, pane)),
            rows_each: render::rows_each(pane),
            lines: self.shown(pane),
        }
    }

    /// Drop a text selection whose lines are no longer as they were.
    fn check_selection(&mut self) {
        if let Some(selection) = self.selection.take() {
            let lines = self.shown(selection.pane());
            self.selection = selection.check(&lines);
        }
    }
}

#[cfg(test)]
impl<S: PageSource> Screen<S> {
    pub(crate) fn driver(&self) -> &Driver<S> {
        &self.driver
    }

    pub(crate) fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    pub(crate) fn size(&self) -> Size {
        self.size
    }

    /// The text selected with the mouse.
    pub(crate) fn selection(&self) -> Option<&Selection> {
        self.selection.as_ref()
    }

    pub(crate) fn set_clipboard(&mut self, env: clipboard::Env) {
        self.clipboard = env;
    }
}

/// Where the controls are.
fn areas(size: Size, limit: LimitShown) -> render::Areas {
    render::layout(Rect::from((Position::ORIGIN, size)), limit)
}

/// Where a pane is. The limit control takes its room from the pattern box
/// alone, so the panes are the same with it and without.
fn pane_area(size: Size, pane: Pane) -> Rect {
    areas(size, LimitShown::No).pane(pane)
}

/// A pane's capacity in items.
fn pane_height(size: Size, pane: Pane) -> usize {
    render::pane_height(pane, pane_area(size, pane))
}

pub(super) fn viewport(size: Size) -> Viewport {
    Viewport {
        results: pane_height(size, Pane::Results),
        history: pane_height(size, Pane::History),
        count_line: true,
    }
}
