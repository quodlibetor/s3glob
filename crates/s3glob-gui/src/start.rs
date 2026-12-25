//! The start screen in a window (ARCHITECTURE.md § The start screen): the
//! core's [`Start`], what each input does to it, and handing over the bucket
//! that opened. What it looks like is `draw::start`'s.

use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use gpui::{Context, Entity, IntoElement, ParentElement as _, Pixels, Render, Size, Window};
use s3glob::app::driver::Held;
use s3glob::app::key::Key;
use s3glob::app::line_edit::LineBox;
use s3glob::app::scroll::Scroll;
use s3glob::app::start::{
    Field, Flow, Input, Opened, Start, StartBox, StartFocus, StartViewport, Target,
};
use s3glob::session::Clock;

use crate::choices::ChoiceList;
use crate::clipboard;
use crate::draw::start::{self as draw, Part, Room, TextBoxes};
use crate::list::{List, Scrolls, Shape};
use crate::page::{self, BoxAct, Feed, Page, Wires};
use crate::shell::{Exit, Host};
use crate::text_box::{Content, TextBox};

/// Told the bucket that opened, once the screen is done.
pub type Open = Box<dyn Fn(Opened, &mut Window, &mut gpui::App)>;

/// The core's list, in this room.
struct Searches<'a> {
    start: &'a mut Start,
    room: Room,
}

impl Scrolls for Searches<'_> {
    fn position(&self) -> (Scroll, Shape) {
        let shape = self.room.shape(self.start.rows());
        (self.start.scroll(), shape)
    }

    /// While a bucket is being opened, too.
    fn takes_mouse(&self) -> bool {
        true
    }

    fn scrolled_to(&mut self, first: usize, whole: usize) {
        // It is always to go on.
        let _: Flow = self.start.apply(Input::ScrolledTo { first, whole });
    }
}

pub struct StartScreen {
    start: Start,
    /// What the searches' ages are counted to.
    clock: Arc<dyn Clock>,
    /// Its runtime is entered around each `apply`. A poll needs none.
    host: Host,
    open: Open,
    /// The room of the last frame, and where the list is in it.
    room: Room,
    list: List,
    text_boxes: TextBoxes,
    choices: [ChoiceList; 3],
    wires: Wires,
}

impl StartScreen {
    pub fn new(
        start: Start,
        clock: Arc<dyn Clock>,
        host: Host,
        open: Open,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        window.set_window_title("s3glob");
        let mut choices = ChoiceList::all(window, cx);
        for list in &mut choices {
            list.follow(&start, window, cx);
        }
        StartScreen {
            start,
            clock,
            host,
            open,
            room: Room::new(window.scale_factor()),
            list: List::default(),
            text_boxes: TextBoxes {
                bucket: page::text_box(StartBox::Bucket, cx),
                endpoint: page::text_box(StartBox::Endpoint, cx),
                region: page::text_box(StartBox::Region, cx),
                delimiter: page::text_box(StartBox::Delimiter, cx),
            },
            choices,
            wires: Wires::new(Feed::Loop, window, cx),
        }
    }

    /// Apply `input`, draw what it changed, and do what follows from it.
    pub fn send(&mut self, input: Input, window: &mut Window, cx: &mut Context<Self>) {
        let before = (self.start.focus(), self.start.is_connecting());
        let had_help = self.start.help();
        let flow = {
            let _entered = self.host.runtime.enter();
            let (start, room) = (&mut self.start, self.room);
            self.list.hear(&mut Searches { start, room });
            let flow = start.apply(input);
            self.list.follow(&mut Searches { start, room });
            flow
        };
        cx.notify();
        for list in &mut self.choices {
            list.follow(&self.start, window, cx);
        }
        let list = self.list_with_keys();
        if (self.start.focus(), self.start.is_connecting()) != before
            && !list.is_some_and(|list| list.control.contains_focused(window, cx))
        {
            // A box's open menu or a list may have them, and would keep them.
            window.focus(&self.wires.focus, cx);
        }
        if self.start.is_connecting() != before.1 {
            self.wires.becomes_another();
        }
        self.wires
            .follow_help(had_help, self.start.help(), window, cx);
        match flow {
            // The window scrolls no help: it is whole.
            Flow::Continue | Flow::Scroll(_) => {}
            Flow::Copy(text) => clipboard::write(text, cx),
            Flow::Open(opened) => (self.open)(*opened, window, cx),
            // At once: there is nothing to wait for.
            Flow::Quit => self.host.exit(Exit::Quit, cx),
            Flow::LendTerminal | Flow::Fail(_) => {
                debug_assert!(false, "the core says these to an app in a terminal alone");
            }
        }
    }

    fn list_with_keys(&self) -> Option<&ChoiceList> {
        let mut lists = self.choices.iter();
        lists.find(|list| self.start.has_keys(list.at))
    }

    /// The window's keys went to the list that is `at`, which a click on
    /// `target` gives the core's.
    pub fn list_got_keys(
        &mut self,
        at: StartFocus,
        target: Target,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.start.has_keys(at) {
            self.send(Input::Click(target), window, cx);
        }
    }

    pub fn list_closed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.wires.uncovered();
        for list in &mut self.choices {
            list.follow(&self.start, window, cx);
        }
    }

    fn drew(&mut self, part: Part, size: Size<Pixels>, scale: f32, cx: &mut Context<Self>) {
        let _entered = self.host.runtime.enter();
        let before = self.viewport();
        self.room.set(part, size, scale);
        let now = self.viewport();
        if now != before {
            // It is always to go on.
            let _: Flow = self.start.apply(Input::Viewport(now));
        }
        let (start, room) = (&mut self.start, self.room);
        // gpui has drawn the list at this size, and kept it within its ends.
        // Nobody did that by hand, so the core doesn't hear of it.
        self.list.follow(&mut Searches { start, room });
        // A new width cuts the words elsewhere.
        cx.notify();
    }

    fn viewport(&self) -> StartViewport {
        StartViewport {
            rows: self.room.rows(),
            // A scrollbar says that there are more.
            count_line: false,
        }
    }
}

impl Page for StartScreen {
    type Box = StartBox;
    const BOXES: &'static [StartBox] = &[
        StartBox::Bucket,
        StartBox::Endpoint,
        StartBox::Region,
        StartBox::Delimiter,
    ];

    fn wires(&self) -> &Wires {
        &self.wires
    }

    fn text_box(&self, id: StartBox) -> &Entity<TextBox> {
        self.text_boxes.get(id)
    }

    fn content(&self, id: StartBox) -> Option<Content> {
        let line = self.line(id)?;
        let has_keys = self.box_with_keys() == Some(id);
        // While a bucket is being opened, an input method would compose into a
        // box that drops the text.
        let types = !self.start.is_connecting();
        Some(page::content(line, has_keys, types))
    }

    fn line(&self, id: StartBox) -> Option<&LineBox> {
        let shown = match id {
            StartBox::Bucket => true,
            StartBox::Endpoint | StartBox::Region | StartBox::Delimiter => {
                self.start.shows_fields()
            }
        };
        shown.then(|| self.start.text_of(id))
    }

    fn box_with_keys(&self) -> Option<StartBox> {
        self.start.box_with_keys()
    }

    fn types_in_box(&self, key: &Key) -> bool {
        self.start.types_in_box(key)
    }

    fn list_takes(&self, key: Option<&Key>, cx: &gpui::App) -> Option<page::Route> {
        self.list_with_keys()?.takes(key, cx)
    }

    /// No key answers a question here.
    fn drops_repeats(&self) -> bool {
        false
    }

    fn copied(&self, _: &gpui::App) -> Option<String> {
        self.start.copied()
    }

    fn refuses_edits(&self) -> bool {
        self.start.is_connecting()
    }

    fn poll_own(
        &mut self,
        task: &mut TaskContext<'_>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Poll<()> {
        let next = self.start.poll_input(task);
        next.map(|input| self.send(input, window, cx))
    }

    /// There is no question to withdraw.
    fn on_press(&mut self, _: &mut Window, _: &mut Context<Self>) {}

    fn on_key(&mut self, key: Key, held: Held, window: &mut Window, cx: &mut Context<Self>) {
        self.send(Input::Key { key, held }, window, cx);
    }

    fn on_box(&mut self, id: StartBox, act: BoxAct, window: &mut Window, cx: &mut Context<Self>) {
        let input = match act {
            BoxAct::Press => Input::Click(match id {
                StartBox::Bucket => Target::Box,
                StartBox::Endpoint => Target::Field(Field::Endpoint),
                StartBox::Region => Target::Field(Field::Region),
                StartBox::Delimiter => Target::Field(Field::Delimiter),
            }),
            BoxAct::Text(act) => Input::Text(id, act),
        };
        self.send(input, window, cx);
    }

    fn on_paste(&mut self, text: String, window: &mut Window, cx: &mut Context<Self>) {
        self.send(Input::Paste(text), window, cx);
    }

    fn on_close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.send(Input::Close, window, cx);
    }
}

impl Render for StartScreen {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        {
            let _entered = self.host.runtime.enter();
            let (start, room) = (&mut self.start, self.room);
            self.list.hear(&mut Searches { start, room });
        }
        // The core gave a list the keys, or a press beside it took them.
        if let Some(list) = self.list_with_keys()
            && self.wires.focus.is_focused(window)
        {
            window.focus(&list.control, cx);
        }
        let this = cx.entity();
        let read: draw::ReadStart = Rc::new(move |cx| &this.read(cx).start);
        let this = cx.weak_entity();
        let clicked = move |target, window: &mut Window, cx: &mut gpui::App| {
            // An error is that the screen is gone.
            let _ = this.update(cx, |this, cx| this.send(Input::Click(target), window, cx));
        };
        let this = cx.weak_entity();
        let drew = move |part, size, window: &mut Window, cx: &mut gpui::App| {
            // After the frame: a screen can't change while it is drawn.
            let this = this.clone();
            window.defer(cx, move |window, cx| {
                let scale = window.scale_factor();
                let _ = this.update(cx, |this, cx| this.drew(part, size, scale, cx));
            });
        };
        let look = Rc::new(draw::Look {
            paint: crate::draw::Paint::new(window, cx),
            room: self.room,
            window_width: window.viewport_size().width,
            hooks: draw::Hooks {
                start: read,
                drew: Rc::new(drew),
                clicked: Rc::new(clicked),
                text_boxes: self.text_boxes.clone(),
                choices: self.choices.each_ref().map(|it| (it.at, it.state.clone())),
                focus: self.wires.focus.clone(),
                help_focus: self.wires.help_focus.clone(),
                searches: self.list.handle().clone(),
            },
        });
        page::root(self, cx).child(draw::screen(&self.start, self.clock.now(), &look))
    }
}

#[cfg(test)]
impl StartScreen {
    pub(crate) fn start(&self) -> &Start {
        &self.start
    }

    pub(crate) fn the_box(&self, id: StartBox) -> Entity<TextBox> {
        self.text_boxes.get(id).clone()
    }
}
