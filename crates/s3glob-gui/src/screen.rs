//! The screen of a connected bucket: the core's [`Driver`], what each input
//! does to it, and the end (ARCHITECTURE.md § *The shared app core* § *In the
//! GUI*). The keys, the presses and the loop are `page`'s, and what it looks
//! like is `draw`'s.

use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use gpui::{
    Context, Entity, IntoElement, ParentElement as _, Pixels, Render, Size, Subscription, Task,
    Window,
};
use s3glob::app::driver::{Config, Driver, Flow, Held, Input, Selected, Target, Viewport};
use s3glob::app::input::Pane;
use s3glob::app::key::Key;
use s3glob::app::line_edit::LineBox;
use s3glob::app::state::BoxId;
use s3glob::listing::PageSource;
use s3glob::session::Clock;

use crate::fit::drawn;
use crate::list::{Panes, Shape};
use crate::page::{self, BoxAct, Feed, Page, Wires};
use crate::shell::{Entered, Exit, Host};
use crate::text_box::{Content, TextBox};
use crate::{clipboard, draw};

/// A part of the window whose size decides what is drawn in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Results,
    History,
    /// The status line.
    Status,
    /// The sheet's list of local paths.
    Preview,
}

/// The room inside each part, as last drawn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Room {
    /// The window's device pixels for one of its own.
    scale: f32,
    results: Size<Pixels>,
    history: Size<Pixels>,
    status: Size<Pixels>,
    preview: Size<Pixels>,
}

impl Room {
    pub fn new(scale: f32) -> Self {
        Room {
            scale,
            results: Size::default(),
            history: Size::default(),
            status: Size::default(),
            preview: Size::default(),
        }
    }

    pub fn scale(&self) -> f32 {
        self.scale
    }

    pub fn of(&self, part: Part) -> Size<Pixels> {
        match part {
            Part::Results => self.results,
            Part::History => self.history,
            Part::Status => self.status,
            Part::Preview => self.preview,
        }
    }

    pub fn set(&mut self, part: Part, size: Size<Pixels>, scale: f32) {
        self.scale = scale;
        *match part {
            Part::Results => &mut self.results,
            Part::History => &mut self.history,
            Part::Status => &mut self.status,
            Part::Preview => &mut self.preview,
        } = size;
    }

    pub fn viewport(&self) -> Viewport {
        let Room {
            scale,
            results,
            history,
            status: _,
            preview: _,
        } = *self;
        Viewport {
            results: draw::items_in(Pane::Results, results.height, scale),
            history: draw::items_in(Pane::History, history.height, scale),
            // A scrollbar says that there are more.
            count_line: false,
        }
    }

    /// The sizes of the list of `pane`, which has `len` items.
    pub fn shape(&self, pane: Pane, len: usize) -> Shape {
        let part = match pane {
            Pane::Results => Part::Results,
            Pane::History => Part::History,
        };
        Shape {
            item: draw::item_height(pane, self.scale),
            height: self.of(part).height,
            len,
        }
    }
}

/// The app's text boxes.
#[derive(Clone)]
pub struct TextBoxes {
    pattern: Entity<TextBox>,
    limit: Entity<TextBox>,
    to: Entity<TextBox>,
}

impl TextBoxes {
    pub fn get(&self, id: BoxId) -> &Entity<TextBox> {
        match id {
            BoxId::Pattern => &self.pattern,
            BoxId::Limit => &self.limit,
            BoxId::To => &self.to,
        }
    }
}

pub struct Screen<S: PageSource> {
    driver: Driver<S>,
    /// What listings' ages are counted to.
    clock: Arc<dyn Clock>,
    /// Its runtime is entered to make the driver and around each `apply`. A
    /// poll needs none.
    host: Host,
    /// The room of the last frame, and where the lists are in it.
    panes: Panes,
    text_boxes: TextBoxes,
    /// Set once the app is to end: it waits for the downloads to stop.
    ending: Option<Task<()>>,
    wires: Wires,
    /// Stops the downloads when the platform ends the app.
    _at_quit: Subscription,
}

impl<S: PageSource + 'static> Screen<S> {
    pub fn new(
        config: Config<S>,
        clock: Arc<dyn Clock>,
        host: Host,
        feed: Feed,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        window.set_window_title(&drawn(&format!("s3://{} · s3glob", config.bucket())));
        let room = Room::new(window.scale_factor());
        let driver = {
            let _entered = host.runtime.enter();
            let config = config.saving_to(host.first_to.as_ref().to_owned());
            Driver::new(config, room.viewport())
        };
        let at_quit = cx.on_app_quit(|this, _| {
            // Here and not in the future, which gpui drops after 200 ms. No
            // platform bounds the hook itself in less than `STOP_WAIT`.
            let stopped = this.driver.stop_downloads();
            this.host.runtime.block_on(stopped);
            std::future::ready(())
        });
        Screen {
            driver,
            clock,
            host,
            panes: Panes::new(room),
            text_boxes: TextBoxes {
                pattern: page::text_box(BoxId::Pattern, cx),
                limit: page::text_box(BoxId::Limit, cx),
                to: page::text_box(BoxId::To, cx),
            },
            ending: None,
            wires: Wires::new(feed, window, cx),
            _at_quit: at_quit,
        }
    }

    /// Apply `input`, draw what it changed, and end the app if it says so.
    pub fn send(&mut self, input: Input, window: &mut Window, cx: &mut Context<Self>) {
        let had_keys = self.driver.app().box_with_keys();
        let flow = {
            let _entered = self.host.runtime.enter();
            self.panes.apply(&mut self.driver, input)
        };
        cx.notify();
        if self.driver.app().box_with_keys() != had_keys {
            // A box's open menu may have them, and would keep them.
            window.focus(&self.wires.focus, cx);
        }
        match flow {
            Flow::Continue => {}
            Flow::Copy(text) => clipboard::write(text, cx),
            Flow::Quit => self.end(Exit::Quit, window, cx),
        }
    }

    /// Send what a person does with the mouse or the keyboard.
    fn send_by_hand(&mut self, input: Input, window: &mut Window, cx: &mut Context<Self>) {
        // Nothing may start a download while they are being stopped.
        if self.ending.is_none() {
            self.send(input, window, cx);
        }
    }

    fn drew(
        &mut self,
        part: Part,
        size: Size<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let _entered = self.host.runtime.enter();
        self.panes
            .drew(&mut self.driver, part, size, window.scale_factor());
        // A new width cuts the words elsewhere.
        cx.notify();
    }

    /// End the app: stop the downloads, wait until they have removed their
    /// unfinished files, then close the window and exit. Nothing, if it is
    /// ending already.
    pub fn end(&mut self, exit: Exit, window: &Window, cx: &mut Context<Self>) {
        if self.ending.is_some() {
            return;
        }
        let stopped = Entered::new(self.host.runtime.clone(), self.driver.stop_downloads());
        let host = self.host.clone();
        self.ending = Some(cx.spawn_in(window, async move |_, cx| {
            stopped.await;
            // An error is that the window is gone already.
            let _ = cx.update(|window, cx| {
                window.remove_window();
                host.exit(exit, cx);
            });
        }));
    }
}

impl<S: PageSource + 'static> Page for Screen<S> {
    type Box = BoxId;
    const BOXES: &'static [BoxId] = &[BoxId::Pattern, BoxId::Limit, BoxId::To];

    fn wires(&self) -> &Wires {
        &self.wires
    }

    fn text_box(&self, id: BoxId) -> &Entity<TextBox> {
        self.text_boxes.get(id)
    }

    fn content(&self, id: BoxId) -> Option<Content> {
        let has_keys = self.box_with_keys() == Some(id) && self.ending.is_none();
        // The limit's digits are the core's keys, as its commands are.
        let types = match id {
            BoxId::Pattern | BoxId::To => true,
            BoxId::Limit => false,
        };
        Some(page::content(self.line(id)?, has_keys, types))
    }

    fn line(&self, id: BoxId) -> Option<&LineBox> {
        self.driver.app().text_box(id)
    }

    fn box_with_keys(&self) -> Option<BoxId> {
        self.driver.app().box_with_keys()
    }

    fn types_in_box(&self, key: &Key) -> bool {
        self.driver.app().types_in_box(key)
    }

    fn drops_repeats(&self) -> bool {
        self.driver.drops_repeats()
    }

    fn copied(&self) -> Option<String> {
        self.driver.app().copied()
    }

    fn refuses_edits(&self) -> bool {
        self.ending.is_some()
    }

    fn poll_own(
        &mut self,
        task: &mut TaskContext<'_>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Poll<()> {
        let next = self.driver.poll_input(task);
        next.map(|input| self.send(input, window, cx))
    }

    fn on_press(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.send_by_hand(Input::Press, window, cx);
    }

    fn on_key(&mut self, key: Key, held: Held, window: &mut Window, cx: &mut Context<Self>) {
        let selected = Selected::Nothing;
        let key = Input::Key {
            key,
            held,
            selected,
        };
        self.send_by_hand(key, window, cx);
    }

    fn on_box(&mut self, id: BoxId, act: BoxAct, window: &mut Window, cx: &mut Context<Self>) {
        let input = match act {
            BoxAct::Press => Input::Click(match id {
                BoxId::Pattern => Target::Pattern,
                BoxId::Limit => Target::Limit,
                BoxId::To => Target::To,
            }),
            BoxAct::Text(act) => Input::Text { text_box: id, act },
        };
        self.send_by_hand(input, window, cx);
    }

    /// The core ends the app, or asks first, which a minimised window or one
    /// behind another has to come forward for.
    fn on_close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.send_by_hand(Input::Close, window, cx);
        if self.driver.app().view().asked().is_some() {
            cx.activate(true);
            window.activate_window();
        }
    }
}

impl<S: PageSource + 'static> Render for Screen<S> {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        {
            let _entered = self.host.runtime.enter();
            self.panes.hear(&mut self.driver);
        }
        let this = cx.weak_entity();
        let clicked: draw::Clicked = Rc::new(move |target, window, cx| {
            // An error is that the window is gone.
            let _ = this.update(cx, |this, cx| {
                this.send_by_hand(Input::Click(target), window, cx);
            });
        });
        let this = cx.entity();
        let app: draw::ReadApp = Rc::new(move |cx| this.read(cx).driver.app());
        let this = cx.weak_entity();
        let drew: draw::Drew = Rc::new(move |part, size, window, cx| {
            // After the frame: a screen can't change while it is drawn.
            let this = this.clone();
            window.defer(cx, move |window, cx| {
                let _ = this.update(cx, |this, cx| this.drew(part, size, window, cx));
            });
        });
        let hooks = draw::Hooks {
            app,
            drew,
            clicked,
            text_boxes: self.text_boxes.clone(),
            focus: self.wires.focus.clone(),
            results: self.panes.handle(Pane::Results).clone(),
            history: self.panes.handle(Pane::History).clone(),
        };
        let look = Rc::new(draw::Look::new(self.panes.room(), hooks, window, cx));
        let app = self.driver.app();
        page::root(self, cx)
            .child(draw::screen(app, self.clock.now(), &look))
            .children((!app.takes_mouse()).then(draw::cover))
    }
}

#[cfg(test)]
impl<S: PageSource> Screen<S> {
    pub(crate) fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    /// Go on with `driver`, in the room that there is, as if it had been this
    /// screen's.
    pub(crate) fn show(&mut self, driver: Driver<S>, window: &mut Window, cx: &mut Context<Self>) {
        let _entered = self.host.runtime.enter();
        self.driver = driver;
        self.panes = Panes::new(self.panes.room());
        let viewport = Input::Viewport(self.viewport());
        // It never quits.
        let _: Flow = self.panes.apply(&mut self.driver, viewport);
        window.focus(&self.wires.focus, cx);
        cx.notify();
    }

    pub(crate) fn is_ending(&self) -> bool {
        self.ending.is_some()
    }

    pub(crate) fn driver(&self) -> &Driver<S> {
        &self.driver
    }

    pub(crate) fn viewport(&self) -> Viewport {
        self.panes.room().viewport()
    }

    pub(crate) fn text_box_of(&self, id: BoxId) -> Entity<TextBox> {
        self.text_boxes.get(id).clone()
    }
}
