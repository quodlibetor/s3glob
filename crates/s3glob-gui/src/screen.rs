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
use s3glob::app::driver::{Config, Driver, Flow, Held, Input, PressOn, Selected, Target, Viewport};
use s3glob::app::input::Pane;
use s3glob::app::key::Key;
use s3glob::app::line_edit::{LineBox, selects_all};
use s3glob::app::state::BoxId;
use s3glob::listing::PageSource;
use s3glob::session::Clock;

use crate::draw::entries::EntriesTable;
use crate::fit::drawn;
use crate::keys::keymap;
use crate::list::{Panes, Shape};
use crate::page::{self, BoxAct, Feed, Page, Wires};
use crate::preview::Preview;
use crate::shell::{Entered, Exit, Host};
use crate::text_box::{Content, TextBox};
use crate::{clipboard, draw, picture};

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

/// Told the text for the start screen's box, once the bucket is closed.
pub type Back = Box<dyn FnOnce(String, &mut Window, &mut gpui::App)>;

/// What follows once the bucket is closed.
#[derive(Debug, Clone)]
enum Then {
    /// The app ends.
    Exit(Exit),
    /// The start screen, with this text in its box.
    Back(String),
}

/// A bucket that is being closed.
struct Ending {
    then: Then,
    /// Waits until it is.
    _closing: Task<()>,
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
    answers: draw::Place,
    read_on: draw::Place,
    /// An open preview's text, image or list, once there is one.
    preview: Option<Preview>,
    /// That of whichever preview shows an archive.
    entries: EntriesTable,
    /// Set once the bucket is left, by either way. From then on nothing that a
    /// person does is applied, and the driver isn't polled. Only a new size still
    /// is, which starts nothing.
    ending: Option<Ending>,
    /// Taken when it is called.
    back: Option<Back>,
    wires: Wires,
    /// Closes the bucket when the platform ends the app.
    _at_quit: Subscription,
}

impl<S: PageSource + 'static> Screen<S> {
    pub fn new(
        config: Config<S>,
        clock: Arc<dyn Clock>,
        host: Host,
        back: Back,
        feed: Feed,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        window.set_window_title(&drawn(&format!("s3://{} · s3glob", config.bucket())));
        let room = Room::new(window.scale_factor());
        let driver = {
            let _entered = host.runtime.enter();
            let config = config
                .saving_to(host.first_to.as_ref().to_owned())
                .showing_images(Arc::new(picture::decode));
            Driver::new(config, room.viewport())
        };
        // Weak, since the screen holds what holds this.
        let this = cx.weak_entity();
        let entries: draw::entries::ReadEntries =
            Rc::new(move |cx| this.upgrade()?.read(cx).driver.app().look()?.entries());
        let entries = EntriesTable::new(entries, window, cx);
        let at_quit = cx.on_app_quit(|this, _| {
            // Here and not in the future, which gpui drops after 200 ms. No
            // platform bounds the hook itself in less than `STOP_WAIT`.
            let stopped = this.driver.close();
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
            answers: draw::Place::default(),
            read_on: draw::Place::default(),
            preview: None,
            entries,
            ending: None,
            back: Some(back),
            wires: Wires::new(feed, window, cx),
            _at_quit: at_quit,
        }
    }

    /// Apply `input`, draw what it changed, and end the app if it says so.
    pub fn send(&mut self, input: Input, window: &mut Window, cx: &mut Context<Self>) {
        let had_keys = self.driver.app().box_with_keys();
        let had_look = self.driver.app().look().is_some();
        let had_help = self.driver.app().help();
        let flow = {
            let _entered = self.host.runtime.enter();
            self.panes.apply(&mut self.driver, input)
        };
        cx.notify();
        if self.driver.app().box_with_keys() != had_keys {
            // A box's open menu may have them, and would keep them.
            window.focus(&self.wires.focus, cx);
        }
        self.follow_look(had_look, window, cx);
        self.wires
            .follow_help(had_help, self.driver.app().help(), window, cx);
        match flow {
            Flow::Continue => {}
            Flow::Scroll(step) => {
                if let Some(preview) = &self.preview {
                    preview.scroll(step, cx);
                }
            }
            Flow::Copy(text) => clipboard::write(text, cx),
            Flow::Quit => self.end(Exit::Quit, window, cx),
            Flow::Back(text) => self.close(Then::Back(text), window, cx),
        }
    }

    /// Make the text, the image or the list of a preview that has got one, and free that of a
    /// closed one. A preview has none when it opens, so it is never another file's.
    fn follow_look(&mut self, was_open: bool, window: &mut Window, cx: &mut Context<Self>) {
        let look = self.driver.app().look();
        if was_open && look.is_none() {
            self.wires.uncovered();
            // A press in the text took them there.
            window.focus(&self.wires.focus, cx);
        }
        let Some(look) = look.filter(|look| !look.is_fetching()) else {
            self.preview = None;
            return;
        };
        if self.preview.is_none() {
            let fit = draw::Paint::new(window, cx).small();
            self.preview = Preview::of(look, &self.entries, &fit, window, cx);
        }
    }

    /// Send what a person does with the mouse or the keyboard.
    fn send_by_hand(&mut self, input: Input, window: &mut Window, cx: &mut Context<Self>) {
        // Nothing may start a download while the bucket is being closed.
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

    /// End the app: close the bucket, then the window, and exit. While the bucket
    /// is being closed to go back, the app ends instead. Nothing, if it is ending
    /// already.
    pub fn end(&mut self, exit: Exit, window: &Window, cx: &mut Context<Self>) {
        self.close(Then::Exit(exit), window, cx);
    }

    /// Close the bucket, and do `then` once it is closed.
    fn close(&mut self, then: Then, window: &Window, cx: &mut Context<Self>) {
        if let Some(ending) = &mut self.ending {
            match (&ending.then, &then) {
                (Then::Back(_), Then::Exit(_)) => ending.then = then,
                (Then::Exit(_), _) | (Then::Back(_), Then::Back(_)) => {}
            }
            return;
        }
        let closed = Entered::new(self.host.runtime.clone(), self.driver.close());
        let closing = cx.spawn_in(window, async move |this, cx| {
            closed.await;
            // An error is that the window is gone already.
            let _ = cx.update(|window, cx| {
                // All in this one update, or an exit that comes between would be
                // lost with the page.
                let Ok(Some((then, host, back))) = this.update(cx, |this, _| {
                    let then = this.ending.as_ref()?.then.clone();
                    Some((then, this.host.clone(), this.back.take()))
                }) else {
                    return;
                };
                match then {
                    Then::Exit(exit) => {
                        window.remove_window();
                        host.exit(exit, cx);
                    }
                    Then::Back(text) => {
                        if let Some(back) = back {
                            back(text, window, cx);
                        }
                    }
                }
            });
        });
        self.ending = Some(Ending {
            then,
            _closing: closing,
        });
        // For the cover, which takes what the mouse does.
        cx.notify();
    }

    /// The person goes back by a menu of the app's, whose window may be minimised.
    pub fn go_back(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.send_by_hand(Input::Click(Target::Back), window, cx);
        come_forward(window, cx);
    }
}

/// Show the window, though it is minimised or behind another.
fn come_forward(window: &Window, cx: &mut gpui::App) {
    cx.activate(true);
    window.activate_window();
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

    /// There is none here.
    fn list_takes(&self, _: Option<&Key>, _: &gpui::App) -> Option<page::Route> {
        None
    }

    fn drops_repeats(&self) -> bool {
        self.driver.drops_repeats()
    }

    fn copied(&self, cx: &gpui::App) -> Option<String> {
        match &self.preview {
            Some(preview) => preview.text()?.selected(cx),
            None => self.driver.app().copied(),
        }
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
        // Nothing has to wake it again: the page goes once the bucket is closed.
        if self.ending.is_some() {
            return Poll::Pending;
        }
        let next = self.driver.poll_input(task);
        next.map(|input| self.send(input, window, cx))
    }

    fn on_press(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let is_on = |place: &draw::Place| {
            let place = place.borrow();
            place.as_ref().is_some_and(|it| it.is_hovered(window))
        };
        let on = if is_on(&self.answers) {
            PressOn::Answer
        } else if is_on(&self.read_on) {
            PressOn::ReadOn
        } else {
            PressOn::Elsewhere
        };
        self.send_by_hand(Input::Press(on), window, cx);
    }

    fn on_key(&mut self, key: Key, held: Held, window: &mut Window, cx: &mut Context<Self>) {
        let selects_all = selects_all(&key, keymap(cx.platform_info().os));
        let selected = Selected::Nothing;
        let key = Input::Key {
            key,
            held,
            selected,
        };
        self.send_by_hand(key, window, cx);
        // To the core it is no key of a preview's.
        if let Some(text) = self.preview.as_ref().and_then(Preview::text)
            && selects_all
        {
            text.select_all(window, cx);
        }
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

    fn on_paste(&mut self, text: String, window: &mut Window, cx: &mut Context<Self>) {
        self.send_by_hand(Input::Paste(text), window, cx);
    }

    /// The core ends the app, or asks first, which has to be seen. A bucket that is
    /// being closed has nothing more to lose.
    fn on_close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.ending.is_some() {
            self.end(Exit::Quit, window, cx);
            return;
        }
        self.send_by_hand(Input::Close, window, cx);
        if self.driver.app().view().asked().is_some() {
            come_forward(window, cx);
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
        // The frame that is made now says anew where they are.
        *self.answers.borrow_mut() = None;
        *self.read_on.borrow_mut() = None;
        let hooks = draw::Hooks {
            app,
            drew,
            clicked,
            answers: Rc::clone(&self.answers),
            read_on: Rc::clone(&self.read_on),
            text_boxes: self.text_boxes.clone(),
            focus: self.wires.focus.clone(),
            help_focus: self.wires.help_focus.clone(),
            preview: self.preview.clone(),
            results: self.panes.handle(Pane::Results).clone(),
            history: self.panes.handle(Pane::History).clone(),
        };
        let look = Rc::new(draw::Look::new(self.panes.room(), hooks, window, cx));
        let app = self.driver.app();
        page::root(self, cx)
            .child(draw::screen(app, self.clock.now(), &look, window, cx))
            .children(self.ending.is_some().then(draw::cover))
    }
}

#[cfg(test)]
impl<S: PageSource> Screen<S> {
    pub(crate) fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    pub(crate) fn is_ending(&self) -> bool {
        self.ending.is_some()
    }

    pub(crate) fn preview(&self) -> &Preview {
        self.preview.as_ref().unwrap()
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
