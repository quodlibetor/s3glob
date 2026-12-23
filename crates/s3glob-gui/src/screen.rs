//! The window of a connected bucket: the core's [`Driver`], the loop that
//! gives it its own inputs, the keys and the mouse (ARCHITECTURE.md § *The
//! shared app core* § *In the GUI*). What it looks like is `draw`'s.

use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use gpui::{
    App as Gpui, AppContext as _, Context, Entity, FocusHandle, InteractiveElement as _,
    IntoElement, KeyDownEvent, Keystroke, MouseButton, MouseDownEvent, OperatingSystem,
    ParentElement as _, Pixels, Render, Role, Size, StatefulInteractiveElement as _, Styled as _,
    Subscription, Task, WeakEntity, Window, canvas, div,
};
use s3glob::app::driver::{Config, Driver, Flow, Held, Input, Selected, Target, Viewport};
use s3glob::app::input::Pane;
use s3glob::app::key::{Key, KeyCode};
use s3glob::app::line_edit::TextAct;
use s3glob::app::state::BoxId;
use s3glob::listing::PageSource;
use s3glob::session::Clock;

use crate::fit::drawn;
use crate::keys::{self, Clip, Closer};
use crate::list::{Panes, Shape};
use crate::shell::{Entered, Exit, Host};
use crate::text_box::{Content, Do, Out, TextBox, Wants};
use crate::{clipboard, draw};

/// The longest that inputs are applied before a frame may be drawn.
const BUDGET: Duration = Duration::from_millis(4);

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

/// Where a keystroke goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// Closes the window or the app.
    Close(Closer),
    /// To the open menu of a box.
    Menu,
    Clip(Clip),
    /// Opens a Mac's window of emoji and symbols.
    Palette,
    /// Opens the menu of the box.
    OpenMenu(BoxId),
    /// No key at all, or none of the app's.
    Nothing,
    /// To the platform, which has a use for it.
    System,
    /// To nobody: an input method had it, and will say what comes of it.
    Composing,
    /// To the platform, which gives back what it types.
    Typing,
    Core(Key),
}

impl Route {
    /// Whether the platform and the bindings get the key.
    fn lets_through(self) -> bool {
        match self {
            Route::Close(Closer::System) | Route::Menu | Route::System | Route::Typing => true,
            Route::Close(Closer::App)
            | Route::Clip(_)
            | Route::Palette
            | Route::OpenMenu(_)
            | Route::Nothing
            | Route::Composing
            | Route::Core(_) => false,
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
    /// Has the keys, so a screen reader follows the core's focus inside it.
    focus: FocusHandle,
    text_boxes: TextBoxes,
    /// Set once the app is to end: it waits for the downloads to stop.
    ending: Option<Task<()>>,
    /// Feeds the driver's own inputs. `None` in a test that does so itself.
    _loop: Option<Task<()>>,
    _keys: Subscription,
    _activation: Subscription,
    /// Stops the downloads when the platform ends the app.
    _at_quit: Subscription,
}

/// Who feeds the driver its own inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feed {
    Loop,
    /// A test, one at a time.
    #[cfg(test)]
    ByHand,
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
            Driver::new(config, room.viewport())
        };
        let focus = cx.focus_handle();
        window.focus(&focus, cx);

        let own = window.window_handle();
        let this = cx.weak_entity();
        // Before any binding, `Root`'s Tab among them. `on_key_down` gets a
        // stopped key even so, as the first listener, and only there does gpui
        // say whether the key is held. So the focus must stay on the screen's
        // element or inside it: a key pressed while nothing has the focus is
        // lost.
        let keys = cx.intercept_keystrokes(move |event, window, cx| {
            if window.window_handle() != own {
                return;
            }
            let (stroke, os) = (&event.keystroke, cx.platform_info().os);
            let route = this.read_with(cx, |this, cx| this.route(stroke, Held::No, os, cx));
            // An error is that the window is gone.
            if route.is_ok_and(|route| !route.lets_through()) {
                cx.stop_propagation();
            }
        });
        let activation = cx.observe_window_activation(window, |_, window, cx| {
            if !window.is_window_active() {
                // Afterwards: this screen can't be read while it is updated.
                let this = cx.weak_entity();
                window.defer(cx, move |window, cx| Self::settle(&this, window, cx));
            }
        });
        let this = cx.weak_entity();
        window.on_window_should_close(cx, move |window, cx| {
            Self::close(&this, window, cx);
            // Refused while there is a screen: ending it closes the window.
            this.upgrade().is_none()
        });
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
            focus,
            text_boxes: TextBoxes {
                pattern: Self::text_box(BoxId::Pattern, cx),
                limit: Self::text_box(BoxId::Limit, cx),
                to: Self::text_box(BoxId::To, cx),
            },
            ending: None,
            _loop: match feed {
                Feed::Loop => Some(Self::feed(window, cx)),
                #[cfg(test)]
                Feed::ByHand => None,
            },
            _keys: keys,
            _activation: activation,
            _at_quit: at_quit,
        }
    }

    fn text_box(id: BoxId, cx: &mut Context<Self>) -> Entity<TextBox> {
        let (read, tell) = (cx.weak_entity(), cx.weak_entity());
        let read = move |cx: &Gpui| read.upgrade()?.read(cx).content(id);
        let tell = move |out, window: &mut Window, cx: &mut Gpui| {
            // An error is that the window is gone.
            let _ = tell.update(cx, |this, cx| this.on_text_box(id, out, window, cx));
        };
        cx.new(|_| TextBox::new(Rc::new(read), Rc::new(tell)))
    }

    /// What the box shows, from the core.
    fn content(&self, id: BoxId) -> Option<Content> {
        let app = self.driver.app();
        let line = app.text_box(id)?;
        Some(Content {
            text: line.value().to_owned(),
            anchor: line.anchor(),
            head: line.cursor(),
            has_keys: app.box_with_keys() == Some(id) && self.ending.is_none(),
            // The limit's digits are the core's keys, as its commands are.
            types: match id {
                BoxId::Pattern | BoxId::To => true,
                BoxId::Limit => false,
            },
            can_undo: line.can_undo(),
            can_redo: line.can_redo(),
        })
    }

    fn on_text_box(&mut self, id: BoxId, out: Out, window: &mut Window, cx: &mut Context<Self>) {
        let act = match out {
            Out::Press => {
                let target = match id {
                    BoxId::Pattern => Target::Pattern,
                    BoxId::Limit => Target::Limit,
                    BoxId::To => Target::To,
                };
                return self.send_by_hand(Input::Click(target), window, cx);
            }
            Out::Replace { range, text } => TextAct::Replace { range, text },
            Out::Select { anchor, head } => TextAct::Select { anchor, head },
            Out::Do(Do::Undo) => TextAct::Undo,
            Out::Do(Do::Redo) => TextAct::Redo,
            Out::Do(Do::SelectAll) => TextAct::Select {
                anchor: 0,
                head: usize::MAX,
            },
            Out::Do(Do::Copy) => return self.clip(Clip::Copy, window, cx),
            Out::Do(Do::Cut) => return self.clip(Clip::Cut, window, cx),
            Out::Do(Do::Paste) => return self.clip(Clip::Paste, window, cx),
        };
        let text_box = id;
        self.send_by_hand(Input::Text { text_box, act }, window, cx);
    }

    /// Copy, cut or paste where the keys are.
    fn clip(&mut self, clip: Clip, window: &mut Window, cx: &mut Context<Self>) {
        let app = self.driver.app();
        let in_box = app
            .box_with_keys()
            .and_then(|id| Some((id, app.text_box(id)?.selection())));
        let (text, (text_box, range)) = match clip {
            Clip::Copy => {
                if let Some(copied) = app.copied() {
                    clipboard::write(copied, cx);
                }
                return;
            }
            Clip::Cut => {
                // With nothing selected, nothing is copied.
                let Some((in_box, copied)) = in_box.zip(app.copied()) else {
                    return;
                };
                // The cut would be refused, so nothing may be copied for it.
                if self.ending.is_some() {
                    return;
                }
                clipboard::write(copied, cx);
                (String::new(), in_box)
            }
            Clip::Paste => {
                let Some(in_box) = in_box else {
                    return;
                };
                let Some(pasted) = clipboard::read(cx) else {
                    return;
                };
                (pasted, in_box)
            }
        };
        let act = TextAct::Replace { range, text };
        self.send_by_hand(Input::Text { text_box, act }, window, cx);
    }

    /// End what is half done in the boxes: before a key, a press and the close,
    /// and when the window loses the keys. Not in an update of a box or of the screen.
    fn settle(this: &WeakEntity<Self>, window: &mut Window, cx: &mut Gpui) {
        for id in [BoxId::Pattern, BoxId::Limit, BoxId::To] {
            let Ok(text_box) = this.read_with(cx, |this, _| this.text_boxes.get(id).clone()) else {
                return;
            };
            let outs = text_box.update(cx, |text_box, cx| text_box.settle(window, cx));
            for out in outs {
                let _ = this.update(cx, |this, cx| this.on_text_box(id, out, window, cx));
            }
        }
    }

    /// The loop: apply what the driver has ready, for at most [`BUDGET`], ask
    /// for a frame, and let the rest of the app run before going on. It
    /// borrows the screen for one poll at a time.
    fn feed(window: &Window, cx: &mut Context<Self>) -> Task<()> {
        cx.spawn_in(window, async move |this, cx| {
            loop {
                let turn = poll_fn(|task| {
                    let turn = this.update_in(cx, |this, window, cx| {
                        let from = Instant::now();
                        let mut applied = false;
                        while from.elapsed() < BUDGET {
                            match this.driver.poll_input(task) {
                                Poll::Ready(input) => this.send(input, window, cx),
                                Poll::Pending if applied => break,
                                Poll::Pending => return Poll::Pending,
                            }
                            applied = true;
                        }
                        Poll::Ready(())
                    });
                    match turn {
                        Ok(turn) => turn.map(Ok),
                        Err(closed) => Poll::Ready(Err(closed)),
                    }
                })
                .await;
                if turn.is_err() {
                    return;
                }
                // Not `tokio`'s, which needs its own executor.
                let mut yielded = false;
                poll_fn(|task| {
                    if std::mem::replace(&mut yielded, true) {
                        return Poll::Ready(());
                    }
                    task.waker().wake_by_ref();
                    Poll::Pending
                })
                .await;
            }
        })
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
            window.focus(&self.focus, cx);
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

    /// A press anywhere, before anything under it hears of it.
    fn on_mouse_down(
        this: &WeakEntity<Self>,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Gpui,
    ) {
        Self::settle(this, window, cx);
        if event.button == MouseButton::Left {
            // An error is that the window is gone.
            let _ = this.update(cx, |this, cx| {
                this.send_by_hand(Input::Press, window, cx);
            });
        }
    }

    /// Where a keystroke goes: the one decider. The interceptor stops the key or
    /// lets it through by this, and the listener does the rest.
    fn route(&self, stroke: &Keystroke, held: Held, os: OperatingSystem, cx: &Gpui) -> Route {
        match self.route_of_press(stroke, os, cx) {
            route @ (Route::Close(_) | Route::Menu | Route::System) => route,
            // The platform would type it, and its text says of no key that it is
            // held.
            _ if held == Held::Yes && self.driver.drops_repeats() => Route::Nothing,
            route @ (Route::Clip(_)
            | Route::Palette
            | Route::OpenMenu(_)
            | Route::Nothing
            | Route::Composing
            | Route::Typing
            | Route::Core(_)) => route,
        }
    }

    /// The first that fits is it.
    fn route_of_press(&self, stroke: &Keystroke, os: OperatingSystem, cx: &Gpui) -> Route {
        if let Some(closer) = keys::closes(stroke, os) {
            return Route::Close(closer);
        }
        let app = self.driver.app();
        let has_keys = app.box_with_keys();
        let wants = has_keys.map(|id| self.text_boxes.get(id).read(cx).wants());
        if wants == Some(Wants::Every) {
            return Route::Menu;
        }
        if let Some(clip) = keys::clipboard(stroke, os) {
            return Route::Clip(clip);
        }
        if keys::opens_palette(stroke, os) {
            return Route::Palette;
        }
        if let Some(id) = has_keys.filter(|_| keys::opens_menu(stroke, os)) {
            return Route::OpenMenu(id);
        }
        if keys::is_systems(stroke, os) {
            return Route::System;
        }
        let Some(key) = keys::key(stroke, os) else {
            return Route::Nothing;
        };
        // The core quits on it, as a terminal does. On a Mac it is no key.
        if key.is_ctrl_c() {
            return Route::Nothing;
        }
        match wants {
            Some(Wants::Composing) if key.code == KeyCode::Other => Route::Composing,
            Some(Wants::Composing | Wants::Typing) if app.types_in_box(&key) => Route::Typing,
            Some(Wants::Every | Wants::Composing | Wants::Typing | Wants::Nothing) | None => {
                Route::Core(key)
            }
        }
    }

    /// Do what the route of a key says. A key that is let through comes here too,
    /// and nothing is done.
    fn on_key_down(
        this: &WeakEntity<Self>,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Gpui,
    ) {
        let KeyDownEvent {
            keystroke: stroke,
            is_held,
            prefer_character_input: _,
        } = event;
        let held = if *is_held { Held::Yes } else { Held::No };
        let os = cx.platform_info().os;
        // An error is that the window is gone.
        let Ok(route) = this.read_with(cx, |this, cx| this.route(stroke, held, os, cx)) else {
            return;
        };
        match route {
            // The system then sends no message to close, either.
            Route::Close(Closer::App | Closer::System) if held == Held::Yes => {}
            Route::Close(Closer::App) => Self::close(this, window, cx),
            Route::Close(Closer::System) | Route::Menu | Route::System | Route::Typing => return,
            Route::Nothing | Route::Composing => {}
            Route::Clip(clip) => {
                Self::settle(this, window, cx);
                let _ = this.update(cx, |this, cx| this.clip(clip, window, cx));
            }
            Route::Palette => {
                Self::settle(this, window, cx);
                window.show_character_palette();
            }
            Route::OpenMenu(id) => {
                Self::settle(this, window, cx);
                if let Ok(text_box) = this.read_with(cx, |this, _| this.text_boxes.get(id).clone())
                {
                    text_box.update(cx, |text_box, cx| text_box.open_menu(window, cx));
                }
            }
            Route::Core(key) => {
                Self::settle(this, window, cx);
                let _ = this.update(cx, |this, cx| {
                    let selected = Selected::Nothing;
                    let key = Input::Key {
                        key,
                        held,
                        selected,
                    };
                    this.send_by_hand(key, window, cx);
                });
            }
        }
        cx.stop_propagation();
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

    /// The person closes the window: the core ends the app, or asks first,
    /// which a minimised window or one behind another has to come forward for.
    /// Not in an update of the screen or of a box, as for `settle`.
    pub fn close(this: &WeakEntity<Self>, window: &mut Window, cx: &mut Gpui) {
        // Or an input method would get the answer.
        Self::settle(this, window, cx);
        // An error is that the window is gone.
        let _ = this.update(cx, |this, cx| {
            // Closes an open menu, which would get the answer.
            window.focus(&this.focus, cx);
            this.send_by_hand(Input::Close, window, cx);
            if this.driver.app().view().asked().is_some() {
                cx.activate(true);
                window.activate_window();
            }
        });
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
            focus: self.focus.clone(),
            results: self.panes.handle(Pane::Results).clone(),
            history: self.panes.handle(Pane::History).clone(),
        };
        let look = Rc::new(draw::Look::new(self.panes.room(), hooks, window, cx));
        let this = cx.weak_entity();
        let on_key_down = move |event: &KeyDownEvent, window: &mut Window, cx: &mut Gpui| {
            Self::on_key_down(&this, event, window, cx);
        };
        let this = cx.weak_entity();
        // The window's listener, since an element's hears nothing under the
        // cover. The first in the frame, so the first to hear.
        let presses = canvas(
            |_, _, _| {},
            move |_, (), window, _| {
                window.on_mouse_event(move |event: &MouseDownEvent, phase, window, cx| {
                    if phase.capture() {
                        Self::on_mouse_down(&this, event, window, cx);
                    }
                });
            },
        )
        .absolute()
        .size_0();
        let app = self.driver.app();
        div()
            .id("screen")
            .relative()
            .size_full()
            .child(presses)
            .child(draw::screen(app, self.clock.now(), &look))
            .children((!app.takes_mouse()).then(draw::cover))
            .role(Role::Application)
            .capture_key_down(on_key_down)
            .track_focus(&self.focus)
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
