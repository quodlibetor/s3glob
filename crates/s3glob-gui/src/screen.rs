//! The window of a connected bucket: the core's [`Driver`], the loop that
//! gives it its own inputs, the keys and the mouse (ARCHITECTURE.md § *The
//! shared app core* § *In the GUI*). What it looks like is `draw`'s.

use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use gpui::{
    Context, FocusHandle, InteractiveElement as _, IntoElement, KeyDownEvent, MouseButton,
    MouseDownEvent, ParentElement as _, Pixels, Render, Role, Size,
    StatefulInteractiveElement as _, Subscription, Task, Window,
};
use s3glob::app::driver::{Config, Driver, Flow, Held, Input, Selected, Viewport};
use s3glob::app::input::Pane;
use s3glob::listing::PageSource;
use s3glob::session::Clock;

use crate::draw;
use crate::fit::drawn;
use crate::keys::{self, Closer};
use crate::list::{Panes, Shape};
use crate::shell::{Entered, Exit, Host};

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
    /// Set once the app is to end: it waits for the downloads to stop.
    ending: Option<Task<()>>,
    /// Feeds the driver's own inputs. `None` in a test that does so itself.
    _loop: Option<Task<()>>,
    _keys: Subscription,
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
        // Before any binding, `Root`'s Tab among them: every key that isn't the
        // system's is the core's. `on_key_down` gets it even so, as the first
        // listener, and only there does gpui say whether the key is held. So the
        // focus must stay on the screen's element or inside it: a key pressed
        // while nothing has the focus is lost.
        let keys = cx.intercept_keystrokes(move |event, window, cx| {
            let (stroke, os) = (&event.keystroke, cx.platform_info().os);
            let ours =
                !keys::is_systems(stroke, os) || keys::closes(stroke, os) == Some(Closer::App);
            if window.window_handle() == own && ours {
                cx.stop_propagation();
            }
        });
        let this = cx.weak_entity();
        window.on_window_should_close(cx, move |window, cx| {
            // Refused while there is a screen: ending it closes the window.
            this.update(cx, |this, cx| this.close(window, cx)).is_err()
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
            ending: None,
            _loop: match feed {
                Feed::Loop => Some(Self::feed(window, cx)),
                #[cfg(test)]
                Feed::ByHand => None,
            },
            _keys: keys,
            _at_quit: at_quit,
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
        let flow = {
            let _entered = self.host.runtime.enter();
            self.panes.apply(&mut self.driver, input)
        };
        cx.notify();
        match flow {
            // No key of a terminal's gives a text.
            Flow::Continue | Flow::Copy(_) => {}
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

    fn on_mouse_down(
        &mut self,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if event.button == MouseButton::Left {
            self.send_by_hand(Input::Press, window, cx);
        }
    }

    fn on_key_down(&mut self, event: &KeyDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        let KeyDownEvent {
            keystroke: stroke,
            is_held,
            prefer_character_input: _,
        } = event;
        let os = cx.platform_info().os;
        if let Some(closer) = keys::closes(stroke, os) {
            match closer {
                // The system then sends no message to close, either.
                Closer::App | Closer::System if *is_held => cx.stop_propagation(),
                Closer::App => self.close(window, cx),
                Closer::System => {}
            }
            return;
        }
        if keys::is_systems(stroke, os) {
            return;
        }
        let Some(key) = keys::key(stroke, os) else {
            return;
        };
        // The core quits on it, as a terminal does. In a window it is copy's
        // key, or no key at all.
        if key.is_ctrl_c() {
            return;
        }
        let key = Input::Key {
            key,
            held: if *is_held { Held::Yes } else { Held::No },
            selected: Selected::Nothing,
        };
        self.send_by_hand(key, window, cx);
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
    pub fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.send_by_hand(Input::Close, window, cx);
        if self.driver.app().view().asked().is_some() {
            cx.activate(true);
            window.activate_window();
        }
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
            results: self.panes.handle(Pane::Results).clone(),
            history: self.panes.handle(Pane::History).clone(),
        };
        let look = Rc::new(draw::Look::new(self.panes.room(), hooks, window, cx));
        let app = self.driver.app();
        draw::screen(app, self.clock.now(), &look)
            .id("screen")
            // Before any click, which comes with the release or from an
            // element's own handler.
            .capture_any_mouse_down(cx.listener(Self::on_mouse_down))
            .capture_key_down(cx.listener(Self::on_key_down))
            .children((!app.takes_mouse()).then(draw::cover))
            .role(Role::Application)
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
}
