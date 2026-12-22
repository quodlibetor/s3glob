//! The window of a connected bucket: the core's [`Driver`], the loop that
//! gives it its own inputs, and the keys (ARCHITECTURE.md § *The shared app
//! core* § *In the GUI*). What it looks like is `draw`'s.

use std::future::poll_fn;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use gpui::{
    Context, FocusHandle, InteractiveElement as _, IntoElement, Keystroke, Pixels, Render, Role,
    Size, StatefulInteractiveElement as _, Subscription, Task, Window,
};
use s3glob::app::driver::{Config, Driver, Flow, Input, Selected, Viewport};
use s3glob::app::input::Pane;
use s3glob::cache::Cache;
use s3glob::listing::PageSource;
use s3glob::session::Clock;

use crate::draw;
use crate::fit::drawn;
use crate::keys;
use crate::shell::{Entered, Host};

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
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Room {
    results: Size<Pixels>,
    history: Size<Pixels>,
    status: Size<Pixels>,
    preview: Size<Pixels>,
}

impl Room {
    pub fn of(&self, part: Part) -> Size<Pixels> {
        match part {
            Part::Results => self.results,
            Part::History => self.history,
            Part::Status => self.status,
            Part::Preview => self.preview,
        }
    }

    fn set(&mut self, part: Part, size: Size<Pixels>) {
        *match part {
            Part::Results => &mut self.results,
            Part::History => &mut self.history,
            Part::Status => &mut self.status,
            Part::Preview => &mut self.preview,
        } = size;
    }

    fn viewport(&self) -> Viewport {
        Viewport {
            results: draw::items_in(Pane::Results, self.results.height),
            history: draw::items_in(Pane::History, self.history.height),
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
    room: Room,
    /// Has the keys, so a screen reader follows the core's focus inside it.
    focus: FocusHandle,
    /// Set once the app is to end: it waits for the downloads to stop.
    ending: Option<Task<()>>,
    /// Feeds the driver's own inputs. `None` in a test that does so itself.
    _loop: Option<Task<()>>,
    _keys: Subscription,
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
        cache: Arc<Cache<S>>,
        config: Config,
        clock: Arc<dyn Clock>,
        host: Host,
        feed: Feed,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        window.set_window_title(&drawn(&format!("s3://{} · s3glob", config.bucket)));
        let room = Room::default();
        let driver = {
            let _entered = host.runtime.enter();
            Driver::new(cache, config, room.viewport())
        };
        let focus = cx.focus_handle();
        window.focus(&focus, cx);

        let own = window.window_handle();
        let this = cx.weak_entity();
        // Before any element's handler and any binding, `Root`'s Tab among
        // them: every key that isn't the system's is the core's.
        let keys = cx.intercept_keystrokes(move |event, window, cx| {
            let systems = keys::is_systems(&event.keystroke, cx.platform_info().os);
            if window.window_handle() == own && !systems {
                let _ = this.update(cx, |this, cx| this.on_key(&event.keystroke, window, cx));
                cx.stop_propagation();
            }
        });
        let this = cx.weak_entity();
        window.on_window_should_close(cx, move |window, cx| {
            // Refused while there is something to end; that closes it.
            this.update(cx, |this, cx| this.end(window, cx)).is_err()
        });
        Screen {
            driver,
            clock,
            host,
            room,
            focus,
            ending: None,
            _loop: match feed {
                Feed::Loop => Some(Self::feed(window, cx)),
                #[cfg(test)]
                Feed::ByHand => None,
            },
            _keys: keys,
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
            self.driver.apply(input)
        };
        cx.notify();
        match flow {
            Flow::Continue => {}
            Flow::Quit => self.end(window, cx),
        }
    }

    fn on_key(&mut self, stroke: &Keystroke, window: &mut Window, cx: &mut Context<Self>) {
        // Nothing may start a download while they are being stopped.
        if self.ending.is_some() {
            return;
        }
        let Some(key) = keys::key(stroke, cx.platform_info().os) else {
            return;
        };
        // The core quits on it, as a terminal does. In a window it is copy's
        // key, or no key at all.
        if key.is_ctrl_c() {
            return;
        }
        let selected = Selected::Nothing;
        self.send(Input::Key { key, selected }, window, cx);
    }

    /// `part` was drawn `size` big. The core hears of it when a pane has room
    /// for another number of items.
    fn drew(
        &mut self,
        part: Part,
        size: Size<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let before = self.room.viewport();
        self.room.set(part, size);
        let now = self.room.viewport();
        if now != before {
            self.send(Input::Viewport(now), window, cx);
        }
        // A new width cuts the words elsewhere.
        cx.notify();
    }

    /// End the app: stop the downloads, wait until they have removed their
    /// unfinished files, then close the window and quit.
    pub fn end(&mut self, window: &Window, cx: &mut Context<Self>) {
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
                host.quit(cx);
            });
        }));
    }
}

impl<S: PageSource + 'static> Render for Screen<S> {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let this = cx.weak_entity();
        let drew: draw::Drew = Rc::new(move |part, size, window, cx| {
            // After the frame: a screen can't change while it is drawn.
            let this = this.clone();
            window.defer(cx, move |window, cx| {
                let _ = this.update(cx, |this, cx| this.drew(part, size, window, cx));
            });
        });
        let look = draw::Look::new(self.room, drew, window, cx);
        draw::screen(self.driver.app(), self.clock.now(), &look)
            .id("screen")
            .role(Role::Application)
            .track_focus(&self.focus)
    }
}

#[cfg(test)]
impl<S: PageSource> Screen<S> {
    pub(crate) fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    pub(crate) fn driver(&self) -> &Driver<S> {
        &self.driver
    }

    pub(crate) fn viewport(&self) -> Viewport {
        self.room.viewport()
    }
}
