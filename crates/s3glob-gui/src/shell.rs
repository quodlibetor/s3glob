//! The window. It holds the [`StartScreen`], which opens the bucket that the
//! app was given at once, or lets the person choose one. While a bucket is open
//! it holds the [`Screen`], and a new [`StartScreen`] once the person goes back
//! from it.

use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use gpui::{
    App, AppContext as _, Context, Entity, IntoElement, KeyBinding, Menu, MenuItem,
    ParentElement as _, Render, Styled as _, Subscription, Task, Window, actions, div,
};
use gpui_component::Theme;
use s3glob::app::start::{Kept, Opened, Start, StartConfig, StartViewport};
use s3glob::bucket::Bucket;
use s3glob::options::GlobalOpts;
use s3glob::retry::Retrier;
use s3glob::session::{Clock, WallClock};
use s3glob::stop::StopSignal;
use tokio::runtime::Handle;

use crate::keys::keymap;
use crate::page::{self, Feed};
use crate::screen::Screen;
use crate::start::StartScreen;

/// What the command line asks for.
pub struct Asked {
    pub pattern: Option<String>,
    pub opts: GlobalOpts,
    /// By the options.
    pub retrier: Retrier,
}

/// Why the app ends, which its process's status says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// The person said so.
    Quit,
    Stopped(StopSignal),
}

/// Ends the process, with nothing left to stop.
type End = dyn Fn(Exit, &App);

/// What a window has of the program around it.
#[derive(Clone)]
pub struct Host {
    pub runtime: Handle,
    /// What the first download sheet's To starts as.
    pub first_to: Rc<str>,
    exit: Rc<End>,
}

impl Host {
    /// `exit` is an [`End`].
    pub fn new(runtime: Handle, first_to: String, exit: impl Fn(Exit, &App) + 'static) -> Self {
        let exit = Rc::new(exit);
        Host {
            runtime,
            first_to: first_to.into(),
            exit,
        }
    }

    pub fn exit(&self, exit: Exit, cx: &App) {
        (self.exit)(exit, cx);
    }
}

/// `future`, with `runtime` entered in each poll, so that any executor can
/// run one that needs tokio. The guard is never held across an await.
pub struct Entered<F> {
    runtime: Handle,
    future: Pin<Box<F>>,
}

impl<F: Future> Entered<F> {
    pub fn new(runtime: Handle, future: F) -> Self {
        Entered {
            runtime,
            future: Box::pin(future),
        }
    }
}

impl<F: Future> Future for Entered<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<F::Output> {
        let runtime = self.runtime.clone();
        let _entered = runtime.enter();
        self.future.as_mut().poll(cx)
    }
}

/// Makes the start screen after a bucket, with this text in its box:
/// [`Start::again`]. It is called with the runtime entered.
pub type Again = Box<dyn Fn(Kept, String) -> Start>;

enum State {
    Start(Entity<StartScreen>),
    Open(Entity<Screen<Bucket>>),
}

pub struct Shell {
    state: State,
    host: Host,
    /// What the searches' ages on the start screen are counted to.
    clock: Arc<dyn Clock>,
    again: Again,
    /// Waits for a stop signal.
    _stopping: Task<()>,
    _subscriptions: [Subscription; 1],
}

actions!(
    s3glob,
    [
        /// Close the window, and so end the app: Cmd-Q's name for it.
        Quit,
        /// Close the window, and so end the app: Cmd-W's name for it.
        Close,
        /// Go back from an open bucket to the start screen.
        OpenAnother,
        Hide,
        Minimize
    ]
);

impl Shell {
    pub fn new(
        asked: Asked,
        log: Option<PathBuf>,
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let Asked {
            pattern,
            opts,
            retrier,
        } = asked;
        let start = {
            let _entered = host.runtime.enter();
            let config = StartConfig {
                opts,
                retrier,
                log,
                keymap: keymap(cx.platform_info().os),
                first: pattern,
            };
            Start::new(config, StartViewport::default())
        };
        let again = |kept, text| Start::again(kept, text, StartViewport::default());
        let again = Box::new(again);
        Self::choosing(start, again, Arc::new(WallClock), stopped, host, window, cx)
    }

    /// The window on this start screen, and after. Once `stopped` is ready the
    /// app ends without a question.
    pub(crate) fn choosing(
        start: Start,
        again: Again,
        clock: Arc<dyn Clock>,
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let state = Self::start(start, Arc::clone(&clock), host.clone(), window, cx);
        let stopping = cx.spawn_in(window, async move |this, cx| {
            let signal = stopped.await;
            // An error is that the window has closed, and the app is ending.
            let _ = this.update_in(cx, |this, window, cx| match &this.state {
                State::Start(_) => {
                    this.host.exit(Exit::Stopped(signal), cx);
                }
                State::Open(screen) => {
                    screen.update(cx, |screen, cx| {
                        screen.end(Exit::Stopped(signal), window, cx);
                    });
                }
            });
        });
        if cx.platform_info().is_mac() {
            Self::add_menu(window, cx);
        }
        Shell {
            state,
            host,
            clock,
            again,
            _stopping: stopping,
            _subscriptions: [cx.observe_window_appearance(window, |_, window, cx| {
                Theme::sync_system_appearance(Some(window), cx);
            })],
        }
    }

    /// The window with this start screen in it.
    fn start(
        start: Start,
        clock: Arc<dyn Clock>,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> State {
        let this = cx.weak_entity();
        let open = move |opened, window: &mut Window, cx: &mut App| {
            let this = this.clone();
            // Afterwards: the start screen is being updated, and goes with it.
            window.defer(cx, move |window, cx| {
                // An error is that the window has closed.
                let _ = this.update(cx, |this, cx| this.open(opened, window, cx));
            });
        };
        State::Start(cx.new(|cx| StartScreen::new(start, clock, host, Box::new(open), window, cx)))
    }

    /// Show the bucket that answered, until the person goes back from it.
    fn open(&mut self, opened: Opened, window: &mut Window, cx: &mut Context<Self>) {
        let Opened { connected, kept } = opened;
        let this = cx.weak_entity();
        let back = move |text, window: &mut Window, cx: &mut App| {
            // An error is that the window has closed.
            let _ = this.update(cx, |this, cx| this.choose_again(kept, text, window, cx));
        };
        let clock: Arc<dyn Clock> = Arc::new(WallClock);
        let config = connected.into_config(Arc::clone(&clock), keymap(cx.platform_info().os));
        let (host, back) = (self.host.clone(), Box::new(back));
        let screen = cx.new(|cx| Screen::new(config, clock, host, back, Feed::Loop, window, cx));
        self.state = State::Open(screen);
        cx.notify();
    }

    /// Show the start screen after a bucket, which has been closed.
    fn choose_again(
        &mut self,
        kept: Kept,
        text: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let start = {
            let _entered = self.host.runtime.enter();
            (self.again)(kept, text)
        };
        let (clock, host) = (Arc::clone(&self.clock), self.host.clone());
        self.state = Self::start(start, clock, host, window, cx);
        cx.notify();
    }

    /// The menus of a Mac app. Without them Cmd-O, Cmd-Q, Cmd-W, Cmd-H and Cmd-M
    /// do nothing.
    fn add_menu(window: &Window, cx: &mut Context<Self>) {
        let (window, this) = (window.window_handle(), cx.weak_entity());
        let act = move |act: fn(&Self, &mut Window, &mut Context<Self>), cx: &mut App| {
            let this = this.clone();
            // The window may be the one that is passing the action on.
            cx.defer(move |cx| {
                // An error is that the window is gone, and the app with it.
                let _ = window.update(cx, |_, window, cx| {
                    this.update(cx, |this, cx| act(this, window, cx))
                });
            });
        };
        let (quit, close, back) = (act.clone(), act.clone(), act);
        App::on_action(cx, move |_: &Quit, cx: &mut App| quit(Self::close, cx));
        App::on_action(cx, move |_: &Close, cx: &mut App| close(Self::close, cx));
        App::on_action(cx, move |_: &OpenAnother, cx: &mut App| {
            back(Self::go_back, cx);
        });
        App::on_action(cx, |_: &Hide, cx: &mut App| cx.hide());
        App::on_action(cx, move |_: &Minimize, cx: &mut App| {
            cx.defer(move |cx| {
                let _ = window.update(cx, |_, window, _| window.minimize_window());
            });
        });
        cx.bind_keys([
            KeyBinding::new("cmd-q", Quit, None),
            KeyBinding::new("cmd-w", Close, None),
            KeyBinding::new("cmd-o", OpenAnother, None),
            KeyBinding::new("cmd-h", Hide, None),
            KeyBinding::new("cmd-m", Minimize, None),
        ]);
        cx.set_menus([
            Menu::new("s3glob").items([
                MenuItem::action("Hide s3glob", Hide),
                MenuItem::separator(),
                MenuItem::action("Quit s3glob", Quit),
            ]),
            Menu::new("File").items([MenuItem::action("Open Another Bucket…", OpenAnother)]),
            Menu::new("Window").items([
                MenuItem::action("Minimize", Minimize),
                MenuItem::action("Close", Close),
            ]),
        ]);
    }

    /// Close the window, as its button does.
    fn close(&self, window: &mut Window, cx: &mut Context<Self>) {
        match &self.state {
            State::Start(screen) => page::close(&screen.downgrade(), window, cx),
            State::Open(screen) => page::close(&screen.downgrade(), window, cx),
        }
    }

    /// Go back from the open bucket, as its button does. On the start screen this
    /// does nothing.
    fn go_back(&self, window: &mut Window, cx: &mut Context<Self>) {
        match &self.state {
            State::Start(_) => {}
            State::Open(screen) => {
                page::from_outside(&screen.downgrade(), window, cx, Screen::go_back);
            }
        }
    }
}

impl Render for Shell {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let page = div().size_full();
        match &self.state {
            State::Start(screen) => page.child(screen.clone()),
            State::Open(screen) => page.child(screen.clone()),
        }
    }
}

#[cfg(test)]
impl Shell {
    /// The start screen, while the window is on it.
    pub(crate) fn start_screen(&self) -> Option<Entity<StartScreen>> {
        match &self.state {
            State::Start(screen) => Some(screen.clone()),
            State::Open(_) => None,
        }
    }

    /// The bucket's, while one is open.
    pub(crate) fn bucket_screen(&self) -> Option<Entity<Screen<Bucket>>> {
        match &self.state {
            State::Start(_) => None,
            State::Open(screen) => Some(screen.clone()),
        }
    }
}
