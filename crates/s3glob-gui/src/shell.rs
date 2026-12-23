//! The window. With no bucket it holds the [`StartScreen`]. Given one, it
//! connects to it off the main thread, and shows what the command line would
//! print when it can't. Once a bucket is open it holds the [`Screen`].

use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use gpui::{
    App, AppContext as _, Context, Entity, FontWeight, IntoElement, KeyBinding, Menu, MenuItem,
    ParentElement as _, Render, Styled as _, Subscription, Task, Window, actions, div, px,
};
use gpui_component::{ActiveTheme as _, Theme};
use s3glob::app::start::{Start, StartConfig, StartViewport};
use s3glob::bucket::Bucket;
use s3glob::connect::{self, Connected};
use s3glob::messaging::error_lines;
use s3glob::options::{GlobalOpts, split_pattern};
use s3glob::retry::Retrier;
use s3glob::session::{Clock, WallClock};
use s3glob::stop::StopSignal;
use tokio::runtime::Handle;

use crate::draw::text;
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
    exit: Rc<End>,
}

impl Host {
    /// `exit` is an [`End`].
    pub fn new(runtime: Handle, exit: impl Fn(Exit, &App) + 'static) -> Self {
        let exit = Rc::new(exit);
        Host { runtime, exit }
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

/// The app over the bucket.
fn open(connected: Connected, host: Host, window: &mut Window, cx: &mut Context<Shell>) -> State {
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let config = connected.into_config(Arc::clone(&clock), keymap(cx.platform_info().os));
    State::Open(cx.new(|cx| Screen::new(config, clock, host, Feed::Loop, window, cx)))
}

/// Connect to the bucket that `pattern` names, or say why not, in the lines
/// the command line prints.
async fn connect(
    pattern: String,
    opts: GlobalOpts,
    retrier: Retrier,
    log: Option<PathBuf>,
) -> Result<Connected, Vec<String>> {
    let arg = split_pattern(&pattern).map_err(|err| error_lines(&err))?;
    let connected = connect::connect(opts, arg, log, &retrier).await;
    connected.map_err(|err| {
        // Throttling explains a slow or failed connection.
        let throttled = retrier.summary();
        throttled.into_iter().chain(error_lines(&err)).collect()
    })
}

enum State {
    Start(Entity<StartScreen>),
    Connecting(String),
    /// The lines that say why there is nothing to show.
    Failed(Vec<String>),
    Open(Entity<Screen<Bucket>>),
}

pub struct Shell {
    state: State,
    host: Host,
    /// To the bucket that it was given, if it was.
    _connecting: Option<Task<()>>,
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
        if let Some(pattern) = pattern {
            let to = pattern.clone();
            let connected = connect(pattern, opts, retrier, log);
            return Self::over(&to, connected, stopped, host, window, cx);
        }
        let start = {
            let _entered = host.runtime.enter();
            let config = StartConfig {
                opts,
                retrier,
                log,
                keymap: keymap(cx.platform_info().os),
            };
            Start::new(config, StartViewport::default())
        };
        Self::choosing(start, Arc::new(WallClock), stopped, host, window, cx)
    }

    /// The window on the start screen, and after.
    pub(crate) fn choosing(
        start: Start,
        clock: Arc<dyn Clock>,
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let (this, of_screen) = (cx.weak_entity(), host.clone());
        let open = move |connected, window: &mut Window, cx: &mut App| {
            let (this, host) = (this.clone(), of_screen.clone());
            // Afterwards: the start screen is being updated, and goes with it.
            window.defer(cx, move |window, cx| {
                // An error is that the window has closed.
                let _ = this.update(cx, |this, cx| {
                    this.state = open(connected, host, window, cx);
                    cx.notify();
                });
            });
        };
        let of_screen = host.clone();
        Self::holding(stopped, host, window, cx, |window, cx| {
            let start =
                cx.new(|cx| StartScreen::new(start, clock, of_screen, Box::new(open), window, cx));
            (State::Start(start), None)
        })
    }

    /// The window while `connected`, the bucket that `to` names, is awaited,
    /// and after.
    pub(crate) fn over(
        to: &str,
        connected: impl Future<Output = Result<Connected, Vec<String>>> + Send + 'static,
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        // Reading the credentials can block, so not on the main thread.
        let connected = cx.background_spawn(Entered::new(host.runtime.clone(), connected));
        let of_screen = host.clone();
        let connecting = cx.spawn_in(window, async move |this, cx| {
            let connected = connected.await;
            // An error is that the window has closed.
            let _ = this.update_in(cx, |this, window, cx| {
                this.state = match connected {
                    Ok(connected) => open(connected, of_screen, window, cx),
                    Err(lines) => State::Failed(lines),
                };
                cx.notify();
            });
        });
        let to = format!("Connecting to {to}…");
        Self::holding(stopped, host, window, cx, |_, _| {
            (State::Connecting(to), Some(connecting))
        })
    }

    /// The window with what `first` makes in it. Once `stopped` is ready the app
    /// ends without a question.
    fn holding(
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
        first: impl FnOnce(&mut Window, &mut Context<Self>) -> (State, Option<Task<()>>),
    ) -> Self {
        let stopping = cx.spawn_in(window, async move |this, cx| {
            let signal = stopped.await;
            // An error is that the window has closed, and the app is ending.
            let _ = this.update_in(cx, |this, window, cx| match &this.state {
                State::Start(_) | State::Connecting(_) | State::Failed(_) => {
                    this.host.exit(Exit::Stopped(signal), cx);
                }
                State::Open(screen) => {
                    screen.update(cx, |screen, cx| {
                        screen.end(Exit::Stopped(signal), window, cx);
                    });
                }
            });
        });
        // A screen's own takes its place.
        let at_close = host.clone();
        window.on_window_should_close(cx, move |_, cx| {
            at_close.exit(Exit::Quit, cx);
            false
        });
        if cx.platform_info().is_mac() {
            Self::add_menu(window, cx);
        }
        let (state, connecting) = first(window, cx);
        Shell {
            state,
            host,
            _connecting: connecting,
            _stopping: stopping,
            _subscriptions: [cx.observe_window_appearance(window, |_, window, cx| {
                Theme::sync_system_appearance(Some(window), cx);
            })],
        }
    }

    /// The menus of a Mac app. Without them Cmd-Q, Cmd-W, Cmd-H and Cmd-M do
    /// nothing.
    fn add_menu(window: &Window, cx: &mut Context<Self>) {
        let (window, this) = (window.window_handle(), cx.weak_entity());
        let close = move |cx: &mut App| {
            let this = this.clone();
            // The window may be the one that is passing the action on.
            cx.defer(move |cx| {
                // An error is that the window is gone, and the app with it.
                let _ = window.update(cx, |_, window, cx| {
                    this.update(cx, |this, cx| this.close(window, cx))
                });
            });
        };
        App::on_action(cx, {
            let close = close.clone();
            move |_: &Quit, cx: &mut App| close(cx)
        });
        App::on_action(cx, move |_: &Close, cx: &mut App| close(cx));
        App::on_action(cx, |_: &Hide, cx: &mut App| cx.hide());
        App::on_action(cx, move |_: &Minimize, cx: &mut App| {
            cx.defer(move |cx| {
                let _ = window.update(cx, |_, window, _| window.minimize_window());
            });
        });
        cx.bind_keys([
            KeyBinding::new("cmd-q", Quit, None),
            KeyBinding::new("cmd-w", Close, None),
            KeyBinding::new("cmd-h", Hide, None),
            KeyBinding::new("cmd-m", Minimize, None),
        ]);
        cx.set_menus([
            Menu::new("s3glob").items([
                MenuItem::action("Hide s3glob", Hide),
                MenuItem::separator(),
                MenuItem::action("Quit s3glob", Quit),
            ]),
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
            State::Connecting(_) | State::Failed(_) => self.host.exit(Exit::Quit, cx),
            State::Open(screen) => page::close(&screen.downgrade(), window, cx),
        }
    }
}

impl Render for Shell {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let page = div()
            .size_full()
            .flex()
            .flex_col()
            .items_center()
            .justify_center()
            .gap_2()
            .p_6()
            .bg(theme.background)
            .text_color(theme.foreground)
            .font_family(theme.font_family.clone())
            .text_size(px(14.));
        match &self.state {
            State::Connecting(words) => page
                .text_color(theme.muted_foreground)
                .child(text("connecting", words)),
            State::Start(screen) => div().size_full().child(screen.clone()),
            State::Open(screen) => div().size_full().child(screen.clone()),
            State::Failed(lines) => {
                page.child(div().flex().flex_col().gap_1().max_w(px(720.)).children(
                    lines.iter().enumerate().map(|(i, line)| {
                        let line = text(("failed", i), line);
                        match i {
                            0 => div().font_weight(FontWeight::SEMIBOLD).child(line),
                            _ => div().text_color(theme.muted_foreground).child(line),
                        }
                    }),
                ))
            }
        }
    }
}

#[cfg(test)]
impl Shell {
    /// The start screen, while the window is on it.
    pub(crate) fn start_screen(&self) -> Option<Entity<StartScreen>> {
        match &self.state {
            State::Start(screen) => Some(screen.clone()),
            State::Connecting(_) | State::Failed(_) | State::Open(_) => None,
        }
    }
}
