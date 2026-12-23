//! The window: it connects to the bucket off the main thread, shows what the
//! command line would print when it can't, and then holds the [`Screen`].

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
use s3glob::app::driver::Config;
use s3glob::bucket::Bucket;
use s3glob::cache::Cache;
use s3glob::connect::{connect_bucket, new_retrier};
use s3glob::messaging::error_lines;
use s3glob::options::{GlobalOpts, PatternArg, split_pattern};
use s3glob::session::{Clock, WallClock};
use s3glob::stop::StopSignal;
use tokio::runtime::Handle;

use crate::draw::text;
use crate::screen::{Feed, Screen};

/// What a window started with no bucket says.
const NO_BUCKET: &str = "Error: no bucket given: start it as `s3glob gui <bucket>[/<glob>]`";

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

/// What an app starts from, once its bucket has answered.
pub(crate) struct Connected {
    pub arg: PatternArg,
    pub objects: Bucket,
    pub opts: GlobalOpts,
    /// The query log, if the app keeps one.
    pub log: Option<PathBuf>,
}

impl Connected {
    /// The app over the bucket, with the same parts as `s3glob tui`.
    fn open(self, host: Host, window: &mut Window, cx: &mut Context<Shell>) -> State {
        let Connected {
            arg,
            objects,
            opts,
            log,
        } = self;
        let PatternArg { bucket, glob } = arg;
        let clock: Arc<dyn Clock> = Arc::new(WallClock);
        let cache = Arc::new(Cache::new(objects.clone(), Arc::clone(&clock)));
        let config = Config::new(&opts, bucket, objects, glob.unwrap_or_default(), log);
        State::Open(cx.new(|cx| Screen::new(cache, config, clock, host, Feed::Loop, window, cx)))
    }
}

/// Connect to the bucket that `pattern` names, or say why not, in the lines
/// the command line prints.
async fn connect(
    pattern: Option<String>,
    opts: GlobalOpts,
    log: Option<PathBuf>,
) -> Result<Connected, Vec<String>> {
    let Some(pattern) = pattern else {
        return Err(vec![NO_BUCKET.to_owned()]);
    };
    let arg = split_pattern(&pattern).map_err(|err| error_lines(&err))?;
    let retrier = new_retrier(&opts).map_err(|err| error_lines(&err))?;
    match connect_bucket(&opts, &arg.bucket, &retrier).await {
        Ok(objects) => Ok(Connected {
            arg,
            objects,
            opts,
            log,
        }),
        Err(err) => {
            // Throttling explains a slow or failed connection.
            let throttled = retrier.summary();
            Err(throttled.into_iter().chain(error_lines(&err)).collect())
        }
    }
}

enum State {
    Connecting(String),
    /// The lines that say why there is nothing to show.
    Failed(Vec<String>),
    Open(Entity<Screen<Bucket>>),
}

pub struct Shell {
    state: State,
    host: Host,
    _connecting: Task<()>,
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
        pattern: Option<String>,
        opts: GlobalOpts,
        log: Option<PathBuf>,
        stopped: impl Future<Output = StopSignal> + 'static,
        host: Host,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let to = pattern.clone().unwrap_or_default();
        let connected = connect(pattern, opts, log);
        Self::over(&to, connected, stopped, host, window, cx)
    }

    /// The window while `connected`, the bucket that `to` names, is awaited,
    /// and after. Once `stopped` is ready the app ends without a question.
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
                    Ok(connected) => connected.open(of_screen, window, cx),
                    Err(lines) => State::Failed(lines),
                };
                cx.notify();
            });
        });
        let stopping = cx.spawn_in(window, async move |this, cx| {
            let signal = stopped.await;
            // An error is that the window has closed, and the app is ending.
            let _ = this.update_in(cx, |this, window, cx| match &this.state {
                State::Connecting(_) | State::Failed(_) => {
                    this.host.exit(Exit::Stopped(signal), cx);
                }
                State::Open(screen) => {
                    screen.update(cx, |screen, cx| {
                        screen.end(Exit::Stopped(signal), window, cx);
                    });
                }
            });
        });
        // The screen's own takes its place.
        let at_close = host.clone();
        window.on_window_should_close(cx, move |_, cx| {
            at_close.exit(Exit::Quit, cx);
            false
        });
        if cx.platform_info().is_mac() {
            Self::add_menu(window, cx);
        }
        Shell {
            state: State::Connecting(format!("Connecting to {to}…")),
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
            State::Connecting(_) | State::Failed(_) => self.host.exit(Exit::Quit, cx),
            State::Open(screen) => screen.update(cx, |screen, cx| screen.close(window, cx)),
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
