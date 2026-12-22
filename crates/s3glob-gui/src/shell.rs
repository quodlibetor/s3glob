//! The window: it connects to the bucket off the main thread, shows what the
//! command line would print when it can't, and ends the app.

use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use gpui::{
    AppContext as _, Context, FontWeight, IntoElement, ParentElement as _, Render, SharedString,
    Styled as _, Subscription, Task, Text, Window, div, px, text,
};
use gpui_component::{ActiveTheme as _, Theme};
use s3glob::connect::{connect_bucket, new_retrier};
use s3glob::messaging::error_lines;
use s3glob::options::{GlobalOpts, PatternArg, split_pattern};
use tokio::runtime::Handle;

/// What a window started with no bucket says.
const NO_BUCKET: &str = "Error: no bucket given: start it as `s3glob gui <bucket>[/<glob>]`";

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

/// Connect to the bucket that `pattern` names, or say why not, in the lines
/// the command line prints.
async fn connect(pattern: Option<String>, opts: &GlobalOpts) -> Result<PatternArg, Vec<String>> {
    let Some(pattern) = pattern else {
        return Err(vec![NO_BUCKET.to_owned()]);
    };
    let arg = split_pattern(&pattern).map_err(|err| error_lines(&err))?;
    let retrier = new_retrier(opts).map_err(|err| error_lines(&err))?;
    match connect_bucket(opts, &arg.bucket, &retrier).await {
        Ok(_) => Ok(arg),
        Err(err) => {
            // Throttling explains a slow or failed connection.
            let throttled = retrier.summary();
            Err(throttled.into_iter().chain(error_lines(&err)).collect())
        }
    }
}

enum State {
    Connecting(SharedString),
    /// The lines that say why there is nothing to show.
    Failed(Vec<SharedString>),
    Connected(SharedString),
}

pub struct Shell {
    state: State,
    _connecting: Task<()>,
    _subscriptions: [Subscription; 1],
}

impl Shell {
    pub fn new(
        pattern: Option<String>,
        opts: GlobalOpts,
        runtime: Handle,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let to = pattern.clone().unwrap_or_default();
        let connect = async move { connect(pattern, &opts).await };
        // Reading the credentials can block, so not on the main thread.
        let connected = cx.background_spawn(Entered::new(runtime, connect));
        let connecting = cx.spawn_in(window, async move |this, cx| {
            let connected = connected.await;
            // An error is that the window has closed.
            let _ = this.update_in(cx, |this, _, cx| {
                this.state = match connected {
                    Ok(arg) => State::Connected(arg.bucket.into()),
                    Err(lines) => State::Failed(lines.into_iter().map(Into::into).collect()),
                };
                cx.notify();
            });
        });
        window.on_window_should_close(cx, |_, cx| {
            cx.quit();
            false
        });
        Shell {
            state: State::Connecting(format!("Connecting to {to}…").into()),
            _connecting: connecting,
            _subscriptions: [cx.observe_window_appearance(window, |_, window, cx| {
                Theme::sync_system_appearance(Some(window), cx);
            })],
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
                .child(text!(words.clone())),
            State::Connected(bucket) => page.child(text!(bucket.clone())),
            State::Failed(lines) => {
                page.child(div().flex().flex_col().gap_1().max_w(px(720.)).children(
                    lines.iter().enumerate().map(|(i, line)| {
                        let line = Text::new(("failed", i).into(), line.clone());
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
