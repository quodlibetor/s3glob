//! The program that `s3glob gui` starts: a window on one bucket, over the app
//! core that the TUI runs on too (ARCHITECTURE.md § *The shared app core*).
//!
//! [`shell`] is the window. It holds [`start`], where a bucket is chosen and
//! opened, and then [`screen`], that bucket.
//! [`page`] is what the two do alike: the loop, and the keys, which [`keys`]
//! translates. [`draw`] draws the core's state, and [`fit`] measures text for
//! it. [`text_box`] is where a person types, points and composes, [`preview`] the
//! text or the image of a file that is looked at, whose bytes [`picture`] decodes, and
//! [`clipboard`] the one way to the system's.

// Started by a click, it opens no console.
#![cfg_attr(windows, windows_subsystem = "windows")]

mod choices;
mod clipboard;
#[cfg(target_os = "linux")]
mod display;
mod draw;
mod fit;
#[cfg(unix)]
mod keeper;
mod keys;
mod launch;
mod list;
mod page;
mod picture;
mod preview;
mod screen;
mod shell;
mod start;
#[cfg(unix)]
mod terminal;
#[cfg(test)]
mod tests;
mod text_box;

use std::cell::Cell;
use std::mem::ManuallyDrop;
use std::process::ExitCode;
use std::rc::Rc;

use clap::Parser as _;
use gpui::{AppContext as _, Bounds, WindowBounds, WindowOptions, px, size};
use gpui_component::{Root, Theme};
use s3glob::connect::new_retrier;
use s3glob::logging::setup_logging;
use s3glob::messaging::{MESSAGE_LEVEL, error_lines};
use s3glob::options::{GlobalOpts, GuiOpts};
use s3glob::stop::StopSignals;
use s3glob::{message_err, progress};
use tokio::runtime::Runtime;

use launch::Launch;
use shell::{Asked, Exit, Host, Shell};

fn main() -> ExitCode {
    let GuiOpts {
        pattern,
        global,
        started_by_s3glob,
    } = GuiOpts::parse();
    setup_logging(global.log_directive());
    s3glob::open_files::raise_limit();
    let _ = MESSAGE_LEVEL.set(global.message_level());
    #[cfg(unix)]
    let (has_terminal, left) = launch::ask_then_leave();
    #[cfg(unix)]
    if let Err(err) = left {
        // The window is of use without.
        tracing::debug!("the terminal could not be left: {err}");
    }
    // There is none to ask about.
    #[cfg(not(unix))]
    let has_terminal = false;
    let first_to = launch::first_to(&Launch::here(started_by_s3glob, has_terminal));
    // The window shows a download's progress, so no bar may draw on stderr.
    progress::init_hidden();
    match run(pattern, global, first_to) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            print(&err);
            ExitCode::FAILURE
        }
    }
}

fn print(err: &anyhow::Error) {
    for line in error_lines(err) {
        message_err!("{line}");
    }
}

/// End the process with `err`, now. gpui's `quit` can't: after it the status is
/// 0 on a Mac, whatever `main` would return.
fn fail(err: &anyhow::Error) -> ! {
    print(err);
    std::process::exit(1)
}

/// Open the window, and return when the app has quit, unless the platform ends
/// the process then, as macOS does.
fn run(pattern: Option<String>, global: GlobalOpts, first_to: String) -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    display::check(&gpui::GraphicalEnvironment::detect())?;
    // gpui has the main thread, so nothing runs on this one: what needs it
    // enters it.
    //
    // Never dropped: that waits for a request that is still under way, and the
    // threads of gpui, which outlive its loop, may be polling the connection.
    let runtime = ManuallyDrop::new(Runtime::new()?);
    let mut signals = {
        let _entered = runtime.enter();
        StopSignals::install()?
    };
    let stopped = async move { signals.next().await };
    #[expect(
        clippy::disallowed_methods,
        reason = "the program itself, whose log is the person's"
    )]
    let log = s3glob::query_log::path(&global);
    // An option that can't be used ends the program as one that can't be read.
    let retrier = new_retrier(&global)?;
    let quits = Rc::new(Cell::new(false));
    let quit = Rc::clone(&quits);
    let host = Host::new(
        runtime.handle().clone(),
        first_to,
        move |exit, cx| match exit {
            Exit::Quit => {
                quit.set(true);
                cx.quit();
            }
            Exit::Stopped(signal) => fail(&signal.into()),
        },
    );
    let asked = Asked {
        pattern,
        opts: global,
        retrier,
    };
    let app = gpui_platform::application().with_assets(gpui_kit_assets::Assets);
    app.run(move |cx| {
        gpui_component::init(cx);
        let size = size(px(1100.), px(700.));
        let options = WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(Bounds::centered(None, size, cx))),
            window_min_size: Some(gpui::size(px(800.), px(500.))),
            titlebar: Some(gpui::TitlebarOptions {
                title: Some("s3glob".into()),
                ..Default::default()
            }),
            app_id: Some("s3glob".to_owned()),
            ..Default::default()
        };
        let window = cx.open_window(options, |window, cx| {
            Theme::sync_system_appearance(Some(window), cx);
            let shell = cx.new(|cx| Shell::new(asked, log, stopped, host, window, cx));
            cx.new(|cx| Root::new(shell, window, cx))
        });
        cx.spawn(async move |cx| match window.await {
            Ok(_) => cx.update(|cx| cx.activate(true)),
            Err(err) => fail(&err.context("could not open a window")),
        })
        .detach();
    });
    // gpui's loop ends with no error to see. Elsewhere it ends by itself only
    // with the person's session.
    if cfg!(target_os = "linux") && !quits.get() {
        anyhow::bail!("the display has gone");
    }
    Ok(())
}
