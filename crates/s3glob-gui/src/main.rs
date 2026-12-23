//! The program that `s3glob gui` starts: a window on one bucket, over the app
//! core that the TUI runs on too (ARCHITECTURE.md § *The shared app core*).
//!
//! [`shell`] is the window: it connects, or says why it can't. [`screen`] is
//! what it holds then: the core's driver, its loop and the keys, which
//! [`keys`] translates. [`draw`] draws the core's state, and [`fit`] measures
//! text for it.

// Started by a click, it opens no console.
#![cfg_attr(windows, windows_subsystem = "windows")]

#[cfg(target_os = "linux")]
mod display;
mod draw;
mod fit;
mod keys;
mod list;
mod screen;
mod shell;
#[cfg(test)]
mod tests;

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser as _;
use gpui::{AppContext as _, Bounds, WindowBounds, WindowOptions, px, size};
use gpui_component::{Root, Theme};
use s3glob::logging::setup_logging;
use s3glob::messaging::{MESSAGE_LEVEL, error_lines};
use s3glob::options::{GlobalOpts, GuiOpts};
use s3glob::{message_err, progress};
use tokio::runtime::Runtime;

use shell::{Host, Shell};

fn main() -> ExitCode {
    let GuiOpts { pattern, global } = GuiOpts::parse();
    setup_logging(global.log_directive());
    let _ = MESSAGE_LEVEL.set(global.message_level());
    // The window shows a download's progress, so no bar may draw on stderr.
    progress::init_hidden();
    match run(pattern, global) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            for line in error_lines(&err) {
                message_err!("{line}");
            }
            ExitCode::FAILURE
        }
    }
}

/// Open the window, and return when the app has quit, unless the platform ends
/// the process then, as macOS does.
fn run(pattern: Option<String>, global: GlobalOpts) -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    display::check(&gpui::GraphicalEnvironment::detect())?;
    // gpui has the main thread, so nothing runs on this one: what needs it
    // enters it.
    let runtime = Runtime::new()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "the program itself, whose log is the person's"
    )]
    let log = s3glob::query_log::path(&global);
    let host = Host::new(runtime.handle().clone(), gpui::App::quit);
    gpui_platform::application().run(move |cx| {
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
            let shell = cx.new(|cx| Shell::new(pattern, global, log, host, window, cx));
            cx.new(|cx| Root::new(shell, window, cx))
        });
        cx.spawn(async move |cx| match window.await {
            Ok(_) => cx.update(|cx| cx.activate(true)),
            Err(err) => {
                for line in error_lines(&err.context("could not open a window")) {
                    message_err!("{line}");
                }
                // Not `quit`, after which the status would be 0: `run` returns
                // as from an app that was used, or on a Mac not at all.
                std::process::exit(1);
            }
        })
        .detach();
    });
    // Without this tokio waits for a request that is still under way.
    runtime.shutdown_timeout(Duration::from_millis(1));
    Ok(())
}
