//! `s3glob tui`: the interactive terminal app.
//!
//! ARCHITECTURE.md § *TUI* is the design. [`state`] holds what is shown
//! and where focus is, [`render`] draws it ([`line_view`] decides what a
//! text box shows), [`input`] maps keys onto it,
//! [`limit`] is the limit control's number, [`driver`] runs the queries and
//! [`status`] words their state; this module owns the terminal and the
//! event loop.

mod driver;
mod input;
mod limit;
mod line_edit;
mod line_view;
mod render;
mod scroll;
mod state;
mod status;
#[cfg(test)]
mod tests;

use std::io::{self, stdout};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ThreadId};

use anyhow::Result;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::crossterm::event::{
    EventStream, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags,
    PushKeyboardEnhancementFlags,
};
use ratatui::crossterm::execute;
use ratatui::crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
    supports_keyboard_enhancement,
};

pub(crate) use driver::Config;
use driver::{Driver, Flow};

use crate::cache::Cache;
use crate::listing::PageSource;
use crate::session::Clock;

/// Run the TUI until the user quits. The terminal is restored on return,
/// on error and on a panic of this thread. Nothing here spawns: every
/// future is polled by this loop; the queries' tasks are the session's.
pub(crate) async fn run<S: PageSource>(
    cache: Arc<Cache<S>>,
    config: Config,
    clock: Arc<dyn Clock>,
) -> Result<()> {
    let guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
    let size = terminal.size()?;
    let mut driver = Driver::new(cache, config, size);
    let mut events = EventStream::new();
    loop {
        terminal.draw(|frame| render::draw(frame, driver.app(), clock.now()))?;
        let input = driver.next_input(&mut events).await;
        match driver.apply(input)? {
            Flow::Continue => {}
            Flow::Quit => break,
        }
    }
    drop(terminal);
    guard.restore()?;
    Ok(())
}

/// Raw mode, the alternate screen and, where the terminal has it, the
/// kitty keyboard protocol's disambiguation flag, held while the TUI runs.
///
/// The panic hook restores the terminal before the panic message prints, so
/// the message lands on the normal screen; dropping the guard restores it
/// on any other way out. The hook restores only for a panic on the TUI's
/// own thread: a task's panic elsewhere is caught and recorded by
/// `crate::spawn`, and the TUI keeps running.
struct TerminalGuard {
    held: Arc<Held>,
}

/// What the guard has done to the terminal, shared with the panic hook.
struct Held {
    /// Raw mode and the alternate screen are on, and not yet restored.
    active: AtomicBool,
    /// The keyboard enhancement flags were pushed, so the restore pops them.
    pushed: AtomicBool,
}

impl TerminalGuard {
    /// Must run before the `EventStream` exists: the keyboard protocol's
    /// query reads its reply from the terminal's input.
    fn enter() -> io::Result<Self> {
        let held = Arc::new(Held {
            active: AtomicBool::new(true),
            pushed: AtomicBool::new(false),
        });
        install_restore_hook(Arc::clone(&held), thread::current().id());
        let guard = TerminalGuard { held };
        // Held until the restore, so another thread's log line or panic
        // message can't draw over the TUI.
        crate::stderr_capture::begin();
        enable_raw_mode()?;
        execute!(stdout(), EnterAlternateScreen)?;
        // Super (Cmd) and Ctrl-Backspace reach the line editor as distinct
        // keys only under the protocol: legacy bytes carry no Super, and
        // send Ctrl-Backspace as Backspace or C-h (Alt-Backspace, ESC DEL,
        // is distinct either way). Without it, or when the query fails or
        // times out, the TUI runs on legacy bytes.
        if matches!(supports_keyboard_enhancement(), Ok(true)) {
            // Marked first, so a failed push is still popped: popping an
            // empty stack is harmless.
            guard.held.pushed.store(true, Ordering::SeqCst);
            execute!(
                stdout(),
                PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
            )?;
        }
        Ok(guard)
    }

    fn restore(&self) -> io::Result<()> {
        restore_once(&self.held)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        // Already leaving by an error or a panic, which says more than a
        // failed restore would.
        let _ = self.restore();
    }
}

/// Chains onto the current hook, so `main`'s hook still sees every panic.
fn install_restore_hook(held: Arc<Held>, tui_thread: ThreadId) {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if thread::current().id() == tui_thread {
            // The panic message that follows matters more than this error.
            let _ = restore_once(&held);
        }
        previous(info);
    }));
}

/// Restores the terminal the first time it is called while active; the
/// hook and the guard's drop both run on a panic.
fn restore_once(held: &Held) -> io::Result<()> {
    if held.active.swap(false, Ordering::SeqCst) {
        // Each step is attempted, raw mode first, so one failing still
        // undoes the others; the first error is the one reported. The flags
        // are popped before leaving the alternate screen, whose stack they
        // were pushed on.
        let raw = disable_raw_mode();
        let flags = if held.pushed.load(Ordering::SeqCst) {
            execute!(stdout(), PopKeyboardEnhancementFlags)
        } else {
            Ok(())
        };
        let screen = execute!(stdout(), LeaveAlternateScreen);
        // On the normal screen now: what was held is written there.
        crate::stderr_capture::end();
        raw?;
        flags?;
        screen?;
    }
    Ok(())
}
