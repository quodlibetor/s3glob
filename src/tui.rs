//! `s3glob tui`: the interactive terminal app.
//!
//! ARCHITECTURE.md § *TUI* is the design. [`state`] holds what is shown
//! and where focus is, [`render`] draws it ([`line_view`] decides what a
//! text box shows), [`input`] maps keys and clicks onto it, [`select`]
//! holds the text selected with the mouse and [`clipboard`] sends it,
//! [`limit`] is the limit control's number, [`sheet`] what a download will
//! take and [`downloads`] the ones started, [`driver`] runs the queries,
//! [`screen`] turns the terminal's events into its inputs, [`status`] words
//! their state, [`stop`] says when a signal or the end of
//! the input must end the TUI; this module owns the terminal and the event
//! loop.

#[cfg(test)]
mod app_tests;
mod clipboard;
mod downloads;
mod driver;
mod input;
mod key;
mod keys;
mod limit;
mod line_edit;
mod line_view;
mod marks;
mod render;
mod screen;
mod scroll;
mod select;
mod sheet;
mod state;
mod status;
mod stop;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod tests;

use std::io::{self, Write, stdout};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ThreadId};

use anyhow::Result;
use futures_util::stream::Stream;
use ratatui::Terminal;
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::crossterm::event::{
    DisableMouseCapture, Event, EventStream, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags,
    PushKeyboardEnhancementFlags,
};
use ratatui::crossterm::execute;
#[cfg(not(windows))]
use ratatui::crossterm::style::Print;
use ratatui::crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
    supports_keyboard_enhancement,
};

use tui_panel_select::ClipboardMode;

pub(crate) use clipboard::Env as ClipboardEnv;
pub(crate) use driver::Config;
use screen::{Flow, Screen};
use stop::{Stop, Stops};

use crate::cache::Cache;
use crate::listing::PageSource;
use crate::session::Clock;

/// Run the TUI until the user quits, a signal stops it or its input ends;
/// the last two are errors. The terminal is restored on return, on error
/// and on a panic of this thread. Nothing here spawns: every
/// future is polled by this loop; the queries' tasks are the session's, and
/// the downloads' are `crate::download`'s.
pub(crate) async fn run<S: PageSource>(
    cache: Arc<Cache<S>>,
    config: Config,
    clipboard: ClipboardEnv,
    clock: Arc<dyn Clock>,
) -> Result<()> {
    // Before the terminal is changed: a signal's default action would leave
    // it so.
    let stops = Stops::install()?;
    let guard = TerminalGuard::enter()?;
    stops.entered();
    let terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
    let size = terminal.size()?;
    let screen = Screen::new(cache, config, clipboard, size);
    let restore = || guard.restore();
    run_on(
        terminal,
        restore,
        screen,
        EventStream::new(),
        stops,
        &*clock,
        clipboard::copy,
    )
    .await
}

/// Run the loop on `terminal`, then, however the loop ended, restore the
/// terminal and stop the downloads. An error returned before that would end
/// the process with temporary files left behind.
async fn run_on<B, S, E, T>(
    mut terminal: Terminal<B>,
    restore: impl FnOnce() -> io::Result<()>,
    mut screen: Screen<S>,
    mut events: E,
    mut stops: T,
    clock: &dyn Clock,
    copy: impl FnMut(&str, ClipboardMode),
) -> Result<()>
where
    B: Backend<Error: Send + Sync + 'static>,
    S: PageSource,
    E: Stream<Item = io::Result<Event>> + Unpin,
    T: Stream<Item = Stop> + Unpin,
{
    let ended = event_loop(
        &mut terminal,
        &mut screen,
        &mut events,
        &mut stops,
        clock,
        copy,
    )
    .await;
    // Dropping it would show the cursor too, but reports a failure with
    // `eprintln!`, which panics when stderr is the terminal that closed.
    if terminal.show_cursor().is_err() {
        std::mem::forget(terminal);
    }
    let restored = restore();
    screen.stop_downloads().await;
    ended?;
    restored?;
    Ok(())
}

async fn event_loop<B, S, E, T>(
    terminal: &mut Terminal<B>,
    screen: &mut Screen<S>,
    events: &mut E,
    stops: &mut T,
    clock: &dyn Clock,
    mut copy: impl FnMut(&str, ClipboardMode),
) -> Result<()>
where
    B: Backend<Error: Send + Sync + 'static>,
    S: PageSource,
    E: Stream<Item = io::Result<Event>> + Unpin,
    T: Stream<Item = Stop> + Unpin,
{
    loop {
        terminal.draw(|frame| screen.draw(frame, clock.now()))?;
        let input = screen.next_input(events, stops).await;
        match screen.apply(input)? {
            Flow::Continue => {}
            // Between frames: the sequence it may write to stdout can't land
            // inside one.
            Flow::Copy { text, mode } => copy(&text, mode),
            Flow::Quit => return Ok(()),
        }
    }
}

/// Asks for presses, releases, drags and the wheel, with SGR coordinates.
/// crossterm's `EnableMouseCapture` also asks for every movement of the
/// pointer, each of which would wake the loop and cross the network.
#[cfg(not(windows))]
const CAPTURE_BUTTONS: Print<&str> = Print("\x1b[?1000h\x1b[?1002h\x1b[?1006h");
/// The Windows console has one mouse setting, and no sequence for it.
#[cfg(windows)]
const CAPTURE_BUTTONS: ratatui::crossterm::event::EnableMouseCapture =
    ratatui::crossterm::event::EnableMouseCapture;

/// Raw mode, the alternate screen, the captured mouse and, where the
/// terminal has it, the kitty keyboard protocol's disambiguation flag, held
/// while the TUI runs.
///
/// The panic hook restores the terminal before the panic message prints, so
/// the message lands on the normal screen; dropping the guard restores it
/// on any other way out. The hook restores only for a panic on the TUI's
/// own thread: a task's panic elsewhere is caught and recorded by
/// `s3glob::spawn`, and the TUI keeps running.
struct TerminalGuard {
    held: Arc<Held>,
}

/// What the guard has done to the terminal, shared with the panic hook.
struct Held {
    /// Raw mode and the alternate screen are on, and not yet restored.
    active: AtomicBool,
    /// The keyboard enhancement flags were pushed, so the restore pops them.
    pushed: AtomicBool,
    /// The mouse was captured, so the restore lets it go.
    captured: AtomicBool,
}

impl TerminalGuard {
    /// Must run before the `EventStream` exists: the keyboard protocol's
    /// query reads its reply from the terminal's input.
    fn enter() -> io::Result<Self> {
        let held = Arc::new(Held {
            active: AtomicBool::new(true),
            pushed: AtomicBool::new(false),
            captured: AtomicBool::new(false),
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
        // Marked first, as above.
        guard.held.captured.store(true, Ordering::SeqCst);
        execute!(stdout(), CAPTURE_BUTTONS)?;
        Ok(guard)
    }

    fn restore(&self) -> io::Result<()> {
        restore_once(&self.held, &mut stdout())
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
            let _ = restore_once(&held, &mut stdout());
        }
        previous(info);
    }));
}

/// Restores the terminal, `out`, the first time it is called while active;
/// the hook and the guard's drop both run on a panic.
fn restore_once(held: &Held, out: &mut impl Write) -> io::Result<()> {
    if held.active.swap(false, Ordering::SeqCst) {
        // Each step is attempted, so one failing still undoes the others;
        // the first error is the one reported. The mouse goes before raw
        // mode: Windows restores the console mode saved when the capture
        // began, which is the raw one. The flags are popped before leaving
        // the alternate screen, whose stack they were pushed on.
        let mouse = if held.captured.load(Ordering::SeqCst) {
            execute!(out, DisableMouseCapture)
        } else {
            Ok(())
        };
        let raw = disable_raw_mode();
        let flags = if held.pushed.load(Ordering::SeqCst) {
            execute!(out, PopKeyboardEnhancementFlags)
        } else {
            Ok(())
        };
        let screen = execute!(out, LeaveAlternateScreen);
        // On the normal screen now: what was held is written there.
        crate::stderr_capture::end();
        mouse?;
        raw?;
        flags?;
        screen?;
    }
    Ok(())
}

#[cfg(test)]
mod restore_tests {
    use super::*;

    /// The mouse goes first, then the keyboard protocol, then the alternate
    /// screen; what was never turned on is not undone; and only once.
    #[test]
    fn the_terminal_is_restored_in_order_and_once() {
        let held = |pushed, captured| Held {
            active: AtomicBool::new(true),
            pushed: AtomicBool::new(pushed),
            captured: AtomicBool::new(captured),
        };
        let restored = |held: &Held| {
            let mut out = Vec::new();
            restore_once(held, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        let all = held(true, true);
        let out = restored(&all);
        let place = |sequence: &str| {
            assert_eq!(out.matches(sequence).count(), 1, "{sequence:?} in {out:?}");
            out.find(sequence).unwrap()
        };
        let mouse = ["\x1b[?1000l", "\x1b[?1002l", "\x1b[?1006l"].map(place);
        let keyboard = place("\x1b[<1u");
        let screen = place("\x1b[?1049l");
        assert!(mouse.iter().all(|&at| at < keyboard), "{out:?}");
        assert!(keyboard < screen, "{out:?}");
        assert_eq!(restored(&all), "", "a second call writes nothing");
        assert_eq!(restored(&held(false, false)), "\x1b[?1049l");
    }
}
