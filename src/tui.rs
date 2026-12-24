//! `s3glob tui`: the interactive terminal app.
//!
//! ARCHITECTURE.md § *TUI* is the design. What is shown, what a key or a
//! click does and the queries behind it are the shared core's, [`s3glob::app`].
//! Here [`screen`] turns the terminal's events into the core's inputs, with
//! [`keys`] for the keys; [`start`] does the same for the screen before there
//! is a bucket; [`reader`] reads the terminal for both; [`render`] draws the core's state
//! ([`line_view`] decides what a text box shows); [`select`] holds the text selected with the mouse
//! and [`clipboard`] sends it; [`stop`] says when a signal or the end of the
//! input must end the TUI; this module owns the terminal and the event loop.

mod clipboard;
mod keys;
mod line_view;
mod reader;
mod render;
mod screen;
mod select;
mod start;
mod stop;
#[cfg(test)]
mod tests;

use std::io::{self, Stdout, Write, stdout};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ThreadId};

use anyhow::{Result, anyhow};
use futures_util::FutureExt as _;
use futures_util::stream::{Stream, StreamExt as _};
use ratatui::Terminal;
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::crossterm::event::{
    DisableMouseCapture, Event, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags,
    PushKeyboardEnhancementFlags,
};
use ratatui::crossterm::execute;
#[cfg(not(windows))]
use ratatui::crossterm::style::Print;
use ratatui::crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
    supports_keyboard_enhancement,
};

use s3glob::app::driver::Config;
use s3glob::app::line_edit::Keymap;
use s3glob::app::start::{Flow as StartFlow, StartConfig};
use s3glob::connect::Connected;
use s3glob::message_err;
use tui_panel_select::ClipboardMode;

pub(crate) use clipboard::Env as ClipboardEnv;
use reader::Reader;
use screen::{Flow, Screen};
use start::StartScreen;
use stop::{Stop, Stops};

use crate::listing::PageSource;
use crate::session::Clock;
use s3glob::bucket::Bucket;

/// What the TUI opens on.
pub(crate) enum Opens {
    Bucket(Config<Bucket>),
    /// The screen to choose one on.
    Start(StartConfig),
}

/// Run the TUI until the user quits, a signal stops it or its input ends;
/// the last two are errors. The terminal is restored on return, on error
/// and on a panic of this thread. Nothing here spawns but the [`Reader`]:
/// every future is polled by this loop; the queries' tasks are the session's,
/// and the downloads' are `crate::download`'s.
pub(crate) async fn run(
    opens: Opens,
    clipboard: ClipboardEnv,
    clock: Arc<dyn Clock>,
) -> Result<()> {
    // Before the terminal is changed: a signal's default action would leave
    // it so.
    let mut stops = Stops::install()?;
    let guard = TerminalGuard::new();
    guard.enter()?;
    stops.entered();
    let mut held = HeldTerminal {
        screen: Terminal::new(CrosstermBackend::new(stdout()))?,
        guard: &guard,
    };
    let (config, reader) = match opens {
        Opens::Bucket(config) => (config, Reader::start()),
        Opens::Start(config) => {
            let chosen = choose(&mut held, &mut stops, config, &*clock, &clipboard).await;
            match chosen {
                Ok(Some((connected, reader))) => {
                    let clock = Arc::clone(&clock);
                    (connected.into_config(clock, Keymap::Terminal), reader)
                }
                Ok(None) => return held.leave(Ok(())),
                Err(e) => return held.leave(Err(e)),
            }
        }
    };
    let HeldTerminal {
        screen: terminal,
        guard,
    } = held;
    let screen = Screen::new(config, clipboard, terminal.size()?);
    let restore = || guard.restore();
    run_on(
        terminal,
        restore,
        screen,
        reader,
        stops,
        &*clock,
        clipboard::copy,
    )
    .await
}

/// The terminal while the TUI has it.
struct HeldTerminal<'a> {
    screen: Terminal<CrosstermBackend<Stdout>>,
    guard: &'a TerminalGuard,
}

impl HeldTerminal<'_> {
    /// Give it up for good, `ended` as the TUI has.
    fn leave(self, ended: Result<()>) -> Result<()> {
        let restored = give_back(self.screen, || self.guard.restore());
        ended?;
        restored?;
        Ok(())
    }
}

/// The bucket that answered, and the reader, which still has what was typed
/// that the start screen didn't take.
type Chosen = (Box<Connected>, Reader);

/// Show the start screen until a bucket answers, or `None` when the person
/// quits.
async fn choose(
    held: &mut HeldTerminal<'_>,
    stops: &mut Stops,
    config: StartConfig,
    clock: &dyn Clock,
    clipboard: &ClipboardEnv,
) -> Result<Option<Chosen>> {
    let mut reader = Reader::start();
    let mut screen = StartScreen::new(config, held.screen.size()?);
    loop {
        held.screen.draw(|frame| screen.draw(frame, clock.now()))?;
        let input = screen.next_input(&mut reader, stops).await;
        let mut flow = screen.apply(input)?;
        if let StartFlow::LendTerminal = flow {
            flow = lend(held, stops, &mut screen, &mut reader).await?;
        }
        match flow {
            StartFlow::Continue | StartFlow::LendTerminal => {}
            StartFlow::Copy(text) => clipboard::copy(&text, clipboard::mode(clipboard, &text)),
            StartFlow::Quit => return Ok(None),
            StartFlow::Open(connected) => return Ok(Some((connected, reader))),
            StartFlow::Fail(words) => return Err(anyhow!(words)),
        }
    }
}

/// Have nothing read the terminal: wait until `reader` has ended, or a stop
/// comes, then `give_back` the terminal, then drop what nobody has read. What
/// the reader read and nobody took is returned.
///
/// [`Stops::drop_unread`] comes last because it may read the terminal itself,
/// and so that it drops what came until the terminal was given back, a drag of
/// the mouse too.
async fn stop_reading(
    reader: &mut Reader,
    stops: &mut Stops,
    give_back: impl FnOnce() -> io::Result<()>,
) -> io::Result<Vec<io::Result<Event>>> {
    let typed = tokio::select! {
        biased;
        Some(stop) = stops.next() => return Err(io::Error::other(stop)),
        typed = reader.stop() => typed,
    };
    give_back()?;
    stops.drop_unread();
    Ok(typed)
}

/// Give the terminal to the profile's `credential_process`, which may ask the
/// person for something, until the attempt that runs it is over. Then take it
/// again, but not from a program that still reads it, nor after a signal.
async fn lend(
    held: &mut HeldTerminal<'_>,
    stops: &mut Stops,
    screen: &mut StartScreen,
    reader: &mut Reader,
) -> Result<StartFlow> {
    // Dropped: it was typed before the program asked for anything.
    let _typed = stop_reading(reader, stops, || {
        held.screen.show_cursor()?;
        held.guard.restore()
    })
    .await?;
    message_err!("{}", screen.lent_words());
    let flow = screen.lent(stops).await?;
    if let StartFlow::Fail(_) = flow {
        return Ok(flow);
    }
    // That was for a program that has ended. No reader runs yet.
    stops.drop_unread();
    // As at the start, but a SIGHUP may have come before this.
    stops.entering();
    if let Some(Some(stop)) = stops.next().now_or_never() {
        return Err(io::Error::other(stop).into());
    }
    held.guard.enter()?;
    stops.entered();
    *reader = Reader::start();
    // One that knows nothing of what it drew before: the alternate screen is
    // blank. `Terminal::clear` would ask the terminal where its cursor is.
    held.screen = Terminal::new(CrosstermBackend::new(stdout()))?;
    let _shown = screen.resized(held.screen.size()?);
    Ok(flow)
}

/// Show the cursor and restore the terminal. Dropping `terminal` would show the
/// cursor too, but reports a failure with `eprintln!`, which panics when stderr
/// is the terminal that closed.
fn give_back<B: Backend>(
    mut terminal: Terminal<B>,
    restore: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if terminal.show_cursor().is_err() {
        std::mem::forget(terminal);
    }
    restore()
}

/// Run the loop on `terminal`, then, however the loop ended, let go of
/// `events`, restore the terminal and stop the downloads. An error returned
/// before that would end the process with temporary files left behind.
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
    // From the restore on, what is typed is the shell's, and stopping the
    // downloads can take a while. The reader isn't waited for: it ends by
    // itself within a look, or never, if the terminal has closed.
    drop(events);
    let restored = give_back(terminal, restore);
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
/// while the TUI runs, but for a program that it is lent to (`lend`).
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
    /// Watch for a panic; the terminal is as it was until [`Self::enter`].
    fn new() -> Self {
        let held = Arc::new(Held {
            active: AtomicBool::new(false),
            pushed: AtomicBool::new(false),
            captured: AtomicBool::new(false),
        });
        install_restore_hook(Arc::clone(&held), thread::current().id());
        TerminalGuard { held }
    }

    /// Take the terminal, again after a restore too. Must run while no
    /// [`Reader`] does: the keyboard protocol's query reads its reply from
    /// the terminal's input.
    fn enter(&self) -> io::Result<()> {
        let Held {
            active,
            pushed,
            captured,
        } = &*self.held;
        pushed.store(false, Ordering::SeqCst);
        captured.store(false, Ordering::SeqCst);
        active.store(true, Ordering::SeqCst);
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
        #[expect(
            clippy::disallowed_methods,
            reason = "asked before any reader of the terminal runs"
        )]
        let enhanced = supports_keyboard_enhancement();
        if matches!(enhanced, Ok(true)) {
            // Marked first, so a failed push is still popped: popping an
            // empty stack is harmless.
            pushed.store(true, Ordering::SeqCst);
            execute!(
                stdout(),
                PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
            )?;
        }
        // Marked first, as above.
        captured.store(true, Ordering::SeqCst);
        execute!(stdout(), CAPTURE_BUTTONS)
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
