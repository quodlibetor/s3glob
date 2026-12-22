use std::fmt;
use std::sync::OnceLock;
use std::time::Duration;

use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};

use crate::messaging::{self, MessageLevel};

pub(crate) struct Progress {
    multi: Option<MultiProgress>,
    /// Whether [`Progress::log`] prints.
    notices: bool,
}

static PROGRESS: OnceLock<Progress> = OnceLock::new();

pub(crate) fn init(level: MessageLevel) {
    let multi = if level == MessageLevel::Normal {
        Some(MultiProgress::with_draw_target(
            ProgressDrawTarget::stderr_with_hz(15),
        ))
    } else {
        None
    };
    let _ = PROGRESS.set(Progress {
        multi,
        notices: true,
    });
}

/// For a surface that owns the terminal: no bar draws, and [`Progress::log`]
/// prints nothing, since what it says is about one command's one query. An
/// error still goes through `stderr_capture`.
pub(crate) fn init_hidden() {
    let _ = PROGRESS.set(Progress {
        multi: None,
        notices: false,
    });
}

pub(crate) fn get() -> &'static Progress {
    PROGRESS.get_or_init(|| Progress {
        multi: None,
        notices: true,
    })
}

/// RAII guard that calls `finish_and_clear()` on the contained bar when
/// dropped. Use for bars whose owning scope has `?`-propagation paths so
/// an early-return error doesn't leave a half-drawn spinner on screen.
pub(crate) struct ClearOnDrop<'a>(pub &'a ProgressBar);

impl Drop for ClearOnDrop<'_> {
    fn drop(&mut self) {
        self.0.finish_and_clear();
    }
}

impl Progress {
    /// Add a determinate progress bar (e.g. for byte counts with a known total).
    pub(crate) fn bar(&self, style: ProgressStyle) -> ProgressBar {
        match &self.multi {
            Some(m) => m.add(ProgressBar::new(0).with_style(style)),
            None => ProgressBar::hidden(),
        }
    }

    /// Add a spinner-style progress bar (e.g. for open-ended counters).
    pub(crate) fn spinner(&self, style: ProgressStyle) -> ProgressBar {
        match &self.multi {
            Some(m) => {
                let pb = m.add(ProgressBar::new_spinner().with_style(style));
                pb.enable_steady_tick(Duration::from_millis(100));
                pb
            }
            None => ProgressBar::hidden(),
        }
    }

    /// Print a discrete progress message to stderr (suppressed by `-q`, and
    /// after [`init_hidden`]).
    ///
    /// `MultiProgress::println` is silent when the draw target is hidden
    /// (non-TTY stderr) and unreliable after all bars have been cleared,
    /// so we route around it and write through `stderr_capture`.
    /// `multi.suspend` keeps the active bars from corrupting the line in
    /// the common TTY case.
    pub(crate) fn log(&self, msg: impl fmt::Display) {
        if !self.notices || !messaging::louder_than(MessageLevel::Quiet) {
            return;
        }
        self.print(msg);
    }

    /// Print an error to stderr above any active progress bars (still
    /// shown with `-q`, suppressed by `-qq`).
    pub(crate) fn error(&self, msg: impl fmt::Display) {
        if !messaging::louder_than(MessageLevel::VeryQuiet) {
            return;
        }
        self.print(msg);
    }

    fn print(&self, msg: impl fmt::Display) {
        match &self.multi {
            Some(m) => m.suspend(|| crate::stderr_capture::write_line(&msg)),
            None => crate::stderr_capture::write_line(msg),
        }
    }
}

/// Print a discrete message above any active progress bars.
///
/// Suppressed when `--quiet` or `--quiet --quiet` is set (matches the
/// pre-indicatif behavior of `progressln!`).
#[macro_export]
macro_rules! progressln {
    ($($args:tt)*) => {
        $crate::progress::get().log(format_args!($($args)*))
    };
}

/// Styles for the bars used by `s3glob`. Kept in one place so the
/// `{spinner}` glyph, padding, and tick chars stay consistent.
const TICK_CHARS: &str = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏ ";

pub(crate) fn prefix_spinner_style() -> ProgressStyle {
    ProgressStyle::with_template("{spinner:.green} discovering prefixes: {pos:>6}")
        .expect("static template")
        .tick_chars(TICK_CHARS)
}

pub(crate) fn matches_spinner_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{spinner:.green} matches/total {msg} prefixes completed/total {prefix}",
    )
    .expect("static template")
    .tick_chars(TICK_CHARS)
}

pub(crate) fn downloads_count_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{spinner:.green} downloaded {pos}/{len} objects [{elapsed_precise}]",
    )
    .expect("static template")
    .tick_chars(TICK_CHARS)
}

pub(crate) fn downloads_bytes_style() -> ProgressStyle {
    ProgressStyle::with_template("  {bytes:>10} transferred ({binary_bytes_per_sec})")
        .expect("static template")
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;

    /// The TUI runs many queries, and each logs its counts: held until it
    /// quits, they would fill the shell. An error is still shown.
    #[test]
    fn a_hidden_progress_prints_errors_and_no_notices() {
        crate::stderr_capture::sink_to_buffer();
        init_hidden();
        progressln!("Discovered matches: 3");
        get().error("throttled");
        check!(crate::stderr_capture::sink_contents() == "throttled\n");
    }
}
