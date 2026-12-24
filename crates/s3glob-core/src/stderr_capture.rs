//! How the crate writes every line of text to stderr, and the buffer that
//! holds those lines while the TUI owns the terminal. Progress bars draw
//! directly (indicatif) and are hidden under `tui`.
//!
//! Normally a write goes straight to stderr. While a capture is active ([`begin`] to [`end`]),
//! written lines are held, the last [`CAPTURE_LINES`] of them, and written
//! out, oldest first, when the capture ends. Tracing (through [`Writer`]),
//! `Progress::print`, `message_err!` and `main`'s panic hook all write
//! here, and clippy's `disallowed-macros` rejects `eprintln!` and
//! `eprint!`, so a line from a runtime worker can't draw over the TUI.
//! This module writes through `std::io::Write`, never the macros.
//!
//! The state is process-global; tests that capture rely on nextest's one
//! process per test.

use std::collections::VecDeque;
use std::io::{self, Write};

use parking_lot::Mutex;
use tracing_subscriber::fmt::MakeWriter;

/// How many lines a capture holds; older ones are dropped and counted.
pub(crate) const CAPTURE_LINES: usize = 1000;

struct Held {
    lines: VecDeque<String>,
    dropped: usize,
}

/// `Some` while a capture is active.
static HELD: Mutex<Option<Held>> = Mutex::new(None);

/// Replaces stderr as the sink, for a test to read what was written.
#[cfg(test)]
static SINK: Mutex<Option<Vec<u8>>> = Mutex::new(None);

/// Write `text` (whole lines, newline included) to stderr, or hold it while
/// a capture is active.
pub(crate) fn write(text: &str) {
    {
        let mut held = HELD.lock();
        if let Some(held) = held.as_mut() {
            hold(held, text);
            return;
        }
    }
    to_sink(text);
}

/// Write one line, adding its newline. A line can quote what others chose, such
/// as a bucket's name out of the query log, which must not command the terminal:
/// a control character in it is marked, as a screen's drawing marks one.
pub fn write_line(line: impl std::fmt::Display) {
    write(&(marked(line, |c| c != '\n' && c != '\t') + "\n"));
}

/// `text` with each control character in it marked, line breaks too. For words
/// that quote a key: S3 lets it hold any, and a line of its own could say
/// anything.
pub fn one_line(text: impl std::fmt::Display) -> String {
    marked(text, |_| true)
}

fn marked(text: impl std::fmt::Display, is_refused: impl Fn(char) -> bool) -> String {
    let mark = |c: char| match c.is_control() && is_refused(c) {
        true => char::REPLACEMENT_CHARACTER,
        false => c,
    };
    text.to_string().chars().map(mark).collect()
}

/// Hold a panic's message, already formatted, if a capture is active.
/// Returns whether it was held; if not, the caller prints it itself.
///
/// The message is formatted by the caller before this takes the lock, so a
/// panic inside a `Display` can't happen with the lock held.
pub fn hold_panic(message: &str) -> bool {
    let mut held = HELD.lock();
    match held.as_mut() {
        Some(held) => {
            hold(held, message);
            if !message.ends_with('\n') {
                hold(held, "\n");
            }
            true
        }
        None => false,
    }
}

fn hold(held: &mut Held, text: &str) {
    // A text without a trailing newline continues the last line.
    let mut rest = text;
    if let Some(last) = held.lines.back_mut()
        && !last.ends_with('\n')
    {
        let cut = rest.find('\n').map_or(rest.len(), |i| i + 1);
        last.push_str(&rest[..cut]);
        rest = &rest[cut..];
    }
    for line in rest.split_inclusive('\n') {
        if held.lines.len() == CAPTURE_LINES {
            held.lines.pop_front();
            held.dropped += 1;
        }
        held.lines.push_back(line.to_owned());
    }
}

fn to_sink(text: &str) {
    #[cfg(test)]
    if let Some(sink) = SINK.lock().as_mut() {
        sink.extend_from_slice(text.as_bytes());
        return;
    }
    // Nothing better to do with a failed write to stderr.
    let _ = io::stderr().lock().write_all(text.as_bytes());
}

/// Start holding stderr writes. A capture already active is kept.
pub fn begin() {
    let mut held = HELD.lock();
    if held.is_none() {
        *held = Some(Held {
            lines: VecDeque::new(),
            dropped: 0,
        });
    }
}

/// Stop holding, and write what was held to stderr. Does nothing when no
/// capture is active, so the panic hook and the guard's drop can both call
/// it.
pub fn end() {
    let Some(Held { lines, dropped }) = HELD.lock().take() else {
        return;
    };
    let mut out = String::new();
    if dropped > 0 {
        out.push_str(&format!(
            "({dropped} earlier lines written while the TUI was open were dropped)\n"
        ));
    }
    for line in lines {
        out.push_str(&line);
    }
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    to_sink(&out);
}

/// Tracing's writer: each event is buffered and written as one piece.
pub(crate) struct Writer;

impl<'a> MakeWriter<'a> for Writer {
    type Writer = EventWriter;

    fn make_writer(&'a self) -> Self::Writer {
        EventWriter(Vec::new())
    }
}

/// One tracing event's bytes, written when dropped.
pub(crate) struct EventWriter(Vec<u8>);

impl Write for EventWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for EventWriter {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            write(&String::from_utf8_lossy(&self.0));
        }
    }
}

/// Send writes to a buffer instead of stderr, for this test process.
#[cfg(test)]
pub(crate) fn sink_to_buffer() {
    *SINK.lock() = Some(Vec::new());
}

/// What reached the test sink so far.
#[cfg(test)]
pub(crate) fn sink_contents() -> String {
    String::from_utf8_lossy(SINK.lock().as_deref().unwrap_or_default()).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_output_is_written_after_the_capture_ends() {
        sink_to_buffer();
        write_line("before");
        begin();
        let mut event = Writer.make_writer();
        event.write_all(b"a log line\n").unwrap();
        drop(event);
        assert!(hold_panic("thread 'w' panicked at x.rs:1:1:\nboom"));
        write_line("a progress line");
        assert_eq!(sink_contents(), "before\n");
        end();
        assert_eq!(
            sink_contents(),
            "before\na log line\nthread 'w' panicked at x.rs:1:1:\nboom\na progress line\n"
        );
        // With no capture, a panic is not held: the hook prints it.
        assert!(!hold_panic("later"));
    }

    /// What a line quotes doesn't command the terminal, held or not.
    #[test]
    fn a_control_character_in_a_line_is_marked() {
        let bucket = "x\x1b]0;PWN\x07\x1b[31m\u{9b}2Jy\r";
        let marked = "s3://x\u{fffd}]0;PWN\u{fffd}\u{fffd}[31m\u{fffd}2Jy\u{fffd}: é\tz\n  two\n";
        sink_to_buffer();
        crate::message_err!("s3://{bucket}: é\tz\n  two");
        assert_eq!(sink_contents(), marked);
        begin();
        crate::progressln!("s3://{bucket}: é\tz\n  two");
        end();
        assert_eq!(sink_contents(), marked.repeat(2));
    }

    #[test]
    fn a_full_capture_drops_its_oldest_lines_and_says_how_many() {
        sink_to_buffer();
        begin();
        for i in 0..CAPTURE_LINES + 2 {
            write_line(i);
        }
        end();
        let out = sink_contents();
        let mut lines = out.lines();
        assert_eq!(
            lines.next(),
            Some("(2 earlier lines written while the TUI was open were dropped)")
        );
        assert_eq!(lines.next(), Some("2"));
        assert_eq!(lines.last(), Some((CAPTURE_LINES + 1).to_string().as_str()));
    }
}
