//! The text of a file, whose bytes anyone may have written, and the rows of it
//! that are safe to draw.

use std::fmt;
use std::ops::Range;

use super::LOOK_BYTES;
use crate::app::status::Fit;

/// The most characters that one symbol has. More would hide in it, since they
/// take no width: marks on a letter, or parts of an emoji.
const SYMBOL_CHARS: usize = 16;

/// The width of a tab, in spaces.
pub const TAB: usize = 8;

/// Stands for what can't be shown.
const UNSHOWN: char = '\u{FFFD}';

const BYTE_ORDER_MARK: &[u8] = b"\xef\xbb\xbf";

/// The text of a file. The ways to it are [`Passage::wrap`] and
/// [`Passage::unwrapped`]. Both give what [`symbols`] does: no control character and
/// no symbol that would not be seen. Within one that is, joiners and variation
/// selectors stay, unseen: emoji are made with them.
#[derive(Clone, PartialEq, Eq)]
pub struct Passage {
    /// Its lines end in `\n`. It may hold any other control character.
    text: String,
}

/// Without the text, which is whatever its writer wanted.
impl fmt::Debug for Passage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Passage")
            .field("bytes", &self.text.len())
            .finish()
    }
}

impl Passage {
    /// The text that `bytes` begin with, of at most [`LOOK_BYTES`] of them. `more`
    /// says that the text goes on after `bytes`: a character that this cut in two
    /// is left out.
    pub(super) fn new(bytes: &[u8], more: bool) -> Self {
        let taken = &bytes[..bytes.len().min(LOOK_BYTES)];
        let more = more || taken.len() < bytes.len();
        let taken = taken.strip_prefix(BYTE_ORDER_MARK).unwrap_or(taken);
        let mut text = String::with_capacity(taken.len());
        let mut chunks = taken.utf8_chunks().peekable();
        while let Some(chunk) = chunks.next() {
            // They spell out what no terminal and no font shows.
            let tag = |c| matches!(c, '\u{E0000}'..='\u{E007F}');
            text.extend(
                chunk
                    .valid()
                    .chars()
                    .map(|c| if tag(c) { UNSHOWN } else { c }),
            );
            let is_cut = more && chunks.peek().is_none() && begins_a_character(chunk.invalid());
            if !chunk.invalid().is_empty() && !is_cut {
                text.push(UNSHOWN);
            }
        }
        // The first half of a line's end.
        if more && text.ends_with('\r') {
            text.pop();
        }
        Passage {
            text: text.replace("\r\n", "\n"),
        }
    }

    /// The text of `bytes`, as of a whole file.
    #[cfg(any(test, feature = "test-support"))]
    pub fn of(bytes: &[u8]) -> Self {
        Self::new(bytes, false)
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    fn lines(&self) -> impl Iterator<Item = &str> {
        let text = self.text.strip_suffix('\n').unwrap_or(&self.text);
        // Not `str::lines`, which would also drop a `\r` that ends no line.
        (!self.text.is_empty())
            .then(|| text.split('\n'))
            .into_iter()
            .flatten()
    }

    /// The text for a view that breaks lines itself, in the symbols that `fit` draws.
    /// A tab stays one, and between lines there is a `\n`: no other control
    /// character is left.
    pub fn unwrapped(&self, fit: &impl Fit) -> String {
        let mut text = String::with_capacity(self.text.len());
        for (i, line) in self.lines().enumerate() {
            if i > 0 {
                text.push('\n');
            }
            for (i, stretch) in line.split('\t').enumerate() {
                if i > 0 {
                    text.push('\t');
                }
                text.extend(symbols(stretch, fit));
            }
        }
        text
    }

    /// The text in rows of `room`, as `fit` measures and draws it: every symbol is
    /// in one row, in order. A row takes one symbol at the least, whatever the room.
    pub fn wrap(&self, room: usize, fit: &impl Fit) -> Wrapped {
        let mut wrapped = Wrapped {
            drawn: String::new(),
            rows: Vec::new(),
        };
        // The next row takes about as many symbols as the last.
        let mut last = 1;
        for line in self.lines() {
            let line_starts = wrapped.drawn.len();
            // Where each of its symbols ends.
            let ends = draw_line(line, fit, &mut wrapped.drawn);
            if ends.is_empty() {
                wrapped.rows.push(line_starts..line_starts);
            }
            let mut from = 0;
            let mut at = line_starts;
            while from < ends.len() {
                let fits = |n: usize| fit.width(&wrapped.drawn[at..ends[from + n - 1]]) <= room;
                last = most(ends.len() - from, last, fits);
                from += last;
                wrapped.rows.push(at..ends[from - 1]);
                at = ends[from - 1];
            }
            wrapped.drawn.push('\n');
        }
        wrapped
    }
}

/// Whether `bytes`, which are no character, are the first ones of some.
fn begins_a_character(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_err_and(|e| e.error_len().is_none())
}

/// What is shown of a text without a tab or a line's end: the one decider.
fn symbols(stretch: &str, fit: &impl Fit) -> impl Iterator<Item = String> {
    fit.symbols(stretch).into_iter().map(|symbol| {
        if symbol.chars().nth(SYMBOL_CHARS).is_some() {
            UNSHOWN.into()
        } else {
            symbol
        }
    })
}

/// Add `line` to `drawn`, symbol by symbol and with spaces for its tabs, and
/// return where each ends.
fn draw_line(line: &str, fit: &impl Fit, drawn: &mut String) -> Vec<usize> {
    let mut ends = Vec::new();
    let space = fit.width(" ").max(1);
    let stop = TAB * space;
    let mut wide = 0;
    for (i, stretch) in line.split('\t').enumerate() {
        if i > 0 {
            let to = (wide / stop + 1) * stop;
            for _ in 0..(to - wide).div_ceil(space) {
                drawn.push(' ');
                ends.push(drawn.len());
            }
            wide = to;
        }
        let from = drawn.len();
        for symbol in symbols(stretch, fit) {
            drawn.push_str(&symbol);
            ends.push(drawn.len());
        }
        if drawn.len() > from {
            wide += fit.width(&drawn[from..]);
        }
    }
    ends
}

/// The most of `left` symbols that `fits` has room for, or 1. It asks about
/// `guess` first, and never about more than twice what it returns or guesses.
fn most(left: usize, guess: usize, fits: impl Fn(usize) -> bool) -> usize {
    let mut n = guess.clamp(1, left);
    let mut over;
    if fits(n) {
        loop {
            if n == left {
                return n;
            }
            over = (2 * n).min(left);
            if !fits(over) {
                break;
            }
            n = over;
        }
    } else {
        loop {
            over = n;
            n /= 2;
            if n <= 1 {
                n = 1;
                break;
            }
            if fits(n) {
                break;
            }
        }
    }
    while over > n + 1 {
        let middle = n + (over - n) / 2;
        if fits(middle) {
            n = middle;
        } else {
            over = middle;
        }
    }
    n
}

/// A [`Passage`] in rows of one width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wrapped {
    /// All that is drawn, each line's end a `\n`, which is in no row. It is the same
    /// for every width.
    drawn: String,
    rows: Vec<Range<usize>>,
}

/// A place in the text that a [`Wrapped`] of any width, by the same [`Fit`], finds
/// again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Place(usize);

impl Wrapped {
    /// How many rows there are.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn row(&self, index: usize) -> Option<&str> {
        self.rows.get(index).map(|row| &self.drawn[row.clone()])
    }

    /// Where the row at `index` starts.
    pub fn place(&self, index: usize) -> Option<Place> {
        self.rows.get(index).map(|row| Place(row.start))
    }

    /// The row that `place` is in.
    pub fn row_of(&self, Place(at): Place) -> usize {
        let after = self.rows.partition_point(|row| row.start <= at);
        after.saturating_sub(1)
    }
}
