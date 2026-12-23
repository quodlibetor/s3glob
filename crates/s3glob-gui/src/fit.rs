//! How text is measured and drawn: [`drawn`] is what is on the screen for a
//! text, and [`Measure`] the GUI's [`Fit`], in pixels.

use std::rc::Rc;

use gpui::{Font, Hsla, Pixels, ShapedLine, SharedString, TextRun, WindowTextSystem};
use s3glob::app::status::Fit;
use unicode_segmentation::UnicodeSegmentation as _;
use unicode_width::UnicodeWidthStr as _;

/// Stands for a character that would not be seen.
const UNSEEN: &str = "\u{FFFD}";

/// What is drawn for each grapheme of `text`, and its length in the text, in
/// characters. A control character, a line break among them, and a grapheme
/// that has no width are drawn as a mark, so that a key can't hide one.
fn graphemes(text: &str) -> impl Iterator<Item = (&str, usize)> {
    text.graphemes(true).flat_map(|grapheme| {
        let hidden = grapheme.chars().any(char::is_control) || grapheme.width() == 0;
        // A mark for each character: `\r\n` is one grapheme.
        let marks = if hidden { grapheme.chars().count() } else { 0 };
        let whole = (!hidden).then(|| (grapheme, grapheme.chars().count()));
        std::iter::repeat_n((UNSEEN, 1), marks).chain(whole)
    })
}

/// `text` as it is drawn, on one line.
pub fn drawn(text: &str) -> SharedString {
    graphemes(text)
        .map(|(symbol, _)| symbol)
        .collect::<String>()
        .into()
}

/// The byte of [`drawn`]'s text that the character numbered `cursor` of `text`
/// is drawn at, or its end.
pub fn cursor_byte(text: &str, cursor: usize) -> usize {
    let mut chars = 0;
    graphemes(text)
        .take_while(|(_, len)| {
            chars += len;
            chars <= cursor
        })
        .map(|(symbol, _)| symbol.len())
        .sum()
}

/// Where a cursor can stand in `text`, on either side of what one symbol is
/// drawn for: in characters, each with its [`cursor_byte`].
pub fn boundaries(text: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
    let ends = graphemes(text).scan((0, 0), |(at, byte), (symbol, len)| {
        *at += len;
        *byte += symbol.len();
        Some((*at, *byte))
    });
    std::iter::once((0, 0)).chain(ends)
}

/// Measures in whole pixels, rounded up, in one font and size.
pub struct Measure {
    pub text_system: Rc<WindowTextSystem>,
    pub font: Font,
    pub size: Pixels,
}

impl Measure {
    /// `text`, which is [`drawn`] already, in one colour.
    pub fn shape(&self, text: SharedString, color: Hsla) -> ShapedLine {
        let run = TextRun {
            len: text.len(),
            font: self.font.clone(),
            color,
            background_color: None,
            underline: None,
            strikethrough: None,
        };
        self.text_system.shape_line(text, self.size, &[run], None)
    }
}

impl Fit for Measure {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a line's width in pixels is no less than 0 and far below 2^24"
    )]
    fn width(&self, text: &str) -> usize {
        let line = self.shape(drawn(text), Hsla::default());
        f32::from(line.width).ceil() as usize
    }

    fn symbols(&self, text: &str) -> Vec<String> {
        graphemes(text)
            .map(|(symbol, _)| symbol.to_owned())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_character_that_would_not_be_seen_is_drawn_as_a_mark() {
        for (text, want) in [
            ("a/b", "a/b"),
            ("a\nb", "a\u{FFFD}b"),
            ("a\r\nb", "a\u{FFFD}\u{FFFD}b"),
            ("a\u{7}", "a\u{FFFD}"),
            ("a\u{200B}b", "a\u{FFFD}b"),
            ("\u{202E}abc", "\u{FFFD}abc"),
            ("e\u{301}", "e\u{301}"),
            ("名前", "名前"),
        ] {
            assert_eq!(drawn(text), want, "{text:?}");
            // What is drawn is drawn as it is.
            assert_eq!(drawn(want), want);
        }
    }

    #[test]
    fn the_cursor_is_drawn_before_its_character() {
        let text = "a\n名e\u{301}z";
        let at = |cursor| drawn(text)[cursor_byte(text, cursor)..].to_owned();
        assert_eq!(at(0), "a\u{FFFD}名e\u{301}z");
        assert_eq!(at(1), "\u{FFFD}名e\u{301}z");
        assert_eq!(at(2), "名e\u{301}z");
        assert_eq!(at(3), "e\u{301}z");
        // Inside a grapheme it is before all of it.
        assert_eq!(at(4), "e\u{301}z");
        assert_eq!(at(5), "z");
        assert_eq!(at(6), "");
        assert_eq!(at(99), "");
        let places: Vec<_> = boundaries(text).collect();
        let want = [0, 1, 2, 3, 5, 6].map(|at| (at, cursor_byte(text, at)));
        assert_eq!(places, want);
    }
}
