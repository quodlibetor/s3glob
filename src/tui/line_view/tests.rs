//! `LineView` drawn into a real ratatui buffer, over generated boxes.

use proptest::prelude::*;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::widgets::{Paragraph, Widget as _};

use super::*;
use s3glob::app::look::{Entries, Passage};

/// Distinct pieces of text, so what is shown can be found in the whole: one,
/// two and three columns wide, a base with a combining mark, a joined emoji
/// of several characters, and a control character.
const PIECES: [&str; 41] = [
    "a",
    "b",
    "c",
    "d",
    "e",
    "f",
    "g",
    "h",
    "i",
    "j",
    "k",
    "l",
    "m",
    "n",
    "o",
    "p",
    "0",
    "1",
    "2",
    "3",
    "4",
    "/",
    "*",
    "?",
    "-",
    "_",
    ".",
    "{",
    "日",
    "本",
    "語",
    "の",
    "長",
    "い",
    "é",
    "u\u{308}",
    "👩\u{200d}💻",
    "🎉",
    "[",
    // ratatui draws it wider than `unicode-width` measures it.
    "ｶﾞ",
    "\n",
];

/// The cells of `view`, drawn in a box `width` columns wide.
fn drawn(view: &LineView, width: usize) -> Vec<String> {
    let area = Rect::new(0, 0, u16::try_from(width).unwrap(), 1);
    let mut buf = Buffer::empty(area);
    Paragraph::new(view.line()).render(area, &mut buf);
    (0..area.width)
        .map(|x| buf[(x, 0)].symbol().to_owned())
        .collect()
}

/// ratatui draws nothing for a character of no width, so a mark stands for
/// it, and the cursor after it stays in the box.
#[test]
fn a_character_that_takes_no_column_shows_as_a_mark() {
    for hidden in ["\u{200b}", "\u{202e}"] {
        let view = LineView::new(None, &format!("ab{hidden}"), 3, 4);
        assert_eq!(drawn(&view, 4), ["a", "b", "\u{FFFD}", " "], "{hidden:?}");
        assert_eq!(view.cursor(), 3, "{hidden:?}");
    }
}

proptest! {
    #![proptest_config(s3glob::proptest_support::config(1024))]

    /// The cursor is inside the box and on its character; a hidden side has
    /// its marker, a marker hides something, and the bucket's prefix is
    /// whole or says it isn't.
    #[test]
    fn prop_a_line_view_marks_what_it_hides_and_holds_the_cursor(
        bucket in proptest::option::of("[a-z0-9.-]{3,63}"),
        pieces in proptest::sample::subsequence(PIECES.to_vec(), 0..=PIECES.len()).prop_shuffle(),
        cursor in any::<proptest::sample::Index>(),
        width in 1usize..100,
    ) {
        let text = pieces.concat();
        let len = text.chars().count();
        let cursor = cursor.index(len + 1);
        let view = LineView::new(bucket.as_deref(), &text, cursor, width);
        prop_assert!(view.cursor() < width, "{view:?}");
        let least = LEAST_TEXT + if bucket.is_some() { 2 } else { 0 };
        if width < least {
            return Ok(());
        }

        // The bucket.
        let whole_prefix = bucket.map_or_else(String::new, |b| format!("s3://{b}/"));
        let room = width - usize::from(view.prefix.cell_width());
        if view.prefix != whole_prefix {
            let kept = view.prefix.strip_suffix("…/");
            prop_assert!(kept.is_some_and(|k| whole_prefix.starts_with(k)), "{view:?}");
            prop_assert!(usize::from(whole_prefix.cell_width()) + 24 > width, "cut with room: {view:?}");
        }
        prop_assert!(whole_prefix.is_empty() || room >= 24.min(width - 2), "{view:?}");

        // The text: every piece is distinct, so the part shown is found once.
        let whole = text.replace('\n', "\u{FFFD}");
        prop_assert!(whole.is_empty() || !view.text.is_empty(), "{view:?}");
        let start = whole.find(&view.text).unwrap();
        prop_assert_eq!(view.before, start > 0, "{:?}", view);
        prop_assert_eq!(view.after, start + view.text.len() < whole.len(), "{:?}", view);
        if usize::from(whole.cell_width()) < room {
            prop_assert_eq!(&view.text, &whole, "hidden with room for it");
        }

        // As drawn: the markers are there, and the cursor's cell holds its
        // character.
        let cells = drawn(&view, width);
        let shown = format!(
            "{}{}{}{}",
            view.prefix,
            if view.before { "…" } else { "" },
            view.text,
            if view.after { "…" } else { "" },
        );
        // A wide character's second cell is blank.
        prop_assert_eq!(cells.concat().replace(' ', ""), shown);
        let under = &cells[view.cursor()];
        match whole.chars().nth(cursor) {
            Some(c) => prop_assert!(under.contains(c), "{under:?} not {c:?}: {view:?}"),
            None => prop_assert_eq!(under, " "),
        }
    }
}

/// What a file can hold to harm a terminal or to hide something, and what it holds
/// when it does neither.
fn file_bytes() -> impl Strategy<Value = Vec<u8>> {
    let pieces: Vec<Vec<u8>> = [
        "a",
        " ",
        "\t",
        "\n",
        "\r\n",
        "\r",
        "\u{1b}[2J",
        "\u{1b}]52;c;aGk=\u{7}",
        "\u{9b}31m",
        "\u{200b}",
        "\u{202e}",
        "\u{e0041}",
        "\u{301}",
        "日",
        "ｶﾞ",
        "👩\u{200d}💻",
        "🇳🇿",
    ]
    .iter()
    .map(|piece| piece.as_bytes().to_vec())
    .chain([
        format!("e{}", "\u{301}".repeat(15)).into_bytes(),
        format!("e{}", "\u{301}".repeat(16)).into_bytes(),
        format!("e{}", "\u{fe0f}".repeat(300)).into_bytes(),
        b"\xff".to_vec(),
        b"\xe2\x82".to_vec(),
    ])
    .collect();
    let piece = prop_oneof![
        8 => prop::sample::select(pieces),
        1 => prop::collection::vec(any::<u8>(), 0..8),
    ];
    prop::collection::vec(piece, 0..40).prop_map(|pieces| pieces.concat())
}

/// The rows of `passage`, `width` columns wide.
fn rows(passage: &Passage, width: usize) -> Vec<String> {
    let wrapped = passage.wrap(width, &Columns);
    let row = |i| wrapped.row(i).unwrap().to_owned();
    (0..wrapped.len()).map(row).collect()
}

/// About as long as what is kept of one, or longer.
fn long_name() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 1000..1100)
}

proptest! {
    #![proptest_config(s3glob::proptest_support::config(500))]

    /// The invariant's name in ARCHITECTURE.md § Previewing a file.
    #[test]
    fn prop_a_passage_is_drawn_whole_and_safe(bytes in file_bytes(), more in 0..60_usize) {
        let passage = Passage::of(&bytes);
        // With no room each row has one symbol.
        let symbols = rows(&passage, 0);
        for symbol in &symbols {
            prop_assert!(graphemes(symbol).len() <= 1, "{symbol:?}");
            prop_assert!(symbol.is_empty() || columns(symbol) > 0, "{symbol:?}");
            prop_assert!(symbol.chars().count() <= 16, "{symbol:?}");
            prop_assert!(!symbol.contains(char::is_control), "{symbol:?}");
            prop_assert!(!symbol.contains('\u{e0041}'), "{symbol:?}");
        }
        // A view that breaks the lines itself gets the same, and its tabs.
        let unwrapped = passage.unwrapped(&Columns);
        for symbol in graphemes(&unwrapped.replace(['\t', '\n'], "")) {
            prop_assert!(symbol.symbol.chars().count() <= 16, "{:?}", symbol.symbol);
        }
        let without_spaces = |text: &str| text.replace([' ', '\t', '\n'], "");
        prop_assert_eq!(without_spaces(&unwrapped), without_spaces(&symbols.concat()));
        let widest = symbols.iter().map(|s| columns(s)).max().unwrap_or(0);
        let width = widest + more;
        let rows = rows(&passage, width);
        prop_assert_eq!(rows.concat(), symbols.concat());
        for row in &rows {
            prop_assert!(columns(row) <= width, "{row:?} in {width}");
            // All of it is in the cells, and each symbol in one of its own.
            let area = Rect::new(0, 0, u16::try_from(width).unwrap(), 1);
            let mut buffer = Buffer::empty(area);
            Paragraph::new(row.as_str()).render(area, &mut buffer);
            let mut at = 0;
            for symbol in graphemes(row) {
                prop_assert_eq!(buffer[(at, 0)].symbol(), &symbol.symbol);
                at += u16::try_from(columns(&symbol.symbol)).unwrap();
            }
        }
    }

    /// The invariant's name in ARCHITECTURE.md § Previewing a file, for each way that a
    /// name can be written in an archive.
    #[test]
    fn prop_an_entry_is_drawn_safe(
        names in prop::collection::vec(prop_oneof![file_bytes(), long_name()], 1..4),
        is_utf8: bool,
    ) {
        let entries = Entries::of(&names, is_utf8);
        prop_assert_eq!(entries.len(), names.len());
        for (i, bytes) in names.iter().enumerate() {
            let name = entries.row(i, &Columns).unwrap().name;
            for symbol in graphemes(&name) {
                prop_assert!(columns(&symbol.symbol) > 0, "{:?}", symbol.symbol);
                prop_assert!(symbol.symbol.chars().count() <= 16, "{:?}", symbol.symbol);
            }
            prop_assert!(!name.contains(char::is_control), "{name:?}");
            prop_assert!(!name.contains('\u{e0041}'), "{name:?}");
            // S3's longest key, and a mark for what is left out.
            prop_assert!(name.chars().count() <= 1025);
            prop_assert!(bytes.len() <= 1024 || name.starts_with('…'));
        }
    }
}
