//! What is in an archive, as a list. Whoever made the archive chose the names:
//! [`Entries::row`] is the one way to them, and what it gives is safe to draw.

use std::borrow::Cow;
use std::fmt;

use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use humansize::{DECIMAL, SizeFormatter};
use unicode_segmentation::UnicodeSegmentation as _;

use super::Limits;
use super::passage::{symbols, without_tag};
use crate::app::status::{Fit, HIDDEN};

/// The most bytes that are kept of a name: as many as S3's longest key has. Of a longer
/// one the end is kept.
pub(super) const NAME_BYTES: usize = 1024;

/// What an archive holds, in its order.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Entries {
    /// One after the other. They may hold any control character.
    names: String,
    items: Vec<Item>,
    /// How many are no folder.
    files: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Item {
    /// Where its name ends in the names. It begins where the one before ends.
    ends: u32,
    what: What,
    modified: Option<Modified>,
}

/// What an entry is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum What {
    /// Of this many bytes, once it is unpacked.
    File(u64),
    Folder,
    Link,
    /// A device or a pipe.
    Special,
}

/// When an entry was changed, in seconds since 1970.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Modified {
    Utc(i64),
    /// By a clock whose zone the archive doesn't say.
    Local(i64),
}

/// How a name's bytes are to be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Coding {
    Utf8,
    /// The first PC's, which is a zip's own.
    Cp437,
}

/// An entry as the archive has it.
pub(super) struct Entry<'a> {
    pub(super) name: &'a [u8],
    pub(super) coding: Coding,
    pub(super) what: What,
    pub(super) modified: Option<Modified>,
}

/// An entry as words. A date or a size that there is none of is empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub date: String,
    pub size: String,
    pub name: String,
}

/// Without the names, which are whatever their writer wanted.
impl fmt::Debug for Entries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entries")
            .field("entries", &self.items.len())
            .finish()
    }
}

impl Entries {
    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// How many aren't folders.
    pub(super) fn files(&self) -> usize {
        self.files
    }

    /// The entry at `index`, in the symbols that `fit` draws.
    pub fn row(&self, index: usize, fit: &impl Fit) -> Option<Row> {
        let item = self.items.get(index)?;
        let before = index.checked_sub(1).and_then(|i| self.items.get(i));
        let starts = before.map_or(0, |before| before.ends as usize);
        let name = self.names.get(starts..item.ends as usize)?;
        Some(Row {
            date: item.modified.map(date).unwrap_or_default(),
            size: match item.what {
                What::File(size) => SizeFormatter::new(size, DECIMAL).to_string(),
                What::Folder => "folder".to_owned(),
                What::Link => "link".to_owned(),
                What::Special => "special".to_owned(),
            },
            name: symbols(name, fit).collect(),
        })
    }

    /// Every entry, as it is kept.
    #[cfg(test)]
    pub(super) fn raw(&self) -> Vec<(&str, What, Option<Modified>)> {
        let mut from = 0;
        let entry = |item: &Item| {
            let to = item.ends as usize;
            let name = &self.names[std::mem::replace(&mut from, to)..to];
            (name, item.what, item.modified)
        };
        self.items.iter().map(entry).collect()
    }

    /// Folders with these names, as a tar has them or as an old zip.
    #[cfg(any(test, feature = "test-support"))]
    pub fn of(names: &[Vec<u8>], is_utf8: bool) -> Self {
        let mut found = Collector::new(&Limits::unasked(), 0);
        for name in names {
            let entry = Entry {
                name,
                coding: if is_utf8 { Coding::Utf8 } else { Coding::Cp437 },
                what: What::Folder,
                modified: None,
            };
            assert!(found.add(&entry).is_ok(), "more names than a list has");
        }
        found.take()
    }

    /// Put `more` behind these.
    pub(super) fn append(&mut self, more: Entries) {
        let Entries {
            names,
            items,
            files,
        } = more;
        // `Collector` keeps all names together below 4 GB.
        let by = self.names.len() as u32;
        self.names.push_str(&names);
        self.items.extend(items.into_iter().map(|item| Item {
            ends: item.ends + by,
            ..item
        }));
        self.files += files;
    }

    fn push(&mut self, name: &str, what: What, modified: Option<Modified>) {
        self.names.push_str(name);
        self.items.push(Item {
            ends: self.names.len() as u32,
            what,
            modified,
        });
        self.files += usize::from(what != What::Folder);
    }
}

/// Nothing for a year that takes more than four digits.
fn date(modified: Modified) -> String {
    let words = |secs| {
        let date = DateTime::from_secs(secs).fmt(DateTimeFormat::DateTime);
        date.unwrap_or_default()
    };
    match modified {
        Modified::Utc(secs) => words(secs),
        Modified::Local(secs) => words(secs).trim_end_matches('Z').to_owned(),
    }
}

/// The list has as many entries as one may have, or names as long.
#[derive(Debug)]
pub(super) struct Full;

/// What a lister has read, as long as a list may be.
pub(super) struct Collector {
    /// Of these the first are only counted: they are in a list already.
    skip: usize,
    /// How many there are, those too.
    seen: usize,
    /// The bytes of all their names.
    names: usize,
    most: usize,
    most_names: usize,
    new: Entries,
}

impl Collector {
    /// One for a list that has the first `skip` entries.
    pub(super) fn new(limits: &Limits, skip: usize) -> Self {
        Collector {
            skip,
            seen: 0,
            names: 0,
            most: limits.entries,
            most_names: limits.names,
            new: Entries::default(),
        }
    }

    pub(super) fn add(&mut self, entry: &Entry<'_>) -> Result<(), Full> {
        let name = text(entry.name, entry.coding);
        if self.seen == self.most || self.names + name.len() > self.most_names {
            return Err(Full);
        }
        self.seen += 1;
        self.names += name.len();
        if self.seen > self.skip {
            self.new.push(&name, entry.what, entry.modified);
        }
        Ok(())
    }

    pub(super) fn seen(&self) -> usize {
        self.seen
    }

    /// What is new since this was last asked.
    pub(super) fn take(&mut self) -> Entries {
        std::mem::take(&mut self.new)
    }
}

/// A name that is as long as one may be, with a mark for what isn't there.
fn text(name: &[u8], coding: Coding) -> String {
    let cut = name.len().saturating_sub(NAME_BYTES);
    let kept = &name[cut..];
    let decoded: Cow<'_, str> = match coding {
        Coding::Utf8 => {
            // The rest of a character that was cut in two.
            let is_rest = |byte: &&u8| cut > 0 && **byte & 0xc0 == 0x80;
            let rest = kept.iter().take(3).take_while(is_rest).count();
            String::from_utf8_lossy(&kept[rest..])
        }
        Coding::Cp437 => kept
            .iter()
            .map(|&byte| match byte.checked_sub(128) {
                None => char::from(byte),
                Some(high) => CP437[usize::from(high)],
            })
            .collect(),
    };
    let text: String = decoded.chars().map(without_tag).collect();
    if cut == 0 {
        return text;
    }
    let marked = format!("{HIDDEN}{text}");
    // Accents whose letter is gone would sit on the mark, and could hide it.
    let on_it = marked.graphemes(true).next().map_or(0, str::len);
    format!("{HIDDEN}{}", &marked[on_it..])
}

/// The upper half of code page 437.
#[rustfmt::skip]
const CP437: [char; 128] = [
    'Ç', 'ü', 'é', 'â', 'ä', 'à', 'å', 'ç', 'ê', 'ë', 'è', 'ï', 'î', 'ì', 'Ä', 'Å',
    'É', 'æ', 'Æ', 'ô', 'ö', 'ò', 'û', 'ù', 'ÿ', 'Ö', 'Ü', '¢', '£', '¥', '₧', 'ƒ',
    'á', 'í', 'ó', 'ú', 'ñ', 'Ñ', 'ª', 'º', '¿', '⌐', '¬', '½', '¼', '¡', '«', '»',
    '░', '▒', '▓', '│', '┤', '╡', '╢', '╖', '╕', '╣', '║', '╗', '╝', '╜', '╛', '┐',
    '└', '┴', '┬', '├', '─', '┼', '╞', '╟', '╚', '╔', '╩', '╦', '╠', '═', '╬', '╧',
    '╨', '╤', '╥', '╙', '╘', '╒', '╓', '╫', '╪', '┘', '┌', '█', '▄', '▌', '▐', '▀',
    'α', 'ß', 'Γ', 'π', 'Σ', 'σ', 'µ', 'τ', 'Φ', 'Θ', 'Ω', 'δ', '∞', 'φ', 'ε', '∩',
    '≡', '±', '≥', '≤', '⌠', '⌡', '÷', '≈', '°', '∙', '·', '√', 'ⁿ', '²', '■', '\u{a0}',
];

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;
    use crate::app::testing::Chars;

    fn listed(entries: &[(&[u8], Coding, What, Option<Modified>)]) -> Entries {
        let mut found = Collector::new(&Limits::unasked(), 0);
        for &(name, coding, what, modified) in entries {
            let entry = Entry {
                name,
                coding,
                what,
                modified,
            };
            found.add(&entry).unwrap();
        }
        found.take()
    }

    fn row(name: &[u8], coding: Coding, what: What, modified: Option<Modified>) -> [String; 3] {
        let Row { date, size, name } = listed(&[(name, coding, what, modified)])
            .row(0, &Chars(1))
            .unwrap();
        [date, size, name]
    }

    #[test]
    fn an_entry_is_worded_in_three_columns() {
        use Coding::{Cp437, Utf8};
        let (utc, local) = (Modified::Utc, Modified::Local);
        for (made, want) in [
            (
                row(b"../a", Utf8, What::File(1024), Some(utc(0))),
                ["1970-01-01T00:00:00Z", "1.02 kB", "../a"],
            ),
            (
                row(b"/b/", Utf8, What::Folder, Some(local(-1))),
                ["1969-12-31T23:59:59", "folder", "/b/"],
            ),
            (
                row(b"caf\x82 \xe1", Cp437, What::Link, None),
                ["", "link", "café ß"],
            ),
            (
                row(
                    b"caf\x82\n\x1b[2J",
                    Utf8,
                    What::Special,
                    Some(utc(i64::MAX)),
                ),
                ["", "special", "caf\u{FFFD}\n\x1b[2J"],
            ),
            // A tag of `A`.
            (
                row(b"a\xf3\xa0\x81\x81b", Utf8, What::Link, None),
                ["", "link", "a\u{FFFD}b"],
            ),
        ] {
            check!(made == want.map(str::to_owned));
        }
    }

    #[test]
    fn a_long_name_keeps_its_end() {
        let name = |name: &str| row(name.as_bytes(), Coding::Utf8, What::Link, None)[2].clone();
        let just = "x".repeat(NAME_BYTES);
        check!(name(&just) == just);
        check!(name(&format!("y{just}")) == format!("…{just}"));
        // A character that would be cut in two goes.
        let cut = format!("€{}", "x".repeat(NAME_BYTES - 1));
        check!(name(&cut) == format!("…{}", "x".repeat(NAME_BYTES - 1)));
        // And so do the accents of a letter that isn't there.
        let accents = format!("a{}bc", "\u{301}".repeat(NAME_BYTES / 2 - 1));
        check!(name(&accents) == "…bc");
    }

    #[test]
    fn a_list_ends_at_its_limits_and_leaves_out_what_shows() {
        let limits = Limits {
            entries: 3,
            names: 10,
            ..Limits::unasked()
        };
        let add = |found: &mut Collector, name: &str| {
            let (coding, what) = (Coding::Utf8, What::File(1));
            let entry = Entry {
                name: name.as_bytes(),
                coding,
                what,
                modified: None,
            };
            found.add(&entry).is_ok()
        };
        for (names, fit) in [(["a", "b", "c", "d"], 3), (["aaaaa", "bbbbb", "c", "d"], 2)] {
            let mut at_once = Collector::new(&limits, 0);
            check!(names.iter().filter(|name| add(&mut at_once, name)).count() == fit);
            let whole = at_once.take();
            check!(whole.len() == fit);
            for skip in 0..=fit {
                let mut list = Entries::default();
                let mut first = Collector::new(&limits, 0);
                for name in &names[..skip] {
                    add(&mut first, name);
                }
                list.append(first.take());
                let mut rest = Collector::new(&limits, skip);
                for name in names {
                    if !add(&mut rest, name) {
                        break;
                    }
                    list.append(rest.take());
                }
                check!(list == whole, "{skip}");
            }
        }
    }
}
