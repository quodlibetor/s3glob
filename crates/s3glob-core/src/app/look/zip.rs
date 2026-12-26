//! What is in a zip, by its index, which is at its end. `rawzip` reads that out of the
//! parts of the file that are here.

use std::cell::Cell;
use std::io;
use std::ops::Range;

use rawzip::time::{UtcDateTime, ZipDateTimeKind};
use rawzip::{ReaderAt, ZipLocator};

use super::entries::{Coding, Collector, Entry, Modified, What};
use super::{Ended, Limits};

/// The most bytes that a zip's end has after its index: the longest comment, and the
/// record before it.
const END_BYTES: u64 = 65_535 + 22;

/// How many times what looks like the end may turn out to be none.
const FALSE_ENDS: usize = 16;

/// More than the longest entry of an index.
const BUFFER: usize = 256 * 1024;

/// The parts of a file that are here.
pub(super) struct Parts {
    /// The whole file's.
    size: u64,
    /// Each with its place.
    here: Vec<(u64, Vec<u8>)>,
    /// The first place that was asked for in vain. `rawzip` doesn't always pass on that
    /// it couldn't read.
    missed: Cell<Option<u64>>,
    /// What isn't here is read as zeros. At an error `rawzip` stops looking for an index,
    /// which can be here though not at the first place.
    in_zeros: Cell<bool>,
}

impl Parts {
    pub(super) fn new(size: u64) -> Self {
        Parts {
            size,
            here: Vec::new(),
            missed: Cell::new(None),
            in_zeros: Cell::new(false),
        }
    }

    pub(super) fn add(&mut self, from: u64, bytes: Vec<u8>) {
        self.here.push((from, bytes));
    }

    /// The bytes that are here from `at` on.
    fn from(&self, at: u64) -> Option<&[u8]> {
        self.here.iter().find_map(|(from, bytes)| {
            let into = usize::try_from(at.checked_sub(*from)?).ok()?;
            bytes.get(into..).filter(|rest| !rest.is_empty())
        })
    }
}

impl ReaderAt for Parts {
    fn read_at(&self, buffer: &mut [u8], at: u64) -> io::Result<usize> {
        if at >= self.size {
            return Ok(0);
        }
        let Some(rest) = self.from(at) else {
            self.missed.set(self.missed.get().or(Some(at)));
            if !self.in_zeros.get() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let zeros =
                usize::try_from(self.size - at).map_or(buffer.len(), |n| n.min(buffer.len()));
            buffer[..zeros].fill(0);
            return Ok(zeros);
        };
        let n = rest.len().min(buffer.len());
        buffer[..n].copy_from_slice(&rest[..n]);
        Ok(n)
    }
}

/// What the parts of a zip that are here come to.
pub(super) enum Step {
    /// These bytes have to be here first: its index, as far as it says where that is.
    Ask(Range<u64>),
    /// It has no index that can be read.
    NotListed,
    Listed(Listed),
}

/// Which parts of a zip can be asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ask {
    /// None: what is here is all that there will be.
    No,
    /// Its index, whose place is what the zip says.
    Place,
    /// Its index, which was measured to be so long, whatever the zip says.
    Index(u64),
}

pub(super) struct Listed {
    /// How long its index is, as measured.
    pub(super) index: u64,
    /// How many entries it says that it has.
    pub(super) says: u64,
    pub(super) found: Collector,
    pub(super) ended: Ended,
}

/// List the zip that `parts` are of, for a list that has the first `shown` entries.
/// It may take a while.
pub(super) fn list(parts: &Parts, limits: &Limits, shown: usize, ask: Ask) -> Step {
    let mut buffer = vec![0; BUFFER];
    let lowest = parts.size.saturating_sub(END_BYTES);
    let mut end = parts.size;
    for _ in 0..=FALSE_ENDS {
        parts.missed.set(None);
        parts.in_zeros.set(true);
        let found = ZipLocator::new()
            .max_search_space(end - lowest)
            .locate_in_reader(parts, &mut buffer, end);
        parts.in_zeros.set(false);
        let place = match &found {
            Ok(archive) => Some(archive.eocd_offset()),
            Err((_, e)) => e.eocd_offset(),
        };
        if let Some(missed) = parts.missed.get() {
            let start = match (ask, place) {
                (Ask::No, _) => None,
                (Ask::Index(length), Some(place)) => Some(place.saturating_sub(length)),
                (Ask::Place, Some(place)) => Some(index_before(parts, place).unwrap_or(missed)),
                (Ask::Place | Ask::Index(_), None) => Some(missed),
            };
            if let Some(start) = start.filter(|&start| parts.from(start).is_none()) {
                let end = place.filter(|&place| place > start);
                return Step::Ask(start..end.unwrap_or(parts.size));
            }
        }
        let archive = match (found, place) {
            (Ok(archive), _) => archive,
            (Err(_), Some(place)) if lowest < place && place < end => {
                end = place;
                continue;
            }
            (Err(_), _) => return Step::NotListed,
        };

        parts.missed.set(None);
        let mut found = Collector::new(limits, shown);
        let mut entries = archive.entries(&mut buffer);
        let ended = loop {
            match entries.next_entry() {
                Ok(Some(entry)) => {
                    let path = entry.file_path();
                    let name = path.as_bytes();
                    let is_utf8 = entry.flags().is_utf8() || str::from_utf8(name).is_ok();
                    let entry = Entry {
                        name,
                        coding: if is_utf8 { Coding::Utf8 } else { Coding::Cp437 },
                        what: if entry.is_dir() {
                            What::Folder
                        } else if entry.mode().is_symlink() {
                            What::Link
                        } else {
                            What::File(entry.uncompressed_size_hint())
                        },
                        modified: modified(entry.last_modified()),
                    };
                    if found.add(&entry).is_err() {
                        break Ended::AtEntries;
                    }
                }
                Ok(None) => break Ended::All,
                Err(_) if parts.missed.get().is_some() => break Ended::AtBytes,
                Err(_) => break Ended::Damaged,
            }
        };
        if found.seen() == 0 && ended != Ended::All {
            return Step::NotListed;
        }
        let says = archive.entries_hint();
        let seen = found.seen() as u64;
        // Only zip64 has room for more than 16 bits of it.
        let is_as_said = seen == says || u16::try_from(says) == Ok(seen as u16);
        return Step::Listed(Listed {
            index: (archive.eocd_offset()).saturating_sub(archive.directory_offset()),
            says,
            found,
            ended: match ended {
                Ended::All if !is_as_said => Ended::Miscounted { says },
                ended => ended,
            },
        });
    }
    Step::NotListed
}

/// Where the index begins that ends at the end record at `place`, by its length, which
/// data before the zip leaves right. `None` for a length that can't have as many entries.
fn index_before(parts: &Parts, place: u64) -> Option<u64> {
    const LEAST_ENTRY: u64 = 46;
    let number = |at: u64, bytes: u64| -> Option<u64> {
        let here = parts.from(at)?.get(..usize::try_from(bytes).ok()?)?;
        let digits = here.iter().rev();
        Some(digits.fold(0, |sum, &byte| sum << 8 | u64::from(byte)))
    };
    let zip64 = place.checked_sub(20 + 56);
    let zip64 = zip64.filter(|&at| {
        parts
            .from(at)
            .is_some_and(|it| it.starts_with(b"PK\x06\x06"))
    });
    let (end, entries, length) = match zip64 {
        Some(at) => (at, number(at + 32, 8)?, number(at + 40, 8)?),
        None => (place, number(place + 10, 2)?, number(place + 12, 4)?),
    };
    let is_likely = length > 0 && length >= entries.checked_mul(LEAST_ENTRY)?;
    end.checked_sub(length).filter(|_| is_likely)
}

fn modified(kind: ZipDateTimeKind) -> Option<Modified> {
    match kind {
        ZipDateTimeKind::Utc(date) => Some(Modified::Utc(date.to_unix())),
        ZipDateTimeKind::Local(date) => {
            let as_utc = UtcDateTime::from_components(
                date.year(),
                date.month(),
                date.day(),
                date.hour(),
                date.minute(),
                date.second(),
                0,
            );
            as_utc.map(|date| Modified::Local(date.to_unix()))
        }
    }
}
