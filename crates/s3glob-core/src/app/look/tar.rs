//! What is in a tar, as its bytes arrive. `tar_core` reads its headers. What is held
//! of them is bounded here, and what is in the files is only counted.

use std::io::Write as _;

use flate2::write::GzDecoder;
use tar_core::parse::{Limits as TarLimits, ParseError, ParseEvent, ParsedEntry, Parser};
use tar_core::{EntryType, HEADER_SIZE, Header, PaxExtensions};

use super::Limits;
use super::entries::{Coding, Collector, Entries, Entry, Full, Modified, What};
use super::{ArchiveKind, Ended};

/// The most bytes that are held of the headers before one entry. `tar_core` has limits
/// of its own, but none for a sparse map without a line's end, or for the blocks of one
/// that hold nothing.
const HEAD_BYTES: usize = 2_000_000;

/// How many bytes after the end mark are looked at.
const AFTER_END: u64 = 1_000_000;

/// Whether a file that starts with `bytes` is a tar.
pub(super) fn begins(bytes: &[u8]) -> bool {
    bytes
        .first_chunk::<HEADER_SIZE>()
        .is_some_and(|block| Header::from_bytes(block).verify_checksum().is_ok())
}

/// Takes a tar's bytes, in pieces of any size, and lists its entries.
pub(super) struct Lister {
    parser: Parser,
    /// What came of the next headers. What is before `at` has been read.
    held: Vec<u8>,
    at: usize,
    /// How many bytes the parser is given at the least.
    wants: usize,
    /// How many bytes come before the next header: what is in a file.
    skip: u64,
    /// How far into the tar the next header is, and the contents that [`contents`] takes
    /// to be missing would go. Both stop at the largest number.
    next: u64,
    missing_to: u64,
    found: Collector,
    phase: Phase,
}

enum Phase {
    Headers,
    /// The end mark has come.
    AfterEnd {
        /// How many bytes more are looked at.
        left: u64,
        /// It is where an entry said that it has contents, and may be zeros of those.
        is_doubted: bool,
    },
    Ended(Ended),
}

impl Lister {
    /// One for a list that has the first `shown` entries.
    pub(super) fn new(limits: &Limits, shown: usize) -> Self {
        let mut parser = Parser::new(TarLimits::default());
        parser.set_allow_empty_path(true);
        // A date before 1970 is a bad record to it. `pax_says` reads those that count.
        parser.set_ignore_pax_errors(true);
        Lister {
            parser,
            held: Vec::new(),
            at: 0,
            wants: HEADER_SIZE,
            skip: 0,
            next: 0,
            missing_to: 0,
            found: Collector::new(limits, shown),
            phase: Phase::Headers,
        }
    }

    /// Read the tar's next `bytes`. They are ignored once the list has ended.
    pub(super) fn push(&mut self, mut bytes: &[u8]) {
        loop {
            match self.phase {
                Phase::Ended(_) => return,
                Phase::AfterEnd { .. } => {
                    let held = self.held.split_off(self.at);
                    self.held.clear();
                    self.at = 0;
                    for some in [&held[..], bytes] {
                        self.after_end(some);
                    }
                    return;
                }
                Phase::Headers => {}
            }
            let held = self.held.len() - self.at;
            let of_held = usize::try_from(self.skip).map_or(held, |skip| skip.min(held));
            self.at += of_held;
            self.skip -= of_held as u64;
            let rest = usize::try_from(self.skip).map_or(bytes.len(), |skip| skip.min(bytes.len()));
            self.skip -= rest as u64;
            bytes = &bytes[rest..];
            if self.skip > 0 {
                return;
            }

            let held = self.held.len() - self.at;
            if held < self.wants {
                self.held.drain(..self.at);
                self.at = 0;
                let taken = (self.wants - held).min(bytes.len());
                self.held.extend_from_slice(&bytes[..taken]);
                bytes = &bytes[taken..];
                if self.held.len() < self.wants {
                    return;
                }
            }
            self.read_headers();
        }
    }

    /// Read what is held up to the next entry's contents.
    fn read_headers(&mut self) {
        let held = &self.held[self.at..];
        // The contents that the next entry says it has, and that aren't there.
        let mut missing = 0;
        let read = match self.parser.parse(held) {
            Ok(ParseEvent::NeedData { min_bytes }) => {
                if held.len() >= HEAD_BYTES {
                    self.phase = Phase::Ended(Ended::Damaged);
                }
                // It reads all from the start again, and can ask for less than it was
                // given: so at least twice as much.
                self.wants = min_bytes.max(2 * held.len()).min(HEAD_BYTES);
                return;
            }
            Ok(ParseEvent::Entry { consumed, entry }) => {
                let contents = contents(&entry);
                missing = entry.size - contents;
                add(&mut self.found, &entry, None).map(|()| (consumed, contents))
            }
            Ok(ParseEvent::SparseEntry {
                consumed,
                entry,
                sparse_map: _,
                real_size,
            }) => add(&mut self.found, &entry, Some(real_size)).and_then(|()| {
                // It takes the map twice from a size that a record gives.
                if pax_says(&entry).is_ok_and(|says| says.size && says.is_sparse_1) {
                    Err(Ended::CantFollow)
                } else {
                    Ok((consumed, entry.size))
                }
            }),
            Ok(ParseEvent::GlobalExtensions { consumed, pax_data }) => {
                let own = HEADER_SIZE + pax_data.len().next_multiple_of(HEADER_SIZE);
                // It drops what other headers before this one say of the next entry.
                let before = &held[..consumed.saturating_sub(own)];
                if before.iter().any(|&byte| byte != 0) {
                    Err(Ended::CantFollow)
                } else {
                    Ok((consumed, 0))
                }
            }
            Ok(ParseEvent::End { consumed }) => {
                self.at += consumed;
                let is_doubted = self.next < self.missing_to;
                let after = self.next.saturating_add(consumed as u64);
                let left = AFTER_END.saturating_add(self.missing_to.saturating_sub(after));
                self.phase = Phase::AfterEnd { left, is_doubted };
                return;
            }
            Err(ParseError::InvalidPaxSparseMap(_) | ParseError::TooManySparseEntries { .. }) => {
                Err(Ended::CantFollow)
            }
            Err(_) => Err(Ended::Damaged),
        };
        match read {
            Ok((consumed, size)) => {
                self.at += consumed;
                self.wants = HEADER_SIZE;
                let blocks = |size: u64| {
                    let whole = size.checked_next_multiple_of(HEADER_SIZE as u64);
                    whole.unwrap_or(u64::MAX)
                };
                self.skip = blocks(size);
                let next = self.next.saturating_add(consumed as u64);
                self.next = next.saturating_add(self.skip);
                let missing_to = self.next.saturating_add(blocks(missing));
                self.missing_to = self.missing_to.max(missing_to);
            }
            Err(ended) => self.phase = Phase::Ended(ended),
        }
    }

    fn after_end(&mut self, bytes: &[u8]) {
        let Phase::AfterEnd { left, is_doubted } = &mut self.phase else {
            return;
        };
        let few = usize::try_from(*left).map_or(bytes.len(), |left| left.min(bytes.len()));
        *left -= few as u64;
        if bytes[..few].iter().any(|&byte| byte != 0) {
            self.phase = Phase::Ended(if *is_doubted {
                Ended::Damaged
            } else {
                Ended::MoreAfterEnd
            });
        } else if *left == 0 {
            self.phase = Phase::Ended(Ended::All);
        }
    }

    /// Nothing more of the tar is needed.
    fn has_ended(&self) -> bool {
        matches!(self.phase, Phase::Ended(_))
    }

    /// How it ended, if no more bytes come, for the reason `cut`.
    fn ended(&self, cut: Ended) -> Ended {
        match self.phase {
            Phase::Headers => cut,
            // The file has no more: nothing but zeros came, so nothing is missing.
            Phase::AfterEnd { is_doubted, .. } if is_doubted && cut != Ended::CutShort => cut,
            Phase::AfterEnd { .. } => Ended::All,
            Phase::Ended(ended) => ended,
        }
    }
}

/// How many bytes `entry` has in the tar after its header. What holds nothing can give a
/// size all the same, as a hard link's is its file's. Archives of old `pax` and `cpio` that
/// do have a link's contents there are damaged after it, as Python's `tarfile` has it. If
/// those begin with zeros, they look like the end mark: `Phase::AfterEnd` tells the two apart.
fn contents(entry: &ParsedEntry<'_>) -> u64 {
    match entry.entry_type {
        EntryType::Directory
        | EntryType::Link
        | EntryType::Symlink
        | EntryType::Char
        | EntryType::Block
        | EntryType::Fifo => 0,
        _ => entry.size,
    }
}

/// Put `entry` in the list, with the size that a sparse one has once it is unpacked.
fn add(
    found: &mut Collector,
    entry: &ParsedEntry<'_>,
    real_size: Option<u64>,
) -> Result<(), Ended> {
    // Without a size of its own, the next header's place would be a guess.
    let says = pax_says(entry).map_err(|BadSize| Ended::Damaged)?;
    let entry = Entry {
        name: &entry.path,
        coding: Coding::Utf8,
        what: match entry.entry_type {
            EntryType::Directory => What::Folder,
            EntryType::Link | EntryType::Symlink => What::Link,
            EntryType::Char | EntryType::Block | EntryType::Fifo => What::Special,
            // As the first tars say it, and GNU's of a backup.
            _ if entry.path.ends_with(b"/") => What::Folder,
            _ => What::File(real_size.unwrap_or(entry.size)),
        },
        // One before 1970 is a number that wrapped.
        modified: Some(Modified::Utc(
            says.modified.unwrap_or(entry.mtime.cast_signed()),
        )),
    };
    found.add(&entry).map_err(|Full| Ended::AtEntries)
}

/// What the records before an entry say of it that `tar_core` doesn't tell.
#[derive(Default)]
struct Says {
    modified: Option<i64>,
    size: bool,
    is_sparse_1: bool,
}

/// A record gives a size that is no number.
struct BadSize;

fn pax_says(entry: &ParsedEntry<'_>) -> Result<Says, BadSize> {
    let mut says = Says::default();
    for record in PaxExtensions::new(entry.pax.unwrap_or_default()).flatten() {
        match record.key_bytes() {
            b"size" => {
                let size = record.value().ok().and_then(|it| it.parse::<u64>().ok());
                size.ok_or(BadSize)?;
                says.size = true;
            }
            b"mtime" => says.modified = record.value().ok().and_then(seconds).or(says.modified),
            b"GNU.sparse.major" => says.is_sparse_1 = record.value_bytes() == b"1",
            _ => {}
        }
    }
    Ok(says)
}

/// The whole seconds of a time as a record has it: `-86400.5` is in the second that
/// begins at -86401.
fn seconds(time: &str) -> Option<i64> {
    let (whole, part) = time.split_once('.').unwrap_or((time, ""));
    let into_it = whole.starts_with('-') && part.bytes().any(|digit| digit != b'0');
    whole.parse::<i64>().ok()?.checked_sub(i64::from(into_it))
}

/// A [`Lister`] of a tar, or of one in a gzip.
pub(super) enum Unpacking {
    Tar(Box<Lister>),
    Gzip(Box<Gunzip>),
}

impl Unpacking {
    pub(super) fn new(kind: TarKind, lister: Lister) -> Self {
        match kind {
            TarKind::Tar => Unpacking::Tar(Box::new(lister)),
            TarKind::TarGz => Unpacking::Gzip(Box::new(Gunzip {
                lister,
                member: GzDecoder::new(Vec::new()),
                at: At::Member,
            })),
        }
    }

    /// Read the file's next `bytes`. A gzip makes at most a thousand times as many of
    /// them.
    pub(super) fn push(&mut self, bytes: &[u8]) {
        match self {
            Unpacking::Tar(lister) => lister.push(bytes),
            Unpacking::Gzip(gunzip) => gunzip.push(bytes),
        }
    }

    /// Nothing more of the file is needed.
    pub(super) fn has_ended(&self) -> bool {
        match self {
            Unpacking::Tar(lister) => lister.has_ended(),
            Unpacking::Gzip(gunzip) => gunzip.has_ended(),
        }
    }

    /// What was found since this was last asked.
    pub(super) fn take(&mut self) -> Entries {
        self.found().take()
    }

    pub(super) fn found(&mut self) -> &mut Collector {
        match self {
            Unpacking::Tar(lister) => &mut lister.found,
            Unpacking::Gzip(gunzip) => &mut gunzip.lister.found,
        }
    }

    /// How the list ended, if no more bytes come, for the reason `cut`: `CutShort` is
    /// that the file has no more.
    pub(super) fn end(&mut self, cut: Ended) -> Ended {
        match self {
            Unpacking::Tar(lister) => lister.ended(cut),
            Unpacking::Gzip(gunzip) => gunzip.end(cut),
        }
    }
}

/// Unpacks a gzip into a [`Lister`]: its members one after another, and zeros after the
/// last, as `gzip` reads it. Anything else there is damage.
pub(super) struct Gunzip {
    lister: Lister,
    /// The last member that began. It holds what came out until the lister has it.
    member: GzDecoder<Vec<u8>>,
    at: At,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    Member,
    /// Just after one.
    Between,
    /// In the zeros after the last.
    Padding,
    Damaged,
}

impl Gunzip {
    fn push(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() && !self.has_ended() {
            match (self.at, bytes[0]) {
                (At::Damaged, _) => return,
                (At::Member, _) => match self.member.write(bytes) {
                    // It takes no more once it is whole.
                    Ok(0) => self.finish(),
                    Ok(taken) => {
                        bytes = &bytes[taken..];
                        self.hand_on();
                    }
                    Err(_) => {
                        // What came out before the damage.
                        self.finish();
                        self.at = At::Damaged;
                    }
                },
                (At::Between | At::Padding, 0) => {
                    self.at = At::Padding;
                    let zeros = bytes.iter().take_while(|&&byte| byte == 0).count();
                    bytes = &bytes[zeros..];
                }
                (At::Between, _) => {
                    self.member = GzDecoder::new(Vec::new());
                    self.at = At::Member;
                }
                (At::Padding, _) => self.at = At::Damaged,
            }
        }
    }

    /// Give the lister what has come out.
    fn hand_on(&mut self) {
        let unpacked = self.member.get_mut();
        self.lister.push(unpacked);
        unpacked.clear();
    }

    /// The member has no more bytes.
    fn finish(&mut self) {
        let is_whole = self.member.try_finish().is_ok();
        self.hand_on();
        self.at = if is_whole { At::Between } else { At::Damaged };
    }

    fn has_ended(&self) -> bool {
        self.at == At::Damaged || self.lister.has_ended()
    }

    fn end(&mut self, cut: Ended) -> Ended {
        let was_damaged = self.at == At::Damaged;
        if self.at == At::Member {
            self.finish();
        }
        match self.lister.phase {
            Phase::Ended(ended) => ended,
            Phase::Headers | Phase::AfterEnd { .. } if was_damaged => Ended::Damaged,
            // The end mark is there, and not the member's own.
            Phase::AfterEnd { .. } if cut == Ended::CutShort && self.at == At::Damaged => {
                Ended::Damaged
            }
            Phase::Headers | Phase::AfterEnd { .. } => self.lister.ended(cut),
        }
    }
}

/// Which of the two it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TarKind {
    Tar,
    TarGz,
}

impl From<TarKind> for ArchiveKind {
    fn from(kind: TarKind) -> Self {
        match kind {
            TarKind::Tar => ArchiveKind::Tar,
            TarKind::TarGz => ArchiveKind::TarGz,
        }
    }
}
