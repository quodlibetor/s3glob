//! Lists of what is in archives: as other programs have them, cut off, and of hostile
//! ones.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ops::Range;
use std::path::PathBuf;

use super::*;
use crate::app::look::entries::{Modified, What};
use crate::app::look::fake::{Then, seal, tar_header, tar_of};
use crate::app::look::tar::{Lister, Unpacking};

/// The system's allocator, which counts what the thread holds and held at its most.
struct Counting;

thread_local! {
    static HELD: Cell<(isize, isize)> = const { Cell::new((0, 0)) };
}

fn count(by: isize) {
    // An error is that the thread ends.
    let _ = HELD.try_with(|held| {
        let now = held.get().0 + by;
        held.set((now, held.get().1.max(now)));
    });
}

#[global_allocator]
static COUNTING: Counting = Counting;

// SAFETY: every call is the system's allocator's.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // Both are held while it is copied.
        count(size as isize);
        count(-(layout.size() as isize));
        unsafe { System.realloc(at, layout, size) }
    }
}

/// What `work` gives, and the MB that it took at its most.
fn costs<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let before = HELD.get().0;
    HELD.set((before, before));
    let made = work();
    let peak = HELD.get().1 - before;
    (made, usize::try_from(peak).unwrap() / 1_000_000)
}

/// A zip whose index is what matters: its files are all the same one.
#[derive(Clone)]
struct Zip {
    files: usize,
    name: fn(usize) -> Vec<u8>,
    zip64: bool,
    /// What it says of its index, where that isn't the truth.
    count: Option<u64>,
    size: Option<u64>,
    /// How much later than it is it says that its index is, and zip64's record.
    shift: i64,
    comment: Vec<u8>,
    /// The entry whose header is broken.
    broken: Option<usize>,
    /// How many bytes are before the index.
    before: usize,
}

const ZIP: Zip = Zip {
    files: 10,
    name: |i| format!("f/{i:09}").into_bytes(),
    zip64: false,
    count: None,
    size: None,
    shift: 0,
    comment: vec![],
    broken: None,
    before: 31,
};

impl Zip {
    fn bytes(&self) -> Vec<u8> {
        self.with_index().0
    }

    /// The zip, and where its index is.
    fn with_index(&self) -> (Vec<u8>, Range<u64>) {
        let mut zip = b"PK\x03\x04".to_vec();
        zip.resize(self.before, 0);
        let from = zip.len() as u64;
        for i in 0..self.files {
            let name = (self.name)(i);
            zip.extend(if self.broken == Some(i) {
                b"XXXX"
            } else {
                b"PK\x01\x02"
            });
            // UTF-8 names, and 2020-01-01.
            zip.extend([20, 0, 20, 0, 0, 8, 0, 0, 0, 0, 0x21, 0x50, 0, 0, 0, 0]);
            zip.extend(1000_u32.to_le_bytes());
            zip.extend(1000_u32.to_le_bytes());
            zip.extend((name.len() as u16).to_le_bytes());
            zip.extend([0; 16]);
            zip.extend(name);
        }
        let to = zip.len() as u64;
        let count = self.count.unwrap_or(self.files as u64);
        let size = self.size.unwrap_or(to - from);
        let place = from.wrapping_add_signed(self.shift);
        if self.zip64 {
            zip.extend(b"PK\x06\x06");
            zip.extend(44_u64.to_le_bytes());
            zip.extend([45, 0, 45, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
            for number in [count, count, size, place] {
                zip.extend(number.to_le_bytes());
            }
            zip.extend(b"PK\x06\x07\0\0\0\0");
            zip.extend(to.wrapping_add_signed(self.shift).to_le_bytes());
            zip.extend(1_u32.to_le_bytes());
        }
        let end = zip.len() as u64;
        zip.extend(b"PK\x05\x06\0\0\0\0");
        let short = |number: u64| if self.zip64 { u16::MAX } else { number as u16 };
        let long = |number: u64| if self.zip64 { u32::MAX } else { number as u32 };
        zip.extend(short(count).to_le_bytes());
        zip.extend(short(count).to_le_bytes());
        zip.extend(long(size).to_le_bytes());
        zip.extend(long(place).to_le_bytes());
        zip.extend((self.comment.len() as u16).to_le_bytes());
        zip.extend(&self.comment);
        (zip, from..end)
    }
}

/// A member of a tar, with its contents.
fn member(name: &str, kind: u8, contents: &[u8]) -> Vec<u8> {
    let mut member = tar_header(name.as_bytes(), contents.len() as u64, kind).to_vec();
    member.extend(contents);
    member.resize(member.len().next_multiple_of(512), 0);
    member
}

fn pax(kind: u8, records: &[(&str, &str)]) -> Vec<u8> {
    let record = |&(key, value): &(&str, &str)| {
        let rest = key.len() + value.len() + 3;
        let mut length = rest + 1;
        while length != rest + length.to_string().len() {
            length = rest + length.to_string().len();
        }
        format!("{length} {key}={value}\n")
    };
    let records: String = records.iter().map(record).collect();
    member("x", kind, records.as_bytes())
}

const END: [u8; 1024] = [0; 1024];

/// How the list of `found` ended, and the names in it.
fn list(found: &Found) -> (Option<Ended>, Vec<&str>) {
    let Got::Archive { entries, ended, .. } = &found.got else {
        panic!("no list: {found:?}");
    };
    let names = entries.raw().into_iter().map(|(name, ..)| name).collect();
    (*ended, names)
}

/// The invariant's name in ARCHITECTURE.md, against the archives that
/// `archives/make.py` makes.
#[tokio::test]
async fn the_list_is_what_tar_and_zip_say() {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/app/look/archives");
    let mut seen = 0;
    for file in std::fs::read_dir(&here).unwrap() {
        let path = file.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        if name.ends_with(".py") || name.ends_with(".list") {
            continue;
        }
        let says = std::fs::read_to_string(here.join(format!("{name}.list"))).unwrap();
        let says: Vec<Vec<&str>> = says
            .lines()
            .map(|line| line.split('\t').collect())
            .collect();
        let (ended, listed) = match &*name {
            "hand-link-contents.tar" => (Ended::Damaged, 2),
            "hand-sparse-size.tar" => (Ended::CantFollow, 1),
            "gnutar-pax-9GiB-sparse.tar" => (Ended::CantFollow, 0),
            name if name.ends_with("-9GB.tar") => (Ended::CutShort, says.len()),
            _ => (Ended::All, says.len()),
        };
        let bytes = std::fs::read(&path).unwrap();
        let found = look_at_bytes(bytes.clone()).await;
        check!(list(&found).0 == Some(ended), "{name}");
        let Got::Archive { of, entries, .. } = &found.got else {
            unreachable!()
        };
        let mut rows = Vec::new();
        for (name, what, modified) in entries.raw() {
            let secs = match modified.unwrap() {
                Modified::Utc(secs) | Modified::Local(secs) => secs,
            };
            let date = DateTime::from_secs(secs).to_string();
            let what = match what {
                What::File(size) => size.to_string(),
                What::Folder => "folder".to_owned(),
                What::Link => "link".to_owned(),
                What::Special => "special".to_owned(),
            };
            rows.push(vec![
                date.trim_end_matches('Z').to_owned(),
                what,
                name.to_owned(),
            ]);
        }
        check!(rows == says[..listed], "{name}");
        seen += 1;

        // In whatever pieces it comes.
        let tar = match of {
            ArchiveOf::Zip { .. } => continue,
            ArchiveOf::Tar => TarKind::Tar,
            ArchiveOf::TarGz => TarKind::TarGz,
        };
        for piece in [1, 700, 5000] {
            let lister = Lister::new(&Limits::unasked(), 0);
            let mut unpacking = Unpacking::new(tar, lister);
            bytes.chunks(piece).for_each(|some| unpacking.push(some));
            check!(unpacking.end(Ended::CutShort) == ended, "{name} {piece}");
            check!(unpacking.take() == *entries, "{name} {piece}");
        }
    }
    check!(seen > 30);
}

/// The invariant's name in ARCHITECTURE.md: how a list of each kind says that it isn't
/// whole.
#[tokio::test]
async fn every_cut_list_says_so() {
    let s3 = FakeS3::default();
    let says = async |bytes: Vec<u8>, limits: Limits| {
        s3.objects.put_bytes("d/key", bytes);
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let listed = listed("d/key", 5);
        let found = look_in(&s3.bucket(), &listed, None, &run, limits).await;
        let words = found_words(&found.unwrap());
        words
            .split(SEPARATOR)
            .skip(2)
            .collect::<Vec<_>>()
            .join(SEPARATOR)
    };
    let all = Limits::unasked();
    let few = Limits { entries: 2, ..all };
    let short = Limits { names: 7, ..all };
    let little = Limits {
        list: 100_000,
        ..all
    };
    let of = |tar: &[Vec<u8>]| tar.concat();
    let folder = || member("d/", b'5', b"");
    let one = || member("a", b'0', b"a");
    let end = || END.to_vec();
    let index = Zip {
        before: 200_000,
        ..ZIP
    };
    // Each entry of the index is 57 bytes.
    let long_index = Zip {
        files: 9000,
        ..index.clone()
    };
    let packed = gzip(&noise(60_000));
    let packed_tar = gzip(&of(&[one(), member("b", b'0', &packed), end()]));
    let half = |bytes: &[u8]| bytes[..bytes.len() / 2].to_vec();
    // A hard link with the contents of its file there, and then a file.
    let link = |contents: &[u8]| of(&[one(), member("b", b'1', contents), one(), end()]);
    let zeros = |len| vec![0; len];
    let in_link = of(&[one(), end(), zeros(1_500_000)]);
    let broken = |mut bytes: Vec<u8>| {
        let middle = bytes.len() / 2;
        bytes[middle..middle + 100].fill(0xff);
        bytes
    };
    let sparse = [("GNU.sparse.major", "1"), ("GNU.sparse.minor", "0")];
    for (bytes, limits, want) in [
        (tar_of(3), all, "tar · 3 files"),
        (gzip(&tar_of(3)), all, "tar.gz · 3 files"),
        // Folders are no files.
        (of(&[folder(), one(), end()]), all, "tar · 1 file"),
        (ZIP.bytes(), all, "zip · 10 files"),
        // An empty one.
        (
            Zip {
                files: 0,
                before: 0,
                ..ZIP
            }
            .bytes(),
            all,
            "zip · 0 files",
        ),
        (
            tar_of(200),
            little,
            "tar · the first 65 files, from the first 100 kB",
        ),
        (
            long_index.bytes(),
            little,
            "zip · the first 1,754 files of 9,000",
        ),
        (
            tar_of(3),
            few,
            "tar · the first 2 files: s3glob lists no more",
        ),
        (
            tar_of(3),
            short,
            "tar · the first 2 files: s3glob lists no more",
        ),
        (
            ZIP.bytes(),
            few,
            "zip · the first 2 files: s3glob lists no more",
        ),
        (
            one(),
            all,
            "tar · 1 file · it has no end mark: it may be cut short",
        ),
        (
            half(&tar_of(200)),
            all,
            "tar · 101 files · it has no end mark: it may be cut short",
        ),
        (
            half(&packed_tar),
            all,
            "tar.gz · 2 files · it has no end mark: it may be cut short",
        ),
        // Only its end is missing, with the check of what came before.
        (
            gzip(&tar_of(1))[..]
                .split_last_chunk::<4>()
                .unwrap()
                .0
                .to_vec(),
            all,
            "tar.gz · the first file · damaged after it",
        ),
        // An end mark in such contents is none.
        (
            link(&zeros(2000)),
            all,
            "tar · the first 2 files · damaged after them",
        ),
        (
            link(&zeros(1_500_000)),
            all,
            "tar · the first 2 files · damaged after them",
        ),
        (
            gzip(&link(&zeros(1_500_000))),
            all,
            "tar.gz · the first 2 files · damaged after them",
        ),
        (
            link(&in_link),
            all,
            "tar · the first 3 files · damaged after them",
        ),
        (
            link(&zeros(1_500_000)),
            little,
            "tar · the first 2 files, from the first 100 kB",
        ),
        // The size alone, as most tars have it, before the tar's own.
        (
            of(&[one(), tar_header(b"b", 1_500_000, b'1').to_vec(), end()]),
            all,
            "tar · 2 files",
        ),
        (
            of(&[one(), vec![b'x'; 512]]),
            all,
            "tar · the first file · damaged after it",
        ),
        (
            broken(packed_tar.clone()),
            all,
            "tar.gz · the first 2 files · damaged after them",
        ),
        (
            of(&[one(), pax(b'x', &[("size", "1x")]), one(), end()]),
            all,
            "tar · the first file · damaged after it",
        ),
        (
            of(&[pax(b'x', &[("size", "-1")]), one(), end()]),
            all,
            "tar · damaged: nothing in it can be read",
        ),
        (
            Zip {
                broken: Some(5),
                ..ZIP
            }
            .bytes(),
            all,
            "zip · the first 5 files · damaged after them",
        ),
        (
            Zip {
                broken: Some(0),
                ..ZIP
            }
            .bytes(),
            all,
            "zip: its index can't be read",
        ),
        (
            of(&[one(), pax(b'x', &sparse), one(), end()]),
            all,
            "tar · the first file · s3glob can't read on after it",
        ),
        (
            of(&[pax(b'x', &sparse), one(), end()]),
            all,
            "tar · s3glob can't read what is in it",
        ),
        // The parser drops the first header.
        (
            of(&[
                one(),
                pax(b'x', &[("path", "new")]),
                pax(b'g', &[("comment", "x")]),
                one(),
                end(),
            ]),
            all,
            "tar · the first file · s3glob can't read on after it",
        ),
        (
            of(&[pax(b'g', &[("comment", "x")]), one(), end()]),
            all,
            "tar · 1 file",
        ),
        (
            of(&[folder(), tar_header(b"x", 9, b'0').map(|_| b'x').to_vec()]),
            all,
            "tar · only folders · damaged after them",
        ),
        (
            of(&[folder(), member("b", b'0', &noise(200_000))]).split_off(0),
            Limits { entries: 1, ..all },
            "tar · only folders: s3glob lists no more",
        ),
        (
            of(&[one(), end(), one(), end()]),
            all,
            "tar · 1 file · more follows its end mark, which tar doesn't read either",
        ),
        (
            Zip {
                count: Some(9),
                ..ZIP
            }
            .bytes(),
            all,
            "zip · 10 files · its index says 9",
        ),
    ] {
        check!(says(bytes, limits).await == want);
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn an_unasked_tar_stops_at_its_limit() {
    let limit = LIST_BYTES as usize;
    // Its second file goes on past the limit.
    let mut long = member("a", b'0', b"a");
    long.extend(tar_header(b"b", 1 << 40, b'0'));
    let mut object = long.clone();
    object.resize(limit + 100_000, b'x');
    let etag = "e1";
    let ignores = |bytes| Reply::IgnoresRange {
        bytes,
        says_size: true,
    };
    let endless = Reply::Endless {
        begins: long,
        range: None,
    };
    let ranges = |s3: &FakeS3| -> Vec<_> {
        let gets = s3.objects.gets().into_iter();
        gets.map(|get| get.range.unwrap()).collect()
    };
    for reply in [
        Reply::Object {
            bytes: object.clone(),
            etag,
        },
        ignores(object),
        endless,
    ] {
        let s3 = FakeS3::default();
        let found = look_at(&s3, reply).await.unwrap();
        check!(list(&found) == (Some(Ended::AtBytes), vec!["a", "b"]));
        check!(found_words(&found).ends_with("tar · the first 2 files, from the first 16 MB"));
        check!(ranges(&s3) == ["bytes=0-63999", "bytes=0-15999999"]);
        let slack = LOOK_BYTES + 2 * 10_000;
        check!(s3.objects.sent() <= limit + slack, "{}", s3.objects.sent());
    }

    // In a gzip the limit is of its bytes, not of what they hold.
    let mut packed = GzEncoder::new(Vec::new(), Compression::none());
    packed.write_all(&member("a", b'0', b"a")).unwrap();
    packed.write_all(&tar_header(b"b", 1 << 40, b'0')).unwrap();
    packed.write_all(&vec![b'x'; limit]).unwrap();
    let (s3, bytes) = (FakeS3::default(), packed.finish().unwrap());
    let found = look_at(&s3, Reply::Object { bytes, etag }).await.unwrap();
    check!(list(&found) == (Some(Ended::AtBytes), vec!["a", "b"]));

    // To the byte: one request for one that the first answer has whole, and an object
    // of the limit's size is read to its end.
    let mut exact = tar_of(1);
    for (len, requests) in [(LOOK_BYTES, 1), (LOOK_BYTES + 1, 2), (limit, 2)] {
        exact.resize(len, 0);
        let (s3, bytes) = (FakeS3::default(), exact.clone());
        let found = look_at(&s3, Reply::Object { bytes, etag }).await.unwrap();
        check!(list(&found) == (Some(Ended::All), vec!["f/0"]), "{len}");
        check!(s3.objects.gets().len() == requests, "{len}");
    }
}

/// All that is found is of the second answer, as of an image.
#[tokio::test]
async fn a_tar_replaced_between_two_requests_is_the_second() {
    let object = |bytes: Vec<u8>, etag| Reply::Object { bytes, etag };
    let after_a_tar = async |second: Vec<u8>| {
        let turns = vec![object(tar_of(200), "e1"), object(second, "e2")];
        look_at(&FakeS3::default(), Reply::InTurn(turns)).await
    };
    let found = after_a_tar(tar_of(100)).await.unwrap();
    check!(list(&found).1.len() == 100);
    check!((found.version.size, found.changed) == (tar_of(100).len() as u64, true));
    check!(text(&after_a_tar(b"text".to_vec()).await.unwrap()).0 == ["text"]);
    check!(after_a_tar(vec![]).await.unwrap().got == Got::Empty);
    // It would take a third.
    let zip = Zip {
        before: 200_000,
        ..ZIP
    };
    check!(after_a_tar(zip.bytes()).await == Err(LookRefusal::Replaced));
}

/// A list that has begun outlives what cuts it off.
#[tokio::test]
async fn a_list_that_breaks_off_says_why() {
    let reply = Reply::StopsAt {
        bytes: tar_of(200),
        etag: "e1",
        at: 100_000,
        then: Then::Breaks,
    };
    let found = look_at(&FakeS3::default(), reply).await.unwrap();
    check!(list(&found).0 == Some(Ended::BrokeOff));
    let words = "tar · the first 65 files, from the first 100 kB: couldn't read on";
    check!(found_words(&found).ends_with(words));
    let said = found.stuck.unwrap().said().unwrap().to_owned();
    check!(said.contains("100000 bytes were received"), "{said}");
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn a_zip_is_read_from_its_end() {
    let asked = async |zip: &Zip| {
        let (bytes, index) = zip.with_index();
        let size = bytes.len() as u64;
        let s3 = FakeS3::default();
        let found = look_at(&s3, Reply::Object { bytes, etag: "e1" }).await;
        let gets = s3.objects.gets();
        check!(
            gets.iter()
                .skip(1)
                .all(|get| get.etag.as_deref() == Some("e1"))
        );
        let ranges: Vec<String> = gets.into_iter().map(|get| get.range.unwrap()).collect();
        check!(ranges[0] == "bytes=0-63999");
        (found.unwrap(), ranges[1..].to_vec(), size, index)
    };
    let last = |from: u64, end: u64| format!("bytes={from}-{}", end - 1);

    let (found, ranges, ..) = asked(&ZIP).await;
    check!((list(&found).1.len(), ranges.len()) == (10, 0));

    let far = Zip {
        before: 500_000,
        ..ZIP
    };
    let (found, ranges, size, _) = asked(&far).await;
    check!(list(&found).0 == Some(Ended::All));
    check!(ranges == [last(size - 128_000, size)]);

    // What was put before the zip isn't in the places that it gives.
    for zip64 in [false, true] {
        for (files, more) in [(10, 0), (9000, 1)] {
            let zip = Zip {
                files,
                zip64,
                before: 20_000_000,
                shift: -19_999_000,
                ..ZIP
            };
            let (found, ranges, size, index) = asked(&zip).await;
            check!(
                list(&found) == (Some(Ended::All), list(&found).1),
                "{zip64}"
            );
            check!(list(&found).1.len() == files, "{zip64}");
            let tail = last(size - 128_000, size);
            check!(ranges.len() == 1 + more, "{zip64}");
            check!(ranges[0] == tail);
            // Of zip64 the record after the index is asked for too.
            let from = format!("bytes={}-", index.start);
            check!(
                ranges[1..].iter().all(|range| range.starts_with(&from)),
                "{ranges:?}"
            );
        }
    }

    // The longest comment, which has 16 of what looks like an end.
    let mut comment = vec![b'c'; 65_535];
    for i in 0..15 {
        comment[1000 * i..1000 * i + 4].copy_from_slice(b"PK\x05\x06");
    }
    for zip64 in [false, true] {
        let comment = comment.clone();
        let zip = Zip {
            comment,
            zip64,
            ..far.clone()
        };
        let (found, ranges, size, _) = asked(&zip).await;
        check!(list(&found).0 == Some(Ended::All), "{zip64}");
        check!(ranges == [last(size - 128_000, size)]);
    }

    // Its index is further off, and what is asked for is as long as it is.
    let long = Zip {
        files: 9000,
        ..far.clone()
    };
    for zip64 in [false, true] {
        let zip = Zip {
            zip64,
            ..long.clone()
        };
        let (found, ranges, size, index) = asked(&zip).await;
        check!(list(&found).1.len() == 9000);
        check!(list(&found).0 == Some(Ended::All));
        let want = [last(size - 128_000, size), last(index.start, index.end)];
        check!(ranges == want, "{zip64}");
        let of = ArchiveOf::Zip {
            index: index.end - index.start,
            says: 9000,
        };
        check!(matches!(found.got, Got::Archive { of: is, .. } if is == of));
    }

    // One over the limit.
    let name = |i| [format!("{i:09}").as_bytes(), &[b'n'; 1000]].concat();
    let over = Zip {
        files: 16_000,
        name,
        ..far.clone()
    };
    let (found, ranges, _, index) = asked(&over).await;
    check!(list(&found).0 == Some(Ended::AtBytes));
    check!(ranges[1] == last(index.start, index.start + LIST_BYTES));
    check!(found_words(&found).ends_with("zip · the first 15,165 files of 16,000"));

    // It lies about its place or its size, which has the other tried.
    for (zip, ended) in [
        (
            Zip {
                size: Some(5),
                ..ZIP
            },
            Ended::All,
        ),
        (
            Zip {
                size: Some(5),
                ..long.clone()
            },
            Ended::All,
        ),
        (Zip { shift: -7, ..ZIP }, Ended::All),
        (
            Zip {
                shift: -7,
                ..long.clone()
            },
            Ended::All,
        ),
        (Zip { shift: 7, ..ZIP }, Ended::All),
        // At its second entry.
        (Zip { shift: 57, ..ZIP }, Ended::Miscounted { says: 10 }),
    ] {
        check!(list(&asked(&zip).await.0).0 == Some(ended));
    }
    let neither = Zip {
        shift: -7,
        size: Some(5),
        ..ZIP
    };
    check!(asked(&neither).await.0.got == Got::NotListed(ArchiveKind::Zip));
    let (found, ranges, ..) = asked(&Zip {
        shift: -7,
        size: Some(5),
        ..long
    })
    .await;
    check!((found.got, ranges.len()) == (Got::NotListed(ArchiveKind::Zip), 2));
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn a_zip_replaced_between_two_requests_is_refused() {
    let zip = |before| {
        Zip {
            files: 9000,
            before,
            ..ZIP
        }
        .bytes()
    };
    let (old, new) = (zip(500_000), zip(500_001));
    let object = |etag| Reply::Object {
        bytes: old.clone(),
        etag,
    };
    for (first, second) in [
        // S3 answers 412.
        (
            object("e1"),
            Reply::Object {
                bytes: old.clone(),
                etag: "e2",
            },
        ),
        (
            object("e1"),
            Reply::IgnoresMatch {
                bytes: old.clone(),
                etag: "e2",
            },
        ),
        // Without one, the size tells.
        (
            object(""),
            Reply::Object {
                bytes: new.clone(),
                etag: "",
            },
        ),
    ] {
        for before in [1, 2] {
            let s3 = FakeS3::default();
            let turns = [vec![first.clone(); before], vec![second.clone()]].concat();
            let looked = look_at(&s3, Reply::InTurn(turns)).await;
            check!(looked == Err(LookRefusal::Replaced));
            check!(s3.objects.gets().len() == before + 1);
        }
    }
    let whole = Reply::IgnoresRange {
        bytes: old.clone(),
        says_size: true,
    };
    let looked = look_at(&FakeS3::default(), whole).await;
    let said = "the server sends no part of a file".to_owned();
    check!(looked == Err(LookRefusal::Failed(said)));
}

/// `first`, then `again` and again until there are `total` bytes, through a lister. How
/// it ended, and how many entries it has.
fn lists(first: &[u8], again: &[u8], total: usize) -> (Ended, usize) {
    let mut lister = Unpacking::new(TarKind::Tar, Lister::new(&Limits::unasked(), 0));
    lister.push(first);
    let again = again.repeat(65_536_usize.div_ceil(again.len()));
    let mut pushed = first.len();
    while pushed < total && !lister.has_ended() {
        lister.push(&again);
        pushed += again.len();
    }
    (lister.end(Ended::CutShort), lister.take().len())
}

/// The invariant's name in ARCHITECTURE.md.
#[test]
fn a_hostile_archive_costs_little() {
    const GB_8: u64 = 8_000_000_000;
    const MOST: usize = 20_000_000;
    let one = member("a", b'0', b"");
    let after = |more: &[u8]| [&one[..], more].concat();
    let sparse_1 = [
        ("GNU.sparse.major", "1"),
        ("GNU.sparse.minor", "0"),
        ("GNU.sparse.realsize", "5"),
    ];
    let sparse_map = [&pax(b'x', &sparse_1), &tar_header(b"s", GB_8, b'0')[..]].concat();
    let mut gnu = tar_header(b"s", 0, b'S');
    gnu[257..265].copy_from_slice(b"ustar  \0");
    // It says that blocks of its map follow.
    gnu[482] = 1;
    gnu[483..494].copy_from_slice(b"00000000005");
    seal(&mut gnu);
    let mut more_map = [0; 512];
    more_map[504] = 1;
    let commas = "1,".repeat(500_000);
    let comment = |kind| pax(kind, &[("comment", "x")]);
    let long_line = include_bytes!("../archives/hand-sparse-long-line.tar");
    let bad_size = pax(b'x', &[("size", "x")]);
    let (done, past) = (Ended::Damaged, Ended::CantFollow);
    for (name, first, again, want, most) in [
        (
            "x of 8 GB",
            after(&tar_header(b"x", GB_8, b'x')),
            &b"x"[..],
            (done, 1),
            0,
        ),
        (
            "g of 8 GB",
            after(&tar_header(b"x", GB_8, b'g')),
            b"x",
            (done, 1),
            0,
        ),
        (
            "L of 8 GB",
            after(&tar_header(b"x", GB_8, b'L')),
            b"x",
            (done, 1),
            0,
        ),
        ("x without end", after(b""), &comment(b'x'), (done, 1), 0),
        (
            "g without end",
            after(b""),
            &comment(b'g'),
            (Ended::CutShort, 1),
            0,
        ),
        (
            "a map's line without end",
            after(&sparse_map),
            b"1",
            (done, 1),
            6,
        ),
        ("blocks without end", after(&gnu), &more_map, (done, 1), 6),
        (
            "commas",
            after(&pax(b'x', &[("GNU.sparse.map", &commas)])),
            &one,
            (past, 1),
            20,
        ),
        ("a long line", long_line.to_vec(), b"\0", (Ended::All, 2), 0),
        ("no size", after(&bad_size), &one, (done, 1), 0),
    ] {
        let (listed, peak) = costs(|| lists(&first, again, MOST));
        check!(listed == want, "{name}");
        check!(peak <= most, "{name}: {peak} MB");
    }

    // 60 MB of zeros.
    let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
    packed
        .write_all(&tar_header(b"big", 1 << 40, b'0'))
        .unwrap();
    let zeros = vec![0; 1_000_000];
    for _ in 0..60 {
        packed.write_all(&zeros).unwrap();
    }
    let packed = packed.finish().unwrap();
    let (listed, peak) = costs(|| {
        let mut lister = Unpacking::new(TarKind::TarGz, Lister::new(&Limits::unasked(), 0));
        packed.chunks(16_384).for_each(|some| lister.push(some));
        (lister.end(Ended::CutShort), lister.take().len())
    });
    check!((listed, peak) == ((Ended::CutShort, 1), 0));

    // More entries than a list may have. A million, which it may, take twenty times this.
    let limits = Limits {
        entries: 50_000,
        ..Limits::unasked()
    };
    let (made, peak) = costs(|| {
        let mut lister = Lister::new(&limits, 0);
        for i in 0..=limits.entries {
            let name = format!("some/folder/of/files/file-{i:09}");
            lister.push(&tar_header(name.as_bytes(), 0, b'0'));
        }
        let mut lister = Unpacking::Tar(Box::new(lister));
        (lister.end(Ended::CutShort), lister.take().len())
    });
    check!(made == (Ended::AtEntries, limits.entries));
    check!((2..13).contains(&peak), "{peak} MB");

    // A zip that lies of its place, its size and its count.
    let lies = |zip64| {
        let huge = Some(if zip64 {
            1 << 60
        } else {
            u64::from(u32::MAX) - 1
        });
        let far = if zip64 { 1 << 60 } else { 1 << 31 };
        let zip = Zip { zip64, ..ZIP };
        [
            Zip {
                count: huge,
                ..zip.clone()
            },
            Zip {
                size: huge,
                ..zip.clone()
            },
            Zip {
                shift: far,
                ..zip.clone()
            },
            Zip {
                count: huge,
                size: huge,
                shift: far,
                ..zip
            },
        ]
    };
    for zip in lies(false).into_iter().chain(lies(true)) {
        let bytes = zip.bytes();
        let mut parts = zip::Parts::new(bytes.len() as u64);
        parts.add(0, bytes);
        let (_, peak) = costs(|| zip::list(&parts, &limits, 0, zip::Ask::No));
        check!(peak == 0);
    }
    // Ends that are none, more than are tried.
    let zip = Zip {
        comment: b"PK\x05\x06".repeat(16_000),
        ..ZIP
    };
    let bytes = zip.bytes();
    let mut parts = zip::Parts::new(bytes.len() as u64);
    parts.add(0, bytes);
    let (step, peak) = costs(|| zip::list(&parts, &limits, 0, zip::Ask::No));
    check!(matches!(step, zip::Step::NotListed));
    check!(peak == 0);
}

/// A date of a record, which may have a fraction, wins over the header's.
#[tokio::test]
async fn a_tars_date_may_be_before_1970() {
    for (says, want) in [
        ("86400.9", 86_400),
        ("-86400", -86_400),
        ("-86400.5", -86_401),
        ("-0.5", -1),
        ("-1.0", -1),
    ] {
        let tar = [pax(b'x', &[("mtime", says)]), member("a", b'0', b"a")].concat();
        let found = look_at_bytes([&tar[..], &END].concat()).await;
        let Got::Archive { entries, .. } = &found.got else {
            panic!("no list of {says}");
        };
        check!(entries.raw()[0].2 == Some(Modified::Utc(want)), "{says}");
    }
}

/// What `gzip` reads and what it calls garbage, wherever the bytes are cut.
#[test]
fn a_gzip_ends_as_gzip_has_it() {
    let tar = gzip(&tar_of(3));
    let (zeros, other) = (vec![0; 3000], gzip(&tar_of(1)));
    let start = gzip(&member("a", b'0', b"a"));
    let rest = gzip(&[member("b", b'0', b"b"), END.to_vec()].concat());
    let no_trailer = tar[..tar.len() - 3].to_vec();
    for (name, bytes, want) in [
        ("alone", tar.clone(), (Ended::All, 3)),
        ("zeros", [&tar[..], &zeros].concat(), (Ended::All, 3)),
        ("one zero", [&tar[..], b"\0"].concat(), (Ended::All, 3)),
        ("two members", [&start[..], &rest].concat(), (Ended::All, 2)),
        // `gzip` ignores it all after the zeros, and says so.
        (
            "a member after zeros",
            [&start[..], &zeros, &rest].concat(),
            (Ended::Damaged, 1),
        ),
        (
            "another after a whole tar",
            [&tar[..], &zeros, &other].concat(),
            (Ended::Damaged, 3),
        ),
        ("text", [&tar[..], b"text"].concat(), (Ended::Damaged, 3)),
        (
            "text after zeros",
            [&tar[..], &zeros, b"text"].concat(),
            (Ended::Damaged, 3),
        ),
        ("no trailer", no_trailer, (Ended::Damaged, 3)),
    ] {
        for piece in [1, 7, 512, 100_000] {
            let mut unpacking = gunzipping();
            bytes.chunks(piece).for_each(|some| unpacking.push(some));
            let found = (unpacking.end(Ended::CutShort), unpacking.take().len());
            check!(found == want, "{name} {piece}");
        }
    }
}

fn gunzipping() -> Unpacking {
    Unpacking::new(TarKind::TarGz, Lister::new(&Limits::unasked(), 0))
}

/// The list of a damaged gzip has all that comes out before the damage.
#[test]
fn a_damaged_gzips_list_is_the_same_in_any_pieces() {
    let whole = gzip(&tar_of(5000));
    let mut lengths = Vec::new();
    for at in [whole.len() / 3, whole.len() / 2, whole.len() - 100] {
        let mut bytes = whole.clone();
        bytes[at..at + 60].fill(0xff);
        let listed = |piece: usize| {
            let mut unpacking = gunzipping();
            bytes.chunks(piece).for_each(|some| unpacking.push(some));
            (unpacking.end(Ended::CutShort), unpacking.take().len())
        };
        let all = listed(usize::MAX);
        for piece in [1, 100, 1024, 16_384] {
            check!(listed(piece) == all, "{at} {piece}");
        }
        check!(all.0 == Ended::Damaged);
        lengths.push(all.1);
    }
    check!(lengths.is_sorted() && lengths[0] > 0);
}

/// A preview that is driven without an app, under `limits` of its own.
struct Opened {
    s3: FakeS3,
    look: Look,
    images: Images,
}

impl Opened {
    async fn on(reply: Reply, limits: Limits) -> Self {
        let s3 = FakeS3::default();
        s3.objects.put("d/key", reply);
        let file = Mark {
            object: listed("d/key", 5),
            source: crate::app::marks::Source::of("d/*"),
        };
        let images = Images::new(Arc::new(|_, bytes, limits: &Limits| {
            let (width, height) = (9_000, 9_000);
            if limits.pixels < 81_000_000 {
                return Err(NotShown::TooManyPixels {
                    width,
                    height,
                    decoded: 81_000_000,
                });
            }
            let pixels = bytes[..9].to_vec();
            Ok(Picture {
                width,
                height,
                pixels,
            })
        }));
        let (look, _run) = Look::start_in(&s3.bucket(), file, Some(&images), limits);
        let mut opened = Opened { s3, look, images };
        opened.until(|look| !look.is_fetching()).await;
        opened.ends().await;
        opened
    }

    async fn until(&mut self, is_there: impl Fn(&Look) -> bool) {
        while !is_there(&self.look) {
            let looked = std::future::poll_fn(|cx| self.look.poll_answer(cx)).await;
            self.look.arrive(looked);
        }
    }

    async fn ends(&mut self) {
        self.until(|look| !matches!(look.state, LookState::Reading(_)))
            .await;
    }

    /// Read on, to the end. Whether there is more to read.
    async fn read_on(&mut self, limits: Limits) -> bool {
        let bucket = self.s3.bucket();
        let run = self.look.read_on_in(&bucket, Some(&self.images), limits);
        self.ends().await;
        run.is_some()
    }

    fn found(&self) -> Found {
        self.look.found().unwrap().clone()
    }

    fn offers(&self) -> (Option<String>, bool) {
        let Offers { read_on, download } = offers(&self.look);
        (read_on.map(|what| what.to_string()), download.is_some())
    }

    /// The ranges asked for since the first `n` requests, each with its `If-Match`.
    fn ranges_after(&self, n: usize) -> Vec<(String, Option<String>)> {
        let gets = self.s3.objects.gets().into_iter().skip(n);
        gets.map(|get| (get.range.unwrap(), get.etag)).collect()
    }
}

/// Under these a list of what follows is cut, and nothing else is.
const LITTLE: Limits = Limits {
    list: 100_000,
    ..Limits::unasked()
};

/// A zip whose index [`LITTLE`] cuts.
fn long() -> Zip {
    Zip {
        files: 9000,
        before: 200_000,
        ..ZIP
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn an_asked_read_is_of_what_was_offered() {
    let tar = tar_of(200);
    let tgz = gzip(&[member("a", b'0', &noise(120_000)), tar_of(200)].concat());
    let mut gif = b"GIF89a".to_vec();
    gif.resize(1000, 1);
    for (name, was, other) in [
        ("tar", tar.clone(), tar_of(201)),
        ("tar", tar.clone(), long().bytes()),
        ("tar.gz", tgz, tar.clone()),
        (
            "zip",
            long().bytes(),
            Zip {
                files: 9001,
                ..long()
            }
            .bytes(),
        ),
        ("zip", long().bytes(), gif.clone()),
        ("image", gif, tar),
    ] {
        let object = |bytes: &[u8], etag| Reply::Object {
            bytes: bytes.to_vec(),
            etag,
        };
        for (etag, then) in [
            ("e1", object(&other, "e2")),
            // The one that ignores `If-Match`.
            (
                "e1",
                Reply::IgnoresMatch {
                    bytes: other.clone(),
                    etag: "e2",
                },
            ),
            // Its size tells.
            ("", object(&other, "")),
        ] {
            let mut open = Opened::on(object(&was, etag), LITTLE).await;
            check!(offers(&open.look).read_on.is_some(), "{name}");
            let before = open.found();
            open.s3.objects.put("d/key", then);
            let (gets, sent) = (open.s3.objects.gets().len(), open.s3.objects.sent());
            check!(open.read_on(Limits::asked()).await);
            check!(open.s3.objects.sent() == sent, "{name}");
            check!(open.s3.objects.gets().len() == gets + 1);
            let found = open.found();
            check!(found.stuck == Some(LookRefusal::Replaced), "{name}");
            check!((&found.got, &found.version) == (&before.got, &before.version));
            check!(open.offers() == (None, true));
            let words = refusal_words(&LookRefusal::Replaced);
            check!(open.look.trouble().words == Some(words));
        }

        // The very same one.
        let mut open = Opened::on(object(&was, "e1"), LITTLE).await;
        let gets = open.s3.objects.gets().len();
        check!(open.read_on(Limits::asked()).await);
        check!(open.found().stuck.is_none(), "{name}");
        check!(open.offers() == (None, true), "{name}");
        let asked = open.ranges_after(gets);
        check!(asked.iter().all(|(_, etag)| etag.as_deref() == Some("e1")));
        match open.found().got {
            Got::Picture(Format::Gif, picture) => {
                check!(picture.width == 9_000);
            }
            Got::Archive { ended, .. } => {
                check!(ended == Some(Ended::All));
            }
            got => panic!("{got:?}"),
        }
    }

    // Where nothing tells the two apart but that it has fewer files.
    let object = |bytes| Reply::Object { bytes, etag: "" };
    let mut open = Opened::on(object(tar_of(200)), LITTLE).await;
    let before = open.found();
    let mut other = tar_of(3);
    other.resize(tar_of(200).len(), 0);
    open.s3.objects.put("d/key", object(other));
    check!(open.read_on(Limits::asked()).await);
    check!(open.found().stuck == Some(LookRefusal::Replaced));
    check!(open.found().got == before.got);
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn an_asked_list_goes_on_where_it_was() {
    let noisy = gzip(&[member("a", b'0', &noise(120_000)), tar_of(200)].concat());
    for bytes in [tar_of(200), noisy, long().bytes()] {
        let object = || Reply::Object {
            bytes: bytes.clone(),
            etag: "e1",
        };
        let all = Limits::asked();
        let few = Limits { entries: 80, ..all };
        let short = Limits { names: 400, ..all };
        for limits in [all, few, short] {
            // What a single read gives.
            let whole = Opened::on(object(), limits).await.found();
            let mut open = Opened::on(
                object(),
                Limits {
                    list: LITTLE.list,
                    ..limits
                },
            )
            .await;
            if !open.read_on(limits).await {
                // The other limit had ended it.
                check!(limits != all);
            }
            check!(list(&open.found()) == list(&whole));
            same(&open.found().got, &whole.got);
        }
    }

    // Stopped before it has counted as far, it is unchanged.
    let object = Reply::Object {
        bytes: tar_of(200),
        etag: "e1",
    };
    let mut open = Opened::on(object, LITTLE).await;
    let before = open.found();
    open.s3.objects.put(
        "d/key",
        Reply::StopsAt {
            bytes: tar_of(200),
            etag: "e1",
            at: 50_000,
            then: Then::Waits,
        },
    );
    let bucket = open.s3.bucket();
    let _run = open.look.read_on(&bucket, None).unwrap();
    let is_on_its_way = |look: &Look| match &look.state {
        LookState::Reading(reading) => reading.read == 50_000,
        _ => false,
    };
    open.until(is_on_its_way).await;
    let heading = heading(&open.look).unwrap();
    let words = "tar · the first 65 files, from the first 100 kB · reading: 50 kB of 308.22 kB";
    check!(heading.ends_with(words), "{heading}");
    check!(!open.look.close());
    check!(open.found() == before);
    check!(open.offers() == (Some("List all (308.22 kB)".to_owned()), true));
}

/// The entries themselves are the same, with their dates and sizes.
fn same(is: &Got, want: &Got) {
    let (Got::Archive { entries, .. }, Got::Archive { entries: all, .. }) = (is, want) else {
        panic!("no lists: {is:?} {want:?}");
    };
    check!(entries.raw() == all.raw());
}

/// What the offer says is what is then read beside the end, whatever the zip says of its
/// index.
#[tokio::test]
async fn an_asked_zip_reads_the_index_that_was_measured() {
    for (zip, limits, offered) in [
        (long(), Limits::asked(), "List all (513 kB)"),
        (
            Zip {
                size: Some(5),
                ..long()
            },
            Limits::asked(),
            "List all (513 kB)",
        ),
        (
            Zip {
                shift: -7,
                ..long()
            },
            Limits::asked(),
            "List all (513 kB)",
        ),
        // One that is longer than what is read of one.
        (
            long(),
            Limits {
                list: 300_000,
                ..Limits::asked()
            },
            "List all (513 kB)",
        ),
    ] {
        let (bytes, index) = zip.with_index();
        let size = bytes.len();
        let reply = Reply::Object { bytes, etag: "e1" };
        let mut open = Opened::on(reply, LITTLE).await;
        check!(open.offers() == (Some(offered.to_owned()), true));
        let gets = open.s3.objects.gets().len();
        check!(open.read_on(limits).await);
        let end = index.end.min(index.start + limits.list);
        let want = [
            format!("bytes={}-{}", size - 128_000, size - 1),
            format!("bytes={}-{}", index.start, end - 1),
        ];
        let ranges: Vec<_> = open.ranges_after(gets).into_iter().map(|it| it.0).collect();
        check!(ranges == want);
        if end < index.end {
            check!(list(&open.found()).0 == Some(Ended::AtBytes));
            // It is not read any further.
            check!(open.offers() == (None, true));
        } else {
            check!(list(&open.found()).1.len() == 9000);
            check!(list(&open.found()).0 == Some(Ended::All));
        }
    }
}

/// The table of ARCHITECTURE.md § Past the limits, when asked, but for what is refused
/// and what is being read.
#[test]
fn what_is_offered_goes_by_what_shows() {
    const KB_5: u64 = 5_000;
    let size = 42_000_000;
    let version = |size| Version {
        etag: None,
        size,
        modified: DateTime::from_secs(0),
    };
    let offered = |size, asked, stuck: Option<LookRefusal>, got: &Got| {
        let found = Found {
            version: version(size),
            changed: false,
            asked,
            got: got.clone(),
            stuck,
        };
        let look = Look::new("k".to_owned(), None, LookState::Found(found));
        let Offers { read_on, download } = offers(&look);
        (read_on.map(|what| what.to_string()), download.is_some())
    };
    let archive = |of, ended| Got::Archive {
        of,
        entries: Entries::default(),
        read: 0,
        ended: Some(ended),
    };
    let zip = |index| ArchiveOf::Zip { index, says: 0 };
    let all = |words: &str| Some(words.to_owned());
    for ended in [
        Ended::All,
        Ended::AtBytes,
        Ended::AtEntries,
        Ended::Stopped,
        Ended::BrokeOff,
        Ended::CutShort,
        Ended::Damaged,
        Ended::CantFollow,
        Ended::MoreAfterEnd,
        Ended::Miscounted { says: 1 },
    ] {
        let goes_on = matches!(ended, Ended::AtBytes | Ended::Stopped | Ended::BrokeOff);
        for asked in [false, true] {
            for (of, words) in [
                (ArchiveOf::Tar, "List all (42 MB)"),
                (ArchiveOf::TarGz, "List all (42 MB)"),
                (zip(KB_5), "List all (5 kB)"),
                (zip(INDEX_BYTES), "List all (250 MB)"),
                (zip(INDEX_BYTES + 1), "List more (250 MB)"),
            ] {
                let got = archive(of, ended);
                let is_done = matches!(of, ArchiveOf::Zip { .. }) && asked;
                let is_done = is_done && ended == Ended::AtBytes;
                let read_on = all(words).filter(|_| goes_on && !is_done);
                let case = format!("{of:?} {ended:?} {asked}");
                check!(
                    offered(size, asked, None, &got) == (read_on, true),
                    "{case}"
                );
                let replaced = Some(LookRefusal::Replaced);
                check!(
                    offered(size, asked, replaced, &got) == (None, true),
                    "{case}"
                );
            }
        }
    }
    let image = |why| Got::PictureNotShown(Format::Png, why);
    let deep = |width, height, decoded| {
        image(NotShown::TooManyPixels {
            width,
            height,
            decoded,
        })
    };
    let many = |width, height| deep(width, height, 1);
    let anyway = all("View anyway (42 MB)");
    for (size, got, want) in [
        (size, image(NotShown::TooLarge), anyway.clone()),
        (
            ASKED_BYTES,
            image(NotShown::TooLarge),
            all("View anyway (256 MB)"),
        ),
        (ASKED_BYTES + 1, image(NotShown::TooLarge), None),
        (size, many(20_000, 10_000), anyway),
        (size, many(20_001, 10_000), None),
        (ASKED_BYTES + 1, many(1, 1), None),
        (
            size,
            deep(12_500, 10_000, ASKED_DECODED),
            all("View anyway (42 MB)"),
        ),
        // 16 bits a channel, of fewer pixels than are allowed.
        (size, deep(12_501, 10_000, ASKED_DECODED + 1), None),
        (size, image(NotShown::Broken), None),
        (size, image(NotShown::NoImagesHere), None),
    ] {
        check!(offered(size, false, None, &got) == (want, true), "{got:?}");
        check!(offered(size, true, None, &got) == (None, true), "{got:?}");
    }
    // `d` does the same over whatever was found.
    let text = |extent| Got::Text {
        passage: Passage::new(b"text", false),
        unpacked: false,
        extent,
    };
    let picture = Picture {
        width: 1,
        height: 1,
        pixels: vec![0; 4],
    };
    for got in [
        Got::Empty,
        text(Extent::Whole),
        text(Extent::Beginning),
        Got::Picture(Format::Png, Arc::new(picture)),
        Got::NotText(NotText::Binary),
        Got::NotListed(ArchiveKind::Zip),
    ] {
        check!(offered(size, false, None, &got) == (None, true));
    }
}
