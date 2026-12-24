//! What bytes are, what is read of an object, and the rows of a text.

use std::io::Write as _;
use std::time::Duration;

use assert2::check;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Region};
use flate2::Compression;
use flate2::write::GzEncoder;
use rstest::rstest;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

mod archives;

use super::fake::Reply;
use super::kind::{Kind, kind, unpack};
use super::*;
use crate::app::testing::Chars;
use crate::download::fake::{FakeS3, object};
use crate::object::RestoreStatus;

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

/// Text that a gzip makes no smaller.
fn noise(len: usize) -> Vec<u8> {
    let mut state = 1_u32;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        b'!' + (state % 90) as u8
    };
    (0..len).map(|_| next()).collect()
}

/// What the listing said of `key`.
fn listed(key: &str, size: usize) -> S3Object {
    S3Object {
        size: size as i64,
        etag: Some("e1".to_owned()),
        ..object(key)
    }
}

/// What is found at a key with this answer, listed with 5 bytes.
async fn look_at(s3: &FakeS3, reply: Reply) -> Result<Found, LookRefusal> {
    look_as(s3, reply, None).await
}

/// As an app that has `images`.
async fn look_as(s3: &FakeS3, reply: Reply, images: Option<&Images>) -> Result<Found, LookRefusal> {
    s3.objects.put("d/key", reply);
    fetched(s3, &listed("d/key", 5), images).await
}

async fn fetched(
    s3: &FakeS3,
    listed: &S3Object,
    images: Option<&Images>,
) -> Result<Found, LookRefusal> {
    let run = RunControl::new(ErrorPolicy::KeepGoing);
    look_in(&s3.bucket(), listed, images, &run, Limits::unasked()).await
}

/// What a preview of it comes to, once it has ended.
async fn look_in(
    bucket: &Bucket,
    listed: &S3Object,
    images: Option<&Images>,
    run: &RunControl,
    limits: Limits,
) -> Result<Found, LookRefusal> {
    let source = Source {
        bucket,
        listed,
        token: run.root_token(),
        limits,
    };
    let (tell, first) = oneshot::channel();
    let ends = async {
        let mut look = Look {
            key: listed.key.clone(),
            listed: Some(listed.clone()),
            state: LookState::Fetching {
                run: Run(run.clone()),
                first,
            },
        };
        loop {
            let looked = std::future::poll_fn(|cx| look.poll_answer(cx)).await;
            look.arrive(looked);
            match look.state {
                LookState::Found(found) => break Ok(found),
                LookState::Refused(refusal) => break Err(refusal),
                LookState::Fetching { .. } | LookState::Reading(_) => {}
            }
        }
    };
    tokio::join!(fetch(&source, images, Teller::new(tell)), ends).1
}

/// A decoder that takes anything, and says how many bytes it was given.
fn counting() -> Images {
    Images::new(Arc::new(|_, bytes| {
        Ok(Picture {
            width: u32::try_from(bytes.len()).unwrap(),
            height: 1,
            pixels: vec![],
        })
    }))
}

/// A PNG of `len` bytes, as far as [`kind`] looks.
fn png(len: usize) -> Vec<u8> {
    let mut bytes = b"\x89PNG\r\n\x1a\n".to_vec();
    bytes.resize(len, 0);
    bytes
}

/// The format and the bytes that [`counting`] was given, or why there is no image.
fn decoded(found: &Found) -> Result<(Format, usize), NotShown> {
    match &found.got {
        Got::Picture(format, picture) => Ok((*format, picture.width as usize)),
        Got::PictureNotShown(_, why) => Err(*why),
        got => panic!("no image: {got:?}"),
    }
}

async fn look_at_bytes(bytes: impl Into<Vec<u8>>) -> Found {
    let (bytes, etag) = (bytes.into(), "e1");
    let reply = Reply::Object { bytes, etag };
    look_at(&FakeS3::default(), reply).await.unwrap()
}

/// A text's rows in a room that no line is too long for.
fn rows(passage: &Passage) -> Vec<String> {
    rows_in(passage, usize::MAX)
}

fn rows_in(passage: &Passage, room: usize) -> Vec<String> {
    let wrapped = passage.wrap(room, &Chars(1));
    let row = |i| wrapped.row(i).unwrap().to_owned();
    (0..wrapped.len()).map(row).collect()
}

/// The text, whether it was unpacked, and how much of it there is.
fn text(found: &Found) -> (Vec<String>, bool, Extent) {
    let Got::Text {
        passage,
        unpacked,
        extent,
    } = &found.got
    else {
        panic!("no text: {found:?}");
    };
    (rows(passage), *unpacked, *extent)
}

#[rstest]
#[case(b"", Kind::Empty)]
#[case(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR", Kind::Image(Format::Png))]
#[case(b"\xff\xd8\xff\xe0\0\x10JFIF", Kind::Image(Format::Jpeg))]
#[case(b"GIF87a\x01\0", Kind::Image(Format::Gif))]
#[case(b"GIF89a\x01\0", Kind::Image(Format::Gif))]
#[case(b"RIFF\x10\0\0\0WEBPVP8 ", Kind::Image(Format::WebP))]
#[case(b"RIFF\x10\0\0\0WAVEfmt ", Kind::Binary)]
#[case(b"\x1f\x8b\x08\0", Kind::Gzip)]
#[case(b"PK\x03\x04\x14\0", Kind::Zip)]
#[case(b"PK\x05\x06\0\0", Kind::Zip)]
#[case(b"\x28\xb5\x2f\xfd\x04", Kind::Other("zstd"))]
#[case(b"BZh91AY&SY\0", Kind::Other("bzip2"))]
#[case(b"BZh9 is how a text can begin", Kind::Text)]
#[case(b"\xfd7zXZ\0\0", Kind::Other("xz"))]
#[case(b"%PDF-1.7\n", Kind::Other("PDF"))]
#[case(b"PAR1\x15\x04", Kind::Other("Parquet"))]
#[case(b"PAR1,PAR2", Kind::Text)]
#[case(b"a\0b", Kind::Binary)]
#[case(b"\xff\xfeh\0i\0", Kind::Binary)]
#[case(b"<svg onload='x()'>", Kind::Text)]
#[case(b"\xe9t\xe9", Kind::Text)]
fn the_bytes_alone_say_what_they_are(#[case] bytes: &[u8], #[case] want: Kind) {
    check!(kind(bytes) == want);
}

#[test]
fn a_text_is_its_lines_with_marks_for_what_is_no_character() {
    for (bytes, want) in [
        (&b""[..], &[][..]),
        (b"\n", &[""]),
        (b"a\nb", &["a", "b"]),
        (b"a\r\nb\r\n", &["a", "b"]),
        (b"a\n\nb\n\n", &["a", "", "b", ""]),
        // It ends no line, and is the fit's to mark.
        (b"a\r\r\nb\r", &["a\r", "b\r"]),
        (b"\xef\xbb\xbfa", &["a"]),
        (b"a\xffb\xe2\x82", &["a\u{FFFD}b\u{FFFD}"]),
        // A tag of `A`.
        (b"a\xf3\xa0\x81\x81b", &["a\u{FFFD}b"]),
    ] {
        check!(rows(&Passage::of(bytes)) == want, "{bytes:?}");
    }
}

/// The cut is the passage's own, whatever it is given.
#[test]
fn a_text_is_cut_between_two_characters() {
    // Each of 3 bytes, so the cut is in the middle of one.
    let euros = "€".repeat(LOOK_BYTES);
    let whole = LOOK_BYTES / 3;
    check!(LOOK_BYTES % 3 != 0);
    for bytes in [euros.as_bytes(), &euros.as_bytes()[..LOOK_BYTES]] {
        check!(rows(&Passage::new(bytes, true)) == ["€".repeat(whole)]);
    }
    check!(rows(&Passage::new(euros.as_bytes(), false)) == ["€".repeat(whole)]);
    // What is no character stays marked, and half of a line's end is none.
    check!(rows(&Passage::new(b"a\xff", true)) == ["a\u{FFFD}"]);
    check!(rows(&Passage::new(b"a\r", true)) == ["a"]);
}

#[test]
fn a_line_is_wrapped_between_symbols_and_a_tab_goes_to_its_stop() {
    let of = |text: &str| Passage::of(text.as_bytes());
    check!(rows_in(&of("abcdefgh\nij\n\nk"), 3) == ["abc", "def", "gh", "ij", "", "k"]);
    check!(rows_in(&of("abc"), 0) == ["a", "b", "c"]);
    // Counted from the line's start, not the row's.
    check!(rows(&of("a\tb\n12345678\tc\n\td")) == ["a       b", "12345678        c", "        d"]);
    check!(rows_in(&of("a\tb"), 6) == ["a     ", "  b"]);
    // Where a symbol is 2 wide a stop is still 8 spaces on.
    let wide = of("a\tb").wrap(usize::MAX, &Chars(2));
    check!(wide.row(0) == Some("a       b"));

    // Each row is as full as it can be, whatever the last one held.
    let mixed = format!("{}\n{}\n{}", "x".repeat(1000), "y", "z".repeat(1000));
    for room in [1, 7, 64, 999, 1000] {
        let full = |line: usize| line.div_ceil(room);
        let rows = rows_in(&of(&mixed), room);
        check!(rows.len() == full(1000) + 1 + full(1000), "{room}");
        check!(rows.concat() == mixed.replace('\n', ""));
    }
}

/// One measured symbol by symbol would cost the square of its length.
#[test]
fn a_row_costs_a_few_measurements_of_its_own_length() {
    struct Counted(std::cell::Cell<usize>);
    impl crate::app::status::Fit for Counted {
        fn width(&self, text: &str) -> usize {
            self.0.set(self.0.get() + text.len());
            Chars(1).width(text)
        }
        fn symbols(&self, text: &str) -> Vec<String> {
            Chars(1).symbols(text)
        }
    }
    let counted = Counted(std::cell::Cell::new(0));
    let text = "x".repeat(LOOK_BYTES);
    let wrapped = Passage::of(text.as_bytes()).wrap(100, &counted);
    check!(wrapped.len() == LOOK_BYTES / 100);
    check!(counted.0.get() < 20 * LOOK_BYTES, "{}", counted.0.get());
}

#[test]
fn a_place_is_the_same_text_at_every_width() {
    let passage = Passage::of(b"abcdefgh\n\n\tklm\n");
    let (narrow, wide) = (passage.wrap(3, &Chars(1)), passage.wrap(100, &Chars(1)));
    let to_wide = |row| wide.row_of(narrow.place(row).unwrap());
    let rows: Vec<usize> = (0..narrow.len()).map(to_wide).collect();
    check!(rows == [0, 0, 0, 1, 2, 2, 2, 2]);
    check!(narrow.row_of(wide.place(2).unwrap()) == 4);
    check!(narrow.place(narrow.len()) == None);
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn a_gzip_is_unpacked_no_further_than_it_says() {
    let small = look_at_bytes(gzip(b"one\ntwo\n")).await;
    let lines = |of: &[&str]| of.iter().map(|&line| line.to_owned()).collect::<Vec<_>>();
    check!(text(&small) == (lines(&["one", "two"]), true, Extent::Whole));

    // Tens of MB in some 64 kB.
    let huge = gzip(&vec![b'x'; 40_000_000]);
    check!(huge.len() < LOOK_BYTES);
    check!(unpack(&huge, false).0.len() == LOOK_BYTES);
    let (rows, _, extent) = text(&look_at_bytes(huge).await);
    check!((rows[0].len(), extent) == (LOOK_BYTES, Extent::Beginning));

    // Joined ones are one file, an empty first one too.
    for first in [&b"one\n"[..], b""] {
        let joined = [gzip(first), gzip(b"two")].concat();
        let (rows, _, extent) = text(&look_at_bytes(joined).await);
        check!(rows.last().unwrap() == "two");
        check!((rows.len(), extent) == (1 + first.len() / 4, Extent::Whole));
    }

    // Cut by the range.
    let long = noise(200_000);
    let packed = gzip(&long);
    check!(packed.len() > LOOK_BYTES);
    // Given more, it takes no more. A gzip gets no smaller, so less comes out.
    let twice = gzip(&packed);
    check!(unpack(&twice, false) == unpack(&twice[..LOOK_BYTES], true));
    check!(unpack(&twice, false).0.len() < LOOK_BYTES);
    let found = look_at_bytes(packed).await;
    let (rows, _, extent) = text(&found);
    check!(rows[0].len() > LOOK_BYTES / 2);
    check!(long.starts_with(rows[0].as_bytes()));
    check!(extent == Extent::Beginning);
    check!(found_words(&found).ends_with("gzip, unpacked · only the first 64 kB"));

    // Damaged in the middle: what came before is there.
    let long = noise(20_000);
    let mut packed = gzip(&long);
    let middle = packed.len() / 2;
    packed.truncate(middle);
    let (rows, _, extent) = text(&look_at_bytes(packed).await);
    check!(rows[0].len() > 5_000);
    check!(long.starts_with(rows[0].as_bytes()));
    check!(extent == Extent::Damaged);

    // At its start, and with something else in it.
    let gzip_alone = Got::NotText(NotText::Gzip);
    let mut packed = gzip(&long);
    packed[10] = 0xff;
    check!(look_at_bytes(packed).await.got == gzip_alone);
    check!(look_at_bytes(gzip(b"a\0b")).await.got == gzip_alone);
    check!(look_at_bytes(gzip(&gzip(b"text"))).await.got == gzip_alone);

    let nothing = look_at_bytes(gzip(b"")).await;
    check!(text(&nothing) == (vec![], true, Extent::Whole));
    check!(found_words(&nothing).ends_with("gzip, unpacked · empty"));
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn a_preview_reads_no_more_than_it_says() {
    let beginning = |found: &Found, size: u64| {
        let (rows, unpacked, extent) = text(found);
        check!((rows.concat().len(), unpacked) == (LOOK_BYTES, false));
        check!((extent, found.version.size) == (Extent::Beginning, size));
    };
    let endless = |range| Reply::Endless {
        begins: vec![],
        range,
    };
    // It has grown since it was listed with 5 bytes.
    let s3 = FakeS3::default();
    let bytes = vec![b'x'; 200_000];
    let object = Reply::Object {
        bytes: bytes.clone(),
        etag: "e2",
    };
    let grown = look_at(&s3, object).await.unwrap();
    beginning(&grown, 200_000);
    check!(grown.changed);
    check!(
        found_words(&grown)
            == "200 kB · 2026-01-02T03:04:06Z · only the first 64 kB · changed since it was listed"
    );
    let gets = s3.objects.gets();
    check!(gets.len() == 1);
    check!(gets[0].range.as_deref() == Some("bytes=0-63999"));

    // A server that ignores the range, with and without a size.
    for says_size in [true, false] {
        let bytes = bytes.clone();
        let ignores = Reply::IgnoresRange { bytes, says_size };
        let size = if says_size { 200_000 } else { 5 };
        beginning(&look_at(&s3, ignores).await.unwrap(), size);
        // One that has less than was asked for has said all.
        let (bytes, size) = (b"shorter".to_vec(), 7);
        let ignores = Reply::IgnoresRange { bytes, says_size };
        let found = look_at(&s3, ignores).await.unwrap();
        check!(text(&found).2 == Extent::Whole);
        check!(found.version.size == size);
    }
    // One that breaks off once what was asked for is here.
    let breaks_off = Reply::BreaksOff {
        bytes: vec![b'x'; LOOK_BYTES],
        by_range: false,
    };
    beginning(&look_at(&s3, breaks_off).await.unwrap(), 64_001);
    let s3 = FakeS3::default();
    beginning(&look_at(&s3, endless(None)).await.unwrap(), 5);
    check!(s3.objects.sent() <= LOOK_BYTES + 1000);
    check!(s3.objects.gets().len() == 1);
    // They say that it is all there is, and go on.
    for range in ["bytes 0-4/5", "bytes 0-63999/64000"] {
        let found = look_at(&s3, endless(Some(range))).await.unwrap();
        check!(text(&found).2 == Extent::Beginning, "{range}");
        check!(found_words(&found).contains("only the first 64 kB"));
    }
    // One that sends what was asked for, and doesn't know whether there is more.
    let unknown = Reply::UnknownSize {
        bytes: vec![b'x'; LOOK_BYTES],
    };
    beginning(&look_at(&s3, unknown).await.unwrap(), 5);

    // To the byte.
    let exact = look_at_bytes(vec![b'x'; LOOK_BYTES]).await;
    check!(text(&exact).2 == Extent::Whole);
    let one_more = look_at_bytes(vec![b'x'; LOOK_BYTES + 1]).await;
    check!(text(&one_more).2 == Extent::Beginning);
}

/// Of images, what `a_preview_reads_no_more_than_it_says` is of the rest.
#[tokio::test]
async fn an_image_is_read_whole_or_only_described() {
    let images = counting();
    let to = |last: &str| Some(format!("bytes=0-{last}"));
    let (first, second) = (to("63999"), to("15999999"));
    for (len, shows, want, asks) in [
        (LOOK_BYTES, true, Ok((Format::Png, LOOK_BYTES)), 1),
        (LOOK_BYTES + 1, true, Ok((Format::Png, LOOK_BYTES + 1)), 2),
        (PICTURE_BYTES, true, Ok((Format::Png, PICTURE_BYTES)), 2),
        (PICTURE_BYTES + 1, true, Err(NotShown::TooLarge), 1),
        (LOOK_BYTES + 1, false, Err(NotShown::NoImagesHere), 1),
    ] {
        let s3 = FakeS3::default();
        let (bytes, etag) = (png(len), "e1");
        let reply = Reply::Object { bytes, etag };
        let found = look_as(&s3, reply, shows.then_some(&images)).await.unwrap();
        check!(decoded(&found) == want, "{len}");
        check!(found.version.size == len as u64);
        let ranges: Vec<_> = s3.objects.gets().into_iter().map(|get| get.range).collect();
        check!(ranges == [first.clone(), second.clone()][..asks]);
    }
    // Only the body says that it is too large.
    let bytes = png(PICTURE_BYTES + 1);
    let (s3, reply) = (FakeS3::default(), Reply::UnknownSize { bytes });
    let found = look_as(&s3, reply, Some(&images));
    check!(decoded(&found.await.unwrap()) == Err(NotShown::TooLarge));
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test]
async fn an_image_replaced_between_two_requests_is_the_second() {
    let images = counting();
    let after_an_image = async |second: Reply| {
        let first = Reply::Object {
            bytes: png(100_000),
            etag: "e1",
        };
        let s3 = FakeS3::default();
        let found = look_as(&s3, Reply::InTurn(vec![first, second]), Some(&images)).await;
        check!(s3.objects.gets().len() == 2);
        found.unwrap()
    };
    let object = |bytes: Vec<u8>| Reply::Object { bytes, etag: "e2" };

    let mut gif = b"GIF89a".to_vec();
    gif.resize(70_000, 0);
    let found = after_an_image(object(gif)).await;
    check!(decoded(&found) == Ok((Format::Gif, 70_000)));
    check!((found.version.size, found.changed) == (70_000, true));

    // 16 MB of text are no more than any other, whether the range is heeded.
    let long = vec![b'x'; PICTURE_BYTES + 5];
    let ignores = Reply::IgnoresRange {
        bytes: long.clone(),
        says_size: true,
    };
    for reply in [object(long), ignores] {
        let found = after_an_image(reply).await;
        let (rows, _, extent) = text(&found);
        check!((rows.concat().len(), extent) == (LOOK_BYTES, Extent::Beginning));
    }
    let packed = gzip(&noise(200_000));
    check!(text(&after_an_image(object(packed)).await).0.concat().len() <= LOOK_BYTES);
    check!(after_an_image(object(vec![])).await.got == Got::Empty);
}

/// The fake sends each object with the checksum of another, as S3 may send a part
/// with the checksum of the whole. A download, which asks for it, finds that out.
#[tokio::test]
async fn a_part_is_not_checked_against_the_checksum_of_the_whole() {
    let s3 = FakeS3::default();
    s3.objects.put_bytes("d/key", "text");
    let found = fetched(&s3, &listed("d/key", 4), None).await.unwrap();
    check!(text(&found).0 == ["text"]);

    let (output, _slot) = s3.bucket().get_object("d/key").await.unwrap();
    check!(output.body.collect().await.is_err());
    let asked: Vec<bool> = s3.objects.gets().iter().map(|get| get.checksum).collect();
    check!(asked == [false, true]);
}

#[tokio::test]
async fn what_is_no_text_is_named() {
    let found = look_at_bytes(b"\x89PNG\r\n\x1a\n").await;
    check!(found.got == Got::PictureNotShown(Format::Png, NotShown::NoImagesHere));
    check!(!found.changed);
    let named = "8 B · 2026-01-02T03:04:06Z · a PNG image: only the window shows images";
    check!(found_words(&found) == named);
    for (made, words) in [
        (
            Ok(Picture {
                width: 1,
                height: 1,
                pixels: vec![0; 4],
            }),
            "a PNG image",
        ),
        (Err(NotShown::TooLarge), "a PNG image: larger than 16 MB"),
        (
            Err(NotShown::TooManyPixels {
                width: 60_000,
                height: 6,
            }),
            "a PNG image: too large to decode: 60000 × 6 pixels",
        ),
        (Err(NotShown::Broken), "a PNG image: it can't be decoded"),
    ] {
        let made = parking_lot::Mutex::new(Some(made));
        let images = Images::new(Arc::new(move |_, _| made.lock().take().unwrap()));
        let (bytes, etag) = (png(9), "e1");
        let reply = Reply::Object { bytes, etag };
        let found = look_as(&FakeS3::default(), reply, Some(&images)).await;
        check!(found_words(&found.unwrap()) == format!("9 B · 2026-01-02T03:04:06Z · {words}"));
    }
    for (bytes, name) in [
        (&b"a\0b"[..], "not text"),
        (b"\x1f\x8b", "gzip"),
        (b"PK\x03\x04", "zip: its index can't be read"),
    ] {
        let words = found_words(&look_at_bytes(bytes).await);
        check!(words.ends_with(&format!("Z · {name}")), "{words}");
    }
    // S3 refuses the range of an empty object. It was listed with 5 bytes.
    let empty = look_at_bytes(b"").await;
    check!((empty.version.size, &empty.got) == (0, &Got::Empty));
    check!(found_words(&empty).ends_with(" · empty · changed since it was listed"));
}

/// The invariant's name in ARCHITECTURE.md. What an app draws of them is its own
/// test's.
#[tokio::test]
async fn every_look_refusal_has_words() {
    let refuses = |status, code, message| Reply::Refuses {
        status,
        says: Some((code, message)),
    };
    let bare = |status| Reply::Refuses { status, says: None };
    let breaks_off = |by_range| Reply::BreaksOff {
        bytes: b"text".to_vec(),
        by_range,
    };
    let archived = |restoring| LookRefusal::Archived {
        restoring,
        said: "InvalidObjectState: Cold".to_owned(),
    };
    let encrypted = "The object was stored using a form of Server Side Encryption.";
    let failed = |said: &str| LookRefusal::Failed(said.to_owned());
    let s3 = FakeS3::default();
    for (reply, want) in [
        (
            refuses(403, "AccessDenied", "no kms:Decrypt"),
            LookRefusal::NotAllowed("AccessDenied: no kms:Decrypt".to_owned()),
        ),
        (bare(403), LookRefusal::NotAllowed("HTTP 403".to_owned())),
        // Not every 403 is about the object.
        (
            refuses(403, "RequestTimeTooSkewed", "Late"),
            failed("RequestTimeTooSkewed: Late"),
        ),
        (refuses(403, "InvalidObjectState", "Cold"), archived(false)),
        (
            refuses(400, "InvalidRequest", encrypted),
            LookRefusal::CustomerKey(format!("InvalidRequest: {encrypted}")),
        ),
        (
            refuses(400, "InvalidRequest", "Bad"),
            failed("InvalidRequest: Bad"),
        ),
        (
            refuses(404, "NoSuchKey", "Nothing"),
            LookRefusal::Gone("NoSuchKey: Nothing".to_owned()),
        ),
        (bare(404), LookRefusal::Gone("NotFound".to_owned())),
        (breaks_off(true), failed("the answer ended too soon")),
        (
            breaks_off(false),
            failed("Invalid Content-Length: Expected 5 bytes but 4 bytes were received"),
        ),
    ] {
        check!(look_at(&s3, reply).await == Err(want));
    }

    // A server can say as much as it likes, and each app wraps it. It is cut, visibly.
    let long: &'static str = "x".repeat(5_000_000).leak();
    let refused = look_at(&s3, refuses(403, "AccessDenied", long)).await;
    let refused = refused.unwrap_err();
    let said = refused.said().unwrap();
    check!(said.chars().count() == SAID_CHARS + 1);
    check!(said.starts_with("AccessDenied: xxx"));
    check!(said.ends_with("x…"));
    let just: &'static str = "é".repeat(SAID_CHARS - "Odd: ".len()).leak();
    let refused = look_at(&s3, refuses(400, "Odd", just)).await;
    check!(refused == Err(failed(&format!("Odd: {just}"))));

    // Only the listing knows that it is being restored.
    s3.objects
        .put("d/key", refuses(403, "InvalidObjectState", "Cold"));
    for in_progress in [false, true] {
        let listed = S3Object {
            restore_status: Some(RestoreStatus {
                in_progress,
                expiry: None,
            }),
            ..listed("d/key", 5)
        };
        check!(fetched(&s3, &listed, None).await == Err(archived(in_progress)));
    }
}

/// Reads one request, sends `answer` and falls silent, with the connection left open.
/// Then it pauses the clock, so that any limit on the wait passes at once.
async fn falls_silent(listener: TcpListener, answer: &str) {
    let (mut conn, _) = listener.accept().await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(conn.read_u8().await.unwrap());
    }
    conn.write_all(answer.as_bytes()).await.unwrap();
    tokio::time::pause();
    // The SDK judges the pace of a body by the system's clock and sleeps by the paused
    // one, which so runs for hours in the second that it takes.
    tokio::time::sleep(Duration::from_hours(24 * 365)).await;
}

/// The limits that `connect` gives the client hold for this request too, though it has
/// a setting of its own.
#[rstest]
#[case::the_head("", "the server did not answer within 60s")]
#[case::the_body(
    "HTTP/1.1 206 Partial Content\r\ncontent-length: 100\r\n\r\ntext",
    "the server stopped in the middle of its answer"
)]
#[tokio::test]
async fn a_server_that_falls_silent_is_given_up_on(#[case] answer: &str, #[case] want: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let limits = TimeoutConfig::builder()
        .read_timeout(Duration::from_secs(60))
        .build();
    let config = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .allow_no_auth()
        .endpoint_url(format!("http://{}", listener.local_addr().unwrap()))
        .force_path_style(true)
        .retry_config(RetryConfig::disabled())
        .http_client(crate::platform_tls::build())
        .timeout_config(limits)
        .build();
    let bucket = Bucket::new(
        aws_sdk_s3::Client::from_conf(config),
        crate::retry::Retrier::new(1, 0, Duration::from_millis(1)),
        "bucket".to_owned(),
        None,
    );
    let listed = listed("d/key", 100);
    let run = RunControl::new(ErrorPolicy::KeepGoing);
    let looked = tokio::select! {
        looked = look_in(&bucket, &listed, None, &run, Limits::unasked()) => looked,
        () = falls_silent(listener, answer) => panic!("it was never given up"),
    };
    check!(looked == Err(LookRefusal::Failed(want.to_owned())));
}
