//! An open preview as a terminal shows it: its frame, its words, and how far its
//! text is scrolled. The mouse's part is in [`super::mouse`].

use s3glob::app::look::fake::{Reply, Then, cut_tar, tar_header, tar_of};
use s3glob::app::look::offers;

use super::*;

/// `d/log` answered with `reply`, listed on a terminal of this size and previewed.
async fn opened(reply: Reply, width: u16, height: u16) -> Harness<FakeKeyspace> {
    let mut h = Harness::listing(&["d/log"], "d/*").await;
    h.fixture.s3.objects.put("d/log", reply);
    h.resize(width, height).await;
    h.focus_on(Focus::Results).await;
    h.class(KeyClass::CtrlL).await;
    h.step_until(|h| !h.app().look().unwrap().is_fetching())
        .await;
    h
}

fn text(text: &str) -> Reply {
    let (bytes, etag) = (text.as_bytes().to_vec(), "e1");
    Reply::Object { bytes, etag }
}

/// The lines inside the frame of the open preview.
fn inside(h: &Harness<FakeKeyspace>) -> Vec<String> {
    let buf = h.drawn();
    (4..buf.area.height - 5)
        .map(|y| {
            let line = row(&buf, y);
            let line = line.strip_prefix('┃').and_then(|l| l.strip_suffix('┃'));
            line.expect("a frame").trim_end().to_owned()
        })
        .collect()
}

/// At 80 columns nothing is cut of what is said of a file, or of what S3 said.
#[tokio::test(start_paused = true)]
async fn what_a_preview_says_is_whole_at_80_columns() {
    let refuses = |status, code, message| Reply::Refuses {
        status,
        says: Some((code, message)),
    };
    let kms = "User: arn:aws:sts::123456789012:assumed-role/reader is not authorized to \
               perform: kms:Decrypt on the resource \u{9b}2J";
    for (reply, want) in [
        (
            text("one\n\ttwo\u{1b}[31m\n"),
            "14 B · 2026-01-02T03:04:06Z || one |         two\u{FFFD}[31m",
        ),
        (text(""), "0 B · 1970-01-01T00:00:00Z · empty"),
        (
            text("PK\u{3}\u{4}"),
            "4 B · 2026-01-02T03:04:06Z · zip: its index can't be read",
        ),
        (
            text("GIF89a\x01"),
            "7 B · 2026-01-02T03:04:06Z · a GIF image: only the window shows images",
        ),
        (
            refuses(403, "AccessDenied", kms),
            "0 B · 1970-01-01T00:00:00Z || not allowed to read it: this sign-in may list the \
             bucket, but may not get this | file | AccessDenied: User: \
             arn:aws:sts::123456789012:assumed-role/reader is not | authorized to perform: \
             kms:Decrypt on the resource \u{FFFD}2J",
        ),
        (
            refuses(403, "InvalidObjectState", "Cold"),
            "0 B · 1970-01-01T00:00:00Z || archived: it has to be restored before anything \
             can read it | InvalidObjectState: Cold",
        ),
        (
            refuses(400, "InvalidRequest", "Server Side Encryption"),
            "0 B · 1970-01-01T00:00:00Z || encrypted with a key that its owner sends along, \
             which s3glob can't | InvalidRequest: Server Side Encryption",
        ),
        (
            refuses(404, "NoSuchKey", "None"),
            "0 B · 1970-01-01T00:00:00Z || gone: it has been deleted since it was listed | \
             NoSuchKey: None",
        ),
        (
            refuses(400, "Odd", "Bad"),
            "0 B · 1970-01-01T00:00:00Z || couldn't read it | Odd: Bad",
        ),
        (
            Reply::Panics,
            "0 B · 1970-01-01T00:00:00Z || s3glob failed while reading it",
        ),
    ] {
        let h = opened(reply, 80, 36).await;
        // It was listed as empty, so of another size.
        let lines = inside(&h);
        let shown = lines.join(" | ");
        let shown = shown.trim_end_matches([' ', '|']).replace(" |  | ", " || ");
        assert_eq!(shown, want);
        let title = row(&h.drawn(), 3);
        assert!(title.starts_with("┏ d/log ━"), "{title}");
        assert!(title.ends_with("━ Close: Esc ┓"), "{title}");
        let hints = row(&h.drawn(), 34);
        let words = status::current_hints(h.app()).iter().map(|hint| hint.words);
        let words: Vec<&str> = words.collect();
        assert!(hints.contains(&words.join(" · ")), "{hints}");
        assert!(!row(&h.drawn(), 32).contains("Back"));
    }
}

/// The keys move the text by a row, a page or to an end, and stop there. A new width
/// keeps the first row's first character in the first row, a new height the rows.
#[tokio::test(start_paused = true)]
async fn a_previews_text_scrolls_and_stays_where_it_is_after_a_resize() {
    let lines: String = (0..100).map(|i| format!("{i:<100}|\n")).collect();
    let mut h = opened(text(&lines), 120, 36).await;
    // 36 rows, but for the box, the status, the frame and the heading.
    let page = 36 - 3 - 4 - 2 - 2;
    let first = |h: &Harness<_>| {
        let line = inside(h).remove(2);
        line.split(' ').next().unwrap().parse::<usize>().unwrap()
    };
    for (code, want) in [
        (KeyCode::Up, 0),
        (KeyCode::Down, 1),
        (KeyCode::PageDown, 1 + page),
        (KeyCode::Char(' '), 1 + 2 * page),
        (KeyCode::PageUp, 1 + page),
        (KeyCode::End, 100 - page),
        (KeyCode::Down, 100 - page),
        (KeyCode::Up, 99 - page),
        (KeyCode::Home, 0),
    ] {
        assert_eq!(h.press(code).await.flow, Flow::Continue);
        assert_eq!(first(&h), want, "{code:?}");
    }

    for _ in 0..10 {
        h.press(KeyCode::Down).await;
    }
    // Two rows a line.
    h.resize(80, 36).await;
    assert_eq!(first(&h), 10);
    // Its second row is part of the wide one.
    h.press(KeyCode::Down).await;
    assert!(inside(&h)[2].ends_with('|'));
    h.resize(120, 30).await;
    assert_eq!(first(&h), 10);
    h.press(KeyCode::End).await;
    assert_eq!(first(&h), 100 - (page - 6));
    h.resize(120, 36).await;
    assert_eq!(first(&h), 100 - page);

    // Another preview starts at the top.
    h.press(KeyCode::Esc).await;
    h.class(KeyClass::CtrlL).await;
    h.step_until(|h| h.app().look().unwrap().passage().is_some())
        .await;
    assert_eq!(first(&h), 0);
}

/// Each entry is one line, whose name keeps its end. A list that grows stays where it
/// is scrolled to.
#[tokio::test(start_paused = true)]
async fn a_list_is_a_line_an_entry_and_stays_where_it_is_as_it_grows() {
    let long = format!("{}/its-name", "d".repeat(80));
    let header = |name: &str, kind| tar_header(name.as_bytes(), 0, kind).to_vec();
    let mut tar = [
        header("etc/", b'5'),
        header("etc/link", b'2'),
        header("bell\u{7}", b'3'),
        header(&long, b'0'),
    ]
    .concat();
    tar.extend(tar_of(200));
    let etag = "e1";
    let (at, then) = (100_000, Then::Waits);
    let bytes = tar.clone();
    let reply = Reply::StopsAt {
        bytes,
        etag,
        at,
        then,
    };
    let mut h = opened(reply, 90, 24).await;
    let lines = inside(&h);
    let size = tar.len() as f64 / 1000.;
    let want = [
        &format!(
            "{size:.2} kB · 2026-01-02T03:04:06Z · tar · reading: 100 kB of {size:.2} kB · 67 files"
        ),
        "",
        "2021-05-07T22:56:00Z          folder  etc/",
        "2021-05-07T22:56:00Z            link  etc/link",
        "2021-05-07T22:56:00Z         special  bell\u{FFFD}",
        &format!(
            "2021-05-07T22:56:00Z             0 B  …{}/its-name",
            "d".repeat(40)
        ),
        "2021-05-07T22:56:00Z            1 kB  f/0",
    ];
    assert_eq!(lines[..want.len()], want);
    let hints = row(&h.drawn(), 22);
    assert!(
        hints.contains("↑↓ PgUp PgDn: scroll · Esc: back"),
        "{hints}"
    );

    h.press(KeyCode::PageDown).await;
    h.press(KeyCode::Down).await;
    let entry = |h: &Harness<_>| {
        let mut lines = inside(h).into_iter();
        lines.find(|line| line.is_empty());
        lines.next().unwrap()
    };
    let first = entry(&h);
    assert!(first.ends_with("  f/10"), "{first}");
    h.fixture.s3.objects.release.notify_waiters();
    h.step_until(|h| h.app().look().unwrap().entries().unwrap().len() == 204)
        .await;
    assert_eq!(entry(&h), first);
    h.resize(60, 30).await;
    assert!(entry(&h).ends_with("  f/10"));
    h.press(KeyCode::End).await;
    let last = inside(&h);
    assert!(last.last().unwrap().ends_with("  f/199"), "{last:?}");
}

/// The place is the one that was last scrolled to: no width on the way back takes the
/// text further from it.
#[tokio::test(start_paused = true)]
async fn a_long_line_is_where_it_was_after_every_width() {
    let line: String = (0..5_000).map(|i| format!("{i:05} ")).collect();
    let mut h = opened(text(&line), 80, 24).await;
    for _ in 0..8 {
        h.press(KeyCode::PageDown).await;
    }
    let shown = |h: &Harness<_>| inside(h).split_off(2);
    let was = shown(&h);
    let first = was[0].split(' ').nth(1).unwrap().to_owned();
    for width in (50..80).rev().chain(51..=80) {
        h.resize(width, 24).await;
        assert!(shown(&h)[..2].concat().contains(&first), "{width}");
    }
    assert_eq!(shown(&h), was);
    // A height that has room for all of the rest moves it, and only for as long.
    h.press(KeyCode::End).await;
    let was = shown(&h);
    h.resize(80, 40).await;
    assert_ne!(shown(&h)[0], was[0]);
    h.resize(80, 24).await;
    assert_eq!(shown(&h), was);
}

/// The marks' count has its room before Preview does, and Close before the key.
#[tokio::test(start_paused = true)]
async fn the_borders_words_never_overlap() {
    for width in (0..=100).chain([200]) {
        // A low terminal has only to draw.
        let low: &[u16] = match width {
            0 | 1 | 7 | 20 | 60 | 80 | 200 => &[0, 5, 8, 12],
            _ => &[],
        };
        for height in low.iter().copied().chain([24]) {
            let mut h = opened(text("one\ntwo"), 80, 24).await;
            h.resize(width, height).await;
            if height == 24 {
                let title = row(&h.drawn(), 3);
                assert_eq!(title.ends_with(" Close: Esc ┓"), width >= 20, "{title}");
                assert_eq!(title.contains("log "), width >= 8, "{title}");
            }
            h.press(KeyCode::Esc).await;
            h.resize(80, 24).await;
            h.mark("d/log").await;
            h.resize(width, height).await;
            if height < 24 {
                h.drawn();
                continue;
            }
            let bottom = row(&h.drawn(), 24 - 5);
            // The history has 40 columns of it.
            let there = width >= 40 + 36;
            assert_eq!(bottom.contains("━ Preview: Ctrl-L ┛"), there, "{bottom}");
            assert_eq!(
                bottom.contains(" 1 marked · 0 B ━"),
                width >= 40 + 19,
                "{bottom}"
            );
        }
    }

    // Beside what an open one offers. What has no room is left out whole.
    for (marked, beside) in [(false, 0), (true, 16)] {
        let mut h = opened(cut_tar(100_000, Then::Breaks), 80, 24).await;
        h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
            .await;
        if marked {
            h.press(KeyCode::Esc).await;
            h.mark("d/log").await;
            h.class(KeyClass::CtrlL).await;
            h.step_until(|h| {
                let look = h.app().look().unwrap();
                offers(look).read_on.is_some()
            })
            .await;
        }
        for width in 0..=100 {
            h.resize(width, 24).await;
            let bottom = row(&h.drawn(), 24 - 5);
            let count = bottom.contains(" 1 marked · 0 B ");
            assert_eq!(count, marked && width >= 18, "{bottom}");
            let download = bottom.ends_with("━ Download: d ━━┛");
            assert_eq!(download, width >= 18 + beside, "{bottom}");
            assert_eq!(bottom.contains("Download"), download, "{bottom}");
            let read_on = bottom.contains("━ List all (308.22 kB): Ctrl-R ━ Download");
            assert_eq!(read_on, width >= 49 + beside, "{bottom}");
            assert_eq!(bottom.contains("List"), read_on, "{bottom}");
            // The hints name what the border doesn't, whole, and nothing twice.
            let hints = row(&h.drawn(), 24 - 2);
            assert_eq!(hints.contains("Ctrl-R"), !read_on && width >= 8, "{hints}");
            let named = hints.contains("Ctrl-R: list all");
            assert_eq!(named, !read_on && width >= 18, "{hints}");
            assert!(
                !hints.contains('(') || hints.contains("(308.22 kB)"),
                "{hints}"
            );
            if download {
                assert!(!hints.contains("d: down"), "{hints}");
            } else {
                assert_eq!(hints.contains(" d"), width >= 22, "{hints}");
            }
        }
    }
}

/// On narrow terminals no key that works goes unnamed.
#[tokio::test(start_paused = true)]
async fn what_a_narrow_border_leaves_out_is_in_the_hints() {
    let mut h = opened(cut_tar(100_000, Then::Breaks), 80, 24).await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    let mut hints = async |width| {
        h.resize(width, 24).await;
        let hints = row(&h.drawn(), 24 - 2);
        hints.trim_matches(['│', ' ']).to_owned()
    };
    assert_eq!(hints(80).await, "↑↓ PgUp PgDn: scroll · Esc: back");
    assert_eq!(
        hints(48).await,
        "Ctrl-R: list all · ↑↓ PgUp PgDn: scroll · Esc:"
    );
    assert_eq!(hints(44).await, "Ctrl-R: list all · ↑↓ PgUp PgDn: scroll ·");
    assert_eq!(hints(30).await, "Ctrl-R: list all · ↑↓ PgUp P");
    h.press(KeyCode::Esc).await;
    h.mark("d/log").await;
    h.fixture.s3.objects.put("d/log", text("one"));
    h.class(KeyClass::CtrlL).await;
    h.step_until(|h| h.app().look().unwrap().passage().is_some())
        .await;
    h.resize(30, 24).await;
    let hints = row(&h.drawn(), 24 - 2);
    assert_eq!(hints, "│d: download · ↑↓ PgUp PgDn: │");
}

/// The names keep their room, and all begin in one column.
#[tokio::test(start_paused = true)]
async fn a_narrow_list_keeps_its_names() {
    let mut h = opened(cut_tar(100_000, Then::Breaks), 80, 24).await;
    h.step_until(|h| h.app().look().unwrap().entries().is_some())
        .await;
    for (width, want) in [
        (80, "2021-05-07T22:56:00Z            1 kB  f/0"),
        (60, "2021-05-07T22:56:00Z            1 kB  f/0"),
        (59, "2021-05-07            1 kB  f/0"),
        (50, "2021-05-07            1 kB  f/0"),
        (49, "            1 kB  f/0"),
        (44, "            1 kB  f/0"),
        (40, "            1 kB  f/0"),
        (39, "      1 kB  f/0"),
        (30, "      1 kB  f/0"),
    ] {
        h.resize(width, 24).await;
        let lines = inside(&h);
        assert!(lines.iter().any(|line| line == want), "{width}: {lines:?}");
    }
}
