//! Downloading: ARCHITECTURE.md § TUI § Downloading, one test per row of
//! its lifecycle table, with exhaustiveness guards over that table and over
//! the sheet's keys. Objects come from `FakeS3`, which answers by the
//! key's file name; every file goes to a temporary directory. On the paused
//! clock the progress frame fires only once nothing else can go on, file
//! writes included, so waiting for a condition by steps is enough.

use assert_fs::TempDir;

use super::*;
use crate::app::downloads::{DownloadEnd, DownloadOutcome, EntryDownload, SetOf};
use crate::app::driver::{DOUBLE_CLICK, Question, QuitBy, STOP_WAIT};
use crate::app::scroll::Wheel;
use crate::app::sheet::{
    About, Offer, PlannedSet, PreviewLine, Sheet, SheetOutcome, SheetSettings, StartRefusal, What,
    set_words,
};
use crate::app::status::{Age, QueryState, StatusLine};
use crate::cache::{Break, Cache};
use crate::download::fake::{Disk, DiskFault, names};
use crate::session::HistoryEntry;

impl<S: PageSource> Harness<S> {
    /// Until every notification sent by now has been read: on the paused
    /// clock a progress frame comes only once nothing else can go on.
    async fn until_read(&mut self) {
        for _ in 0..2 {
            while self.step().await.input != "progress" {}
        }
    }
}

fn whole(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("whole-{i}")).collect()
}

/// D1 and D7, and row 40 in every phase it can happen in.
#[tokio::test(start_paused = true)]
async fn download_from_the_matches_writes_the_files_and_shows_them_on_the_entry() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/sub/whole", "d/whole-1", "d/whole-2", "e/whole"];
    let mut h = Harness::sheet_on(&keys, "d/*", dir.path()).await;
    assert_eq!(h.sheet_value(Field::What), "all matches");
    assert_eq!(
        h.sheet_says()
            .split(" Overwrites")
            .next()
            .unwrap_or_default(),
        "2 objects · 0 B · 1 prefix left out"
    );
    assert!(h.hint_line().starts_with("Enter: download · "));
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-1", "whole-2"]);
    assert_eq!(std::fs::read(dir.path().join("whole-1")).unwrap(), b"whole");
    let to = dir.path().display();
    assert_eq!(
        h.says(),
        format!("saved all 2 files · 1 prefix left out · 0 B · to {to}")
    );
    assert_eq!(h.entry_line(), "✓ 3 matches · just now");

    // Away from the history the line is the query's again.
    h.focus_on(Focus::Results).await;
    assert!(h.says().starts_with("3 matches · "), "{}", h.says());

    for kind in [PhaseKind::Running, PhaseKind::Ending, PhaseKind::Ended] {
        let (mut p, _release) = Harness::in_phase(kind).await;
        p.type_text("x").await;
        p.backspaces(1).await;
        assert!(p.app().view().typing());
        let query = p.app().view().phase().id();
        p.press(KeyCode::Tab).await;
        p.press(KeyCode::Enter).await;
        assert!(p.app().sheet().is_some(), "{kind:?}");
        assert!(!p.app().view().typing(), "{kind:?}");
        assert_eq!(p.app().view().phase().id(), query, "{kind:?}");
        assert_eq!(phase(&p), format!("{kind:?}"));
    }
}

/// The sheet opens with the last started download's directory, paths and
/// flatten, and always on the matches.
#[tokio::test(start_paused = true)]
async fn the_next_sheet_keeps_all_but_what() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/a/whole", "d/b/whole"], "d/*/*", dir.path()).await;
    h.choose(Field::What, 1).await;
    h.choose(Field::Paths, 1).await;
    h.choose(Field::Flatten, 1).await;
    // Closing without a start keeps nothing.
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().focus(), Focus::Download);
    h.press(KeyCode::Enter).await;
    assert_eq!(h.sheet_value(Field::Paths), "from first glob");
    h.choose(Field::What, 1).await;
    assert_eq!(h.sheet_value(Field::What), "d/a/whole");
    h.choose(Field::Paths, 1).await;
    h.choose(Field::Flatten, 1).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["d-a-whole"]);
    assert!(h.says().starts_with("saved 1 file · 0 B"), "{}", h.says());
    h.press(KeyCode::Char('d')).await;
    let values = Field::ALL.map(|field| h.sheet_value(field));
    let to = dir.path().to_str().unwrap();
    assert_eq!(values, ["all matches", to, "absolute", "yes"]);
}

/// D3.
#[tokio::test(start_paused = true)]
async fn progress_shows_on_the_entry_while_a_body_is_held() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    assert_eq!(h.entry_line(), "↓ 1 of 2 files · 9 of 0 B");
    let to = dir.path().display();
    let says = format!("downloading 1 of 2 files · 9 of 0 B · to {to}");
    assert_eq!(h.says(), says);
    assert!(h.hint_line().contains("x: cancel download"));
    assert_eq!(h.step().await.input, "progress");
    assert_eq!(h.says(), says);
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
    assert!(h.says().starts_with("saved all 2 files"), "{}", h.says());
    assert!(!h.hint_line().contains("x: cancel"));
}

/// D4. The last key's path climbs out of the destination, so it is a failed
/// file, though its object could be fetched.
#[tokio::test(start_paused = true)]
async fn a_failed_file_is_counted_and_the_rest_are_saved() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/missing", "d/whole-1", "d/../whole-out"];
    let (mut h, _fake) = Harness::fake(&keys, 100);
    h.listed("d/**", &dir.path().join("in")).await;
    h.open_sheet().await;
    let refused = |line: &String| line.starts_with("refused: its local path contains");
    assert!(h.preview().iter().any(refused), "{:?}", h.preview());
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["in/whole-1"]);
    let says = h.says();
    let want = "saved 1 of 3 files · 2 failed: ";
    assert!(says.starts_with(want), "{says}");
    assert_eq!(h.entry_line(), "! 3 matches · just now");

    // A growing one still takes the matches found after the failures.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::growing_of("missing", dir.path()).await;
    h.until_read().await;
    assert_eq!(h.download(0).failed(), PARK_AT);
    assert_eq!(h.download(0).state_name(), "Growing");
    release.cancel();
    h.until_ended().await;
    let says = h.says();
    let want = "saved 0 of 10 files · 10 failed: ";
    assert!(says.starts_with(want), "{says}");
}

/// D5.
#[tokio::test(start_paused = true)]
async fn fail_fast_stops_the_download_at_the_first_failure() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/held-1", "d/missing"];
    let (mut h, _fake) =
        Harness::fake_with(&keys, 100, glob_options(10_000), ErrorPolicy::FailFast);
    h.listed("d/*", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.until_ended().await;
    let says = h.says();
    let want = "saved 0 of 2 files · --fail-fast: NoSuchKey, downloading s3://bucket/d/missing · ";
    assert!(says.starts_with(want), "{says}");
    assert_eq!(names(dir.path()), [""; 0]);
    assert_eq!(h.entry_line(), "! 2 matches · just now");
}

/// D6.
#[tokio::test(start_paused = true)]
async fn x_cancels_the_download_keeps_whole_files_and_leaves_no_partial_one() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    // A second download of the entry, and one of another entry.
    let again = TempDir::new().unwrap();
    h.destination(again.path());
    h.press(KeyCode::Char('d')).await;
    h.start().await;
    h.until_received(18).await;
    let other = TempDir::new().unwrap();
    h.listed("d/held*", other.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.until_received(4).await;
    h.press(KeyCode::Down).await;
    assert_eq!(h.selected_glob().as_deref(), Some("d/*"));
    h.press(KeyCode::Char('x')).await;
    h.step_until(|h| h.app().view().live_downloads() == 1).await;
    assert!(h.download(2).is_live(), "another entry's goes on");
    assert_eq!(names(dir.path()), ["whole-1"]);
    assert_eq!(names(again.path()), ["whole-1"]);
    // Both, which went to two directories.
    assert_eq!(h.says(), "saved 2 of 4 files · cancelled");
    let line = h.entry_line_of(1);
    assert_eq!(line, "✗ 2 matches · just now");

    // A growing one takes no more, and the listing goes on.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::growing_of("whole", dir.path()).await;
    h.press(KeyCode::Char('x')).await;
    assert_ne!(h.download(0).state_name(), "Growing");
    h.until_ended().await;
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 10);
    assert!(files(dir.path()).len() <= PARK_AT);
    assert!(h.says().contains(" · matches so far · "), "{}", h.says());
}

/// D8.
#[tokio::test(start_paused = true)]
async fn x_does_nothing_without_a_live_download() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/whole"], "d/*", dir.path()).await;
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::History).await;
    for downloaded in [false, true] {
        if downloaded {
            h.press(KeyCode::Char('d')).await;
            h.start().await;
            h.until_ended().await;
        }
        let before = (h.says(), h.entry_line());
        assert_eq!(h.press(KeyCode::Char('x')).await.flow, Flow::Continue);
        assert_eq!((h.says(), h.entry_line()), before);
        assert_eq!(h.app().focus(), Focus::History);
    }
}

/// D16.
#[tokio::test(start_paused = true)]
async fn a_download_that_ends_elsewhere_is_news_until_its_entry_is_looked_at() {
    let news = |words: &str, tone| Some((words.to_owned(), tone));
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    assert_eq!(h.news(), None, "the line is about it");
    h.focus_on(Focus::Results).await;
    assert_eq!(h.news(), news("downloading 1 of 2 files", Tone::Plain));
    h.search("d/w*").await;
    h.focus_history().await;
    h.press(KeyCode::Up).await;
    assert_eq!(h.selected_glob().as_deref(), Some("d/w*"));

    // Another entry's line has it too, until its own is selected.
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(h.app().focus(), Focus::History);
    assert_eq!(h.selected_glob().as_deref(), Some("d/w*"));
    assert_eq!(h.news(), news("saved 2 files", Tone::Plain));
    h.focus_on(Focus::Results).await;
    assert_eq!(h.news(), news("saved 2 files", Tone::Plain));
    h.focus_on(Focus::History).await;
    h.press(KeyCode::Down).await;
    assert!(h.says().starts_with("saved all 2 files · "), "{}", h.says());
    h.press(KeyCode::Up).await;
    assert_eq!(h.news(), None);

    let mut h = Harness::sheet_on(&["d/missing", "d/whole"], "d/*", dir.path()).await;
    h.start().await;
    h.focus_on(Focus::Results).await;
    h.until_ended().await;
    assert_eq!(h.news(), news("1 of 2 files not saved", Tone::Alert));
    h.focus_on(Focus::History).await;
    h.focus_on(Focus::Results).await;
    assert_eq!(h.news(), None);

    // The person knows of a cancel.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('x')).await;
    h.focus_on(Focus::Results).await;
    h.until_ended().await;
    assert_eq!(h.news(), None);
}

/// D16: a live download hides one that ended, which so is not shown yet.
#[tokio::test(start_paused = true)]
async fn a_second_download_hides_no_failure_of_the_first() {
    let not_saved = |words: &str| Some((words.to_owned(), Tone::Alert));
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/missing", "d/whole"], "d/*", dir.path()).await;
    h.start().await;
    h.focus_on(Focus::Results).await;
    h.until_ended().await;
    h.select_row("d/whole").await;
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    h.start().await;
    assert!(h.says().starts_with("downloading "), "{}", h.says());
    h.focus_on(Focus::Results).await;
    assert_eq!(h.app().view().live_downloads(), 1);
    // A failure comes before what is under way.
    assert_eq!(h.news(), not_saved("1 of 2 files not saved"));
    h.until_ended().await;
    assert_eq!(h.news(), not_saved("1 of 3 files not saved"));
    assert_eq!(h.entry_line(), "! 2 matches · just now");
    h.focus_on(Focus::History).await;
    let reason = "saved 2 of 3 files · 1 failed: NoSuchKey, downloading ";
    assert!(h.says().starts_with(reason), "{}", h.says());

    // Two at once, that end in either order while the person is elsewhere.
    let mut h = Harness::sheet_on(&["d/missing", "d/whole"], "d/*", dir.path()).await;
    h.start().await;
    h.focus_on(Focus::Results).await;
    h.select_row("d/whole").await;
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    h.start().await;
    assert_eq!(h.app().view().live_downloads(), 2);
    h.focus_on(Focus::Results).await;
    h.until_ended().await;
    assert_eq!(h.news(), not_saved("1 of 3 files not saved"));
    h.focus_on(Focus::History).await;
    assert!(h.says().starts_with(reason), "{}", h.says());

    // All matches and one row again: together they are not all of anything.
    let mut h = Harness::sheet_on(&["d/whole-1", "d/whole-2"], "d/*", dir.path()).await;
    h.start().await;
    h.focus_on(Focus::Results).await;
    h.until_ended().await;
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    h.start().await;
    h.until_ended().await;
    assert!(h.says().starts_with("saved 3 files · "), "{}", h.says());
}

/// D17: neither an input nor `q`'s question takes the reason away.
#[tokio::test(start_paused = true)]
async fn what_the_person_reads_stays_until_they_leave_it() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/missing", "d/whole", "e/held"];
    let mut h = Harness::sheet_on(&keys, "e/*", dir.path()).await;
    h.start().await;
    h.search("d/*").await;
    // Two of `d/*`, the failure the older.
    h.open_sheet().await;
    h.start().await;
    h.focus_on(Focus::Results).await;
    h.select_row("d/whole").await;
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    h.start().await;
    h.step_until(|h| h.app().view().live_downloads() == 1).await;
    let reads = h.says();
    let reason = "saved 2 of 3 files · 1 failed: NoSuchKey, downloading ";
    assert!(reads.starts_with(reason), "{reads}");
    h.press(KeyCode::Char('q')).await;
    assert!(h.says().contains("q again"), "{}", h.says());
    h.press(KeyCode::Esc).await;
    assert_eq!(h.says(), reads);

    // Off it and back, there is only the newest.
    h.press(KeyCode::Down).await;
    assert_eq!(h.selected_glob().as_deref(), Some("e/*"));
    h.press(KeyCode::Up).await;
    assert!(h.says().starts_with("saved 1 file · "), "{}", h.says());
    assert_eq!(h.entry_line(), "✓ 2 matches · just now");

    // Another start from the entry leaves what it said, too.
    for _ in 0..2 {
        h.press(KeyCode::Char('d')).await;
        h.start().await;
        h.step_until(|h| h.app().view().live_downloads() == 1).await;
        let one = "saved 1 of 2 files · 1 failed: ";
        assert!(h.says().starts_with(one), "{}", h.says());
    }
}

/// Both answers to `q`'s question that stay leave a download its later
/// matches, which a new glob would end (D15).
#[tokio::test(start_paused = true)]
async fn n_and_esc_stay_and_change_nothing() {
    let dir = TempDir::new().unwrap();
    let (mut h, _release) = Harness::growing_of("whole", dir.path()).await;
    let shift_n = Key::new(KeyCode::Char('N'), Modifiers::SHIFT);
    for key in [plain(KeyCode::Char('n')), shift_n, plain(KeyCode::Esc)] {
        h.press(KeyCode::Char('q')).await;
        assert_eq!(
            h.says(),
            "1 download running · q again: stop it and quit · Esc or n: stay"
        );
        h.send_key(key);
        assert_eq!(h.step().await.flow, Flow::Continue);
        assert!(h.says().starts_with("downloading "), "{}", h.says());
        assert_eq!(h.app().pattern().value(), "p/**", "{key:?}");
        assert_eq!(h.app().focus(), Focus::History);
        assert_eq!(h.download(0).state_name(), "Growing");
    }
}

/// Closing the app's window beside `q`, by what is asked when it comes: with a
/// question from either, each says yes. `None` is that the app quits.
#[tokio::test(start_paused = true)]
async fn closing_the_window_asks_what_q_asks() {
    const BY_Q: Question = Question::Quit(QuitBy::Key);
    const BY_CLOSING: Question = Question::Quit(QuitBy::Window);
    let key = |c| Input::Key {
        key: plain(KeyCode::Char(c)),
        held: Held::No,
        selected: Selected::Nothing,
    };
    for (asked, q, closing) in [
        (None, Some(BY_Q), Some(BY_CLOSING)),
        (Some(Question::ClearMarks), Some(BY_Q), Some(BY_CLOSING)),
        (Some(Question::Leave), Some(BY_Q), Some(BY_CLOSING)),
        (Some(BY_Q), None, None),
        (Some(BY_CLOSING), None, None),
    ] {
        for (input, want) in [(key('q'), q), (Input::Close, closing)] {
            let name = format!("{} with {asked:?}", input_name(&input));
            let dir = TempDir::new().unwrap();
            let mut h = Harness::half_saved(dir.path()).await;
            h.mark("d/whole-1").await;
            match asked {
                None => {}
                Some(Question::ClearMarks) => {
                    h.press(KeyCode::Esc).await;
                }
                Some(Question::Leave) => {
                    h.class(KeyClass::CtrlO).await;
                }
                Some(BY_Q) => {
                    h.press(KeyCode::Char('q')).await;
                }
                Some(BY_CLOSING) => assert_eq!(h.feed(Input::Close), Flow::Continue),
            }
            assert_eq!(h.app().view().asked(), asked, "{name}");
            tokio::time::advance(DOUBLE_CLICK).await;
            let flow = h.feed(input);
            match want {
                None => assert_eq!(flow, Flow::Quit, "{name}"),
                Some(_) => {
                    assert_eq!(flow, Flow::Continue, "{name}");
                    assert_eq!(h.app().view().asked(), want, "{name}");
                    assert_eq!(h.app().view().marks().total().objects, 1, "{name}");
                }
            }
        }
    }

    // The question goes with the last download, and then there is none to ask.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.feed(Input::Close);
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(h.app().view().asked(), None);
    assert_eq!(h.feed(Input::Close), Flow::Quit);
}

/// The act that asked goes on by itself, and answers nothing: a key held down,
/// and a double click on the close button.
#[tokio::test(start_paused = true)]
async fn no_question_is_answered_by_the_act_that_asked_it() {
    let press = |code, held| Input::Key {
        key: plain(code),
        held,
        selected: Selected::Nothing,
    };
    let (q, n) = (KeyCode::Char('q'), KeyCode::Char('n'));
    let by_q = Some(Question::Quit(QuitBy::Key));
    let by_closing = Some(Question::Quit(QuitBy::Window));

    // The key that asked, and any other that is still down.
    for (asks, asked, repeats) in [
        (press(q, Held::No), by_q, q),
        (
            press(KeyCode::Esc, Held::No),
            Some(Question::ClearMarks),
            KeyCode::Esc,
        ),
        (Input::Close, by_closing, KeyCode::Char('y')),
        (Input::Close, by_closing, q),
        (Input::Close, by_closing, KeyCode::Down),
    ] {
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        h.mark("d/whole-1").await;
        assert_eq!(h.feed(asks), Flow::Continue);
        for _ in 0..30 {
            assert_eq!(h.feed(press(repeats, Held::Yes)), Flow::Continue);
            assert_eq!(h.app().view().asked(), asked, "held {repeats:?}");
            tokio::time::advance(Duration::from_millis(30)).await;
        }
        assert_eq!(h.app().view().marks().total().objects, 1);
    }

    // The press that answered: its repeats type nothing, close no sheet and ask
    // nothing. The next press is as ever.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('d')).await;
    for code in [n, KeyCode::Esc] {
        h.feed(Input::Close);
        h.feed(press(code, Held::No));
        h.feed(press(code, Held::Yes));
        assert_eq!(h.app().view().asked(), None);
        assert!(h.app().sheet().is_some(), "held {code:?}");
    }
    h.feed(press(KeyCode::Esc, Held::No));
    assert!(h.app().sheet().is_none());
    // With no question about, a held key does what it does each time.
    h.focus_on(Focus::Pattern).await;
    h.feed(press(n, Held::No));
    h.feed(press(n, Held::Yes));
    assert_eq!(h.app().pattern().value(), "d/*nn");

    // `q` is another act than closing, and so says yes at once.
    for (asks, closes_at) in [
        (Input::Close, DOUBLE_CLICK),
        (press(q, Held::No), DOUBLE_CLICK),
    ] {
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        assert_eq!(h.feed(asks), Flow::Continue);
        let asked = h.app().view().asked();
        tokio::time::advance(closes_at - Duration::from_millis(1)).await;
        assert_eq!(h.feed(Input::Close), Flow::Continue);
        assert_eq!(h.app().view().asked(), asked);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(h.feed(Input::Close), Flow::Quit);
    }
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.feed(Input::Close);
    assert_eq!(h.feed(press(q, Held::No)), Flow::Quit);
}

/// A question names its own keys, and Esc and typing don't do what the hints
/// would say.
#[tokio::test(start_paused = true)]
async fn a_question_takes_the_hints_away() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.mark("d/whole-1").await;
    for sheet in [false, true] {
        if sheet {
            h.press(KeyCode::Char('d')).await;
        }
        let hints = h.hint_line();
        assert_ne!(hints, "");
        h.feed(Input::Close);
        assert_eq!(h.hint_line(), "");
        h.press(KeyCode::Char('n')).await;
        assert_eq!(h.hint_line(), hints);
    }
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().asked(), Some(Question::ClearMarks));
    assert_eq!(h.hint_line(), "");
}

/// A window can be closed with a text in use, where `q` is typed: `y` answers
/// that question there, `n` and Esc withdraw it, and none of them does what it
/// does as ever.
#[tokio::test(start_paused = true)]
async fn closings_question_is_answered_in_a_text_and_under_the_sheet() {
    for sheet in [false, true] {
        for (code, want) in [
            (KeyCode::Char('y'), Some(Flow::Quit)),
            (KeyCode::Char('Y'), Some(Flow::Quit)),
            (KeyCode::Char('n'), Some(Flow::Continue)),
            (KeyCode::Esc, Some(Flow::Continue)),
            // Text, here and in the sheet's To.
            (KeyCode::Char('q'), None),
        ] {
            let dir = TempDir::new().unwrap();
            let mut h = Harness::half_saved(dir.path()).await;
            h.focus_on(Focus::Pattern).await;
            if sheet {
                h.press(KeyCode::Tab).await;
                h.press(KeyCode::Enter).await;
                h.press(KeyCode::Down).await;
            }
            let text = |h: &Harness<_>| match h.app().sheet() {
                Some(_) => h.sheet_value(Field::To),
                None => h.app().pattern().value().to_owned(),
            };
            let before = text(&h);
            assert_eq!(h.feed(Input::Close), Flow::Continue);
            // An answer isn't left to a platform to type.
            let answers = want.is_some();
            assert_eq!(h.app().types_in_box(&plain(code)), !answers, "{code:?}");
            h.send_key(plain(code));
            let flow = h.step().await.flow;
            assert_eq!(flow, want.unwrap_or(Flow::Continue), "{code:?}");
            assert_eq!(h.app().sheet().is_some(), sheet, "{code:?}");
            assert_eq!(text(&h) == before, answers, "{code:?}");
            assert_eq!(h.app().view().asked(), None, "{code:?}");
        }
    }

    // `q`'s own question doesn't name `y`, so there it is text.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('q')).await;
    h.send_key(plain(KeyCode::Char('y')));
    assert_eq!(h.step().await.flow, Flow::Continue);
    assert_eq!(h.app().pattern().value(), "d/*y");
}

/// D9.
#[tokio::test(start_paused = true)]
async fn a_new_query_leaves_the_download_running() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('r')).await;
    h.run_to_end().await;
    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    h.list("d/w*").await;
    h.step_until(Harness::settled).await;
    assert_eq!(h.app().view().live_downloads(), 1);
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
    let line = h.entry_line_of(1);
    assert_eq!(line, "✓ 2 matches · just now");
}

/// D9: no later match joins a set taken while the query listed.
#[tokio::test(start_paused = true)]
async fn matches_so_far_are_the_matches_at_enter() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
    h.open_sheet().await;
    assert_eq!(h.sheet_value(Field::What), "matches so far");
    assert!(h.sheet_says().contains("5 objects · 0 B · still"));
    h.start().await;
    release.cancel();
    h.run_to_end().await;
    h.until_ended().await;
    assert_eq!(h.row_keys().len(), 10);
    assert_eq!(files(dir.path()), whole(0..5));
    let says = h.says();
    assert!(says.starts_with("saved 5 files · matches so far"), "{says}");
    assert_eq!(h.entry_line(), "! 10 matches · just now");
}

/// D10. The cache never answers, so a re-run after the object is deleted
/// matches nothing.
#[tokio::test(start_paused = true)]
async fn an_entry_with_a_download_survives_a_rerun_that_matches_nothing() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/held-1", "d/held-2", "e/whole"].map(str::to_owned);
    let fake = FakeKeyspace::new(keys, 100);
    let source = fake.clone();
    let mut h = Harness::with_cache(
        "bkt",
        |clock| Cache::with_break(source, clock, Break::NeverAnswer),
        "",
        glob_options(10_000),
        ErrorPolicy::KeepGoing,
    );
    h.listed("d/held-2", dir.path()).await;
    h.listed("d/held-1", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    for (key, keeps) in [("d/held-2", false), ("d/held-1", true)] {
        fake.remove(key);
        h.focus_on(Focus::Pattern).await;
        h.clear_line().await;
        h.list(key).await;
        assert_eq!(h.row_keys(), [""; 0], "{key}");
        h.clear_line().await;
        h.list("e/*").await;
        h.step_until(Harness::settled).await;
        let shown = h.history().iter().any(|(glob, _)| *glob == key);
        assert_eq!(shown, keeps, "{key}");
    }
    h.focus_history().await;
    h.press(KeyCode::End).await;
    assert_eq!(h.selected_glob().as_deref(), Some("d/held-1"));
    h.until_received(4).await;
    h.press(KeyCode::Char('x')).await;
    h.until_ended().await;
    assert!(h.says().contains("cancelled"), "{}", h.says());
}

/// D11 on a disk that hangs, on `main`'s kind of runtime with one worker: a
/// download blocked in any of its filesystem calls stops neither the timers
/// nor the stop's bound. The real clock, since a paused one stands still
/// while such a call blocks; so this takes [`STOP_WAIT`].
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/a/whole", "d/b/whole", "d/c/whole", "d/e/held"];
    let mut h = Harness::sheet_on(&keys, "d/**", dir.path()).await;
    let mut faults = [
        (Disk::MakeDir, "a"),
        (Disk::Create, "b"),
        (Disk::Persist, "c"),
        (Disk::Remove, "e"),
    ]
    .map(|(call, sub)| DiskFault::hold(call, &dir.path().join(sub)));
    h.start().await;
    for fault in &mut faults[..3] {
        fault.reached().await;
    }
    let held = |faults: &[DiskFault]| faults.iter().all(DiskFault::is_held);
    assert!(held(&faults), "one call waited for another");
    // `c`'s body and the first chunk of `e`'s, read on the progress timer.
    h.until_received(9).await;
    // Typing searches, after the debounce.
    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    h.list("d/a/*").await;
    assert_eq!(h.row_keys(), ["d/a/whole"]);

    h.driver_mut().close().await;
    faults[3].reached().await;
    assert!(held(&faults), "the stop waited past its bound");

    let run = h.download(0).live_run().unwrap().clone();
    assert!(!run.is_over());
    drop(faults);
    run.drained().await;
    // The rename had begun, so its file is whole; the rest left nothing.
    assert_eq!(files(dir.path()), ["c/whole"]);
    assert_eq!(std::fs::read(dir.path().join("c/whole")).unwrap(), b"whole");
}

/// D11's bound, over all the downloads together.
#[tokio::test(start_paused = true)]
async fn a_stop_that_cannot_drain_returns_after_the_bound() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('d')).await;
    h.start().await;
    let stuck = [0, 1].map(|i| h.hold_download(i));
    let start = Instant::now();
    h.driver_mut().close().await;
    assert_eq!(start.elapsed(), STOP_WAIT);
    drop(stuck);
}

/// D11 for an app that waits for the files with its driver gone.
#[tokio::test(start_paused = true)]
async fn a_stop_cancels_at_once_and_needs_no_driver() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let run = h.download(0).live_run().unwrap().clone();
    let stopped = h.driver_mut().close();
    tokio::time::timeout(STOP_WAIT, run.drained())
        .await
        .expect("cancelled before the future is polled");
    drop(h);
    stopped.await;
    assert_eq!(names(dir.path()), ["whole-1"]);
}

/// D12.
#[tokio::test(start_paused = true)]
async fn a_panicking_download_is_lost_and_the_rest_are_saved() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/panics", "d/whole-1"], "d/*", dir.path()).await;
    h.start().await;
    h.until_received(9).await;
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(names(dir.path()), ["whole-1"]);
    let says = h.says();
    assert!(says.starts_with("saved 1 of 2 files · 1 lost: "), "{says}");
    assert_eq!(h.entry_line(), "! 2 matches · just now");

    // A growing one still takes the matches found after the panic.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::growing_of("panics", dir.path()).await;
    h.until_received(20).await;
    h.fixture().s3.release.notify_one();
    h.until_read().await;
    let lost = h.download(0).live_run().unwrap().end().into_parts().1;
    assert_eq!(lost.len(), 1, "{lost:?}");
    assert_eq!(h.download(0).state_name(), "Growing");
    release.cancel();
    while h.app().view().live_downloads() > 0 {
        h.fixture().s3.release.notify_one();
        h.step().await;
    }
    assert_eq!(names(dir.path()), [""; 0]);
    let says = h.says();
    assert!(
        says.starts_with("saved 0 of 10 files · 10 lost: "),
        "{says}"
    );
}

/// D13, and D14 for a listing that completes.
#[tokio::test(start_paused = true)]
async fn all_with_later_matches_saves_what_the_listing_finds_after_the_start() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::growing_of("whole", dir.path()).await;
    h.step_until(|h| {
        h.says()
            .starts_with("downloading 5 of 5+ files · still listing")
    })
    .await;
    assert_eq!(h.entry_line(), "↓ 5 of 5+ files · 25 of 0+ B");
    release.cancel();
    h.until_ended().await;
    assert_eq!(files(dir.path()), whole(0..10));
    // Ten files were counted, so none was taken twice.
    let says = h.says();
    assert!(says.starts_with("saved all 10 files · 0 B"), "{says}");
}

/// D14: a listing that ends short, for a set that grew and for one taken
/// after the end.
#[tokio::test(start_paused = true)]
async fn an_incomplete_listing_never_reports_all() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Short {
        Failed,
        AtTheLimit,
    }
    for short in [Short::Failed, Short::AtTheLimit] {
        for later in [true, false] {
            let case = format!("{short:?} {later}");
            let dir = TempDir::new().unwrap();
            // The stopped scan's own matches are sent, prefixes among them.
            let keys = ["a/x", "b/x", "c/x", "whole-0", "whole-1"];
            let (mut h, glob) = match short {
                Short::Failed => {
                    let keys: Vec<String> = whole(0..10).iter().map(|k| format!("p/{k}")).collect();
                    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
                    let (h, fake) = Harness::fake(&keys, 1);
                    fake.fail_page("p/", None, None, 7);
                    (h, "p/**")
                }
                Short::AtTheLimit => {
                    let options = glob_options(2);
                    let h = Harness::fake_with(&keys, 100, options, ErrorPolicy::KeepGoing).0;
                    (h, "*{/,}*")
                }
            };
            h.destination(dir.path());
            h.type_text(glob).await;
            h.press(KeyCode::Enter).await;
            if later {
                h.step_until(|h| !h.row_keys().is_empty()).await;
                assert_eq!(phase(&h), "Running", "{case}");
                h.open_sheet().await;
                h.press(KeyCode::Right).await;
                h.start().await;
                assert_eq!(h.download(0).state_name(), "Growing", "{case}");
                h.step_until(|h| phase(h) == "Ended").await;
            } else {
                h.run_to_end().await;
                h.open_sheet().await;
                assert_eq!(h.sheet_value(Field::What), "matches found", "{case}");
                assert!(h.sheet_says().contains("listing incomplete"), "{case}");
                h.start().await;
            }
            h.until_ended().await;
            let found = h.row_keys().iter().filter(|k| !k.ends_with('/')).count();
            assert!(found > 0 && found < 10, "{case}: {found}");
            assert_eq!(files(dir.path()).len(), found, "{case}");
            let s = if found == 1 { "" } else { "s" };
            let want = format!("saved {found} file{s} · listing incomplete · ");
            assert!(h.says().starts_with(&want), "{case}: {}", h.says());
            assert!(h.entry_line().starts_with("! "), "{case}");
        }
    }
}

/// D15, for every way the current query is replaced.
#[tokio::test(start_paused = true)]
async fn a_new_glob_ends_the_later_matches_and_the_result_says_so() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum By {
        Typing,
        Enter,
        Pick,
        Recall,
        Rerun,
        RaisedLimit,
        EmptiedPattern,
    }
    for by in [
        By::Typing,
        By::Enter,
        By::Pick,
        By::Recall,
        By::Rerun,
        By::RaisedLimit,
        By::EmptiedPattern,
    ] {
        let dir = TempDir::new().unwrap();
        let (mut h, release) = Harness::growing_of("whole", dir.path()).await;
        match by {
            By::Typing => {
                h.focus_on(Focus::Pattern).await;
                h.type_text("0").await;
                assert_eq!(h.download(0).state_name(), "Growing", "not yet issued");
                h.step_until(|h| !h.app().view().typing()).await;
            }
            By::Enter => {
                h.focus_on(Focus::Pattern).await;
                h.press(KeyCode::Enter).await;
            }
            By::Pick => {
                h.focus_on(Focus::Results).await;
                h.press(KeyCode::Tab).await;
            }
            // Recalling the running query's own glob issues nothing, so
            // the box holds another first.
            By::Recall => {
                h.press(KeyCode::Enter).await;
                h.type_text("0").await;
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Enter).await;
                h.step_until(|h| !h.app().view().typing()).await;
                assert_eq!(h.download(0).state_name(), "Growing", "the same glob");
                h.type_text("0").await;
                h.step_until(|h| !h.app().view().typing()).await;
            }
            By::Rerun => {
                h.press(KeyCode::Char('r')).await;
            }
            By::RaisedLimit => {
                let hit = PrefixLimit::at(small(2), "*", 5);
                h.feed(Input::Query(QueryEvent::LimitReached(hit)));
                h.focus_on(Focus::Limit).await;
                h.press(KeyCode::Enter).await;
            }
            By::EmptiedPattern => {
                h.focus_on(Focus::Pattern).await;
                h.clear_line().await;
                assert_eq!(phase(&h), "Idle");
            }
        }
        assert_ne!(h.download(0).state_name(), "Growing", "{by:?}");
        release.cancel();
        h.until_ended().await;
        h.step_until(Harness::settled).await;
        assert_eq!(files(dir.path()), whole(0..5), "{by:?}");
        h.focus_on(Focus::History).await;
        h.press(KeyCode::End).await;
        assert_eq!(h.selected_glob().as_deref(), Some("p/**"), "{by:?}");
        let says = h.says();
        let want = "saved 5 files · listing stopped early · ";
        assert!(says.starts_with(want), "{by:?}: {says}");
    }
}

/// `x` after the last task has ended, with its failure not yet read: the
/// cancel stopped nothing, so the failure is what the result says.
#[tokio::test(start_paused = true)]
async fn a_failure_read_after_a_late_cancel_is_some_failed() {
    for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
        let dir = TempDir::new().unwrap();
        let (mut h, _fake) = Harness::fake_with(&["d/missing"], 100, glob_options(9), policy);
        h.listed("d/*", dir.path()).await;
        h.open_sheet().await;
        h.start().await;
        h.download(0).live_run().unwrap().drained().await;
        h.press(KeyCode::Char('x')).await;
        assert_eq!(h.app().view().live_downloads(), 1, "not yet read");
        h.until_ended().await;
        let says = h.says();
        let want = "saved 0 of 1 file · 1 failed: ";
        assert!(says.starts_with(want), "{policy:?}: {says}");
    }
}

/// Row 39, in every phase and within the debounce, and after Enter picked a
/// match: the rows still on screen are the earlier query's.
#[tokio::test(start_paused = true)]
async fn opening_the_sheet_issues_the_pattern_in_the_box() {
    for kind in PHASES {
        let (mut h, _release) = Harness::in_phase(kind).await;
        let old = h.app().view().phase().id();
        h.clear_line().await;
        // A glob of its own, so that nothing on screen matches it.
        h.type_text("p/09?").await;
        assert!(h.app().view().typing());
        h.press(KeyCode::Tab).await;
        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().view().phase().pattern(), Some("p/09?"), "{kind:?}");
        assert_ne!(h.app().view().phase().id(), old, "{kind:?}");
        assert_eq!(phase(&h), "Running", "{kind:?}");
        assert!(!h.app().view().typing(), "{kind:?}");
        assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    }

    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.list("foo/*").await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().pattern().value(), "foo/a");
    assert_eq!(h.row_keys().len(), 3);
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    h.step_until(|h| plan_refusal(h).is_none()).await;
    assert_eq!(h.preview().len(), 1);
}

/// The paths of a sheet on three objects and one that can't be written, for
/// each number of lines.
#[tokio::test(start_paused = true)]
async fn the_preview_counts_what_its_room_leaves_out() {
    let keys = ["d/../x", "d/a", "d/b"];
    let h = Harness::sheet_on(&keys, "d/**", ".".as_ref()).await;
    let preview = |room| {
        let plan = sheet::plan(h.app().sheet().unwrap(), h.app().view()).unwrap();
        plan.preview(room)
    };
    for (room, lines, more) in [
        (0, 0, None),
        (1, 0, Some(3)),
        (2, 1, Some(2)),
        (3, 3, None),
        (4, 3, None),
    ] {
        let got = preview(room);
        assert_eq!((got.lines.len(), got.more), (lines, more), "room {room}");
    }
    // A path keeps the file name at its end; a refusal has none.
    let all = preview(3).lines;
    let kept: Vec<bool> = all.iter().map(PreviewLine::keeps_end).collect();
    assert_eq!(kept, [false, true, true]);
    assert_eq!([all[1].words(), all[2].words()], ["a", "b"], "with no ./");
}

#[test]
fn a_destination_is_a_path_with_the_home_directory_expanded() {
    let home = std::env::home_dir().unwrap();
    for (text, want) in [
        ("", None),
        ("  ", None),
        (".", Some(".".into())),
        ("out dir/x", Some("out dir/x".into())),
        ("~", Some(home.clone())),
        ("~/x/y", Some(home.join("x/y"))),
        ("~x", Some("~x".into())),
        ("a/~", Some("a/~".into())),
    ] {
        assert_eq!(sheet::destination(text), want, "{text:?}");
    }
}

/// A list that is moved in pixels tells the core afterwards, so it is refused
/// here as well as by whatever covers the list.
#[tokio::test(start_paused = true)]
async fn a_list_can_be_scrolled_to_a_row_but_not_under_the_sheet() {
    let mut h = Harness::listing(&["a/1", "a/2", "a/3", "a/4"], "a/*").await;
    h.feed(Input::Viewport(Viewport {
        results: 2,
        history: 2,
        count_line: false,
    }));
    let pane = Pane::Results;
    for (first, offset) in [(1, 1), (9, 3)] {
        h.feed(Input::ScrolledTo {
            pane,
            first,
            whole: 2,
        });
        let scroll = h.app().view().scroll(pane);
        assert_eq!((scroll.offset(), scroll.selected()), (offset, 0));
    }
    // Row 1 is the second of the two that there is room for, and its foot is
    // cut off. A tick doesn't make it whole.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Down).await;
    for (whole, off) in [(2, false), (1, true)] {
        h.feed(Input::ScrolledTo {
            pane,
            first: 0,
            whole,
        });
        h.feed(Input::Tick);
        let scroll = h.app().view().scroll(pane);
        assert_eq!((scroll.selected(), scroll.off_screen()), (1, off));
    }
    h.feed(Input::ScrolledTo {
        pane,
        first: 3,
        whole: 1,
    });
    h.open_sheet().await;
    h.feed(Input::ScrolledTo {
        pane,
        first: 0,
        whole: 2,
    });
    assert_eq!(h.app().view().scroll(pane).offset(), 3);
}

/// The words change with the listing and the choice doesn't.
#[tokio::test(start_paused = true)]
async fn a_listing_that_ends_under_the_sheet_keeps_the_choice() {
    for (rights, before, after, files_saved) in [
        (0, "matches so far", "all matches", 10),
        (1, "all, with later matches", "all matches", 10),
        (2, "p/whole-0", "p/whole-0", 1),
    ] {
        let dir = TempDir::new().unwrap();
        let (mut h, release) =
            Harness::five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
        h.open_sheet().await;
        h.choose(Field::What, rights).await;
        assert_eq!(h.sheet_value(Field::What), before);
        release.cancel();
        h.run_to_end().await;
        assert_eq!(h.sheet_value(Field::What), after);
        h.start().await;
        h.until_ended().await;
        assert_eq!(files(dir.path()).len(), files_saved);
    }
}

fn planned_sets() -> Vec<PlannedSet> {
    let mut sets: Vec<PlannedSet> = SETS.into_iter().map(PlannedSet::Fixed).collect();
    sets.push(PlannedSet::Growing);
    sets
}

/// Row 41, in every phase.
#[tokio::test(start_paused = true)]
async fn d_in_the_history_downloads_that_entry() {
    for kind in PHASES {
        let (mut h, _release) = Harness::with_history(kind).await;
        h.focus_history().await;
        let glob = h.selected_glob().unwrap();
        let query = h.app().view().phase().id();
        h.press(KeyCode::Char('d')).await;
        assert!(h.app().sheet().is_some(), "{kind:?}");
        assert_eq!(h.app().pattern().value(), glob, "{kind:?}");
        assert_eq!(h.app().view().phase().pattern(), Some(glob.as_str()));
        let same = h.app().view().phase().id() == query;
        assert_eq!(same, kind != PhaseKind::Idle, "{kind:?}");
    }

    let dir = TempDir::new().unwrap();
    let (mut h, _fake) = Harness::fake(&["a/whole-a", "b/whole-b"], 100);
    h.listed("a/*", dir.path()).await;
    h.listed("b/*", dir.path()).await;
    h.focus_history().await;
    h.press(KeyCode::Down).await;
    h.press(KeyCode::Char('d')).await;
    h.step_until(|h| plan_refusal(h).is_none()).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-a"]);
    assert_eq!(h.selected_glob().as_deref(), Some("a/*"));
}

const OUTCOMES: [DownloadOutcome; 5] = [
    DownloadOutcome::Saved,
    DownloadOutcome::SomeFailed,
    DownloadOutcome::StoppedAtFailure,
    DownloadOutcome::NoAnswer,
    DownloadOutcome::Cancelled,
];

const SETS: [SetOf; 6] = [
    SetOf::Whole,
    SetOf::SoFar,
    SetOf::Incomplete,
    SetOf::ListingStopped,
    SetOf::Row,
    SetOf::Marked,
];

fn said(download: &EntryDownload, width: usize) -> String {
    let line = StatusLine {
        state: QueryState::Download(download.clone()),
        news: None,
        cache_bytes: 0,
        age: Age::NotListed,
    };
    let StatusWords { left, right } = status::words(&line, &Chars(1), width);
    assert_eq!(right, [], "the download takes the whole line");
    left.words
}

/// What an ended download of 42 objects must say at any width.
fn must_say(outcome: DownloadOutcome, set: SetOf, lost: bool) -> Vec<&'static str> {
    let mut must = vec![match (outcome, set) {
        (DownloadOutcome::Saved, SetOf::Whole) => "saved all 42 files",
        (DownloadOutcome::Saved, SetOf::Marked) => "saved 42 marked files",
        (_, SetOf::Marked) => "saved 40 of 42 marked files",
        (DownloadOutcome::Saved, _) => "saved 42 files",
        (DownloadOutcome::SomeFailed, _) => "saved 40 of 42 files",
        (
            DownloadOutcome::StoppedAtFailure
            | DownloadOutcome::NoAnswer
            | DownloadOutcome::Cancelled,
            _,
        ) => "saved 40 of 42 files",
    }];
    must.extend(match set {
        SetOf::Whole | SetOf::Row | SetOf::Marked => None,
        SetOf::SoFar => Some("matches so far"),
        SetOf::Incomplete => Some("listing incomplete"),
        SetOf::ListingStopped => Some("listing stopped early"),
    });
    must.extend(match outcome {
        DownloadOutcome::Saved => None,
        DownloadOutcome::SomeFailed => Some("2 failed"),
        DownloadOutcome::StoppedAtFailure => Some("--fail-fast"),
        DownloadOutcome::NoAnswer => Some("no answer for 3.5 min"),
        DownloadOutcome::Cancelled => Some("cancelled"),
    });
    must.extend(lost.then_some("1 lost"));
    must
}

#[test]
fn every_download_has_words() {
    let entry = |end: DownloadEnd, prefixes| EntryDownload::Ended {
        files: if end.outcome == DownloadOutcome::Saved {
            42
        } else {
            40
        },
        bytes: 142_800_000,
        failed: 2,
        first_error: Some(format!("downloading s3://bucket/{}: gone", "k".repeat(80))),
        total: Matched {
            objects: 42,
            prefixes,
            bytes: 142_800_000,
        },
        end,
        to: Some("out".into()),
    };
    for outcome in OUTCOMES {
        for set in SETS {
            for lost in [false, true] {
                for prefixes in [0, 3] {
                    let case = format!("{outcome:?} {set:?} {lost} {prefixes}");
                    if lost && outcome == DownloadOutcome::Saved {
                        // Unreachable: `DownloadOutcome::of` gives `SomeFailed`.
                        continue;
                    }
                    let end = DownloadEnd {
                        outcome,
                        set,
                        lost: if lost {
                            vec![Lost::Download("d/x".to_owned())]
                        } else {
                            Vec::new()
                        },
                    };
                    let entry = entry(end, prefixes);
                    let wide = said(&entry, 400);
                    let narrow = said(&entry, 78);
                    assert!(Chars(1).width(&narrow) <= 78, "{case}: {narrow}");
                    for words in must_say(outcome, set, lost) {
                        assert!(wide.contains(words), "{case}: {wide}");
                        assert!(narrow.contains(words), "{case}: {narrow}");
                    }
                    let left_out = wide.contains(" · 3 prefixes left out");
                    assert_eq!(left_out, prefixes > 0, "{case}: {wide}");
                    assert!(wide.ends_with(" · to out"), "{case}: {wide}");
                    let all = outcome == DownloadOutcome::Saved && set == SetOf::Whole;
                    assert_eq!(wide.contains("all"), all, "{case}: {wide}");
                    // The entry says at a glance whether all that was asked
                    // for is there.
                    let sign = match (outcome, set, lost) {
                        (DownloadOutcome::Saved, SetOf::Whole | SetOf::Row | SetOf::Marked, _) => {
                            "✓ "
                        }
                        (DownloadOutcome::Cancelled, _, false) => "✗ ",
                        _ => "! ",
                    };
                    let query = HistoryEntry::for_test("d/*", RunState::Complete, 42, None);
                    let line = status::history_state(&query, Some(&entry), at(0), &Chars(1), 38);
                    assert_eq!(line, format!("{sign}42 matches · not listed yet"), "{case}");
                    let saved = if outcome == DownloadOutcome::Saved {
                        "saved 42 files"
                    } else {
                        "saved 40 of 42 files"
                    };
                    let line = status::marked_state(Some(&entry), &Chars(1), 38);
                    assert_eq!(line, format!("{sign}{saved}"), "{case}");
                    let short = match outcome {
                        DownloadOutcome::SomeFailed
                        | DownloadOutcome::StoppedAtFailure
                        | DownloadOutcome::NoAnswer => true,
                        DownloadOutcome::Saved | DownloadOutcome::Cancelled => lost,
                    };
                    let alert = status::entry_tone(Some(&entry)) == Tone::Alert;
                    assert_eq!(alert, short, "{case}");
                    if lost {
                        let words = Lost::Download("d/x".to_owned()).to_string();
                        assert!(wide.contains(&format!("1 lost: {words}")), "{wide}");
                    }
                }
            }
        }
    }

    let live = |growing, bytes| EntryDownload::Live {
        files: 12,
        received: 44_100_000,
        total: Matched {
            objects: 42,
            prefixes: 0,
            bytes,
        },
        growing,
        to: Some("out".into()),
        waits_for: None,
    };
    let whole = "downloading 12 of 42 files · 44.10 of 142.80 MB · to out";
    assert_eq!(said(&live(false, 142_800_000), 78), whole);
    let growing = "downloading 12 of 42+ files · still listing · 44.10 of 142.80+ MB · to out";
    assert_eq!(said(&live(true, 142_800_000), 78), growing);
    // The destination goes first, then the sizes.
    for (width, want) in [
        (Chars(1).width(growing) - 1, " · 44.10 of 142.80+ MB"),
        (Chars(1).width(growing) - 10, " · still listing"),
    ] {
        let words = said(&live(true, 142_800_000), width);
        assert!(words.ends_with(want), "{width}: {words}");
    }
    assert!(said(&live(false, 2_000_000_000), 78).contains("0.04 of 2 GB"));
}

/// In the sheet's 38 columns, the narrowest there is.
#[test]
fn every_set_has_words_that_fit_the_sheet() {
    for set in planned_sets() {
        let (covers, value) = set_words(set);
        assert!(value.is_none_or(|value| 8 + 4 + Chars(1).width(value) <= 38));
        assert!(
            covers.is_none_or(|c| c.split(' ').all(|word| Chars(1).width(word) <= 38)),
            "{set:?}"
        );
        let whole = set == PlannedSet::Fixed(SetOf::Whole);
        assert_eq!(value == Some("all matches"), whole, "{set:?}");
    }
}

#[test]
fn every_refusal_has_words() {
    let words: Vec<String> = refusals().iter().map(refusal_words).collect();
    let distinct: BTreeSet<&String> = words.iter().collect();
    assert_eq!(distinct.len(), words.len());
    for words in &words {
        assert!(!words.is_empty() && !words.contains('\n'), "{words:?}");
    }
    let prefixes = refusal_words(&StartRefusal::OnlyPrefixes { prefixes: 3 });
    let want = "prefixes hold no data: end the glob with `**` to match the objects under them";
    assert_eq!(prefixes, format!("3 prefixes, no objects · {want}"));
    assert_eq!(refusal_words(&StartRefusal::RowIsPrefix), want);
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum StateKind {
    Growing,
    Fixed,
    Ended,
}

/// What can happen to a download.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Happens {
    ProgressNotOver,
    ProgressOver,
    AFileFails,
    ATaskPanics,
    X,
    Matches,
    QueryFinished,
    QueryReplaced,
    EntryRerunEmpty,
    TuiEnds,
    LookedAt,
}

/// The test of a cell of the lifecycle table, or why it can't happen.
fn download_row(state: StateKind, happens: Happens, policy: ErrorPolicy) -> &'static str {
    use Happens as H;
    use StateKind as S;
    match (state, happens) {
        (S::Growing, H::ProgressNotOver) => {
            "all_with_later_matches_saves_what_the_listing_finds_after_the_start"
        }
        (S::Fixed, H::ProgressNotOver) => "progress_shows_on_the_entry_while_a_body_is_held",
        // Its run ends before its listing only when it is stopped.
        (S::Growing, H::ProgressOver) => "a_growing_download_stopped_by_a_failure_took_so_far",
        (S::Fixed, H::ProgressOver) => {
            "download_from_the_matches_writes_the_files_and_shows_them_on_the_entry"
        }
        (S::Growing | S::Fixed, H::AFileFails) => match (policy, state) {
            (ErrorPolicy::KeepGoing, _) => "a_failed_file_is_counted_and_the_rest_are_saved",
            (ErrorPolicy::FailFast, S::Growing) => {
                "a_growing_download_stopped_by_a_failure_took_so_far"
            }
            (ErrorPolicy::FailFast, _) => "fail_fast_stops_the_download_at_the_first_failure",
        },
        (S::Growing | S::Fixed, H::ATaskPanics) => {
            "a_panicking_download_is_lost_and_the_rest_are_saved"
        }
        (S::Growing | S::Fixed, H::X) => {
            "x_cancels_the_download_keeps_whole_files_and_leaves_no_partial_one"
        }
        (S::Ended, H::X) => "x_does_nothing_without_a_live_download",
        (S::Growing, H::Matches) => {
            "all_with_later_matches_saves_what_the_listing_finds_after_the_start"
        }
        (S::Growing, H::QueryFinished) => "an_incomplete_listing_never_reports_all",
        (S::Growing, H::QueryReplaced) => {
            "a_new_glob_ends_the_later_matches_and_the_result_says_so"
        }
        (S::Fixed, H::Matches | H::QueryFinished) => "matches_so_far_are_the_matches_at_enter",
        (S::Fixed, H::QueryReplaced) => "a_new_query_leaves_the_download_running",
        (S::Ended, H::Matches | H::QueryFinished | H::QueryReplaced) => {
            "the_next_sheet_keeps_all_but_what"
        }
        (S::Growing | S::Fixed | S::Ended, H::LookedAt) => {
            "a_download_that_ends_elsewhere_is_news_until_its_entry_is_looked_at"
        }
        (S::Growing, H::EntryRerunEmpty) => "unreachable: a re-run replaces the query first",
        (S::Fixed | S::Ended, H::EntryRerunEmpty) => {
            "an_entry_with_a_download_survives_a_rerun_that_matches_nothing"
        }
        (S::Growing | S::Fixed, H::TuiEnds) => {
            "in the TUI: quitting_stops_downloads_and_leaves_no_partial_file"
        }
        (S::Ended, H::TuiEnds) => "unreachable: it has no run to stop",
        (S::Ended, H::ProgressNotOver | H::ProgressOver | H::AFileFails | H::ATaskPanics) => {
            "unreachable: an ended download has no run"
        }
    }
}

#[test]
fn download_table_is_exhaustive() {
    use Happens as H;
    for state in [StateKind::Growing, StateKind::Fixed, StateKind::Ended] {
        for happens in [
            H::ProgressNotOver,
            H::ProgressOver,
            H::AFileFails,
            H::ATaskPanics,
            H::X,
            H::Matches,
            H::QueryFinished,
            H::QueryReplaced,
            H::EntryRerunEmpty,
            H::TuiEnds,
            H::LookedAt,
        ] {
            for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
                let test = download_row(state, happens, policy);
                assert!(
                    test.starts_with("unreachable: ")
                        || test.starts_with("in the TUI: ")
                        || include_str!("download.rs").contains(&format!("async fn {test}()")),
                    "{state:?} {happens:?} {policy:?}: no test {test}"
                );
            }
        }
    }
}

/// D7 for a feed that still grows: `--fail-fast` stops the download, and
/// the listing goes on.
#[tokio::test(start_paused = true)]
async fn a_growing_download_stopped_by_a_failure_took_so_far() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::five_of_ten("missing", dir.path(), ErrorPolicy::FailFast).await;
    h.open_sheet().await;
    h.press(KeyCode::Right).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(phase(&h), "Running");
    let says = h.says();
    let want = "saved 0 of 5 files · matches so far · --fail-fast: ";
    assert!(says.starts_with(want), "{says}");
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 10);
}

/// What a key does in the sheet.
#[derive(Debug, Clone, Copy, PartialEq)]
enum SheetDid {
    Nothing,
    /// To this field.
    Field(Field),
    /// Changes the field's value, or To's text or cursor.
    Changes,
    Closes,
    Starts,
    Types,
    Quits,
}

/// The table of ARCHITECTURE.md § TUI § Downloading § Keys in the sheet,
/// written out.
fn sheet_row(field: Field, class: KeyClass, startable: bool, choices: &[What]) -> SheetDid {
    use Field as F;
    use KeyClass as K;
    use SheetDid as D;
    match (field, class) {
        (_, K::CtrlC) => D::Quits,
        (_, K::Esc) => D::Closes,
        (_, K::Enter) if startable => D::Starts,
        (_, K::Enter) => D::Nothing,
        (F::What, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::To),
        (F::To, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::Paths),
        (F::Paths, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::Flatten),
        (F::Flatten, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::What),
        (F::What, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::Flatten),
        (F::To, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::What),
        (F::Paths, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::To),
        (F::Flatten, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::Paths),
        (
            F::To,
            K::Q
            | K::R
            | K::P
            | K::D
            | K::X
            | K::J
            | K::K
            | K::Space
            | K::Char
            | K::E
            | K::Digit
            | K::ShiftChar
            | K::Question
            | K::Backspace
            | K::Left
            | K::LeftNotAtStart
            | K::CtrlLeft
            | K::Right
            | K::RightNotAtEnd
            | K::CtrlRight
            | K::Home
            | K::End,
        ) => D::Changes,
        (
            F::What,
            K::Left | K::LeftNotAtStart | K::CtrlLeft | K::Right | K::RightNotAtEnd | K::CtrlRight,
        ) if choices.len() == 1 => D::Nothing,
        (
            F::What | F::Paths | F::Flatten,
            K::Left | K::LeftNotAtStart | K::CtrlLeft | K::Right | K::RightNotAtEnd | K::CtrlRight,
        ) => D::Changes,
        (F::What | F::Paths | F::Flatten, K::Q) => D::Closes,
        (
            F::What | F::Paths | F::Flatten,
            K::R
            | K::D
            | K::P
            | K::X
            | K::J
            | K::K
            | K::Space
            | K::Char
            | K::E
            | K::Digit
            | K::ShiftChar
            | K::Question,
        ) => D::Types,
        (F::What | F::Paths | F::Flatten, K::Home | K::End | K::Backspace)
        | (
            _,
            K::PageUp
            | K::PageDown
            | K::CtrlO
            | K::CtrlL
            | K::CtrlR
            | K::CtrlChar
            | K::AltChar
            | K::SuperChar
            | K::F1
            | K::Unused,
        ) => D::Nothing,
    }
}

/// Some lists What can have; `the_sheet_offers_what_the_person_is_working_on`
/// says when it has which.
const CHOICES: [&[What]; 4] = [
    &[What::Matched, What::WithLater, What::Row, What::Marked],
    &[What::Matched, What::Row],
    &[What::Marked],
    &[What::File],
];

#[tokio::test(start_paused = true)]
async fn sheet_key_table_is_exhaustive() {
    let dir = TempDir::new().unwrap();
    let h = Harness::sheet_on(&["d/whole"], "d/*", dir.path()).await;
    let mut settings = SheetSettings::default();
    settings.set_to("out");
    let at = |field, choices: &[What]| {
        let offer = Offer {
            about: About::Search,
            first: choices[0],
        };
        let mut sheet = Sheet::open(&settings, offer, Keymap::Terminal);
        while sheet.field() != field {
            let refused = Err(StartRefusal::NoMatches);
            let key = plain(KeyCode::Down);
            let _ = sheet::handle_key(&mut sheet, choices, refused, Keymap::Terminal, key);
        }
        sheet
    };
    let did = |field, class: KeyClass, choices, startable| {
        let mut sheet = at(field, choices);
        let before = format!("{sheet:?}");
        let plan = if startable {
            let open = h.app().sheet().unwrap();
            Ok(sheet::plan(open, h.app().view()).unwrap())
        } else {
            Err(StartRefusal::NoMatches)
        };
        match sheet::handle_key(&mut sheet, choices, plan, Keymap::Terminal, class.example()) {
            SheetOutcome::Copy(text) => panic!("a terminal copied {text:?}"),
            SheetOutcome::TooLong => panic!("a short text is too long"),
            SheetOutcome::Quit => SheetDid::Quits,
            SheetOutcome::Close => SheetDid::Closes,
            SheetOutcome::Start(_) => SheetDid::Starts,
            SheetOutcome::Type => SheetDid::Types,
            SheetOutcome::Stay if sheet.field() != field => SheetDid::Field(sheet.field()),
            SheetOutcome::Stay if format!("{sheet:?}") != before => SheetDid::Changes,
            SheetOutcome::Stay => SheetDid::Nothing,
        }
    };
    for field in Field::ALL {
        for startable in [false, true] {
            for choices in CHOICES {
                for &class in KEY_CLASSES {
                    let case = format!("{field:?} {class:?} {startable} {choices:?}");
                    let want = sheet_row(field, class, startable, choices);
                    assert_eq!(did(field, class, choices, startable), want, "{case}");
                }
                let hints = sheet::hints(field, startable, choices);
                let words: Vec<&str> = hints.iter().map(|h| h.words).collect();
                assert!(Chars(1).width(&words.join(" · ")) <= 78, "{words:?}");
                assert!(!hints.is_empty());
                for Hint { keys, words, to } in hints {
                    assert!(to.is_none(), "{words}");
                    for class in *keys {
                        let did = did(field, *class, choices, startable);
                        assert_ne!(did, SheetDid::Nothing, "{field:?} {words}");
                    }
                }
            }
        }
    }

    // The choices of What, and Paths, wrap.
    for choices in CHOICES {
        let mut sheet = at(Field::What, choices);
        let after: Vec<What> = (0..choices.len())
            .map(|_| {
                let refused = Err(StartRefusal::NoMatches);
                let key = plain(KeyCode::Right);
                let _ = sheet::handle_key(&mut sheet, choices, refused, Keymap::Terminal, key);
                sheet.what(choices)
            })
            .collect();
        let (first, rest) = choices.split_first().unwrap();
        assert_eq!(after, [rest, &[*first]].concat());
    }

    // Typed text goes to the end of the pattern, and `q` alone closes.
    for (code, pattern, focus) in [
        (KeyCode::Char('q'), "d/*", Focus::Download),
        (KeyCode::Esc, "d/*", Focus::Download),
        (KeyCode::Char(' '), "d/* ", Focus::Pattern),
        (KeyCode::Char('d'), "d/*d", Focus::Pattern),
    ] {
        let mut h = Harness::sheet_on(&["d/whole"], "d/*", dir.path()).await;
        h.press(code).await;
        assert!(h.app().sheet().is_none(), "{code:?}");
        assert_eq!(h.app().pattern().value(), pattern, "{code:?}");
        assert_eq!(h.app().focus(), focus, "{code:?}");
    }
}

/// As [`listed_start`], where the wheel has left the selected row, the
/// first, off screen: a key that acts on it only shows it.
fn listed_start_off_screen(focus: Focus, text: &str, rows: usize) -> bool {
    match (focus, text.chars().next()) {
        (Focus::Results, Some(' ' | 'k' | 'p')) | (Focus::History, Some('d' | 'r' | 'x')) => {
            listed_start(focus, &text[1..], rows)
        }
        // The sheet opens over the window and leaves it where it was.
        (Focus::Results, Some('d')) if text.starts_with("dq") => {
            listed_start_off_screen(focus, &text[2..], rows)
        }
        _ => listed_start(focus, text, rows),
    }
}

/// Whether the design lists `text` as typed text that a following Enter
/// turns into a download, from `focus` with the first of `rows` selected: every
/// character is a command where it lands, and the last is the `d` that opens the
/// sheet, over a list or a preview.
fn listed_start(focus: Focus, text: &str, rows: usize) -> bool {
    #[derive(Clone, Copy, PartialEq)]
    enum At {
        List,
        Preview,
        Sheet,
    }
    let in_results = match focus {
        Focus::Results => true,
        Focus::History => false,
        Focus::Pattern | Focus::Limit | Focus::Download => return false,
    };
    let (mut at, mut selected) = (At::List, 0_usize);
    for c in text.chars() {
        at = match (at, c) {
            (At::List | At::Preview, 'd') => At::Sheet,
            (At::Sheet, 'q') => At::List,
            (At::List, 'p') if in_results => At::Preview,
            (At::Preview, 'j' | 'k' | 'p' | 'q' | ' ') => At::Preview,
            (At::List, 'k') if in_results && selected == 0 => return false,
            (At::List, 'k') => {
                selected = selected.saturating_sub(1);
                At::List
            }
            (At::List, ' ') if !in_results => return false,
            (At::List, 'j' | ' ') => {
                selected = (selected + 1).min(rows - 1);
                At::List
            }
            (At::List, 'r' | 'x') if !in_results => At::List,
            // Typed, or a `q` that quits, or a `?`, which opens the help.
            _ => return false,
        };
    }
    at == At::Sheet
}

/// Files are overwritten without asking, so typed text must not start a
/// download by accident.
#[tokio::test(start_paused = true)]
async fn only_the_listed_strings_start_a_download() {
    const LETTERS: [char; 9] = ['d', 'j', 'k', 'p', 'q', 'r', 'x', 'a', ' '];
    const ROWS: [&str; 3] = ["foo/missing-1", "foo/missing-2", "foo/missing-3"];
    let dir = TempDir::new().unwrap();
    let mut started = [0, 0];
    let mut helped = 0;
    let on_screen = Focus::ALL.map(|from| (from, false));
    let off_screen = [(Focus::Results, true), (Focus::History, true)];
    for (from, off) in on_screen.into_iter().chain(off_screen) {
        let listed = if off {
            listed_start_off_screen
        } else {
            listed_start
        };
        // In a text box `?` opens nothing.
        let opens_help = !matches!(from, Focus::Pattern | Focus::Limit);
        let letters = || LETTERS.into_iter().chain(opens_help.then_some('?'));
        let mut texts = vec![String::new()];
        while let Some(text) = texts.pop() {
            let case = format!("{text:?} from {from:?}, off screen: {off}");
            let (mut h, _fake) = Harness::fake(&ROWS, 100);
            for key in ROWS {
                // For a preview, whose `d` does nothing where there is no file.
                h.fixture().s3.objects.put_bytes(key, "text");
            }
            if off {
                // An older entry, to turn the history to.
                h.list("foo/m*").await;
                h.clear_line().await;
            }
            h.destination(dir.path());
            h.type_text("foo/*").await;
            h.press(KeyCode::Enter).await;
            if from == Focus::Limit {
                let hit = PrefixLimit::at(small(2), "*", 5);
                h.feed(Input::Query(QueryEvent::LimitReached(hit)));
            }
            h.run_to_end().await;
            h.focus_on(from).await;
            if off {
                // Two rows of the three, and one entry of the two.
                h.feed(Input::Viewport(Viewport {
                    results: 2,
                    history: 1,
                    count_line: true,
                }));
                h.feed(Input::Wheel {
                    pane: Pane::Results,
                    wheel: Wheel::Down(3),
                });
                h.feed(Input::Wheel {
                    pane: Pane::History,
                    wheel: Wheel::Down(1),
                });
                let view = h.app().view();
                assert!(view.results_scroll().off_screen());
                assert!(view.history_scroll().off_screen());
            }
            let mut quit = false;
            for c in text.chars() {
                quit |= h.press(KeyCode::Char(c)).await.flow == Flow::Quit;
                // In the pattern box a key only moves the deadline, and
                // Enter doesn't read the matches.
                if h.app().sheet().is_some() || h.app().focus() != Focus::Pattern {
                    h.until_quiet().await;
                }
                h.step_until(|h| h.app().look().is_none_or(|look| !look.is_fetching()))
                    .await;
            }
            // What follows a `q` that quits is never read. What follows a
            // character that led to the pattern box is typed there, which
            // the strings from the pattern box have.
            let typed = h.app().focus() == Focus::Pattern && h.app().sheet().is_none();
            // Nor is a file looked into but by `p`, once by each at most.
            let looks = if from == Focus::Results {
                text.matches('p').count()
            } else {
                0
            };
            assert!(h.fixture().s3.objects.gets().len() <= looks, "{case}");
            if !quit {
                h.press(KeyCode::Enter).await;
                let starts = !h.app().view().downloads().is_empty();
                assert_eq!(starts, listed(from, &text, ROWS.len()), "{case}");
                started[usize::from(off)] += usize::from(starts);
            }
            let ends = quit || (typed && from != Focus::Pattern);
            // What follows is `nothing_typed_over_the_help_starts_a_download`'s.
            if h.app().help().is_some() {
                helped += 1;
                continue;
            }
            if text.chars().count() == 3 {
                continue;
            }
            for c in letters() {
                let longer = format!("{text}{c}");
                if ends {
                    for last in std::iter::once(String::new()).chain(letters().map(String::from)) {
                        let longer = format!("{longer}{last}");
                        assert!(!listed(from, &longer, ROWS.len()), "{longer:?}");
                    }
                } else {
                    texts.push(longer);
                }
            }
        }
    }
    assert!(started.iter().all(|&n| n > 0), "{started:?}");
    assert!(helped > 0);
}

/// The box keeps what was typed: the whole path is only said.
#[tokio::test(start_paused = true)]
async fn the_sheet_says_the_directory_that_the_box_does_not() {
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.list("d/*").await;
    h.open_sheet().await;
    let here = std::env::current_dir().unwrap();
    assert_eq!(h.sheet_value(Field::To), ".");
    let directory = |h: &Harness<FakeKeyspace>| h.app().sheet().unwrap().directory();
    assert_eq!(directory(&h), Some(here.clone()));
    h.choose(Field::To, 0).await;
    h.type_text("out").await;
    assert_eq!(h.sheet_value(Field::To), "out");
    assert_eq!(directory(&h), Some(here.join("out")));
    h.clear_line().await;
    assert_eq!(directory(&h), None, "a blank box names none");
    h.type_text(here.to_str().unwrap()).await;
    assert_eq!(directory(&h), None, "the box says it");
}
