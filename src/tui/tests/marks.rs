//! Marking files, as a terminal shows it: the mark column, the border's and
//! the entry's words, clicks, and the files a marked download writes. The
//! tables of what marks a row, what Esc takes away and what the sheet opens
//! on are tested in `s3glob::app::tests`.

use std::path::Path;

use assert_fs::TempDir;
use ratatui::style::Modifier;

use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use s3glob::app::driver::{Matched, Question};
use s3glob::app::sheet::Field;

const SPACE: KeyCode = KeyCode::Char(' ');
const D: KeyCode = KeyCode::Char('d');
/// The first column of a key in the results.
const KEY_LEFT: u16 = 32;

impl<S: PageSource> Harness<S> {
    /// The words on the bottom border of the results' place, but for Preview.
    fn border(&self) -> String {
        let line = row(&self.screen(), HEIGHT - 5);
        let results: String = line.chars().take(80).collect();
        let results = results.replace("Preview: Ctrl-L", "");
        results.trim_matches(|c| "┗━┛└─┘ ".contains(c)).to_owned()
    }

    /// The drawn mark column's first cell on each row of the results.
    fn column(&self, rows: u16) -> String {
        let screen = self.screen();
        (0..rows)
            .map(|i| cell(&screen, 1, RESULTS_TOP + i))
            .collect()
    }

    /// The history's first entry, both lines.
    fn first_entry(&self) -> [String; 2] {
        let screen = self.screen();
        [0, 1].map(|y| history_text(&screen, RESULTS_TOP + y))
    }
}

// ---------------------------------------------------------------------
// The tables
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// Marking
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn space_marks_the_selected_file_and_moves_down() {
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    let rows = [("z/a", 1_000), ("z/b", 20_000), ("z/c", 300_000)];
    h.search_finds("z/?", rows.map(|(key, size)| file(key, size)).into())
        .await;
    assert_eq!((h.border(), h.column(3)), (String::new(), "   ".to_owned()));
    h.focus_on(Focus::Results).await;
    for (border, column, selected) in [
        ("1 marked · 1 kB", "*  ", 1),
        ("2 marked · 21 kB", "** ", 2),
        ("3 marked · 321 kB", "***", 2),
        // The last row has none below it.
        ("2 marked · 21 kB", "** ", 2),
    ] {
        h.press(SPACE).await;
        assert_eq!(h.border(), border);
        assert_eq!(h.column(3), column);
        assert_eq!(h.selected_file(), selected);
    }
    h.press(KeyCode::Home).await;
    h.press(SPACE).await;
    assert_eq!(h.marked(), ["z/b"]);

    // Elsewhere it is text.
    for focus in [Focus::Pattern, Focus::Download, Focus::History] {
        h.focus_on(focus).await;
        h.press(SPACE).await;
        assert_eq!(h.app().focus(), Focus::Pattern, "{focus:?}");
        assert!(h.app().pattern().value().ends_with(' '), "{focus:?}");
        assert_eq!(h.marked(), ["z/b"], "{focus:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn shift_arrows_mark_a_run_and_never_unmark() {
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    let rows = vec![
        file("d/a", 1),
        file("d/b", 1),
        prefix("d/c/"),
        prefix("d/d/"),
        file("d/e", 1),
    ];
    h.search_finds("d/*", rows).await;
    h.focus_on(Focus::Results).await;
    let (up, down) = (KeyClass::ShiftUp, KeyClass::ShiftDown);
    // Up on the first row marks it and stays there, in the results.
    h.class(up).await;
    assert_eq!((h.marked(), h.selected_file()), (vec!["d/a"], 0));
    h.press(SPACE).await;
    h.press(KeyCode::Home).await;
    for (key, marked, selected) in [
        (down, "**   ", 1),
        (down, "**   ", 2),
        // From one prefix to another: it moves and says nothing.
        (down, "**   ", 3),
        (down, "**  *", 4),
        (down, "**  *", 4),
        // Back over them all.
        (up, "**  *", 3),
        (up, "**  *", 2),
        (up, "**  *", 1),
        (up, "**  *", 0),
        (up, "**  *", 0),
    ] {
        h.class(key).await;
        assert_eq!(
            (h.column(5).as_str(), h.selected_file()),
            (marked, selected)
        );
        assert_eq!(h.app().focus(), Focus::Results);
        assert_eq!(h.app().view().refused(), None);
    }
}

#[tokio::test(start_paused = true)]
async fn a_prefix_cannot_be_marked_and_says_so() {
    const WORDS: &str = "only files can be marked · Tab: list what is under this prefix";
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.search_finds("d/*", vec![prefix("d/a/"), file("d/b", 1)])
        .await;
    h.focus_on(Focus::Results).await;
    let hints = h.hint_line();
    h.press(SPACE).await;
    assert_eq!((h.hint_line().as_str(), h.selected_file()), (WORDS, 0));
    // A release is no press.
    h.send(released(KeyCode::Char('x')));
    h.step().await;
    assert_eq!(h.hint_line(), WORDS);
    h.press(KeyCode::Other).await;
    assert_eq!(h.hint_line(), hints);
    h.click((1, RESULTS_TOP)).await;
    assert_eq!(h.hint_line(), WORDS);
    h.mouse(LEFT_DOWN, (5, HEIGHT - 2)).await;
    assert_eq!(h.hint_line(), hints);
    assert!(h.marked().is_empty());

    // The words go once the wheel has left the row off screen, where Tab
    // would only show it.
    let mut rows = vec![prefix("e/00/"), prefix("e/01/")];
    rows.extend((2..40).map(|i| file(&format!("e/{i:02}"), 1)));
    h.search_finds("e/*", rows).await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Down).await;
    h.press(SPACE).await;
    h.mouse(MouseEventKind::ScrollUp, (5, RESULTS_TOP)).await;
    assert_eq!(h.hint_line(), WORDS, "the row is on screen");
    h.mouse(MouseEventKind::ScrollDown, (HISTORY_LEFT, RESULTS_TOP))
        .await;
    assert_eq!(h.hint_line(), WORDS, "the other pane");
    h.mouse(MouseEventKind::ScrollDown, (5, RESULTS_TOP)).await;
    assert!(
        h.hint_line().contains("Tab Enter: show selected row"),
        "{}",
        h.hint_line()
    );
    assert_eq!(h.app().view().refused(), None);
}

/// M20.
#[tokio::test(start_paused = true)]
async fn a_click_in_the_mark_column_marks_the_row() {
    let mut h = Harness::listing(&KEYS, "foo/*").await;
    let mut marked = false;
    for focus in Focus::ALL {
        if focus == Focus::Limit {
            continue;
        }
        for (x, marks) in [(1, true), (2, true), (3, false), (KEY_LEFT, false)] {
            h.focus_on(focus).await;
            h.click((x, RESULTS_TOP + 1)).await;
            marked ^= marks;
            let want: &[&str] = if marked { &["foo/b"] } else { &[] };
            assert_eq!(h.marked(), want, "{x} from {focus:?}");
            assert_eq!((h.app().focus(), h.selected_file()), (Focus::Results, 1));
        }
    }
    // The same column of the history marks nothing.
    h.mark("foo/a").await;
    h.click((81, RESULTS_TOP)).await;
    assert_eq!(h.app().focus(), Focus::History);
    assert_eq!(h.marked(), ["foo/a"]);
    // A drag from it copies the keys alone, and never the marked entry's
    // words.
    let text = h.drag((1, RESULTS_TOP), (KEY_LEFT + 9, RESULTS_TOP)).await;
    assert_eq!(text, "foo/a");
    let from = (HISTORY_LEFT + 4, RESULTS_TOP + 2);
    assert_eq!(h.first_entry()[0], "Marked: 1 file · 0 B");
    h.mouse(LEFT_DOWN, from).await;
    h.mouse(LEFT_DRAG, (HISTORY_LEFT, RESULTS_TOP)).await;
    match h.mouse(LEFT_UP, (HISTORY_LEFT, RESULTS_TOP)).await {
        Flow::Copy { text, mode: _ } => assert!(!text.contains("Marked"), "{text}"),
        other => assert_eq!(other, Flow::Continue),
    }
    assert_eq!(h.marked(), ["foo/a"]);
}

#[tokio::test(start_paused = true)]
async fn a_mark_outlives_its_search() {
    for way in [
        "another glob",
        "Enter again",
        "r",
        "a pick",
        "a raised limit",
        "a glob that doesn't parse",
        "an emptied pattern",
        "a resize",
    ] {
        let (mut h, _fake) = Harness::fake(&KEYS, 100);
        h.type_text("foo/*").await;
        h.press(KeyCode::Enter).await;
        let hit = PrefixLimit::at(small(2), "*", 5);
        h.feed(driver::Input::Query(QueryEvent::LimitReached(hit)));
        h.run_to_end().await;
        h.mark("foo/b").await;
        match way {
            "another glob" => h.search("bar/*").await,
            "Enter again" => h.search("foo/*").await,
            "r" => {
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Char('r')).await;
            }
            "a pick" => {
                h.press(KeyCode::Tab).await;
            }
            "a raised limit" => {
                h.focus_on(Focus::Limit).await;
                h.clear_line().await;
                h.type_text("9").await;
                h.press(KeyCode::Enter).await;
                assert_eq!(phase(&h), "Running");
            }
            "a glob that doesn't parse" => h.search("{").await,
            "an emptied pattern" => {
                h.focus_on(Focus::Pattern).await;
                h.clear_line().await;
                assert_eq!(phase(&h), "Idle");
            }
            _ => h.resize(80, 24).await,
        }
        h.step_until(Harness::settled).await;
        assert_eq!(h.border(), "1 marked · 0 B", "{way}");
        // A search that finds the key draws its mark, and Space there
        // unmarks it.
        h.search("*/b").await;
        assert_eq!(h.column(2), "* ", "{way}");
        h.focus_on(Focus::Results).await;
        h.press(SPACE).await;
        assert!(h.marked().is_empty(), "{way}");
    }

    // The entry it was made in folds away.
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.search_finds("zz?", vec![file("zz1", 1)]).await;
    h.mark("zz1").await;
    h.search("foo/*").await;
    h.search("bar/*").await;
    assert!(h.history().iter().all(|(glob, _)| *glob != "zz?"));
    assert_eq!(h.marked(), ["zz1"]);
}

#[tokio::test(start_paused = true)]
async fn a_mark_keeps_its_size_until_it_is_made_again() {
    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.search_finds("z/?", vec![file("z/a", 10)]).await;
    h.mark("z/a").await;
    h.search_finds("z/?", vec![file("z/a", 20)]).await;
    assert_eq!(h.border(), "1 marked · 10 B");
    // In the list it is the mark's own.
    h.show_marked().await;
    h.press(SPACE).await;
    assert_eq!(h.border(), "");
    h.press(SPACE).await;
    assert_eq!(h.border(), "1 marked · 10 B");
    h.press(KeyCode::Esc).await;
    // On the search's row it is the row's.
    h.press(SPACE).await;
    h.press(SPACE).await;
    assert_eq!(h.border(), "1 marked · 20 B");
}

// ---------------------------------------------------------------------
// What clears them
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn esc_asks_before_it_clears_the_marks() {
    const ASKED: &str = "clear 2 marks? · Esc again: clear";
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/held-1", "d/held-2"], "d/*", dir.path()).await;
    h.start().await;
    h.mark("d/held-1").await;
    h.mark("d/held-2").await;

    // Any other key and a press of the button withdraw it.
    let q = KeyCode::Char('q');
    for class in [KeyClass::Down, KeyClass::Unused, KeyClass::Q] {
        h.press(KeyCode::Esc).await;
        assert_eq!(h.says(), ASKED);
        h.class(class).await;
        assert_ne!(h.says(), ASKED, "{class:?}");
        h.press(KeyCode::Down).await;
    }
    h.press(KeyCode::Esc).await;
    h.mouse(LEFT_DOWN, (5, HEIGHT - 2)).await;
    assert_ne!(h.says(), ASKED);
    assert_eq!(h.marked().len(), 2);

    // Under `q`'s question an Esc only takes that away, and the next asks.
    assert_eq!(h.press(q).await.flow, Flow::Continue);
    assert!(h.says().starts_with("1 download running"), "{}", h.says());
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().asked(), None);
    // An Esc in the sheet is the sheet's.
    h.press(D).await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().asked(), None);
    h.press(KeyCode::Esc).await;
    assert_eq!(h.says(), ASKED);

    // The last download ending leaves this question.
    for _ in 0..2 {
        h.fixture().s3.release.notify_one();
        h.step().await;
    }
    h.until_ended().await;
    assert_eq!(h.says(), ASKED);
    h.press_again(KeyCode::Esc).await;
    assert_eq!((h.marked().len(), h.border().as_str()), (0, ""));
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().asked(), None, "nothing is left to clear");

    // Outside the results it asks nothing.
    h.mark("d/held-1").await;
    for focus in [Focus::Pattern, Focus::Download, Focus::History] {
        h.focus_on(focus).await;
        h.press(KeyCode::Esc).await;
        h.press(KeyCode::Esc).await;
        assert_eq!(h.marked().len(), 1, "{focus:?}");
    }

    // In the middle of a drag it drops the drag, whose release then copies
    // and marks nothing.
    h.focus_on(Focus::Results).await;
    let mark = (1, RESULTS_TOP);
    h.mouse(LEFT_DOWN, mark).await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.mouse(LEFT_UP, mark).await, Flow::Continue);
    assert_eq!((h.held(), h.marked().len()), ("None", 1));
}

/// The selected text goes first, pressed or copied, and with it a question
/// that Esc would have answered isn't asked.
#[tokio::test(start_paused = true)]
async fn esc_takes_a_text_selection_before_it_asks() {
    let mut h = Harness::listing(&KEYS, "foo/*").await;
    h.mark("foo/a").await;
    let at = (KEY_LEFT, RESULTS_TOP);
    for copied in [false, true] {
        if copied {
            h.drag(at, (KEY_LEFT + 1, RESULTS_TOP)).await;
        } else {
            h.mouse(LEFT_DOWN, at).await;
        }
        assert_ne!(h.held(), "None");
        h.press(KeyCode::Esc).await;
        assert_eq!((h.held(), h.app().view().asked()), ("None", None));
        h.press(KeyCode::Esc).await;
        assert_eq!(h.app().view().asked(), Some(Question::ClearMarks));
        h.press(KeyCode::Down).await;
    }
    assert_eq!(h.marked(), ["foo/a"]);
}

// ---------------------------------------------------------------------
// The marked list
// ---------------------------------------------------------------------

/// Row 46.
#[tokio::test(start_paused = true)]
async fn the_marked_list_shows_unmarked_files_until_it_is_left() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
    h.mark("p/whole-1").await;
    h.mark("p/whole-0").await;
    h.press(KeyCode::End).await;
    let selected = h.selected_file();
    assert!(selected > 1);

    h.show_marked().await;
    assert!(h.results_title().contains(" Marked files "));
    assert_eq!(
        h.first_entry(),
        ["Marked: 2 files · 0 B", "  Enter: show them"]
    );
    assert_eq!((h.column(3).as_str(), h.selected_file()), ("** ", 0));
    h.press(SPACE).await;
    assert_eq!(h.column(3), " * ", "it keeps its row");
    h.press(KeyCode::Up).await;
    h.press(SPACE).await;
    assert_eq!(h.column(3), "** ");
    // Shown again, it is made from the marks as they are.
    h.press(SPACE).await;
    h.show_marked().await;
    assert_eq!(h.column(3), "*  ");
    assert_eq!(h.app().view().results_len(), 1);

    // The search goes on behind it, and is as it was left.
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.app().view().results_show(), ResultsShow::MarkedList);
    assert!(h.says().starts_with("10 matches"), "{}", h.says());
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().results_show(), ResultsShow::Search);
    assert_eq!(
        (h.app().view().results_len(), h.selected_file()),
        (10, selected)
    );
    h.press(KeyCode::Home).await;
    assert_eq!(
        h.column(4).trim_end().len(),
        h.column(4).rfind('*').unwrap() + 1
    );

    // Each other way of leaving it.
    for way in ["Tab", "Enter", "typing", "empty", "recall", "r", "d"] {
        h.search("p/*").await;
        h.show_marked().await;
        let file = h.marked()[0].to_owned();
        match way {
            "Tab" => {
                h.press(KeyCode::Tab).await;
                assert_eq!(h.app().pattern().value(), file);
            }
            "Enter" => {
                h.press(KeyCode::Enter).await;
                assert_eq!(h.app().pattern().value(), file);
                assert_eq!(h.app().view().results_show(), ResultsShow::MarkedList);
                h.press(KeyCode::Enter).await;
            }
            "typing" => {
                h.press(KeyCode::Char('x')).await;
                assert_eq!(h.app().view().results_show(), ResultsShow::MarkedList);
                h.until_quiet().await;
            }
            "empty" => {
                h.focus_on(Focus::Pattern).await;
                h.clear_line().await;
            }
            _ => {
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Down).await;
                assert_eq!(h.selected_glob().as_deref(), Some("p/*"));
                let code = match way {
                    "recall" => KeyCode::Enter,
                    "r" => KeyCode::Char('r'),
                    _ => D,
                };
                h.press(code).await;
            }
        }
        assert_eq!(h.app().view().results_show(), ResultsShow::Search, "{way}");
        assert_eq!(h.marked().len(), 1, "{way}");
        if h.app().sheet().is_some() {
            h.press(KeyCode::Esc).await;
        }
        h.until_quiet().await;
    }

    // With no marks it is there while it is shown.
    h.show_marked().await;
    h.press(SPACE).await;
    assert_eq!(h.first_entry()[0], "Marked: no files");
    h.show_marked().await;
    assert!(row(&h.screen(), RESULTS_TOP).contains("no marked files"));
    h.press(KeyCode::Esc).await;
    assert!(!h.first_entry()[0].starts_with("Marked"));
    assert_eq!(h.app().view().history_at(), HistoryAt::Query);
}

// ---------------------------------------------------------------------
// Downloading them
// ---------------------------------------------------------------------

/// Mark each key in a search of its own, with the next sheet's To naming
/// `dir`.
async fn marked_apart(found: &[(&str, &str)], dir: &Path) -> Harness<FakeKeyspace> {
    let keys: Vec<&str> = found.iter().map(|(key, _)| *key).collect();
    let (mut h, _fake) = Harness::fake(&keys, 100);
    for (key, glob) in found {
        h.listed(glob, dir).await;
        h.mark(key).await;
    }
    h
}

#[tokio::test(start_paused = true)]
async fn marked_files_from_two_searches_keep_apart() {
    let apart = [("logs/a/whole", "logs/a/*"), ("logs/b/whole", "logs/b/*")];
    let slashes = [("a/whole-y", "a/*"), ("a//b/whole-x", "a//b/*")];
    for (paths, want, want_slashes) in [
        (0, ["a/whole", "b/whole"], ["whole-y", ""]),
        (
            1,
            ["logs/a/whole", "logs/b/whole"],
            ["a/whole-y", "a/b/whole-x"],
        ),
        (2, ["a/whole", "b/whole"], ["whole-y", ""]),
    ] {
        for flatten in [0, 1] {
            let case = format!("{paths} {flatten}");
            let dir = TempDir::new().unwrap();
            let mut h = marked_apart(&apart, dir.path()).await;
            h.press(D).await;
            assert_eq!(h.sheet_value(Field::What), "2 marked");
            let says = h.sheet_says(WIDTH);
            let set = "2 objects · 0 B · 1 of them marked in other searches ";
            assert!(says.starts_with(set), "{says}");
            h.choose(Field::Paths, paths).await;
            h.choose(Field::Flatten, flatten).await;
            let want = want.map(|path| match flatten {
                0 => path.to_owned(),
                _ => path.replace('/', "-"),
            });
            let to = dir.path().display();
            assert_eq!(
                h.preview(),
                want.clone().map(|p| format!("{to}/{p}")),
                "{case}"
            );
            h.start().await;
            h.until_ended().await;
            assert_eq!(files(dir.path()), want, "{case}");
        }

        // What they share leaves a key that starts with `/`: it is refused,
        // and writes nowhere else.
        let dir = TempDir::new().unwrap();
        let mut h = marked_apart(&slashes, dir.path()).await;
        h.show_marked().await;
        h.press(D).await;
        h.choose(Field::Paths, paths).await;
        h.start().await;
        h.until_ended().await;
        let mut want: Vec<&str> = want_slashes.into_iter().filter(|p| !p.is_empty()).collect();
        want.sort_unstable();
        assert_eq!(files(dir.path()), want, "{paths}");
        let failed = usize::from(want.len() == 1);
        assert_eq!(h.download(0).failed(), failed, "{}", h.says());
    }
}

/// For patterns of `test_prefix_to_strip`, each with a key it finds.
#[tokio::test(start_paused = true)]
async fn marks_from_one_search_strip_as_the_search_does() {
    let dir = TempDir::new().unwrap();
    for (pattern, key) in [
        ("prefix/path/to/*.txt", "prefix/path/to/a.txt"),
        ("prefix/path/*/more/*.txt", "prefix/path/x/more/a.txt"),
        ("*.txt", "a.txt"),
        ("prefix/a.txt", "prefix/a.txt"),
        ("prefix/path/to/[abc]/*.txt", "prefix/path/to/a/a.txt"),
        ("prefix/path/to/?/*.txt", "prefix/path/to/a/a.txt"),
        ("prefix/path/{a,b}/*.txt", "prefix/path/a/a.txt"),
        ("logs/we[*]rd/*", "logs/we*rd/a"),
        ("logs/[2]024/*", "logs/2024/a"),
        ("logs/{a}/x*", "logs/a/x1"),
        ("logs/{a,a}/x*", "logs/a/x1"),
        ("logs[/]a/x*", "logs/a/x1"),
        ("logs/{a,b}/x*", "logs/a/x1"),
        ("logs/{a/b,a/c}", "logs/a/b"),
        ("logs/[!a]/x*", "logs/b/x1"),
        ("logs/**", "logs/a/x1"),
        ("foo*", "foo1"),
        ("a[*]b.txt", "a*b.txt"),
    ] {
        let mut h = Harness::sheet_on(&[key], pattern, dir.path()).await;
        assert_eq!(h.row_keys(), [key], "{pattern}");
        let mut previews = Vec::new();
        for _ in 0..2 {
            h.choose(Field::Paths, 0).await;
            for _ in 0..3 {
                previews.push(h.preview());
                h.press(KeyCode::Right).await;
            }
            h.press(KeyCode::Esc).await;
            if h.marked().is_empty() {
                h.mark(key).await;
                h.press(D).await;
                assert_eq!(h.sheet_value(Field::What), "1 marked");
            }
        }
        let (matches, marks) = previews.split_at(3);
        assert_eq!(matches, marks, "{pattern}");
        assert_eq!(marks[1], [format!("{}/{key}", dir.path().display())]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_marked_download_lives_on_the_marked_entry() {
    let dir = TempDir::new().unwrap();
    let found = [
        ("d/held-1", "d/held*"),
        ("d/whole-1", "d/whole*"),
        ("e/whole-2", "e/*"),
    ];
    let to = dir.path().display();
    let mut h = marked_apart(&found, dir.path()).await;
    h.show_marked().await;
    h.press(D).await;
    h.start().await;
    h.until_received(14).await;
    assert!(
        h.says().starts_with("downloading 2 of 3 files · "),
        "{}",
        h.says()
    );
    assert_eq!(h.first_entry()[1], "↓ 2 of 3 files · 14 of 0 B");

    // The searches it came from are replaced, and `x` still finds it.
    h.search("d/*").await;
    h.focus_on(Focus::History).await;
    assert_eq!(h.app().view().history_at(), HistoryAt::Marked);
    assert!(h.hint_line().contains("x: cancel download"));
    h.press(KeyCode::Char('x')).await;
    h.until_ended().await;
    let says = format!("saved 2 of 3 marked files · cancelled · to {to}");
    assert_eq!(h.says(), says);
    assert_eq!(h.first_entry()[1], "✗ saved 2 of 3 files");
    assert_eq!(h.marked().len(), 3);

    // Saved whole.
    h.press(D).await;
    h.start().await;
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(h.says(), format!("saved 3 marked files · 0 B · to {to}"));
    assert_eq!(h.first_entry()[1], "✓ saved 3 files");
    assert_eq!(h.marked().len(), 3);

    // Cleared, the entry stays, since it is where they are followed.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Esc).await;
    h.press_again(KeyCode::Esc).await;
    assert_eq!(h.first_entry(), ["Marked: no files", "✓ saved 3 files"]);

    // One fails.
    let found = [("d/missing", "d/m*"), ("d/whole", "d/w*")];
    let mut h = marked_apart(&found, dir.path()).await;
    h.show_marked().await;
    h.press(D).await;
    h.start().await;
    h.until_ended().await;
    let says = h.says();
    assert!(
        says.starts_with("saved 1 of 2 marked files · 1 failed: "),
        "{says}"
    );
    assert_eq!(h.first_entry()[1], "! saved 1 of 2 files");
    assert_eq!(h.marked().len(), 2);
}

// ---------------------------------------------------------------------
// What shows, and quitting
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_marks_show_from_every_focus() {
    const MARKED: &str = "1 marked · 0 B";
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/held-1", "d/held-2"], "d/*", dir.path()).await;
    h.start().await;
    h.mark("d/held-1").await;
    for focus in [
        Focus::Pattern,
        Focus::Download,
        Focus::Results,
        Focus::History,
    ] {
        h.focus_on(focus).await;
        assert_eq!(h.border(), MARKED, "{focus:?}");
        assert_eq!(h.first_entry()[0], "Marked: 1 file · 0 B", "{focus:?}");
    }
    h.press(KeyCode::End).await;
    assert!(h.says().starts_with("downloading "), "{}", h.says());
    assert_eq!(h.border(), MARKED);
    h.press(KeyCode::Char('q')).await;
    assert!(h.says().starts_with("1 download running"), "{}", h.says());
    assert_eq!(h.border(), MARKED);
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Esc).await;
    assert!(h.says().starts_with("clear 1 mark? "), "{}", h.says());
    assert_eq!(h.border(), MARKED);
    let at = (KEY_LEFT, RESULTS_TOP);
    h.drag(at, (KEY_LEFT + 1, RESULTS_TOP)).await;
    assert!(h.hint_line().starts_with("sent "), "{}", h.hint_line());
    assert_eq!(h.border(), MARKED);
    h.press(D).await;
    assert_eq!(h.border(), MARKED);
    h.press(KeyCode::Esc).await;

    // Marked and not, selected and not: four looks without colour.
    let look = |h: &Harness<FakeKeyspace>, line: u16| {
        let screen = h.screen();
        let at = (1, RESULTS_TOP + line);
        let reversed = screen[at].modifier.contains(Modifier::REVERSED);
        (screen[at].symbol().to_owned(), reversed)
    };
    h.press(KeyCode::Home).await;
    let mut looks = vec![look(&h, 0), look(&h, 1)];
    h.press(KeyCode::Down).await;
    looks.extend([look(&h, 0), look(&h, 1)]);
    let want = [("*", true), (" ", false), ("*", false), (" ", true)];
    assert_eq!(looks, want.map(|(symbol, on)| (symbol.to_owned(), on)));

    // With six digits they fit the 38 columns of a pane on 80.
    let many = Matched {
        objects: 999_999,
        prefixes: 0,
        bytes: 999_990_000_000_000,
    };
    let border = status::marks_words(many).unwrap();
    assert!(border.chars().count() + 2 <= 38, "{border}");
    let entry = status::marked_words(many);
    assert!(entry.chars().count() <= 38, "{entry}");
}

/// Drawing looks up each row on the screen once, and matches that arrive
/// cost the marks nothing, however many there are.
#[tokio::test(start_paused = true)]
async fn the_marks_cost_a_draw_a_lookup_a_row() {
    let keys: Vec<String> = (0..400).map(|i| format!("z/{i:03}")).collect();
    let rows = || keys.iter().map(|key| file(key, 1)).collect::<Vec<_>>();
    let mut costs = Vec::new();
    for marks in [2, 300] {
        let (mut h, _fake) = Harness::fake(&KEYS, 100);
        h.search_finds("z/*", rows()).await;
        h.focus_on(Focus::Results).await;
        for _ in 0..marks {
            h.press(SPACE).await;
        }
        assert_eq!(h.marked().len(), marks);
        let looked = |h: &Harness<FakeKeyspace>| h.app().view().marks().take_looked();
        looked(&h);
        h.screen();
        let draw = looked(&h);
        // All but the line that counts the rows below.
        assert_eq!(draw, usize::from(RESULTS_ROWS) - 1, "{marks}");
        h.press(D).await;
        looked(&h);
        h.screen();
        let sheet = looked(&h);
        h.press(KeyCode::Esc).await;
        h.issue("z/?").await;
        looked(&h);
        let found = Input::Driver(driver::Input::Query(QueryEvent::Matches(rows())));
        h.screen.apply(found).unwrap();
        assert_eq!(looked(&h), 0, "{marks}");
        costs.push(sheet);
    }
    // The sheet looks at the searches and at the previews that fit.
    assert!(
        costs[1] <= costs[0] + usize::from(RESULTS_ROWS),
        "{costs:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_resize_keeps_the_marked_lists_selection_in_view() {
    let keys: Vec<String> = (0..10).map(|i| format!("foo/{i}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = Harness::listing(&keys, "foo/*").await;
    for key in &keys {
        h.mark(key).await;
    }
    h.show_marked().await;
    h.press(KeyCode::End).await;
    assert_eq!(h.selected_file(), 9);
    // Too low for the ten of them.
    h.resize(WIDTH, 14).await;
    let screen = h.drawn();
    assert!((0..14).any(|y| row(&screen, y).contains("foo/9")));
    // As the search's rows do, it stays where the low window had it.
    let low = h.app().view().results_scroll();
    assert!(low.offset() > 0);
    h.resize(WIDTH, 16).await;
    assert_eq!(h.app().view().results_scroll(), low);
}
