//! What the wheel leaves behind: ARCHITECTURE.md § TUI § The mouse § The
//! wheel. The window stays where it was turned to, the selection stays
//! selected, a key that acts on a row off screen shows it first, and a move
//! starts from it.

use std::path::Path;

use assert_fs::TempDir;
use ratatui::style::Modifier;

use super::*;
use s3glob::app::sheet::Field;

/// A list that the wheel turns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum List {
    Search,
    Marked,
    History,
}

const LISTS: [List; 3] = [List::Search, List::Marked, List::History];

impl List {
    fn pane(self) -> Pane {
        match self {
            List::Search | List::Marked => Pane::Results,
            List::History => Pane::History,
        }
    }

    fn focus(self) -> Focus {
        match self {
            List::Search | List::Marked => Focus::Results,
            List::History => Focus::History,
        }
    }

    /// How many items its pane shows above the count line. At the end of the
    /// list, where there is no count line, it shows one more.
    fn height(self) -> usize {
        match self {
            List::Search | List::Marked => usize::from(RESULTS_ROWS),
            List::History => usize::from(RESULTS_ROWS / 2),
        }
    }
}

/// What a key that only shows the row leaves alone.
#[derive(Debug, PartialEq)]
struct Left {
    selected: (Option<String>, Option<String>),
    marks: Vec<String>,
    pattern: String,
    focus: Focus,
    downloads: usize,
    live: usize,
    sheet: bool,
    history: Vec<String>,
}

impl<S: PageSource> Harness<S> {
    /// Turn the wheel over `pane` `turns` times, up when negative.
    async fn turn(&mut self, pane: Pane, turns: i32) {
        let x = match pane {
            Pane::Results => 5,
            Pane::History => HISTORY_LEFT + 5,
        };
        let kind = if turns < 0 {
            MouseEventKind::ScrollUp
        } else {
            MouseEventKind::ScrollDown
        };
        for _ in 0..turns.unsigned_abs() {
            self.mouse(kind, (x, RESULTS_TOP)).await;
        }
    }

    fn scroll(&self, pane: Pane) -> Scroll {
        match pane {
            Pane::Results => self.app().view().results_scroll(),
            Pane::History => self.app().view().history_scroll(),
        }
    }

    /// The selected key or glob of `pane`.
    fn selected_text(&self, pane: Pane) -> Option<String> {
        let view = self.app().view();
        match pane {
            Pane::Results => view
                .results_row(view.results_scroll().selected())
                .map(|row| row.key().to_owned()),
            Pane::History => self.selected_glob(),
        }
    }

    /// The text of `pane`'s line that is drawn as selected.
    fn drawn_selected(&self, pane: Pane) -> Option<String> {
        let buf = self.drawn();
        match pane {
            Pane::Results => {
                let line = row(&buf, selected_row(&buf)?);
                let line: String = line.chars().take(79).collect();
                line.split_whitespace().last().map(str::to_owned)
            }
            Pane::History => {
                // A low terminal ends before `history_selected` does.
                let y = (RESULTS_TOP..buf.area.height).find(|&y| {
                    let cell = &buf[(HISTORY_LEFT, y)];
                    cell.modifier.contains(Modifier::REVERSED)
                })?;
                Some(history_text(&buf, y))
            }
        }
    }

    fn left(&self) -> Left {
        let view = self.app().view();
        Left {
            selected: (
                self.selected_text(Pane::Results),
                self.selected_text(Pane::History),
            ),
            marks: self.marked().into_iter().map(str::to_owned).collect(),
            pattern: self.app().pattern().value().to_owned(),
            focus: self.app().focus(),
            downloads: view.downloads().len(),
            live: view.live_downloads(),
            sheet: self.app().sheet().is_some(),
            history: view.history().iter().map(|e| e.glob().to_owned()).collect(),
        }
    }

    /// Select the item at `index` with the keys, and turn the wheel until
    /// it is off screen, the window above or below it.
    async fn leave_behind(&mut self, list: List, index: usize, turns: i32) {
        self.focus_on(list.focus()).await;
        self.press(KeyCode::Home).await;
        for _ in 0..index {
            self.press(KeyCode::Down).await;
        }
        self.turn(list.pane(), turns).await;
        let scroll = self.scroll(list.pane());
        assert_eq!(scroll.selected(), index, "{list:?}");
        assert!(scroll.off_screen(), "{list:?} {scroll:?}");
        assert_eq!(self.drawn_selected(list.pane()), None);
    }

    /// Click the mark column of the first row on screen.
    async fn mark_first_row(&mut self) {
        self.click((1, RESULTS_TOP)).await;
    }
}

/// Forty rows in the results, and forty entries in the history, or the
/// forty rows as the marked list.
async fn forty(list: List) -> (Harness<FakeKeyspace>, FakeKeyspace) {
    let keys = forty_keys();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut h, fake) = Harness::fake(&keys, 100);
    match list {
        List::Search => h.search("k/*").await,
        List::Marked => {
            h.search("k/*").await;
            h.focus_on(Focus::Results).await;
            for _ in 0..keys.len() {
                h.class(KeyClass::ShiftDown).await;
            }
            assert_eq!(h.marked().len(), 40);
            h.show_marked().await;
        }
        List::History => {
            for key in &keys {
                h.search(key).await;
            }
        }
    }
    h.step_until(Harness::settled).await;
    (h, fake)
}

#[tokio::test(start_paused = true)]
async fn the_window_stays_where_the_wheel_left_it() {
    // Rows arrive, with the count line there already and coming with them.
    // (selected at the end, turns, the offset)
    for (at_end, turns, offset) in [(false, 1, 3), (false, 9, 13), (true, -1, 10)] {
        let (mut h, release) = forty_arrived_then_paged(0).await;
        if at_end {
            h.press(KeyCode::End).await;
        }
        let selected = h.selected_text(Pane::Results);
        h.turn(Pane::Results, turns).await;
        assert!(h.scroll(Pane::Results).off_screen());
        let left = h.scroll(Pane::Results);
        assert_eq!(left.offset(), offset);
        assert_eq!(h.step().await.input, "tick");
        assert_eq!(h.scroll(Pane::Results), left, "a tick");
        release.cancel();
        h.run_to_end().await;
        h.step_until(Harness::settled).await;
        assert_eq!(h.row_keys().len(), 100);
        assert_eq!(h.scroll(Pane::Results), left, "rows, and a finish");
        assert_eq!(h.selected_text(Pane::Results), selected);
    }
    // Turned away and back, the last row is followed again.
    let (mut h, release) = forty_arrived_then_paged(0).await;
    h.press(KeyCode::End).await;
    h.turn(Pane::Results, -1).await;
    h.turn(Pane::Results, 1).await;
    assert_eq!(h.scroll(Pane::Results).offset(), 13);
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.scroll(Pane::Results).offset(), 14, "above the count line");

    // A resize, in each list.
    for list in LISTS {
        for (index, turns) in [(1, 5), (39, -5)] {
            let (mut h, _fake) = forty(list).await;
            h.leave_behind(list, index, turns).await;
            let selected = h.selected_text(list.pane());
            let left = h.scroll(list.pane());
            for height in [HEIGHT - 4, HEIGHT] {
                h.resize(WIDTH, height).await;
                assert_eq!(h.scroll(list.pane()), left, "{list:?} {height}");
            }
            assert_eq!(h.selected_text(list.pane()), selected);
        }
        // A taller terminal shows the row, and a shorter one then keeps it.
        let (mut h, _fake) = forty(list).await;
        h.focus_on(list.focus()).await;
        h.press(KeyCode::End).await;
        h.turn(list.pane(), -1).await;
        let left = h.scroll(list.pane());
        assert!(left.off_screen());
        h.resize(WIDTH, HEIGHT + 12).await;
        let taller = h.scroll(list.pane());
        assert_eq!(
            (taller.offset(), taller.off_screen()),
            (left.offset(), false)
        );
        h.resize(WIDTH, HEIGHT).await;
        let last = 40 - list.height();
        assert_eq!(h.scroll(list.pane()).offset(), last, "{list:?}");
    }
}

/// The history's own events.
#[tokio::test(start_paused = true)]
async fn the_history_stays_where_the_wheel_left_it() {
    let at = |h: &Harness<FakeKeyspace>| {
        let scroll = h.scroll(Pane::History);
        (scroll.offset(), scroll.selected())
    };
    // Nothing is chosen: a new query's entry is the selection.
    let (mut h, _fake) = forty(List::History).await;
    h.turn(Pane::History, 5).await;
    assert_eq!(at(&h), (5, 0));
    h.search("k/0*").await;
    h.step_until(Harness::settled).await;
    assert_eq!(at(&h), (5, 0));
    assert_eq!(h.selected_glob().as_deref(), Some("k/0*"));

    // Above the window and below it: a non-match, the next query, which
    // folds it, the oldest entry's glob again, and one more.
    for (index, turns, offset) in [(1, 9, 9), (30, -30, 0)] {
        let (mut h, _fake) = forty(List::History).await;
        h.leave_behind(List::History, index, turns).await;
        let glob = h.selected_glob();
        for (search, moved, entries) in [
            ("zz*", 1, 41),
            ("k/0*", 1, 41),
            ("k/00", 2, 41),
            ("k/1*", 3, 42),
        ] {
            h.search(search).await;
            h.step_until(Harness::settled).await;
            assert_eq!(h.history().len(), entries, "{search}");
            assert_eq!(at(&h), (offset, index + moved), "{search}");
            assert_eq!(h.selected_glob(), glob, "{search}");
        }
        // The Marked entry comes and goes.
        h.mark_first_row().await;
        assert_eq!(h.app().view().history_len(), 43);
        assert_eq!(at(&h), (offset, index + 4));
        h.mark_first_row().await;
        assert_eq!(h.app().view().history_len(), 42);
        assert_eq!(at(&h), (offset, index + 3));
        assert_eq!(h.selected_glob(), glob);
    }

    // New entries push the selected one into the window. It is followed from
    // then on: to the top, when its glob is run again.
    let (mut h, _fake) = forty(List::History).await;
    h.leave_behind(List::History, 1, 3).await;
    let glob = h.selected_glob().unwrap();
    for search in ["k/0*", "k/1*"] {
        h.search(search).await;
    }
    let scroll = h.scroll(Pane::History);
    assert_eq!((scroll.offset(), scroll.selected()), (3, 3));
    assert!(!scroll.off_screen());
    h.search(&glob).await;
    assert_eq!(at(&h), (0, 0));
    assert_eq!(h.selected_glob(), Some(glob));
}

/// The key table's rows that only show the row, and then act.
#[tokio::test(start_paused = true)]
async fn a_key_shows_an_off_screen_row_before_it_acts() {
    use KeyClass as K;
    let acts = [
        (List::Search, K::Tab),
        (List::Search, K::Enter),
        (List::Search, K::Space),
        (List::Search, K::ShiftDown),
        (List::Search, K::ShiftUp),
        (List::Marked, K::Tab),
        (List::Marked, K::Enter),
        (List::Marked, K::Space),
        (List::Marked, K::ShiftDown),
        (List::Marked, K::ShiftUp),
        (List::History, K::Enter),
        (List::History, K::R),
        (List::History, K::D),
    ];
    for (list, class) in acts {
        for (index, turns) in [(5, 9), (35, -9)] {
            let case = format!("{list:?} {class:?} {index}");
            let (mut h, fake) = forty(list).await;
            if list == List::Marked {
                // Shift with an arrow has something to mark again.
                for _ in 0..3 {
                    h.press(KeyCode::Char(' ')).await;
                }
                assert_eq!(h.marked().len(), 37);
            }
            h.leave_behind(list, index, turns).await;
            let text = h.selected_text(list.pane()).unwrap();
            let before = h.left();
            let requests = fake.requests().len();
            let words = match list {
                List::Search | List::Marked => "Space Tab Enter: show selected row",
                List::History => "Enter r d x: show selected entry",
            };
            assert!(h.hint_line().contains(words), "{case}");
            h.class(class).await;
            assert_eq!(h.left(), before, "{case}");
            assert_eq!(fake.requests().len(), requests, "{case}");
            assert!(!h.app().view().typing(), "{case}");
            assert_eq!(h.drawn_selected(list.pane()), Some(text.clone()), "{case}");
            assert!(!h.hint_line().contains(words), "{case}");

            h.class(class).await;
            let after = h.left();
            let near = |i: usize| format!("k/{i:02}");
            match (list, class) {
                (List::Search | List::Marked, K::Tab) => {
                    assert_eq!((&after.pattern, after.focus), (&text, Focus::Results));
                    assert_eq!(h.app().view().phase().pattern(), Some(&*text), "{case}");
                }
                (List::Search | List::Marked, K::Enter) => {
                    assert_eq!((&after.pattern, after.focus), (&text, Focus::Pattern));
                }
                (List::Search, K::Space) => assert_eq!(after.marks, [text], "{case}"),
                (List::Search, K::ShiftDown) => {
                    assert_eq!(after.marks, [text, near(index + 1)], "{case}");
                }
                (List::Search, K::ShiftUp) => {
                    assert_eq!(after.marks, [near(index - 1), text], "{case}");
                }
                (List::Marked, K::Space) => {
                    assert_eq!(after.marks.len(), 36, "{case}");
                    assert!(!after.marks.contains(&text), "{case}");
                }
                // They are marked already: only the selection moves.
                (List::Marked, K::ShiftDown) => assert_eq!(h.selected_file(), index + 1),
                (List::Marked, K::ShiftUp) => assert_eq!(h.selected_file(), index - 1),
                (List::History, K::Enter) => {
                    assert_eq!((&after.pattern, after.focus), (&text, Focus::Pattern));
                }
                (List::History, K::R) => {
                    assert_eq!((&after.pattern, after.focus), (&text, Focus::History));
                    assert_eq!(h.app().view().phase().pattern(), Some(&*text), "{case}");
                }
                (List::History, K::D) => {
                    assert_eq!((&after.pattern, after.sheet), (&text, true), "{case}");
                }
                _ => panic!("{case}: what does it do?"),
            }
        }
    }

    // The Marked entry is an entry like the others.
    let (mut h, _fake) = forty(List::History).await;
    h.mark_first_row().await;
    h.leave_behind(List::History, 0, 3).await;
    assert_eq!(h.app().view().history_at(), HistoryAt::OffScreen);
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().view().results_show(), ResultsShow::Search);
    assert_eq!(h.app().view().history_at(), HistoryAt::Marked);
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().view().results_show(), ResultsShow::MarkedList);

    // `d` in the results is about the search. The sheet's selected row names
    // its key, and the window is where it was.
    let (mut h, _fake) = forty(List::Search).await;
    h.leave_behind(List::Search, 5, 9).await;
    let left = h.scroll(Pane::Results);
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    assert_eq!(h.sheet_value(Field::What), "k/05");
    h.press(KeyCode::Esc).await;
    assert_eq!(h.scroll(Pane::Results), left);
}

/// The one key that needs a download to act on.
#[tokio::test(start_paused = true)]
async fn x_shows_an_off_screen_entry_before_it_cancels() {
    let dir = TempDir::new().unwrap();
    let mut h = turned_from(&["d/held-1", "e/1"], &["e/*", "d/*"], dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    assert_eq!(h.app().view().live_downloads(), 1);
    h.turn(Pane::History, 1).await;
    assert!(h.scroll(Pane::History).off_screen());
    h.press(KeyCode::Char('x')).await;
    assert_eq!(h.drawn_selected(Pane::History).as_deref(), Some("d/*"));
    assert!(!h.says().contains("cancel"), "{}", h.says());
    assert_eq!(h.step().await.input, "progress");
    assert_eq!(h.app().view().live_downloads(), 1);
    h.press(KeyCode::Char('x')).await;
    h.until_ended().await;
    assert!(h.entry_line().starts_with('✗'), "{}", h.entry_line());
}

/// `globs` listed in turn on a terminal whose history shows one entry, the
/// wheel having left the newest.
async fn turned_from(keys: &[&str], globs: &[&str], dir: &Path) -> Harness<FakeKeyspace> {
    let (mut h, _fake) = Harness::fake(keys, 100);
    for glob in globs {
        h.listed(glob, dir).await;
    }
    h.resize(WIDTH, 11).await;
    h.turn(Pane::History, 1).await;
    assert!(h.scroll(Pane::History).off_screen());
    h
}

#[tokio::test(start_paused = true)]
async fn a_move_starts_from_the_selected_row_wherever_the_window_is() {
    for list in LISTS {
        let page = list.height() - 1;
        for (index, turns) in [(1usize, 9), (38, -9), (20, 9), (20, -9)] {
            for (class, want) in [
                (KeyClass::Up, index - 1),
                (KeyClass::K, index - 1),
                (KeyClass::Down, index + 1),
                (KeyClass::J, index + 1),
                (KeyClass::PageUp, index.saturating_sub(page)),
                (KeyClass::PageDown, (index + page).min(39)),
                (KeyClass::Home, 0),
                (KeyClass::End, 39),
            ] {
                let case = format!("{list:?} {class:?} {index} {turns}");
                let (mut h, _fake) = forty(list).await;
                h.focus_on(list.focus()).await;
                h.press(KeyCode::Home).await;
                for _ in 0..index {
                    h.press(KeyCode::Down).await;
                }
                h.turn(list.pane(), turns).await;
                // Not all of them are far enough from an end.
                if !h.scroll(list.pane()).off_screen() {
                    assert_eq!(index, 20, "{case}");
                    continue;
                }
                h.class(class).await;
                assert_eq!(h.app().focus(), list.focus(), "{case}");
                assert_eq!(h.scroll(list.pane()).selected(), want, "{case}");
                assert_eq!(
                    h.drawn_selected(list.pane()),
                    h.selected_text(list.pane()),
                    "{case}"
                );
            }
        }
        // Up leaves the results only from a first row on screen.
        let (mut h, _fake) = forty(list).await;
        h.leave_behind(list, 0, 9).await;
        h.press(KeyCode::Up).await;
        assert_eq!(h.app().focus(), list.focus());
        assert_eq!(h.scroll(list.pane()).selected(), 0);
        assert!(h.drawn_selected(list.pane()).is_some());
        h.press(KeyCode::Up).await;
        let leaves = match list {
            List::Search | List::Marked => Focus::Pattern,
            List::History => Focus::History,
        };
        assert_eq!(h.app().focus(), leaves);
    }
}

#[tokio::test(start_paused = true)]
async fn a_started_download_shows_its_entry() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/whole-1", "e/whole-1"];
    let mut h = turned_from(&keys, &["e/*", "d/*"], dir.path()).await;
    h.open_sheet().await;
    assert!(h.scroll(Pane::History).off_screen());
    h.start().await;
    assert_eq!(h.drawn_selected(Pane::History).as_deref(), Some("d/*"));

    // The marked files', from their list.
    let (mut h, _fake) = Harness::fake(&keys, 100);
    for glob in ["e/*", "d/*"] {
        h.listed(glob, dir.path()).await;
    }
    h.mark_first_row().await;
    h.show_marked().await;
    h.resize(WIDTH, 11).await;
    h.turn(Pane::History, 1).await;
    h.press(KeyCode::Char('d')).await;
    assert!(h.scroll(Pane::History).off_screen());
    h.start().await;
    let shown = h.drawn_selected(Pane::History).unwrap();
    assert!(shown.starts_with("Marked: 1 file"), "{shown}");
}
