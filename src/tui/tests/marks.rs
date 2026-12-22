//! Marking files: ARCHITECTURE.md § TUI § Marking files. The tables of what
//! marks a row, what Esc takes away and what the sheet opens on are each
//! enumerated; the rest go through real keys and clicks, and read the marks
//! back from the screen and the disk.

use std::path::Path;

use assert_fs::TempDir;
use ratatui::style::Modifier;

use super::download::{files, five_of_ten, plan_refusal, sheet_on};
use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use crate::tui::downloads::DownloadOf;
use crate::tui::driver::{EscDoes, Question};
use crate::tui::marks::{Marks, Source};
use crate::tui::sheet::{self, About, BoxHolds, Field, Listing, Offer, Opener, StartRefusal, What};
use crate::tui::status;

const SPACE: KeyCode = KeyCode::Char(' ');
const D: KeyCode = KeyCode::Char('d');
/// The first column of a key in the results.
const KEY_LEFT: u16 = 32;

impl<S: PageSource> Harness<S> {
    /// Show the marked files, from the history's first entry.
    pub(super) async fn show_marked(&mut self) {
        self.focus_on(Focus::History).await;
        self.press(KeyCode::Home).await;
        assert_eq!(self.app().view.history_at(), HistoryAt::Marked);
        self.press(KeyCode::Enter).await;
        assert_eq!(self.app().view.results_show(), ResultsShow::MarkedList);
        assert_eq!(self.app().focus(), Focus::Results);
    }

    pub(super) async fn class(&mut self, class: KeyClass) {
        self.send(Event::Key(event_of(class.example())));
        self.step().await;
    }

    /// Mark the row of `key` with Space.
    async fn mark(&mut self, key: &str) {
        self.focus_on(Focus::Results).await;
        self.select_row(key).await;
        self.press(SPACE).await;
        assert!(self.app().view.marks().contains(key), "{key}");
    }

    /// Type `glob` in place of the pattern, which is never empty on the way,
    /// and list it.
    pub(super) async fn search(&mut self, glob: &str) {
        self.issue(glob).await;
        self.run_to_end().await;
    }

    async fn issue(&mut self, glob: &str) {
        self.focus_on(Focus::Pattern).await;
        self.press(KeyCode::Home).await;
        self.type_text(glob).await;
        self.send(Event::Key(KeyEvent::new(
            KeyCode::Char('k'),
            KeyModifiers::CONTROL,
        )));
        self.step().await;
        assert_eq!(self.app().pattern.value(), glob);
        self.press(KeyCode::Enter).await;
    }

    /// List `glob`, which matches nothing, and have it find `rows`.
    async fn search_finds(&mut self, glob: &str, rows: Vec<PrefixResult>) {
        self.issue(glob).await;
        let found = QueryEvent::Matches(rows);
        self.screen
            .apply(Input::Driver(driver::Input::Query(found)))
            .unwrap();
        self.run_to_end().await;
    }

    pub(super) fn marked(&self) -> Vec<&str> {
        self.app()
            .view
            .marks()
            .objects()
            .map(|o| o.key.as_str())
            .collect()
    }

    /// The words on the bottom border of the results' place.
    fn border(&self) -> String {
        let line = row(&self.screen(), HEIGHT - 5);
        let results: String = line.chars().take(80).collect();
        results.trim_matches(|c| "┗━┛└─┘ ".contains(c)).to_owned()
    }

    /// The drawn mark column's first cell on each row of the results.
    fn column(&self, rows: u16) -> String {
        let screen = self.screen();
        (0..rows)
            .map(|i| cell(&screen, 1, RESULTS_TOP + i))
            .collect()
    }

    fn selected_file(&self) -> usize {
        self.app().view.results_scroll().selected
    }

    /// The history's first entry, both lines.
    fn first_entry(&self) -> [String; 2] {
        let screen = self.screen();
        [0, 1].map(|y| history_text(&screen, RESULTS_TOP + y))
    }
}

fn file(key: &str, size: i64) -> PrefixResult {
    PrefixResult::Object(S3Object {
        size,
        ..crate::download::fake::object(key)
    })
}

fn prefix(key: &str) -> PrefixResult {
    PrefixResult::Prefix(key.to_owned())
}

async fn listing(keys: &[&str], glob: &str) -> Harness<FakeKeyspace> {
    let (mut h, _fake) = Harness::fake(keys, 100);
    h.search(glob).await;
    h
}

// ---------------------------------------------------------------------
// The tables
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum RowKind {
    Unmarked,
    Marked,
    Prefix,
    NoRow,
}

/// What marking does on the middle of three rows.
#[derive(Debug, PartialEq)]
struct Marks3 {
    /// Whether it is marked afterwards.
    middle: bool,
    /// The row that is selected afterwards.
    selected: usize,
    /// Whether that row was marked too.
    lands: bool,
    refused: bool,
}

/// K1 to K4, written out; `None` for what can't happen.
fn mark_cell(marking: Marking, kind: RowKind, show: ResultsShow) -> Option<Marks3> {
    use Marking as M;
    use RowKind as R;
    let does = |middle, selected, lands, refused| {
        Some(Marks3 {
            middle,
            selected,
            lands,
            refused,
        })
    };
    match (marking, kind, show) {
        (_, R::Prefix, ResultsShow::MarkedList) => None,
        // A click is on a row.
        (M::Toggle, R::NoRow, _) => None,
        (M::ToggleAndDown | M::RunDown | M::RunUp, R::NoRow, _) => does(false, 0, false, false),
        (M::ToggleAndDown, R::Unmarked, _) => does(true, 2, false, false),
        (M::ToggleAndDown, R::Marked, _) => does(false, 2, false, false),
        (M::Toggle, R::Unmarked, _) => does(true, 1, false, false),
        (M::Toggle, R::Marked, _) => does(false, 1, false, false),
        (M::ToggleAndDown | M::Toggle, R::Prefix, ResultsShow::Search) => {
            does(false, 1, false, true)
        }
        (M::RunDown, R::Unmarked | R::Marked, _) => does(true, 2, true, false),
        (M::RunUp, R::Unmarked | R::Marked, _) => does(true, 0, true, false),
        (M::RunDown, R::Prefix, ResultsShow::Search) => does(false, 2, true, false),
        (M::RunUp, R::Prefix, ResultsShow::Search) => does(false, 0, true, false),
    }
}

#[tokio::test(start_paused = true)]
async fn mark_table_is_exhaustive() {
    const KEYS: [&str; 3] = ["d/a", "d/b", "d/c"];
    for marking in [
        Marking::ToggleAndDown,
        Marking::Toggle,
        Marking::RunDown,
        Marking::RunUp,
    ] {
        for kind in [
            RowKind::Unmarked,
            RowKind::Marked,
            RowKind::Prefix,
            RowKind::NoRow,
        ] {
            for show in RESULTS_SHOW {
                let case = format!("{marking:?} {kind:?} {show:?}");
                let Some(want) = mark_cell(marking, kind, show) else {
                    continue;
                };
                let rows = match (kind, show) {
                    (RowKind::NoRow, ResultsShow::Search) => vec![],
                    (RowKind::Prefix, _) => vec![file("d/a", 1), prefix("d/b"), file("d/c", 1)],
                    _ => KEYS.map(|key| file(key, 1)).into(),
                };
                let (mut h, _fake) = Harness::fake(&["x"], 100);
                h.search_finds("d/*", rows).await;
                h.focus_on(Focus::Results).await;
                // The other rows are marked in the list, as all are at first.
                let others = match (kind, show) {
                    (RowKind::NoRow, ResultsShow::MarkedList) => {
                        h.mark("d/a").await;
                        h.show_marked().await;
                        h.press(SPACE).await;
                        h.show_marked().await;
                        assert_eq!(h.app().view.results_len(), 0);
                        false
                    }
                    (_, ResultsShow::MarkedList) => {
                        for key in KEYS {
                            h.mark(key).await;
                        }
                        h.show_marked().await;
                        h.press(KeyCode::Down).await;
                        if kind == RowKind::Unmarked {
                            h.press(SPACE).await;
                            h.press(KeyCode::Up).await;
                        }
                        true
                    }
                    (_, ResultsShow::Search) => {
                        if kind == RowKind::Marked {
                            h.mark("d/b").await;
                            h.press(KeyCode::Up).await;
                        } else {
                            h.press(KeyCode::Down).await;
                        }
                        false
                    }
                };
                match marking {
                    Marking::ToggleAndDown => {
                        h.press(SPACE).await;
                    }
                    Marking::Toggle => h.click((1, RESULTS_TOP + 1)).await,
                    Marking::RunDown => h.class(KeyClass::ShiftDown).await,
                    Marking::RunUp => h.class(KeyClass::ShiftUp).await,
                }
                let marked = |i: usize| {
                    if i == 1 {
                        want.middle
                    } else {
                        others || (want.lands && want.selected == i)
                    }
                };
                let keys: Vec<&str> = (0..3).filter(|i| marked(*i)).map(|i| KEYS[i]).collect();
                assert_eq!(h.marked(), keys, "{case}");
                assert_eq!(h.selected_file(), want.selected, "{case}");
                assert_eq!(
                    h.app().view.mark_refused().is_some(),
                    want.refused,
                    "{case}"
                );
                assert_eq!(h.app().focus(), Focus::Results, "{case}");
            }
        }
    }
}

/// What Esc can find to take away, beside the marked list and the marks.
#[derive(Debug, Clone, Copy, PartialEq)]
enum There {
    Asked(Question),
    Pressed,
    Copied,
    Refused,
    Nothing,
}

/// E1 to E5, written out; `None` for what can't happen.
fn esc_cell(there: There, show: ResultsShow, marks: HasMarks) -> Option<EscDoes> {
    match (there, show, marks) {
        // The list has no prefix and is left before the marks are asked
        // about, and with none there is no question.
        (There::Refused | There::Asked(Question::ClearMarks), ResultsShow::MarkedList, _)
        | (There::Asked(Question::ClearMarks), ResultsShow::Search, HasMarks::No) => None,
        (There::Asked(Question::ClearMarks), ResultsShow::Search, HasMarks::Yes) => {
            Some(EscDoes::Clear)
        }
        (
            There::Asked(Question::Quit) | There::Pressed | There::Copied | There::Refused,
            ResultsShow::Search | ResultsShow::MarkedList,
            _,
        ) => Some(EscDoes::TakeAway),
        (There::Nothing, ResultsShow::MarkedList, _) => Some(EscDoes::LeaveList),
        (There::Nothing, ResultsShow::Search, HasMarks::Yes) => Some(EscDoes::Ask),
        (There::Nothing, ResultsShow::Search, HasMarks::No) => Some(EscDoes::Nothing),
    }
}

#[tokio::test(start_paused = true)]
async fn esc_table_is_exhaustive() {
    let dir = TempDir::new().unwrap();
    for there in [
        There::Asked(Question::Quit),
        There::Asked(Question::ClearMarks),
        There::Pressed,
        There::Copied,
        There::Refused,
        There::Nothing,
    ] {
        for show in RESULTS_SHOW {
            for marks in HAS_MARKS {
                let case = format!("{there:?} {show:?} {marks:?}");
                let Some(want) = esc_cell(there, show, marks) else {
                    continue;
                };
                let mut h = sheet_on(&["d/held-1", "d/held-2", "d/p/x"], "d/*", &dir).await;
                h.press(KeyCode::Esc).await;
                if there == There::Asked(Question::Quit) {
                    h.press(KeyCode::Enter).await;
                    h.start().await;
                }
                if marks == HasMarks::Yes || show == ResultsShow::MarkedList {
                    h.mark("d/held-1").await;
                    h.mark("d/held-2").await;
                }
                if show == ResultsShow::MarkedList {
                    h.show_marked().await;
                    if marks == HasMarks::No {
                        h.press(SPACE).await;
                        h.press(SPACE).await;
                    }
                }
                let kept = h.app().view.marks().total();
                h.focus_on(Focus::Results).await;
                let at = (KEY_LEFT, RESULTS_TOP);
                match there {
                    There::Asked(Question::Quit) => {
                        h.press(KeyCode::Char('q')).await;
                    }
                    There::Asked(Question::ClearMarks) => {
                        h.press(KeyCode::Esc).await;
                    }
                    There::Pressed => {
                        h.mouse(LEFT_DOWN, at).await;
                    }
                    There::Copied => {
                        h.drag(at, (KEY_LEFT + 1, RESULTS_TOP)).await;
                    }
                    There::Refused => {
                        h.select_row("d/p/").await;
                        h.press(SPACE).await;
                        assert!(h.app().view.mark_refused().is_some());
                    }
                    There::Nothing => {}
                }
                assert_eq!(h.screen.esc_does(), want, "{case}");
                h.press(KeyCode::Esc).await;
                let view = &h.app().view;
                assert!(h.screen.selection().is_none() && view.mark_refused().is_none());
                let asked = (want == EscDoes::Ask).then_some(Question::ClearMarks);
                assert_eq!(view.asked(), asked, "{case}");
                let shows = if want == EscDoes::LeaveList {
                    ResultsShow::Search
                } else {
                    show
                };
                assert_eq!(view.results_show(), shows, "{case}");
                let left = if want == EscDoes::Clear {
                    Matched::default()
                } else {
                    kept
                };
                assert_eq!(view.marks().total(), left, "{case}");
                assert_eq!(h.app().focus(), Focus::Results, "{case}");
            }
        }
    }
}

/// Which marks there are, as far as a sheet for the box's glob tells them
/// apart.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Made {
    None,
    /// One for the box's glob and one for another.
    ForThis,
    ForOthers,
}

/// The table of ARCHITECTURE.md § TUI § Marking files § Downloading marked
/// files, written out.
fn offer_row(opener: Opener, show: ResultsShow, holds: BoxHolds, made: Made) -> Offer {
    let search = |first| Offer {
        about: About::Search,
        first,
    };
    let marked = Offer {
        about: About::Marked,
        first: What::Marked,
    };
    match (opener, show, holds) {
        (Opener::Marks, _, _) => marked,
        (Opener::Box, ResultsShow::MarkedList, BoxHolds::Issued) => marked,
        (Opener::Entry, _, _) => search(What::Matched),
        (Opener::Box, ResultsShow::Search, _)
        | (Opener::Box, ResultsShow::MarkedList, BoxHolds::Other) => match made {
            Made::ForThis => search(What::Marked),
            Made::None | Made::ForOthers => search(What::Matched),
        },
    }
}

fn choices_row(about: About, listing: Listing, made: Made) -> Vec<What> {
    if about == About::Marked {
        return vec![What::Marked];
    }
    let mut choices = vec![What::Matched];
    choices.extend((listing == Listing::Yes).then_some(What::WithLater));
    choices.push(What::Row);
    choices.extend((made != Made::None).then_some(What::Marked));
    choices
}

#[tokio::test(start_paused = true)]
async fn the_sheet_offers_what_the_person_is_working_on() {
    for made in [Made::None, Made::ForThis, Made::ForOthers] {
        let mut marks = Marks::default();
        let mut add = |key, glob| {
            marks.add(&crate::download::fake::object(key), &Source::of(glob));
        };
        match made {
            Made::None => {}
            Made::ForThis => {
                add("a/1", "a/*");
                add("b/1", "b/*");
            }
            Made::ForOthers => add("b/1", "b/*"),
        }
        for show in RESULTS_SHOW {
            for opener in [Opener::Box, Opener::Entry, Opener::Marks] {
                for holds in [BoxHolds::Issued, BoxHolds::Other] {
                    let case = format!("{opener:?} {show:?} {holds:?} {made:?}");
                    let offer = sheet::offer(opener, show, "a/*", holds, &marks);
                    assert_eq!(offer, offer_row(opener, show, holds, made), "{case}");
                    for listing in [Listing::Yes, Listing::No] {
                        let choices = sheet::choices(offer.about, listing, &marks);
                        assert_eq!(choices, choices_row(offer.about, listing, made), "{case}");
                        assert!(choices.contains(&offer.first), "{case}");
                    }
                }
            }
            // `d` in the marked list needs no glob in the box.
            let offer = sheet::offer(Opener::Marks, show, "", BoxHolds::Other, &marks);
            assert_eq!(offer.about, About::Marked);
        }
    }

    // A search is its glob: a re-run, a raised limit and the glob recalled
    // after another are the search the mark was made in.
    for way in ["r", "limit", "recall"] {
        let (mut h, _fake) = Harness::fake(&["d/whole-1", "d/whole-2", "e/x"], 100);
        h.focus_on(Focus::Pattern).await;
        h.type_text("d/*").await;
        h.press(KeyCode::Enter).await;
        if way == "limit" {
            let hit = PrefixLimit::at(small(2), "*", 5);
            h.screen
                .apply(Input::Driver(driver::Input::Query(
                    QueryEvent::LimitReached(hit),
                )))
                .unwrap();
        }
        h.run_to_end().await;
        h.mark("d/whole-1").await;
        match way {
            "r" => {
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Char('r')).await;
            }
            "limit" => {
                h.focus_on(Focus::Limit).await;
                h.clear_line().await;
                h.type_text("9").await;
                h.press(KeyCode::Enter).await;
            }
            _ => {
                h.search("e/*").await;
                h.focus_on(Focus::Results).await;
                h.press(D).await;
                assert_eq!(h.sheet_value(Field::What), "all matches", "e/* has none");
                h.press(KeyCode::Esc).await;
                h.focus_on(Focus::History).await;
                h.press(KeyCode::End).await;
                h.press(KeyCode::Enter).await;
                h.press(KeyCode::Enter).await;
            }
        }
        // Before its first match too.
        h.focus_on(Focus::Results).await;
        h.press(D).await;
        assert_eq!(h.sheet_value(Field::What), "1 marked", "{way}");
        assert_eq!(plan_refusal(&h), None, "{way}");
        h.press(KeyCode::Esc).await;
        // On its entry the sheet names that entry.
        h.run_to_end().await;
        h.focus_on(Focus::History).await;
        h.press(KeyCode::End).await;
        h.press(KeyCode::Up).await;
        h.press(KeyCode::Down).await;
        h.press(D).await;
        assert_ne!(h.sheet_value(Field::What), "1 marked", "{way}");
        h.press(KeyCode::Left).await;
        assert_eq!(h.sheet_value(Field::What), "1 marked", "{way}");
    }

    // Recalled, its marks are saved before its first match arrives.
    let dir = TempDir::new().unwrap();
    let mut h = sheet_on(&["d/whole-1", "d/whole-2", "e/x"], "d/*", &dir).await;
    h.press(KeyCode::Esc).await;
    h.mark("d/whole-1").await;
    h.search("e/*").await;
    h.issue("d/*").await;
    assert_eq!(phase(&h), "Running");
    assert_eq!(h.row_keys(), ["e/x"], "none has come");
    h.focus_on(Focus::Results).await;
    h.press(D).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-1"]);

    // Under a glob that doesn't parse, a mark on the rows left there is the
    // earlier glob's.
    let mut h = listing(&["d/whole-1"], "d/*").await;
    h.search("{").await;
    h.mark("d/whole-1").await;
    h.press(D).await;
    let refusal = plan_refusal(&h);
    assert!(
        matches!(refusal, Some(StartRefusal::BadGlob { message: _ })),
        "{refusal:?}"
    );
    h.press(KeyCode::Left).await;
    assert_eq!(plan_refusal(&h), None);
    assert!(
        h.sheet_says(WIDTH)
            .starts_with("1 object · 0 B · 1 of them marked in other searches"),
        "{}",
        h.sheet_says(WIDTH)
    );
    h.press(KeyCode::Esc).await;

    // The button with the list shown: about the marks while the box holds
    // the search behind it, else about the box's glob, which it runs. `d`
    // there is about the marks and leaves a typed glob to wait.
    let mut h = listing(&["d/whole-1", "e/x"], "d/*").await;
    h.mark("d/whole-1").await;
    h.show_marked().await;
    h.open_sheet().await;
    assert_eq!(h.sheet_lines(WIDTH)[0], "What    1 marked");
    assert!(!h.hint_line().contains("change"), "{}", h.hint_line());
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::Pattern).await;
    h.backspaces(3).await;
    assert_eq!(h.app().view.results_show(), ResultsShow::Search, "emptied");
    h.show_marked().await;
    h.press(D).await;
    assert_eq!(h.sheet_value(Field::What), "1 marked", "an empty box");
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::Pattern).await;
    h.type_text("e/*").await;
    h.focus_on(Focus::Results).await;
    h.press(D).await;
    assert_eq!(h.sheet_value(Field::What), "1 marked", "a typed glob");
    assert!(!h.app().view.typing());
    assert_eq!(phase(&h), "Idle");
    h.press(KeyCode::Esc).await;
    h.open_sheet().await;
    assert_eq!(h.app().view.phase().pattern(), Some("e/*"));
    assert_eq!(h.app().view.results_show(), ResultsShow::Search);
    h.run_to_end().await;
    assert_eq!(h.sheet_value(Field::What), "all matches");
}

/// Rows 45 to 48, in every phase.
#[tokio::test(start_paused = true)]
async fn marks_and_esc_change_no_query() {
    for kind in PHASES {
        let (mut h, reached, _release) = parked_p();
        h.list("p/00?").await;
        h.mark("p/001").await;
        h.focus_on(Focus::Pattern).await;
        h.clear_line().await;
        match kind {
            PhaseKind::Idle => {}
            PhaseKind::Running => {
                h.type_text("p/**").await;
                h.press(KeyCode::Enter).await;
                h.until_parked(&reached, 1).await;
            }
            PhaseKind::Ending => {
                h.type_text("p/00?").await;
                h.press(KeyCode::Enter).await;
                h.step_until(|h| phase(h) == "Ending").await;
            }
            PhaseKind::Ended => h.search("p/00?").await,
        }
        let query = h.app().view.phase().id();
        h.focus_on(Focus::Results).await;
        h.press(SPACE).await;
        h.press(KeyCode::Esc).await;
        assert_eq!(h.app().view.asked(), Some(Question::ClearMarks));
        h.show_marked().await;
        // A glob typed just before waits in the box.
        h.focus_on(Focus::Pattern).await;
        h.type_text("x").await;
        assert!(h.app().view.typing());
        h.focus_on(Focus::Results).await;
        h.press(D).await;
        assert!(h.app().sheet.is_some() && !h.app().view.typing());
        assert_eq!(h.app().view.phase().id(), query, "{kind:?}");
        assert_eq!(phase(&h), format!("{kind:?}"));
    }
}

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
        assert!(h.app().pattern.value().ends_with(' '), "{focus:?}");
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
        assert_eq!(h.app().view.mark_refused(), None);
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
    h.press(KeyCode::F(5)).await;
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
    assert_eq!(h.app().view.mark_refused(), None);
}

/// M20.
#[tokio::test(start_paused = true)]
async fn a_click_in_the_mark_column_marks_the_row() {
    let mut h = listing(&KEYS, "foo/*").await;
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
        h.screen
            .apply(Input::Driver(driver::Input::Query(
                QueryEvent::LimitReached(hit),
            )))
            .unwrap();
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
    let mut h = sheet_on(&["d/held-1", "d/held-2"], "d/*", &dir).await;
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
    assert_eq!(h.app().view.asked(), None);
    // An Esc in the sheet is the sheet's.
    h.press(D).await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view.asked(), None);
    h.press(KeyCode::Esc).await;
    assert_eq!(h.says(), ASKED);

    // The last download ending leaves this question.
    for _ in 0..2 {
        h.s3.release.notify_one();
        h.step().await;
    }
    h.until_ended().await;
    assert_eq!(h.says(), ASKED);
    h.press(KeyCode::Esc).await;
    assert_eq!((h.marked().len(), h.border().as_str()), (0, ""));
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view.asked(), None, "nothing is left to clear");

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

/// Where a string of typed text begins.
#[derive(Debug, Clone, Copy, PartialEq)]
enum From {
    Control(Focus),
    MarkedList,
    MarkedEntry,
}

/// Whether the design lists `text`, then Enter, as a start of the marked
/// files, with two files marked for another glob than the current one's.
fn takes_marks(from: From, text: &str) -> bool {
    match from {
        // Marking one for this glob makes the marks what the sheet opens on.
        From::Control(Focus::Results) => matches!(text, " d" | "j d" | "  d" | " jd" | " kd"),
        // The moves reach the marked entry, above the newest.
        From::Control(Focus::History) => matches!(text, "kd" | "kkd" | "jkkd" | "rkd"),
        From::Control(Focus::Pattern | Focus::Limit | Focus::Download) => false,
        // Two Spaces there unmark both files.
        From::MarkedList => matches!(text, "d" | " d" | "jd" | "j d" | " jd" | " kd"),
        From::MarkedEntry => matches!(text, "d" | "kd" | "rd" | "xd" | "kkd" | "jkkd" | "rkd"),
    }
}

/// Files marked and forgotten are neither lost nor downloaded by a glob
/// typed or pasted with the focus elsewhere than the pattern box.
#[tokio::test(start_paused = true)]
async fn no_typed_text_clears_the_marks_or_takes_old_ones() {
    const LETTERS: [char; 8] = ['d', 'j', 'k', 'q', 'r', 'x', 'a', ' '];
    const OLD: [&str; 2] = ["bar/missing-1", "bar/missing-2"];
    let dir = TempDir::new().unwrap();
    let mut texts: Vec<String> = LETTERS.map(String::from).to_vec();
    for a in LETTERS {
        texts.extend(LETTERS.map(|b| format!("{a}{b}")));
    }
    texts.extend(
        [
            "j d", "  d", " jd", " kd", "kkd", "jkkd", "rkd", "foo/d", "prod",
        ]
        .map(str::to_owned),
    );
    let froms = [
        From::Control(Focus::Pattern),
        From::Control(Focus::Download),
        From::Control(Focus::Results),
        From::Control(Focus::History),
        From::MarkedList,
        From::MarkedEntry,
    ];
    let mut started = 0;
    for from in froms {
        for text in &texts {
            // From these every string is typed as it is.
            let types = matches!(from, From::Control(Focus::Pattern | Focus::Download));
            if types && text.chars().count() == 2 {
                continue;
            }
            let case = format!("{text:?} from {from:?}");
            let rows = ["foo/missing-1", "foo/missing-2", OLD[0], OLD[1]];
            let (mut h, _fake) = Harness::fake(&rows, 100);
            h.listed("bar/*", dir.path()).await;
            for key in OLD {
                h.mark(key).await;
            }
            h.search("foo/*").await;
            match from {
                From::Control(focus) => h.focus_on(focus).await,
                From::MarkedList => h.show_marked().await,
                From::MarkedEntry => {
                    h.focus_on(Focus::History).await;
                    h.press(KeyCode::Home).await;
                }
            }
            let mut quit = false;
            for c in text.chars().chain(['\n']) {
                let code = if c == '\n' {
                    KeyCode::Enter
                } else {
                    KeyCode::Char(c)
                };
                let sheet = h.app().sheet.is_some();
                quit |= h.press(code).await.flow == Flow::Quit;
                if quit {
                    break;
                }
                if !sheet && h.app().sheet.is_some() {
                    h.until_quiet().await;
                }
            }
            let took = h
                .app()
                .view
                .downloads()
                .iter()
                .any(|download| *download.of() == DownloadOf::Marked);
            assert_eq!(took, takes_marks(from, text), "{case}");
            started += usize::from(took);
            // Only a Space on them unmarks them.
            let first = text.starts_with(' ') || text.starts_with("j ");
            if !(from == From::MarkedList && first) {
                assert!(OLD.iter().all(|key| h.marked().contains(key)), "{case}");
            }
        }
    }
    assert!(started > 0);
}

// ---------------------------------------------------------------------
// The marked list
// ---------------------------------------------------------------------

/// Row 46.
#[tokio::test(start_paused = true)]
async fn the_marked_list_shows_unmarked_files_until_it_is_left() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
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
    assert_eq!(h.app().view.results_len(), 1);

    // The search goes on behind it, and is as it was left.
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.app().view.results_show(), ResultsShow::MarkedList);
    assert!(h.says().starts_with("10 matches"), "{}", h.says());
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view.results_show(), ResultsShow::Search);
    assert_eq!(
        (h.app().view.results_len(), h.selected_file()),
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
                assert_eq!(h.app().pattern.value(), file);
            }
            "Enter" => {
                h.press(KeyCode::Enter).await;
                assert_eq!(h.app().pattern.value(), file);
                assert_eq!(h.app().view.results_show(), ResultsShow::MarkedList);
                h.press(KeyCode::Enter).await;
            }
            "typing" => {
                h.press(KeyCode::Char('x')).await;
                assert_eq!(h.app().view.results_show(), ResultsShow::MarkedList);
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
        assert_eq!(h.app().view.results_show(), ResultsShow::Search, "{way}");
        assert_eq!(h.marked().len(), 1, "{way}");
        if h.app().sheet.is_some() {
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
    assert_eq!(h.app().view.history_at(), HistoryAt::Query);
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
        let mut h = sheet_on(&[key], pattern, &dir).await;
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
    assert_eq!(h.app().view.history_at(), HistoryAt::Marked);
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
    h.s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(h.says(), format!("saved 3 marked files · 0 B · to {to}"));
    assert_eq!(h.first_entry()[1], "✓ saved 3 files");
    assert_eq!(h.marked().len(), 3);

    // Cleared, the entry stays, since it is where they are followed.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Esc).await;
    h.press(KeyCode::Esc).await;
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
    let mut h = sheet_on(&["d/held-1", "d/held-2"], "d/*", &dir).await;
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

#[tokio::test(start_paused = true)]
async fn quitting_with_marks_does_not_ask() {
    let mut h = listing(&KEYS, "foo/*").await;
    h.mark("foo/a").await;
    assert_eq!(h.press(KeyCode::Char('q')).await.flow, Flow::Quit);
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
        let looked = |h: &Harness<FakeKeyspace>| h.app().view.marks().take_looked();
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
    let mut h = listing(&keys, "foo/*").await;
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
    let low = h.app().view.results_scroll();
    assert!(low.offset > 0);
    h.resize(WIDTH, 16).await;
    assert_eq!(h.app().view.results_scroll(), low);
}

#[tokio::test(start_paused = true)]
async fn the_newest_query_is_selected_once_the_marked_entry_is_gone() {
    let mut h = listing(&KEYS, "bar/*").await;
    h.search("foo/*").await;
    h.mark("foo/a").await;
    h.show_marked().await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view.history_at(), HistoryAt::Marked);
    h.press(KeyCode::Esc).await;
    h.press(KeyCode::Esc).await;
    assert!(h.marked().is_empty());
    assert_eq!(h.selected_glob().as_deref(), Some("foo/*"));
}
