//! Marking files: ARCHITECTURE.md § TUI § Marking files. The tables of what
//! marks a row, what Esc takes away and what the sheet opens on are each
//! enumerated through real keys and clicks.

use assert_fs::TempDir;

use super::*;
use crate::app::downloads::DownloadOf;
use crate::app::driver::{EscDoes, Question, QuitBy, Target};
use crate::app::input::HasMarks;
use crate::app::marks::{Marks, Source};
use crate::app::sheet::{About, BoxHolds, Listing, Offer, Opener, StartRefusal, What};

const SPACE: KeyCode = KeyCode::Char(' ');
const D: KeyCode = KeyCode::Char('d');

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
                        assert_eq!(h.app().view().results_len(), 0);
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
                    Marking::Toggle => {
                        let row = h.app().view().row_ref(Pane::Results, 1).unwrap();
                        h.feed(Input::Press);
                        h.feed(Input::Click(Target::Mark(row)));
                    }
                    Marking::RunDown => {
                        h.class(KeyClass::ShiftDown).await;
                    }
                    Marking::RunUp => {
                        h.class(KeyClass::ShiftUp).await;
                    }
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
                    h.app().view().mark_refused().is_some(),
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
    /// Text that is selected on the screen, which the app drops.
    Text,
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
            There::Asked(Question::Quit(QuitBy::Key | QuitBy::Window) | Question::Leave)
            | There::Text
            | There::Refused,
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
        There::Asked(Question::Quit(QuitBy::Key)),
        There::Asked(Question::Quit(QuitBy::Window)),
        There::Asked(Question::ClearMarks),
        There::Asked(Question::Leave),
        There::Text,
        There::Refused,
        There::Nothing,
    ] {
        for show in RESULTS_SHOW {
            for marks in [HasMarks::No, HasMarks::Yes] {
                let case = format!("{there:?} {show:?} {marks:?}");
                let Some(want) = esc_cell(there, show, marks) else {
                    continue;
                };
                let mut h =
                    Harness::sheet_on(&["d/held-1", "d/held-2", "d/p/x"], "d/*", dir.path()).await;
                h.press(KeyCode::Esc).await;
                if matches!(there, There::Asked(Question::Quit(_) | Question::Leave)) {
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
                let kept = h.app().view().marks().total();
                h.focus_on(Focus::Results).await;
                match there {
                    There::Asked(Question::Quit(QuitBy::Key)) => {
                        h.press(KeyCode::Char('q')).await;
                    }
                    There::Asked(Question::Quit(QuitBy::Window)) => {
                        h.feed(Input::Close);
                    }
                    There::Asked(Question::ClearMarks) => {
                        h.press(KeyCode::Esc).await;
                    }
                    There::Asked(Question::Leave) => {
                        h.class(KeyClass::CtrlO).await;
                    }
                    There::Refused => {
                        h.select_row("d/p/").await;
                        h.press(SPACE).await;
                        assert!(h.app().view().mark_refused().is_some());
                    }
                    There::Text | There::Nothing => {}
                }
                let selected = match there {
                    There::Text => Selected::InPane,
                    There::Asked(_) | There::Refused | There::Nothing => Selected::Nothing,
                };
                let does = h.app().view().esc_does(selected);
                assert_eq!(does, want, "{case}");
                h.feed(Input::Key {
                    key: plain(KeyCode::Esc),
                    held: Held::No,
                    selected,
                });
                let view = h.app().view();
                assert_eq!(view.mark_refused(), None, "{case}");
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
            h.feed(Input::Query(QueryEvent::LimitReached(hit)));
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
    let mut h = Harness::sheet_on(&["d/whole-1", "d/whole-2", "e/x"], "d/*", dir.path()).await;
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
    let mut h = Harness::listing(&["d/whole-1"], "d/*").await;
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
        h.sheet_says()
            .starts_with("1 object · 0 B · 1 of them marked in other searches"),
        "{}",
        h.sheet_says()
    );
    h.press(KeyCode::Esc).await;

    // The button with the list shown: about the marks while the box holds
    // the search behind it, else about the box's glob, which it runs. `d`
    // there is about the marks and leaves a typed glob to wait.
    let mut h = Harness::listing(&["d/whole-1", "e/x"], "d/*").await;
    h.mark("d/whole-1").await;
    h.show_marked().await;
    h.open_sheet().await;
    assert_eq!(h.sheet_value(Field::What), "1 marked");
    assert!(!h.hint_line().contains("change"), "{}", h.hint_line());
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::Pattern).await;
    h.backspaces(3).await;
    assert_eq!(
        h.app().view().results_show(),
        ResultsShow::Search,
        "emptied"
    );
    h.show_marked().await;
    h.press(D).await;
    assert_eq!(h.sheet_value(Field::What), "1 marked", "an empty box");
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::Pattern).await;
    h.type_text("e/*").await;
    h.focus_on(Focus::Results).await;
    h.press(D).await;
    assert_eq!(h.sheet_value(Field::What), "1 marked", "a typed glob");
    assert!(!h.app().view().typing());
    assert_eq!(phase(&h), "Idle");
    h.press(KeyCode::Esc).await;
    h.open_sheet().await;
    assert_eq!(h.app().view().phase().pattern(), Some("e/*"));
    assert_eq!(h.app().view().results_show(), ResultsShow::Search);
    h.run_to_end().await;
    assert_eq!(h.sheet_value(Field::What), "all matches");
}

/// Rows 45 to 48, in every phase.
#[tokio::test(start_paused = true)]
async fn marks_and_esc_change_no_query() {
    for kind in PHASES {
        let (mut h, reached, _release) = Harness::parked_p();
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
        let query = h.app().view().phase().id();
        h.focus_on(Focus::Results).await;
        h.press(SPACE).await;
        h.press(KeyCode::Esc).await;
        assert_eq!(h.app().view().asked(), Some(Question::ClearMarks));
        h.show_marked().await;
        // A glob typed just before waits in the box.
        h.focus_on(Focus::Pattern).await;
        h.type_text("x").await;
        assert!(h.app().view().typing());
        h.focus_on(Focus::Results).await;
        h.press(D).await;
        assert!(h.app().sheet().is_some() && !h.app().view().typing());
        assert_eq!(h.app().view().phase().id(), query, "{kind:?}");
        assert_eq!(phase(&h), format!("{kind:?}"));
    }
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
                let sheet = h.app().sheet().is_some();
                quit |= h.press(code).await.flow == Flow::Quit;
                if quit {
                    break;
                }
                if !sheet && h.app().sheet().is_some() {
                    h.until_quiet().await;
                }
            }
            let took = h
                .app()
                .view()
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

#[tokio::test(start_paused = true)]
async fn quitting_with_marks_does_not_ask() {
    let mut h = Harness::listing(&KEYS, "foo/*").await;
    h.mark("foo/a").await;
    assert_eq!(h.press(KeyCode::Char('q')).await.flow, Flow::Quit);
}

#[tokio::test(start_paused = true)]
async fn the_newest_query_is_selected_once_the_marked_entry_is_gone() {
    let mut h = Harness::listing(&KEYS, "bar/*").await;
    h.search("foo/*").await;
    h.mark("foo/a").await;
    h.show_marked().await;
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().view().history_at(), HistoryAt::Marked);
    h.press(KeyCode::Esc).await;
    h.press(KeyCode::Esc).await;
    assert!(h.marked().is_empty());
    assert_eq!(h.selected_glob().as_deref(), Some("foo/*"));
}
