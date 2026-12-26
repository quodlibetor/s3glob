//! The help over an open bucket (ARCHITECTURE.md § TUI § The help). The start
//! screen's is in `start::help`.

use super::*;
use crate::app::driver::{Question, QuitBy};
use crate::app::help::{Act, EXAMPLES, HelpClick, HelpOf, Row, examples, lead, rows};
use crate::app::look::fake::{Reply, Then as AndThen, cut_tar};
use crate::app::look::{Look, offers};
use crate::cache::Cache;
use crate::download::fake::names;

fn press(key: Key, held: Held) -> Input {
    Input::Key {
        key,
        held,
        selected: Selected::Nothing,
    }
}

fn class(class: KeyClass) -> Input {
    press(class.example(), Held::No)
}

/// The keys that open the help, and on which tab.
pub(super) const OPENERS: [(KeyClass, HelpTab); 2] = [
    (KeyClass::F1, HelpTab::Patterns),
    (KeyClass::Question, HelpTab::Keys),
];

/// When a held key first comes again, as systems have it.
pub(super) const FIRST_REPEATS: [Duration; 4] = [
    Duration::from_millis(30),
    Duration::from_millis(400),
    Duration::from_millis(500),
    Duration::from_millis(660),
];

/// `d/*` listed, of an app that has these keys.
async fn listed(keymap: Keymap) -> Harness<FakeKeyspace> {
    let keys = ["d/c/x", "d/held-1", "d/whole-1"].map(str::to_owned);
    let fixture = Fixture::over(|clock| Cache::new(FakeKeyspace::new(keys, 100), clock));
    let Fixture {
        clock: _,
        cache,
        s3,
    } = &fixture;
    let policy = ErrorPolicy::KeepGoing;
    let config = config(cache, s3, "bkt", "d/*", glob_options(100), policy, None);
    let mut h = Harness::on(fixture, with_keymap(config, keymap));
    h.run_to_end().await;
    h
}

/// All that a key could change behind the help.
fn behind(h: &Harness<FakeKeyspace>) -> impl PartialEq + std::fmt::Debug + use<> {
    let app = h.app();
    let limit = app.limit_box().map(|limit| limit.text().value().to_owned());
    let texts = (
        app.pattern().value().to_owned(),
        app.pattern().cursor(),
        limit,
    );
    let lists = (
        h.row_keys(),
        h.selected_file(),
        h.selected_glob(),
        app.view().marks().total(),
        app.view().results_show(),
    );
    let work = (
        phase(h),
        app.view().typing(),
        app.view().downloads().len(),
        h.fixture().s3.objects.gets().len(),
        h.driver().session_history().len(),
    );
    (app.focus(), texts, lists, work)
}

/// Rows H4 to H9, by key.
#[derive(Debug, PartialEq)]
enum Does {
    Nothing,
    Closes,
    Turns,
    Scrolls(Move),
    Quits,
}

fn help_row(class: KeyClass) -> Does {
    use KeyClass as K;
    match class {
        K::CtrlC => Does::Quits,
        K::Esc => Does::Closes,
        K::Tab
        | K::BackTab
        | K::Right
        | K::RightNotAtEnd
        | K::CtrlRight
        | K::Left
        | K::LeftNotAtStart
        | K::CtrlLeft => Does::Turns,
        K::Up | K::ShiftUp | K::K => Does::Scrolls(Move::Up),
        K::Down | K::ShiftDown | K::CtrlDown | K::J => Does::Scrolls(Move::Down),
        K::PageUp => Does::Scrolls(Move::PageUp),
        K::PageDown | K::Space => Does::Scrolls(Move::PageDown),
        K::Home => Does::Scrolls(Move::Home),
        K::End => Does::Scrolls(Move::End),
        K::F1
        | K::Question
        | K::CtrlO
        | K::CtrlL
        | K::CtrlR
        | K::Enter
        | K::Q
        | K::R
        | K::D
        | K::P
        | K::E
        | K::X
        | K::Char
        | K::Digit
        | K::ShiftChar
        | K::CtrlChar
        | K::AltChar
        | K::SuperChar
        | K::Backspace
        | K::Unused => Does::Nothing,
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn the_help_changes_nothing_behind_it() {
    let at = async |focus| {
        let mut h = listed(Keymap::Terminal).await;
        h.mark("d/whole-1").await;
        let hit = PrefixLimit::at(small(2), "*", 5);
        h.issue("d/*").await;
        h.feed(Input::Query(QueryEvent::LimitReached(hit)));
        h.run_to_end().await;
        h.focus_on(focus).await;
        h
    };
    for focus in Focus::ALL {
        for &pressed in KEY_CLASSES {
            let case = format!("{focus:?} {pressed:?}");
            let mut h = at(focus).await;
            let before = behind(&h);
            h.feed(class(KeyClass::F1));
            assert_eq!(h.app().help(), Some(HelpTab::Patterns), "{case}");
            assert!(!Focus::ALL.iter().any(|&at| h.app().has_keys(at)), "{case}");
            let flow = h.feed(class(pressed));
            let does = match (flow, h.app().help()) {
                (Flow::Quit, _) => Does::Quits,
                (Flow::Scroll(step), Some(HelpTab::Patterns)) => Does::Scrolls(step),
                (Flow::Continue, None) => Does::Closes,
                (Flow::Continue, Some(HelpTab::Keys)) => Does::Turns,
                (Flow::Continue, Some(HelpTab::Patterns)) => Does::Nothing,
                (flow, _) => panic!("{case} {flow:?}"),
            };
            assert_eq!(does, help_row(pressed), "{case}");
            if does == Does::Closes {
                h.feed(press(KeyClass::Esc.example(), Held::Yes));
                assert!(h.app().has_keys(focus), "{case}");
            }
            assert_eq!(h.app().view().asked(), None, "{case}");
            h.pass(DEBOUNCE).await;
            assert_eq!(behind(&h), before, "{case}");
        }

        let mut h = at(focus).await;
        let before = behind(&h);
        let row = h.app().view().row_ref(Pane::Results, 1).unwrap();
        h.feed(Input::Click(Target::Help(HelpClick::Open)));
        for input in [
            Input::Click(Target::Download),
            Input::Click(Target::Pattern),
            Input::Click(Target::Row(row)),
            Input::Click(Target::Mark(row)),
            Input::Click(Target::Back),
            Input::Click(Target::Look),
            Input::Paste("x".to_owned()),
            Input::Text {
                text_box: BoxId::Pattern,
                act: TextAct::Paste("x".to_owned()),
            },
            Input::Wheel {
                pane: Pane::Results,
                wheel: Wheel::Down(1),
            },
            // The second of a double click.
            Input::Click(Target::Help(HelpClick::Open)),
        ] {
            assert_eq!(h.feed(input), Flow::Continue);
        }
        assert_eq!(h.app().help(), Some(HelpTab::Patterns));
        h.feed(Input::Click(Target::Help(HelpClick::Show(HelpTab::Keys))));
        assert_eq!(h.app().help(), Some(HelpTab::Keys));
        h.feed(Input::Click(Target::Help(HelpClick::Close)));
        assert!(h.app().has_keys(focus));
        assert_eq!(behind(&h), before);
    }
}

/// Row H5: whenever the first repeat comes, and however the app hears of it.
#[tokio::test(start_paused = true)]
async fn a_held_key_leaves_the_help_open() {
    for (class, tab) in OPENERS {
        for repeats in [Held::Yes, Held::Unknown] {
            for first in FIRST_REPEATS {
                let case = format!("{class:?} {repeats:?} {first:?}");
                let mut h = listed(Keymap::Terminal).await;
                h.focus_on(Focus::Results).await;
                let begins = match repeats {
                    Held::Yes => Held::No,
                    held => held,
                };
                h.feed(press(class.example(), begins));
                assert_eq!(h.app().help(), Some(tab), "{case}");
                tokio::time::advance(first).await;
                for _ in 0..3 {
                    h.feed(press(class.example(), repeats));
                    assert_eq!(h.app().help(), Some(tab), "{case}");
                    tokio::time::advance(Duration::from_millis(30)).await;
                }
            }
        }
    }
}

/// The strings that go on after a `?`, which
/// `only_the_listed_strings_start_a_download` leaves out.
#[tokio::test(start_paused = true)]
async fn nothing_typed_over_the_help_starts_a_download() {
    let dir = TempDir::new().unwrap();
    let type_in = async |focus, text: &str, gap| {
        let mut h = listed(Keymap::Terminal).await;
        h.destination(dir.path());
        h.focus_on(focus).await;
        for c in text.chars() {
            let code = match c {
                '\t' => KeyCode::Tab,
                c => KeyCode::Char(c),
            };
            h.feed(press(Key::new(code, Modifiers::NONE), Held::Unknown));
            h.pass(Duration::from_millis(gap)).await;
        }
        h.feed(class(KeyClass::Enter));
        h
    };
    for focus in [Focus::Results, Focus::History, Focus::Download] {
        for text in ["?d", "??d", "???d", "?\td"] {
            for gap in [0, 100, 700] {
                let h = type_in(focus, text, gap).await;
                let case = format!("{text:?} from {focus:?}, {gap} ms apart");
                assert!(h.app().view().downloads().is_empty(), "{case}");
                assert!(h.app().help().is_some(), "{case}");
            }
        }
    }
    let h = type_in(Focus::Results, "d", 0).await;
    assert!(!h.app().view().downloads().is_empty());
}

/// Row H8.
#[tokio::test(start_paused = true)]
async fn a_question_is_answered_over_the_help() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.feed(class(KeyClass::F1));
    for answer in [KeyClass::Esc, KeyClass::Q] {
        h.feed(Input::Close);
        let asked = h.app().view().asked();
        assert_eq!(asked, Some(Question::Quit(QuitBy::Window)));
        assert_eq!(h.feed(class(answer)), Flow::Continue);
        assert_eq!(h.app().view().asked(), None);
        assert!(h.app().help().is_some());
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn each_example_finds_what_it_says() {
    const KEYS: [&str; 12] = [
        "logs/2024-01.csv",
        "logs/2024-02.csv",
        "logs/2024-10.csv",
        "logs/app.log",
        "logs/old/2023.csv",
        "logs/old/deep/2022.csv",
        "logs/old/notes.txt",
        "photos/a.png",
        "photos/b.jpg",
        "photos/c.gif",
        "photos/raw/d.png",
        "top.csv",
    ];
    // In the order of `EXAMPLES`, by its length.
    const FINDS: [(&str, &[&str]); EXAMPLES.len()] = [
        (
            "everything directly inside logs",
            &[
                "logs/2024-01.csv",
                "logs/2024-02.csv",
                "logs/2024-10.csv",
                "logs/app.log",
                "logs/old/",
            ],
        ),
        (
            "the .csv files directly inside logs",
            &["logs/2024-01.csv", "logs/2024-02.csv", "logs/2024-10.csv"],
        ),
        (
            "the .csv files in logs and in every folder under it",
            &[
                "logs/2024-01.csv",
                "logs/2024-02.csv",
                "logs/2024-10.csv",
                "logs/old/2023.csv",
                "logs/old/deep/2022.csv",
            ],
        ),
        (
            "2024-01.csv, 2024-02.csv …: ? is any one character",
            &["logs/2024-01.csv", "logs/2024-02.csv"],
        ),
        (
            "the .png and the .jpg files directly inside photos",
            &["photos/a.png", "photos/b.jpg"],
        ),
    ];
    for delimiter in ['/', '|', '*', '?', '[', '{'] {
        let of = |text: &str| text.replace('/', &delimiter.to_string());
        for (row, (says, finds)) in FINDS.into_iter().enumerate() {
            let fixture =
                Fixture::over(|clock| Cache::new(FakeKeyspace::new(KEYS.map(of), 100), clock));
            let (cache, s3) = (&fixture.cache, &fixture.s3);
            let (options, policy) = (glob_options(100), ErrorPolicy::KeepGoing);
            let config = config(cache, s3, "bkt", "", options, policy, None);
            let mut h = Harness::on(fixture, with_delimiter(config, delimiter));
            let example = &examples(h.app().delimiter())[row];
            assert_eq!(example.finds, says);
            h.search(&example.pattern).await;
            let mut found = h.row_keys();
            found.sort();
            let mut wanted: Vec<String> = finds.iter().map(|key| of(key)).collect();
            wanted.sort();
            assert_eq!(found, wanted, "{}", example.pattern);
        }
    }

    // What stands above them, by the same rule.
    for (of, delimiter, says) in [
        (
            HelpOf::Bucket,
            '/',
            "A * in a pattern stands for any characters, up to the next /.",
        ),
        (
            HelpOf::Start,
            '|',
            "Type the bucket's name, a / and a pattern, as in my-bucket/logs|*. \
             A * stands for any characters, up to the next |.",
        ),
        (
            HelpOf::Bucket,
            '*',
            "A * in a pattern stands for any characters, up to the next *, \
             which a pattern has as [*].",
        ),
        (
            HelpOf::Bucket,
            ' ',
            "A * in a pattern stands for any characters, up to the next space.",
        ),
    ] {
        assert_eq!(lead(of, delimiter), says);
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn each_listed_key_does_what_it_says() {
    let mut pressed = 0;
    for keymap in Keymap::ALL {
        for (_, rows) in rows(HelpOf::Bucket) {
            for Row { keys, act } in *rows {
                for (words, key) in keys.iter().filter_map(|key| key.on(keymap)) {
                    let case = format!("{words} {act:?} {keymap:?}");
                    assert!(does(*act, key, keymap).await, "{case}");
                    pressed += 1;
                }
            }
        }
    }
    assert!(pressed > 0);
}

/// Whether `key` does `act`, in each place that its words mean.
async fn does(act: Act, key: Key, keymap: Keymap) -> bool {
    let mut h = listed(keymap).await;
    let now = || press(key, Held::No);
    let outside_text = [Focus::Download, Focus::Results, Focus::History];
    let look = async |h: &mut Harness<FakeKeyspace>, reply| {
        h.fixture().s3.objects.put("d/whole-1", reply);
        h.focus_on(Focus::Results).await;
        h.select_row("d/whole-1").await;
        h.feed(class(KeyClass::P));
        h.step_until(|h| !h.app().look().unwrap().is_fetching())
            .await;
    };
    let text = || Reply::Object {
        bytes: b"one\ntwo\n".to_vec(),
        etag: "e1",
    };
    // An older search is selected in the history.
    let older = async |h: &mut Harness<FakeKeyspace>| {
        h.search("d/w*").await;
        h.focus_history().await;
        h.press(KeyCode::Down).await;
        assert_eq!(h.selected_glob().as_deref(), Some("d/*"));
    };
    match act {
        Act::Help => {
            let mut all = true;
            for focus in outside_text {
                h.focus_on(focus).await;
                h.feed(now());
                all &= h.app().help().is_some();
                h.feed(class(KeyClass::Esc));
            }
            h.focus_on(Focus::Pattern).await;
            h.feed(now());
            all && h.app().help().is_some() == (key.code == KeyCode::F1)
        }
        Act::NextOutsideResults => {
            let mut all = true;
            for (from, to) in [
                (Focus::Pattern, Focus::Download),
                (Focus::Download, Focus::Results),
                (Focus::Results, Focus::Results),
                (Focus::History, Focus::Pattern),
            ] {
                h.focus_on(from).await;
                h.feed(now());
                all &= h.app().focus() == to;
            }
            all
        }
        Act::AnotherBucket => {
            // On a Mac it is the menu's, which the window has.
            let input = match keymap {
                Keymap::Mac => Input::Click(Target::Back),
                Keymap::Terminal | Keymap::Linux | Keymap::Windows => now(),
            };
            matches!(h.feed(input), Flow::Back(_))
        }
        Act::Quit => {
            let mut all = true;
            for focus in outside_text {
                h.focus_on(focus).await;
                all &= h.feed(now()) == Flow::Quit;
            }
            all
        }
        Act::QuitNow => h.feed(now()) == Flow::Quit,
        Act::MoveInResults => {
            h.focus_on(Focus::Results).await;
            // Neither the first nor the last.
            h.press(KeyCode::Home).await;
            h.press(KeyCode::Down).await;
            let before = h.selected_file();
            h.feed(now());
            h.selected_file() != before && h.app().focus() == Focus::Results
        }
        Act::Mark => {
            h.focus_on(Focus::Results).await;
            h.select_row("d/whole-1").await;
            h.feed(now());
            h.app().view().marks().contains("d/whole-1")
        }
        Act::EditRow => {
            h.focus_on(Focus::Results).await;
            h.select_row("d/whole-1").await;
            h.feed(now());
            h.app().has_keys(Focus::Pattern) && h.app().pattern().value() == "d/whole-1"
        }
        Act::ListRow => {
            h.focus_on(Focus::Results).await;
            h.select_row("d/c/").await;
            h.feed(now());
            h.run_to_end().await;
            h.row_keys() == ["d/c/x"]
        }
        Act::Preview => {
            h.focus_on(Focus::Results).await;
            h.select_row("d/whole-1").await;
            h.feed(now());
            h.app().look().map(Look::key) == Some("d/whole-1")
        }
        Act::Download => {
            h.focus_on(Focus::Results).await;
            h.feed(now());
            h.app().sheet().is_some()
        }
        Act::ClearMarks => {
            h.mark("d/whole-1").await;
            h.feed(now());
            h.feed(now());
            h.app().view().marks().is_empty()
        }
        Act::ToHistory => {
            h.focus_on(Focus::Results).await;
            h.feed(now());
            h.app().has_keys(Focus::History)
        }
        Act::ToResults => {
            h.focus_history().await;
            h.feed(now());
            h.app().has_keys(Focus::Results)
        }
        Act::Recall => {
            older(&mut h).await;
            h.feed(now());
            h.app().has_keys(Focus::Pattern) && h.app().pattern().value() == "d/*"
        }
        Act::Rerun => {
            older(&mut h).await;
            h.feed(now());
            h.run_to_end().await;
            h.app().pattern().value() == "d/*" && h.row_keys().len() == 3
        }
        Act::DownloadAgain => {
            older(&mut h).await;
            h.feed(now());
            h.app().pattern().value() == "d/*" && h.app().sheet().is_some()
        }
        Act::StopDownload => {
            let dir = TempDir::new().unwrap();
            h.destination(dir.path());
            h.open_sheet().await;
            h.start().await;
            h.until_received(9).await;
            let was = h.download(0).state_name();
            h.feed(now());
            h.until_ended().await;
            let is = h.download(0).state_name();
            was != is && !names(dir.path()).iter().any(|name| name == "held-1")
        }
        Act::Scroll => {
            look(&mut h, text()).await;
            matches!(h.feed(now()), Flow::Scroll(_))
        }
        Act::DownloadFile => {
            look(&mut h, text()).await;
            h.feed(now());
            h.app().sheet().is_some()
        }
        Act::ReadOn => {
            look(&mut h, cut_tar(100_000, AndThen::Breaks)).await;
            h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
                .await;
            h.feed(now());
            h.app().look().is_some_and(Look::is_asked)
        }
        Act::ClosePreview => {
            look(&mut h, text()).await;
            h.feed(now());
            h.app().look().is_none() && h.app().has_keys(Focus::Results)
        }
        Act::NextControl
        | Act::SwapList
        | Act::OpenBox
        | Act::ToList
        | Act::MoveInList
        | Act::OpenRow
        | Act::EditSaved
        | Act::ToBox => panic!("{act:?} is the start screen's"),
    }
}
