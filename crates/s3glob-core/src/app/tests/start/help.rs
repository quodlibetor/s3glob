//! The help over the start screen (ARCHITECTURE.md § TUI § The help).

use super::*;
use crate::app::help::{Act, HelpClick, HelpOf, Row, rows};
use crate::app::tests::help::{FIRST_REPEATS, OPENERS};

fn key(key: Key) -> Input {
    let held = Held::No;
    Input::Key { key, held }
}

/// With "b" in the box, the options open, and `focus`.
async fn at(focus: StartFocus) -> (Start, StartProbe) {
    let (mut start, probe) = screen(Keymap::Terminal).await;
    start.apply(key(Key::new(KeyCode::Char('b'), Modifiers::NONE)));
    start.apply(Input::Click(Target::Options));
    press(&mut start, KeyClass::Esc);
    while start.focus() != focus {
        press(&mut start, KeyClass::Tab);
    }
    (start, probe)
}

/// The invariant's name in ARCHITECTURE.md: H1 and H4 to H9. What each key does is the
/// open bucket's table, `the_help_changes_nothing_behind_it`.
#[tokio::test(start_paused = true)]
async fn the_help_of_the_start_screen_changes_nothing_behind_it() {
    for focus in StartFocus::ALL {
        for &class in KEY_CLASSES {
            let case = format!("{focus:?} {class:?}");
            let (mut start, mut probe) = at(focus).await;
            let before = (seen(&start), start.scroll());
            press(&mut start, KeyClass::F1);
            check!(start.help() == Some(HelpTab::Patterns), "{case}");
            check!(!start.has_keys(focus) && start.box_with_keys().is_none());
            let flow = press(&mut start, class);
            check!(
                (name(&flow) == "Quit") == (class == KeyClass::CtrlC),
                "{case}"
            );
            check!(start.help().is_none() == (class == KeyClass::Esc), "{case}");
            if start.help().is_none() {
                let held = Held::Yes;
                let key = KeyClass::Esc.example();
                start.apply(Input::Key { key, held });
                check!(start.has_keys(focus), "{case}");
            }
            check!((seen(&start), start.scroll()) == before, "{case}");
            check!(probe.attempted().is_none(), "{case}");
            check!(probe.asked_for_buckets().is_none(), "{case}");
        }

        let (mut start, mut probe) = at(focus).await;
        let before = (seen(&start), start.scroll());
        let row = start.row_target(1).unwrap();
        start.apply(Input::Click(Target::Help(HelpClick::Open)));
        for input in [
            // The second of a double click.
            Input::Click(Target::Help(HelpClick::Open)),
            Input::Click(Target::Box),
            Input::Click(Target::Button(Action::Open)),
            Input::Click(row),
            Input::Click(Target::Options),
            Input::Click(Target::Change(Turn::Next)),
            Input::Paste("x".to_owned()),
            Input::Text(StartBox::Bucket, TextAct::Paste("x".to_owned())),
            Input::Wheel(Wheel::Down(1)),
            Input::ScrolledTo { first: 1, whole: 3 },
        ] {
            check!(name(&start.apply(input)) == "Continue");
        }
        check!(start.help() == Some(HelpTab::Patterns));
        start.apply(Input::Click(Target::Help(HelpClick::Show(HelpTab::Keys))));
        check!(start.help() == Some(HelpTab::Keys));
        start.apply(Input::Click(Target::Help(HelpClick::Close)));
        check!(start.has_keys(focus));
        check!((seen(&start), start.scroll()) == before);
        check!(probe.attempted().is_none());
    }
}

/// Row H5, as `a_held_key_leaves_the_help_open`.
#[tokio::test(start_paused = true)]
async fn a_held_key_leaves_the_help_of_the_start_screen_open() {
    for (class, tab) in OPENERS {
        for repeats in [Held::Yes, Held::Unknown] {
            for first in FIRST_REPEATS {
                let (mut start, _probe) = at(StartFocus::List).await;
                let key = class.example();
                start.apply(Input::Key {
                    key,
                    held: Held::Unknown,
                });
                check!(start.help() == Some(tab));
                tokio::time::advance(first).await;
                for _ in 0..3 {
                    let held = repeats;
                    start.apply(Input::Key { key, held });
                    check!(start.help() == Some(tab), "{class:?} {held:?} {first:?}");
                    tokio::time::advance(Duration::from_millis(30)).await;
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_examples_have_the_delimiter_of_the_options() {
    let (mut start, _probe) = screen(Keymap::Terminal).await;
    check!(start.delimiter() == '/');
    start.apply(Input::Click(Target::Options));
    for (text, delimiter) in [("|", '|'), ("||", '/'), ("*", '*'), ("", '/')] {
        let text_box = StartBox::Delimiter;
        let range = 0..start.text_of(text_box).value().chars().count();
        let text = text.to_owned();
        start.apply(Input::Text(text_box, TextAct::Replace { range, text }));
        check!(start.delimiter() == delimiter);
    }
}

/// `each_listed_key_does_what_it_says`, of this screen.
#[tokio::test(start_paused = true)]
async fn each_key_listed_for_the_start_screen_does_what_it_says() {
    let mut pressed = 0;
    for keymap in Keymap::ALL {
        for (_, rows) in rows(HelpOf::Start) {
            for Row { keys, act } in *rows {
                for (words, key) in keys.iter().filter_map(|key| key.on(keymap)) {
                    let case = format!("{words} {act:?} {keymap:?}");
                    check!(does(*act, key, keymap).await, "{case}");
                    pressed += 1;
                }
            }
        }
    }
    check!(pressed > 0);
}

async fn does(act: Act, pressed: Key, keymap: Keymap) -> bool {
    use StartFocus as F;
    let (mut start, mut probe) = screen(keymap).await;
    let now = || key(pressed);
    let second_row = |start: &mut Start| {
        press(start, KeyClass::Down);
        press(start, KeyClass::Down);
        assert_eq!((start.focus(), start.scroll().selected), (F::List, 1));
    };
    match act {
        Act::Help => {
            start.apply(now());
            let in_box = start.help().is_some();
            press(&mut start, KeyClass::Esc);
            press(&mut start, KeyClass::Down);
            start.apply(now());
            start.help().is_some() && in_box == (pressed.code == KeyCode::F1)
        }
        Act::NextControl => {
            let mut all = true;
            for _ in 0..4 {
                let from = start.focus();
                start.apply(now());
                all &= start.focus() != from;
            }
            all
        }
        Act::SwapList => {
            start.apply(now());
            probe.asked_for_buckets().unwrap().answer(&["one", "two"]);
            let answered = answer(&mut start).await;
            start.apply(answered);
            let buckets = seen(&start).pane;
            stand().await;
            start.apply(now());
            seen(&start).pane != buckets
        }
        Act::Quit => {
            press(&mut start, KeyClass::Down);
            name(&start.apply(now())) == "Quit"
        }
        Act::QuitNow => name(&start.apply(now())) == "Quit",
        Act::OpenBox => {
            start.apply(Input::Paste("team/x*".to_owned()));
            start.apply(now());
            let attempt = probe.attempted().unwrap();
            attempt.wanted.arg.bucket == "team"
        }
        Act::ToList => {
            start.apply(now());
            start.has_keys(F::List)
        }
        Act::MoveInList => {
            second_row(&mut start);
            start.apply(now());
            start.scroll().selected != 1 && start.has_keys(F::List)
        }
        Act::OpenRow => {
            second_row(&mut start);
            start.apply(now());
            probe.attempted().is_some()
        }
        Act::EditSaved => {
            second_row(&mut start);
            start.apply(now());
            start.has_keys(F::Box) && start.text().value().starts_with("noaa-goes16/")
        }
        Act::ToBox => {
            second_row(&mut start);
            start.apply(now());
            start.has_keys(F::Box)
        }
        Act::NextOutsideResults
        | Act::AnotherBucket
        | Act::MoveInResults
        | Act::Mark
        | Act::EditRow
        | Act::ListRow
        | Act::Preview
        | Act::Download
        | Act::ClearMarks
        | Act::ToHistory
        | Act::ToResults
        | Act::Recall
        | Act::Rerun
        | Act::DownloadAgain
        | Act::StopDownload
        | Act::Scroll
        | Act::DownloadFile
        | Act::ReadOn
        | Act::ClosePreview => panic!("{act:?} is an open bucket's"),
    }
}
