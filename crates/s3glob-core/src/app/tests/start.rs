//! The start screen (ARCHITECTURE.md § The start screen): its keys, and S1 to
//! S19 of § States.

use std::time::Duration;

use assert2::check;
use clap::Parser as _;

use super::super::driver::{DOUBLE_CLICK, Held};
use super::super::input::{KEY_CLASSES, KeyClass};
use super::super::key::{Key, KeyCode, Modifiers};
use super::super::line_edit::{Keymap, LineBox, TextAct};
use super::super::scroll::{Move, Wheel};
use super::super::start::{
    Action, Flow, Input, KeyOutcome, ListAt, Start, StartFocus, StartViewport, Target, Turn,
    handle_key,
};
use super::super::status::{self, Fit as _, Tone};
use super::super::testing::*;
use crate::connect::{Access, Refusal, Wanted};
use crate::options::{GuiOpts, split_pattern};
use crate::session::ListedAt;

const VIEWPORT: StartViewport = StartViewport {
    rows: 3,
    count_line: true,
};

/// One with the rows of [`LOG`] and two profiles.
async fn screen(keymap: Keymap) -> (Start, StartProbe) {
    let (mut start, mut probe) = start(true, false, keymap, VIEWPORT);
    probe.read(&mut start, LOG, &["default", "work"]).await;
    (start, probe)
}

fn press(start: &mut Start, class: KeyClass) -> Flow {
    start.apply(Input::Key {
        key: class.example(),
        held: Held::No,
    })
}

fn enter(text: &str, start: &mut Start) {
    for c in text.chars() {
        let key = Key::new(KeyCode::Char(c), Modifiers::NONE);
        let held = Held::No;
        start.apply(Input::Key { key, held });
    }
    press(start, KeyClass::Enter);
}

fn name(flow: &Flow) -> &'static str {
    match flow {
        Flow::Continue => "Continue",
        Flow::Copy(_) => "Copy",
        Flow::LendTerminal => "LendTerminal",
        Flow::Open(_) => "Open",
        Flow::Fail(_) => "Fail",
        Flow::Quit => "Quit",
    }
}

/// The message lines.
fn says(start: &Start) -> Vec<String> {
    let said = status::start_message(start, &Chars(1), 78);
    said.into_iter().map(|said| said.words).collect()
}

/// The table of ARCHITECTURE.md § The start screen § The keys and the mouse,
/// in a terminal. The box holds text, with the cursor at its end.
fn key_row(focus: StartFocus, class: KeyClass, list: ListAt) -> (StartFocus, KeyOutcome) {
    use KeyClass as K;
    use KeyOutcome as O;
    use StartFocus as F;
    let rows = list != ListAt::NoRows;
    let edited = (F::Box, O::Edited(None));
    let row = |does| match list {
        ListAt::OffScreen => (F::List, O::ShowRow),
        ListAt::NoRows | ListAt::FirstRow | ListAt::Below => (F::List, does),
    };
    match (focus, class) {
        (_, K::CtrlC) => (focus, O::Quit),
        (F::Box, K::Tab) | (F::Button, K::BackTab) => (F::SignIn, O::Nothing),
        (F::SignIn, K::Tab) | (F::List, K::BackTab) => (F::Button, O::Nothing),
        (F::SignIn, K::BackTab) | (F::List, K::Tab) => (F::Box, O::Nothing),
        (F::Button, K::Tab) => (if rows { F::List } else { F::Box }, O::Nothing),
        (F::Box, K::BackTab) => (if rows { F::List } else { F::Button }, O::Nothing),
        (F::Box | F::Button | F::SignIn, K::Down | K::CtrlDown | K::ShiftDown) if rows => {
            (F::List, O::Move(Move::Home))
        }
        (F::Box | F::Button | F::SignIn, K::Enter) => (focus, O::Open),
        (F::Box, K::Right | K::CtrlRight) => (F::Button, O::Nothing),
        (F::Button, K::Left | K::LeftNotAtStart | K::CtrlLeft) => (F::Box, O::Nothing),
        (F::Button, K::Right | K::RightNotAtEnd | K::CtrlRight) => (F::SignIn, O::Nothing),
        (
            F::Box | F::Button | F::SignIn,
            K::R | K::D | K::E | K::X | K::J | K::K | K::Space | K::Char | K::Digit | K::ShiftChar,
        )
        | (F::Box, K::Q | K::Backspace)
        | (F::List, K::R | K::D | K::X | K::Space | K::Char | K::Digit | K::ShiftChar) => edited,
        (F::Button | F::SignIn | F::List, K::Q | K::SuperChar) => (focus, O::Quit),
        (F::Button | F::SignIn | F::List, K::Esc) => (F::Box, O::Nothing),
        (F::SignIn, K::Left | K::LeftNotAtStart | K::CtrlLeft) => {
            (focus, O::Change(Turn::Previous))
        }
        (F::SignIn, K::Right | K::RightNotAtEnd | K::CtrlRight) => (focus, O::Change(Turn::Next)),
        (F::List, K::Up | K::ShiftUp | K::K) if list == ListAt::FirstRow => (F::Box, O::Nothing),
        (F::List, K::Up | K::ShiftUp | K::K) => (focus, O::Move(Move::Up)),
        (F::List, K::Down | K::CtrlDown | K::ShiftDown | K::J) => (focus, O::Move(Move::Down)),
        (F::List, K::PageUp) => (focus, O::Move(Move::PageUp)),
        (F::List, K::PageDown) => (focus, O::Move(Move::PageDown)),
        (F::List, K::Home) => (focus, O::Move(Move::Home)),
        (F::List, K::End) => (focus, O::Move(Move::End)),
        (F::List, K::Enter) => row(O::OpenRow),
        (F::List, K::E) => row(O::EditRow),
        (
            F::Box,
            K::RightNotAtEnd
            | K::Left
            | K::LeftNotAtStart
            | K::CtrlLeft
            | K::Down
            | K::CtrlDown
            | K::ShiftDown
            | K::Up
            | K::ShiftUp
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End
            | K::Esc
            | K::CtrlChar
            | K::AltChar
            | K::SuperChar
            | K::Unused,
        )
        | (
            F::Button | F::SignIn,
            K::Down
            | K::CtrlDown
            | K::ShiftDown
            | K::Up
            | K::ShiftUp
            | K::PageUp
            | K::PageDown
            | K::Home
            | K::End
            | K::CtrlChar
            | K::AltChar
            | K::Backspace
            | K::Unused,
        )
        | (
            F::List,
            K::Left
            | K::LeftNotAtStart
            | K::CtrlLeft
            | K::Right
            | K::RightNotAtEnd
            | K::CtrlRight
            | K::CtrlChar
            | K::AltChar
            | K::Backspace
            | K::Unused,
        ) => (focus, O::Nothing),
    }
}

#[test]
fn start_key_table_is_exhaustive() {
    use StartFocus as F;
    // A new one fails to compile here: add it to `ALL`.
    let index = |focus| match focus {
        F::Box => 0,
        F::Button => 1,
        F::SignIn => 2,
        F::List => 3,
    };
    check!(F::ALL.map(index) == [0, 1, 2, 3]);
    for focus in F::ALL {
        for list in [
            ListAt::NoRows,
            ListAt::FirstRow,
            ListAt::Below,
            ListAt::OffScreen,
        ] {
            if focus == F::List && list == ListAt::NoRows {
                continue;
            }
            for &class in KEY_CLASSES {
                // The box keeps its cursor while the keys are elsewhere, and
                // what is typed there goes to its end.
                let at_end = focus == F::Box && class != KeyClass::RightNotAtEnd;
                let mut text = LineBox::with_cursor("ab", if at_end { 2 } else { 0 });
                let mut to = focus;
                let key = class.example();
                let outcome = handle_key(&mut to, &mut text, list, Keymap::Terminal, key);
                let case = format!("{focus:?} {class:?} {list:?}");
                check!(
                    (to, outcome.clone()) == key_row(focus, class, list),
                    "{case}"
                );
                if outcome == KeyOutcome::Edited(None) && focus != F::Box {
                    check!(text.value().starts_with("ab"), "{case}");
                    check!(text.cursor() == 3, "{case}");
                }
            }
        }
    }
}

/// What an event may change, to compare before and after.
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    text: String,
    access: Access,
    focus: StartFocus,
    connecting: bool,
    says: Vec<String>,
}

fn seen(start: &Start) -> Seen {
    Seen {
        text: start.text().value().to_owned(),
        access: access(start),
        focus: start.focus(),
        connecting: start.is_connecting(),
        says: says(start),
    }
}

/// While it connects, from each focus, nothing but Esc, `q`, Ctrl-C, closing
/// a click on Stop and what the attempt says does anything: the right column of
/// § States.
#[tokio::test(start_paused = true)]
async fn nothing_else_acts_while_it_connects() {
    use StartFocus as F;
    for from in F::ALL {
        let connecting = async || {
            let (mut start, mut probe) = screen(Keymap::Terminal).await;
            match from {
                F::Box => enter("b", &mut start),
                F::Button | F::SignIn => {
                    enter("b", &mut start);
                    press(&mut start, KeyClass::Esc);
                    press(&mut start, KeyClass::Tab);
                    if from == F::Button {
                        press(&mut start, KeyClass::Tab);
                    }
                    press(&mut start, KeyClass::Enter);
                    let _ = probe.attempted();
                }
                F::List => {
                    press(&mut start, KeyClass::Down);
                    press(&mut start, KeyClass::Enter);
                }
            }
            let attempt = probe.attempted().unwrap();
            check!(start.is_connecting() && start.focus() == from);
            (start, probe, attempt)
        };
        for &class in KEY_CLASSES {
            let (mut start, mut probe, attempt) = connecting().await;
            let before = seen(&start);
            let flow = press(&mut start, class);
            let case = format!("{from:?} {class:?}");
            let is_q = matches!(class, KeyClass::Q | KeyClass::SuperChar);
            let quits = class == KeyClass::CtrlC || (is_q && from != F::Box);
            check!(
                name(&flow) == if quits { "Quit" } else { "Continue" },
                "{case}"
            );
            check!(probe.attempted().is_none(), "{case}");
            if class == KeyClass::Esc {
                let stopped = Seen {
                    connecting: false,
                    says: Vec::new(),
                    ..before
                };
                check!(seen(&start) == stopped, "{case}");
                tokio::task::yield_now().await;
                check!(attempt.is_over(), "{case}");
            } else {
                check!(seen(&start) == before, "{case}");
                check!(!attempt.is_over(), "{case}");
            }
        }
        let (mut start, mut probe, attempt) = connecting().await;
        let before = seen(&start);
        let row = start.row_ref(1).unwrap();
        for input in [
            Input::Click(Target::Box),
            Input::Click(Target::Button(Action::Open)),
            Input::Click(Target::Button(Action::Stop)),
            Input::Click(Target::SignIn),
            Input::Click(Target::Change(Turn::Next)),
            Input::Click(Target::Row(row)),
            Input::Text(TextAct::Undo),
            Input::Wheel(Wheel::Down(1)),
            Input::ScrolledTo { first: 1, whole: 3 },
            Input::Viewport(StartViewport::default()),
            Input::Other,
            Input::Tick,
        ] {
            check!(name(&start.apply(input)) == "Continue");
            check!(seen(&start) == before);
        }
        check!(probe.attempted().is_none() && !attempt.is_over());
        check!(name(&start.apply(Input::Close)) == "Quit");
        // S8, by a panic.
        attempt.fail();
        let answered = start.next_input().await;
        check!(matches!(answered, Input::Answered(_)));
        check!(name(&start.apply(answered)) == "Continue");
        check!(start.focus() == F::Box && !start.is_connecting());
        check!(says(&start)[0].starts_with("Could not open s3://"));
    }
}

/// Until a click on the button may count.
async fn stand() {
    tokio::time::advance(DOUBLE_CLICK).await;
}

fn click(start: &mut Start, action: Action) {
    let flow = start.apply(Input::Click(Target::Button(action)));
    check!(name(&flow) == "Continue");
}

/// A click on Open is Enter in the box, whatever has the keys, and one on Stop
/// is Esc.
#[tokio::test(start_paused = true)]
async fn the_button_is_the_keys_it_stands_for() {
    use StartFocus as F;
    for text in ["team/*", "", "s3://"] {
        let typed = async |to: &[KeyClass]| {
            let (mut start, probe) = screen(Keymap::Linux).await;
            for c in text.chars() {
                let key = Key::new(KeyCode::Char(c), Modifiers::NONE);
                let held = Held::No;
                start.apply(Input::Key { key, held });
            }
            for &class in to {
                press(&mut start, class);
            }
            (start, probe)
        };
        let (mut by_key, mut key_probe) = typed(&[]).await;
        press(&mut by_key, KeyClass::Enter);
        let wanted = key_probe.attempted().map(|attempt| attempt.wanted);
        check!(wanted.is_some() == (text == "team/*"));
        for (to, from) in [
            (&[][..], F::Box),
            (&[KeyClass::Tab, KeyClass::Tab], F::Button),
            (&[KeyClass::Tab], F::SignIn),
            (&[KeyClass::Down], F::List),
        ] {
            let (mut start, mut probe) = typed(to).await;
            check!(start.focus() == from);
            click(&mut start, Action::Open);
            check!(seen(&start) == seen(&by_key), "{text:?} from {from:?}");
            let attempt = probe.attempted().map(|attempt| attempt.wanted);
            check!(attempt == wanted, "{text:?} from {from:?}");
        }
    }

    // Each attempt is begun twice, and stopped by the one and the other.
    for to in [
        &[KeyClass::Enter][..],
        &[KeyClass::Tab, KeyClass::Enter],
        &[KeyClass::Tab, KeyClass::Tab, KeyClass::Enter],
        &[KeyClass::Down, KeyClass::Enter],
    ] {
        let begun = async || {
            let (mut start, mut probe) = screen(Keymap::Linux).await;
            start.apply(Input::Text(TextAct::Replace {
                range: 0..0,
                text: "b".into(),
            }));
            for &class in to {
                press(&mut start, class);
            }
            let attempt = probe.attempted().unwrap();
            stand().await;
            (start, attempt)
        };
        let ((mut by_key, _), (mut start, attempt)) = (begun().await, begun().await);
        press(&mut by_key, KeyClass::Esc);
        click(&mut start, Action::Stop);
        check!(!start.is_connecting() && seen(&start) == seen(&by_key));
        tokio::task::yield_now().await;
        check!(attempt.is_over());
    }
}

/// A click for the other action never counts, nor one that comes before the
/// present action has stood; a key does at once.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_button_waits_for_its_action_to_stand() {
    use Action::{Open, Stop};
    let almost = DOUBLE_CLICK - Duration::from_millis(1);
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    start.apply(Input::Text(TextAct::Replace {
        range: 0..0,
        text: "b".into(),
    }));
    // Nothing has changed it yet.
    click(&mut start, Stop);
    check!(!start.is_connecting() && probe.attempted().is_none());
    click(&mut start, Open);
    check!(start.is_connecting() && start.action() == Stop);
    let attempt = probe.attempted().unwrap();

    tokio::time::advance(almost).await;
    start.apply(Input::Tick);
    click(&mut start, Stop);
    check!(start.is_connecting());
    stand().await;
    click(&mut start, Open);
    check!(start.is_connecting() && probe.attempted().is_none() && !attempt.is_over());
    click(&mut start, Stop);
    check!(!start.is_connecting() && start.action() == Open);

    // The second of a double click on Stop.
    tokio::time::advance(almost).await;
    click(&mut start, Open);
    check!(probe.attempted().is_none());
    stand().await;
    click(&mut start, Stop);
    check!(probe.attempted().is_none());
    click(&mut start, Open);
    let attempt = probe.attempted().unwrap();

    // For Stop, as the refusal arrives. An app that has drawn it says Open.
    stand().await;
    attempt.refuse(0);
    let answered = answer(&mut start).await;
    start.apply(answered);
    let refused = seen(&start);
    for action in [Stop, Open] {
        click(&mut start, action);
        check!(probe.attempted().is_none() && seen(&start) == refused);
    }
    tokio::time::advance(almost).await;
    click(&mut start, Open);
    check!(probe.attempted().is_none());
    tokio::time::advance(Duration::from_millis(1)).await;
    click(&mut start, Open);
    check!(probe.attempted().is_some());

    // The keys wait for nothing.
    press(&mut start, KeyClass::Esc);
    check!(!start.is_connecting());
    press(&mut start, KeyClass::Enter);
    check!(probe.attempted().is_some());
    press(&mut start, KeyClass::Esc);
    check!(!start.is_connecting());

    // Nor does a click on a screen that opened its argument.
    let (mut start, _probe) = start_given("b", Keymap::Linux, VIEWPORT);
    click(&mut start, Stop);
    check!(!start.is_connecting());
}

/// S3 to S6, S8, S9, S16 to S18, after a refusal.
#[tokio::test(start_paused = true)]
async fn a_refusal_keeps_the_text() {
    let refused = async || {
        let (mut start, mut probe) = screen(Keymap::Linux).await;
        press(&mut start, KeyClass::Tab);
        press(&mut start, KeyClass::Left);
        enter("team/*", &mut start);
        probe.attempted().unwrap().refuse(0);
        let answered = start.next_input().await;
        start.apply(answered);
        (start, probe)
    };
    let (mut start, mut probe) = refused().await;
    let after = seen(&start);
    check!(after.text == "team/*" && after.access == Access::Unsigned);
    check!(after.focus == StartFocus::Box && !after.connecting);
    check!(after.says[0] == "No AWS credentials were found");
    let alert = status::start_message(&start, &Chars(1), 78);
    check!(alert.iter().all(|said| said.tone == Tone::Alert));

    // What only moves leaves the line.
    for class in [KeyClass::Tab, KeyClass::Esc, KeyClass::Left, KeyClass::Down] {
        press(&mut start, class);
        check!(says(&start) == after.says, "{class:?}");
    }
    start.apply(Input::Wheel(Wheel::Down(1)));
    start.apply(Input::Tick);
    check!(says(&start) == after.says);
    // A held Enter doesn't try again.
    press(&mut start, KeyClass::Esc);
    let key = KeyClass::Enter.example();
    let held = Held::Yes;
    start.apply(Input::Key { key, held });
    check!(probe.attempted().is_none());

    // The text, the sign-in and a row put in the box each take it away.
    start.apply(Input::Text(TextAct::Undo));
    check!(start.text().value() != "team/*" && says(&start).is_empty());
    let (mut start, _probe) = refused().await;
    start.apply(Input::Click(Target::Change(Turn::Next)));
    check!(access(&start) == Access::Usual && says(&start).is_empty());
    check!(start.focus() == StartFocus::SignIn);
    let (mut start, mut probe) = refused().await;
    press(&mut start, KeyClass::Down);
    press(&mut start, KeyClass::E);
    check!(says(&start).is_empty() && start.focus() == StartFocus::Box);
    check!(start.text().value() == "logs/2026-*/*.gz");
    check!(probe.attempted().is_none());
    // Undo brings back what was typed.
    start.apply(Input::Text(TextAct::Undo));
    check!(start.text().value() == "team/*");
}

/// Each text opens what the argument opens, or says that it names no bucket.
#[tokio::test(start_paused = true)]
async fn the_box_takes_what_the_argument_takes() {
    for text in [
        "",
        "s3://",
        "/x",
        "b",
        "b/",
        "b/a/*",
        "s3://b",
        "s3://b/a*/{b,c}",
        "My Bucket",
        "b/ x ",
        "arn:aws:s3:::b",
        "log*/x",
        "https://b/x",
        "b/{a",
    ] {
        let (mut start, mut probe) = screen(Keymap::Terminal).await;
        enter(text, &mut start);
        let got = probe.attempted().map(|attempt| attempt.wanted);
        let want = split_pattern(text).ok().map(|arg| Wanted {
            arg,
            access: Access::Usual,
            was_at: None,
        });
        check!(got == want, "{text:?}");
        if got.is_none() {
            check!(says(&start)[0].starts_with("Type a bucket,"), "{text:?}");
            check!(!start.is_connecting(), "{text:?}");
        }
    }
}

/// An argument is opened at once, as what is typed is, and what refuses it
/// leaves it in the box.
#[tokio::test(start_paused = true)]
async fn an_argument_is_opened_at_once() {
    for text in ["b", "s3://b/a*/{b,c}", "arn:aws:s3:::b"] {
        let (mut start, mut probe) = start_given(text, Keymap::Linux, VIEWPORT);
        check!(start.is_connecting() && start.text().value() == text);
        let attempt = probe.attempted().unwrap();
        let arg = split_pattern(text).unwrap();
        check!(attempt.wanted.arg == arg && attempt.wanted.was_at == None);
        attempt.refuse(2);
        let answered = answer(&mut start).await;
        start.apply(answered);
        check!(start.text().value() == text && start.has_keys(StartFocus::Box));
        check!(says(&start)[0].starts_with("There is no bucket named"));
        press(&mut start, KeyClass::Enter);
        check!(probe.attempted().unwrap().wanted.arg == arg);
    }
    for text in ["", "/x"] {
        let (start, mut probe) = start_given(text, Keymap::Linux, VIEWPORT);
        check!(probe.attempted().is_none() && start.text().value() == text);
        check!(says(&start)[0].starts_with("Type a bucket,"), "{text:?}");
    }
}

fn opts(more: &[&str]) -> crate::options::GlobalOpts {
    GuiOpts::parse_from(["s3glob-gui"].iter().chain(more)).global
}

/// A row, by a key or a click, opens with its own bucket, glob, place and
/// sign-in, whatever the box and the control had.
#[tokio::test(start_paused = true)]
async fn what_is_picked_is_what_opens() {
    let profile = |name: &str| Access::Profile(name.to_owned());
    let picks = [
        ("logs/2026-*/*.gz", Access::Usual, None),
        (
            "noaa-goes16/ABI-L1b-RadC/2026/001/*/OR_ABI-L1b-RadC-M6C01_G16*.nc",
            Access::Unsigned,
            None,
        ),
        ("logs/2025-12-*/api/**/error-*.json.gz", Access::Usual, None),
        ("team-data/exports/**", profile("work"), None),
        ("scratch/tmp/*", Access::Usual, Some("http://minio:9000")),
    ];
    for (index, (text, signs, endpoint)) in picks.into_iter().enumerate() {
        for by_click in [false, true] {
            let (mut start, mut probe) = screen(Keymap::Terminal).await;
            for c in ["o", "t", "h", "e", "r"] {
                let key = Key::new(KeyCode::Char(c.parse().unwrap()), Modifiers::NONE);
                let held = Held::No;
                start.apply(Input::Key { key, held });
            }
            if by_click {
                let row = start.row_ref(index).unwrap();
                start.apply(Input::Click(Target::Row(row)));
            } else {
                press(&mut start, KeyClass::Down);
                for _ in 0..index {
                    press(&mut start, KeyClass::J);
                }
                press(&mut start, KeyClass::Enter);
            }
            check!(start.text().value() == text);
            check!(access(&start) == signs, "{text}");
            let attempt = probe.attempted().unwrap();
            check!(attempt.wanted.arg == split_pattern(text).unwrap());
            check!(attempt.wanted.access == signs);
            let was_at = attempt.wanted.was_at.as_ref().unwrap();
            check!(was_at.endpoint() == endpoint, "{text}");
            attempt.answer(opts(&[]));
            let answered = start.next_input().await;
            let Flow::Open(connected) = start.apply(answered) else {
                panic!("it opens");
            };
            let clock = std::sync::Arc::new(crate::session::WallClock);
            let config = connected.into_config(clock, Keymap::Terminal);
            let named = split_pattern(text).unwrap();
            check!(config.bucket() == named.bucket);
            check!(Some(config.glob) == named.glob && config.access == signs);
        }
    }
}

/// What a row that doesn't say is opened with: what the person last chose, and
/// not what another row had put there. Under `--no-sign-request` every row and
/// every text is unsigned.
#[tokio::test(start_paused = true)]
async fn a_row_never_signs_against_a_choice() {
    let picks = async |start: &mut Start, probe: &mut StartProbe, index: usize| {
        let row = start.row_ref(index).unwrap();
        start.apply(Input::Click(Target::Row(row)));
        let attempt = probe.attempted().unwrap();
        let signs = attempt.wanted.access.clone();
        attempt.refuse(0);
        let answered = start.next_input().await;
        start.apply(answered);
        signs
    };
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    // The newest row doesn't say.
    check!(picks(&mut start, &mut probe, 0).await == Access::Usual);
    start.apply(Input::Click(Target::Change(Turn::Previous)));
    check!(access(&start) == Access::Unsigned);
    check!(picks(&mut start, &mut probe, 2).await == Access::Usual);
    check!(picks(&mut start, &mut probe, 0).await == Access::Unsigned);

    let (mut start, mut probe) = crate::app::testing::start(true, true, Keymap::Mac, VIEWPORT);
    probe.read(&mut start, LOG, &["default", "work"]).await;
    for index in 0..start.rows() {
        check!(picks(&mut start, &mut probe, index).await == Access::Unsigned);
    }
    start.apply(Input::Click(Target::Change(Turn::Next)));
    check!(access(&start) == Access::Unsigned);
    // The one choice there is changes nothing, so the refusal stands.
    check!(!says(&start).is_empty());
    // Nor may the words name another choice.
    for index in 0..count_of_refusals() {
        enter("b", &mut start);
        probe.attempted().unwrap().refuse(index);
        let answered = start.next_input().await;
        start.apply(answered);
        let refusal = &refusals_to_open()[index];
        // Without credentials there is none to be without.
        if !matches!(refusal, Refusal::NoCredentials { .. }) {
            check!(!says(&start).join(" ").contains("hoose"), "{refusal:?}");
        }
    }
}

/// The control goes through what there is, both ways round.
#[tokio::test(start_paused = true)]
async fn the_control_goes_through_the_profiles() {
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    press(&mut start, KeyClass::Tab);
    let round = |start: &mut Start, class, times: usize| -> Vec<String> {
        let turn = |_| {
            press(start, class);
            status::sign_in_words(start, &Chars(1), 40)
        };
        (0..times).map(turn).collect()
    };
    // `~/.aws` is not read yet.
    check!(round(&mut start, KeyClass::Right, 2) == ["no credentials", "AWS default"]);
    probe.read(&mut start, LOG, &["default", "home"]).await;
    let there = ["default", "home", "no credentials", "AWS default"];
    check!(round(&mut start, KeyClass::Right, 4) == there);
    let back = ["no credentials", "home", "default", "AWS default"];
    check!(round(&mut start, KeyClass::Left, 4) == back);
    // One that a row brought is there until it is left.
    let row = start.row_ref(3).unwrap();
    start.apply(Input::Click(Target::Row(row)));
    press(&mut start, KeyClass::Esc);
    check!(status::sign_in_words(&start, &Chars(1), 40) == "work");
    start.apply(Input::Click(Target::Change(Turn::Next)));
    check!(status::sign_in_words(&start, &Chars(1), 40) == "no credentials");
    check!(round(&mut start, KeyClass::Left, 1) == ["home"]);

    // `AWS_PROFILE` is named, and is one choice, also as a row's profile.
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    start.usual_profile_is("work");
    probe.read(&mut start, LOG, &["home", "work"]).await;
    check!(status::sign_in_words(&start, &Chars(1), 40) == "work");
    check!(access(&start) == Access::Usual);
    press(&mut start, KeyClass::Tab);
    let there = ["home", "no credentials", "work", "home"];
    check!(round(&mut start, KeyClass::Right, 4) == there);
    let row = start.row_ref(3).unwrap();
    start.apply(Input::Click(Target::Row(row)));
    press(&mut start, KeyClass::Esc);
    check!(access(&start) == Access::Profile("work".into()));
    start.apply(Input::Click(Target::Change(Turn::Next)));
    check!(status::sign_in_words(&start, &Chars(1), 40) == "home");
    check!(round(&mut start, KeyClass::Left, 1) == ["work"]);
}

/// Two long names that begin alike look different, on the control and in a row,
/// and a name is cut only as far as it must be.
#[tokio::test(start_paused = true)]
async fn a_profiles_name_is_cut_in_its_middle() {
    let names = ["company-prod-admin-eu", "company-prod-admin-us"];
    let line = |name: &str| {
        format!(
            r#"{{"at":"2026-12-24T16:02:12Z","bucket":"b","glob":"{name}","matches":1,"end":"complete","sign_in":{{"profile":"{name}"}}}}"#
        )
    };
    let log = names.map(line).join("\n");
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    probe.read(&mut start, &log, &names).await;
    let mut shown = Vec::new();
    for _ in names {
        start.apply(Input::Click(Target::Change(Turn::Next)));
        shown.push(status::sign_in_words(&start, &Chars(1), 18));
    }
    check!(shown == ["company-…-admin-eu", "company-…-admin-us"]);
    check!(status::sign_in_words(&start, &Chars(1), 21) == names[1]);
    let row = |index, width| {
        let now: ListedAt = at(START_NOW);
        status::search_words(&start, index, now, &Chars(1), &Chars(1), width)
            .unwrap()
            .1
    };
    let whole = "1 match · ran 1h ago · profile company-prod-admin-us";
    check!(row(0, 80) == whole);
    check!(row(0, 70) == "1 match · ran 1h ago · profile company-…admin-us");
    check!(row(1, 70) == "1 match · ran 1h ago · profile company-…admin-eu");
}

/// The attempt waits at a helper until it may run. In a terminal the app has to
/// give that up first, and doesn't take it back from one that still runs.
#[tokio::test(start_paused = true)]
async fn a_helper_waits_for_the_terminal() {
    let (mut start, mut probe) = screen(Keymap::Mac).await;
    enter("b", &mut start);
    let mut helper = probe.attempted().unwrap().at_helper();
    let next = start.next_input().await;
    check!(matches!(next, Input::HelperNext));
    check!(name(&start.apply(next)) == "Continue" && helper.runs());
    let waits = "Waiting for the profile's credential_process";
    check!(!says(&start).iter().any(|line| line.contains(waits)));
    tokio::time::advance(Duration::from_secs(4)).await;
    check!(says(&start)[0] == "Connecting to s3://b… 4s");
    check!(says(&start)[1].starts_with(waits));
    helper.give_up();
    let answered = answer(&mut start).await;
    check!(name(&start.apply(answered)) == "Continue" && !start.is_connecting());

    for refused in [true, false] {
        let (mut start, mut probe) = screen(Keymap::Terminal).await;
        enter("b", &mut start);
        let mut helper = probe.attempted().unwrap().at_helper();
        let next = start.next_input().await;
        check!(name(&start.apply(next)) == "LendTerminal");
        check!(!helper.runs());
        check!(status::lent_words(&start).starts_with("Connecting to s3://b: running"));
        check!(name(&start.apply(Input::TerminalLent)) == "Continue" && helper.runs());
        if refused {
            helper.refuse(0);
            let answered = answer(&mut start).await;
            check!(name(&start.apply(answered)) == "Continue" && !start.is_connecting());
        } else {
            helper.give_up();
            let answered = answer(&mut start).await;
            let Flow::Fail(words) = start.apply(answered) else {
                panic!("the terminal isn't free");
            };
            check!(words == "Could not sign in: it gave no credentials");
        }
    }
}

/// The next input but a tick.
async fn answer(start: &mut Start) -> Input {
    loop {
        match start.next_input().await {
            Input::Tick => {}
            input => return input,
        }
    }
}

/// Every hint names keys that do something, in each state; and it and every
/// message fit a terminal of 80 columns.
#[tokio::test(start_paused = true)]
async fn the_words_fit_80_columns_and_name_keys_that_act() {
    async fn at(
        focus: StartFocus,
        list: ListAt,
        refused: bool,
        unsigned: bool,
    ) -> (Start, StartProbe) {
        let (mut start, mut probe) =
            crate::app::testing::start(true, unsigned, Keymap::Terminal, VIEWPORT);
        let log = if list == ListAt::NoRows { "" } else { LOG };
        probe.read(&mut start, log, &["work"]).await;
        enter("ab", &mut start);
        let attempt = probe.attempted().unwrap();
        if refused {
            attempt.refuse(0);
            let answered = answer(&mut start).await;
            start.apply(answered);
        } else {
            press(&mut start, KeyClass::Esc);
        }
        match focus {
            StartFocus::Box => {}
            StartFocus::Button => drop(press(&mut start, KeyClass::Right)),
            StartFocus::SignIn => drop(press(&mut start, KeyClass::Tab)),
            StartFocus::List => drop(press(&mut start, KeyClass::Down)),
        }
        if list == ListAt::Below {
            press(&mut start, KeyClass::Down);
        }
        if list == ListAt::OffScreen {
            start.apply(Input::Wheel(Wheel::Down(2)));
        }
        assert_eq!((start.focus(), start.list_at()), (focus, list));
        (start, probe)
    }
    use StartFocus as F;
    let mut named = 0;
    for focus in F::ALL {
        for list in [
            ListAt::NoRows,
            ListAt::FirstRow,
            ListAt::Below,
            ListAt::OffScreen,
        ] {
            // Down goes to the first row.
            if (focus == F::List && list == ListAt::NoRows)
                || (focus != F::List && list == ListAt::Below)
            {
                continue;
            }
            for (refused, connecting, unsigned) in [
                (false, false, false),
                (true, false, false),
                (false, true, false),
                (false, false, true),
            ] {
                let state = async || {
                    let (mut start, probe) = at(focus, list, refused, unsigned).await;
                    if connecting && list == ListAt::OffScreen {
                        return None;
                    }
                    if connecting {
                        press(&mut start, KeyClass::Enter);
                        assert!(start.is_connecting());
                    }
                    Some((start, probe))
                };
                let Some((start, _probe)) = state().await else {
                    continue;
                };
                let hints = status::start_hints(&start);
                let line: Vec<&str> = hints.iter().map(|hint| hint.words).collect();
                check!(Chars(1).width(&line.join(" · ")) <= 78, "{line:?}");
                for hint in hints {
                    for &class in hint.keys {
                        named += 1;
                        let (mut start, mut probe) = state().await.unwrap();
                        while probe.attempted().is_some() {}
                        let before = (seen(&start), start.scroll());
                        let flow = press(&mut start, class);
                        let acts = name(&flow) != "Continue"
                            || probe.attempted().is_some()
                            || before != (seen(&start), start.scroll());
                        check!(acts, "{focus:?} {list:?} {class:?} {}", hint.words);
                    }
                }
            }
        }
    }
    check!(named > 0);

    for (index, unsigned) in (0..count_of_refusals()).flat_map(|i| [(i, false), (i, true)]) {
        let (mut start, mut probe) =
            crate::app::testing::start(true, unsigned, Keymap::Terminal, VIEWPORT);
        enter("ab", &mut start);
        probe.attempted().unwrap().refuse(index);
        let answered = answer(&mut start).await;
        start.apply(answered);
        let refusal = &refusals_to_open()[index];
        // Enter tries again where that can help, and else what is typed anew.
        let hint = status::start_hints(&start)[0].words;
        let anew = matches!(
            refusal,
            Refusal::NothingNamed
                | Refusal::NoSuchBucket { .. }
                | Refusal::BadName { .. }
                | Refusal::WrongRegion
                | Refusal::BadEndpoint
                | Refusal::OtherEndpoint { .. }
        );
        check!((hint == "Enter: open what you type") == anew, "{refusal:?}");
        let lines = says(&start);
        check!((1..=2).contains(&lines.len()), "{refusal:?}");
        // What a public bucket can meet when it is tried with credentials
        // names the choice that opens it, where there is one to make. A
        // helper's words take both lines. `NoCredentials` can't come of a
        // request that isn't signed.
        let public = matches!(
            refusal,
            Refusal::NotAllowed { signed: true, .. }
                | Refusal::CredentialsFailed { .. }
                | Refusal::Expired
                | Refusal::Rejected { .. }
        );
        let named = lines.iter().any(|line| line.contains("“no credentials”"));
        let missing = matches!(refusal, Refusal::NoCredentials { .. });
        check!(named == (missing || public && !unsigned), "{lines:?}");
        for line in &lines {
            check!(Chars(1).width(line) <= 78, "{line}");
        }
        // Only a detail, which is S3's or the system's, may be cut.
        let detailed = matches!(
            refusal,
            Refusal::CredentialsFailed { .. }
                | Refusal::Rejected { .. }
                | Refusal::Unreachable { .. }
                | Refusal::BadName { .. }
                | Refusal::Other { .. }
        );
        let whole = !lines.iter().any(|line| line.ends_with(status::HIDDEN));
        check!(whole || detailed, "{lines:?}");
        check!(!lines[0].ends_with(status::HIDDEN), "{lines:?}");
    }
}

/// A window has room to say what a click does, and its helper has no terminal to
/// ask in.
#[tokio::test(start_paused = true)]
async fn a_window_says_what_a_terminal_cannot() {
    let line = |start: &Start| {
        let words = status::start_hints(start).iter().map(|hint| hint.words);
        words.collect::<Vec<_>>().join(" · ")
    };
    for (keymap, hint, asks) in [
        (Keymap::Terminal, "↓: recent · Tab", "ask you for something"),
        (
            Keymap::Linux,
            "↓: recent · click: open one · Tab",
            "open a window or a browser page",
        ),
    ] {
        let (mut start, mut probe) = screen(keymap).await;
        check!(line(&start).contains(hint), "{keymap:?}");
        enter("ab", &mut start);
        let _helper = probe.attempted().unwrap().at_helper();
        let says = |start: &Start| status::start_message(start, &Chars(1), 100);
        while says(&start).len() < 2 {
            let input = start.next_input().await;
            if let Flow::LendTerminal = start.apply(input) {
                start.apply(Input::TerminalLent);
            }
        }
        check!(says(&start)[1].words.ends_with(asks), "{keymap:?}");
        press(&mut start, KeyClass::Esc);
        // Refused, with what may help another time.
        enter("ab", &mut start);
        probe.attempted().unwrap().refuse(0);
        let answered = answer(&mut start).await;
        start.apply(answered);
        check!(line(&start).contains(hint), "{keymap:?}");
    }
}

/// A row is cut in its search, and its words only when they leave no room.
#[tokio::test(start_paused = true)]
async fn a_row_is_cut_in_its_search_first() {
    let (start, _probe) = screen(Keymap::Terminal).await;
    let now: ListedAt = at(START_NOW);
    let row = |index, width| {
        status::search_words(&start, index, now, &Chars(1), &Chars(1), width).unwrap()
    };
    check!(row(0, 76) == ("logs/2026-*/*.gz".into(), "42 matches · ran 1h ago".into()));
    let (search, words) = row(1, 76);
    check!(search == "noaa-goes16/ABI-L1b-RadC/2026/001…");
    check!(words == "24 matches · ran 2h ago · no credentials");
    check!(row(2, 100).1 == "1204 matches · ran 5h ago");
    check!(row(3, 100).1 == "87 matches · incomplete · ran 1d ago · profile work");
    check!(row(4, 100).1 == "3 matches · ran 2d ago · at http://minio:9000");
    let (search, words) = row(3, 40);
    check!((search.chars().count(), words.chars().count()) == (20, 18));
    // As much of each in an app whose characters are wider, by either measure.
    let wide = |searches, fit, width| {
        status::search_words(&start, 3, now, &Chars(searches), &Chars(fit), width).unwrap()
    };
    check!(wide(8, 8, 320) == (search.clone(), words.clone()));
    check!(wide(8, 6, 22 * 8 + 18 * 6) == (search, words));
    check!(status::search_words(&start, 5, now, &Chars(1), &Chars(1), 76) == None);
}

/// The list says nothing until it was read, and with no history there is none.
#[tokio::test(start_paused = true)]
async fn the_list_says_what_it_is() {
    let title = |start: &Start| status::searches_title(start);
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    check!(title(&start).as_deref() == Some("Recent searches"));
    check!(status::no_searches(&start) == None);
    probe.read(&mut start, "", &[]).await;
    check!(title(&start).as_deref() == Some("Recent searches · 0"));
    check!(
        status::no_searches(&start)
            .unwrap()
            .starts_with("No searches yet")
    );
    let (start, _probe) = screen(Keymap::Mac).await;
    check!(title(&start).as_deref() == Some("Recent searches · 5"));
    check!(status::no_searches(&start) == None);
    let (start, _probe) = crate::app::testing::start(false, false, Keymap::Mac, VIEWPORT);
    check!(title(&start) == None && !start.has_list());
}

/// The box has the keys, types and copies only while it takes them.
#[tokio::test(start_paused = true)]
async fn the_box_types_and_copies_while_it_has_the_keys() {
    let letter = Key::new(KeyCode::Char('a'), Modifiers::NONE);
    let (mut start, mut probe) = screen(Keymap::Linux).await;
    let has = |start: &Start| {
        use StartFocus as F;
        F::ALL.map(|at| start.has_keys(at))
    };
    enter("logs", &mut start);
    let select = || Input::Text(TextAct::Select { anchor: 0, head: 3 });
    // Connecting: nothing has the keys.
    start.apply(select());
    check!(has(&start) == [false; 4]);
    check!(!start.types_in_box(&letter) && start.copied() == None);
    probe.attempted().unwrap().refuse(0);
    let answered = answer(&mut start).await;
    start.apply(answered);
    check!(has(&start) == [true, false, false, false]);
    check!(start.types_in_box(&letter) && start.copied() == None);
    check!(!start.types_in_box(&Key::new(KeyCode::Enter, Modifiers::NONE)));
    start.apply(select());
    check!(start.copied().as_deref() == Some("log"));
    start.apply(Input::Click(Target::SignIn));
    check!(has(&start) == [false, false, true, false]);
    check!(!start.types_in_box(&letter) && start.copied() == None);
}
