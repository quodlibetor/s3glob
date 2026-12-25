//! The start screen (ARCHITECTURE.md § The start screen): its keys, and S1 to
//! S23 of § States. Its options are in `options`, and the account's buckets, S24
//! to S30, in `buckets`.

use std::time::Duration;

use assert2::check;
use clap::Parser as _;

use super::super::driver::{DOUBLE_CLICK, Held};
use super::super::help::HelpTab;
use super::super::input::{KEY_CLASSES, KeyClass};
use super::super::key::{Key, KeyCode, Modifiers};
use super::super::line_edit::{Keymap, LineBox, TextAct};
use super::super::scroll::{Move, Wheel};
use super::super::start::{
    Action, Board, Field, Fields, Flow, Input, KeyOutcome, ListAt, Start, StartBox, StartFocus,
    StartViewport, Target, Turn, handle_key,
};
use super::super::status::{self, Fit as _, Tone};
use super::super::testing::*;
use crate::connect::{Access, Refusal, Wanted};
use crate::credential_process::HelperRuns;
use crate::options::{GuiOpts, split_pattern};
use crate::retry::{Retrier, service_error};
use crate::session::ListedAt;
use crate::settings::{Endpoint, RegionSaid, Settings};

mod buckets;
mod help;
mod options;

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
        Flow::Scroll(_) => "Scroll",
        Flow::LendTerminal => "LendTerminal",
        Flow::Open(_) => "Open",
        Flow::Fail(_) => "Fail",
        Flow::Quit => "Quit",
    }
}

/// The hints, as a terminal's line of them.
fn line(start: &Start) -> String {
    let words = status::start_hints(start)
        .into_iter()
        .map(|hint| hint.words);
    words.collect::<Vec<_>>().join(" · ")
}

/// The message lines.
fn says(start: &Start) -> Vec<String> {
    let said = status::start_message(start, &Chars(1), 78);
    said.into_iter().map(|said| said.words).collect()
}

/// The table of ARCHITECTURE.md § The start screen § The keys and the mouse,
/// and of § The options, in a terminal. The box holds text, with the cursor at
/// its end.
fn key_row(
    focus: StartFocus,
    class: KeyClass,
    list: ListAt,
    shown: bool,
) -> (StartFocus, KeyOutcome) {
    use KeyClass as K;
    use KeyOutcome as O;
    use StartFocus as F;
    let rows = list != ListAt::NoRows;
    let edited = (F::Box, O::Edited(None));
    let row = |does| match list {
        ListAt::OffScreen => (F::List, O::ShowRow),
        ListAt::NoRows | ListAt::FirstRow | ListAt::Below => (F::List, does),
    };
    let last = |shown| match shown {
        true => F::Field(Field::CrossDelim),
        false => F::Options,
    };
    match (focus, class) {
        (_, K::CtrlC) => (focus, O::Quit),
        (_, K::CtrlL) => (focus, O::Pane),
        (_, K::F1) => (focus, O::Help(HelpTab::Patterns)),
        (F::Box, K::Question) => (focus, O::Edited(None)),
        (F::Field(field), K::Question) if field.text_box().is_some() => (focus, O::Edited(None)),
        (_, K::Question) => (focus, O::Help(HelpTab::Keys)),
        (F::Options, class) => match class {
            K::Tab if shown => (F::Field(Field::Endpoint), O::Nothing),
            K::Tab => (F::Button, O::Nothing),
            K::BackTab => (F::SignIn, O::Nothing),
            K::Enter => (focus, O::Show(!shown)),
            K::Right | K::RightNotAtEnd | K::CtrlRight if shown => {
                (F::Field(Field::Endpoint), O::Nothing)
            }
            K::Right | K::RightNotAtEnd | K::CtrlRight => (focus, O::Show(true)),
            K::Left | K::LeftNotAtStart | K::CtrlLeft if shown => (focus, O::Show(false)),
            _ => beside_box(focus, class, rows),
        },
        (F::Field(field), class) => {
            let (before, after) = match field {
                Field::Endpoint => (F::Options, F::Field(Field::Region)),
                Field::Region => (F::Field(Field::Endpoint), F::Field(Field::BucketIn)),
                Field::BucketIn => (F::Field(Field::Region), F::Field(Field::Delimiter)),
                Field::Delimiter => (F::Field(Field::BucketIn), F::Field(Field::CrossDelim)),
                Field::CrossDelim => (F::Field(Field::Delimiter), F::Button),
            };
            match (field.text_box(), class) {
                (_, K::Tab) => (after, O::Nothing),
                (_, K::BackTab) => (before, O::Nothing),
                (_, K::Enter) => (focus, O::Open),
                (None, K::Left | K::LeftNotAtStart | K::CtrlLeft) => {
                    (focus, O::Turn(field, Turn::Previous))
                }
                (None, K::Right | K::RightNotAtEnd | K::CtrlRight) => {
                    (focus, O::Turn(field, Turn::Next))
                }
                (None, _) => beside_box(focus, class, rows),
                (Some(_), K::Left | K::CtrlLeft) => (before, O::Nothing),
                (Some(_), K::Right | K::CtrlRight) => (after, O::Nothing),
                (Some(_), K::Up | K::ShiftUp | K::Esc | K::Down | K::CtrlDown | K::ShiftDown) => {
                    beside_box(focus, class, rows)
                }
                (
                    Some(_),
                    K::R
                    | K::P
                    | K::D
                    | K::E
                    | K::X
                    | K::J
                    | K::K
                    | K::Q
                    | K::Space
                    | K::Char
                    | K::Digit
                    | K::ShiftChar
                    | K::Backspace,
                ) => (focus, O::Edited(None)),
                (Some(_), _) => (focus, O::Nothing),
            }
        }
        (F::Box, K::Tab) => (F::SignIn, O::Nothing),
        (F::Button, K::BackTab) => (last(shown), O::Nothing),
        (F::SignIn, K::Tab) => (F::Options, O::Nothing),
        (F::List, K::BackTab) => (F::Button, O::Nothing),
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
            K::R
            | K::D
            | K::P
            | K::E
            | K::X
            | K::J
            | K::K
            | K::Space
            | K::Char
            | K::Digit
            | K::ShiftChar,
        )
        | (F::Box, K::Q | K::Backspace)
        | (F::List, K::R | K::D | K::P | K::X | K::Space | K::Char | K::Digit | K::ShiftChar) => {
            edited
        }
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
            | K::CtrlO
            | K::CtrlChar
            | K::CtrlR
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
            | K::CtrlO
            | K::CtrlChar
            | K::CtrlR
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
            | K::CtrlO
            | K::CtrlChar
            | K::CtrlR
            | K::AltChar
            | K::Backspace
            | K::Unused,
        ) => (focus, O::Nothing),
    }
}

/// What a key does on the line of the options and on a field with choices,
/// where it does the same.
fn beside_box(focus: StartFocus, class: KeyClass, rows: bool) -> (StartFocus, KeyOutcome) {
    use KeyClass as K;
    use KeyOutcome as O;
    match class {
        K::Up | K::ShiftUp | K::Esc => (StartFocus::Box, O::Nothing),
        K::Down | K::CtrlDown | K::ShiftDown if rows => (StartFocus::List, O::Move(Move::Home)),
        K::Q | K::SuperChar => (focus, O::Quit),
        K::R
        | K::D
        | K::P
        | K::E
        | K::X
        | K::J
        | K::K
        | K::Space
        | K::Char
        | K::Digit
        | K::ShiftChar => (StartFocus::Box, O::Edited(None)),
        _ => (focus, O::Nothing),
    }
}

/// Fields that hold "ab" in each text, with the cursor `at`.
fn fields_at(at: usize) -> Fields {
    let mut fields = Fields::of(&opts(&[]));
    for field in [Field::Endpoint, Field::Region, Field::Delimiter] {
        let text = "ab".to_owned();
        fields.act(field, TextAct::Replace { range: 0..99, text });
        fields.act(
            field,
            TextAct::Select {
                anchor: at,
                head: at,
            },
        );
    }
    fields
}

#[test]
fn start_key_table_is_exhaustive() {
    use StartFocus as F;
    // A new one fails to compile here: add it to `ALL`.
    let index = |focus| match focus {
        F::Box => 0,
        F::Button => 1,
        F::SignIn => 2,
        F::Options => 3,
        F::Field(Field::Endpoint) => 4,
        F::Field(Field::Region) => 5,
        F::Field(Field::BucketIn) => 6,
        F::Field(Field::Delimiter) => 7,
        F::Field(Field::CrossDelim) => 8,
        F::List => 9,
    };
    check!(F::ALL.map(index) == [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    let lists = [
        ListAt::NoRows,
        ListAt::FirstRow,
        ListAt::Below,
        ListAt::OffScreen,
    ];
    let boards = lists
        .into_iter()
        .flat_map(|list| [(list, false), (list, true)]);
    for (focus, (list, shown)) in F::ALL
        .into_iter()
        .flat_map(|focus| boards.clone().map(move |board| (focus, board)))
    {
        if (focus == F::List && list == ListAt::NoRows) || (!shown && matches!(focus, F::Field(_)))
        {
            continue;
        }
        for &class in KEY_CLASSES {
            // The box keeps its cursor while the keys are elsewhere, and what is
            // typed there goes to its end.
            let at_end = focus == F::Box && class != KeyClass::RightNotAtEnd;
            let mut text = LineBox::with_cursor("ab", if at_end { 2 } else { 0 });
            let at_start = [KeyClass::RightNotAtEnd, KeyClass::Left, KeyClass::CtrlLeft];
            let mut fields = fields_at(if at_start.contains(&class) { 0 } else { 2 });
            let mut to = focus;
            let board = Board {
                text: &mut text,
                fields: &mut fields,
                shown,
                list,
                has_remedy: false,
            };
            let outcome = handle_key(&mut to, board, Keymap::Terminal, class.example());
            let case = format!("{focus:?} {class:?} {list:?} {shown}");
            check!(
                (to, outcome.clone()) == key_row(focus, class, list, shown),
                "{case}"
            );
            if outcome == KeyOutcome::Edited(None) && to == F::Box && focus != F::Box {
                check!(text.value().starts_with("ab"), "{case}");
                check!(text.cursor() == 3, "{case}");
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
    pane: String,
    says: Vec<String>,
    shown: bool,
    settings: Settings,
    choices: [&'static str; 2],
    delimiter: String,
}

fn seen(start: &Start) -> Seen {
    Seen {
        text: start.text().value().to_owned(),
        access: access(start),
        focus: start.focus(),
        connecting: start.is_connecting(),
        pane: status::pane_title(start, &Chars(1), 99),
        says: says(start),
        shown: start.shows_fields(),
        settings: start.fields().said().0,
        choices: [Field::BucketIn, Field::CrossDelim]
            .map(|field| status::field_words(start, field)),
        delimiter: start.text_of(StartBox::Delimiter).value().to_owned(),
    }
}

/// While it connects, from each focus, nothing but Esc, `q`, Ctrl-C, closing
/// a click on Stop and what the attempt says does anything: the right column of
/// § States.
#[tokio::test(start_paused = true)]
async fn nothing_else_acts_while_it_connects() {
    use StartFocus as F;
    // No key opens a bucket from the line of the options.
    for from in F::ALL.into_iter().filter(|from| *from != F::Options) {
        let types = from == F::Box || matches!(from, F::Field(field) if field.text_box().is_some());
        let connecting = async || {
            let (mut start, mut probe) = screen(Keymap::Terminal).await;
            match from {
                F::Box => enter("b", &mut start),
                F::Button | F::SignIn | F::Options | F::Field(_) => {
                    enter("b", &mut start);
                    press(&mut start, KeyClass::Esc);
                    start.apply(Input::Click(Target::Options));
                    press(&mut start, KeyClass::Esc);
                    while start.focus() != from {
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
            let quits = class == KeyClass::CtrlC || (is_q && !types);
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
                // The paused clock goes on once no task has anything to do: how many
                // turns the attempt needs to end depends on what ran before.
                tokio::time::sleep(Duration::from_millis(1)).await;
                check!(attempt.is_over(), "{case}");
            } else {
                check!(seen(&start) == before, "{case}");
                check!(!attempt.is_over(), "{case}");
            }
        }
        let (mut start, mut probe, attempt) = connecting().await;
        let before = seen(&start);
        let row = start.row_target(1).unwrap();
        for input in [
            Input::Click(Target::Box),
            Input::Click(Target::Button(Action::Open)),
            Input::Click(Target::Button(Action::Stop)),
            Input::Click(Target::SignIn),
            Input::Click(Target::Change(Turn::Next)),
            Input::Click(row),
            Input::Click(Target::Options),
            Input::Click(Target::Field(Field::Region)),
            Input::Click(Target::Turn(Field::BucketIn, Turn::Next)),
            Input::Text(StartBox::Bucket, TextAct::Undo),
            Input::Text(StartBox::Region, TextAct::Undo),
            Input::Paste("q\r".to_owned()),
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
            (&[KeyClass::Tab; 3], F::Button),
            (&[KeyClass::Tab; 2], F::Options),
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
        &[KeyClass::Right, KeyClass::Enter],
        &[KeyClass::Down, KeyClass::Enter],
    ] {
        let begun = async || {
            let (mut start, mut probe) = screen(Keymap::Linux).await;
            start.apply(Input::Text(
                StartBox::Bucket,
                TextAct::Replace {
                    range: 0..0,
                    text: "b".into(),
                },
            ));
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
    start.apply(Input::Text(
        StartBox::Bucket,
        TextAct::Replace {
            range: 0..0,
            text: "b".into(),
        },
    ));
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
    start.apply(Input::Text(StartBox::Bucket, TextAct::Undo));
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
    start.apply(Input::Text(StartBox::Bucket, TextAct::Undo));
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
            settings: start.fields().said().0,
            was_at: None,
            ran_in: None,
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
                let row = start.row_target(index).unwrap();
                start.apply(Input::Click(row));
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
            let Flow::Open(opened) = start.apply(answered) else {
                panic!("it opens");
            };
            let clock = std::sync::Arc::new(crate::session::WallClock);
            let config = opened.connected.into_config(clock, Keymap::Terminal);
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
        let row = start.row_target(index).unwrap();
        start.apply(Input::Click(row));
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
    let row = start.row_target(3).unwrap();
    start.apply(Input::Click(row));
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
    let row = start.row_target(3).unwrap();
    start.apply(Input::Click(row));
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
        status::row_words(&start, index, now, &Chars(1), &Chars(1), width)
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
        check!(status::lent_words(&start, &Chars(1)).starts_with("Connecting to s3://b: running"));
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

/// The second line says why an attempt waits, if that is more than the seconds that
/// the first counts. The helper's words come before it, while that runs.
#[tokio::test(start_paused = true)]
async fn the_start_screen_says_that_s3_slows_down() {
    use crate::listing::silent::{Fails, SilentAbout};
    crate::stderr_capture::sink_to_buffer();
    async fn ticks(start: &mut Start, secs: u64) {
        let until = tokio::time::Instant::now() + Duration::from_secs(secs);
        while let Ok(input) = tokio::time::timeout_at(until, start.next_input()).await {
            start.apply(input);
        }
        start.apply(Input::Tick);
    }
    let asks = |fails: Vec<Fails>| async move {
        let source = SilentAbout::new(&["a/"]).await;
        let source = source.fails_first("a/", &fails);
        let _ = source.ask("a/").await;
    };
    let slow = Fails::SlowDown(Duration::from_secs(12));
    let (mut start, mut probe) = screen(Keymap::Mac).await;
    enter("b", &mut start);
    let mut attempt = probe.attempted().unwrap();
    attempt.asks(asks(vec![slow]));
    ticks(&mut start, 4).await;
    check!(says(&start) == ["Connecting to s3://b… 4s"]);
    ticks(&mut start, 3).await;
    let again = "S3 asks to slow down, trying again in 5s";
    check!(says(&start) == ["Connecting to s3://b… 7s", again]);
    press(&mut start, KeyClass::Esc);
    check!(says(&start).is_empty());

    // The first line has the seconds of a silence until an attempt has failed.
    enter("", &mut start);
    let mut attempt = probe.attempted().unwrap();
    attempt.asks(asks(Vec::new()));
    ticks(&mut start, 20).await;
    check!(says(&start) == ["Connecting to s3://b… 20s"]);
    ticks(&mut start, 60).await;
    let words = says(&start);
    check!(
        words[1].starts_with("no answer for 80s, trying again"),
        "{words:?}"
    );
    press(&mut start, KeyClass::Esc);
    check!(says(&start).is_empty());

    // The helper ends after 8 s, and the request that it ran for is slowed down.
    enter("", &mut start);
    let mut attempt = probe.attempted().unwrap();
    let runs = HelperRuns::default();
    attempt.asks(async move {
        let retrier = Retrier::new(1, 10, Duration::from_secs(20)).of_connection(runs.clone());
        let attempt = || async {
            let helper = runs.begin();
            tokio::time::sleep(Duration::from_secs(8)).await;
            drop(helper);
            Err::<(), _>(service_error(503, Some("SlowDown"), Some("12000")))
        };
        let _ = retrier.send(attempt).await;
    });
    let _helper = attempt.at_helper();
    ticks(&mut start, 7).await;
    let words = says(&start);
    check!(
        words.len() == 2 && words[1].starts_with("Waiting for the profile's"),
        "{words:?}"
    );
    ticks(&mut start, 3).await;
    let again = "S3 asks to slow down, trying again in 10s";
    check!(says(&start) == ["Connecting to s3://b… 10s", again]);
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
            StartFocus::Options | StartFocus::Field(_) => {
                start.apply(Input::Click(Target::Options));
                while start.focus() != focus {
                    press(&mut start, KeyClass::Tab);
                }
                // Right in a text leaves it from the end, and Left changes a
                // choice.
            }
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
                    if connecting && (list == ListAt::OffScreen || focus == F::Options) {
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
                | Refusal::BadEndpoint(_)
                | Refusal::BadRegion { .. }
                | Refusal::BadDelimiter
                | Refusal::NotInPath { .. }
                | Refusal::OtherEndpoint { .. }
                | Refusal::ListedElsewhere { .. }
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
        // What asks where the bucket goes stands after what was cut.
        let asks = matches!(
            refusal,
            Refusal::Unreachable {
                bucket_in_host: true,
                ..
            }
        );
        check!(
            asks == lines[1..]
                .iter()
                .any(|line| line.ends_with("See Options (Tab)"))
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
        // Refused, with a control that may help, whose name takes the room.
        enter("ab", &mut start);
        probe.attempted().unwrap().refuse(0);
        let answered = answer(&mut start).await;
        start.apply(answered);
        check!(
            line(&start).contains("↓: recent · Tab: sign in"),
            "{keymap:?}"
        );
    }
}

/// A row is cut in its search, and its words only when they leave no room.
#[tokio::test(start_paused = true)]
async fn a_row_is_cut_in_its_search_first() {
    let (start, _probe) = screen(Keymap::Terminal).await;
    let now: ListedAt = at(START_NOW);
    let row =
        |index, width| status::row_words(&start, index, now, &Chars(1), &Chars(1), width).unwrap();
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
        status::row_words(&start, 3, now, &Chars(searches), &Chars(fit), width).unwrap()
    };
    check!(wide(8, 8, 320) == (search.clone(), words.clone()));
    check!(wide(8, 6, 22 * 8 + 18 * 6) == (search, words));
    check!(status::row_words(&start, 5, now, &Chars(1), &Chars(1), 76) == None);
}

/// The list says nothing until it was read.
#[tokio::test(start_paused = true)]
async fn the_list_says_what_it_is() {
    let title = |start: &Start| status::pane_title(start, &Chars(1), 99);
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    check!(title(&start) == "Recent searches");
    check!(status::no_rows(&start) == None);
    probe.read(&mut start, "", &[]).await;
    check!(title(&start) == "Recent searches · 0");
    check!(
        status::no_rows(&start)
            .unwrap()
            .starts_with("No searches yet")
    );
    let (start, _probe) = screen(Keymap::Mac).await;
    check!(title(&start) == "Recent searches · 5");
    check!(status::no_rows(&start) == None);
    // With no history the pane is the buckets', and without credentials none.
    let (start, _probe) = crate::app::testing::start(false, false, Keymap::Mac, VIEWPORT);
    check!(title(&start) == "Buckets" && start.has_list());
    check!(status::no_rows(&start).unwrap().starts_with("Ctrl-L lists"));
    let (start, _probe) = crate::app::testing::start(false, true, Keymap::Mac, VIEWPORT);
    check!(title(&start) == "" && !start.has_list());
}

/// The box has the keys, types and copies only while it takes them.
#[tokio::test(start_paused = true)]
async fn the_box_types_and_copies_while_it_has_the_keys() {
    let letter = Key::new(KeyCode::Char('a'), Modifiers::NONE);
    let (mut start, mut probe) = screen(Keymap::Linux).await;
    let has = |start: &Start| -> Vec<StartFocus> {
        let all = StartFocus::ALL.into_iter();
        all.filter(|at| start.has_keys(*at)).collect()
    };
    enter("logs", &mut start);
    let select = || Input::Text(StartBox::Bucket, TextAct::Select { anchor: 0, head: 3 });
    // Connecting: nothing has the keys.
    start.apply(select());
    check!(has(&start).is_empty());
    check!(!start.types_in_box(&letter) && start.copied() == None);
    probe.attempted().unwrap().refuse(0);
    let answered = answer(&mut start).await;
    start.apply(answered);
    check!(has(&start) == [StartFocus::Box]);
    check!(start.types_in_box(&letter) && start.copied() == None);
    check!(!start.types_in_box(&Key::new(KeyCode::Enter, Modifiers::NONE)));
    start.apply(select());
    check!(start.copied().as_deref() == Some("log"));
    start.apply(Input::Click(Target::SignIn));
    check!(has(&start) == [StartFocus::SignIn]);
    check!(!start.types_in_box(&letter) && start.copied() == None);
    // Of the fields, it is about the one that has the keys.
    start.apply(Input::Click(Target::Options));
    start.apply(Input::Click(Target::Field(Field::Region)));
    check!(start.types_in_box(&letter) && start.copied() == None);
    let typed = TextAct::Replace {
        range: 0..0,
        text: "garage".to_owned(),
    };
    start.apply(Input::Text(StartBox::Region, typed));
    let all = TextAct::Select {
        anchor: 0,
        head: 99,
    };
    start.apply(Input::Text(StartBox::Region, all));
    check!(start.copied().as_deref() == Some("garage"));
    start.apply(Input::Click(Target::Field(Field::BucketIn)));
    check!(!start.types_in_box(&letter) && start.copied() == None);
}

/// A paste opens nothing, moves nothing and quits nothing, wherever the keys are;
/// and it is the text of the box that has them.
#[tokio::test(start_paused = true)]
async fn a_paste_is_only_text() {
    let paste = |text: &str| Input::Paste(text.to_owned());
    for (to, has) in [
        (&[][..], Some(StartBox::Bucket)),
        (&[KeyClass::Tab], None),
        (&[KeyClass::Down], None),
        (&[KeyClass::Tab, KeyClass::Tab], None),
        (
            &[KeyClass::Tab, KeyClass::Tab, KeyClass::Enter, KeyClass::Tab],
            Some(StartBox::Endpoint),
        ),
    ] {
        let (mut start, mut probe) = screen(Keymap::Terminal).await;
        for &class in to {
            press(&mut start, class);
        }
        check!(start.box_with_keys() == has);
        let before = seen(&start);
        check!(name(&start.apply(paste("\r\n"))) == "Continue");
        check!(seen(&start) == before);
        check!(name(&start.apply(paste("a\tq\r\nb/*\r\r"))) == "Continue");
        check!(start.focus() == before.focus && !start.is_connecting());
        check!(probe.attempted().is_none());
        if let Some(text_box) = has {
            check!(start.text_of(text_box).value() == "a\tqb/*");
        } else {
            check!(seen(&start) == before);
        }
    }
}

/// A refusal's place is taken by the words of a text that is too long, which go
/// with the next key or click; and the text stays.
#[tokio::test(start_paused = true)]
async fn a_text_that_is_too_long_is_said_so() {
    let too_long = ["Too long: a text box takes at most 4,096 bytes. Nothing was put in."];
    let (mut start, _probe) = screen(Keymap::Terminal).await;
    press(&mut start, KeyClass::Enter);
    check!(says(&start).len() == 1);
    start.apply(Input::Paste("b".repeat(5000)));
    check!(says(&start) == too_long);
    check!(start.text().value() == "" && start.remedy().is_none());
    press(&mut start, KeyClass::Tab);
    check!(says(&start).is_empty());
    press(&mut start, KeyClass::Esc);
    let full = "b".repeat(4096);
    start.apply(Input::Paste(full.clone()));
    check!(says(&start).is_empty() && start.text().value() == full);
    press(&mut start, KeyClass::Char);
    check!(says(&start) == too_long && start.text().value() == full);
    start.apply(Input::Click(Target::SignIn));
    check!(says(&start).is_empty());
}
