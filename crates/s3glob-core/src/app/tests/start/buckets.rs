//! The account's buckets in the list's pane (ARCHITECTURE.md § The account's
//! buckets), S24 to S31. What is asked of a store, and what comes of its answer,
//! is `connect`'s to test, over a real one.

use std::collections::BTreeSet;

use assert2::check;
use proptest::prelude::*;

use super::*;
use crate::app::start::{Pane, PaneAct};
use crate::app::testing::{AskedForBuckets, refusals_to_list, refusals_to_open, start_with_flags};
use crate::connect::{RegionFrom, WantedBuckets, WasAt};

/// How long the last Ctrl-L or a click has to be past.
const WAIT: Duration = DOUBLE_CLICK;

fn title(start: &Start) -> String {
    status::pane_title(start, &Chars(1), 78)
}

/// The names on the rows.
fn names(start: &Start) -> Vec<String> {
    match start.pane() {
        Pane::Buckets(listed) => {
            let rows = (0..listed.rows()).map(|index| listed.row(index).unwrap().to_owned());
            rows.collect()
        }
        Pane::None | Pane::Reading | Pane::Searches(_) | Pane::NotListed => Vec::new(),
    }
}

/// Press Ctrl-L, once the last one is long enough ago.
async fn ask(start: &mut Start, probe: &mut StartProbe) -> Option<AskedForBuckets> {
    tokio::time::advance(WAIT).await;
    press(start, KeyClass::CtrlL);
    probe.asked_for_buckets()
}

async fn hear(start: &mut Start) -> Flow {
    let answered = answer(start).await;
    start.apply(answered)
}

/// The buckets with these names are asked for, and come.
async fn list(start: &mut Start, probe: &mut StartProbe, names: &[&str]) {
    ask(start, probe).await.unwrap().answer(names);
    hear(start).await;
    tokio::time::advance(WAIT).await;
}

fn type_text(start: &mut Start, text_box: StartBox, text: &str) {
    let replace = TextAct::Replace {
        range: 0..usize::MAX,
        text: text.to_owned(),
    };
    start.apply(Input::Text(text_box, replace));
}

/// Nothing asks for them but Ctrl-L and a click, and a key that is held asks
/// once, also in a terminal, which can't tell.
#[tokio::test(start_paused = true)]
async fn only_asking_lists_the_buckets() {
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    start.apply(Input::Click(Target::Options));
    for focus in StartFocus::ALL {
        while start.focus() != focus {
            press(&mut start, KeyClass::Tab);
        }
        press(&mut start, KeyClass::Right);
        press(&mut start, KeyClass::Left);
    }
    for index in 0..start.rows() {
        start.apply(Input::Click(start.row_target(index).unwrap()));
        probe.attempted().unwrap().refuse(0);
        hear(&mut start).await;
    }
    check!(probe.asked_for_buckets().is_none());

    for (history, first_repeat, at_most) in [
        (true, Duration::from_millis(30), 1),
        (false, Duration::from_millis(30), 1),
        // Where the system waits this long before it repeats a key.
        (true, Duration::from_millis(660), 1),
        (false, Duration::from_millis(660), 2),
    ] {
        let (mut start, mut probe) =
            crate::app::testing::start(history, false, Keymap::Terminal, VIEWPORT);
        let mut asked = 0;
        let mut wait = first_repeat;
        for _ in 0..50 {
            press(&mut start, KeyClass::CtrlL);
            if let Some(attempt) = probe.asked_for_buckets() {
                asked += 1;
                attempt.answer(&["a"]);
                while start.is_connecting() {
                    hear(&mut start).await;
                }
            }
            tokio::time::advance(wait).await;
            wait = Duration::from_millis(30);
        }
        check!((1..=at_most).contains(&asked), "{history} {first_repeat:?}");
    }
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Linux, VIEWPORT);
    let key = KeyClass::CtrlL.example();
    let held = Held::Yes;
    start.apply(Input::Key { key, held });
    check!(probe.asked_for_buckets().is_none() && !start.is_connecting());
    // Under `--no-sign-request` there is nothing to ask with.
    for history in [true, false] {
        let (mut start, mut probe) =
            start_with_flags(&["--no-sign-request"], history, Keymap::Linux, VIEWPORT);
        check!(start.pane_act() == None && start.has_list() == history);
        check!(ask(&mut start, &mut probe).await.is_none());
        start.apply(Input::Click(Target::Pane(PaneAct::ListBuckets)));
        check!(probe.asked_for_buckets().is_none() && !start.is_connecting());
    }
}

/// S24 to S26: the label says what Ctrl-L does, and the pane what it has.
#[tokio::test(start_paused = true)]
async fn the_buckets_take_the_searches_place_and_give_it_back() {
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    type_text(&mut start, StartBox::Bucket, "lo");
    let attempt = ask(&mut start, &mut probe).await.unwrap();
    check!(says(&start) == ["Listing the buckets…"]);
    check!(title(&start) == "Recent searches · 5");
    attempt.answer(&["logs", "a", "b", "c"]);
    hear(&mut start).await;
    check!(names(&start) == ["a", "b", "c", "logs"]);
    check!(title(&start) == "Buckets · 4" && says(&start).is_empty());
    check!(start.pane_act() == Some(PaneAct::ShowSearches));
    check!(start.focus() == StartFocus::Box && start.scroll().selected == 0);
    // What is typed now takes the text's place.
    check!(start.text().selected_text().as_deref() == Some("lo"));
    let more = status::rows_below(&start, 2);
    check!(more == "… and 2 more");

    // To the searches, without a request.
    press(&mut start, KeyClass::End);
    press(&mut start, KeyClass::Down);
    press(&mut start, KeyClass::Down);
    check!(ask(&mut start, &mut probe).await.is_none());
    check!(title(&start) == "Recent searches · 5" && !start.is_connecting());
    check!(start.focus() == StartFocus::Box && start.scroll().selected == 0);
    // Stopped, or refused, the pane keeps what it had.
    let stopped = ask(&mut start, &mut probe).await.unwrap();
    press(&mut start, KeyClass::Esc);
    tokio::task::yield_now().await;
    check!(stopped.is_over() && title(&start) == "Recent searches · 5");
    ask(&mut start, &mut probe).await.unwrap().fail();
    hear(&mut start).await;
    check!(says(&start)[0] == "Could not list the buckets");
    check!(title(&start) == "Recent searches · 5");

    // With no history Ctrl-L asks again, and searches that are read late are
    // unseen.
    let (mut start, mut probe) = crate::app::testing::start(false, false, Keymap::Mac, VIEWPORT);
    list(&mut start, &mut probe, &[]).await;
    check!(title(&start) == "Buckets · 0");
    check!(
        status::no_rows(&start)
            .unwrap()
            .starts_with("This account has no buckets")
    );
    check!(start.pane_act() == Some(PaneAct::ListBuckets));
    list(&mut start, &mut probe, &["new"]).await;
    check!(names(&start) == ["new"]);
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Mac, VIEWPORT);
    list(&mut start, &mut probe, &["a"]).await;
    probe.read(&mut start, LOG, &[]).await;
    check!(title(&start) == "Buckets · 1");
}

/// The title says when there are more than came, and how many can't be shown,
/// which goes where there is no room.
#[tokio::test(start_paused = true)]
async fn the_title_counts_what_is_not_there() {
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    let given = ["a", "ab", "c", "d/e", ""].map(str::to_owned);
    let attempt = ask(&mut start, &mut probe).await.unwrap();
    attempt.answer_with(BTreeSet::from(given), true);
    hear(&mut start).await;
    check!(title(&start) == "Buckets · the first 3 · 2 can't be opened");
    type_text(&mut start, StartBox::Bucket, "A");
    check!(title(&start) == "Buckets · 2 of the first 3 · 2 can't be opened");
    check!(status::pane_title(&start, &Chars(1), 30) == "Buckets · 2 of the first 3");
    ask(&mut start, &mut probe).await;
    list(&mut start, &mut probe, &["/", "a/b"]).await;
    let none = status::no_rows(&start).unwrap();
    check!(none == "None of this account's buckets can be opened here");
}

/// S27: only an edit of the bucket's box narrows, by the bucket that it names;
/// and Enter opens what is typed, whichever rows there are.
#[tokio::test(start_paused = true)]
async fn typing_narrows_the_buckets() {
    let (start, mut probe) = screen(Keymap::Terminal).await;
    // As after an open bucket.
    let mut start = start.with_text("logs-old/2026/".to_owned());
    let all = ["Prod-Logs", "data", "logs-new", "logs-old"];
    list(&mut start, &mut probe, &all).await;
    check!(names(&start) == all);
    // Neither does another box.
    start.apply(Input::Click(Target::Options));
    type_text(&mut start, StartBox::Delimiter, "|");
    check!(names(&start) == all && title(&start) == "Buckets · 4");
    press(&mut start, KeyClass::Esc);
    for (text, left) in [
        ("log", &["Prod-Logs", "logs-new", "logs-old"][..]),
        ("s3://LOGS-/x/*", &["logs-new", "logs-old"]),
        ("lgos", &[]),
        ("/x", &all),
        ("", &all),
        ("logs-n", &["logs-new"]),
    ] {
        press(&mut start, KeyClass::End);
        type_text(&mut start, StartBox::Bucket, text);
        check!(names(&start) == left, "{text}");
        check!(start.scroll().selected == 0);
    }
    check!(title(&start) == "Buckets · 1 of 4");
    start.apply(Input::Text(StartBox::Bucket, TextAct::Undo));
    check!(names(&start) == all);
    enter("lgos", &mut start);
    check!(
        status::no_rows(&start)
            .unwrap()
            .starts_with("None of these has “lgos”")
    );
    let attempt = probe.attempted().unwrap();
    check!(attempt.wanted.arg.bucket == "lgos");
    // Refused, the rows are as they were, and so they are after a pick.
    attempt.refuse(2);
    hear(&mut start).await;
    check!(names(&start) == Vec::<String>::new());
    type_text(&mut start, StartBox::Bucket, "logs");
    let narrowed = names(&start);
    start.apply(Input::Click(start.row_target(1).unwrap()));
    probe.attempted().unwrap().refuse(2);
    hear(&mut start).await;
    check!(names(&start) == narrowed && start.scroll().selected == 1);
}

/// S28 and S29: what opens is the bucket on the row, whatever is in its name and
/// whatever another search expected of one that is called the same.
#[tokio::test(start_paused = true)]
async fn a_picked_bucket_is_the_one_that_opens() {
    let too_long = "x".repeat(4096);
    let given = [
        "scratch",
        "s3:",
        "s3:x",
        "a b",
        "a*[",
        "\n\tc",
        "\u{1b}[31m",
        "é",
        "a/b",
        &too_long,
    ];
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    // Of another store.
    start.apply(Input::Click(start.row_target(4).unwrap()));
    let attempt = probe.attempted().unwrap();
    check!(attempt.wanted.arg.bucket == "scratch" && attempt.wanted.was_at.is_some());
    attempt.refuse(other_endpoint());
    hear(&mut start).await;
    list(&mut start, &mut probe, &given).await;
    check!(names(&start).iter().any(|name| name == "\u{1b}[31m"));
    check!(
        !names(&start)
            .iter()
            .any(|name| name == "a/b" || *name == too_long)
    );
    let shown = names(&start);
    for (index, name) in shown.iter().enumerate() {
        check!(given.contains(&&**name));
        for by_click in [true, false] {
            let text = pattern_of(name);
            if by_click {
                tokio::time::advance(WAIT).await;
                start.apply(Input::Click(start.row_target(index).unwrap()));
            } else {
                press(&mut start, KeyClass::Down);
                for _ in 0..index {
                    press(&mut start, KeyClass::Down);
                }
                press(&mut start, KeyClass::E);
                check!(start.focus() == StartFocus::Box && says(&start).is_empty());
                check!(probe.attempted().is_none());
                check!(start.text().value() == text, "{name:?}");
                check!(names(&start) == shown);
                press(&mut start, KeyClass::Enter);
            }
            let attempt = probe.attempted().unwrap();
            let wanted = &attempt.wanted;
            check!(wanted.arg.bucket == *name && wanted.arg.glob.as_deref() == Some(""));
            check!(wanted.was_at == Some(WasAt::Buckets(None)), "{name:?}");
            // Where the list was asked for.
            let ran_in = wanted.ran_in.as_ref().unwrap();
            check!(ran_in.name == "us-east-1" && ran_in.from == RegionFrom::Listed);
            attempt.refuse(3);
            hear(&mut start).await;
        }
    }
    // A region that is typed is said to the bucket as it was to the list.
    start.apply(Input::Click(Target::Options));
    type_text(&mut start, StartBox::Region, "garage");
    list(&mut start, &mut probe, &["a"]).await;
    start.apply(Input::Click(start.row_target(0).unwrap()));
    let wanted = probe.attempted().unwrap().wanted;
    check!(wanted.settings.region == RegionSaid::of("garage") && wanted.ran_in == None);
}

/// Buckets of which none opens any more go, as they are the old store's. The one
/// that was picked still expects its own, and to list again asks no region of
/// theirs.
#[tokio::test(start_paused = true)]
async fn buckets_of_another_store_go() {
    let elsewhere = refusals_to_open();
    let elsewhere = elsewhere
        .iter()
        .position(|refusal| matches!(refusal, Refusal::ListedElsewhere { .. }));
    for (keeps_history, left) in [(true, "Recent searches · 0"), (false, "Buckets")] {
        let (mut start, mut probe) =
            crate::app::testing::start(keeps_history, false, Keymap::Terminal, VIEWPORT);
        probe.read(&mut start, "", &[]).await;
        list(&mut start, &mut probe, &["a", "b"]).await;
        press(&mut start, KeyClass::Down);
        press(&mut start, KeyClass::Enter);
        probe.attempted().unwrap().refuse(elsewhere.unwrap());
        hear(&mut start).await;
        check!(title(&start) == left && start.focus() == StartFocus::Box);
        check!(says(&start)[0].starts_with("These buckets were listed at "));
        press(&mut start, KeyClass::Enter);
        let attempt = probe.attempted().unwrap();
        check!(attempt.wanted.was_at == Some(WasAt::Buckets(None)));
        press(&mut start, KeyClass::Esc);
        let asked = ask(&mut start, &mut probe).await.unwrap();
        check!(asked.wanted.ran_in == None);
    }
}

fn pattern_of(name: &str) -> String {
    let text = format!("{name}/");
    // A name that begins as an address does is written as one.
    if split_pattern(&text).is_ok_and(|arg| arg.bucket == name) {
        text
    } else {
        format!("s3://{text}")
    }
}

/// One gesture does one thing: a click counts on what is there, once that has
/// been there for as long as a double click takes.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_pane_waits_for_what_it_has() {
    let label = |act| Input::Click(Target::Pane(act));
    use PaneAct::{ListBuckets, ShowSearches};
    let (mut start, mut probe) =
        crate::app::testing::start(true, false, Keymap::Terminal, VIEWPORT);
    let search = {
        // S16: there was no row to click before.
        probe.read(&mut start, LOG, &["work"]).await;
        let row = start.row_target(0).unwrap();
        start.apply(Input::Click(row.clone()));
        check!(probe.attempted().is_some());
        press(&mut start, KeyClass::Esc);
        row
    };
    // The button has just changed what it does.
    start.apply(label(ListBuckets));
    check!(probe.asked_for_buckets().is_none());
    stand().await;
    start.apply(label(ShowSearches));
    check!(!start.is_connecting());
    // A double click, whose list comes in between.
    start.apply(label(ListBuckets));
    probe.asked_for_buckets().unwrap().answer(&["a", "b"]);
    hear(&mut start).await;
    let bucket = start.row_target(0).unwrap();
    for early in [bucket.clone(), Target::Pane(ShowSearches)] {
        start.apply(Input::Click(early));
        check!(!start.is_connecting() && title(&start) == "Buckets · 2");
    }
    stand().await;
    // For what was there before.
    for gone in [search.clone(), Target::Pane(ListBuckets)] {
        start.apply(Input::Click(gone));
        check!(!start.is_connecting() && title(&start) == "Buckets · 2");
    }
    // Refused, it can be clicked again at once.
    start.apply(Input::Click(bucket.clone()));
    probe.attempted().unwrap().refuse(0);
    hear(&mut start).await;
    start.apply(Input::Click(bucket.clone()));
    check!(probe.attempted().is_some());
    press(&mut start, KeyClass::Esc);
    stand().await;
    // S25, and S30: the sign-in is another.
    for by_label in [true, false] {
        if by_label {
            start.apply(label(ShowSearches));
        } else {
            list(&mut start, &mut probe, &["a", "b"]).await;
            start.apply(Input::Click(Target::Change(Turn::Next)));
        }
        check!(title(&start) == "Recent searches · 5");
        for early in [search.clone(), Target::Pane(ListBuckets), bucket.clone()] {
            start.apply(Input::Click(early));
            check!(!start.is_connecting(), "{by_label}");
        }
        stand().await;
        start.apply(Input::Click(bucket.clone()));
        check!(!start.is_connecting());
    }
    start.apply(Input::Click(search));
    check!(probe.attempted().is_some());
}

/// While the buckets are asked for nothing else acts, with others shown.
#[tokio::test(start_paused = true)]
async fn nothing_else_acts_while_it_lists() {
    let listing = async || {
        let (mut start, mut probe) =
            crate::app::testing::start(false, false, Keymap::Terminal, VIEWPORT);
        list(&mut start, &mut probe, &["a", "b"]).await;
        press(&mut start, KeyClass::Down);
        let attempt = ask(&mut start, &mut probe).await.unwrap();
        tokio::time::advance(WAIT).await;
        (start, probe, attempt)
    };
    for &class in KEY_CLASSES {
        let (mut start, mut probe, attempt) = listing().await;
        let before = seen(&start);
        let flow = press(&mut start, class);
        // The list has the keys, and there `q` quits.
        let quits = [KeyClass::CtrlC, KeyClass::Q, KeyClass::SuperChar].contains(&class);
        check!(
            name(&flow) == if quits { "Quit" } else { "Continue" },
            "{class:?}"
        );
        check!(probe.attempted().is_none() && probe.asked_for_buckets().is_none());
        if class == KeyClass::Esc {
            check!(!start.is_connecting() && names(&start) == ["a", "b"]);
            tokio::task::yield_now().await;
            check!(attempt.is_over());
        } else {
            check!(seen(&start) == before, "{class:?}");
        }
    }
    let (mut start, mut probe, _attempt) = listing().await;
    let before = seen(&start);
    for target in [
        start.row_target(1).unwrap(),
        Target::Pane(PaneAct::ListBuckets),
        Target::Change(Turn::Next),
        Target::Button(Action::Open),
    ] {
        start.apply(Input::Click(target));
        check!(seen(&start) == before);
    }
    check!(probe.attempted().is_none() && probe.asked_for_buckets().is_none());
}

/// A helper runs for the list as for a bucket. A Ctrl-L that is still down as the
/// terminal comes back, of which the app heard nothing, runs it no second time.
#[tokio::test(start_paused = true)]
async fn a_helper_waits_for_the_terminal() {
    let (mut start, mut probe) =
        crate::app::testing::start(false, false, Keymap::Terminal, VIEWPORT);
    let mut helper = ask(&mut start, &mut probe).await.unwrap().at_helper();
    check!(name(&hear(&mut start).await) == "LendTerminal" && !helper.runs());
    check!(status::lent_words(&start, &Chars(1)).starts_with("Listing the buckets: running"));
    start.apply(Input::TerminalLent);
    check!(helper.runs());
    tokio::time::advance(Duration::from_secs(9)).await;
    helper.refuse(0);
    hear(&mut start).await;
    check!(!start.is_connecting());
    press(&mut start, KeyClass::CtrlL);
    check!(probe.asked_for_buckets().is_none());
    check!(ask(&mut start, &mut probe).await.is_some());
}

/// Each reason is told for the list: no word about a bucket, nor that no
/// credentials could help, and what would be pressed is Ctrl-L.
#[tokio::test(start_paused = true)]
async fn each_refusal_to_list_says_what_helps() {
    for (index, refusal) in refusals_to_list().iter().enumerate() {
        let (mut start, mut probe) = screen(Keymap::Terminal).await;
        ask(&mut start, &mut probe).await.unwrap().refuse(index);
        hear(&mut start).await;
        check!(title(&start) == "Recent searches · 5" && start.focus() == StartFocus::Box);
        let lines = says(&start);
        let all = lines.join(" ");
        check!(
            !all.contains("“no credentials”") && !all.contains("s3://"),
            "{all}"
        );
        check!(
            !all.contains("press Enter") || *refusal == Refusal::MayNotList,
            "{all}"
        );
        check!(lines.iter().all(|line| Chars(1).width(line) <= 78));
        check!(!line(&start).contains("try again"), "{refusal:?}");
        let said = status::start_message(&start, &Chars(1), 78);
        let blameless = matches!(refusal, Refusal::MayNotList | Refusal::UnsignedList);
        check!((said[0].tone == Tone::Plain) == blameless, "{refusal:?}");
        let names = |line: &String| line.contains("(Tab");
        check!(start.remedy().is_some() == lines.iter().any(names), "{all}");
        check!(
            status::remedy_line(&start)
                == start.remedy().and_then(|_| lines.iter().position(names))
        );
    }
    // Refused before there is an attempt.
    let (mut start, mut probe) = screen(Keymap::Terminal).await;
    start.apply(Input::Click(Target::Change(Turn::Previous)));
    check!(ask(&mut start, &mut probe).await.is_none() && !start.is_connecting());
    check!(says(&start)[0] == "Listing buckets needs credentials");
    press(&mut start, KeyClass::Tab);
    check!(start.focus() == StartFocus::SignIn);
}

/// On a bucket the hints are a bucket's.
#[tokio::test(start_paused = true)]
async fn the_hints_are_of_the_buckets() {
    for keymap in [Keymap::Terminal, Keymap::Linux] {
        let (mut start, mut probe) = screen(keymap).await;
        list(&mut start, &mut probe, &["a", "b"]).await;
        check!(line(&start).contains("↓: buckets"), "{}", line(&start));
        press(&mut start, KeyClass::Down);
        check!(line(&start).contains("Enter or click: open this bucket"));
        check!(line(&start).chars().count() <= 78);
    }
}

/// One with its own region, one at another store, one as this app is set.
const ROWS: &str = r#"
{"at":"2026-12-24T14:02:12Z","bucket":"a","glob":"a/*","matches":1,"end":"complete","sign_in":{"profile":"work"},"region":"eu-west-1"}
{"at":"2026-12-24T15:02:12Z","bucket":"b","endpoint":"http://a:1","glob":"b/*","matches":1,"end":"complete","sign_in":"usual","region":"us-east-1"}
{"at":"2026-12-24T16:02:12Z","bucket":"c","glob":"c/*","matches":1,"end":"complete","sign_in":"usual","region":"us-east-1"}
"#;

/// What asked for a list, as the screen has it in its own words.
#[derive(Debug, Clone, PartialEq)]
struct Set {
    access: Access,
    /// The two texts, an endpoint without its last `/`.
    said: [String; 2],
    region: String,
}

fn set(start: &Start) -> Set {
    let text = |at| start.text_of(at).value().to_owned();
    let said = text(StartBox::Region);
    let ran_in = start.fields().ran_in_last();
    let ran_in = ran_in.map_or("us-east-1", |asked| &*asked.name);
    Set {
        access: access(start),
        region: if said.is_empty() { ran_in } else { &said }.to_owned(),
        said: [
            text(StartBox::Endpoint).trim_end_matches('/').to_owned(),
            said,
        ],
    }
}

#[derive(Debug, Clone)]
enum Step {
    Ask,
    Answer,
    Refuse,
    Stop,
    SignIn(Turn),
    Endpoint(&'static str),
    Region(&'static str),
    Undo(StartBox),
    Type(&'static str),
    Pick(usize),
    Wheel,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => Just(Step::Ask),
        4 => Just(Step::Answer),
        1 => Just(Step::Refuse),
        1 => Just(Step::Stop),
        2 => prop_oneof![Just(Turn::Next), Just(Turn::Previous)].prop_map(Step::SignIn),
        2 => prop::sample::select(vec![
            "", "http://a:1", "http://a:1/", "http://a:1/p", "http://b:1", "x y",
        ])
        .prop_map(Step::Endpoint),
        2 => prop::sample::select(vec!["", "eu-west-1", "us-east-1"]).prop_map(Step::Region),
        1 => prop::sample::select(vec![StartBox::Bucket, StartBox::Endpoint, StartBox::Region])
            .prop_map(Step::Undo),
        1 => prop::sample::select(vec!["", "n", "zz"]).prop_map(Step::Type),
        3 => (0..4_usize).prop_map(Step::Pick),
        1 => Just(Step::Wheel),
    ]
}

/// The buckets are the last that came, for as long as what is set would ask for
/// the same.
async fn holds(steps: Vec<Step>) -> Result<(), TestCaseError> {
    let (mut start, mut probe) = crate::app::testing::start(true, false, Keymap::Linux, VIEWPORT);
    probe.read(&mut start, ROWS, &["default", "work"]).await;
    let mut attempt: Option<(AskedForBuckets, Set)> = None;
    let mut shown: Option<(String, Set)> = None;
    for (number, step) in steps.into_iter().enumerate() {
        tokio::time::advance(WAIT).await;
        match step {
            Step::Ask => {
                let was_connecting = start.is_connecting();
                let now = set(&start);
                press(&mut start, KeyClass::CtrlL);
                if !was_connecting && shown.take().is_none() {
                    attempt = probe.asked_for_buckets().map(|asked| (asked, now));
                }
            }
            Step::Answer => {
                if let Some((asked, with)) = attempt.take() {
                    let name = format!("n{number}");
                    let WantedBuckets { access, .. } = &asked.wanted;
                    prop_assert_eq!(access, &with.access);
                    asked.answer(&[&name]);
                    hear(&mut start).await;
                    shown = Some((name, with));
                }
            }
            Step::Refuse => {
                if let Some((asked, _)) = attempt.take() {
                    asked.refuse(0);
                    hear(&mut start).await;
                }
            }
            Step::Stop => {
                if start.is_connecting() {
                    press(&mut start, KeyClass::Esc);
                }
                if let Some((late, _)) = attempt.take() {
                    late.answer(&["late"]);
                    tokio::task::yield_now().await;
                }
            }
            Step::SignIn(turn) => drop(start.apply(Input::Click(Target::Change(turn)))),
            Step::Endpoint(text) => type_into(&mut start, StartBox::Endpoint, text),
            Step::Region(text) => type_into(&mut start, StartBox::Region, text),
            Step::Undo(text_box) => drop(start.apply(Input::Text(text_box, TextAct::Undo))),
            Step::Type(text) => type_text(&mut start, StartBox::Bucket, text),
            Step::Pick(index) => {
                if let Some(row) = start.row_target(index) {
                    start.apply(Input::Click(row));
                }
                if let Some(opening) = probe.attempted() {
                    opening.refuse(0);
                    hear(&mut start).await;
                }
            }
            Step::Wheel => drop(start.apply(Input::Wheel(Wheel::Down(1)))),
        }
        shown = shown.filter(|(_, with)| *with == set(&start));
        let there = match start.pane() {
            Pane::Buckets(listed) => Some(listed.buckets().names().to_vec()),
            _ => None,
        };
        let expected = shown.as_ref().map(|(name, _)| vec![name.clone()]);
        prop_assert_eq!(there, expected);
    }
    Ok(())
}

fn type_into(start: &mut Start, text_box: StartBox, text: &str) {
    if !start.shows_fields() {
        start.apply(Input::Click(Target::Options));
    }
    type_text(start, text_box, text);
}

proptest! {
    #![proptest_config(crate::proptest_support::config(128))]

    /// Whatever the person does, and however late an answer comes.
    #[test]
    fn prop_the_buckets_are_of_what_is_set(steps in prop::collection::vec(step(), 1..24)) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(holds(steps))?;
    }
}
