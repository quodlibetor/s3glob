//! The options (ARCHITECTURE.md § The options): what the line and the fields say
//! and do, where a refusal leads, and whose endpoint is used. That nothing
//! reaches a host too early is `connect`'s to test, over a real one.

use assert2::check;

use super::*;
use crate::app::driver::{Driver, Viewport};
use crate::app::start::Remedy;
use crate::app::state::App;
use crate::bucket::Bucket;

const ENDPOINT: StartFocus = StartFocus::Field(Field::Endpoint);
const REGION: StartFocus = StartFocus::Field(Field::Region);
const BUCKET_IN: StartFocus = StartFocus::Field(Field::BucketIn);
const DELIMITER: StartFocus = StartFocus::Field(Field::Delimiter);
const CROSS_DELIM: StartFocus = StartFocus::Field(Field::CrossDelim);

/// A screen of an app started with these flags, with the rows of [`LOG`].
async fn with_flags(flags: &[&str]) -> (Start, StartProbe) {
    let (mut start, mut probe) =
        crate::app::testing::start_with_flags(flags, true, Keymap::Linux, VIEWPORT);
    probe.read(&mut start, LOG, &["work"]).await;
    (start, probe)
}

/// Put `text` in place of what `text_box` has.
fn fill(start: &mut Start, text_box: StartBox, text: &str) {
    if !start.shows_fields() {
        start.apply(Input::Click(Target::Options));
    }
    let range = 0..start.text_of(text_box).value().chars().count();
    let text = text.to_owned();
    start.apply(Input::Text(text_box, TextAct::Replace { range, text }));
}

async fn refuse(start: &mut Start, probe: &mut StartProbe, refusal: usize) {
    probe.attempted().unwrap().refuse(refusal);
    let answered = answer(start).await;
    start.apply(answered);
}

/// No refusal asks for a restart, and Tab, or a click on the words, gives the
/// keys to the control that they name.
#[tokio::test(start_paused = true)]
async fn each_remedy_is_where_tab_goes() {
    for (index, unsigned) in (0..count_of_refusals()).flat_map(|i| [(i, false), (i, true)]) {
        let refused = async || {
            let (mut start, mut probe) =
                crate::app::testing::start(true, unsigned, Keymap::Terminal, VIEWPORT);
            probe.read(&mut start, LOG, &["work"]).await;
            enter("ab", &mut start);
            refuse(&mut start, &mut probe, index).await;
            (start, probe)
        };
        let (mut start, mut probe) = refused().await;
        let refusal = &refusals_to_open()[index];
        let case = format!("{refusal:?} {unsigned}");
        let lines = says(&start).join("\n");
        check!(
            !lines.contains("Start ") && !lines.contains("--region"),
            "{case}"
        );
        let (to, hint) = match refusal {
            Refusal::OtherEndpoint { was, .. } if was.endpoint().is_some() => {
                (ENDPOINT, "Tab: use that endpoint")
            }
            Refusal::OtherEndpoint { .. } => (ENDPOINT, "Tab: use AWS"),
            Refusal::BadEndpoint(_) => (ENDPOINT, "Tab: endpoint"),
            Refusal::WrongRegion | Refusal::BadRegion { .. } => (REGION, "Tab: region"),
            Refusal::BadDelimiter => (DELIMITER, "Tab: delimiter"),
            Refusal::Unreachable {
                bucket_in_host: true,
                ..
            }
            | Refusal::NotInPath { .. } => (BUCKET_IN, "Tab: bucket in"),
            _ => (StartFocus::SignIn, "Tab: sign in"),
        };
        check!(line(&start).contains(hint), "{case}");
        // Each that is told how to be left has it in its words.
        let named = lines.contains("(Tab") || lines.contains("press Tab");
        let remedy = start.remedy();
        // What the person named may have a key's name in it.
        let names = |line: &String| line.contains("(Tab") || line.contains("press Tab");
        let line = status::remedy_line(&start);
        check!(
            line == remedy
                .as_ref()
                .and_then(|_| says(&start).iter().position(names)),
            "{case}"
        );
        // No credentials are looked for where none may be used.
        let comes = !(unsigned && matches!(refusal, Refusal::NoCredentials { .. }));
        check!(remedy.is_some() == (named && comes), "{case}: {lines}");
        press(&mut start, KeyClass::Tab);
        check!(start.focus() == to, "{case}");
        check!(start.shows_fields() == matches!(to, StartFocus::Field(_)));
        check!(probe.attempted().is_none(), "{case}");
        let offered = matches!(refusal, Refusal::OtherEndpoint { .. });
        check!(says(&start).is_empty() == offered, "{case}");
        if let Refusal::OtherEndpoint { was, .. } = refusal {
            let text = start.text_of(StartBox::Endpoint);
            check!(text.value() == was.endpoint().unwrap_or("AWS"));
            check!(text.cursor() == text.value().chars().count());
        }
        let Some(remedy) = remedy else {
            continue;
        };
        let (mut clicked, _probe) = refused().await;
        clicked.apply(Input::Click(Target::Remedy(remedy.clone())));
        check!(seen(&clicked) == seen(&start), "{case}");
        // One for words that have gone does nothing.
        let (mut start, _probe) = refused().await;
        start.apply(Input::Click(Target::Remedy(other_than(&remedy).await)));
        check!(start.focus() == StartFocus::Box && !start.shows_fields());
        press(&mut start, KeyClass::Char);
        let before = seen(&start);
        start.apply(Input::Click(Target::Remedy(remedy)));
        check!(seen(&start) == before, "{case}");
        press(&mut start, KeyClass::Tab);
        check!(start.focus() == StartFocus::SignIn, "{case}");
    }
}

/// What another refusal leads to.
async fn other_than(remedy: &Remedy) -> Remedy {
    for index in 0..count_of_refusals() {
        let (mut start, mut probe) = screen(Keymap::Terminal).await;
        enter("ab", &mut start);
        refuse(&mut start, &mut probe, index).await;
        if let Some(other) = start.remedy().filter(|it| it != remedy) {
            return other;
        }
    }
    unreachable!("they differ")
}

/// Tab and Shift-Tab undo each other and go everywhere that is shown, and Right
/// from the line reaches each text and the first choice.
#[tokio::test(start_paused = true)]
async fn every_field_is_reached() {
    for (log, shown) in [(LOG, false), (LOG, true), ("", false), ("", true)] {
        let (mut start, mut probe) =
            crate::app::testing::start(true, false, Keymap::Linux, VIEWPORT);
        probe.read(&mut start, log, &[]).await;
        if shown {
            start.apply(Input::Click(Target::Options));
        }
        press(&mut start, KeyClass::Esc);
        let mut walk = vec![start.focus()];
        loop {
            press(&mut start, KeyClass::Tab);
            let to = start.focus();
            press(&mut start, KeyClass::BackTab);
            check!(Some(&start.focus()) == walk.last());
            press(&mut start, KeyClass::Tab);
            check!(start.focus() == to);
            if to == StartFocus::Box {
                break;
            }
            walk.push(to);
        }
        let there = StartFocus::ALL.into_iter().filter(|focus| match focus {
            StartFocus::Field(_) => shown,
            StartFocus::List => !log.is_empty(),
            StartFocus::Box | StartFocus::Button | StartFocus::SignIn | StartFocus::Options => true,
        });
        check!(walk.len() == there.clone().count());
        check!(there.clone().all(|focus| walk.contains(&focus)));
    }

    let (mut start, _probe) = screen(Keymap::Linux).await;
    start.apply(Input::Click(Target::Options));
    press(&mut start, KeyClass::Left);
    check!(!start.shows_fields() && start.focus() == StartFocus::Options);
    // To open them, and to each. A text is left from its end.
    let mut by_right = Vec::new();
    for class in [
        KeyClass::Right,
        KeyClass::Right,
        KeyClass::Right,
        KeyClass::Right,
    ] {
        press(&mut start, class);
        by_right.push(start.focus());
    }
    check!(by_right == [StartFocus::Options, ENDPOINT, REGION, BUCKET_IN]);
    press(&mut start, KeyClass::BackTab);
    press(&mut start, KeyClass::Home);
    press(&mut start, KeyClass::Left);
    check!(start.focus() == ENDPOINT);
    press(&mut start, KeyClass::Left);
    check!(start.focus() == StartFocus::Options);
    // What is hidden takes nothing.
    press(&mut start, KeyClass::Left);
    let before = seen(&start);
    for input in [
        Input::Click(Target::Field(Field::Region)),
        Input::Click(Target::Turn(Field::BucketIn, Turn::Next)),
        Input::Text(StartBox::Region, TextAct::Undo),
    ] {
        start.apply(input);
        check!(seen(&start) == before);
    }
}

/// Every field starts with what the flags say, and its words are what is opened
/// with.
#[tokio::test(start_paused = true)]
async fn the_fields_say_what_is_opened_with() {
    let (mut start, mut probe) = with_flags(&[
        "--region=eu-west-2",
        "--force-path-style",
        "--delimiter=|",
        "--no-cross-delim",
    ])
    .await;
    enter("b", &mut start);
    let flags = Settings {
        endpoint: Endpoint::AsSet,
        path_style: true,
        region: "eu-west-2".to_owned(),
        delimiter: '|',
        cross_delim: false,
    };
    check!(probe.attempted().unwrap().wanted.settings == flags);

    let (mut start, mut probe) = screen(Keymap::Linux).await;
    enter("b", &mut start);
    let plain = probe.attempted().unwrap().wanted.settings;
    check!(plain == Fields::of(&opts(&[])).said().0);
    press(&mut start, KeyClass::Esc);
    let words = |start: &Start| status::field_words(start, Field::BucketIn);
    // By itself it follows the endpoint, whatever is typed later.
    check!(words(&start) == "auto (host name)");
    fill(&mut start, StartBox::Endpoint, " http://minio:9000 ");
    fill(&mut start, StartBox::Region, " garage ");
    check!(words(&start) == "auto (path)");
    let opened = |start: &mut Start, probe: &mut StartProbe| {
        press(start, KeyClass::Enter);
        let settings = probe.attempted().unwrap().wanted.settings;
        press(start, KeyClass::Esc);
        settings
    };
    let typed = opened(&mut start, &mut probe);
    check!(typed.path_style && typed.region == "garage");
    let Endpoint::Typed(url) = &typed.endpoint else {
        panic!("{typed:?}");
    };
    check!(url.whole() == "http://minio:9000/");
    fill(&mut start, StartBox::Region, " ");
    fill(&mut start, StartBox::Endpoint, "aws");
    let aws = opened(&mut start, &mut probe);
    check!(aws.endpoint == Endpoint::Aws && !aws.path_style && aws.region == "us-east-1");
    for (turn, said, path_style) in [
        (Turn::Next, "path", true),
        (Turn::Next, "host name", false),
        (Turn::Next, "auto (host name)", false),
        (Turn::Previous, "host name", false),
    ] {
        start.apply(Input::Click(Target::Turn(Field::BucketIn, turn)));
        check!(words(&start) == said && start.focus() == BUCKET_IN);
        check!(opened(&mut start, &mut probe).path_style == path_style);
        check!(start.focus() == BUCKET_IN);
    }
    let all = status::field_choices(Field::BucketIn);
    check!(all.contains(&words(&start)));

    // A delimiter of two characters sends nothing either.
    for (text, delimiter) in [("|", '|'), (" ", ' '), ("", '/'), ("ø", 'ø')] {
        fill(&mut start, StartBox::Delimiter, text);
        check!(opened(&mut start, &mut probe).delimiter == delimiter);
    }
    fill(&mut start, StartBox::Delimiter, "||");
    press(&mut start, KeyClass::Enter);
    check!(probe.attempted().is_none() && start.focus() == StartFocus::Box);
    check!(says(&start)[0] == "The delimiter is one character");
    start.apply(Input::Click(Target::Options));
    let (line, changed) = status::options_words(&start, &Chars(1), 78);
    check!(changed && line.contains("delimiter “||”"), "{line}");
    fill(&mut start, StartBox::Delimiter, "/");
    let cross = |start: &Start| status::field_words(start, Field::CrossDelim);
    for (said, cross_delim) in [("don't match it", false), ("match it", true)] {
        start.apply(Input::Click(Target::Turn(Field::CrossDelim, Turn::Next)));
        check!(cross(&start) == said && start.focus() == CROSS_DELIM);
        check!(opened(&mut start, &mut probe).cross_delim == cross_delim);
        check!(status::field_choices(Field::CrossDelim).contains(&said));
    }

    // One that is no address sends nothing, and says so where it is.
    for text in ["minio:9000", "http://me:hunter2@minio", "http://minio/?a=b"] {
        fill(&mut start, StartBox::Endpoint, text);
        press(&mut start, KeyClass::Enter);
        check!(probe.attempted().is_none() && start.focus() == StartFocus::Box);
        let said = says(&start).join("\n");
        check!(said.starts_with("The endpoint can't be used\nType one like"));
        check!(!said.contains("hunter2"));
        // Toggling the line changes nothing that was asked.
        start.apply(Input::Click(Target::Options));
        check!(!says(&start).is_empty());
        let (words, _) = status::options_words(&start, &Chars(1), 78);
        check!(
            !words.contains("hunter2") && !words.contains("a=b"),
            "{words}"
        );
        fill(&mut start, StartBox::Endpoint, "");
        check!(says(&start).is_empty());
    }
}

/// A key that brings the keys to the delimiter selects it, so that the character
/// typed takes its place, and an arrow first drops that. A press in it doesn't.
#[tokio::test(start_paused = true)]
async fn a_key_to_the_delimiter_selects_it() {
    for keymap in [
        Keymap::Terminal,
        Keymap::Mac,
        Keymap::Windows,
        Keymap::Linux,
    ] {
        let (mut start, mut probe) = screen(keymap).await;
        start.apply(Input::Click(Target::Options));
        let selected = |start: &Start| start.text_of(StartBox::Delimiter).selected_text();
        for (from, key) in [
            (Field::BucketIn, KeyClass::Tab),
            (Field::CrossDelim, KeyClass::BackTab),
        ] {
            start.apply(Input::Click(Target::Field(from)));
            press(&mut start, key);
            check!(selected(&start).as_deref() == Some("/"), "{keymap:?}");
            press(&mut start, KeyClass::Right);
            check!(selected(&start).is_none() && start.focus() == DELIMITER);
            press(&mut start, KeyClass::Right);
            check!(start.focus() == CROSS_DELIM);
        }
        press(&mut start, KeyClass::BackTab);
        press(&mut start, KeyClass::Char);
        let typed = start.text_of(StartBox::Delimiter).value().to_owned();
        check!(typed.chars().count() == 1 && typed != "/", "{keymap:?}");
        start.apply(Input::Click(Target::Box));
        start.apply(Input::Click(Target::Field(Field::Delimiter)));
        check!(selected(&start).is_none());
        press(&mut start, KeyClass::Tab);
        press(&mut start, KeyClass::BackTab);
        start.apply(Input::Click(Target::Box));
        check!(selected(&start).is_none(), "{keymap:?}");

        // So does the one that follows a refusal.
        fill(&mut start, StartBox::Delimiter, "ab");
        start.apply(Input::Click(Target::Box));
        enter("b", &mut start);
        check!(probe.attempted().is_none());
        press(&mut start, KeyClass::Tab);
        check!(selected(&start).as_deref() == Some("ab"), "{keymap:?}");
    }
}

/// Each argument of the apps' is in ARCHITECTURE.md § The options with its
/// control or why it has none, and each that is there is one. An argument and
/// its opposite are one option.
#[test]
fn every_option_has_a_control_or_a_reason() {
    use clap::CommandFactory as _;
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../ARCHITECTURE.md");
    let text = std::fs::read_to_string(path).unwrap();
    let (_, table) = text.split_once("| Option or variable |").unwrap();
    let rows = table.lines().skip(2);
    let (mut listed, mut controls) = (Vec::new(), Vec::new());
    for row in rows.take_while(|line| line.starts_with('|')) {
        let cells: Vec<&str> = row.split('|').map(str::trim).collect();
        let [_, names, control, why, _] = cells[..] else {
            panic!("{row}");
        };
        check!(!control.is_empty() && !why.is_empty(), "{names}");
        controls.push(control);
        listed.extend(names.split('`').skip(1).step_by(2));
    }
    for field in Field::ALL {
        let label = status::field_label(field);
        check!(controls.contains(&label), "{label}");
    }
    let option = |flag: &str| flag.replacen("--no-", "--", 1);
    let mut known = Vec::new();
    for argument in GuiOpts::command().get_arguments() {
        let long = argument.get_long().map(|long| option(&format!("--{long}")));
        let short = argument.get_short().map(|short| format!("-{short}"));
        let names: Vec<String> = match argument.get_env() {
            // It is there for the variable alone.
            Some(name) => vec![name.to_str().unwrap().to_owned()],
            None => long.into_iter().chain(short).collect(),
        };
        // The box, and what `s3glob gui` alone says.
        let is_none = argument.get_id() == "pattern"
            || argument.get_long() == Some(crate::options::STARTED_BY_S3GLOB);
        let is_listed = listed.iter().any(|flag| names.contains(&option(flag)));
        check!(is_listed != is_none, "{names:?}");
        known.extend(names);
    }
    for flag in listed.into_iter().filter(|name| name.starts_with('-')) {
        check!(known.contains(&option(flag)), "{flag}");
    }
}

/// The bucket that the box opens, with what the fields say.
async fn opened(start: &mut Start, probe: &mut StartProbe) -> Driver<Bucket> {
    enter("bkt", start);
    probe.attempted().unwrap().answer(opts(&[]));
    let answered = answer(start).await;
    let Flow::Open(opened) = start.apply(answered) else {
        panic!("it opens");
    };
    let clock = std::sync::Arc::new(crate::session::WallClock);
    let config = opened.connected.into_config(clock, Keymap::Linux);
    Driver::new(config, Viewport::default())
}

/// Each setting that isn't plain is said, alone and with the others, and what
/// has no room is counted: closed, and after the name of a bucket that was opened
/// so.
#[tokio::test(start_paused = true)]
async fn a_changed_setting_shows() {
    let line = |start: &Start, width| status::options_words(start, &Chars(1), width);
    let (mut start, _probe) = screen(Keymap::Linux).await;
    check!(line(&start, 78) == ("endpoint, region, delimiter".to_owned(), false));
    start.apply(Input::Click(Target::Options));
    check!(line(&start, 78) == (String::new(), false));
    for (flags, endpoint, region, says) in [
        (&["--region=garage"][..], "", "garage", "region garage"),
        (&["--force-path-style"], "", "", "bucket in the path"),
        (&["--delimiter=|"], "", "", "delimiter “|”"),
        (
            &["--no-cross-delim"],
            "",
            "",
            "? and [!a] don't match the delimiter",
        ),
        (&[], "aws", "", "endpoint AWS"),
        (
            &[],
            "http://me:hunter2@minio:9000/hunter2?hunter2",
            "",
            "endpoint http://minio:9000",
        ),
        (
            &[],
            "http://minio:9000/hunter2",
            "",
            "endpoint http://minio:9000",
        ),
        (&[], "me:hunter2@minio", "", "endpoint (no address)"),
        (
            &["--delimiter=|", "--no-cross-delim"],
            "http://minio:9000",
            "garage",
            "endpoint http://minio:9000 · region garage · delimiter “|” · and 1 more",
        ),
    ] {
        let (mut start, mut probe) = with_flags(flags).await;
        fill(&mut start, StartBox::Endpoint, endpoint);
        fill(&mut start, StartBox::Region, region);
        start.apply(Input::Click(Target::Options));
        check!(line(&start, 78) == (says.to_owned(), true), "{flags:?}");
        if start.fields().read().is_err() {
            continue;
        }
        let driver = opened(&mut start, &mut probe).await;
        let after = says.replacen("endpoint ", "at ", 1);
        let words = status::bucket_words(driver.app(), &Chars(1), 78);
        check!(words == format!("s3://bkt · {after}"), "{flags:?}");
    }
    let (mut start, mut probe) = screen(Keymap::Linux).await;
    let driver = opened(&mut start, &mut probe).await;
    check!(status::bucket_words(driver.app(), &Chars(1), 78) == "s3://bkt");
    // The bucket in the host name is what isn't plain at a typed endpoint.
    let (mut start, _probe) = screen(Keymap::Linux).await;
    let long = "https://s3.us-east-1.amazonaws.com.a-long-name-in-between.evil.example";
    fill(&mut start, StartBox::Endpoint, long);
    start.apply(Input::Click(Target::Turn(Field::BucketIn, Turn::Previous)));
    start.apply(Input::Click(Target::Options));
    let (words, _) = line(&start, 60);
    check!(words == "endpoint https://s3.u…evil.example · bucket in the host name");
    for width in 0..120 {
        check!(
            line(&start, width).0.chars().count() <= width.max(1),
            "{width}"
        );
    }
    // Neither a long name nor a long endpoint hides the other in an open bucket.
    let settings = start.fields().read().unwrap();
    let name = format!("company{}logs", "-".repeat(52));
    let app = App::new(name, None, settings, Keymap::Linux);
    let words = status::bucket_words(&app, &Chars(1), 76);
    check!(words == "s3://company-----…-------------logs · at https://s3…vil.example · and 1 more");
    for width in 10..160 {
        let words = status::bucket_words(&app, &Chars(1), width);
        check!(words.chars().count() <= width, "{width}: {words}");
    }
}

/// A search of `bkt` at `endpoint`, with these fields at the line's end.
fn line_of(endpoint: Option<&str>, more: &str) -> String {
    let endpoint = endpoint.map(|url| format!(r#""endpoint":"{url}","#));
    let endpoint = endpoint.unwrap_or_default();
    format!(
        r#"{{"at":"2026-12-24T16:02:12Z","bucket":"bkt",{endpoint}"glob":"a/*","matches":1,"end":"complete"{more}}}"#
    )
}

/// The settings that a click on the row at `index` opens its search with, which
/// the fields then show. The attempt is stopped.
async fn picked(start: &mut Start, probe: &mut StartProbe, index: usize) -> Settings {
    let row = start.row_ref(index).unwrap();
    start.apply(Input::Click(Target::Row(row)));
    let settings = probe.attempted().unwrap().wanted.settings;
    check!(Some(&settings) == start.fields().read().ok().as_ref());
    press(start, KeyClass::Esc);
    settings
}

/// A row is run with what its line says. What that doesn't say of how to reach a
/// store is as the person last set it, and of what a glob matches as the app
/// began, whatever another row had put there.
#[tokio::test(start_paused = true)]
async fn a_row_brings_back_its_settings() {
    let of = |glob: &str, more: &str| line_of(None, more).replace("a/*", glob);
    let log = [
        of("none", ""),
        of("some", r#","region":"some","cross_delim":false"#),
        of(
            "plain",
            r#","region":"us-east-1","path_style":false,"delimiter":"/","cross_delim":true"#,
        ),
        of(
            "all",
            r#","region":"garage","path_style":true,"delimiter":";","cross_delim":false"#,
        ),
    ];
    // The newest is the last, and the list's first.
    let (all, plain, some, none) = (0, 1, 2, 3);
    let settings = |region: &str, path_style, delimiter, cross_delim| Settings {
        endpoint: Endpoint::AsSet,
        path_style,
        region: region.to_owned(),
        delimiter,
        cross_delim,
    };
    let says_all = settings("garage", true, ';', false);
    let flags = ["--region=flag", "--force-path-style", "--delimiter=:"];
    for (flags, begins) in [
        (&[][..], settings("us-east-1", false, '/', true)),
        (&flags, settings("flag", true, ':', true)),
    ] {
        let (mut start, mut probe) =
            crate::app::testing::start_with_flags(flags, true, Keymap::Linux, VIEWPORT);
        probe.read(&mut start, &log.join("\n"), &[]).await;
        let (start, probe) = (&mut start, &mut probe);
        check!(picked(start, probe, all).await == says_all);
        check!(picked(start, probe, none).await == begins, "{flags:?}");
        // It takes no bucket out of the path that the person put it in.
        let of_plain = Settings {
            path_style: begins.path_style,
            ..Settings::plain()
        };
        check!(picked(start, probe, plain).await == of_plain, "{flags:?}");

        // For another bucket.
        fill(start, StartBox::Region, "mine");
        fill(start, StartBox::Delimiter, "|");
        start.apply(Input::Click(Target::Turn(Field::CrossDelim, Turn::Next)));
        while status::field_words(start, Field::BucketIn) != "host name" {
            start.apply(Input::Click(Target::Turn(Field::BucketIn, Turn::Next)));
        }
        let mine = Settings {
            region: "mine".to_owned(),
            path_style: false,
            ..begins
        };
        check!(picked(start, probe, none).await == mine, "{flags:?}");
        check!(picked(start, probe, all).await == says_all);
        let of_some = Settings {
            region: "some".to_owned(),
            cross_delim: false,
            ..mine.clone()
        };
        check!(picked(start, probe, some).await == of_some, "{flags:?}");
        check!(picked(start, probe, none).await == mine, "{flags:?}");
        // A slip in what a row brought, corrected, doesn't make it theirs.
        check!(picked(start, probe, some).await == of_some);
        fill(start, StartBox::Region, "somex");
        fill(start, StartBox::Region, "some");
        check!(picked(start, probe, none).await == mine, "{flags:?}");
        // What a row brought is undone as what was typed is.
        check!(picked(start, probe, all).await == says_all);
        start.apply(Input::Text(StartBox::Region, TextAct::Undo));
        check!(start.text_of(StartBox::Region).value() == "mine");
    }
}

/// A row says where the bucket goes only if that isn't so by itself, at the
/// endpoint that the pick leaves and then at the one that is agreed to, and only
/// until the person has said it.
#[tokio::test(start_paused = true)]
async fn an_ordinary_row_leaves_the_bucket_automatic() {
    const MINIO: &str = "http://minio:9000";
    let bucket_in = |start: &Start| status::field_words(start, Field::BucketIn);
    let row_with = async |endpoint, path_style: bool, typed: &str| {
        let log = line_of(endpoint, &format!(r#","path_style":{path_style}"#));
        let (mut start, mut probe) =
            crate::app::testing::start(true, false, Keymap::Linux, VIEWPORT);
        probe.read(&mut start, &log, &[]).await;
        fill(&mut start, StartBox::Endpoint, typed);
        picked(&mut start, &mut probe, 0).await;
        (start, probe)
    };
    let (mut start, _probe) = row_with(None, false, "").await;
    check!(bucket_in(&start) == "auto (host name)");
    fill(&mut start, StartBox::Endpoint, MINIO);
    check!(bucket_in(&start) == "auto (path)");

    for (path_style, own, as_set, agreed) in [
        (true, "auto (path)", "path", "auto (path)"),
        (false, "auto (path)", "auto (host name)", "auto (path)"),
    ] {
        let (start, _probe) = row_with(Some(MINIO), path_style, MINIO).await;
        check!(bucket_in(&start) == own);
        for (said, then) in [(false, agreed), (true, "host name")] {
            // The profile's or the environment's, or the row is refused.
            let (mut start, mut probe) = row_with(Some(MINIO), path_style, "").await;
            check!(bucket_in(&start) == as_set);
            while said && bucket_in(&start) != "host name" {
                start.apply(Input::Click(Target::Turn(Field::BucketIn, Turn::Next)));
            }
            start.apply(Input::Click(Target::Box));
            press(&mut start, KeyClass::Enter);
            refuse(&mut start, &mut probe, other_endpoint()).await;
            press(&mut start, KeyClass::Tab);
            check!(start.focus() == ENDPOINT);
            check!(bucket_in(&start) == then, "{path_style} {said}");
        }
    }
}

/// The endpoint that a pick leaves in the field, and whether what is opened then
/// is compared with where the row was.
#[tokio::test(start_paused = true)]
async fn a_pick_keeps_only_the_persons_own_endpoint() {
    /// The row at `http://minio:9000`, which has the usual sign-in, and one of
    /// AWS's.
    const AT_MINIO: usize = 4;
    const AT_AWS: usize = 2;
    let pick = |start: &mut Start, probe: &mut StartProbe, index| {
        let row = start.row_ref(index).unwrap();
        start.apply(Input::Click(Target::Row(row)));
        probe.attempted().unwrap()
    };
    let field = |start: &Start| start.text_of(StartBox::Endpoint).value().to_owned();
    let at = |attempt: &Attempted| {
        let place = attempt.wanted.was_at.as_ref();
        place.map(|place| place.endpoint().map(str::to_owned))
    };
    let minio = || Some(Some("http://minio:9000".to_owned()));
    for (typed, index, left) in [
        ("http://minio:9000/store", AT_MINIO, true),
        ("http://minio:9001", AT_MINIO, false),
        ("minio:9000", AT_MINIO, false),
        ("AWS", AT_MINIO, false),
        ("AWS", AT_AWS, true),
        ("http://minio:9000", AT_AWS, false),
        ("minio:9000", AT_AWS, false),
    ] {
        let (mut start, mut probe) = screen(Keymap::Linux).await;
        fill(&mut start, StartBox::Endpoint, typed);
        let attempt = pick(&mut start, &mut probe, index);
        check!(at(&attempt).is_some(), "{typed} {index}");
        check!(
            field(&start) == if left { typed } else { "" },
            "{typed} {index}"
        );
        press(&mut start, KeyClass::Esc);
        if !left {
            // An undo doesn't bring it back.
            start.apply(Input::Text(StartBox::Endpoint, TextAct::Undo));
            check!(field(&start).is_empty(), "{typed} {index}");
        }
    }

    // The same text is still the row's, however it came about, until the person
    // says another store.
    let (mut start, mut probe) = screen(Keymap::Linux).await;
    check!(at(&pick(&mut start, &mut probe, AT_MINIO)) == minio());
    press(&mut start, KeyClass::Esc);
    press(&mut start, KeyClass::Esc);
    start.apply(Input::Click(Target::Box));
    press(&mut start, KeyClass::Home);
    enter("x", &mut start);
    check!(at(&probe.attempted().unwrap()) == None);
    press(&mut start, KeyClass::Esc);
    press(&mut start, KeyClass::Backspace);
    press(&mut start, KeyClass::Enter);
    check!(at(&probe.attempted().unwrap()) == minio());
    press(&mut start, KeyClass::Esc);
    fill(&mut start, StartBox::Endpoint, "AWS");
    press(&mut start, KeyClass::Enter);
    check!(at(&probe.attempted().unwrap()) == None);
}
