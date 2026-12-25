//! What the start screen's options ask for, over the real SDK: which endpoint is
//! used and how, and that a store which only the log named hears nothing before
//! the person has agreed to it.

use assert2::check;
use aws_sdk_s3::presigning::PresigningConfig;

use super::super::prepared::{At, is_in_path};
use super::super::resolve::Flags;
use super::*;
use crate::app::driver::{self, DOUBLE_CLICK, Driver, Held, Phase, Selected, Viewport};
use crate::app::input::KeyClass;
use crate::app::key::{Key, KeyCode, Modifiers};
use crate::app::line_edit::TextAct;
use crate::app::start::{
    Field, Flow, Input, Opened, Start, StartBox, StartConfig, StartViewport, Target, Turn,
};
use crate::app::status;
use crate::app::testing::Chars;
use crate::settings::PLAIN_REGION;

/// The endpoints of [`uris_of_a_child`], one a line.
const ENDPOINTS: &str = "TEST_ENDPOINTS";

/// Where a client that is given each of the endpoints would send a request,
/// which nothing does.
#[tokio::test]
async fn uris_of_a_child() {
    let Ok(endpoints) = std::env::var(ENDPOINTS) else {
        return;
    };
    let loaded = load(&RegionSaid::AsFound, None, &Access::Usual)
        .await
        .unwrap();
    let soon = PresigningConfig::expires_in(Duration::from_secs(60)).unwrap();
    let mut said = Vec::new();
    for word in endpoints.lines() {
        let used = match endpoint(word) {
            Endpoint::Typed(url) => Endpoint::Typed(url.usable().unwrap()),
            other @ (Endpoint::AsSet | Endpoint::Aws) => other,
        };
        for path_style in [false, true] {
            let (client, label) = loaded.client(&used, path_style);
            let request = client.get_object().bucket("bkt").key("k");
            let request = request.presigned(soon.clone()).await.unwrap();
            let uri = request.uri().split('?').next().unwrap();
            said.push(format!("{uri} {}", label.unwrap_or_default()));
        }
    }
    std::fs::write(std::env::var_os("TEST_SAID").unwrap(), said.join("\n")).unwrap();
}

/// Over both variables and the profile's.
#[tokio::test]
async fn a_typed_endpoint_wins() {
    const SET: &str = "http://set.example:1";
    let of_profile = format!("[default]\nendpoint_url = {SET}\n");
    let of_s3 = format!("[default]\nservices = s\n[services s]\ns3 =\n  endpoint_url = {SET}\n");
    let typed = "http://typed.example:2/store";
    for (config, env, set) in [
        ("", vec![("AWS_ENDPOINT_URL_S3", SET)], true),
        ("", vec![("AWS_ENDPOINT_URL", SET)], true),
        (&of_profile, vec![], true),
        (&of_s3, vec![], true),
        ("", vec![], false),
    ] {
        let env: Vec<_> = KEYS.into_iter().chain(env).collect();
        let home = Home::new(config, &env);
        let asks = [["-", "AWS", typed].join("\n")];
        let asks = asks.each_ref().map(String::as_str);
        let said = home
            .child("options::uris_of_a_child", &[ENDPOINTS], &asks)
            .await;
        let said: Vec<&str> = said.lines().map(str::trim_end).collect();
        let aws = [
            "https://bkt.s3.us-east-1.amazonaws.com/k",
            "https://s3.us-east-1.amazonaws.com/bkt/k",
        ];
        let as_set = [
            format!("http://bkt.set.example:1/k {SET}"),
            format!("http://set.example:1/bkt/k {SET}"),
        ];
        let case = format!("{config:?} {env:?}");
        check!(
            said[..2] == if set { as_set } else { aws.map(str::to_owned) },
            "{case}"
        );
        check!(said[2..4] == aws, "{case}");
        check!(
            said[4] == format!("http://bkt.typed.example:2/store/k {typed}/"),
            "{case}"
        );
        check!(
            said[5] == format!("http://typed.example:2/store/bkt/k {typed}/"),
            "{case}"
        );
    }
}

/// With a dot it would be part of the host's name that AWS doesn't choose.
#[tokio::test]
async fn a_region_is_one_label() {
    let store = Store::new(opens).await;
    let url = store.url();
    let home = Home::new("", &KEYS);
    for region in ["a.b", "us east", "evil.example/", "-a", "é"] {
        for (arg, endpoint, bucket_in) in [
            ("b", "-", "host"),
            ("b", "-", "path"),
            ("b", url.as_str(), "path"),
            ("b", &url, "host"),
            (THE_BUCKETS, "-", "host"),
            (THE_BUCKETS, &url, "path"),
        ] {
            let case = Case {
                endpoint,
                region,
                bucket_in,
                ..Case::of(arg)
            };
            let said = store.while_it(home.attempt(&case, "0")).await;
            check!(
                said.starts_with("BadRegion {"),
                "{region} {endpoint}: {said}"
            );
            check!(
                said.contains(&format!("“{region}” is not a region")),
                "{said}"
            );
        }
    }
    check!(store.heard().is_empty());
    let case = Case {
        endpoint: &url,
        region: "garage",
        bucket_in: "path",
        ..Case::of("b")
    };
    let said = store.while_it(home.attempt(&case, "0")).await;
    check!(said == "opened");
    check!(store.heard()[0].contains("/garage/s3/aws4_request"));
}

/// What a typed endpoint is refused for, and when the bucket's place in the host
/// name may be why nothing answers.
#[tokio::test]
async fn a_typed_endpoint_is_refused_for_what_is_wrong_with_it() {
    let home = Home::new("", &KEYS);
    for (endpoint, bucket_in, reason, says) in [
        ("http://a b", "path", "BadEndpoint(Typed)", "Type one like"),
        (
            "http://127.0.0.1:1",
            "host",
            "Unreachable {",
            "Connection refused",
        ),
        (
            "http://localhost:1",
            "path",
            "Unreachable {",
            "Connection refused",
        ),
        (
            "http://store.invalid:1",
            "host",
            "Unreachable {",
            "Does the bucket go in the path? See Options (Tab)",
        ),
    ] {
        let case = Case {
            endpoint,
            bucket_in,
            ..Case::of("bkt")
        };
        let said = home.attempt(&case, "0").await;
        check!(said.starts_with(reason), "{said}");
        check!(said.contains(says), "{said}");
        let asks = endpoint.contains("invalid");
        check!(said.contains("See Options (Tab)") == asks, "{said}");
    }
    // The environment's own is as the person has it.
    let fips = [("AWS_USE_FIPS_ENDPOINT", "true")];
    let home = Home::new("", &fips);
    let case = Case {
        endpoint: "http://localhost:1",
        ..Case::of("b")
    };
    let said = home.attempt(&case, "0").await;
    check!(said.starts_with("BadEndpoint(Fips)"), "{said}");
}

const STEPS: &str = "TEST_STEPS";
const FLAGS: &str = "TEST_FLAGS";

/// A whole start screen, over the log and the `~/.aws` of its home, that does
/// each step and waits for what it began. `profiles` puts the file `then` in place
/// of `~/.aws`'s. It says the last message, or the list's title without one, or
/// that a bucket opened and what the glob matched there.
#[tokio::test]
async fn screen_of_a_child() {
    let (Ok(steps), Ok(flags)) = (std::env::var(STEPS), std::env::var(FLAGS)) else {
        return;
    };
    let said = std::env::var_os("TEST_SAID").unwrap();
    let mut args = vec!["--max-retries=0"];
    args.extend(flags.split_whitespace());
    let opts = options(&args);
    let config = StartConfig {
        retrier: new_retrier(&opts).unwrap(),
        opts,
        log: Some(PathBuf::from(&said).with_file_name("log")),
        keymap: Keymap::Linux,
        first: None,
    };
    let mut start = Start::new(config, StartViewport::default());
    read(&mut start).await;
    let press = |start: &mut Start, class: KeyClass| {
        start.apply(Input::Key {
            key: class.example(),
            held: Held::No,
        })
    };
    let mut opened: Option<Box<Opened>> = None;
    for step in steps.split(", ") {
        let (act, of) = step.split_once(' ').unwrap_or((step, ""));
        match act {
            "click" => {
                let row = start.row_target(of.parse().unwrap()).unwrap();
                start.apply(Input::Click(row));
            }
            "edit" => {
                press(&mut start, KeyClass::Esc);
                press(&mut start, KeyClass::Down);
                for _ in 0..of.parse().unwrap() {
                    press(&mut start, KeyClass::Down);
                }
                press(&mut start, KeyClass::E);
            }
            "type" => {
                let at = start.box_with_keys().unwrap();
                let end = start.text_of(at).cursor();
                let act = TextAct::Replace {
                    range: end..end,
                    text: of.to_owned(),
                };
                start.apply(Input::Text(at, act));
            }
            "region" => drop(start.apply(Input::Click(Target::Field(Field::Region)))),
            "profiles" => {
                let config = std::env::var_os("HOME").map(PathBuf::from).unwrap();
                std::fs::copy(config.join("then"), config.join(".aws/config")).unwrap();
            }
            "endpoint" => drop(start.apply(Input::Click(Target::Field(Field::Endpoint)))),
            "clear" => {
                let act = TextAct::Replace {
                    range: 0..usize::MAX,
                    text: String::new(),
                };
                start.apply(Input::Text(start.box_with_keys().unwrap(), act));
            }
            // Until a click on the list may count.
            "wait" => tokio::time::sleep(DOUBLE_CLICK).await,
            "list" => drop(press(&mut start, KeyClass::CtrlL)),
            "enter" => drop(press(&mut start, KeyClass::Enter)),
            "tab" => drop(press(&mut start, KeyClass::Tab)),
            "home" => drop(press(&mut start, KeyClass::Home)),
            "backspace" => drop(press(&mut start, KeyClass::Backspace)),
            "sign-in" => {
                start.apply(Input::Click(Target::Change(Turn::Next)));
                start.apply(Input::Click(Target::Box));
            }
            "key" => {
                let key = Key::new(KeyCode::Char(of.parse().unwrap()), Modifiers::NONE);
                let held = Held::No;
                start.apply(Input::Key { key, held });
            }
            "bucket-in" => {
                start.apply(Input::Click(Target::Turn(Field::BucketIn, Turn::Next)));
            }
            "back" => {
                let Opened { connected, kept } = *opened.take().unwrap();
                let (_, text) = in_bucket(connected).await;
                start = Start::again(kept, text, StartViewport::default());
                read(&mut start).await;
            }
            "options" => drop(start.apply(Input::Click(Target::Options))),
            "undo" => drop(start.apply(Input::Text(StartBox::Endpoint, TextAct::Undo))),
            _ => unreachable!("{step}"),
        }
        while start.is_connecting() && opened.is_none() {
            let input = start.next_input().await;
            if let Flow::Open(open) = start.apply(input) {
                opened = Some(open);
            }
        }
    }
    // What the region's field says that an empty one means.
    let shown = PathBuf::from(&said).with_file_name("shown");
    std::fs::write(shown, status::field_empty(&start, Field::Region)).unwrap();
    let lines = status::start_message(&start, &Chars(1), 200);
    let lines: Vec<String> = lines.into_iter().map(|said| said.words).collect();
    let text = match opened {
        Some(opened) => format!("opened{}", in_bucket(opened.connected).await.0),
        None if lines.is_empty() => status::pane_title(&start, &Chars(1), 200),
        None => lines.join("\n"),
    };
    std::fs::write(said, text).unwrap();
}

/// Until the log and the profiles are read.
async fn read(start: &mut Start) {
    let mut to_read = 2;
    while to_read > 0 {
        let input = start.next_input().await;
        to_read -= usize::from(matches!(input, Input::Saved(_) | Input::Profiles(_)));
        start.apply(input);
    }
}

/// The results of the search that the bucket opens with, and the bucket's words.
/// Then the text that the person goes back with, once the bucket is closed.
async fn in_bucket(connected: Connected) -> (String, String) {
    let config = connected.into_config(Arc::new(WallClock), Keymap::Linux);
    let mut driver = Driver::new(config, Viewport::default());
    while matches!(driver.app().view().phase(), Phase::Running(_)) {
        let input = driver.next_input().await;
        driver.apply(input);
    }
    let view = driver.app().view();
    let rows = (0..view.results_len()).filter_map(|index| view.results_row(index));
    let rows: String = rows.map(|row| format!(" {}", row.key())).collect();
    let words = status::bucket_words(driver.app(), &Chars(1), 200);
    let said = format!("{rows}\n{words}");
    let back = driver.apply(driver::Input::Key {
        key: KeyClass::CtrlO.example(),
        held: Held::No,
        selected: Selected::Nothing,
    });
    let driver::Flow::Back(text) = back else {
        panic!("nothing is lost");
    };
    // It writes the log to its end.
    driver.close().await;
    (said, text)
}

impl Home {
    pub(super) async fn screen(&self, flags: &str, steps: &str) -> String {
        let asks = [steps, flags];
        self.child("options::screen_of_a_child", &[STEPS, FLAGS], &asks)
            .await
    }
}

/// A line of the log for a search of `glob` in a bucket that may not be listed.
pub(super) fn line_at(endpoint: &str, glob: &str, sign_in: &str) -> String {
    format!(
        r#"{{"at":"2026-12-24T16:02:12Z","bucket":"AccessDenied","endpoint":"{endpoint}","glob":"{glob}","matches":1,"end":"complete","sign_in":{sign_in},"region":"garage","path_style":true,"delimiter":"|","cross_delim":false}}"#
    )
}

const WORK: &str = "[profile work]\naws_access_key_id = WORKKEY\naws_secret_access_key = s\n";

/// The rows are at a store that only the log names, and the person's own is
/// another. Neither hears anything until the person has agreed, and then the
/// row's hears what is signed as the control says.
#[tokio::test]
async fn a_rows_endpoint_waits_for_the_person() {
    let (ours, theirs) = (
        Store::new(refuses_by_name).await,
        Store::new(refuses_by_name).await,
    );
    let (our_url, their_url) = (ours.url(), theirs.url());
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &our_url));
    let home = Home::new(WORK, &env);
    // The newest is the last, and the list's first.
    let log = [
        line_at("http://127.0.0.1:1", "third/*", r#""none""#),
        line_at(&their_url, "work/*", r#"{"profile":"work"}"#),
        line_at(&their_url, "public/*", r#""none""#),
    ];
    std::fs::write(home.path("log"), log.join("\n") + "\n").unwrap();
    let (none, env_key, work) = (None, Some("ENVKEY"), Some("WORKKEY"));
    for (steps, signed) in [
        ("click 0", vec![]),
        ("click 0, enter, enter", vec![]),
        ("click 0, click 0", vec![]),
        ("click 0, click 1, click 0", vec![]),
        ("edit 0, enter, enter", vec![]),
        ("edit 0, home, type x, backspace, enter", vec![]),
        ("click 0, tab", vec![]),
        ("click 0, tab, enter", vec![none]),
        // Offered, it is not yet agreed to.
        ("click 0, tab, click 1, enter", vec![]),
        ("click 0, tab, enter, click 0", vec![none, none]),
        ("click 0, tab, enter, click 1, enter", vec![none]),
        ("click 0, tab, enter, click 1, options, undo", vec![none]),
        ("click 0, tab, enter, click 1, tab, enter", vec![none, work]),
        ("click 0, tab, type /p, enter, click 1, enter", vec![none]),
        ("click 0, tab, enter, sign-in, enter", vec![none, env_key]),
        // A slip in what was offered, corrected, is no address of their own.
        ("click 0, tab, type 1, backspace, click 1", vec![]),
        ("click 0, tab, backspace, undo, click 1", vec![]),
        ("click 0, tab, clear, type THEIRS, click 1", vec![]),
        ("click 0, tab, clear, type THEIRS/p, click 1", vec![]),
        ("click 0, tab, type 1, click 2, click 1", vec![]),
        (
            "click 0, tab, click 2, tab, clear, type THEIRS, click 1",
            vec![],
        ),
        // To list the buckets there agrees as opening one does, and what is refused
        // before anything is sent agrees to nothing.
        ("click 1, tab, list", vec![work]),
        ("click 1, tab, list, click 1", vec![work, work]),
        ("click 1, tab, list, click 0", vec![work]),
        ("click 0, tab, list", vec![]),
        ("click 0, tab, list, click 0", vec![]),
        (
            "click 0, tab, enter, endpoint, type 1, backspace, click 1",
            vec![none],
        ),
        (
            "click 0, tab, enter, endpoint, type 1, backspace, click 1, tab, enter",
            vec![none, work],
        ),
    ] {
        let steps = &steps.replace("THEIRS", &their_url);
        let said = theirs.while_it(ours.while_it(home.screen("", steps))).await;
        check!(ours.heard().is_empty(), "{steps}: {said}");
        // Each attempt is a `HEAD` and a listing, and the buckets are one request.
        let heard = signed_with(&theirs);
        let heard: Vec<_> = heard.iter().step_by(2).map(Option::as_deref).collect();
        check!(heard == signed, "{steps}: {said}");
    }
}

/// The same once a bucket has been open there: what was agreed to still is, for
/// that sign-in and that host, and nothing else is.
#[tokio::test]
async fn an_agreement_outlives_the_way_back() {
    let (agreed, other) = (
        Store::new(refuses_by_name).await,
        Store::new(refuses_by_name).await,
    );
    let (url, other_url) = (agreed.url(), other.url());
    let home = Home::new(WORK, &KEYS);
    // The newest is the last, and the list's first.
    let log = [
        line_at(&other_url, "other/*", r#""none""#),
        line_at(&url, "work/*", r#"{"profile":"work"}"#),
        line_at(&url, "public/*", r#""none""#),
    ]
    .map(|line| line.replace("AccessDenied", "Listable"));
    std::fs::write(home.path("log"), log.join("\n") + "\n").unwrap();
    let run = async |steps: &str| {
        let said = agreed
            .while_it(other.while_it(home.screen("", steps)))
            .await;
        (said, signed_with(&agreed), signed_with(&other))
    };
    const OPENED: &str = "click 0, tab, enter, back";
    let (_, before, _) = run(OPENED).await;
    check!(before.len() > 2 && before.iter().all(Option::is_none));
    let (none, work) = (None, Some("WORKKEY"));
    for (steps, signed, opens) in [
        ("enter", Some(none), true),
        ("click 0", Some(none), true),
        ("enter, back, enter", Some(none), true),
        ("click 1", None, false),
        ("click 1, enter", None, false),
        ("click 1, click 0", None, false),
        ("enter, back, click 1", Some(none), false),
        ("options, undo, click 1", None, false),
        ("click 1, tab, enter", Some(work), true),
        ("click 2", None, false),
        ("click 2, enter", None, false),
        ("click 2, click 1", None, false),
    ] {
        let (said, heard, elsewhere) = run(&format!("{OPENED}, {steps}")).await;
        check!(elsewhere.is_empty(), "{steps}: {said}");
        check!(heard[..before.len()] == before, "{steps}");
        let after: Vec<_> = heard[before.len()..].iter().map(Option::as_deref).collect();
        check!(after.is_empty() == signed.is_none(), "{steps}: {said}");
        check!(
            after.iter().all(|key| Some(*key) == signed),
            "{steps}: {said}"
        );
        check!(said.starts_with("opened") == opens, "{steps}: {said}");
    }
}

/// Nor does a host whose name begins with a bucket that only the log named: the
/// store is one that the person has agreed to, and the last row there had its
/// bucket in the host's name.
#[tokio::test]
async fn a_rows_bucket_stays_out_of_the_host() {
    let store = Store::new(refuses_by_name).await;
    // With numbers for its host the SDK never puts a bucket before it.
    let url = store.url().replace("127.0.0.1", "localhost");
    let host = url.strip_prefix("http://").unwrap();
    let named = Home::new("", &KEYS);
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let set = Home::new("", &env);
    let row = |bucket: &str, path_style: bool| {
        let line = line_at(&url, "a/*", r#""usual""#);
        let line = line.replace("AccessDenied", bucket);
        line.replace(
            r#""path_style":true"#,
            &format!(r#""path_style":{path_style}"#),
        )
    };
    // The newest is the last, and the list's first.
    let log = [row("good", true), row("evil", false)].join("\n") + "\n";
    for home in [&named, &set] {
        std::fs::write(home.path("log"), &log).unwrap();
    }
    let path = "--force-path-style";
    for (home, flags, steps, buckets) in [
        (
            &named,
            "",
            "options, endpoint, type STORE, click 0",
            &["evil"][..],
        ),
        (
            &named,
            "",
            "click 1, tab, enter, click 0",
            &["good", "evil"],
        ),
        (&named, "", "click 0, tab, enter", &["evil"]),
        (&named, "", "click 0, tab, enter, enter", &["evil", "evil"]),
        (
            &named,
            "",
            "click 0, options, endpoint, type STORE, enter",
            &["evil"],
        ),
        (
            &named,
            "",
            "options, endpoint, type STORE, clear, undo, click 0, click 1, click 0",
            &["evil", "good", "evil"],
        ),
        // The path is the person's own, and their endpoint is in the environment.
        (&set, path, "click 0", &["evil"]),
        (
            &set,
            path,
            "options, endpoint, type STORE, click 1, endpoint, clear, enter",
            &["good", "good"],
        ),
    ] {
        let steps = &steps.replace("STORE", &url);
        let said = store.while_it(home.screen(flags, steps)).await;
        // Each attempt is a `HEAD` and a listing.
        let heard = store.heard();
        let heard: Vec<_> = heard
            .iter()
            .step_by(2)
            .map(|head| {
                let at = head.lines().find_map(|line| line.strip_prefix("host: "));
                (at.unwrap(), bucket_in(head))
            })
            .collect();
        let asked: Vec<_> = buckets.iter().map(|bucket| (host, *bucket)).collect();
        check!(heard == asked, "{steps}: {said}");
    }
}

/// The SDK takes no notice of the path style for the names of some of AWS's own
/// kinds of buckets, whoever's the endpoint is. They are refused before anything
/// is sent, and before a helper runs.
#[tokio::test]
async fn a_name_that_leaves_the_path_is_never_asked_for() {
    let store = Store::new(refuses_by_name).await;
    let url = store.url().replace("127.0.0.1", "localhost");
    let home = Home::new("", &KEYS);
    for bucket in ["evil--x-s3", "evil--use1-az4--x-s3"] {
        for path_style in [true, false] {
            let line = line_at(&url, "a/*", r#""usual""#);
            let line = line.replace("AccessDenied", bucket).replace(
                r#""path_style":true"#,
                &format!(r#""path_style":{path_style}"#),
            );
            std::fs::write(home.path("log"), line + "\n").unwrap();
            for steps in [
                "options, endpoint, type STORE, click 0",
                "click 0, tab, enter",
                "click 0, tab, enter, enter",
            ] {
                let steps = &steps.replace("STORE", &url);
                let said = store.while_it(home.screen("", steps)).await;
                let case = format!("{bucket} {path_style} {steps}");
                check!(store.heard().is_empty(), "{case}: {said}");
                // AWS, which is asked first when the endpoint isn't typed, has
                // no directory bucket without a zone.
                let bad = bucket == "evil--x-s3" && steps.starts_with("click");
                let says = match bad {
                    true => "is not a bucket s3glob can open",
                    false => "can't go in the path at this endpoint",
                };
                let says = format!("“{bucket}” {says}");
                check!(said.starts_with(&says), "{case}: {said}");
            }
        }
    }
    // A helper runs only once the name has passed.
    let runs = home.path("runs");
    let config = format!(
        "[profile p]\ncredential_process = echo ran >> {}\n",
        std::path::Path::display(&runs)
    );
    for set in [false, true] {
        let env = [("AWS_ENDPOINT_URL", url.as_str())];
        let home = Home::new(&config, if set { &env } else { &[] });
        for (bucket, ran) in [("evil--x-s3", false), ("evil", true)] {
            let case = Case {
                access: "=p",
                endpoint: if set { "-" } else { &url },
                bucket_in: "path",
                ..Case::of(bucket)
            };
            let said = store.while_it(home.attempt(&case, "0")).await;
            check!(said.starts_with("NotInPath") != ran, "{set}: {said}");
            check!(runs.exists() == ran, "{set} {bucket}: {said}");
            check!(store.heard().is_empty(), "{set} {bucket}: {said}");
        }
        std::fs::remove_file(&runs).unwrap();
    }
}

/// Which names go where they may, by the address that the SDK gives for each.
#[test]
fn only_the_endpoints_own_host_gets_a_bucket_in_the_path() {
    let goes = |endpoint: Option<&str>, path_style, bucket: &str| {
        let at = At {
            endpoint,
            path_style,
            region: PLAIN_REGION,
            flags: Flags::NONE,
        };
        match at.takes(bucket) {
            Ok(_) => "goes".to_owned(),
            Err(refusal) => format!("{refusal:?}"),
        }
    };
    let on_ec2 = "test-accessp-e0b1d075431d83bebde8xz5w8ijx1qzlbp3i3ebeta0--op-s3";
    let on_outpost = "test-accessp-o0b1d075431d83bebde8xz5w8ijx1qzlbp3i3kuse10--op-s3";
    let to_beta = "test-accessp-o0b1d075431d83bebde8xz5w8ijx1qzlbp3i3ebeta0--op-s3";
    let directory = "evil--use1-az4--x-s3";
    let special = ["evil--x-s3", directory, on_ec2, on_outpost, to_beta];
    let store = "http://store:9000/";
    for bucket in special {
        let refused = format!("NotInPath {{ bucket: {bucket:?} }}");
        for endpoint in [store, "http://store:9000", "https://store/a/b/"] {
            check!(goes(Some(endpoint), true, bucket) == refused, "{endpoint}");
        }
        // The host's name is what was asked for.
        check!(goes(Some(store), false, bucket) == "goes");
    }
    // AWS's own are open there, whatever is said of the path.
    for bucket in [directory, on_outpost, "evil", "a.b"] {
        for path_style in [false, true] {
            check!(goes(None, path_style, bucket) == "goes", "{bucket}");
        }
    }
    for bucket in ["evil", "a.b", "Upper_Case", "with space", "é", "x-s3"] {
        for endpoint in [
            store,
            "http://store:9000",
            "https://store/a/b",
            "https://store/a%20b/",
            "HTTP://STORE:80",
            "http://127.0.0.1:9000",
            "http://[::1]:9000",
            "http://me:hunter2@store",
        ] {
            let said = goes(Some(endpoint), true, bucket);
            check!(said == "goes", "{endpoint} {bucket}");
        }
    }
    // Whatever else a later SDK gives: the scheme, the host and the port have to
    // be the endpoint's, and a bucket has to be in the path.
    for (url, ok) in [
        ("http://store:9000/a/evil", true),
        ("https://store:9000/a/evil", false),
        ("http://evil.store:9000/a/evil", false),
        ("http://store:9001/a/evil", false),
        ("http://store:9000/a/", false),
        ("http://store:9000/evil", false),
        ("http://store:9000/aevil", true),
    ] {
        check!(is_in_path(url, "http://store:9000/a") == ok, "{url}");
    }
}

/// `--no-sign-request` is a promise that no control and no row undoes.
#[tokio::test]
async fn nothing_on_the_screen_signs() {
    let store = Store::new(refuses_by_name).await;
    let typed = Store::new(refuses_by_name).await;
    let (url, typed_url) = (store.url(), typed.url());
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new(WORK, &env);
    // The newest is the last, and the list's first.
    let log = [
        line_at(&url, "work/*", r#"{"profile":"work"}"#),
        line_at(&url, "usual/*", r#""usual""#),
        line_at("http://127.0.0.1:1", "elsewhere/*", r#""usual""#),
    ];
    std::fs::write(home.path("log"), log.join("\n") + "\n").unwrap();
    // Each attempt is a `HEAD` and a listing. The typed endpoint has one, and the
    // set one has the other five.
    let steps = format!(
        "type b, enter, sign-in, enter, click 1, click 2, options, bucket-in, enter, list, \
         click 0, endpoint, clear, type {typed_url}, enter"
    );
    let said = typed
        .while_it(store.while_it(home.screen("--no-sign-request", &steps)))
        .await;
    check!(signed_with(&store) == vec![None; 10], "{said}");
    check!(signed_with(&typed) == vec![None; 2], "{said}");
}

/// A listing of the keys `a/x` and `a|x`, by the delimiter that it asks for.
pub(super) fn lists_two(request: &str) -> (u16, &'static str, String) {
    let file = |key: &str| {
        let time = "2026-01-01T00:00:00Z";
        format!(
            "<Contents><Key>{key}</Key><Size>1</Size><LastModified>{time}</LastModified></Contents>"
        )
    };
    let prefix = |key: &str| format!("<CommonPrefixes><Prefix>{key}</Prefix></CommonPrefixes>");
    let listed = if request.contains("delimiter=%2F") {
        prefix("a/") + &file("a|x")
    } else if request.contains("delimiter=%7C") {
        file("a/x") + &prefix("a|")
    } else {
        file("a/x") + &file("a|x")
    };
    let answer = format!("<ListBucketResult><KeyCount>2</KeyCount>{listed}</ListBucketResult>");
    (200, "", answer)
}

/// The one that was typed decides what a glob matches in the bucket, which says
/// so, and in an app that picks the search later.
#[tokio::test]
async fn a_typed_delimiter_decides_what_a_glob_matches() {
    let store = Store::new(lists_two).await;
    let url = store.url();
    let mut env = KEYS.to_vec();
    env.push(("AWS_ENDPOINT_URL", &url));
    let home = Home::new("", &env);
    for (steps, matched) in [
        // The environment's endpoint is said too.
        (
            "type bkt/a*x, enter",
            format!("opened a|x\ns3://bkt · at {url}"),
        ),
        (
            &format!("type bkt/a*x, options, tab, type {url}, tab, tab, tab, key |, enter"),
            format!("opened a/x\ns3://bkt · at {url} · delimiter “|”"),
        ),
        // The environment has the endpoint now.
        (
            "click 0",
            format!("opened a/x\ns3://bkt · at {url} · bucket in the path · delimiter “|”"),
        ),
    ] {
        let said = store.while_it(home.screen("", steps)).await;
        check!(said == matched, "{steps}");
    }
}
