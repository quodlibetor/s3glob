//! The lists of choices: that what is picked reaches the core, that they show
//! what the core has, and that nothing done in one is done anywhere else.

use s3glob::app::testing::other_endpoint;
use s3glob::connect::Profiles;

use super::*;

/// A search at the store that [`other_endpoint`] is of, by a version that kept no
/// sign-in.
const THERE: &str = r#"{"at":"2026-12-22T17:02:12Z","bucket":"scratch","endpoint":"http://minio.internal.example:9000","glob":"tmp/*","matches":3,"end":"complete"}"#;

impl Choosing {
    /// The list `id`: the choice that it shows, and its rows while it is open.
    fn list(&mut self, id: &str) -> (String, Option<Vec<String>>) {
        // Its rows are made once it knows its size, a frame later.
        self.cx.run_until_parked();
        self.cx.update(|window, _| window.refresh());
        let seen = Seen::of(&mut self.cx);
        let nodes = seen.0["nodes"].as_object().unwrap();
        let node = nodes.values().find(|node| id_of(node) == Some(id));
        let aria = &node.unwrap()["aria"];
        let shown = aria["value"].as_str().unwrap().to_owned();
        let is_open = aria["expanded"] == true;
        (shown, is_open.then(|| rows(&seen)))
    }

    pub(super) fn shown(&mut self, id: &str) -> String {
        self.list(id).0
    }

    pub(super) fn is_open(&mut self, id: &str) -> bool {
        self.list(id).1.is_some()
    }

    fn tell(&mut self, input: StartInput) {
        let screen = self.screen();
        self.cx.update(|gpui, cx| {
            screen.update(cx, |screen, cx| screen.send(input, gpui, cx));
        });
        self.cx.run_until_parked();
    }
}

/// Those of the list that is open.
fn rows(seen: &Seen) -> Vec<String> {
    let nodes = seen.0["nodes"].as_object().unwrap();
    let list = nodes.values().find(|it| id_of(it) == Some("list-state"));
    let rows = seen.children(list.unwrap());
    let rows = rows.filter(|row| row["aria"]["role"] == "ListItem");
    rows.map(|row| row["aria"]["label"].as_str().unwrap().to_owned())
        .collect()
}

/// By the keys and by the mouse.
#[tokio::test(start_paused = true)]
async fn what_is_picked_is_what_opens() {
    let mut window = choosing().await;
    window.strike("b tab enter");
    assert_eq!(
        window.list("sign-in").1.unwrap(),
        ["AWS default", PROFILES[0], "work", "no credentials"].map(|row| row.to_owned())
    );
    window.strike("down down enter");
    assert_eq!(window.list("sign-in"), ("work".to_owned(), None));
    window.click("options");
    for (id, keys) in [("bucket-in", "down enter"), ("cross-delim", "down enter")] {
        window.click(id);
        assert!(window.is_open(id), "{id}");
        window.strike(keys);
        assert!(!window.is_open(id), "{id}");
    }
    assert_eq!(
        window.settings()[2..],
        [
            "path".to_owned(),
            "/".to_owned(),
            "don't match it".to_owned()
        ]
    );
    // The keys stay where the pick was, and those that are the core's do there
    // what they do in a terminal.
    assert_eq!(Seen::of(&mut window.cx).focused(), "cross-delim");
    window.strike("left");
    assert_eq!(window.shown("cross-delim"), "match it");
    window.strike("left");
    assert!(window.attempted().is_none());
    window.click("open");
    let wanted = window.begun().wanted();
    for part in [
        r#"Profile("work")"#,
        "path_style: true",
        "cross_delim: false",
    ] {
        assert!(wanted.contains(part), "{part} in {wanted}");
    }
}

/// Tab goes through the lists as through the rest, both ways, from an open one
/// too, and one that is left is closed.
#[tokio::test(start_paused = true)]
async fn tab_goes_through_the_lists_in_the_cores_order() {
    let mut window = choosing().await;
    window.click("options");
    window.click("bucket");
    let order = [
        "sign-in",
        "options",
        "endpoint",
        "region",
        "bucket-in",
        "delimiter",
        "cross-delim",
        "open",
    ];
    for opens in [false, true] {
        let mut stops = |key: &str, order: &mut dyn Iterator<Item = &&str>| {
            for want in order {
                window.strike(key);
                assert_eq!(&Seen::of(&mut window.cx).focused(), want, "{opens}");
                for id in ["sign-in", "bucket-in", "cross-delim"] {
                    assert!(!window.is_open(id), "{id} at {want}");
                    if opens && *want == id {
                        window.strike("down");
                        assert!(window.is_open(id));
                    }
                }
            }
        };
        stops("tab", &mut order.iter());
        stops("shift-tab", &mut order.iter().rev().skip(1));
        window.strike("shift-tab");
    }
    assert_eq!(window.state(Start::focus), StartFocus::Box);
}

/// What the core changes is shown, and is no pick: the refusal's line stays, and
/// so do the keys and what the person chose.
#[tokio::test(start_paused = true)]
async fn the_lists_follow_the_core() {
    let mut window = choosing().await;
    window.strike("b enter");
    let attempt = window.begun();
    window.refused(attempt, 0).await;
    let foot = window.foot();
    let profiles = Profiles::for_test("default", &[("other", None), ("work", None)]);
    window.tell(StartInput::Profiles(profiles));
    assert_eq!((window.foot(), window.text()), (foot, "b".to_owned()));
    assert_eq!(window.state(Start::focus), StartFocus::Box);
    window.strike("tab enter");
    let (shown, rows) = window.list("sign-in");
    let want = ["AWS default", "other", "work", "no credentials"];
    assert_eq!(
        (shown.as_str(), rows.unwrap()),
        (want[0], want.map(str::to_owned).to_vec())
    );

    // A row brings its own, and one that says none has what was chosen.
    window.strike("escape");
    window.click("search-3");
    assert_eq!(window.shown("sign-in"), "work");
    window.strike("escape");
    window.click("search-0");
    assert_eq!(window.shown("sign-in"), "AWS default");
    window.strike("escape");
    // A typed endpoint changes what "auto" is.
    window.click("options");
    window.click("endpoint");
    window.strike("h t t p : / / m");
    assert_eq!(window.shown("bucket-in"), "auto (path)");

    let mut window = with(LINUX, None, true, pending()).await;
    window.strike("tab enter");
    let only = "no credentials".to_owned();
    assert_eq!(window.list("sign-in"), (only.clone(), Some(vec![only])));
}

/// Nothing that is typed in the search goes anywhere else, and Esc closes the
/// list and nothing more.
#[tokio::test(start_paused = true)]
async fn an_open_list_keeps_its_keys() {
    let mut window = choosing().await;
    window.strike("b tab space");
    window.strike("q o r");
    assert_eq!(
        window.list("sign-in").1.unwrap(),
        [""; 0],
        "nothing has “qor”"
    );
    window.strike("backspace backspace backspace w o r");
    assert_eq!(window.list("sign-in").1.unwrap(), ["work"]);
    window.strike("left right home end");
    assert_eq!(window.exits.all(), []);
    assert_eq!(window.text(), "b");
    window.strike("escape");
    assert_eq!(window.list("sign-in"), ("AWS default".to_owned(), None));
    assert_eq!(window.state(Start::focus), StartFocus::SignIn);
    // The search is gone with it.
    window.strike("enter");
    assert_eq!(window.list("sign-in").1.unwrap().len(), 4);
    window.strike("w o r enter");
    assert_eq!(window.list("sign-in"), ("work".to_owned(), None));
    assert_eq!(window.text(), "b");
    // One without a search has the keys, too.
    window.click("options");
    window.click("bucket-in");
    window.strike("x q");
    assert_eq!(
        (window.text(), window.exits.all()),
        ("b".to_owned(), vec![])
    );
    window.strike("escape");
    assert!(!window.is_open("bucket-in"));
    assert_eq!(
        window.state(Start::focus),
        StartFocus::Field(Setting::BucketIn)
    );
    window.strike("escape");
    assert_eq!(window.state(Start::focus), StartFocus::Box);
    assert!(window.attempted().is_none());
}

/// A press beside a list that has the keys leaves them with it.
#[tokio::test(start_paused = true)]
async fn a_press_on_nothing_leaves_a_list_its_keys() {
    let mut window = choosing().await;
    window.strike("tab");
    for button in [MouseButton::Left, MouseButton::Right] {
        let at = window.place("status");
        window.down(at, button);
        window.up(at, button);
        window.strike("down");
        assert!(window.is_open("sign-in"), "{button:?}");
        window.strike("escape");
    }
}

#[tokio::test(start_paused = true)]
async fn no_list_opens_while_a_bucket_is_being_opened() {
    let mut window = choosing().await;
    window.click("options");
    window.click("bucket");
    window.strike("b enter");
    let _attempt = window.begun();
    for id in ["sign-in", "bucket-in", "cross-delim"] {
        window.click(id);
        assert!(!window.is_open(id), "{id}");
        window.strike("down enter");
        assert!(!window.is_open(id), "{id}");
        assert_eq!(window.state(Start::focus), StartFocus::Box);
    }
    assert!(window.state(Start::is_connecting));
    assert!(window.attempted().is_none());
    window.strike("escape");
    window.click("sign-in");
    assert!(window.is_open("sign-in"));
}

/// The row's store is asked for nothing with a sign-in that is picked after the
/// person agreed to it with another one.
#[tokio::test(start_paused = true)]
async fn a_pick_is_no_agreement_to_a_rows_store() {
    let mut window = with(LINUX, Some(THERE), false, pending()).await;
    let row = |window: &mut Choosing| {
        window.click("search-0");
        let attempt = window.begun();
        let wanted = attempt.wanted();
        (attempt, wanted)
    };
    let (attempt, wanted) = row(&mut window);
    assert!(wanted.contains("endpoint: AsSet"), "{wanted}");
    window.refused(attempt, other_endpoint()).await;
    window.strike("tab");
    assert!(window.settings()[0].starts_with("http://"));
    window.strike("enter");
    let attempt = window.begun();
    assert!(attempt.wanted().contains("endpoint: Typed"));
    window.refused(attempt, 0).await;

    window.click("sign-in");
    window.strike("w o r k enter");
    let (_attempt, wanted) = row(&mut window);
    assert!(wanted.contains(r#"Profile("work")"#), "{wanted}");
    assert!(wanted.contains("endpoint: AsSet"), "{wanted}");
    assert!(wanted.contains("Some(Search(Place"), "{wanted}");
}

/// The refusal that leads to the sign-in puts the keys on its list.
#[tokio::test(start_paused = true)]
async fn a_remedy_puts_the_keys_on_the_list() {
    let mut window = choosing().await;
    window.strike("b enter");
    let attempt = window.begun();
    window.refused(attempt, 0).await;
    window.click("message-1");
    assert_eq!(Seen::of(&mut window.cx).focused(), "sign-in");
    window.strike("up");
    assert!(window.is_open("sign-in"));
}

/// The second press of a double click is on what was under the list.
#[tokio::test(start_paused = true)]
async fn a_double_click_on_a_list_opens_nothing_under_it() {
    let mut window = choosing().await;
    window.click("sign-in");
    // The third row, which is over the searches.
    let work = window.place("sign-in") + point(px(0.), px(124.));
    window.click_nth(work, 1);
    assert_eq!(window.list("sign-in"), ("work".to_owned(), None));
    window.click_nth(work, 2);
    assert!(window.attempted().is_none());
    assert_eq!(window.shown("sign-in"), "work");
}

/// The first press beside a list closes it.
#[tokio::test(start_paused = true)]
async fn a_double_click_beside_an_open_list_only_closes_it() {
    let mut window = choosing().await;
    window.click("sign-in");
    let row = window.place("search-2");
    window.click_nth(row, 1);
    assert!(!window.is_open("sign-in"));
    window.click_nth(row, 2);
    assert!(window.attempted().is_none());
    window.click_nth(row, 1);
    assert!(window.attempted().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_held_key_opens_or_picks_once() {
    let mut window = choosing().await;
    window.strike("tab");
    for key in ["enter", "space"] {
        window.strike(key);
        for _ in 0..3 {
            // Nor does the platform type it.
            assert!(window.hold(key), "{key}");
            assert!(window.is_open("sign-in"), "{key}");
        }
        window.strike("escape");
    }
    window.strike("enter down enter");
    for _ in 0..3 {
        assert!(window.hold("enter"));
        assert!(!window.is_open("sign-in"));
    }
    assert_eq!(window.shown("sign-in"), PROFILES[0]);
}

/// Profiles that arrive while the list is open are in it when it is next opened.
#[tokio::test(start_paused = true)]
async fn an_open_list_keeps_its_search_and_its_rows() {
    let mut window = choosing().await;
    window.strike("tab enter w o r");
    let names = ["other", "work", "world"].map(|name| (name, None));
    window.tell(StartInput::Profiles(Profiles::for_test("default", &names)));
    assert_eq!(window.list("sign-in").1.unwrap(), ["work"]);
    window.strike("escape enter");
    let all = ["AWS default", "other", "work", "world", "no credentials"];
    assert_eq!(window.list("sign-in").1.unwrap(), all);
}
