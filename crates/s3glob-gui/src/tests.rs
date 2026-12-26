//! The window on gpui's test platform, which has no display. What is drawn is
//! read back from the accessibility tree: a screen reader's text is the
//! screen's. [`Harness`] is the core's [`Drive`], so its scenarios are this
//! app's too, with every key a gpui key event.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::pending;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use assert_fs::TempDir;
use clap::Parser as _;
use futures::FutureExt as _;
use futures::channel::oneshot;
use gpui::{
    Action, AppContext as _, Bounds, Entity, KeyDownEvent, Keystroke, OperatingSystem,
    OwnedMenuItem, Pixels, PlatformInfo, PlatformInput, PlatformTarget, TestAppContext,
    VisualContext as _, VisualTestContext, px, size,
};
use gpui_component::Root;
use s3glob::app::driver::{Config, DOUBLE_CLICK, Driver, Input};
use s3glob::app::key::{Key, KeyCode, Modifiers};
use s3glob::app::sheet::{self, Field};
use s3glob::app::start::StartViewport;
use s3glob::app::state::Focus;
use s3glob::app::testing::{
    self, Drive, Fixture, PARK_AT, StartProbe, Step, files, glob_options, input_name, park_late_p,
};
use s3glob::cache::Cache;
use s3glob::connect::new_retrier;
use s3glob::download::fake::{Disk, DiskFault, FakeS3, names};
use s3glob::listing::PageSource;
use s3glob::listing::fake::FakeKeyspace;
use s3glob::listing::parked::Parked;
use s3glob::options::GuiOpts;
use s3glob::run_control::ErrorPolicy;
use s3glob::session::{Clock, WallClock};
use s3glob::stop::StopSignal;
use serde_json::Value;
use tokio::runtime::{Handle, Runtime};

use crate::keys::keymap;
use crate::keys::tests::stroke_of;
use crate::launch::{self, Launch};
use crate::page::Feed;
use crate::preview::Preview;
use crate::screen::{Back, Screen};
use crate::shell::{Again, Asked, Close, Exit, Hide, Host, Minimize, OpenAnother, Quit, Shell};

mod back;
mod help;
mod look;
mod menu;
mod model;
mod mouse;
mod picture;
mod start;
#[cfg(unix)]
mod terminal;
mod text;

// ---------------------------------------------------------------------
// What is on the screen
// ---------------------------------------------------------------------

/// Have gpui keep the accessibility tree.
fn read_aloud(cx: &mut VisualTestContext) {
    cx.simulate_accessibility_activation();
    cx.update(|window, _| window.refresh());
}

/// The accessibility tree of the last frame.
struct Seen(Value);

impl Seen {
    fn of(cx: &mut VisualTestContext) -> Seen {
        cx.run_until_parked();
        let json = cx.update(|window, _| window.debug_a11y_tree_json());
        Seen(serde_json::from_str(&json.unwrap()).unwrap())
    }

    fn children<'a>(&'a self, node: &'a Value) -> impl Iterator<Item = &'a Value> {
        let ids = node["children"].as_array().into_iter().flatten();
        ids.map(|id| &self.0["nodes"][id.as_str().unwrap()])
    }

    /// The screen's text, a line for each text, box or item, in the order
    /// drawn: `[a box]`, `(a button)`, `>` before what is selected and `*`
    /// before what is marked.
    fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        let root = self.0["root"].as_str().unwrap();
        self.add_lines(&self.0["nodes"][root], &mut lines);
        lines
    }

    /// The lines of the element whose id is `name`.
    fn lines_in(&self, name: &str) -> Vec<String> {
        let nodes = self.0["nodes"].as_object().unwrap();
        let node = nodes.values().find(|node| id_of(node) == Some(name));
        let mut lines = Vec::new();
        self.add_lines(node.unwrap(), &mut lines);
        lines
    }

    fn add_lines(&self, node: &Value, lines: &mut Vec<String>) {
        let aria = &node["aria"];
        let text = |key: &str| aria[key].as_str().unwrap_or_default();
        let inside = || {
            let mut inside = Vec::new();
            for child in self.children(node) {
                self.add_lines(child, &mut inside);
            }
            inside
        };
        match text("role") {
            "Label" | "ComboBox" => lines.push(text("value").to_owned()),
            "TextInput" => {
                lines.push(format!("[{}{}]", inside().concat(), text("value")));
            }
            "MultilineTextInput" => {
                lines.extend(text("value").split('\n').map(str::to_owned));
            }
            "Button" => lines.push(format!("({})", text("label"))),
            "ListItem" => {
                let selected = if aria["selected"] == true { "> " } else { "" };
                let marked = if aria["toggled"] == "True" { "* " } else { "" };
                let label = node["aria"]["label"].as_str().map(str::to_owned);
                let words: Vec<String> = label.into_iter().chain(inside()).collect();
                lines.push(format!("{selected}{marked}{}", words.join("  ")));
            }
            _ => lines.extend(inside()),
        }
    }

    /// Whether the button of this name takes a click, or is dimmed.
    fn acts(&self, name: &str) -> bool {
        let nodes = self.0["nodes"].as_object().unwrap();
        let button = nodes.values().find(|node| id_of(node) == Some(name));
        let actions = button.unwrap()["aria"]["on_action"].as_array();
        actions.is_some_and(|actions| actions.iter().any(|it| it == "Click"))
    }

    /// The control that has the keys: a widget's by itself, and one of the
    /// app's own by what its screen says.
    fn focused(&self) -> &str {
        let said = self.0["active_descendant_focus"].as_str();
        let id = said.or(self.0["gpui_focus"].as_str()).unwrap();
        id_of(&self.0["nodes"][id]).unwrap()
    }
}

/// The name that is a node's element id, if it is a name.
fn id_of(node: &Value) -> Option<&str> {
    let id = node["element_id"].as_str()?;
    id.strip_prefix("Name(\"")?.strip_suffix("\")")
}

// ---------------------------------------------------------------------
// The harness
// ---------------------------------------------------------------------

/// How the app has ended, each time that it did.
#[derive(Clone, Default)]
struct Exits(Rc<RefCell<Vec<Exit>>>);

impl Exits {
    fn all(&self) -> Vec<Exit> {
        self.0.borrow().clone()
    }
}

/// What a window has of the program around it, and what it has ended the app
/// with: gpui's test platform does nothing on `quit`.
fn host(runtime: Handle) -> (Host, Exits) {
    let exits = Exits::default();
    let seen = exits.clone();
    let here = sheet::HERE.to_owned();
    let host = Host::new(runtime, here, move |exit, _| seen.0.borrow_mut().push(exit));
    (host, exits)
}

thread_local! {
    /// Whose keyboard and keys a window that is opened has.
    static SYSTEM: Cell<OperatingSystem> = const { Cell::new(OperatingSystem::Linux) };
}

/// The texts that a screen has gone back with, to a start screen that is not
/// there.
#[derive(Clone, Default)]
struct WentBack(Rc<RefCell<Vec<String>>>);

impl WentBack {
    fn all(&self) -> Vec<String> {
        self.0.borrow().clone()
    }

    fn hears(&self) -> Back {
        let seen = self.clone();
        Box::new(move |text, _, _| seen.0.borrow_mut().push(text))
    }
}

/// A window with a screen in it, whose tasks have not run yet.
fn open<S: PageSource + 'static>(
    config: Config<S>,
    clock: Arc<dyn Clock>,
    host: Host,
    back: Back,
    feed: Feed,
) -> (VisualTestContext, Entity<Screen<S>>) {
    let mut cx = TestAppContext::single();
    let config = testing::with_keymap(config, keymap(SYSTEM.get()));
    on(&mut cx, SYSTEM.get());
    // tokio's threads wake the window's tasks, which gpui takes for a mistake
    // without this, and spends seconds on a backtrace.
    cx.executor().allow_parking();
    cx.update(gpui_component::init);
    let mut opened = None;
    let window = cx.add_window(|window, cx| {
        let screen = cx.new(|cx| Screen::new(config, clock, host, back, feed, window, cx));
        opened = Some(screen.clone());
        Root::new(screen, window, cx)
    });
    let cx = VisualTestContext::from_window(window.into(), &cx);
    (cx, opened.unwrap())
}

/// The keystroke comes from `os`'s keyboard. Whether the platform was told that
/// the app has taken it.
fn takes(cx: &mut VisualTestContext, os: OperatingSystem, keystroke: Keystroke) -> bool {
    takes_held(cx, os, keystroke, false)
}

fn takes_held(
    cx: &mut VisualTestContext,
    os: OperatingSystem,
    keystroke: Keystroke,
    is_held: bool,
) -> bool {
    on(cx, os);
    let event = PlatformInput::KeyDown(KeyDownEvent {
        keystroke,
        is_held,
        prefer_character_input: false,
    });
    let result = cx.update(|window, cx| window.dispatch_event(event, cx));
    cx.run_until_parked();
    !result.propagate
}

fn on(cx: &mut TestAppContext, os: OperatingSystem) {
    let target = PlatformTarget::Native;
    cx.set_platform_info(PlatformInfo { os, target });
}

/// The window with its driver fed one input at a time. Between them the
/// driver is here, where [`Drive`] can lend it, and an idle one is in the
/// screen.
struct Harness<S: PageSource + 'static> {
    cx: VisualTestContext,
    screen: Entity<Screen<S>>,
    driver: Driver<S>,
    /// Pressed when the next step comes.
    keys: VecDeque<Key>,
    fixture: Fixture<S>,
    exits: Exits,
    back: WentBack,
}

impl<S: PageSource + 'static> Harness<S> {
    /// Do `act` in the window with the real driver, and all that follows from
    /// it but the driver's own inputs.
    fn act<R>(&mut self, act: impl FnOnce(&mut VisualTestContext, &Entity<Screen<S>>) -> R) -> R {
        self.swap();
        let done = act(&mut self.cx, &self.screen);
        self.cx.run_until_parked();
        self.swap();
        done
    }

    fn swap(&mut self) {
        let Harness {
            cx, screen, driver, ..
        } = self;
        screen.update(cx, |screen, _| std::mem::swap(screen.driver_mut(), driver));
    }

    fn see(&mut self) -> Seen {
        self.act(|cx, _| Seen::of(cx))
    }

    fn lines(&mut self) -> Vec<String> {
        self.see().lines()
    }

    /// What the status line says.
    fn said(&mut self) -> String {
        self.see().lines_in("said").concat()
    }

    /// The title of `pane`, then its lines.
    fn pane(&mut self, pane: &str) -> Vec<String> {
        self.see().lines_in(pane)
    }
}

impl<S: PageSource + 'static> Drive for Harness<S> {
    type Source = S;
    type Flow = ();

    fn on(fixture: Fixture<S>, config: Config<S>) -> Self {
        let Fixture { clock, cache, s3 } = &fixture;
        let policy = ErrorPolicy::KeepGoing;
        let idle = testing::config(cache, s3, "", "", glob_options(1), policy, None);
        let clock = Arc::clone(clock) as Arc<dyn Clock>;
        let (host, exits) = host(Handle::current());
        let back = WentBack::default();
        let (mut cx, screen) = open(config, clock, host, back.hears(), Feed::ByHand);
        read_aloud(&mut cx);
        cx.run_until_parked();
        let viewport = screen.update(&mut cx, |screen, _| screen.viewport());
        let driver = Driver::new(idle, viewport);
        let mut harness = Harness {
            cx,
            screen,
            driver,
            keys: VecDeque::new(),
            fixture,
            exits,
            back,
        };
        harness.swap();
        harness
    }

    fn fixture(&self) -> &Fixture<S> {
        &self.fixture
    }

    fn driver(&self) -> &Driver<S> {
        &self.driver
    }

    fn driver_mut(&mut self) -> &mut Driver<S> {
        &mut self.driver
    }

    fn send_key(&mut self, key: Key) {
        self.keys.push_back(key);
    }

    async fn step(&mut self) -> Step<()> {
        let Some(key) = self.keys.pop_front() else {
            let input = self.driver.next_input().await;
            let step = Step {
                input: input_name(&input),
                flow: (),
            };
            self.feed(input);
            return step;
        };
        self.act(|cx, _| {
            let window = cx.window_handle();
            cx.dispatch_keystroke(window, stroke_of(key));
        });
        Step {
            input: "key",
            flow: (),
        }
    }

    fn nothing_ready(&mut self) -> bool {
        self.keys.is_empty() && self.driver.next_input().now_or_never().is_none()
    }

    fn feed(&mut self, input: Input) {
        self.act(|cx, screen| {
            let screen = screen.clone();
            cx.update(|window, cx| {
                screen.update(cx, |screen, cx| screen.send(input, window, cx));
            });
        });
    }
}

/// The argument stays in the box, with why it can't be opened, and the person
/// can go on from there. Nothing is sent for any of these.
#[test]
fn an_argument_that_cannot_be_opened_is_kept_with_the_reason() {
    let runtime = Runtime::new().unwrap();
    for (argument, reason) in [
        (
            "/x",
            "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz",
        ),
        (
            "",
            "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz",
        ),
        (
            "arn:aws:s3:::b/a*",
            "“arn:aws:s3:::b” is not a bucket s3glob can open",
        ),
    ] {
        let GuiOpts {
            pattern,
            global,
            started_by_s3glob: _,
        } = GuiOpts::parse_from(["s3glob-gui", "--no-sign-request", argument]);
        let asked = Asked {
            pattern,
            retrier: new_retrier(&global).unwrap(),
            opts: global,
        };
        let (host, exits) = host(runtime.handle().clone());
        let mut cx = TestAppContext::single();
        cx.executor().allow_parking();
        cx.update(gpui_component::init);
        let window = cx.add_window(|window, cx| {
            let shell = cx.new(|cx| Shell::new(asked, None, pending(), host, window, cx));
            Root::new(shell, window, cx)
        });
        let mut cx = VisualTestContext::from_window(window.into(), &cx);
        read_aloud(&mut cx);
        see(&mut cx, reason);
        let seen = Seen::of(&mut cx);
        assert_eq!(seen.lines()[2], format!("[{argument}]"));
        assert_eq!(seen.focused(), "bucket");
        assert_eq!(exits.all(), []);
    }
}

// ---------------------------------------------------------------------
// What is drawn in each state
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_empty_start_shows_every_control() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    assert_eq!(
        h.lines(),
        [
            "(Back)",
            "Pattern",
            "(Help)",
            "[s3://bkt/]",
            "(Download)",
            "Results",
            "(Preview)",
            "Type a glob to list s3://bkt/",
            "For example: logs/**/*.gz",
            "History",
            "No queries yet",
            "s3://bkt",
            "type a glob",
            "cache 0 B · not listed yet",
            "type a glob · Enter: list now · ↓: matches · Tab: Download",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_search_shows_its_matches_as_they_arrive_and_that_it_ended() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = Harness::five_of_ten("x", dir.path(), ErrorPolicy::KeepGoing).await;
    let row = |i: usize| format!("1970-01-01T00:00:00Z  0B  p/x-{i}");
    let running = h.lines();
    assert_eq!(running[3], "[s3://bkt/p/**]");
    assert_eq!(running[7..12], [0, 1, 2, 3, 4].map(row));
    assert_eq!(
        running[12..16],
        [
            "History",
            "p/**  5 matches · listing",
            "s3://bkt",
            "listing · 5 matches · 0 B"
        ]
    );

    release.cancel();
    h.run_to_end().await;
    let ended = h.lines();
    assert_eq!(ended[5], "Results: p/** · 10");
    assert_eq!(ended[7..17], [0, 1, 2, 3, 4, 5, 6, 7, 8, 9].map(row));
    assert_eq!(
        ended[17..21],
        [
            "History",
            "p/**  10 matches · just now",
            "s3://bkt",
            "10 matches · 0 B"
        ]
    );
}

/// The line that says the state, with every kind of state there is, and the
/// title over the rows.
#[tokio::test(start_paused = true)]
async fn the_status_line_says_every_state() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    assert_eq!(h.said(), "type a glob");
    h.type_text("a/*").await;
    assert_eq!(h.said(), "…");
    h.run_to_end().await;
    assert_eq!(h.said(), "1 match · 0 B");
    h.issue("a[b").await;
    h.until_quiet().await;
    assert_eq!(
        h.said(),
        "parse error: Parsing pattern: Alternation has no closing bracket (missing ']'): [b"
    );

    let (mut h, fake) = Harness::fake(&["foo/a", "foo/b"], 1);
    fake.fail_page("foo/", Some("/"), None, 1);
    h.search("foo/*").await;
    let said = h.said();
    assert!(said.contains(" · incomplete · 1 listing error: "), "{said}");

    let (mut h, _fake) = Harness::limited();
    h.search("*/x").await;
    assert_eq!(h.said(), "0 matches · incomplete · prefix limit");
    assert_eq!(
        h.pane("results"),
        [
            "Results: */x · 0 · incomplete",
            "(Preview)",
            "No matches before the prefix limit",
            "Raise it in the box beside Download",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn the_status_line_says_why_a_search_waits() {
    let mut h = Harness::slow_at_first().await;
    h.issue("a/*").await;
    h.for_secs(7).await;
    assert_eq!(h.said(), "listing · no answer for 7s · 0 matches");
    h.for_secs(63).await;
    let again = "listing · no answer for 70s, trying again · 0 matches";
    assert_eq!(h.said(), again);
    h.run_to_end().await;
    assert_eq!(h.said(), "1 match · 0 B");
    h.issue("b/*").await;
    h.for_secs(7).await;
    let slow = "listing · S3 asks to slow down, trying again in 5s · 0 matches";
    assert_eq!(h.said(), slow);
    h.run_to_end().await;
    assert_eq!(h.said(), "1 match · 0 B");
}

/// gpui says of each key press whether the key is held, and the core hears it.
/// Cmd-Q and Cmd-W ask as the close button does, and their repeats do nothing.
#[tokio::test(start_paused = true)]
async fn a_held_key_asks_and_never_answers() {
    use OperatingSystem::{Linux, Mac, Windows};
    let cmd = gpui::Modifiers::command();
    let q = || stroke_of(Key::new(KeyCode::Char('q'), Modifiers::NONE));
    for (os, stroke, asks) in [
        (Linux, q(), "q again"),
        (Mac, chord(cmd, "q"), "close the window again"),
        (Mac, chord(cmd, "w"), "close the window again"),
    ] {
        let name = format!("{} on {os:?}", stroke.unparse(os));
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        assert!(h.act(|cx, _| takes(cx, os, stroke.clone())), "{name}");
        let keys = |h: &mut Harness<_>| h.see().lines_in("hints").concat();
        assert!(keys(&mut h).contains(asks), "{name}: {}", keys(&mut h));
        for _ in 0..30 {
            tokio::time::advance(Duration::from_millis(30)).await;
            let stroke = stroke.clone();
            assert!(h.act(|cx, _| takes_held(cx, os, stroke, true)), "{name}");
        }
        assert!(keys(&mut h).contains(asks), "{name}: {}", keys(&mut h));
        h.act(|cx, screen| {
            screen.read_with(cx, |screen, _| assert!(!screen.is_ending(), "{name}"))
        });
        h.act(|cx, _| takes(cx, os, stroke));
        h.act(|cx, screen| {
            let ends =
                cx.windows().is_empty() || screen.read_with(cx, |screen, _| screen.is_ending());
            assert!(ends, "{name}");
        });
    }

    // Windows would send a message to close for each repeat.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let alt_f4 = || chord(gpui::Modifiers::alt(), "f4");
    assert!(!h.act(|cx, _| takes(cx, Windows, alt_f4())));
    assert!(h.act(|cx, _| takes_held(cx, Windows, alt_f4(), true)));
}

/// A window that is closed from a dock may be minimised or behind another.
#[tokio::test(start_paused = true)]
async fn asking_brings_the_window_forward_and_moves_nothing() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let is_active = |cx: &mut VisualTestContext| cx.update(|window, _| window.is_window_active());
    h.act(|cx, _| cx.deactivate_window());
    let before = h.act(|cx, screen| {
        assert!(!is_active(cx));
        screen.read_with(cx, |screen, _| screen.viewport())
    });
    h.act(|cx, _| assert!(!cx.simulate_close()));
    let words = h.see();
    assert_eq!(words.lines_in("said").concat(), "1 download running");
    // Its keys are where the hints were, and need no more room.
    assert_eq!(
        words.lines_in("hints").concat(),
        "close the window again, or y: stop it and quit · Esc or n: stay"
    );
    h.act(|cx, screen| {
        assert!(is_active(cx));
        assert_eq!(screen.read_with(cx, |screen, _| screen.viewport()), before);
    });
}

#[tokio::test(start_paused = true)]
async fn a_download_shows_its_progress_and_its_end_in_the_history() {
    let dir = TempDir::new().unwrap();
    let to = dir.path().to_str().unwrap().to_owned();
    let mut h = Harness::half_saved(dir.path()).await;
    // The fakes' listing has no sizes.
    assert_eq!(h.pane("history")[1], "> d/*  ↓ 1 of 2 files · 9 of 0 B");
    assert_eq!(
        h.said(),
        format!("downloading 1 of 2 files · 9 of 0 B · to {to}")
    );
    h.fixture().s3.release.notify_waiters();
    h.until_ended().await;
    assert_eq!(h.pane("history")[1], "> d/*  ✓ 2 matches · just now");
    assert_eq!(h.said(), format!("saved all 2 files · 0 B · to {to}"));
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
}

#[tokio::test(start_paused = true)]
async fn the_sheet_shows_its_fields_and_what_a_start_would_do() {
    let dir = TempDir::new().unwrap();
    let to = dir.path().to_str().unwrap().to_owned();
    // With the platform's separators.
    let saved = |parts: &[&str]| -> String {
        let path = parts
            .iter()
            .fold(dir.path().to_owned(), |to, part| to.join(part));
        path.to_str().unwrap().to_owned()
    };
    let mut h = Harness::sheet_on(&["d/a/1", "d/b/2"], "d/*/*", dir.path()).await;
    assert_eq!(
        h.lines()[5..16],
        [
            "Download".to_owned(),
            "> What  ‹  all matches  ›".to_owned(),
            format!("To  [{to}]"),
            "Paths  from first glob".to_owned(),
            "Flatten  no".to_owned(),
            "2 objects · 0 B".to_owned(),
            "Overwrites files already there.".to_owned(),
            format!("→ {}", saved(&["a", "1"])),
            format!("→ {}", saved(&["b", "2"])),
            "History".to_owned(),
            "d/*/*  2 matches · just now".to_owned(),
        ]
    );
    assert_eq!(h.see().focused(), "What");
    h.choose(Field::To, 0).await;
    assert_eq!(h.see().focused(), "to");
    h.choose(Field::Paths, 1).await;
    h.choose(Field::Flatten, 1).await;
    assert_eq!(
        h.lines()[6..14],
        [
            "What  all matches".to_owned(),
            format!("To  [{to}]"),
            "Paths  absolute".to_owned(),
            "> Flatten  ‹  yes  ›".to_owned(),
            "2 objects · 0 B".to_owned(),
            "Overwrites files already there.".to_owned(),
            format!("→ {}", saved(&["d-a-1"])),
            format!("→ {}", saved(&["d-b-2"])),
        ]
    );
}

/// A refused start says why in the place of what it would do, and a path that
/// can't be written says so in its own.
#[tokio::test(start_paused = true)]
async fn the_sheet_says_why_it_cannot_start() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/a"], "z/*", dir.path()).await;
    let refused = h.lines();
    assert_eq!(refused[10], "no matches: Esc, then try another glob");
    assert_eq!(refused[11], "History");

    let mut h = Harness::sheet_on(&["d/../a"], "d/**", dir.path()).await;
    let path = h.lines()[12].clone();
    assert!(path.starts_with("→ ") && path.contains(".."), "{path}");
    assert!(!path.contains(dir.path().to_str().unwrap()), "{path}");

    // The first key typed in To replaces what it named.
    h.choose(Field::To, 0).await;
    h.type_text(" ").await;
    assert_eq!(h.lines()[10], "no directory: type one in To");
}

#[tokio::test(start_paused = true)]
async fn paths_that_do_not_fit_the_sheet_are_counted() {
    let dir = TempDir::new().unwrap();
    let keys: Vec<String> = (0..100).map(|i| format!("d/{i:03}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = Harness::sheet_on(&keys, "d/*", dir.path()).await;
    let lines = h.lines();
    let shown = lines.iter().filter(|line| line.starts_with("→ ")).count();
    assert!((10..99).contains(&shown), "{shown}");
    assert!(
        lines.contains(&format!("… and {} more", 100 - shown)),
        "{lines:#?}"
    );
}

#[tokio::test(start_paused = true)]
async fn marks_show_on_their_rows_in_the_titles_and_in_the_history() {
    let mut h = Harness::listing(&["a/b", "a/c", "a/d/e"], "a/*").await;
    h.mark("a/c").await;
    assert_eq!(
        h.lines()[5..14],
        [
            "Results: a/* · 3",
            "1 marked · 0 B",
            "(Preview)",
            "1970-01-01T00:00:00Z  0B  a/b",
            "* 1970-01-01T00:00:00Z  0B  a/c",
            ">   PRE  a/d/",
            "History",
            "Marked: 1 file · 0 B  Enter: show them",
            "a/*  3 matches · just now",
        ]
    );
    // A prefix can't be marked, and the hints' line says so.
    h.press(KeyCode::Char(' ')).await;
    assert_eq!(
        h.lines()[17],
        "only files can be marked · Tab: list what is under this prefix"
    );

    h.show_marked().await;
    assert_eq!(
        h.lines()[5..10],
        [
            "Marked files",
            "1 marked · 0 B",
            "(Preview)",
            "> * 1970-01-01T00:00:00Z  0B  a/c",
            "History",
        ]
    );
}

/// No text has a character that could hide another or break its line: not a
/// key's, nor a glob's or a directory's.
#[tokio::test(start_paused = true)]
async fn whatever_has_a_line_break_is_one_line() {
    let dir = TempDir::new().unwrap();
    let to = dir.path().join("x\ny");
    let mut h = Harness::listing(&["a/b\nc"], "a/*").await;
    let mut seen = h.lines();
    assert_eq!(seen[7], "1970-01-01T00:00:00Z  0B  a/b\u{FFFD}c");
    // Tab on it makes it the glob.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Tab).await;
    h.step_until(|h| h.app().pattern().value() == "a/b\nc")
        .await;
    h.run_to_end().await;
    seen.extend(h.lines());
    assert_eq!(h.pane("results")[0], "Results: a/b\u{FFFD}c · 1");
    h.destination(&to);
    h.open_sheet().await;
    seen.extend(h.lines());
    if cfg!(not(windows)) {
        // No file can have that name there.
        h.start().await;
        h.until_ended().await;
        seen.extend(h.lines());
    }
    for line in &seen {
        assert!(!line.contains(char::is_control), "{line:?} in {seen:#?}");
    }
    let marked = seen.iter().filter(|line| line.contains('\u{FFFD}'));
    assert!(marked.count() > 5, "{seen:#?}");
}

/// The box cuts a long name and keeps the `/` that ends it; the status area and
/// the window's title have all of it.
#[tokio::test(start_paused = true)]
async fn the_bucket_is_named_whole() {
    let (mut h, _fake) = Harness::fake(&["a/b"], 10);
    assert_eq!(h.see().lines_in("status")[0], "s3://bkt");
    let title = h.act(|cx, _| cx.window_title());
    assert_eq!(title.as_deref(), Some("s3://bkt · s3glob"));
}

// ---------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_limit_is_raised_from_its_box() {
    let (mut h, _fake) = Harness::limited();
    h.search("*/x").await;
    assert_eq!(h.lines()[4..7], ["Raise 2 to", "5+ found", "[20]"]);
    h.focus_on(Focus::Limit).await;
    h.press(KeyCode::Backspace).await;
    assert_eq!(h.lines()[4..7], ["Raise 2 to", "not over 2", "[2]"]);
    h.type_text("0").await;
    h.press(KeyCode::Enter).await;
    h.run_to_end().await;
    assert_eq!(h.said(), "5 matches · 0 B");
    assert_eq!(h.lines()[4], "(Download)", "the control is gone");
}

/// Keystrokes that no table row is for, from each system's keyboard.
fn chord(modifiers: gpui::Modifiers, key: &str) -> Keystroke {
    Keystroke {
        modifiers,
        key: key.to_owned(),
        key_char: None,
    }
}

/// The system gets its own chords, which do nothing to the core, and hears that
/// the app has taken every other key.
#[tokio::test(start_paused = true)]
async fn the_systems_chords_go_through_and_no_other_key_does() {
    use OperatingSystem::{Linux, Mac, Windows};
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    // Any key of the core's withdraws the question or answers it.
    h.press(KeyCode::Char('q')).await;
    let asked = h.lines();
    let alt = gpui::Modifiers::alt();
    let cmd = gpui::Modifiers {
        platform: true,
        ..gpui::Modifiers::none()
    };
    for (os, stroke) in [
        (Linux, chord(alt, "f4")),
        (Windows, chord(alt, "f4")),
        (Windows, chord(alt, "space")),
        (Windows, chord(gpui::Modifiers::none(), "f10")),
        (Mac, chord(cmd, "h")),
        (Mac, chord(cmd, "k")),
        (Mac, chord(cmd, "o")),
    ] {
        let name = format!("{} on {os:?}", stroke.unparse(os));
        assert!(!h.act(|cx, _| takes(cx, os, stroke)), "{name}");
        assert_eq!(h.lines(), asked, "{name}");
    }
    for (os, stroke) in [
        (Linux, chord(cmd, "k")),
        (Mac, chord(alt, "f4")),
        (Mac, chord(cmd, "left")),
        (Linux, chord(gpui::Modifiers::none(), "tab")),
        (
            Linux,
            stroke_of(Key::new(KeyCode::Char('x'), Modifiers::NONE)),
        ),
        (Linux, chord(gpui::Modifiers::none(), "f5")),
        (Linux, chord(gpui::Modifiers::control(), "c")),
    ] {
        let name = format!("{} on {os:?}", stroke.unparse(os));
        assert!(h.act(|cx, _| takes(cx, os, stroke)), "{name}");
    }
    assert_ne!(h.lines(), asked);
}

// ---------------------------------------------------------------------
// Sizes
// ---------------------------------------------------------------------

/// The core moves by the rows that are drawn, whatever the window's size.
#[tokio::test(start_paused = true)]
async fn the_viewport_is_what_the_panes_have_room_for() {
    let keys: Vec<String> = (0..200).map(|i| format!("a/{i:03}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = Harness::listing(&keys, "a/*").await;
    h.focus_on(Focus::Results).await;
    let mut seen = Vec::new();
    for (scale, height) in [(1.25, 1080.), (2., 500.), (1.5, 320.), (1., 900.)] {
        h.act(|cx, _| {
            cx.simulate_scale_factor_change(scale);
            cx.simulate_resize(size(px(900.), px(height)));
        });
        let viewport = h.act(|cx, screen| screen.update(cx, |screen, _| screen.viewport()));
        h.press(KeyCode::Home).await;
        let pane = h.at("results-list");
        let bottom = |row: Bounds<Pixels>| row.bottom() - pane.bottom();
        let rows = viewport.results;
        let last = bottom(h.at(&format!("result-{}", rows - 1)));
        assert!(last < px(0.01), "{last:?} at {height}");
        let next = h.find(&format!("result-{rows}"));
        assert!(
            next.is_none_or(|row| bottom(row) > px(0.)),
            "at {height} by {scale}"
        );
        h.press(KeyCode::PageDown).await;
        let selected = h.app().view().results_scroll().selected();
        assert_eq!(selected, rows - 1, "a page, at {height}");
        assert!(h.pane("results").iter().any(|line| line.starts_with("> ")));
        seen.push(rows);
    }
    assert!(seen[0] > seen[1] && seen[1] > seen[2] && seen[2] < seen[3]);
}

/// A tiling system can make the window smaller than it asks to be. A result's
/// key is then the last column left, and the sheet's words outlast its paths.
#[tokio::test(start_paused = true)]
async fn a_small_window_keeps_what_matters_most() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/a", "d/b"], "d/*", dir.path()).await;
    // To, with the directory it names under it.
    h.choose(Field::To, 0).await;
    h.clear_line().await;
    h.type_text("out").await;
    for (width, height, paths) in [(800., 500., true), (480., 320., false)] {
        h.act(|cx, _| cx.simulate_resize(size(px(width), px(height))));
        let lines = h.lines();
        assert!(lines.contains(&"2 objects · 0 B".to_owned()), "{lines:#?}");
        let shown = lines.iter().any(|line| line.starts_with("→ "));
        assert_eq!(shown, paths, "at {width}x{height}");
        let at = |start| {
            lines
                .iter()
                .position(|line| line.starts_with(start))
                .unwrap_or_else(|| panic!("{start}: {lines:#?}"))
        };
        let directory = lines[at("> To  [out]") + 1..at("Paths")].concat();
        let whole = std::env::current_dir().unwrap().join("out");
        let whole = whole.to_str().unwrap();
        assert!(directory.ends_with("out"), "{lines:#?}");
        assert!(
            whole.ends_with(directory.trim_start_matches('…')),
            "{directory}"
        );
        let mut of = |part| h.act(|cx, _| cx.debug_bounds(part)).unwrap();
        // The paths' list ends where the sheet does, however little is left.
        let (plan, overwrites, end) = (of("plan"), of("overwrites"), of("preview").bottom());
        assert!(plan.size.height > px(17.) && overwrites.size.height > px(17.));
        assert!(overwrites.bottom() <= end, "{overwrites:?} {end:?}");
        assert!(end < px(height - 80.), "{end:?} is over the status area");
    }
    h.press(KeyCode::Esc).await;
    assert_eq!(h.lines()[7..9], ["0B  d/a", "0B  d/b"]);
    h.act(|cx, _| cx.simulate_resize(size(px(800.), px(500.))));
    assert_eq!(h.lines()[7], "1970-01-01T00:00:00Z  0B  d/a");
}

// ---------------------------------------------------------------------
// The loop and the end
// ---------------------------------------------------------------------

/// A window whose own loop feeds the driver.
struct Looped<S: PageSource + 'static = FakeKeyspace> {
    cx: VisualTestContext,
    screen: Entity<Screen<S>>,
    s3: FakeS3,
    exits: Exits,
    went_back: WentBack,
}

/// One on `keys`, `glob` being what it starts from.
fn looped<S: PageSource + 'static>(
    keys: S,
    glob: &str,
    log: Option<PathBuf>,
    runtime: Handle,
) -> Looped<S> {
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let cache = Arc::new(Cache::new(keys, Arc::clone(&clock)));
    let s3 = FakeS3::default();
    let policy = ErrorPolicy::KeepGoing;
    let config = testing::config(&cache, &s3, "bkt", glob, glob_options(100), policy, log);
    let (host, exits) = host(runtime);
    let went_back = WentBack::default();
    let (cx, screen) = open(config, clock, host, went_back.hears(), Feed::Loop);
    Looped {
        cx,
        screen,
        s3,
        exits,
        went_back,
    }
}

fn pages_of_100(keys: &[&str]) -> FakeKeyspace {
    FakeKeyspace::new(keys.iter().map(|k| (*k).to_owned()), 100)
}

fn press(cx: &mut VisualTestContext, code: KeyCode) {
    let window = cx.window_handle();
    let key = Key::new(code, Modifiers::NONE);
    cx.dispatch_keystroke(window, stroke_of(key));
}

fn write(cx: &mut VisualTestContext, text: &str) {
    for c in text.chars() {
        press(cx, KeyCode::Char(c));
    }
}

/// Let the runtime's tasks and timers go on, the window doing only what they
/// wake it for, until `done`.
async fn wait(cx: &mut VisualTestContext, done: impl Fn(&mut VisualTestContext) -> bool) {
    for _ in 0..200 {
        cx.run_until_parked();
        if done(cx) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not done: {:#?}", Seen::of(cx).lines());
}

async fn wait_for(cx: &mut VisualTestContext, words: &str) {
    wait(cx, |cx| {
        let lines = Seen::of(cx).lines();
        lines.iter().any(|line| line.contains(words))
    })
    .await;
}

/// With the matches listed, start their download to `dir`.
fn download_to(cx: &mut VisualTestContext, dir: &Path) {
    press(cx, KeyCode::Tab);
    press(cx, KeyCode::Enter);
    press(cx, KeyCode::Down);
    write(cx, dir.to_str().unwrap());
    press(cx, KeyCode::Enter);
}

/// One file is saved, and one has its first bytes on disk.
fn assert_half_saved(dir: &Path) {
    let on_disk = names(dir);
    assert!(on_disk[0].starts_with(".s3glob-tmp-"), "{on_disk:?}");
    assert_eq!(on_disk[1..], ["whole-1"]);
}

const HALF_SAVED: &str = "↓ 1 of 2 files · 9 of 0 B";

/// Bring a looped window to a half saved download by its keys alone.
async fn half_saved(dir: &TempDir) -> Looped {
    let keys = pages_of_100(&["d/held-1", "d/whole-1"]);
    let mut window = looped(keys, "", None, Handle::current());
    let cx = &mut window.cx;
    read_aloud(cx);
    write(cx, "d/*");
    press(cx, KeyCode::Enter);
    wait_for(cx, "Results: d/* · 2").await;
    download_to(cx, dir.path());
    wait_for(cx, HALF_SAVED).await;
    assert_half_saved(dir.path());
    window
}

/// Wait, on a thread that is not a runtime's, until `done`.
fn wait_outside(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn a_clicked_apps_sheet_saves_to_downloads_by_its_whole_path() {
    let dir = TempDir::new().unwrap();
    // Not there yet.
    let downloads = dir.path().join("Downloads");
    let to = launch::first_to(&Launch {
        by_s3glob: false,
        has_terminal: false,
        downloads: Some(downloads.clone()),
        home: Some(dir.path().to_owned()),
    });
    let clock: Arc<dyn Clock> = Arc::new(WallClock);
    let cache = Arc::new(Cache::new(pages_of_100(&["d/whole-1"]), Arc::clone(&clock)));
    let s3 = FakeS3::default();
    let policy = ErrorPolicy::KeepGoing;
    let config = testing::config(&cache, &s3, "bkt", "d/*", glob_options(100), policy, None);
    let host = Host::new(Handle::current(), to, |_, _| {});
    let back = WentBack::default().hears();
    let (mut cx, _screen) = open(config, clock, host, back, Feed::Loop);
    let cx = &mut cx;
    read_aloud(cx);
    wait_for(cx, "Results: d/* · 1").await;
    press(cx, KeyCode::Tab);
    press(cx, KeyCode::Enter);

    let whole = downloads.to_str().unwrap();
    let saved = downloads.join("whole-1");
    let lines = Seen::of(cx).lines();
    let at = lines.iter().position(|line| line == "Download").unwrap();
    // No line under To names a directory: the box says it all.
    assert_eq!(
        lines[at + 2..at + 8],
        [
            format!("To  [{whole}]"),
            "Paths  from first glob".to_owned(),
            "Flatten  no".to_owned(),
            "1 object · 0 B".to_owned(),
            "Overwrites files already there.".to_owned(),
            format!("→ {}", saved.to_str().unwrap()),
        ]
    );
    assert!(!downloads.exists());

    press(cx, KeyCode::Enter);
    wait(cx, |_| {
        std::fs::read(&saved).is_ok_and(|body| body == b"whole")
    })
    .await;
}

/// How an app ends in which a download runs and a search still lists.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Way {
    CloseTwice,
    CloseThenY,
    QTwice,
    Signal,
    /// The platform ends the app: gpui's quit hook, and nothing else, runs.
    Platform,
    /// The same, while the app is ending already.
    PlatformWhileEnding,
}

/// Each of them stops the download, removes its unfinished file and has the
/// search in the query log.
///
/// gpui's threads are not a runtime's, as this test's isn't. So the app has to
/// enter one to make the driver, to apply an input and to wait for the end.
#[test]
fn every_way_out_leaves_whole_files_and_the_log() {
    for way in [
        Way::CloseTwice,
        Way::CloseThenY,
        Way::QTwice,
        Way::Signal,
        Way::Platform,
        Way::PlatformWhileEnding,
    ] {
        let (dir, state) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let log = state.path().join("queries.jsonl");
        let runtime = Runtime::new().unwrap();
        let mut window = listing_and_half_saved(&dir, &log, runtime.handle());
        let cx = &mut window.cx;

        let held = matches!(way, Way::Platform | Way::PlatformWhileEnding)
            .then(|| DiskFault::hold(Disk::Remove, dir.path()));
        let close = |cx: &mut VisualTestContext| {
            assert!(
                !cx.simulate_close(),
                "{way:?}: closed with a download running"
            );
        };
        let ended = match way {
            Way::CloseTwice | Way::CloseThenY | Way::PlatformWhileEnding => {
                close(cx);
                see(cx, "1 download running");
                see(
                    cx,
                    "close the window again, or y: stop it and quit · Esc or n: stay",
                );
                assert_half_saved(dir.path());
                if way == Way::CloseTwice {
                    // A real clock: the runtime has threads.
                    std::thread::sleep(DOUBLE_CLICK);
                    close(cx);
                } else {
                    write(cx, "y");
                }
                if way == Way::PlatformWhileEnding {
                    platform_quits(cx, held.as_ref().unwrap(), dir.path());
                    vec![]
                } else {
                    vec![Exit::Quit]
                }
            }
            Way::QTwice => {
                // Out of the pattern box, where it is text.
                press(cx, KeyCode::Tab);
                write(cx, "q");
                see(cx, "q again: stop it and quit");
                assert_half_saved(dir.path());
                write(cx, "q");
                vec![Exit::Quit]
            }
            Way::Signal => {
                let exit = Exit::Stopped(StopSignal::Terminate);
                let screen = window.screen.clone();
                cx.update(|window, cx| {
                    screen.update(cx, |screen, cx| screen.end(exit, window, cx))
                });
                vec![exit]
            }
            Way::Platform => {
                platform_quits(cx, held.as_ref().unwrap(), dir.path());
                vec![]
            }
        };
        // The platform's own end waits for nothing after the hook.
        if !ended.is_empty() {
            wait_outside("the app ends", || {
                cx.run_until_parked();
                !window.exits.all().is_empty()
            });
            assert!(cx.windows().is_empty(), "{way:?}");
        }
        assert_eq!(window.exits.all(), ended, "{way:?}");
        assert_eq!(files(dir.path()), ["whole-1"], "{way:?}");
        let logged = std::fs::read_to_string(&log).unwrap();
        let last = logged.lines().last().unwrap();
        let says = format!(r#""glob":"p/**","matches":{PARK_AT},"end":"cancelled""#);
        assert!(last.contains(&says), "{way:?}: {logged}");
    }
}

fn see(cx: &mut VisualTestContext, words: &str) {
    wait_outside(words, || {
        let lines = Seen::of(cx).lines();
        lines.iter().any(|line| line.contains(words))
    });
}

/// A window with a half saved download, whose pattern box has the focus and a
/// search that has found [`PARK_AT`] matches and waits for more. Its one line in
/// `log` is the search before.
fn listing_and_half_saved(dir: &TempDir, log: &Path, runtime: &Handle) -> Looped<Parked> {
    let keys = (0..10).map(|i| format!("p/{i}"));
    let keys = keys.chain(["d/held-1", "d/whole-1"].map(str::to_owned));
    let (parked, _reached, _release) = Parked::new(&FakeKeyspace::new(keys, 1), park_late_p);
    let mut window = looped(parked, "d/*", Some(log.to_owned()), runtime.clone());
    let cx = &mut window.cx;
    read_aloud(cx);
    see(cx, "Results: d/* · 2");
    download_to(cx, dir.path());
    see(cx, HALF_SAVED);
    // From the history, where the start has put the focus.
    press(cx, KeyCode::Tab);
    for _ in "d/*".chars() {
        press(cx, KeyCode::Backspace);
    }
    write(cx, "p/**");
    press(cx, KeyCode::Enter);
    see(cx, &format!("listing · {PARK_AT} matches"));
    assert_half_saved(dir.path());
    let logged = std::fs::read_to_string(log).unwrap();
    assert!(!logged.contains("p/**"), "{logged}");
    window
}

/// However much is waiting for the loop, the rest of the app runs between two
/// of its turns: keys, and frames. Off the runtime, whose tasks tokio makes
/// give way by itself.
#[test]
fn the_loop_gives_way_while_it_has_more_to_do() {
    const KEYS: usize = 3000;
    let runtime = Runtime::new().unwrap();
    let keys = FakeKeyspace::new((0..KEYS).map(|i| format!("a/{i:05}")), 1);
    let window = looped(keys.clone(), "a/**", None, runtime.handle().clone());
    let Looped { mut cx, screen, .. } = window;
    // Nothing of the window runs meanwhile, so all of it is waiting.
    wait_outside("every page is listed", || keys.requests().len() >= KEYS);

    let seen = Rc::new(RefCell::new(Vec::new()));
    let (saw, screen) = (Rc::clone(&seen), screen.downgrade());
    cx.update(|_, cx| {
        cx.spawn(async move |cx| {
            loop {
                let rows =
                    screen.read_with(cx, |screen, _| screen.driver().app().view().results_len());
                let Ok(rows) = rows else { return };
                saw.borrow_mut().push(rows);
                if rows >= KEYS {
                    return;
                }
                let mut asked = false;
                std::future::poll_fn(|task| {
                    if std::mem::replace(&mut asked, true) {
                        return std::task::Poll::Ready(());
                    }
                    task.waker().wake_by_ref();
                    std::task::Poll::Pending
                })
                .await;
            }
        })
        .detach();
    });
    wait_outside("every row is there", || {
        cx.run_until_parked();
        seen.borrow().last() == Some(&KEYS)
    });
    let part = |rows: &&usize| (1..KEYS).contains(*rows);
    assert!(seen.borrow().iter().filter(part).count() > 0, "{seen:?}");
}

/// The loop's poll found nothing: only what the runtime wakes it for draws
/// the search's rows, after the deadline and then after the pages.
#[tokio::test(start_paused = true)]
async fn a_poll_left_pending_is_woken() {
    let mut cx = looped(pages_of_100(&["a/b"]), "", None, Handle::current()).cx;
    read_aloud(&mut cx);
    write(&mut cx, "a/*");
    cx.run_until_parked();
    assert!(Seen::of(&mut cx).lines().contains(&"…".to_owned()));
    wait_for(&mut cx, "1 match · 0 B").await;
}

#[tokio::test(start_paused = true)]
async fn a_download_runs_to_its_end_by_the_keys_alone() {
    let dir = TempDir::new().unwrap();
    let Looped { mut cx, s3, .. } = half_saved(&dir).await;
    s3.release.notify_waiters();
    wait_for(&mut cx, "saved all 2 files").await;
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
}

/// A window that was given the bucket `bkt`, which answers when the test says
/// so.
struct Shelled {
    cx: VisualTestContext,
    exits: Exits,
    probe: StartProbe,
}

fn connecting(os: OperatingSystem) -> Shelled {
    connecting_until(os, pending())
}

/// For a test in which nobody goes back.
fn no_way_back() -> Again {
    Box::new(|_, _| panic!("nobody goes back"))
}

/// One that a signal stops, once `stopped` is ready.
fn connecting_until(
    os: OperatingSystem,
    stopped: impl Future<Output = StopSignal> + 'static,
) -> Shelled {
    let (start, probe) = testing::start_given("bkt", keymap(os), StartViewport::default());
    let (host, exits) = host(Handle::current());
    let mut cx = TestAppContext::single();
    cx.executor().allow_parking();
    on(&mut cx, os);
    cx.update(gpui_component::init);
    let window = cx.add_window(|window, cx| {
        let clock = Arc::new(WallClock);
        let shell =
            cx.new(|cx| Shell::choosing(start, no_way_back(), clock, stopped, host, window, cx));
        Root::new(shell, window, cx)
    });
    let mut cx = VisualTestContext::from_window(window.into(), &cx);
    read_aloud(&mut cx);
    let lines = Seen::of(&mut cx).lines();
    assert!(lines.contains(&"[bkt]".to_owned()), "{lines:?}");
    assert!(
        lines.contains(&"Connecting to s3://bkt…".to_owned()),
        "{lines:?}"
    );
    Shelled { cx, exits, probe }
}

impl Shelled {
    async fn connect(self, log: Option<PathBuf>) -> (VisualTestContext, Exits) {
        let Shelled {
            mut cx,
            exits,
            mut probe,
        } = self;
        let opts = GuiOpts::parse_from(["s3glob-gui"]).global;
        probe.attempted().unwrap().answer_with_log(opts, log);
        wait_for(&mut cx, "Type a glob to list s3://bkt/").await;
        (cx, exits)
    }
}

/// While it connects, closing the window ends the app at once. Afterwards the
/// screen has the window, its title and what closing it does.
#[tokio::test(start_paused = true)]
async fn the_window_goes_to_the_screen_once_it_is_connected() {
    let mut window = connecting(OperatingSystem::Linux);
    assert!(!window.cx.simulate_close());
    assert_eq!(window.exits.all(), [Exit::Quit]);
    assert!(!window.cx.windows().is_empty());

    let (mut cx, exits) = connecting(OperatingSystem::Linux).connect(None).await;
    assert_eq!(cx.window_title().as_deref(), Some("s3://bkt · s3glob"));
    write(&mut cx, "a");
    wait_for(&mut cx, "[s3://bkt/a]").await;
    assert!(!cx.simulate_close());
    assert_eq!(exits.all(), [], "the screen ends first");
    wait(&mut cx, |cx| cx.windows().is_empty()).await;
    assert_eq!(exits.all(), [Exit::Quit]);
}

/// The keys are those of the system that the program runs on: Ctrl-A selects all
/// on Windows, and goes to the start on the others.
#[tokio::test(start_paused = true)]
async fn the_connected_screen_has_its_systems_keys() {
    use OperatingSystem::{Linux, Mac, Windows};
    for (os, want) in [(Mac, "xab"), (Windows, "x"), (Linux, "xab")] {
        let (mut cx, _exits) = connecting(os).connect(None).await;
        write(&mut cx, "ab");
        assert!(takes(&mut cx, os, chord(gpui::Modifiers::control(), "a")));
        write(&mut cx, "x");
        wait_for(&mut cx, &format!("[s3://bkt/{want}]")).await;
    }
}

/// A stop signal ends the app with no question, connected or not, and says
/// which signal it was.
#[tokio::test(start_paused = true)]
async fn a_stop_signal_ends_the_app_and_is_its_reason() {
    for connects in [false, true] {
        let (signal, came) = oneshot::channel();
        let stopped = came.map(|signal| signal.expect("the test sends one"));
        let window = connecting_until(OperatingSystem::Linux, stopped);
        let (mut cx, exits, _attempt) = if connects {
            let (cx, exits) = window.connect(None).await;
            (cx, exits, None)
        } else {
            (window.cx, window.exits, Some(window.probe))
        };
        assert_eq!(exits.all(), []);
        signal.send(StopSignal::Hangup).unwrap();
        wait(&mut cx, |_| !exits.all().is_empty()).await;
        assert_eq!(exits.all(), [Exit::Stopped(StopSignal::Hangup)]);
    }
}

/// The screen shows what earlier runs left in the query log.
#[tokio::test(start_paused = true)]
async fn the_history_starts_with_the_logs_queries() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("queries.jsonl");
    let line = r#"{"at":"2026-01-01T00:00:00Z","bucket":"bucket","glob":"past/*","matches":3,"end":"complete"}"#;
    std::fs::write(&log, format!("{line}\n")).unwrap();
    let (mut cx, _exits) = connecting(OperatingSystem::Linux).connect(Some(log)).await;
    wait_for(&mut cx, "past/*").await;
}

/// A Mac's menus and their keys. Cmd-Q, Cmd-W and their items do what closing
/// the window does. gpui's test platform can't hide or minimize, so for those it
/// is only which key has which item.
#[tokio::test(start_paused = true)]
async fn a_macs_menu_has_what_its_apps_have() {
    let menus = |cx: &mut VisualTestContext| -> Vec<(String, Vec<String>)> {
        let menus = cx.update(|_, cx| cx.get_menus()).unwrap_or_default();
        let name = |item: &OwnedMenuItem| match item {
            OwnedMenuItem::Action { name, .. } => Some(name.clone()),
            _ => None,
        };
        menus
            .iter()
            .map(|menu| {
                let items = menu.items.iter().filter_map(name).collect();
                (menu.name.to_string(), items)
            })
            .collect()
    };
    let mac = OperatingSystem::Mac;
    let mut window = connecting(mac);
    let items = |of: &[&str]| of.iter().map(|&item| item.to_owned()).collect();
    assert_eq!(
        menus(&mut window.cx),
        [
            ("s3glob".to_owned(), items(&["Hide s3glob", "Quit s3glob"])),
            ("File".to_owned(), items(&["Open Another Bucket…"])),
            ("Window".to_owned(), items(&["Minimize", "Close"])),
        ]
    );
    let keys: [(&dyn Action, &str); 5] = [
        (&Hide, "h"),
        (&Quit, "q"),
        (&OpenAnother, "o"),
        (&Minimize, "m"),
        (&Close, "w"),
    ];
    for (action, key) in keys {
        let bound = window
            .cx
            .update(|window, _| window.bindings_for_action(action));
        let strokes: Vec<_> = bound.iter().flat_map(|bound| bound.keystrokes()).collect();
        assert_eq!(strokes.len(), 1, "{key}");
        assert_eq!(strokes[0].key(), key);
        assert_eq!(*strokes[0].modifiers(), gpui::Modifiers::command());
    }

    for key in ["q", "w"] {
        let cmd = gpui::Modifiers::command();
        let mut window = connecting(mac);
        takes(&mut window.cx, mac, chord(cmd, key));
        assert_eq!(window.exits.all(), [Exit::Quit]);
        for by_key in [true, false] {
            let (mut cx, exits) = connecting(mac).connect(None).await;
            match (by_key, key) {
                (true, _) => {
                    takes(&mut cx, mac, chord(cmd, key));
                }
                (false, "q") => cx.update(|_, cx| cx.defer(|cx| cx.dispatch_action(&Quit))),
                (false, _) => cx.update(|_, cx| cx.defer(|cx| cx.dispatch_action(&Close))),
            }
            wait(&mut cx, |cx| cx.windows().is_empty()).await;
            assert_eq!(exits.all(), [Exit::Quit]);
        }
    }

    let mut window = connecting(OperatingSystem::Linux);
    assert!(menus(&mut window.cx).is_empty());
}

fn platform_quits(cx: &mut VisualTestContext, held: &DiskFault, dir: &Path) {
    let left = std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(400));
            held.release();
        });
        cx.quit();
        files(dir)
    });
    assert_eq!(left, ["whole-1"], "as the hook returned");
}
