//! Going back from an open bucket to the start screen, in the window
//! (ARCHITECTURE.md § The start screen § Back from an open bucket). What asks,
//! what is stopped and what the start screen has then is the core's to test.

use gpui::{Modifiers as Held, MouseButton, MouseMoveEvent, WeakEntity, point};
use s3glob::app::state::BoxId;

use super::start::{Choosing, LINUX, given, given_the};
use super::text::{SYSTEMS, struck};
use super::*;
use crate::text_box::TextBox;

const MAC: OperatingSystem = OperatingSystem::Mac;

/// How a person goes back.
#[derive(Debug, Clone, Copy, PartialEq)]
enum By {
    Click,
    /// As the button's tooltip names it.
    Key,
    MenuItem,
}

fn click(cx: &mut VisualTestContext, selector: &'static str) {
    let at = cx.debug_bounds(selector).unwrap().center();
    cx.simulate_click(at, Held::none());
    cx.run_until_parked();
}

fn strike(cx: &mut VisualTestContext, stroke: &str) {
    let window = cx.window_handle();
    cx.dispatch_keystroke(window, struck(stroke));
}

fn go_back(cx: &mut VisualTestContext, os: OperatingSystem, by: By) {
    match by {
        By::Click => click(cx, "back"),
        By::Key => strike(cx, chord_of(os)),
        By::MenuItem => cx.update(|_, cx| cx.defer(|cx| cx.dispatch_action(&OpenAnother))),
    }
    cx.run_until_parked();
}

fn chord_of(os: OperatingSystem) -> &'static str {
    if os == MAC { "cmd-o" } else { "ctrl-o" }
}

/// Every text of the last frame, a tooltip's too.
fn words(cx: &mut VisualTestContext) -> String {
    Seen::of(cx).0.to_string()
}

impl Choosing {
    /// Enter opens what is in the box.
    async fn opens(&mut self, shows: &str) {
        self.strike("enter");
        self.answered(shows).await;
    }

    /// The attempt that runs ends with the bucket.
    async fn answered(&mut self, shows: &str) {
        let global = GuiOpts::parse_from(["s3glob-gui"]).global;
        self.begun().answer(global);
        wait_for(&mut self.cx, shows).await;
    }

    /// The bucket has closed, and there is a start screen again.
    async fn is_back(&mut self) {
        let shell = self.shell.clone();
        wait(&mut self.cx, |cx| {
            shell.read_with(cx, |shell, _| shell.start_screen().is_some())
        })
        .await;
        self.probe = self.probes.borrow_mut().pop().unwrap();
    }

    fn pattern_box(&mut self) -> Entity<TextBox> {
        let screen = self
            .shell
            .read_with(&self.cx, |shell, _| shell.bucket_screen().unwrap());
        screen.read_with(&self.cx, |screen, _| screen.text_box_of(BoxId::Pattern))
    }
}

/// By each way, on each system. What was typed is in the box, what was being
/// composed too, and the window is the start screen's: its title, its keys, and
/// Enter. A bucket that the program was given is left as any other.
#[tokio::test(start_paused = true)]
async fn going_back_shows_the_start_screen_filled_in() {
    for os in SYSTEMS {
        for by in [By::Click, By::Key, By::MenuItem] {
            if by == By::MenuItem && os != MAC {
                continue;
            }
            let mut window = given(os);
            let size = |cx: &mut VisualTestContext| cx.update(|window, _| window.bounds());
            let before = size(&mut window.cx);
            window.answered("[s3://bkt/]").await;
            window.strike("a b");
            let pattern = window.pattern_box();
            window.cx.update(|native, cx| {
                pattern.update(cx, |it, cx| it.compose(None, "名", None, native, cx));
            });
            go_back(&mut window.cx, os, by);
            window.is_back().await;
            let seen = Seen::of(&mut window.cx);
            assert_eq!(seen.lines()[2], "[bkt/ab名]", "{by:?} {os:?}");
            assert_eq!(seen.focused(), "bucket");
            assert_eq!(window.foot().len(), 1, "no message");
            assert_eq!(window.cx.window_title().as_deref(), Some("s3glob"));
            assert_eq!(size(&mut window.cx), before);

            // Its key is none here, and neither it nor a letter that is still
            // held types, nor does the rest of a double click act.
            assert!(window.hold("x"));
            window.hold(chord_of(os));
            go_back(&mut window.cx, os, By::Key);
            let at = window.place("bucket");
            window.click_nth(at, 2);
            window.strike("x");
            assert_eq!(window.text(), "bkt/ab名x", "{by:?} {os:?}");
            assert!(window.attempted().is_none());
            window.opens("[s3://bkt/ab名x]").await;
            assert_eq!(
                window.cx.window_title().as_deref(),
                Some("s3://bkt · s3glob")
            );
            assert_eq!(window.exits.all(), []);
        }
    }
    // A Mac's Ctrl-O is no key of the app's.
    let mut window = given(MAC);
    window.answered("[s3://bkt/]").await;
    window.strike("ctrl-o x");
    wait_for(&mut window.cx, "[s3://bkt/x]").await;
}

/// Round after round, all of what a bucket had goes with it: its page, its boxes
/// and its tasks; and so does each start screen.
#[tokio::test(start_paused = true)]
async fn rounds_leave_nothing_behind() {
    let mut window = given(LINUX);
    window.answered("[s3://bkt/]").await;
    let mut pages = Vec::new();
    let mut boxes: Vec<WeakEntity<TextBox>> = Vec::new();
    let mut starts = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..10 {
        // A search, which has ended or not.
        window.strike("a");
        let open = window
            .shell
            .read_with(&window.cx, |shell, _| shell.bucket_screen().unwrap());
        pages.push(open.downgrade());
        drop(open);
        boxes.push(window.pattern_box().downgrade());
        go_back(&mut window.cx, LINUX, By::Key);
        window.is_back().await;
        starts.push(window.screen().downgrade());
        Seen::of(&mut window.cx);
        assert!(pages.iter().all(|page| page.upgrade().is_none()));
        assert!(boxes.iter().all(|it| it.upgrade().is_none()));
        window.opens("[s3://bkt/").await;
        assert!(starts.iter().all(|start| start.upgrade().is_none()));
        tokio::time::sleep(Duration::from_secs(5)).await;
        window.cx.run_until_parked();
        tasks.push(Handle::current().metrics().num_alive_tasks());
    }
    assert_eq!(tasks.first(), tasks.last(), "{tasks:?}");
}

/// The question is on the status line, and answered by keys that the boxes would
/// type otherwise. A click on Back moves no keys and answers nothing.
#[tokio::test(start_paused = true)]
async fn going_back_asks_in_the_window() {
    let dir = TempDir::new().unwrap();
    let mut window = half_saved(&dir).await;
    let asks = "go back? stops 1 download";
    let cx = &mut window.cx;
    // Only then does gpui say that a menu has lost the keys.
    cx.update(|window, _| window.activate_window());
    // From the history, where the start has put the focus.
    press(cx, KeyCode::Tab);
    assert_eq!(Seen::of(cx).focused(), "pattern");
    for by in [By::Click, By::Click, By::Key, By::Key] {
        go_back(cx, LINUX, by);
        assert_eq!(Seen::of(cx).lines_in("said").concat(), asks, "{by:?}");
        assert_eq!(Seen::of(cx).focused(), "pattern");
        assert!(takes_held(cx, LINUX, struck("ctrl-o"), true));
        assert!(takes_held(cx, LINUX, struck("y"), true));
        assert_eq!(Seen::of(cx).lines_in("said").concat(), asks, "{by:?}");
    }
    assert_eq!(
        Seen::of(cx).lines_in("hints").concat(),
        "y: go back · Esc or n: stay"
    );
    write(cx, "n");
    assert!(!Seen::of(cx).lines_in("said").concat().contains("go back?"));

    // A box's open menu would get the answer.
    let at = cx.debug_bounds("pattern").unwrap().center();
    cx.simulate_mouse_down(at, MouseButton::Right, Held::none());
    cx.simulate_mouse_up(at, MouseButton::Right, Held::none());
    assert!(words(cx).contains("MenuItem"));
    let screen = window.screen.clone();
    cx.update(|native, cx| {
        crate::page::from_outside(&screen.downgrade(), native, cx, Screen::go_back);
    });
    assert_eq!(Seen::of(cx).lines_in("said").concat(), asks);
    assert_half_saved(dir.path());
    write(cx, "y");
    let went_back = window.went_back.clone();
    wait(cx, |_| !went_back.all().is_empty()).await;
    assert_eq!(went_back.all(), ["bkt/d/*"]);
    assert_eq!(files(dir.path()), ["whole-1"]);
    assert_eq!(window.exits.all(), []);
}

/// What comes while a bucket is being closed.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Comes {
    Nothing,
    CloseButton,
    CmdQ,
    Signal,
    /// gpui's quit hook, and nothing else.
    Platform,
}

/// B9, B10 and B12, over a download whose file can't be removed yet: each end of
/// the app ends it in place of going back, once the bucket has closed, and nothing
/// else that comes does anything.
///
/// As in `every_way_out_leaves_whole_files_and_the_log`, no thread is a runtime's.
#[test]
fn an_end_while_leaving_ends_the_app() {
    for comes in [
        Comes::Nothing,
        Comes::CloseButton,
        Comes::CmdQ,
        Comes::Signal,
        Comes::Platform,
    ] {
        let (dir, state) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let log = state.path().join("queries.jsonl");
        let runtime = Runtime::new().unwrap();
        let mut window = listing_and_half_saved(&dir, &log, runtime.handle());
        let cx = &mut window.cx;
        let held = DiskFault::hold(Disk::Remove, dir.path());
        go_back(cx, LINUX, By::Click);
        see(cx, "go back? stops 1 download");
        write(cx, "y");
        let left = Seen::of(cx).lines();
        assert!(!left.concat().contains("go back?"), "{left:#?}");

        let ends = match comes {
            Comes::Nothing => {
                for stroke in ["q", "escape", "ctrl-o", "enter", "x", "tab"] {
                    strike(cx, stroke);
                }
                for on in ["back", "download", "entry-0", "pattern"] {
                    click(cx, on);
                }
                // Its menu would have the keys of a box that takes nothing.
                let at = cx.debug_bounds("pattern").unwrap().center();
                cx.simulate_mouse_down(at, MouseButton::Right, Held::none());
                cx.simulate_mouse_up(at, MouseButton::Right, Held::none());
                assert!(!words(cx).contains("MenuItem"));
                // Longer than the core takes between two looks at a download.
                std::thread::sleep(Duration::from_millis(250));
                assert_eq!(Seen::of(cx).lines(), left);
                // And the driver has something that nobody has asked it for.
                let _entered = runtime.enter();
                let waits = window.screen.update(cx, |screen, _| {
                    screen.driver_mut().next_input().now_or_never()
                });
                assert!(waits.is_some());
                None
            }
            Comes::CloseButton => {
                assert!(!cx.simulate_close());
                Some(Exit::Quit)
            }
            Comes::CmdQ => {
                takes(cx, MAC, struck("cmd-q"));
                Some(Exit::Quit)
            }
            Comes::Signal => {
                let exit = Exit::Stopped(StopSignal::Terminate);
                let screen = window.screen.clone();
                cx.update(|native, cx| screen.update(cx, |it, cx| it.end(exit, native, cx)));
                // The first end is the one.
                assert!(!cx.simulate_close());
                Some(exit)
            }
            Comes::Platform => {
                platform_quits(cx, &held, dir.path());
                assert_eq!(
                    (window.exits.all(), window.went_back.all()),
                    (vec![], vec![])
                );
                continue;
            }
        };
        cx.run_until_parked();
        assert_eq!(
            (window.exits.all(), window.went_back.all()),
            (vec![], vec![])
        );
        held.release();
        wait_outside("the bucket is closed", || {
            cx.run_until_parked();
            !(window.exits.all().is_empty() && window.went_back.all().is_empty())
        });
        let back = if ends.is_none() {
            vec!["bkt/p/**".to_owned()]
        } else {
            vec![]
        };
        assert_eq!(window.exits.all(), Vec::from_iter(ends), "{comes:?}");
        assert_eq!(window.went_back.all(), back, "{comes:?}");
        assert_eq!(cx.windows().is_empty(), ends.is_some());
        assert_eq!(files(dir.path()), ["whole-1"], "{comes:?}");
        let logged = std::fs::read_to_string(&log).unwrap();
        let says = format!(r#""glob":"p/**","matches":{PARK_AT},"end":"cancelled""#);
        assert!(logged.lines().last().unwrap().contains(&says), "{logged}");
    }
}

/// Whole, beside the pattern box and over nothing, whatever the bucket's name,
/// what has the keys and what is asked, in any window with room for a row.
#[tokio::test(start_paused = true)]
async fn back_is_always_shown() {
    let (mut h, _fake) = Harness::limited();
    h.search("*/x").await;
    let is_there = |h: &mut Harness<FakeKeyspace>, width: f32| {
        let [back, pattern, download] = ["back", "pattern", "download"].map(|it| h.at(it));
        assert!(
            back.left() >= px(0.) && back.size.width > px(50.),
            "{back:?}"
        );
        assert!(
            back.right() <= pattern.left(),
            "{width}: {back:?} {pattern:?}"
        );
        assert!(pattern.right() <= download.left() && download.right() <= px(width));
        assert!(pattern.size.width >= px(120.), "{width}: {pattern:?}");
        assert_eq!(
            (back.top(), back.bottom()),
            (pattern.top(), pattern.bottom())
        );
        assert_eq!(h.lines()[0], "(Back)");
    };
    for width in [400., 800., 1100.] {
        h.act(|cx, _| cx.simulate_resize(size(px(width), px(500.))));
        for focus in Focus::ALL {
            h.focus_on(focus).await;
            is_there(&mut h, width);
        }
    }

    let long = format!("company{}logs", "-".repeat(52));
    let mut window = given_the(LINUX, &long);
    window.answered(&format!("[s3://{long}/]")).await;
    let [back, pattern] = ["back", "pattern"].map(|it| window.cx.debug_bounds(it).unwrap());
    assert!(back.size.width > px(50.) && back.right() <= pattern.left());
}

/// It names the key that the system has, and goes with the page: the mouse may
/// rest on the button while the key is pressed.
#[tokio::test(start_paused = true)]
async fn the_tooltip_names_the_key_and_goes_with_the_bucket() {
    for (os, key) in [(LINUX, "(Ctrl-O)"), (MAC, "(Cmd-O)")] {
        let mut window = given(os);
        window.answered("[s3://bkt/]").await;
        let at = window.place("back");
        let tooltip = |cx: &mut VisualTestContext| {
            cx.executor().advance_clock(Duration::from_secs(1));
            let seen = Seen::of(cx);
            let nodes = seen.0["nodes"].as_object().unwrap();
            let mut tips = nodes
                .values()
                .filter(|node| node["aria"]["role"] == "Tooltip");
            tips.next().map(|tip| tip.to_string())
        };
        window.cx.simulate_event(MouseMoveEvent {
            position: at + point(px(1.), px(1.)),
            ..MouseMoveEvent::default()
        });
        assert!(tooltip(&mut window.cx).is_some(), "{os:?}");
        let said = words(&mut window.cx);
        let whole = format!("Open another bucket, or change the options {key}");
        assert!(said.contains(&whole), "{said}");
        go_back(&mut window.cx, os, By::Key);
        window.is_back().await;
        assert_eq!(tooltip(&mut window.cx), None, "{os:?}");
    }
}
