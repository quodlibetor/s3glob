//! The start screen in a window (ARCHITECTURE.md § The start screen). What each
//! key, click and answer does is the core's to test; here it is that they reach
//! the core as what the person did, and that its state is what is drawn.

use gpui::{
    ClipboardItem, Context, Modifiers, MouseButton, MouseDownEvent, MouseUpEvent, Point,
    ScrollDelta, ScrollEvent, Window, point,
};
use s3glob::app::line_edit::Keymap;
use s3glob::app::start::{
    Field as Setting, Input as StartInput, Start, StartBox, StartFocus, StartViewport, Target,
};
use s3glob::app::testing::{
    Attempted, LOG, START_NOW, StartProbe, at, count_of_refusals, start, start_again, start_given,
};
use s3glob::session::ListedAt;

use super::text::{SYSTEMS, struck};
use super::*;
use crate::start::StartScreen;
use crate::text_box::TextBox;

mod choices;
mod options;

pub(super) const LINUX: OperatingSystem = OperatingSystem::Linux;
const PROFILES: [&str; 2] = ["company-production-administrator", "work"];
/// The second of [`LOG`], and the text of its row.
const GOES: &str = "noaa-goes16/ABI-L1b-RadC/2026/001/*/OR_ABI-L1b-RadC-M6C01_G16*.nc";

struct Then;

impl Clock for Then {
    fn now(&self) -> ListedAt {
        at(START_NOW)
    }
}

/// A window on the start screen, whose attempts to connect end as the test says.
pub(super) struct Choosing {
    pub(super) cx: VisualTestContext,
    pub(super) shell: Entity<Shell>,
    pub(super) exits: Exits,
    pub(super) probe: StartProbe,
    /// Of the start screens that came after a bucket, the last one first.
    pub(super) probes: Rc<RefCell<Vec<StartProbe>>>,
    os: OperatingSystem,
}

/// One that has read [`LOG`] and [`PROFILES`].
async fn choosing() -> Choosing {
    with(LINUX, Some(LOG), false, pending()).await
}

/// One that was given the bucket `bkt`, and is opening it.
pub(super) fn given(os: OperatingSystem) -> Choosing {
    given_the(os, "bkt")
}

/// As [`given`], with this argument.
pub(super) fn given_the(os: OperatingSystem, argument: &str) -> Choosing {
    let (start, probe) = start_given(argument, keymap(os), StartViewport::default());
    window_on(start, probe, os, pending())
}

/// One that has read this log, or keeps no history.
pub(super) async fn with(
    os: OperatingSystem,
    log: Option<&str>,
    unsigned_only: bool,
    stopped: impl Future<Output = StopSignal> + 'static,
) -> Choosing {
    let (mut start, mut probe) = start(
        log.is_some(),
        unsigned_only,
        keymap(os),
        StartViewport::default(),
    );
    probe
        .read(&mut start, log.unwrap_or_default(), &PROFILES)
        .await;
    window_on(start, probe, os, stopped)
}

/// One on this start screen, `probe` being its own. One after a bucket has its
/// own too, and keeps a history that it hasn't read.
fn window_on(
    start: Start,
    probe: StartProbe,
    os: OperatingSystem,
    stopped: impl Future<Output = StopSignal> + 'static,
) -> Choosing {
    let (host, exits) = host(Handle::current());
    let mut cx = TestAppContext::single();
    cx.executor().allow_parking();
    on(&mut cx, os);
    cx.update(gpui_component::init);
    let probes = Rc::new(RefCell::new(Vec::new()));
    let made = Rc::clone(&probes);
    let again = move |kept, text| {
        let (start, probe) = start_again(kept, text, true, StartViewport::default());
        made.borrow_mut().insert(0, probe);
        start
    };
    let mut opened = None;
    let window = cx.add_window(|window, cx| {
        let (again, clock) = (Box::new(again), Arc::new(Then));
        let shell = cx.new(|cx| Shell::choosing(start, again, clock, stopped, host, window, cx));
        opened = Some(shell.clone());
        Root::new(shell, window, cx)
    });
    let mut cx = VisualTestContext::from_window(window.into(), &cx);
    // Only then does gpui say that something got the keys or lost them.
    cx.update(|window, _| window.activate_window());
    read_aloud(&mut cx);
    cx.run_until_parked();
    Choosing {
        cx,
        shell: opened.unwrap(),
        exits,
        probe,
        probes,
        os,
    }
}

impl Choosing {
    pub(super) fn screen(&mut self) -> Entity<StartScreen> {
        let screen = self
            .shell
            .read_with(&self.cx, |shell, _| shell.start_screen());
        screen.expect("the window is on the start screen")
    }

    pub(super) fn state<R>(&mut self, read: impl FnOnce(&Start) -> R) -> R {
        let screen = self.screen();
        screen.read_with(&self.cx, |screen, _| read(screen.start()))
    }

    pub(super) fn text(&mut self) -> String {
        self.state(|start| start.text().value().to_owned())
    }

    /// The row that is selected, and the first one in view.
    fn at_row(&mut self) -> (usize, usize) {
        self.state(|start| (start.scroll().selected(), start.scroll().offset()))
    }

    fn lines(&mut self) -> Vec<String> {
        Seen::of(&mut self.cx).lines()
    }

    /// Whether the box's menu is open.
    fn has_menu(&mut self) -> bool {
        let seen = Seen::of(&mut self.cx);
        let nodes = seen.0["nodes"].as_object().unwrap();
        nodes
            .values()
            .any(|node| node["aria"]["role"] == "MenuItem")
    }

    /// The lines of the foot, the hints last.
    pub(super) fn foot(&mut self) -> Vec<String> {
        Seen::of(&mut self.cx).lines_in("status")
    }

    pub(super) fn strike(&mut self, strokes: &str) {
        let window = self.cx.window_handle();
        for stroke in strokes.split(' ') {
            self.cx.dispatch_keystroke(window, struck(stroke));
        }
    }

    pub(super) fn hold(&mut self, stroke: &str) -> bool {
        takes_held(&mut self.cx, self.os, struck(stroke), true)
    }

    pub(super) fn place(&mut self, selector: &'static str) -> Point<Pixels> {
        let bounds = self.cx.debug_bounds(selector);
        bounds.unwrap_or_else(|| panic!("no {selector}")).center()
    }

    fn down(&mut self, at: Point<Pixels>, button: MouseButton) {
        self.cx.simulate_mouse_down(at, button, Modifiers::none());
        self.cx.run_until_parked();
    }

    fn up(&mut self, at: Point<Pixels>, button: MouseButton) {
        self.cx.simulate_mouse_up(at, button, Modifiers::none());
        self.cx.run_until_parked();
    }

    /// Press the left button, for the `count`th time in quick succession.
    fn down_nth(&mut self, position: Point<Pixels>, count: usize) {
        self.cx.simulate_event(MouseDownEvent {
            button: MouseButton::Left,
            position,
            modifiers: Modifiers::none(),
            click_count: count,
            first_mouse: false,
        });
        self.cx.run_until_parked();
    }

    pub(super) fn click_nth(&mut self, at: Point<Pixels>, count: usize) {
        self.down_nth(at, count);
        self.up(at, MouseButton::Left);
    }

    pub(super) fn click(&mut self, selector: &'static str) {
        let at = self.place(selector);
        self.down(at, MouseButton::Left);
        self.up(at, MouseButton::Left);
    }

    fn wheel(&mut self, selector: &'static str, down: f32) {
        let position = self.place(selector);
        self.cx.simulate_event(ScrollEvent {
            position,
            delta: ScrollDelta::Pixels(point(px(0.), px(-down))),
            ..ScrollEvent::default()
        });
        self.cx.run_until_parked();
    }

    fn resize(&mut self, width: f32, height: f32) {
        self.cx.simulate_resize(size(px(width), px(height)));
        self.cx.run_until_parked();
    }

    /// The attempt that has begun, if one has.
    pub(super) fn attempted(&mut self) -> Option<Attempted> {
        self.cx.run_until_parked();
        self.probe.attempted()
    }

    pub(super) fn begun(&mut self) -> Attempted {
        self.attempted().expect("a bucket is being opened")
    }

    async fn refused(&mut self, attempt: Attempted, index: usize) {
        attempt.refuse(index);
        wait(&mut self.cx, |cx| !connects(cx)).await;
    }

    fn ime<R>(
        &mut self,
        act: impl FnOnce(&mut TextBox, &mut Window, &mut Context<TextBox>) -> R,
    ) -> R {
        let screen = self.screen();
        let the_box = screen.read_with(&self.cx, |screen, _| screen.the_box(StartBox::Bucket));
        let done = self
            .cx
            .update(|window, cx| the_box.update(cx, |this, cx| act(this, window, cx)));
        self.cx.run_until_parked();
        done
    }

    fn compose(&mut self, text: &str) {
        self.ime(|this, window, cx| this.compose(None, text, None, window, cx));
    }

    fn accepts(&mut self) -> bool {
        self.ime(|this, window, cx| this.accepts(window, cx))
    }

    fn copied(&mut self) -> Option<String> {
        self.cx.read_from_clipboard()?.text()
    }

    fn puts(&mut self, text: &str) {
        let item = ClipboardItem::new_string(text.to_owned());
        self.cx.write_to_clipboard(item);
    }
}

fn connects(cx: &mut VisualTestContext) -> bool {
    let lines = Seen::of(cx).lines();
    lines.iter().any(|line| line.starts_with("Connecting to"))
}

fn global() -> s3glob::options::GlobalOpts {
    GuiOpts::parse_from(["s3glob-gui"]).global
}

// ---------------------------------------------------------------------
// What is drawn in each state
// ---------------------------------------------------------------------

/// The control has its name in it, and the box says what it is for by
/// its label.
#[tokio::test(start_paused = true)]
async fn the_start_screen_is_drawn() {
    let mut window = choosing().await;
    assert_eq!(
        window.lines(),
        [
            "Bucket",
            "(Help)",
            "[]",
            "(Open)",
            "AWS default",
            "(Options: endpoint, region, delimiter)",
            "Recent searches · 5",
            "(List buckets)",
            "logs/2026-*/*.gz  42 matches · ran 1h ago",
            &format!("{GOES}  24 matches · ran 2h ago · no credentials"),
            "logs/2025-12-*/api/**/error-*.json.gz  1204 matches · ran 5h ago",
            "team-data/exports/**  87 matches · incomplete · ran 1d ago · profile work",
            "scratch/tmp/*  3 matches · ran 2d ago · at http://minio:9000",
            "Enter: open what you type · ↓: recent · click: open one · Tab: sign in",
        ]
    );
    assert_eq!(Seen::of(&mut window.cx).focused(), "bucket");

    // Each control in turn, and the row that is selected while the list has
    // the keys.
    window.strike("tab");
    assert_eq!(Seen::of(&mut window.cx).focused(), "sign-in");
    window.strike("right");
    assert_eq!(window.shown("sign-in"), PROFILES[0]);
    window.strike("tab");
    assert_eq!(Seen::of(&mut window.cx).focused(), "options");
    window.strike("tab");
    assert_eq!(Seen::of(&mut window.cx).focused(), "open");
    window.strike("tab down");
    assert_eq!(Seen::of(&mut window.cx).focused(), "searches");
    assert!(window.lines()[9].starts_with(&format!("> {GOES}")));
    assert_eq!(
        window.foot(),
        ["↑↓ j k: move · Enter or click: open this search · e: edit · Esc: back · q quit"]
    );
    window.strike("escape");
    assert_eq!(Seen::of(&mut window.cx).focused(), "bucket");
    assert!(!window.lines().iter().any(|line| line.starts_with("> ")));
}

/// Connecting, waiting for a helper, refused, and stopped.
#[tokio::test(start_paused = true)]
async fn the_foot_says_what_happens() {
    let mut window = choosing().await;
    window.strike("l o g s enter");
    assert_eq!(
        window.foot(),
        ["Connecting to s3://logs…", "Esc: stop"],
        "with its seconds from the third on"
    );
    let foot = window.place("status");
    let mut helper = window.begun().at_helper();
    // A window has no terminal to give it, so it runs at once.
    window.cx.run_until_parked();
    assert!(helper.runs());
    wait_for(&mut window.cx, "Connecting to s3://logs… 3s").await;
    assert_eq!(
        window.foot()[1],
        "Waiting for the profile's credential_process, which may open a window or a browser page"
    );
    helper.give_up();
    wait(&mut window.cx, |cx| !connects(cx)).await;
    assert_eq!(
        window.foot(),
        [
            "Could not sign in: it gave no credentials",
            "Enter: try again · ↓: recent · click: open one · Tab: sign in"
        ]
    );
    assert_eq!(window.lines()[2], "[logs]");
    // Nothing moves as lines come and go.
    assert_eq!(window.place("status"), foot);

    window.strike("enter");
    let _second = window.begun();
    window.strike("escape");
    assert_eq!(window.foot().len(), 1);
    assert_eq!(window.text(), "logs");
    assert_eq!(window.place("status"), foot);
}

/// What the core says of every refusal is on the screen whole or cut, on two
/// lines at most.
#[tokio::test(start_paused = true)]
async fn every_refusal_is_said() {
    let mut window = choosing().await;
    window.resize(800., 500.);
    window.strike("b");
    let height = window.cx.debug_bounds("status").unwrap().size.height;
    for index in 0..count_of_refusals() {
        window.strike("enter");
        let attempt = window.begun();
        window.refused(attempt, index).await;
        let foot = window.foot();
        assert!((2..=3).contains(&foot.len()), "{foot:?}");
        let hints = foot.last().unwrap();
        assert!(hints.starts_with("Enter: "), "{foot:?}");
        let now = window.cx.debug_bounds("status").unwrap();
        assert_eq!(now.size.height, height, "{foot:?}");
        window.strike("x backspace");
        assert_eq!(window.foot().len(), 1, "a change takes the line away");
    }
}

#[tokio::test(start_paused = true)]
async fn a_list_with_no_rows_says_why_and_none_is_not_there() {
    let mut window = with(LINUX, Some(""), false, pending()).await;
    let lines = window.lines();
    assert_eq!(
        lines[6..],
        [
            "Recent searches · 0",
            "(List buckets)",
            "No searches yet: they show here once one has matched something",
            "Enter: open what you type · Tab: sign in",
        ]
    );

    // `--no-history`, and `--no-sign-request`, which leaves nothing to choose.
    let mut window = with(LINUX, None, true, pending()).await;
    assert_eq!(
        window.lines(),
        [
            "Bucket",
            "(Help)",
            "[]",
            "(Open)",
            "no credentials",
            "(Options: endpoint, region, delimiter)",
            "Enter: open what you type · Tab: sign in"
        ]
    );
    window.strike("b enter");
    let attempt = window.begun();
    window.refused(attempt, 2).await;
    assert_eq!(window.foot().len(), 3);
}

/// The sign-in control is as wide as its longest choice, whichever is picked and however
/// wide the window is.
#[tokio::test(start_paused = true)]
async fn the_sign_in_control_is_as_wide_as_its_choices() {
    let width_with = async |profiles: &[&str]| {
        let (mut start, mut probe) = start(true, false, keymap(LINUX), StartViewport::default());
        probe.read(&mut start, "", profiles).await;
        let mut window = window_on(start, probe, LINUX, pending());
        let mut widths = Vec::new();
        for width in [900., 1600.] {
            window.resize(width, 500.);
            widths.push(window.cx.debug_bounds("sign-in").unwrap().size.width);
            window.strike("tab right");
            widths.push(window.cx.debug_bounds("sign-in").unwrap().size.width);
        }
        assert!(widths.iter().all(|width| *width == widths[0]), "{widths:?}");
        widths[0]
    };
    let none = width_with(&[]).await;
    let short = width_with(&["work"]).await;
    let middling = width_with(&["staging-read-only"]).await;
    let long = width_with(&["company-production-administrator-of-everything"]).await;
    assert!(none > px(100.) && none < px(200.), "{none:?}");
    assert!(none <= short && short <= middling, "{short:?} {middling:?}");
    assert_eq!(long, px(200.));
}

/// A tiling system can make the window as small as it likes. The foot stays, and
/// the names are cut and keep to their places.
#[tokio::test(start_paused = true)]
async fn a_small_window_keeps_the_foot_and_the_box() {
    let line = |bucket: &str, glob: &str, at: u32| {
        format!(
            r#"{{"at":"2026-12-24T{at}:02:12Z","bucket":"{bucket}","glob":"{glob}","matches":1204,"end":"failed","sign_in":{{"profile":"company-production-administrator-of-everything"}}}}"#
        )
    };
    let wide = "名前".repeat(60);
    let long = "a-very-long-directory/".repeat(12);
    let log = [
        line("wide", &wide, 10),
        line("long", &long, 11),
        line("control", "a\\tb\\u202ec", 12),
    ]
    .join("\n");
    let mut window = with(LINUX, Some(&log), false, pending()).await;
    window.strike("tab right");
    for (width, height) in [(800., 500.), (420., 240.), (300., 170.), (1600., 1200.)] {
        window.resize(width, height);
        let foot = window.cx.debug_bounds("status").unwrap();
        assert!(foot.bottom() <= px(height), "{foot:?} in {width}x{height}");
        assert!(foot.size.height > px(50.), "{foot:?} in {width}x{height}");
        for part in ["bucket", "open", "sign-in"] {
            let bounds = window.cx.debug_bounds(part).unwrap();
            assert!(bounds.right() <= px(width), "{part} in {width}");
            // The box has what the others leave.
            let shown = bounds.size.width > px(50.);
            assert!(
                shown || (part == "bucket" && width < 400.),
                "{part} in {width}"
            );
            let part = bounds;
            assert_eq!(part.size.height, px(32.));
        }
        let mut at = |part| window.cx.debug_bounds(part).unwrap();
        let (button, control) = (at("open"), at("sign-in"));
        assert!(button.right() <= control.left(), "{button:?} in {width}");
        // A long profile's name doesn't take the row from the bucket's box.
        assert!(control.size.width <= px(200.), "{control:?} in {width}");
        let lines = window.lines();
        for line in &lines {
            assert!(!line.contains(char::is_control), "{line:?}");
        }
        if width >= 800. {
            let row = lines.iter().find(|line| line.starts_with("control/"));
            assert!(row.unwrap().starts_with("control/a\u{FFFD}b\u{FFFD}c"));
        }
    }
    let lines = window.lines();
    assert!(lines.iter().any(|line| line.starts_with("wide/名前")));
    window.resize(60., 100.);
    assert!(window.cx.debug_bounds("open").is_some());
}

// ---------------------------------------------------------------------
// The mouse
// ---------------------------------------------------------------------

/// Each is what a click on it says it is; a row opens at one click, let go on
/// the row that was pressed.
#[tokio::test(start_paused = true)]
async fn a_click_is_on_what_is_under_the_pointer_here() {
    let mut window = choosing().await;
    let access = |window: &mut Choosing| window.shown("sign-in");
    window.click("sign-in");
    assert!(window.is_open("sign-in"));
    window.strike("escape");
    assert_eq!(access(&mut window), "AWS default");
    assert_eq!(window.state(Start::focus), StartFocus::SignIn);
    window.click("bucket");
    assert_eq!(window.state(Start::focus), StartFocus::Box);

    let (goes, logs) = (window.place("search-1"), window.place("search-0"));
    let list = window.cx.debug_bounds("searches-list").unwrap();
    let row = window.cx.debug_bounds("search-1").unwrap();
    assert_eq!((row.left(), row.right()), (list.left(), list.right()));
    window.down(goes, MouseButton::Left);
    window.up(logs, MouseButton::Left);
    window.down(logs, MouseButton::Left);
    window.up(goes, MouseButton::Left);
    window.down(goes, MouseButton::Right);
    window.up(goes, MouseButton::Right);
    assert!(window.attempted().is_none());
    assert_eq!(window.text(), "");

    window.down(goes, MouseButton::Left);
    assert!(window.attempted().is_none());
    window.up(goes, MouseButton::Left);
    let _attempt = window.begun();
    assert_eq!(window.text(), GOES);
    assert_eq!(access(&mut window), "no credentials");
    // The row that was picked shows it, and nothing that is clicked now acts.
    assert!(window.lines()[9].starts_with(&format!("> {GOES}")));
    for part in ["search-0", "sign-in", "bucket"] {
        window.click(part);
        assert!(window.attempted().is_none(), "{part}");
        assert_eq!(window.text(), GOES);
        assert_eq!(window.state(Start::focus), StartFocus::List);
    }
}

/// The button lists the buckets, and Ctrl-L does on every system, a Mac too. The
/// pane has them in place of the searches, and the button brings those back.
#[tokio::test(start_paused = true)]
async fn the_panes_button_is_ctrl_l() {
    for (os, by_key) in [(LINUX, false), (OperatingSystem::Mac, true), (LINUX, true)] {
        let mut window = with(os, Some(LOG), false, pending()).await;
        let change = |window: &mut Choosing, button| match by_key {
            true => window.strike("ctrl-l"),
            false => window.click(button),
        };
        change(&mut window, "list-buckets");
        assert_eq!(window.foot(), ["Listing the buckets…", "Esc: stop"]);
        // It takes nothing now, and the pane has what it had.
        window.click("list-buckets");
        window.click("search-0");
        assert_eq!(window.lines()[6], "Recent searches · 5");
        let asked = window.probe.asked_for_buckets().unwrap();
        asked.answer(&["team", "b\u{1b}[0m", "team/x", "logs"]);
        wait(&mut window.cx, |cx| {
            Seen::of(cx).lines().iter().any(|line| line == "team")
        })
        .await;
        assert_eq!(
            window.lines()[6..],
            [
                "Buckets · 3 · 1 can't be opened",
                "(Recent searches)",
                "b\u{fffd}[0m",
                "logs",
                "team",
                "Enter: open what you type · ↓: buckets · click: open one · Tab: sign in",
            ]
        );
        assert_eq!(Seen::of(&mut window.cx).focused(), "bucket");
        tokio::time::advance(DOUBLE_CLICK).await;
        change(&mut window, "show-searches");
        assert_eq!(window.lines()[6], "Recent searches · 5");
        assert_eq!(Seen::of(&mut window.cx).focused(), "bucket");
        assert!(window.probe.asked_for_buckets().is_none());
    }
}

/// A bucket opens as a search does, and only the one that was pressed: typing puts
/// others under the pointer.
#[tokio::test(start_paused = true)]
async fn a_press_on_a_bucket_is_no_click_on_another() {
    let mut window = choosing().await;
    window.click("list-buckets");
    let asked = window.probe.asked_for_buckets().unwrap();
    asked.answer(&["a1", "a2", "b1"]);
    wait(&mut window.cx, |cx| {
        Seen::of(cx).lines().iter().any(|line| line == "b1")
    })
    .await;
    tokio::time::advance(DOUBLE_CLICK).await;
    let first = window.place("search-0");
    window.down(first, MouseButton::Left);
    window.strike("b");
    assert_eq!(window.lines()[6], "Buckets · 1 of 3");
    let held = Some(MouseButton::Left);
    window
        .cx
        .simulate_mouse_move(first, held, Modifiers::none());
    window.up(first, MouseButton::Left);
    assert!(window.attempted().is_none());
    window.click("search-0");
    let _attempt = window.begun();
    assert_eq!(window.text(), "b1/");
}

/// Open becomes Stop where it is, and a press on the one that is let go on the
/// other is no click, though a click on Stop counts by then.
#[tokio::test(start_paused = true)]
async fn the_button_changes_only_its_word() {
    let mut window = choosing().await;
    window.resize(800., 500.);
    window.strike("b");
    let parts = |window: &mut Choosing, button| {
        let mut at = |name| window.cx.debug_bounds(name).unwrap();
        [at("bucket"), at(button), at("sign-in"), at("searches")]
    };
    let before = parts(&mut window, "open");
    let at = window.place("open");
    window.down(at, MouseButton::Left);
    window.strike("enter");
    let attempt = window.begun();
    assert_eq!(parts(&mut window, "stop"), before);
    assert_eq!(window.lines()[3], "(Stop)");
    tokio::time::advance(DOUBLE_CLICK).await;
    // After a key gpui has nothing under the pointer until it moves, and a
    // release there would be no click on anything.
    let held = Some(MouseButton::Left);
    window.cx.simulate_mouse_move(at, held, Modifiers::none());
    window.cx.run_until_parked();
    window.up(at, MouseButton::Left);
    assert!(window.state(Start::is_connecting));
    window.click("stop");
    assert!(!window.state(Start::is_connecting));
    assert_eq!(window.lines()[3], "(Open)");
    drop(attempt);
}

/// A press that continues a double click does nothing once the page is another
/// one, or its button the other: neither to a word of the pattern, nor when the
/// core would let it stop what the first click began.
#[tokio::test(start_paused = true)]
async fn a_double_click_stays_with_the_page_it_began_on() {
    let pattern = |cx: &mut VisualTestContext| cx.debug_bounds("pattern").unwrap().center();
    let mut window = choosing().await;
    window.strike("b k t / a b");
    window.click("open");
    window.begun().answer(global());
    wait_for(&mut window.cx, "[s3://bkt/ab]").await;
    let at = pattern(&mut window.cx);
    window.click_nth(at, 2);
    window.strike("x");
    wait_for(&mut window.cx, "[s3://bkt/abx]").await;
    // The key was a first one, and the press still isn't.
    window.click_nth(at, 2);
    window.strike("y");
    wait_for(&mut window.cx, "[s3://bkt/abxy]").await;
    window.click_nth(at, 1);
    window.click_nth(at, 2);
    window.strike("z");
    wait_for(&mut window.cx, "[s3://bkt/z]").await;

    let mut window = choosing().await;
    window.strike("b");
    let at = window.place("open");
    window.click_nth(at, 1);
    let _attempt = window.begun();
    window.down_nth(at, 2);
    tokio::time::advance(DOUBLE_CLICK).await;
    window.up(at, MouseButton::Left);
    assert!(window.state(Start::is_connecting));
    window.click_nth(at, 2);
    assert!(window.state(Start::is_connecting));
    // A first press lets no held key through.
    let foot = window.place("status");
    window.click_nth(foot, 1);
    window.hold("escape");
    assert!(window.state(Start::is_connecting));
    window.click_nth(at, 1);
    assert!(!window.state(Start::is_connecting));
}

/// A click that comes as the bucket opens is not on Download or Back, and one that
/// comes as it closes opens nothing.
#[tokio::test(start_paused = true)]
async fn nothing_that_starts_lies_under_the_button() {
    let mut window = choosing().await;
    let (mut limited, _fake) = Harness::limited();
    for searched in [false, true] {
        if searched {
            limited.search("*/x").await;
        }
        assert_eq!(limited.app().limit_box().is_some(), searched);
        for width in [400., 800., 1600.] {
            window.resize(width, 500.);
            limited.act(|cx, _| cx.simulate_resize(size(px(width), px(500.))));
            let button = window.cx.debug_bounds("open").unwrap();
            let download = limited.at("download");
            assert!(
                !button.intersects(&download),
                "{width}: {button:?} {download:?}"
            );
            let back = limited.at("back");
            for starts in ["open", "searches"] {
                let starts = window.cx.debug_bounds(starts).unwrap();
                assert!(!back.intersects(&starts), "{width}: {back:?} {starts:?}");
            }
        }
    }
}

/// The wheel moves the rows and neither the selection nor the keys, while a
/// bucket is being opened too; a key then shows the row before it acts on it.
#[tokio::test(start_paused = true)]
async fn the_wheel_moves_the_rows_alone() {
    let mut window = with(LINUX, Some(&many(100)), false, pending()).await;
    window.resize(800., 500.);
    window.strike("down down");
    assert_eq!(window.at_row(), (1, 0));
    window.wheel("searches-list", 220.);
    assert_eq!(window.at_row(), (1, 10));
    assert_eq!(window.state(Start::focus), StartFocus::List);
    window.strike("enter");
    assert!(window.attempted().is_none(), "it was out of sight");
    assert_eq!(window.at_row(), (1, 1));
    window.strike("enter");
    let _attempt = window.begun();
    window.wheel("searches-list", 220.);
    assert_eq!(window.at_row(), (1, 11));
    window.strike("escape");
    window.wheel("bucket", 220.);
    assert_eq!(window.at_row(), (1, 11));
    window.click("search-12");
    assert_eq!(window.at_row().0, 12);
}

/// Something can happen between the wheel and the next frame, though no key can:
/// gpui draws before it hands one on. The rows stay where the wheel has left them.
#[tokio::test(start_paused = true)]
async fn what_happens_right_after_the_wheel_leaves_the_rows() {
    let mut window = with(LINUX, Some(&many(100)), false, pending()).await;
    window.resize(800., 500.);
    window.strike("down down");
    let position = window.place("searches-list");
    let screen = window.screen();
    window.cx.update(|gpui, cx| {
        let wheel = ScrollEvent {
            position,
            delta: ScrollDelta::Pixels(point(px(0.), px(-220.))),
            ..ScrollEvent::default()
        };
        gpui.dispatch_event(gpui::InputEvent::to_platform_input(wheel), cx);
        screen.update(cx, |screen, cx| screen.send(StartInput::Tick, gpui, cx));
    });
    window.cx.run_until_parked();
    assert_eq!(window.at_row(), (1, 10));
}

/// gpui moves a list that is at its end when its pane grows. Nobody scrolled it,
/// so the core keeps its position, and the same size gives the same view.
#[tokio::test(start_paused = true)]
async fn a_list_that_grows_at_its_end_is_not_scrolled() {
    for scale in [1., 1.25, 1.5] {
        let mut window = with(LINUX, Some(&many(100)), false, pending()).await;
        window.cx.simulate_scale_factor_change(scale);
        window.resize(800., 507.);
        window.strike("down end");
        let (before, top) = (window.at_row(), window.place("search-99"));
        assert_eq!(before.0, 99);
        window.resize(800., 707.);
        assert_eq!(window.at_row(), before, "by {scale}");
        window.resize(800., 507.);
        assert_eq!(window.at_row(), before, "by {scale}");
        let moved = (window.place("search-99").y - top.y).abs();
        assert!(moved < px(0.05), "{moved} by {scale}");
    }
}

/// `n` searches of a bucket, the newest `b/00`.
fn many(n: usize) -> String {
    let line = |i: usize| {
        let (h, m) = (15 - i / 60, 59 - i % 60);
        format!(
            r#"{{"at":"2026-12-24T{h:02}:{m:02}:12Z","bucket":"b","glob":"{i:02}","matches":1,"end":"complete"}}"#
        )
    };
    (0..n).rev().map(line).collect::<Vec<_>>().join("\n")
}

/// The core moves by the rows that are drawn.
#[tokio::test(start_paused = true)]
async fn a_page_is_what_the_list_has_room_for() {
    let mut window = with(LINUX, Some(&many(100)), false, pending()).await;
    let mut seen = Vec::new();
    for (scale, height) in [(1.25, 500.), (2., 700.), (1., 300.)] {
        window.cx.simulate_scale_factor_change(scale);
        window.resize(800., height);
        window.strike("escape down home");
        let list = window.cx.debug_bounds("searches-list").unwrap();
        let row = window.cx.debug_bounds("search-0").unwrap();
        let rows = crate::draw::whole(list.size.height, row.size.height);
        window.strike("pagedown");
        assert_eq!(window.at_row().0, rows - 1, "at {height} by {scale}");
        window.strike("end");
        assert_eq!(window.at_row(), (99, 100 - rows));
        seen.push(rows);
    }
    assert!(seen[1] > seen[0] && seen[0] > seen[2], "{seen:?}");
}

// ---------------------------------------------------------------------
// The box
// ---------------------------------------------------------------------

/// It is the box of the other screens: the system's keys, the mouse, the menu
/// and the clipboard.
#[tokio::test(start_paused = true)]
async fn the_box_is_the_apps_text_box() {
    for os in SYSTEMS {
        let mut window = with(os, Some(LOG), false, pending()).await;
        window.puts("logs/2026/\r\nx y.gz");
        let (paste, copy, cut, undo, home, by_word) = match os {
            OperatingSystem::Mac => (
                "cmd-v",
                "cmd-c",
                "cmd-x",
                "cmd-z",
                "cmd-left",
                "alt-backspace",
            ),
            _ => (
                "ctrl-v",
                "ctrl-c",
                "ctrl-x",
                "ctrl-z",
                "home",
                "ctrl-backspace",
            ),
        };
        window.strike(paste);
        assert_eq!(
            window.text(),
            "logs/2026/x y.gz",
            "{os:?}: a line end is no Enter"
        );
        assert!(window.attempted().is_none());
        window.strike(by_word);
        assert_eq!(window.text(), "logs/2026/x ", "{os:?}");
        window.strike(undo);
        assert_eq!(window.text(), "logs/2026/x y.gz", "{os:?}");
        window.strike(home);
        window.strike("shift-right shift-right");
        window.strike(copy);
        assert_eq!(window.copied().as_deref(), Some("lo"), "{os:?}");
        window.strike(cut);
        assert_eq!(window.text(), "gs/2026/x y.gz", "{os:?}");
        window.strike("ctrl-k");
        assert_eq!(window.copied().as_deref(), Some("gs/2026/x y.gz"), "{os:?}");
        assert_eq!(window.text(), "");
    }

    let mut window = choosing().await;
    window.strike("l o g s / a");
    let at = window.place("bucket");
    let start = window.cx.debug_bounds("bucket").unwrap().left() + px(14.);
    window.click("bucket");
    for (clicks, want) in [(2, "logs"), (3, "logs/a")] {
        let position = point(start, at.y);
        window.cx.simulate_event(MouseDownEvent {
            button: MouseButton::Left,
            position,
            modifiers: Modifiers::none(),
            click_count: clicks,
            first_mouse: false,
        });
        window.cx.simulate_event(MouseUpEvent {
            button: MouseButton::Left,
            position,
            modifiers: Modifiers::none(),
            click_count: clicks,
        });
        window.cx.run_until_parked();
        let selected = window.state(|start| start.text().selected_text());
        assert_eq!(selected.as_deref(), Some(want));
    }
    // The menu, on what is selected: Undo, then Cut.
    window.down(point(start, at.y), MouseButton::Right);
    window.up(point(start, at.y), MouseButton::Right);
    window.strike("down down enter");
    assert_eq!(window.text(), "");
    assert_eq!(window.copied().as_deref(), Some("logs/a"));
}

/// While a bucket is being opened nothing is typed, composed, cut or pasted.
#[tokio::test(start_paused = true)]
async fn nothing_reaches_the_box_while_a_bucket_is_being_opened() {
    let mut window = choosing().await;
    window.puts("theirs");
    window.strike("l o g s ctrl-a shift-end enter");
    let attempt = window.begun();
    assert!(!window.accepts());
    window.strike("x ctrl-v ctrl-x ctrl-c ctrl-k backspace tab enter q");
    window.compose("に");
    let at = window.place("bucket");
    window.down(at, MouseButton::Right);
    window.up(at, MouseButton::Right);
    assert!(!window.has_menu());
    window.strike("down enter");
    assert_eq!(window.text(), "logs");
    assert_eq!(window.copied().as_deref(), Some("theirs"));
    assert!(window.exits.all().is_empty());
    assert!(window.attempted().is_none());
    window.refused(attempt, 2).await;
    assert!(window.accepts());
    // Stop is not among what is covered.
    window.strike("enter");
    let _attempt = window.begun();
    tokio::time::advance(DOUBLE_CLICK).await;
    window.click("stop");
    assert!(!window.state(Start::is_connecting));
    assert_eq!(window.text(), "logs");
    window.strike("x");
    assert_eq!(window.text(), "x", "what was selected still is");
}

/// The menu goes when its box loses the keys, and doesn't keep them.
#[tokio::test(start_paused = true)]
async fn the_boxs_menu_goes_with_its_keys() {
    let mut window = choosing().await;
    window.strike("a");
    let at = window.place("bucket");
    window.down(at, MouseButton::Right);
    window.up(at, MouseButton::Right);
    assert!(window.has_menu());
    let screen = window.screen();
    window.cx.update(|gpui, cx| {
        let to = StartInput::Click(Target::SignIn);
        screen.update(cx, |screen, cx| screen.send(to, gpui, cx));
    });
    window.cx.run_until_parked();
    assert!(!window.has_menu());
    let before = window.lines();
    window.strike("right");
    assert_ne!(window.lines(), before, "the control has the keys");
}

/// Enter's composition is the input method's; what ends one keeps it, and is
/// there when the bucket is asked for.
#[tokio::test(start_paused = true)]
async fn what_is_composed_is_what_opens() {
    for by_click in [None, Some("sign-in"), Some("open")] {
        let mut window = choosing().await;
        window.strike("a");
        window.compose("名前");
        assert_eq!(window.text(), "a");
        if let Some(on) = by_click {
            window.click(on);
        }
        if by_click == Some("sign-in") {
            window.strike("escape escape");
        }
        if by_click != Some("open") {
            window.strike("enter");
        }
        assert_eq!(window.text(), "a名前", "by a click: {by_click:?}");
        assert_eq!(
            window.foot()[0],
            "Connecting to s3://a名前…",
            "by a click: {by_click:?}"
        );
        // The method's answer to being ended comes too late to be typed twice.
        assert!(!window.accepts());
    }

    // A row that is picked has the box's place, and the bucket's own screen is
    // composed in anew.
    let mut window = choosing().await;
    window.compose("名");
    window.click("search-0");
    assert_eq!(window.text(), "logs/2026-*/*.gz");
    let attempt = window.begun();
    attempt.answer(global());
    wait_for(&mut window.cx, "[s3://logs/2026-*/*.gz]").await;
}

// ---------------------------------------------------------------------
// Keys that are held, the bucket that opens, and the end
// ---------------------------------------------------------------------

/// A key that is held while the screen becomes another one does nothing there,
/// until it or another is pressed.
#[tokio::test(start_paused = true)]
async fn a_held_key_stays_with_the_screen_it_was_pressed_on() {
    // Enter opens once, is no second try at the refusal, and doesn't run the
    // search of the bucket that opened again and again.
    let mut window = choosing().await;
    window.strike("l o g s enter");
    let attempt = window.begun();
    for _ in 0..5 {
        assert!(window.hold("enter"));
    }
    assert!(window.attempted().is_none());
    window.refused(attempt, 0).await;
    window.hold("enter");
    assert!(window.attempted().is_none());

    // A letter, over a click that opens a row.
    window.strike("x");
    window.click("search-3");
    let attempt = window.begun();
    window.refused(attempt, 0).await;
    let foot = window.foot();
    assert!(window.hold("x"), "the platform would type it");
    assert_eq!(
        (window.text().as_str(), window.foot()),
        ("team-data/exports/**", foot)
    );

    window.strike("end enter");
    window.begun().answer(global());
    wait_for(&mut window.cx, "[s3://team-data/exports/**]").await;
    assert!(window.hold("x"));
    assert!(window.hold("backspace"));
    let lines = window.lines();
    assert!(
        lines.contains(&"[s3://team-data/exports/**]".to_owned()),
        "{lines:#?}"
    );
    // One that is pressed here repeats here.
    window.strike("backspace");
    window.hold("backspace");
    wait_for(&mut window.cx, "[s3://team-data/exports/]").await;
    assert_eq!(window.exits.all(), []);
}

/// The window goes on as the bucket's own screen: its title, its keys, and what
/// closing it does.
#[tokio::test(start_paused = true)]
async fn the_bucket_that_opens_has_the_window() {
    for os in SYSTEMS {
        let mut window = with(os, Some(LOG), false, pending()).await;
        window.strike("b k t enter");
        window.begun().answer(global());
        wait_for(&mut window.cx, "Type a glob to list s3://bkt/").await;
        let start = window
            .shell
            .read_with(&window.cx, |shell, _| shell.start_screen());
        assert!(start.is_none());
        assert_eq!(
            window.cx.window_title().as_deref(),
            Some("s3://bkt · s3glob")
        );
        window.strike("a b ctrl-a x");
        let typed = if os == OperatingSystem::Windows {
            "x"
        } else {
            "xab"
        };
        wait_for(&mut window.cx, &format!("[s3://bkt/{typed}]")).await;
        assert!(!window.cx.simulate_close());
        wait(&mut window.cx, |cx| cx.windows().is_empty()).await;
        assert_eq!(window.exits.all(), [Exit::Quit]);
    }
}

/// Every way out ends the app at once, in each state of the screen, and with no
/// question.
#[tokio::test(start_paused = true)]
async fn every_way_out_of_the_start_screen_is_at_once() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Way {
        Button,
        Q,
        CmdQ,
        CmdW,
        MenuQuit,
        MenuClose,
        Signal,
    }
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum When {
        Choosing,
        Connecting,
        AtHelper,
        Refused,
        WithTheMenuOpen,
    }
    for when in [
        When::Choosing,
        When::Connecting,
        When::AtHelper,
        When::Refused,
        When::WithTheMenuOpen,
    ] {
        for way in [
            Way::Button,
            Way::Q,
            Way::CmdQ,
            Way::CmdW,
            Way::MenuQuit,
            Way::MenuClose,
            Way::Signal,
        ] {
            if (way, when) == (Way::Q, When::WithTheMenuOpen) {
                // The menu's own, there.
                continue;
            }
            let mac = !matches!(way, Way::Button | Way::Q | Way::Signal);
            let os = if mac { OperatingSystem::Mac } else { LINUX };
            let (signal, came) = oneshot::channel();
            let stopped = came.map(|signal| signal.expect("the test sends one"));
            let mut window = with(os, Some(LOG), false, stopped).await;
            // On the button, since `q` is a letter in the box and Enter opens a
            // list from the sign-in.
            window.strike("l tab tab tab");
            let mut helper = None;
            match when {
                When::Choosing => {}
                When::Connecting => window.strike("enter"),
                When::AtHelper => {
                    window.strike("enter");
                    helper = Some(window.begun().at_helper());
                    window.cx.run_until_parked();
                }
                When::Refused => {
                    window.strike("enter");
                    let attempt = window.begun();
                    window.refused(attempt, 0).await;
                    window.strike("tab");
                }
                When::WithTheMenuOpen => {
                    let at = window.place("bucket");
                    window.down(at, MouseButton::Right);
                    window.up(at, MouseButton::Right);
                }
            }
            assert_eq!(window.exits.all(), []);
            let mut want = Exit::Quit;
            match way {
                Way::Button => assert!(!window.cx.simulate_close()),
                Way::Q => window.strike("q"),
                Way::CmdQ => window.strike("cmd-q"),
                Way::CmdW => window.strike("cmd-w"),
                Way::MenuQuit => window
                    .cx
                    .update(|_, cx| cx.defer(|cx| cx.dispatch_action(&Quit))),
                Way::MenuClose => window
                    .cx
                    .update(|_, cx| cx.defer(|cx| cx.dispatch_action(&Close))),
                Way::Signal => {
                    signal.send(StopSignal::Terminate).unwrap();
                    want = Exit::Stopped(StopSignal::Terminate);
                }
            }
            window.cx.run_until_parked();
            assert_eq!(window.exits.all(), [want], "{way:?} {when:?}");
            drop(helper);
        }
    }
}

/// What the core waits for wakes the window's loop by itself: the log, the
/// answer and the seconds.
#[test]
fn the_start_screens_loop_is_woken() {
    let runtime = Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("queries.jsonl");
    std::fs::write(&log, LOG.trim_start()).unwrap();
    let (host, exits) = host(runtime.handle().clone());
    let mut cx = TestAppContext::single();
    cx.executor().allow_parking();
    on(&mut cx, LINUX);
    cx.update(gpui_component::init);
    // An option of the person's that nothing can be sent with, so nothing is.
    let opts = GuiOpts::parse_from(["s3glob-gui", "--no-sign-request"]).global;
    let retrier = s3glob::connect::new_retrier(&opts).unwrap();
    let asked = crate::shell::Asked {
        pattern: None,
        opts,
        retrier,
    };
    let window = cx.add_window(|window, cx| {
        let shell = cx.new(|cx| Shell::new(asked, Some(log), pending(), host, window, cx));
        Root::new(shell, window, cx)
    });
    let mut cx = VisualTestContext::from_window(window.into(), &cx);
    read_aloud(&mut cx);
    see(&mut cx, "Recent searches · 5");
    assert_eq!(Seen::of(&mut cx).lines()[4], "no credentials");
    // The name is one that the SDK refuses, so nothing is sent.
    for stroke in "arn:aws:s3:::b".chars() {
        press(&mut cx, KeyCode::Char(stroke));
    }
    press(&mut cx, KeyCode::Enter);
    see(&mut cx, "“arn:aws:s3:::b” is not a bucket s3glob can open");
    assert_eq!(exits.all(), []);
    assert!(!cx.simulate_close());
    assert_eq!(exits.all(), [Exit::Quit]);
}

/// Keymaps are by the system, and none is a terminal's: the core would ask for
/// one that isn't there.
#[test]
fn no_window_has_a_terminals_keys() {
    for os in SYSTEMS {
        assert_ne!(keymap(os), Keymap::Terminal);
    }
}
