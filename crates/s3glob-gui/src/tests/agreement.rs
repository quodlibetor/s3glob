//! This app's side of `app::agreement`: a key is the event that a platform sends
//! for it. The facts are read from the last frame: where the keys are, the
//! carets, what is selected and the marks from the painted rectangles, and the
//! words from the accessibility tree and the text boxes' painted lines.

use gpui::Hsla;
use s3glob::app::agreement::{
    At, BUCKET_NOW, Differs, Does, Drawn, Facts, Says, Shows, Text, Which, agrees, hints_in,
    options_value, shows_every_character, still_differ, value,
};
use s3glob::app::driver::Viewport;
use s3glob::app::input::KeyClass as K;
use s3glob::app::line_edit::Keymap;
use s3glob::app::start::{Field as Setting, Start, StartBox, StartFocus, StartViewport};
use s3glob::app::state::BoxId;
use s3glob::app::status;
use s3glob::app::testing::{START_NOW, at, start};
use s3glob::session::ListedAt;

use super::text::SYSTEMS;
use super::*;
use crate::draw::Telling;
use crate::fit::Measure;
use crate::start::StartScreen;
use crate::text_box::TextBox;

/// Wide enough that no line is cut, and too low for all the rows of the states
/// that scroll.
const SIZE: (f32, f32) = (2400., 330.);

/// Low enough that the searches scroll.
const START_SIZE: (f32, f32) = (2400., 268.);

/// How many of a list's rows are looked for: more than there are.
const ROWS: usize = 64;

struct Told(u64);

impl Clock for Told {
    fn now(&self) -> ListedAt {
        at(self.0)
    }
}

/// A rectangle of the last frame, in the window's pixels.
struct Painted {
    bounds: Bounds<Pixels>,
    ground: Option<Hsla>,
    edge: Option<Hsla>,
}

/// A row's name in a frame, for each that a list can have.
type Names = Vec<&'static str>;

fn names(kind: &str) -> Names {
    let name = |i| &*format!("{kind}-{i}").leak();
    (0..ROWS).map(name).collect()
}

struct Frame<'a> {
    cx: &'a mut VisualTestContext,
    seen: Seen,
    painted: Vec<Painted>,
    colors: Telling,
}

impl<'a> Frame<'a> {
    fn of(cx: &'a mut VisualTestContext) -> Self {
        let seen = Seen::of(cx);
        let (painted, colors) = cx.update(|window, cx| {
            let scale = window.scale_factor();
            let quads = window.painted_quads().into_iter();
            let painted = quads.map(|quad| Painted {
                bounds: quad.bounds.map(|at| px(at.as_f32() / scale)),
                ground: quad.background.as_solid(),
                edge: (quad.border_widths.left.as_f32() > 0.).then_some(quad.border_color),
            });
            (painted.collect(), Telling::new(cx))
        });
        Frame {
            cx,
            seen,
            painted,
            colors,
        }
    }

    fn bounds(&mut self, name: &'static str) -> Option<Bounds<Pixels>> {
        self.cx.debug_bounds(name)
    }

    /// Whether `name` is there with the edge that says it has the keys.
    fn is_framed(&mut self, name: &'static str) -> bool {
        let Some(bounds) = self.bounds(name) else {
            return false;
        };
        let accent = self.colors.accent;
        let mut frames = self.painted.iter().filter(|it| same(it.bounds, bounds));
        frames.any(|it| it.edge == Some(accent))
    }

    /// Whether `name` is on the ground of what is selected.
    fn is_selected(&mut self, name: &'static str) -> bool {
        let Some(bounds) = self.bounds(name) else {
            return false;
        };
        let selected = self.colors.selected;
        let mut grounds = self.painted.iter().filter(|it| same(it.bounds, bounds));
        grounds.any(|it| it.ground == Some(selected))
    }

    /// The rectangles of this colour that are inside `bounds`.
    fn inside(&self, bounds: Bounds<Pixels>, ground: Hsla) -> Vec<Bounds<Pixels>> {
        let inside = |it: &&Painted| {
            let whole = bounds.left() <= it.bounds.left() && it.bounds.right() <= bounds.right();
            let whole = whole && bounds.top() <= it.bounds.top();
            whole && it.bounds.bottom() <= bounds.bottom() && it.ground == Some(ground)
        };
        self.painted
            .iter()
            .filter(inside)
            .map(|it| it.bounds)
            .collect()
    }

    fn node(&self, name: &str) -> Option<&Value> {
        let nodes = self.seen.0["nodes"].as_object().unwrap();
        nodes.values().find(|node| id_of(node) == Some(name))
    }

    /// The text of the box framed by `name`, if that is there.
    fn text(&mut self, name: &'static str, text_box: &Entity<TextBox>) -> Option<Text> {
        let bounds = self.bounds(name)?;
        let line = text_box.read_with(self.cx, |text_box, _| text_box.drawn_text());
        let value = line.unwrap();
        let of_reader = self.node(name).unwrap()["aria"]["value"].as_str();
        assert_eq!(of_reader.unwrap_or_default(), value);
        // The character whose left edge is nearest: `x` is one of them.
        let edges: Vec<Pixels> = text_box.read_with(self.cx, |text_box, _| {
            let ats = 0..=value.chars().count();
            ats.map(|at| text_box.x_of(at).unwrap()).collect()
        });
        let at = |x: Pixels| {
            let mut edges = edges.iter();
            let at = edges.position(|edge| (*edge - x).abs() < px(1.));
            at.unwrap_or_else(|| panic!("no character of {name} begins at {x:?}"))
        };
        let caret = self.inside(bounds, self.colors.accent);
        assert!(caret.len() < 2, "{name} has more than one caret");
        let ground = match caret[..] {
            [] => self.colors.left_selected,
            _ => self.colors.selected,
        };
        let ground = self.inside(bounds, ground);
        assert!(ground.len() < 2, "{name} has more than one selection");
        let cursor = caret.first().map(|it| at(it.left()));
        let selected = ground.first().map(|it| at(it.left())..at(it.right()));
        Some(Text {
            value,
            cursor,
            selected: selected.unwrap_or(0..0),
        })
    }

    /// The text named `part` of each row in view of `list`, with its number.
    fn rows(&mut self, list: &str, names: &Names, part: &str) -> Vec<(usize, String)> {
        let shown = |cx: &mut VisualTestContext, name| cx.debug_bounds(name).is_some();
        let shown: Vec<usize> = (0..ROWS)
            .filter(|index| shown(self.cx, names[*index]))
            .collect();
        let mut words = Vec::new();
        if let Some(node) = self.node(list) {
            self.add_words(node, part, &mut words);
        }
        assert_eq!(shown.len(), words.len(), "{list}: {words:?}");
        shown.into_iter().zip(words).collect()
    }

    fn add_words(&self, node: &Value, part: &str, words: &mut Vec<String>) {
        if id_of(node) == Some(part) {
            words.push(node["aria"]["value"].as_str().unwrap().to_owned());
        }
        for child in self.seen.children(node) {
            self.add_words(child, part, words);
        }
    }

    fn labels_in(&self, name: &str) -> Vec<String> {
        match self.node(name) {
            Some(_) => self.seen.lines_in(name),
            None => Vec::new(),
        }
    }

    /// The controls of `all` that are framed as having the keys, and that a
    /// screen reader is told so of.
    fn keys(&mut self, all: &[(&'static str, At)]) -> Vec<At> {
        let framed = all.iter().filter(|(name, _)| self.is_framed(name));
        let framed: Vec<(&str, At)> = framed.copied().collect();
        if let [(name, _)] = framed[..] {
            assert_eq!(self.seen.focused(), name);
        }
        framed.into_iter().map(|(_, at)| at).collect()
    }
}

/// Whether they are the same to a device pixel.
fn same(a: Bounds<Pixels>, b: Bounds<Pixels>) -> bool {
    let near = |a: Pixels, b: Pixels| (a - b).abs() < px(1.);
    let corners = near(a.left(), b.left()) && near(a.top(), b.top());
    corners && near(a.right(), b.right()) && near(a.bottom(), b.bottom())
}

/// The words of a value, which are between arrows if those change it.
fn value_of(labels: &[String]) -> String {
    match labels {
        [previous, words, next] if previous == "‹" && next == "›" => value(words, true),
        [words] => value(words, false),
        _ => panic!("{labels:?} is no value"),
    }
}

/// The lines of the status line, or the start screen's foot, between the first
/// `skip` and the hints.
fn said_in(frame: &Frame<'_>, skip: usize) -> (Vec<String>, Vec<String>) {
    let mut lines = frame.labels_in("status");
    let hints = lines.pop().unwrap();
    (lines.split_off(skip), hints_in(&hints))
}

struct BucketWindow {
    cx: VisualTestContext,
    screen: Entity<Screen<Parked>>,
}

struct StartWindow {
    cx: VisualTestContext,
    shell: Entity<Shell>,
    exits: Exits,
}

/// A window for each screen, which goes on from case to case until it closes.
struct Gui {
    os: OperatingSystem,
    bucket: Option<BucketWindow>,
    start: Option<StartWindow>,
    results: Names,
    marks: Names,
    entries: Names,
    searches: Names,
}

impl Gui {
    fn new(os: OperatingSystem) -> Self {
        SYSTEM.set(os);
        Gui {
            os,
            bucket: Some(bucket_window()),
            start: Some(start_window(os)),
            results: names("result"),
            marks: names("mark"),
            entries: names("entry"),
            searches: names("search"),
        }
    }

    fn bucket_facts(&self, window: &mut BucketWindow) -> Facts {
        let BucketWindow { cx, screen } = window;
        let boxes = [BoxId::Pattern, BoxId::Limit, BoxId::To];
        let boxes = boxes.map(|id| screen.read_with(cx, |screen, _| screen.text_box_of(id)));
        let mut frame = Frame::of(cx);
        let is_open = frame.bounds("sheet").is_some();
        let mut keys = frame.keys(&[
            ("pattern", At::Control(Focus::Pattern)),
            ("limit", At::Control(Focus::Limit)),
            ("download", At::Control(Focus::Download)),
            ("results", At::Control(Focus::Results)),
            ("history", At::Control(Focus::History)),
            ("to", At::Field(Field::To)),
        ]);
        let mut values = Vec::new();
        for field in Field::ALL.into_iter().filter(|_| is_open) {
            let has_keys = frame.is_selected(field.label());
            if field == Field::To {
                assert_eq!(has_keys, keys.contains(&At::Field(field)));
                continue;
            }
            if has_keys {
                keys.push(At::Field(field));
            }
            let row = frame.node(field.label()).unwrap();
            let mut labels = Vec::new();
            for child in frame.seen.children(row) {
                frame.seen.add_lines(child, &mut labels);
            }
            values.push((At::Field(field), value_of(&labels)));
        }
        let texts = [
            ("pattern", At::Control(Focus::Pattern)),
            ("limit", At::Control(Focus::Limit)),
            ("to", At::Field(Field::To)),
        ];
        let texts = texts.into_iter().zip(&boxes);
        let texts = texts.filter_map(|((name, at), it)| Some((at, frame.text(name, it)?)));
        let texts = texts.collect();
        let mut selected = Vec::new();
        let mut marked = Vec::new();
        for (index, key) in frame.rows("results", &self.results, "key") {
            if frame.is_selected(self.results[index]) {
                selected.push((At::Control(Focus::Results), key.clone()));
            }
            let mark = frame.bounds(self.marks[index]).unwrap();
            if !frame.inside(mark, frame.colors.accent).is_empty() {
                marked.push(key);
            }
        }
        for (index, glob) in frame.rows("history", &self.entries, "glob") {
            if frame.is_selected(self.entries[index]) {
                selected.push((At::Control(Focus::History), glob));
            }
        }
        // The first is the bucket's name.
        let (mut said, hints) = said_in(&frame, 1);
        let beside = said.split_off(1).concat().trim().to_owned();
        Facts {
            keys,
            texts,
            selected,
            marked,
            values,
            said,
            beside,
            hints,
        }
    }

    fn start_facts(&self, window: &mut StartWindow) -> Facts {
        let screen = window.screen();
        let cx = &mut window.cx;
        let boxes = [
            ("bucket", BUCKET, StartBox::Bucket),
            ("endpoint", ENDPOINT, StartBox::Endpoint),
            ("region", REGION, StartBox::Region),
            ("delimiter", DELIMITER, StartBox::Delimiter),
        ];
        let boxes = boxes.map(|(name, at, id)| {
            (
                name,
                at,
                screen.read_with(cx, |screen, _| screen.the_box(id)),
            )
        });
        let mut frame = Frame::of(cx);
        let button = At::Start(StartFocus::Button);
        let sign_in = At::Start(StartFocus::SignIn);
        let list = At::Start(StartFocus::List);
        let keys = frame.keys(&[
            ("bucket", BUCKET),
            ("open", button),
            ("stop", button),
            ("sign-in", sign_in),
            ("options", OPTIONS),
            ("endpoint", ENDPOINT),
            ("region", REGION),
            ("bucket-in", BUCKET_IN),
            ("delimiter", DELIMITER),
            ("cross-delim", CROSS_DELIM),
            ("searches", list),
        ]);
        let actions = ["open", "stop"].into_iter().filter_map(|id| {
            let label = frame.node(id)?["aria"]["label"].as_str().unwrap();
            Some((button, label.to_owned()))
        });
        let mut values: Vec<(At, String)> = actions.collect();
        let access = frame.labels_in("access").concat();
        let arrows = frame.node("previous").is_some();
        assert_eq!(arrows, frame.node("next").is_some());
        values.push((sign_in, value(&access, arrows)));
        let options = &frame.node("options").unwrap()["aria"];
        let shown = options["expanded"] == true;
        let words = options["label"].as_str().unwrap();
        let words = words.strip_prefix(status::OPTIONS).unwrap();
        values.push((
            OPTIONS,
            options_value(words.trim_start_matches(": "), shown),
        ));
        for (id, at) in [("bucket-in", BUCKET_IN), ("cross-delim", CROSS_DELIM)] {
            if frame.bounds(id).is_none() {
                continue;
            }
            let words = frame.labels_in(id);
            let [previous, words, next] = &words[..] else {
                panic!("{words:?}");
            };
            assert_eq!([previous, next], ["(Previous)", "(Next)"]);
            values.push((at, value(words, true)));
        }
        let texts = boxes.iter();
        let texts = texts.filter_map(|(name, at, it)| Some((*at, frame.text(name, it)?)));
        let texts = texts.collect();
        let mut selected = Vec::new();
        for (index, search) in frame.rows("searches", &self.searches, "glob") {
            if frame.is_selected(self.searches[index]) {
                selected.push((list, search));
            }
        }
        let (said, hints) = said_in(&frame, 0);
        Facts {
            keys,
            texts,
            selected,
            marked: Vec::new(),
            values,
            said,
            beside: String::new(),
            hints,
        }
    }

    /// Press `key` as the platform has it.
    fn strike(cx: &mut VisualTestContext, key: Key) {
        let window = cx.window_handle();
        cx.dispatch_keystroke(window, stroke_of(key));
    }
}

fn sized(cx: &mut VisualTestContext, (width, height): (f32, f32)) {
    read_aloud(cx);
    cx.simulate_resize(size(px(width), px(height)));
    cx.run_until_parked();
}

fn bucket_window() -> BucketWindow {
    let (source, _reached, _release) = Parked::new(&FakeKeyspace::new([""; 0], 1), |_, _| false);
    let clock: Arc<dyn Clock> = Arc::new(Told(BUCKET_NOW));
    let cache = Arc::new(Cache::new(source, Arc::clone(&clock)));
    let (options, policy) = (glob_options(1), ErrorPolicy::KeepGoing);
    let config = testing::config(&cache, &FakeS3::default(), "", "", options, policy, None);
    let (host, _exits) = host(Handle::current());
    let (mut cx, screen) = open(config, clock, host, Feed::ByHand);
    sized(&mut cx, SIZE);
    BucketWindow { cx, screen }
}

fn start_window(os: OperatingSystem) -> StartWindow {
    let (start, _probe) = start(true, false, keymap(os), StartViewport::default());
    let (host, exits) = host(Handle::current());
    let mut cx = TestAppContext::single();
    cx.executor().allow_parking();
    on(&mut cx, os);
    cx.update(gpui_component::init);
    let mut opened = None;
    let window = cx.add_window(|window, cx| {
        let clock = Arc::new(Told(START_NOW));
        let shell = cx.new(|cx| Shell::choosing(start, clock, pending(), host, window, cx));
        opened = Some(shell.clone());
        Root::new(shell, window, cx)
    });
    let mut cx = VisualTestContext::from_window(window.into(), &cx);
    sized(&mut cx, START_SIZE);
    StartWindow {
        cx,
        shell: opened.unwrap(),
        exits,
    }
}

impl StartWindow {
    fn screen(&self) -> Entity<StartScreen> {
        let screen = self
            .shell
            .read_with(&self.cx, |shell, _| shell.start_screen());
        screen.unwrap()
    }
}

impl Shows for Gui {
    fn keymap(&self) -> Keymap {
        keymap(self.os)
    }

    fn viewport(&self) -> Viewport {
        let BucketWindow { cx, screen } = self.bucket.as_ref().unwrap();
        screen.read_with(cx, |screen, _| screen.viewport())
    }

    /// Its foot has room for every message.
    fn start_viewport(&self, _: &Start) -> StartViewport {
        let window = self.start.as_ref().unwrap();
        let screen = window.screen();
        screen.read_with(&window.cx, |screen, _| screen.room_for())
    }

    fn press(&mut self, driver: Driver<Parked>, key: Key) -> Drawn {
        let mut window = self.bucket.take().unwrap();
        let BucketWindow { cx, screen } = &mut window;
        let shown = screen.clone();
        cx.update(|window, cx| {
            shown.update(cx, |screen, cx| screen.show(driver, window, cx));
        });
        cx.run_until_parked();
        Self::strike(cx, key);
        if screen.read_with(cx, |screen, _| screen.is_ending()) {
            self.bucket = Some(bucket_window());
            return Drawn::Ended;
        }
        let facts = self.bucket_facts(&mut window);
        self.bucket = Some(window);
        Drawn::Screen(Box::new(facts))
    }

    fn press_at_start(&mut self, start: Start, key: Key) -> Drawn {
        let mut window = self.start.take().unwrap();
        let screen = window.screen();
        window.cx.update(|window, cx| {
            screen.update(cx, |screen, cx| screen.show(start, window, cx));
        });
        window.cx.run_until_parked();
        Self::strike(&mut window.cx, key);
        if !window.exits.all().is_empty() {
            self.start = Some(start_window(self.os));
            return Drawn::Ended;
        }
        let facts = self.start_facts(&mut window);
        self.start = Some(window);
        Drawn::Screen(Box::new(facts))
    }
}

// ---------------------------------------------------------------------
// What differs, and why
// ---------------------------------------------------------------------

const PATTERN: At = At::Control(Focus::Pattern);
const LIMIT: At = At::Control(Focus::Limit);
const DOWNLOAD: At = At::Control(Focus::Download);
const RESULTS: At = At::Control(Focus::Results);
const HISTORY: At = At::Control(Focus::History);
const TO: At = At::Field(Field::To);
const BUCKET: At = At::Start(StartFocus::Box);
const OPTIONS: At = At::Start(StartFocus::Options);
const ENDPOINT: At = At::Start(StartFocus::Field(Setting::Endpoint));
const REGION: At = At::Start(StartFocus::Field(Setting::Region));
const BUCKET_IN: At = At::Start(StartFocus::Field(Setting::BucketIn));
const DELIMITER: At = At::Start(StartFocus::Field(Setting::Delimiter));
const CROSS_DELIM: At = At::Start(StartFocus::Field(Setting::CrossDelim));

const EVERYWHERE: &[At] = &[
    PATTERN,
    LIMIT,
    DOWNLOAD,
    RESULTS,
    HISTORY,
    At::Field(Field::What),
    TO,
    At::Field(Field::Paths),
    At::Field(Field::Flatten),
    BUCKET,
    At::Start(StartFocus::Button),
    At::Start(StartFocus::SignIn),
    OPTIONS,
    ENDPOINT,
    REGION,
    BUCKET_IN,
    DELIMITER,
    CROSS_DELIM,
    At::Start(StartFocus::List),
];

// Rows of ARCHITECTURE.md § What differs in the GUI.
const CTRL_C: &str = "Ctrl-C";
const IN_A_BOX: &str = "Keys in a text box";
const TO_OPENS: &str = "To, when the sheet opens";
const LEAVES: &str = "Down, Right and Left that leave a text box";
const ASKED: &str = "The clipboard's keys while a question is up or a mark was refused";
const CMD: &str = "A letter with Cmd, on macOS";
const START_SAYS: &str = "What the start screen says";

/// What every system's app does in another way than a terminal's.
const DIFFERS: &[Differs] = &[
    Differs {
        row: CTRL_C,
        at: EVERYWHERE,
        classes: &[K::CtrlC],
        does: Does::Nothing,
    },
    Differs {
        row: IN_A_BOX,
        at: &[PATTERN, LIMIT, BUCKET],
        classes: &[K::Up, K::ShiftUp],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[PATTERN, LIMIT, BUCKET],
        classes: &[K::CtrlRight, K::CtrlDown, K::ShiftDown],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[LIMIT],
        classes: &[K::CtrlLeft],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[TO],
        classes: &[K::CtrlDown, K::ShiftDown, K::ShiftUp],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: IN_A_BOX,
        at: &[ENDPOINT, REGION, DELIMITER],
        classes: &[K::ShiftUp],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[ENDPOINT, REGION],
        classes: &[K::CtrlRight],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[ENDPOINT, REGION, DELIMITER],
        classes: &[K::CtrlDown, K::ShiftDown],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: LEAVES,
        at: &[ENDPOINT],
        classes: &[K::CtrlLeft],
        does: Does::ByItsKeymap,
    },
    Differs {
        row: TO_OPENS,
        at: &[TO],
        classes: &[K::Left, K::Backspace],
        does: Does::ByItsKeymap,
    },
];

/// Where Ctrl is the clipboard's.
const ON_WINDOWS_AND_LINUX: &[Differs] = &[
    Differs {
        row: IN_A_BOX,
        at: &[TO, DELIMITER],
        classes: &[K::CtrlChar],
        does: Does::Cuts,
    },
    Differs {
        row: ASKED,
        at: &[DOWNLOAD, RESULTS, HISTORY],
        classes: &[K::CtrlChar],
        does: Does::Cuts,
    },
];

const ON_A_MAC: &[Differs] = &[
    Differs {
        row: IN_A_BOX,
        at: &[PATTERN, TO],
        classes: &[K::CtrlLeft],
        does: Does::ByItsKeymap,
    },
    // The example is Cmd-Q. Where `q` quits too, the two do the same.
    Differs {
        row: CMD,
        at: &[
            PATTERN,
            DOWNLOAD,
            RESULTS,
            HISTORY,
            At::Field(Field::What),
            TO,
            At::Field(Field::Paths),
            At::Field(Field::Flatten),
            BUCKET,
            ENDPOINT,
            REGION,
            DELIMITER,
        ],
        classes: &[K::SuperChar],
        does: Does::Closes,
    },
];

const SAYS: &[Says] = &[
    Says {
        row: CTRL_C,
        at: &[PATTERN, BUCKET, ENDPOINT, REGION, DELIMITER],
        terminal: "Ctrl-C quit",
        unless_helped: false,
        app: "",
    },
    Says {
        row: START_SAYS,
        at: &[BUCKET],
        terminal: "↓: recent",
        unless_helped: true,
        app: "↓: recent · click: open one",
    },
    Says {
        row: START_SAYS,
        at: &[BUCKET_IN, CROSS_DELIM],
        terminal: "Esc: back",
        unless_helped: false,
        app: "Esc: back · q quit",
    },
];

fn differs_on(os: OperatingSystem) -> Vec<Differs> {
    let own = match os {
        OperatingSystem::Mac => ON_A_MAC,
        _ => ON_WINDOWS_AND_LINUX,
    };
    [DIFFERS, own].concat()
}

const MOUSE: &str = "no case has a mouse: `tests/mouse.rs` and `tests/start.rs` have it";
const CLIPBOARD: &str = "the clipboard isn't on the screen: `tests/menu.rs` has it";
const HELD: &str = "every key of a case is pressed once: `tests.rs` and `tests/start.rs` hold them";
const LISTS: &str = "each app's own: the core says which rows are in view, and here nothing is cut";

/// The rows of the table that no case can show, and why.
const UNSEEN: &[(&str, &str)] = &[
    ("A copied key with a character that isn't drawn", CLIPBOARD),
    (
        "A dead key, on Windows",
        "the platform composes it, and it is no `Key`: `tests/text.rs` has it",
    ),
    ("`C-k` in a text box", CLIPBOARD),
    (
        "Closing the window",
        "a terminal has nothing to compare it with, but for a Mac's Cmd-Q above",
    ),
    ("A held key while a question is up", HELD),
    ("A key held as the start screen becomes another", HELD),
    ("A row of the start screen under the mouse", MOUSE),
    ("A click on the start screen's button", MOUSE),
    (
        "The second press of a double click that opened a bucket",
        MOUSE,
    ),
    ("Selecting result text with the mouse", MOUSE),
    ("A click in a text box", MOUSE),
    ("Pasting", CLIPBOARD),
    (
        "Keys only a terminal has (Meta apart from Alt)",
        "gpui has no such key to send",
    ),
    (
        "What To starts as",
        "a case's app is started by nothing: `launch.rs` and `tests.rs` have it",
    ),
    ("More rows than fit", LISTS),
    ("A key too long for its pane", LISTS),
    ("The mouse under an open sheet", MOUSE),
];

// ---------------------------------------------------------------------
// The runs
// ---------------------------------------------------------------------

async fn agree(which: Which, os: OperatingSystem) {
    let dir = TempDir::new().unwrap();
    let differs = differs_on(os);
    agrees(&mut Gui::new(os), dir.path(), which, &differs, SAYS).await;
}

#[tokio::test(start_paused = true)]
async fn the_results_show_what_the_core_has_after_every_key() {
    agree(Which::Results, OperatingSystem::Linux).await;
}

#[tokio::test(start_paused = true)]
async fn a_search_shows_what_the_core_has_after_every_key() {
    agree(Which::Search, OperatingSystem::Linux).await;
}

#[tokio::test(start_paused = true)]
async fn a_download_shows_what_the_core_has_after_every_key() {
    agree(Which::Download, OperatingSystem::Linux).await;
}

#[tokio::test(start_paused = true)]
async fn the_start_screen_shows_what_the_core_has_after_every_key() {
    agree(Which::Start, OperatingSystem::Linux).await;
}

#[tokio::test(start_paused = true)]
async fn a_macs_keys_do_what_the_core_has_for_them() {
    agree(Which::OfKeys, OperatingSystem::Mac).await;
}

#[tokio::test(start_paused = true)]
async fn the_keys_on_windows_do_what_the_core_has_for_them() {
    agree(Which::OfKeys, OperatingSystem::Windows).await;
}

/// The lists here are ARCHITECTURE.md § What differs in the GUI, row for row: a
/// row is one that the cases show, or one of [`UNSEEN`].
#[test]
fn the_lists_are_the_table() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../ARCHITECTURE.md");
    // Git checks it out with CRLF on Windows.
    let text = std::fs::read_to_string(path).unwrap().replace("\r\n", "\n");
    let (_, table) = text.split_once("#### What differs in the GUI\n").unwrap();
    let rows = table.lines().skip_while(|line| !line.starts_with('|'));
    let rows = rows.take_while(|line| line.starts_with('|')).skip(2);
    let mut rows: Vec<&str> = rows
        .map(|row| row.split('|').nth(1).unwrap().trim())
        .collect();
    let shown = SYSTEMS.into_iter().flat_map(differs_on).map(|it| it.row);
    let mut shown: Vec<&str> = shown.chain(SAYS.iter().map(|it| it.row)).collect();
    shown.sort_unstable();
    shown.dedup();
    let mut listed: Vec<&str> = UNSEEN.iter().map(|(row, _)| *row).chain(shown).collect();
    rows.sort_unstable();
    listed.sort_unstable();
    assert_eq!(listed, rows);
}

#[test]
fn a_cut_line_shows_every_character() {
    let mut cx = TestAppContext::single();
    let cx = cx.add_empty_window();
    cx.update(|window, _| {
        shows_every_character(&Measure {
            text_system: window.text_system().clone(),
            font: gpui::font("Zed Sans"),
            size: px(13.),
        });
    });
}

/// So the lists can only shrink to what is true.
#[tokio::test(start_paused = true)]
async fn everything_listed_still_differs() {
    let dir = TempDir::new().unwrap();
    for os in SYSTEMS {
        still_differ(&Gui::new(os), dir.path(), &differs_on(os), SAYS).await;
    }
}
