//! A text box against a plain model of one, over random steps: a string, two
//! positions, the states to undo to, a kill buffer and a clipboard. The model has its own
//! rules, written from ARCHITECTURE.md § *Selection, undo and the kill
//! buffer*, and shares none of `LineBox`'s code.

use gpui::MouseButton;
use proptest::prelude::*;
use s3glob::app::line_edit::word_at;
use s3glob::app::state::BoxId;
use s3glob::proptest_support;
use unicode_segmentation::UnicodeSegmentation as _;

use super::text::{LEFT, boxes};
use super::*;
use crate::text_box::TextBox;

/// One thing that a person or their platform does.
#[derive(Debug, Clone)]
enum Do {
    Strike(&'static str),
    Write(char),
    Compose(&'static str),
    /// `""` cancels what is composed.
    Commit(&'static str),
    Unmark,
    Frame,
    /// With so many clicks, Shift or not, on one place and over to another:
    /// shares of the text.
    Drag(usize, bool, f32, f32),
    /// The same, and the release isn't heard: what comes next meets a drag
    /// that goes on.
    Hold(usize, bool, f32, f32),
    /// The mouse goes to a place, with its button down or not.
    Move(f32, bool),
    /// Open the menu, there or by its key.
    Menu(Option<f32>, Option<&'static str>),
    /// The window loses the keys and gets them back.
    LeaveWindow,
    /// A press where there is nothing.
    PressElsewhere,
    /// The keys go to another control, and back by a key or by a press there.
    Focus(Option<f32>),
    /// The sheet opens over the box and closes, with presses on the box between.
    /// To's own closes and opens, which makes a new box.
    Sheet,
    /// The history's selected search goes into the pattern.
    Pick,
    /// Something else changes the state, and no text.
    Arrives,
}

const KEYS: &[&str] = &[
    "left",
    "right",
    "home",
    "end",
    "shift-left",
    "shift-right",
    "shift-home",
    "shift-end",
    "backspace",
    "delete",
    "ctrl-k",
    "ctrl-u",
    "ctrl-y",
    "ctrl-/",
    "ctrl-z",
    "ctrl-shift-z",
    "ctrl-c",
    "ctrl-x",
    "ctrl-v",
    "f5",
];

/// What is done with an open menu. `None` closes it.
const ITEMS: &[Option<&str>] = &[
    None,
    Some("Undo"),
    Some("Redo"),
    Some("Cut"),
    Some("Copy"),
    Some("Paste"),
    Some("Select all"),
];

/// How far along a box.
fn share() -> impl Strategy<Value = f32> {
    0f32..=1.
}

/// Steps in any order. Some come in threes, since a release that never came
/// shows only when the mouse then moves twice.
fn steps() -> impl Strategy<Value = Vec<Do>> {
    let lost = (1usize..3, share(), share(), share(), share()).prop_map(
        |(clicks, from, to, without, with)| {
            vec![
                Do::Hold(clicks, false, from, to),
                Do::Move(without, false),
                Do::Move(with, true),
            ]
        },
    );
    let some = prop_oneof![20 => step().prop_map(|step| vec![step]), 1 => lost];
    prop::collection::vec(some, 1..40).prop_map(|some| some.concat())
}

fn step() -> impl Strategy<Value = Do> {
    let texts = prop::sample::select(vec![
        "",
        "x",
        "日本",
        "𠮷",
        "a\tb\nc",
        "e\u{301}",
        "12",
        "a\u{202E}b",
        "\u{2028}",
    ]);
    prop_oneof![
        8 => prop::sample::select(KEYS).prop_map(Do::Strike),
        4 => prop::sample::select(vec!['a', '7', '/', 'é', '名', '\u{301}', '\u{202E}']).prop_map(Do::Write),
        3 => texts.clone().prop_map(Do::Compose),
        3 => texts.prop_map(Do::Commit),
        1 => Just(Do::Unmark),
        2 => Just(Do::Frame),
        4 => (1usize..4, any::<bool>(), share(), share())
            .prop_map(|(clicks, shift, from, to)| Do::Drag(clicks, shift, from, to)),
        2 => (1usize..4, any::<bool>(), share(), share())
            .prop_map(|(clicks, shift, from, to)| Do::Hold(clicks, shift, from, to)),
        2 => (share(), any::<bool>()).prop_map(|(to, down)| Do::Move(to, down)),
        3 => (prop::option::of(share()), prop::sample::select(ITEMS))
            .prop_map(|(at, item)| Do::Menu(at, item)),
        1 => Just(Do::LeaveWindow),
        1 => Just(Do::PressElsewhere),
        1 => prop::option::of(share()).prop_map(Do::Focus),
        1 => Just(Do::Sheet),
        1 => Just(Do::Pick),
        1 => Just(Do::Arrives),
    ]
}

/// What a stretch of changes goes on with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stretch {
    None,
    Typing,
    Back,
    Forward,
}

type State = (Vec<char>, usize, usize);

/// What a drag goes on from.
#[derive(Debug, Clone)]
enum From {
    Place(usize),
    Word(std::ops::Range<usize>),
}

#[derive(Debug, Clone)]
struct Model {
    text: Vec<char>,
    anchor: usize,
    head: usize,
    past: Vec<State>,
    future: Vec<State>,
    stretch: Stretch,
    killed: String,
    clipboard: String,
    /// The next kill joins the buffer.
    joins: bool,
    composed: Option<&'static str>,
    /// Frames until the platform is heard again.
    deaf: usize,
    /// Only digits, and nothing from the platform.
    limit: bool,
    /// The arrows leave it at its ends, as they don't leave To.
    left_by_arrows: bool,
    /// What undo leads back to.
    oldest: String,
    /// What the sheet opens To with.
    opens_with: String,
    /// With the text it is over.
    drag: Option<(From, Vec<char>)>,
}

impl Model {
    fn new(id: BoxId, text: &str, anchor: usize, head: usize) -> Self {
        Model {
            text: text.chars().collect(),
            anchor,
            head,
            past: Vec::new(),
            future: Vec::new(),
            stretch: Stretch::None,
            killed: String::new(),
            clipboard: String::new(),
            joins: false,
            composed: None,
            deaf: 0,
            limit: id == BoxId::Limit,
            left_by_arrows: id != BoxId::To,
            oldest: text.to_owned(),
            opens_with: text.to_owned(),
            drag: None,
        }
    }

    fn string(&self) -> String {
        self.text.iter().collect()
    }

    fn line(&self) -> (String, usize, usize) {
        (self.string(), self.anchor, self.head)
    }

    fn state(&self) -> State {
        (self.text.clone(), self.anchor, self.head)
    }

    fn selected(&self) -> std::ops::Range<usize> {
        self.anchor.min(self.head)..self.anchor.max(self.head)
    }

    /// Where a cursor can stand.
    fn stops(&self) -> Vec<usize> {
        let mut stops = vec![0];
        for grapheme in self.string().graphemes(true) {
            stops.push(stops[stops.len() - 1] + grapheme.chars().count());
        }
        stops
    }

    fn before(&self, at: usize) -> usize {
        let stops = self.stops();
        stops.into_iter().rev().find(|stop| *stop < at).unwrap_or(0)
    }

    fn after(&self, at: usize) -> usize {
        let stops = self.stops();
        let end = self.text.len();
        stops.into_iter().find(|stop| *stop > at).unwrap_or(end)
    }

    fn go(&mut self, anchor: usize, head: usize) {
        (self.anchor, self.head) = (anchor, head);
        self.stretch = Stretch::None;
        self.joins = false;
    }

    /// Put `text` in the place of `range`, as a step or part of the last one.
    fn change(&mut self, range: std::ops::Range<usize>, text: &str, stretch: Stretch) {
        let was = self.state();
        let at = range.start + text.chars().count();
        self.text.splice(range, text.chars());
        (self.anchor, self.head) = (at, at);
        self.joins = false;
        if self.text == was.0 {
            self.stretch = Stretch::None;
            return;
        }
        if stretch == Stretch::None || stretch != self.stretch {
            self.past.push(was);
        }
        self.future.clear();
        self.stretch = stretch;
    }

    fn put(&mut self, text: &str) {
        let one = text.graphemes(true).count() == 1;
        let stretch = if one { Stretch::Typing } else { Stretch::None };
        self.change(self.selected(), text, stretch);
    }

    /// The app ends a composition: a key, a press or the window does.
    fn settle(&mut self) {
        self.drag = None;
        if let Some(text) = self.composed.take() {
            self.put(text);
            self.deaf = 2;
        }
    }

    fn strike(&mut self, stroke: &str) {
        self.settle();
        let (selected, head, end) = (self.selected(), self.head, self.text.len());
        let nothing = selected.is_empty();
        // A key that finds nothing to do is as if it wasn't pressed, to the
        // kill buffer.
        let joins = self.joins;
        match stroke {
            "left" | "right" => {
                let to = match (nothing, stroke) {
                    (true, "left") => self.before(head),
                    (true, _) => self.after(head),
                    (false, "left") => selected.start,
                    (false, _) => selected.end,
                };
                self.go(to, to);
                self.joins = joins && nothing && to == head;
            }
            "shift-left" => {
                let to = self.before(head);
                self.go(self.anchor, to);
                self.joins = joins && to == head;
            }
            "shift-right" => {
                let to = self.after(head);
                self.go(self.anchor, to);
                self.joins = joins && to == head;
            }
            "home" => self.go(0, 0),
            "end" => self.go(end, end),
            "shift-home" => self.go(self.anchor, 0),
            "shift-end" => self.go(self.anchor, end),
            "ctrl-/" => self.go(0, end),
            "backspace" | "delete" => {
                let (range, stretch) = if stroke == "backspace" {
                    (self.before(head)..head, Stretch::Back)
                } else {
                    (head..self.after(head), Stretch::Forward)
                };
                let range = if nothing { range } else { selected };
                let found = !range.is_empty();
                self.change(range, "", stretch);
                self.joins = joins && !found;
            }
            "ctrl-u" if nothing => {
                let gone: String = self.text[..head].iter().collect();
                if head > 0 {
                    self.killed = if joins { gone + &self.killed } else { gone };
                }
                self.change(0..head, "", Stretch::None);
            }
            "ctrl-u" => self.change(selected, "", Stretch::None),
            "ctrl-k" => {
                let range = if nothing { head..end } else { selected };
                if range.is_empty() {
                    self.stretch = Stretch::None;
                    return;
                }
                let gone: String = self.text[range.clone()].iter().collect();
                if !joins {
                    self.killed.clear();
                }
                self.killed.push_str(&gone);
                self.clipboard = gone;
                self.change(range, "", Stretch::None);
                self.joins = true;
            }
            "ctrl-y" => {
                self.joins = false;
                if !self.killed.is_empty() {
                    let killed = self.killed.clone();
                    self.change(selected, &killed, Stretch::None);
                }
            }
            "ctrl-z" | "ctrl-shift-z" => {
                self.stretch = Stretch::None;
                let now = self.state();
                let (from, to) = if stroke == "ctrl-z" {
                    (&mut self.past, &mut self.future)
                } else {
                    (&mut self.future, &mut self.past)
                };
                if let Some(state) = from.pop() {
                    to.push(now);
                    (self.text, self.anchor, self.head) = state;
                    self.joins = false;
                }
            }
            "ctrl-c" | "ctrl-x" if nothing => {}
            "ctrl-c" => self.clipboard = self.text[selected].iter().collect(),
            "ctrl-x" => {
                self.clipboard = self.text[selected].iter().collect();
                self.put("");
            }
            "ctrl-v" => {
                let mut pasted = self.clipboard.replace(['\r', '\n'], "");
                if self.limit {
                    pasted.retain(|c| c.is_ascii_digit());
                }
                if !pasted.is_empty() {
                    self.put(&pasted);
                }
            }
            "f5" => {}
            other => panic!("the model has no {other}"),
        }
    }

    /// Whether `stroke` goes to another control: an arrow does at an end, with
    /// nothing selected once a composition is in.
    fn leaves(&self, stroke: &str) -> bool {
        let mut settled = self.clone();
        settled.settle();
        self.left_by_arrows
            && settled.selected().is_empty()
            && match stroke {
                "right" => settled.head == settled.text.len(),
                "left" => self.limit && settled.head == 0,
                _ => false,
            }
    }

    fn write(&mut self, c: char) {
        // Typed while the platform isn't heard, it is the core's own key.
        if !self.limit || c.is_ascii_digit() {
            if self.composed.is_some() {
                // The platform gives the character for what it composed.
                self.composed = None;
            }
            self.change(self.selected(), &c.to_string(), Stretch::Typing);
        }
        self.drag = None;
    }

    fn hears(&self) -> bool {
        self.deaf == 0 && !self.limit
    }

    fn press(&mut self, clicks: usize, shift: bool, at: usize) {
        self.settle();
        let (from, anchor, head) = match clicks {
            _ if shift => (Some(From::Place(self.anchor)), self.anchor, at),
            1 => (Some(From::Place(at)), at, at),
            2 => {
                let word = word_at(&self.string(), at);
                (Some(From::Word(word.clone())), word.start, word.end)
            }
            _ => (None, 0, self.text.len()),
        };
        self.go(anchor, head);
        self.drag = from.map(|from| (from, self.text.clone()));
    }

    fn drag_to(&mut self, to: usize) {
        let Some((from, text)) = self.drag.clone() else {
            return;
        };
        if text != self.text {
            self.drag = None;
            return;
        }
        let (anchor, head) = match from {
            From::Place(anchor) => (anchor, to),
            From::Word(first) => {
                let over = word_at(&self.string(), to);
                if over.start < first.start {
                    (first.end, over.start)
                } else {
                    (first.start, over.end)
                }
            }
        };
        if (anchor, head) != (self.anchor, self.head) {
            self.go(anchor, head);
        }
    }

    /// The core puts another text in, as for a pick.
    fn replace(&mut self, text: &str) {
        self.change(0..self.text.len(), text, Stretch::None);
    }

    /// The stop that is `share` of the way along the text.
    fn stop(&self, share: f32) -> usize {
        let stops = self.stops();
        let last = stops.len() - 1;
        let at = (0..=last).rfind(|i| *i as f32 <= share * last as f32);
        stops[at.unwrap()]
    }
}

/// Do `step` in both, and compare what there is to see.
fn take(
    h: &mut Harness<FakeKeyspace>,
    model: &mut Model,
    id: BoxId,
    step: &Do,
) -> Result<(), TestCaseError> {
    let has_keys = h.app().box_with_keys() == Some(id);
    prop_assert!(has_keys, "the keys are elsewhere");
    match *step {
        Do::Strike(stroke) if model.leaves(stroke) => {}
        Do::Strike(stroke) => {
            // One that no box has: composing, it is the input method's.
            if stroke != "f5" || model.composed.is_none() {
                model.strike(stroke);
            }
            h.strike(stroke);
        }
        Do::Write(c) => {
            model.write(c);
            h.write(&c.to_string());
        }
        Do::Compose(text) => {
            if model.hears() && (model.composed.is_some() || !text.is_empty()) {
                model.drag = None;
                model.composed = Some(text).filter(|text| !text.is_empty());
            }
            h.compose(id, text);
        }
        Do::Commit(text) => {
            if model.hears() {
                model.drag = None;
                model.composed = None;
                if !text.is_empty() {
                    model.put(text);
                }
            }
            h.commit(id, text);
        }
        Do::Unmark => {
            if let Some(text) = model.composed.take() {
                model.put(text);
            }
            h.ime(id, TextBox::unmark);
        }
        Do::Frame => {
            model.deaf = model.deaf.saturating_sub(1);
            h.frame();
        }
        Do::Drag(clicks, shift, from, to) | Do::Hold(clicks, shift, from, to) => {
            model.settle();
            let (from, to) = (model.stop(from), model.stop(to));
            // The places are where the text is drawn before the press, which
            // is with what is composed in it.
            let places = [h.place(id, from), h.place(id, to)];
            model.press(clicks, shift, from);
            model.drag_to(to);
            if matches!(step, Do::Drag(..)) {
                model.drag = None;
                h.drag(clicks, shift, &places);
            } else {
                h.hold(clicks, shift, &places);
            }
        }
        // While it composes there is no drag, and no place of the model's.
        Do::Move(_, _) if model.composed.is_some() => {}
        Do::Move(to, down) => {
            let to = model.stop(to);
            let place = h.place(id, to);
            if down {
                model.drag_to(to);
            } else {
                model.drag = None;
            }
            h.move_to(place, down.then_some(LEFT));
        }
        Do::Menu(at, item) => {
            model.settle();
            match at {
                Some(share) => {
                    let at = model.stop(share);
                    let place = h.place(id, at);
                    h.press_button(MouseButton::Right, place);
                    if !model.selected().contains(&at) {
                        model.go(at, at);
                    }
                }
                None => h.strike("menu"),
            }
            prop_assert_eq!(h.text(id), model.line());
            // Nothing that is typed gets past it.
            h.write("5");
            h.strike("left ctrl-k");
            prop_assert_eq!(h.text(id), model.line());
            let some = !model.selected().is_empty();
            let stroke = match item {
                None => None,
                // What is older than the case can't be modelled.
                Some("Undo") => (!model.past.is_empty()).then_some("ctrl-z"),
                Some("Redo") => (!model.future.is_empty()).then_some("ctrl-shift-z"),
                Some("Cut") => some.then_some("ctrl-x"),
                Some("Copy") => some.then_some("ctrl-c"),
                Some("Paste") => Some("ctrl-v"),
                Some(_) => (!model.text.is_empty()).then_some("ctrl-/"),
            };
            match (stroke, item) {
                (Some(stroke), Some(item)) => {
                    h.choose_item(item);
                    model.strike(stroke);
                }
                (_, _) => h.strike("escape"),
            }
        }
        Do::LeaveWindow => {
            model.settle();
            h.act(|cx, _| cx.update(|window, _| window.activate_window()));
            h.act(|cx, _| cx.deactivate_window());
        }
        Do::PressElsewhere => {
            model.settle();
            let at = h.at("status").center();
            h.act(|cx, _| cx.simulate_mouse_down(at, LEFT, gpui::Modifiers::none()));
            h.act(|cx, _| cx.simulate_mouse_up(at, LEFT, gpui::Modifiers::none()));
        }
        Do::Focus(back) => {
            model.settle();
            h.strike("tab");
            prop_assert_ne!(h.app().box_with_keys(), Some(id));
            prop_assert_eq!(h.text(id), model.line());
            match back {
                Some(share) => {
                    let at = model.stop(share);
                    let place = h.place(id, at);
                    model.press(1, false, at);
                    model.drag = None;
                    h.press_button(LEFT, place);
                }
                None => h.strike("shift-tab"),
            }
        }
        Do::Sheet if id == BoxId::To => {
            model.settle();
            h.strike("escape");
            prop_assert!(h.app().text_box(id).is_none(), "the sheet stays");
            h.strike("enter down");
            // It opens with what the last download had, all of it selected.
            let (text, clipboard, deaf) = (&model.opens_with, model.clipboard.clone(), model.deaf);
            *model = Model {
                clipboard,
                deaf,
                ..Model::new(id, text, 0, text.chars().count())
            };
        }
        Do::Sheet => {
            model.settle();
            let place = h.place(id, 0);
            // Not Tab, which picks in the results.
            for _ in Focus::ALL {
                if h.app().focus() != Focus::Download {
                    h.strike("shift-tab");
                }
            }
            prop_assert_eq!(h.app().focus(), Focus::Download);
            h.strike("enter");
            if h.app().sheet().is_some() {
                h.press_button(LEFT, place);
                h.press_button(MouseButton::Right, place);
                prop_assert_eq!(h.text(id), model.line());
                h.strike("escape");
            }
            prop_assert!(h.app().sheet().is_none(), "the sheet stays");
            for _ in Focus::ALL {
                if h.app().box_with_keys() != Some(id) {
                    h.strike("shift-tab");
                }
            }
        }
        Do::Pick if id != BoxId::Pattern => {}
        Do::Pick => {
            model.settle();
            h.strike("shift-tab");
            prop_assert_eq!(h.app().focus(), Focus::History);
            let glob = h.selected_glob().unwrap();
            h.strike("enter");
            model.replace(&glob);
        }
        Do::Arrives => {
            h.feed(Input::Progress);
            h.feed(Input::Tick);
        }
    }
    prop_assert_eq!(h.text(id), model.line());
    prop_assert_eq!(&h.copied().unwrap(), &model.clipboard);
    prop_assert_eq!(h.accepts(id), model.hears());
    let told = h.told(id);
    let selected = model.selected();
    let composed = model.composed.unwrap_or_default();
    let mut shown = model.text.clone();
    if model.composed.is_some() {
        shown.splice(selected.clone(), composed.chars());
    }
    prop_assert_eq!(told.text, shown.iter().collect::<String>());
    prop_assert_eq!(told.composed.is_some(), model.composed.is_some());
    Ok(())
}

/// What a box holds is the model's after every step, whatever is half done
/// when another begins. In the end undo leads back to the first text, and redo
/// from there to the last.
#[tokio::test(start_paused = true)]
async fn a_box_is_its_model() {
    let dir = TempDir::new().unwrap();
    for (id, mut h) in boxes(dir.path()).await {
        let first = if id == BoxId::Limit {
            "1234"
        } else {
            "a/名\u{200B}b\u{202E}.\u{2028}gz"
        };
        if id == BoxId::Pattern {
            // For a pick to find.
            h.search("d/*").await;
        }
        let opened_with = h.text(id).0;
        let h = RefCell::new(h);
        proptest!(proptest_support::config(24), |(steps in steps())| {
            let mut h = h.borrow_mut();
            // The buffer is as the last case left it: a kill of its own.
            h.frames();
            let at = h.place(id, 0);
            h.drag(1, false, &[at]);
            h.put(id, ("9".to_owned(), 0, 0));
            h.strike("ctrl-k");
            h.put(id, (first.to_owned(), 1, 1));
            let mut model = Model::new(id, first, 1, 1);
            model.opens_with.clone_from(&opened_with);
            model.killed = "9".to_owned();
            model.clipboard = "a\tb\r\n7".to_owned();
            h.has_copied(&model.clipboard);
            // The steps before are not this case's to undo.
            model.past.clear();
            let earlier = h.app().text_box(id).unwrap().can_undo();
            prop_assert!(earlier);
            for step in &steps {
                // What is older than the case can't be modelled.
                if matches!(step, Do::Strike("ctrl-z")) && model.past.is_empty()
                    && model.composed.is_none()
                {
                    continue;
                }
                take(&mut h, &mut model, id, step)?;
            }
            model.settle();
            h.strike("f5");
            while !model.past.is_empty() {
                model.strike("ctrl-z");
                h.strike("ctrl-z");
                prop_assert_eq!(h.text(id), model.line());
            }
            prop_assert_eq!(h.text(id).0, &*model.oldest);
            while !model.future.is_empty() {
                model.strike("ctrl-shift-z");
                h.strike("ctrl-shift-z");
                prop_assert_eq!(h.text(id), model.line());
            }
        });
    }
}
