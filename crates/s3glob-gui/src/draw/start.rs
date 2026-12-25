//! Draws the start screen, [`Start`]: reads state only, and says what a click
//! is on. ARCHITECTURE.md § The start screen § What it looks like has a sketch.

use std::ops::Range;
use std::rc::Rc;

use gpui::{
    App as Gpui, Div, ElementId, Entity, FocusHandle, FontWeight, InteractiveElement as _,
    IntoElement as _, Length, ParentElement, Pixels, Role, Size, Stateful,
    StatefulInteractiveElement as _, Styled, Text, UniformListScrollHandle, Window, div, px,
};
use gpui_component::Disableable as _;
use gpui_component::button::Button;
use gpui_component::select::Select;
use s3glob::app::help::HelpOf;
use s3glob::app::scroll::Scroll;
use s3glob::app::start::{Action, PaneAct, Start, StartBox, StartFocus, Target};
use s3glob::app::status::{self, Fit as _, Said, Tone};
use s3glob::session::ListedAt;

use super::{
    BAR_INSET, BOX_HEIGHT, INSET, KEY_SIZE, Paint, RESULT_HEIGHT, SMALL_SIZE, WINDOW_INSET,
    WORDS_SIZE, cover, empty, has_keys, help, item_height_of, label, measured, on_click, pane,
    pixels, scrolled, title_button, whole, whole_window,
};
use crate::choices;
use crate::list::Shape;
use crate::text_box::{Style, TextBox};

mod options;

/// The button's, with either word.
const ACTION_WIDTH: Pixels = px(64.);
/// The most of the window's width that the control has.
const SIGN_IN_PART: f32 = 0.4;
/// The control is as wide as its longest choice, up to this. The open list has the long
/// names that profiles have whole.
const MOST_SIGN_IN: Pixels = px(200.);
/// Wider than the control, for names that begin alike.
const SIGN_IN_LIST: Pixels = px(480.);
/// What is beside the button's words and the title's in their line.
const ACT_AROUND: Pixels = px(60.);
/// Between a label and what it is of.
const LABEL_GAP: Pixels = px(6.);
const LINE_HEIGHT: Pixels = px(18.);
/// Those that the foot has room for, empty or not.
const MESSAGE_LINES: usize = 2;
/// Of the box and the control while they take nothing.
pub(super) const OUT_OF_USE: f32 = 0.55;

/// A part whose size the words and the core go by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Searches,
    Foot,
}

/// The room inside each part, as last drawn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Room {
    /// The window's device pixels for one of its own.
    scale: f32,
    searches: Size<Pixels>,
    foot: Size<Pixels>,
}

impl Room {
    pub fn new(scale: f32) -> Self {
        Room {
            scale,
            searches: Size::default(),
            foot: Size::default(),
        }
    }

    fn of(&self, part: Part) -> Size<Pixels> {
        match part {
            Part::Searches => self.searches,
            Part::Foot => self.foot,
        }
    }

    pub fn set(&mut self, part: Part, size: Size<Pixels>, scale: f32) {
        self.scale = scale;
        *match part {
            Part::Searches => &mut self.searches,
            Part::Foot => &mut self.foot,
        } = size;
    }

    fn row_height(&self) -> Pixels {
        item_height_of(RESULT_HEIGHT, self.scale)
    }

    /// How many whole rows the list has room for: the one decider.
    pub fn rows(&self) -> usize {
        whole(self.searches.height, self.row_height())
    }

    /// The sizes of the list, which has `len` rows.
    pub fn shape(&self, len: usize) -> Shape {
        Shape {
            item: self.row_height(),
            height: self.searches.height,
            len,
        }
    }
}

/// The screen again, for the rows that the list makes once it knows its size.
pub type ReadStart = Rc<dyn for<'a> Fn(&'a Gpui) -> &'a Start>;

pub type Drew = Rc<dyn Fn(Part, Size<Pixels>, &mut Window, &mut Gpui)>;
pub type Clicked = Rc<dyn Fn(Target, &mut Window, &mut Gpui)>;

/// The screen's text boxes, which stay as they are while the options are hidden.
#[derive(Clone)]
pub struct TextBoxes {
    pub bucket: Entity<TextBox>,
    pub endpoint: Entity<TextBox>,
    pub region: Entity<TextBox>,
    pub delimiter: Entity<TextBox>,
}

impl TextBoxes {
    pub fn get(&self, id: StartBox) -> &Entity<TextBox> {
        match id {
            StartBox::Bucket => &self.bucket,
            StartBox::Endpoint => &self.endpoint,
            StartBox::Region => &self.region,
            StartBox::Delimiter => &self.delimiter,
        }
    }
}

/// What the drawn parts reach of the screen that they are in.
pub struct Hooks {
    pub start: ReadStart,
    /// Told the size that a part was drawn with, when it is another one.
    pub drew: Drew,
    /// Told what a click is on.
    pub clicked: Clicked,
    pub text_boxes: TextBoxes,
    pub choices: [(StartFocus, Entity<choices::State>); 3],
    /// What has the window's keys.
    pub focus: FocusHandle,
    /// What has them while the help is open.
    pub help_focus: FocusHandle,
    /// Where the list is scrolled to.
    pub searches: UniformListScrollHandle,
}

pub struct Look {
    pub paint: Paint,
    pub room: Room,
    /// The options go by it before they are drawn.
    pub window_width: Pixels,
    pub hooks: Hooks,
}

impl Look {
    fn measured(&self, part: Part) -> impl gpui::IntoElement {
        let drew = Rc::clone(&self.hooks.drew);
        measured(
            self.room.of(part),
            self.room.scale,
            move |size, window, cx| {
                drew(part, size, window, cx);
            },
        )
    }

    fn width(&self, part: Part) -> usize {
        pixels(self.room.of(part).width)
    }

    /// Let a click on `element` be one on `target`.
    fn clicked(&self, element: Stateful<Div>, target: Target) -> Stateful<Div> {
        let clicked = Rc::clone(&self.hooks.clicked);
        on_click(element, move |window, cx| {
            clicked(target.clone(), window, cx)
        })
    }
}

/// The whole window, `now` being what the searches' ages are counted to.
pub fn screen(start: &Start, now: ListedAt, look: &Rc<Look>) -> Div {
    whole_window(&look.paint)
        .child(controls(start, look))
        .child(in_use(options::options(start, look), start))
        .children(start.has_list().then(|| searches(start, now, look)))
        // The help lies over it, and nothing under that has a click.
        .children(start.help().map(|_| cover()))
        .child(foot(start, look))
}

fn controls(start: &Start, look: &Look) -> Div {
    let text = div()
        .flex()
        .flex_col()
        .flex_1()
        .min_w_0()
        .gap(px(4.))
        .child(label(
            look.paint.aside("bucket-label", "Bucket"),
            the_help(start, look),
        ))
        .child(bucket_box(start, look));
    div()
        .flex()
        .flex_none()
        .items_end()
        .gap(px(10.))
        .child(in_use(text, start))
        .child(action(start, look))
        .child(in_use(sign_in(start, look), start))
}

fn the_help(start: &Start, look: &Look) -> impl gpui::IntoElement {
    let it = help::Help {
        of: HelpOf::Start,
        delimiter: start.delimiter(),
        tab: start.help(),
        keymap: start.keymap(),
    };
    let clicked = Rc::clone(&look.hooks.clicked);
    help::help(
        it,
        &look.paint,
        &look.hooks.help_focus,
        move |click, window, cx| {
            clicked(Target::Help(click), window, cx);
        },
    )
}

/// `part`, which the core takes nothing for while a bucket is being opened, and
/// which says so then.
fn in_use<E: Styled + ParentElement>(part: E, start: &Start) -> E {
    if !start.is_connecting() {
        return part;
    }
    part.relative().opacity(OUT_OF_USE).child(cover())
}

/// The button that opens and stops: an element for each, so that a press on the
/// one and a release on the other is no click.
fn action(start: &Start, look: &Look) -> Stateful<Div> {
    let action = start.action();
    let id = match action {
        Action::Open => "open",
        Action::Stop => "stop",
    };
    let words = status::action_words(action);
    let focused = start.has_keys(StartFocus::Button);
    let button = look.paint.framed(id, Role::Button, focused);
    let button = look
        .clicked(has_keys(button, focused), Target::Button(action))
        .aria_label(words)
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .w(ACTION_WIDTH)
        .h(BOX_HEIGHT)
        .child(Text::new_inaccessible(words.into()));
    if focused {
        button.font_weight(FontWeight::SEMIBOLD)
    } else {
        button
    }
}

fn bucket_box(start: &Start, look: &Look) -> Stateful<Div> {
    let Look {
        paint,
        room: _,
        window_width: _,
        hooks,
    } = look;
    let style = Style {
        empty: Some((status::START_BOX.into(), paint.colors.dim)),
        ..paint.box_style()
    };
    let focused = start.has_keys(StartFocus::Box);
    paint
        .box_frame("bucket", status::START_BOX, start.text(), focused)
        .child(TextBox::element(
            &hooks.text_boxes.bucket,
            style,
            None,
            &hooks.focus,
        ))
}

/// What it says needs no label: only a screen reader is told its name.
fn sign_in(start: &Start, look: &Look) -> Div {
    let open = SIGN_IN_LIST.min(look.window_width - WINDOW_INSET * 2.);
    let (at, name) = (StartFocus::SignIn, status::SIGN_IN);
    choices(start, at, "sign-in", name, BOX_HEIGHT, open.into(), look)
        .flex_none()
        .w(sign_in_width(start, look))
        .max_w(gpui::relative(SIGN_IN_PART))
}

/// Not of the present choice alone: the row would move with each change.
fn sign_in_width(start: &Start, look: &Look) -> Pixels {
    let fit = look.paint.measure_of(&look.paint.words, WORDS_SIZE);
    let choices = start.choices_at(StartFocus::SignIn);
    let choices = choices.map_or_else(Vec::new, |(choices, _)| choices);
    let widths = choices
        .iter()
        .map(|choice| options::around(fit.width(status::choice_words(start, choice))));
    widths.fold(px(0.), Pixels::max).min(MOST_SIGN_IN)
}

/// The list of the choices that are `at`, as wide as there is room, and `open`
/// wide while it is open.
fn choices(
    start: &Start,
    at: StartFocus,
    id: &'static str,
    label: &'static str,
    height: Pixels,
    open: Length,
    look: &Look,
) -> Div {
    let mut lists = look.hooks.choices.iter();
    let state = lists.find(|(list, _)| *list == at).map(|(_, state)| state);
    div()
        .debug_selector(|| id.to_owned())
        .flex_1()
        .min_w_0()
        .h(height)
        .children(state.map(|state| {
            Select::new(state)
                .id(id)
                .accessibility_label(label)
                // What covers the page then stops the mouse, but not a screen reader.
                .disabled(start.is_connecting())
                .h(height)
                .menu_width(open)
                .text_size(WORDS_SIZE)
                .border_color(look.paint.colors.edge)
                // What is around it is dim already.
                .opacity(1.)
        }))
}

/// The searches or the account's buckets, and the button that changes which.
fn searches(start: &Start, now: ListedAt, look: &Rc<Look>) -> Stateful<Div> {
    let focused = start.has_keys(StartFocus::List);
    let fit = look.paint.small();
    let act = start.pane_act();
    // Beside the button.
    let taken = act.map_or(0, |act| {
        fit.width(status::pane_act_words(act)) + pixels(ACT_AROUND)
    });
    let room = look.width(Part::Searches).saturating_sub(taken);
    let title = status::pane_title(start, &fit, room);
    let button = act.map(|act| pane_act(start, act, look).into_any_element());
    let (frame, body) = pane("searches", &title, button, focused, &look.paint);
    let frame = has_keys(frame, focused).flex_1().min_h_0();
    let body = body.child(look.measured(Part::Searches));
    if let Some(words) = status::no_rows(start) {
        let said = Said {
            words,
            tone: Tone::Plain,
        };
        return frame.child(body.child(empty(&[said], &look.paint)));
    }
    let items = {
        let look = Rc::clone(look);
        move |shown: Range<usize>, _: &mut Window, cx: &mut Gpui| {
            let start = (look.hooks.start)(cx);
            shown
                .filter_map(|index| search(start, index, now, &look))
                .collect()
        }
    };
    let handle = &look.hooks.searches;
    let (id, bar) = ("searches-list", "searches-bar");
    frame.child(body.child(scrolled(id, bar, start.rows(), handle, items, &look.paint)))
}

/// The button in the pane's title: an element for each thing that it does, so that
/// a press on the one and a release on the other is no click.
fn pane_act(start: &Start, act: PaneAct, look: &Look) -> Button {
    let clicked = Rc::clone(&look.hooks.clicked);
    let (id, tooltip) = match act {
        PaneAct::ListBuckets => ("list-buckets", "List the buckets of this account (Ctrl-L)"),
        PaneAct::ShowSearches => ("show-searches", "Show the recent searches again (Ctrl-L)"),
    };
    let words = status::pane_act_words(act);
    title_button(id, words, tooltip, &look.paint, move |window, cx| {
        clicked(Target::Pane(act), window, cx);
    })
    .disabled(start.is_connecting())
}

/// A search with what is said of it at its right, or a bucket.
fn search(start: &Start, index: usize, now: ListedAt, look: &Look) -> Option<Stateful<Div>> {
    let paint = &look.paint;
    let target = start.row_target(index)?;
    // Which buckets there are changes as a person types, so that the row under the
    // pointer may be another at the release.
    let id: ElementId = if let Target::Bucket(bucket) = &target {
        format!("bucket {}", bucket.name()).into()
    } else {
        ("search", index).into()
    };
    let (search, words) = status::row_words(
        start,
        index,
        now,
        &paint.measure_of(&paint.keys, KEY_SIZE),
        &paint.small(),
        look.width(Part::Searches)
            .saturating_sub(pixels(INSET + BAR_INSET)),
    )?;
    let scroll: Scroll = start.scroll();
    // While one that was picked is being opened, too.
    let selected = start.focus() == StartFocus::List && index == scroll.selected();
    let beside = if selected {
        paint.colors.text
    } else {
        paint.colors.dim
    };
    let row = div()
        .id(id)
        .debug_selector(|| format!("search-{index}"))
        .role(Role::ListItem)
        .aria_selected(selected)
        .flex()
        .items_center()
        .justify_between()
        .w_full()
        .h(look.room.row_height())
        .pl(INSET)
        .pr(BAR_INSET)
        .child(
            paint
                .line("glob", search)
                .font_family(paint.keys.clone())
                .text_size(KEY_SIZE),
        )
        .children(
            // A bucket has none, which a screen reader needn't stop at.
            (!words.is_empty()).then(|| {
                let state = paint.aside("state", words);
                state.flex_none().text_color(beside)
            }),
        );
    let row = look.clicked(row, target);
    let row = if selected {
        row.bg(paint.colors.selected)
    } else {
        row
    };
    // It opens at a click, but for while another is being opened.
    Some(outlined(row, !start.is_connecting(), paint))
}

/// Outlined while the mouse is on it, if a click `acts`. A ground would leave
/// the dim words on it too faint.
fn outlined(element: Stateful<Div>, acts: bool, paint: &Paint) -> Stateful<Div> {
    let element = element
        .rounded(px(4.))
        .border_1()
        .border_color(gpui::transparent_black());
    if !acts {
        return element;
    }
    let edge = paint.colors.edge;
    element
        .cursor_pointer()
        .hover(move |style| style.border_color(edge))
}

/// The message's lines, which keep their place when they are empty, and the
/// hints.
fn foot(start: &Start, look: &Look) -> Stateful<Div> {
    let paint = &look.paint;
    let said = status::start_message(start, &paint.small(), look.width(Part::Foot));
    let helps = status::remedy_line(start);
    let mut said = said.into_iter();
    let lines = (0..MESSAGE_LINES).map(|i| {
        let line = div().id(("message", i)).h(LINE_HEIGHT);
        let line = line.debug_selector(|| format!("message-{i}"));
        let line = match start.remedy().filter(|_| Some(i) == helps) {
            Some(remedy) => look.clicked(line, Target::Remedy(remedy)).cursor_pointer(),
            None => line,
        };
        match said.next() {
            Some(Said { words, tone }) => line.child(
                paint
                    .line(("said", i), words)
                    .text_size(SMALL_SIZE)
                    .text_color(paint.colors.of(tone, paint.colors.text)),
            ),
            None => line,
        }
    });
    // Ctrl-C is no quit here.
    let hints: Vec<&str> = status::start_hints(start)
        .iter()
        .filter(|hint| !hint.is_ctrl_c())
        .map(|hint| hint.words)
        .collect();
    div()
        .id("status")
        .debug_selector(|| "status".to_owned())
        .role(Role::Status)
        .relative()
        .flex()
        .flex_col()
        .flex_none()
        .gap(px(2.))
        .child(look.measured(Part::Foot))
        .children(lines.collect::<Vec<_>>())
        .child(paint.aside("hints", hints.join(" · ")))
}
