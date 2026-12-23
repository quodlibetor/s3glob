//! Draws the start screen, [`Start`]: reads state only, and says what a click
//! is on. ARCHITECTURE.md § The start screen § What it looks like has a sketch.

use std::ops::Range;
use std::rc::Rc;

use gpui::{
    App as Gpui, Div, Entity, FocusHandle, FontWeight, InteractiveElement as _, ParentElement,
    Pixels, Role, Size, Stateful, StatefulInteractiveElement as _, Styled, Text,
    UniformListScrollHandle, Window, div, px,
};
use s3glob::app::scroll::Scroll;
use s3glob::app::start::{Action, SavedRef, Start, StartBox, StartFocus, Target, Turn};
use s3glob::app::status::{self, Said, Tone};
use s3glob::session::ListedAt;

use super::{
    BAR_INSET, BOX_HEIGHT, INSET, KEY_SIZE, Paint, RESULT_HEIGHT, SMALL_SIZE, WORDS_SIZE, cover,
    empty, has_keys, item_height_of, measured, on_click, pane, pixels, scrolled, whole,
    whole_window,
};
use crate::list::Shape;
use crate::text_box::{Style, TextBox};

mod options;

/// The button's, with either word.
const ACTION_WIDTH: Pixels = px(64.);
/// The control's width: a part of the window's, for the long names that
/// profiles have.
const SIGN_IN_PART: f32 = 0.4;
const LEAST_SIGN_IN: Pixels = px(200.);
const MOST_SIGN_IN: Pixels = px(440.);
/// Of each of its arrows.
const ARROW_WIDTH: Pixels = px(32.);
const LINE_HEIGHT: Pixels = px(18.);
/// Those that the foot has room for, empty or not.
const MESSAGE_LINES: usize = 2;
/// Of the box and the control while they take nothing.
const OUT_OF_USE: f32 = 0.55;

/// A part whose size the words and the core go by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    /// The name in the sign-in control.
    SignIn,
    Searches,
    Foot,
}

/// The room inside each part, as last drawn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Room {
    /// The window's device pixels for one of its own.
    scale: f32,
    sign_in: Size<Pixels>,
    searches: Size<Pixels>,
    foot: Size<Pixels>,
}

impl Room {
    pub fn new(scale: f32) -> Self {
        Room {
            scale,
            sign_in: Size::default(),
            searches: Size::default(),
            foot: Size::default(),
        }
    }

    fn of(&self, part: Part) -> Size<Pixels> {
        match part {
            Part::SignIn => self.sign_in,
            Part::Searches => self.searches,
            Part::Foot => self.foot,
        }
    }

    pub fn set(&mut self, part: Part, size: Size<Pixels>, scale: f32) {
        self.scale = scale;
        *match part {
            Part::SignIn => &mut self.sign_in,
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
    /// What has the window's keys.
    pub focus: FocusHandle,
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
        .child(foot(start, look))
}

fn controls(start: &Start, look: &Look) -> Div {
    let text = div().flex_1().min_w_0().child(bucket_box(start, look));
    div()
        .flex()
        .flex_none()
        .gap(px(10.))
        .child(in_use(text, start))
        .child(action(start, look))
        .child(in_use(sign_in(start, look), start))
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
        empty: Some((status::START_BOX, paint.colors.dim)),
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

fn sign_in(start: &Start, look: &Look) -> Stateful<Div> {
    let paint = &look.paint;
    let focused = start.has_keys(StartFocus::SignIn);
    let fit = paint.measure_of(&paint.words, WORDS_SIZE);
    let words = status::sign_in_words(start, &fit, look.width(Part::SignIn));
    let arrow = |id, turn| arrow(id, turn, ARROW_WIDTH, Target::Change(turn), look);
    let changes = start.sign_in_changes();
    let control = paint.framed("sign-in", Role::Group, focused);
    look.clicked(has_keys(control, focused), Target::SignIn)
        .aria_label(status::SIGN_IN)
        .flex()
        .flex_none()
        .items_center()
        .w(gpui::relative(SIGN_IN_PART))
        .min_w(LEAST_SIGN_IN)
        .max_w(MOST_SIGN_IN)
        .h(BOX_HEIGHT)
        .overflow_hidden()
        // The control's name has the same words, for a screen reader.
        .child(
            div()
                .debug_selector(|| "sign-in-label".to_owned())
                .flex_none()
                .pl(INSET)
                .text_size(SMALL_SIZE)
                .text_color(paint.colors.dim)
                .child(Text::new_inaccessible(status::SIGN_IN.into())),
        )
        .children(changes.then(|| arrow("previous", Turn::Previous)))
        .child(
            paint
                .line("access", words)
                .debug_selector(|| "access-name".to_owned())
                .relative()
                .flex_1()
                .text_center()
                .child(look.measured(Part::SignIn)),
        )
        .children(changes.then(|| arrow("next", Turn::Next)))
}

/// One of the two arrows of a control, whose click is one on `target`.
fn arrow(
    id: &'static str,
    turn: Turn,
    width: Pixels,
    target: Target,
    look: &Look,
) -> Stateful<Div> {
    let (label, arrow) = match turn {
        Turn::Previous => ("Previous", "‹"),
        Turn::Next => ("Next", "›"),
    };
    let arrow = div()
        .id(id)
        .debug_selector(|| id.to_owned())
        .role(Role::Button)
        .aria_label(label)
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .w(width)
        .h_full()
        .child(Text::new_inaccessible(arrow.into()));
    look.clicked(outlined(arrow, true, &look.paint), target)
}

fn searches(start: &Start, now: ListedAt, look: &Rc<Look>) -> Stateful<Div> {
    let focused = start.has_keys(StartFocus::List);
    let title = status::searches_title(start).unwrap_or_default();
    let (frame, body) = pane("searches", &title, None, focused, &look.paint);
    let frame = has_keys(frame, focused).flex_1().min_h_0();
    let body = body.child(look.measured(Part::Searches));
    if let Some(words) = status::no_searches(start) {
        let said = Said {
            words: words.to_owned(),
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

/// A search, and at its right what is said of it.
fn search(start: &Start, index: usize, now: ListedAt, look: &Look) -> Option<Stateful<Div>> {
    let paint = &look.paint;
    let named: SavedRef = start.row_ref(index)?;
    let (search, words) = status::search_words(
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
        .id(("search", index))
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
        .child(paint.aside("state", words).flex_none().text_color(beside));
    let row = look.clicked(row, Target::Row(named));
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
