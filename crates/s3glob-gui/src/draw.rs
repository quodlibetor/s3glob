//! Draws [`App`]. It reads state only; the words come from the core's `status`
//! and `sheet`.
//!
//! ```text
//!            Pattern                         Raise 100 to   100+ found
//! [ ‹ Back ] [ s3://bucket/glob            ] [ 1000          ] [ Download ]
//! +- Results: a/* · 3 · complete --- 1 marked -+ +- History ---------------+
//! |  2024-01-02T03:04:05Z   1.2kB  a/b         | | a/*                     |
//! |                                            | | 3 matches · ...         |
//! +--------------------------------------------+ +-------------------------+
//! s3://bucket
//! 3 matches · 3.6 kB                                  cache 1 kB · listed 2s ago
//! key hints
//! ```
//!
//! The limit control is there while the core shows it, and the open download
//! sheet is drawn in the results' place. A control with the keyboard has a
//! coloured edge with a ring around it.
//!
//! A question takes the place of the two last lines, with a button for each of its
//! answers at the right.
//!
//! Each pane's items are in a gpui list, which makes only those in view. What a
//! click is on is said here, by the element that takes it.

use std::cell::RefCell;
use std::ops::Range;
use std::rc::Rc;

use gpui::prelude::FluentBuilder as _;
use gpui::{
    AnyElement, App as Gpui, BoxShadow, Div, ElementId, FocusHandle, FontWeight, Hitbox,
    HitboxBehavior, Hsla, InteractiveElement as _, IntoElement as _, ListSizingBehavior,
    ParentElement as _, Pixels, Role, SharedString, Size, Stateful,
    StatefulInteractiveElement as _, Styled as _, Text, Toggled, UniformListScrollHandle, Window,
    WindowTextSystem, canvas, div, font, px, uniform_list,
};
use gpui_component::button::Button;
use gpui_component::scroll::{Scrollbar, ScrollbarMode};
use gpui_component::{ActiveTheme as _, Disableable as _, Sizable as _, Theme};
use s3glob::app::downloads;
use s3glob::app::driver::{HistoryItem, Matched, ResultsRow, RowRef, Target};
use s3glob::app::help::HelpOf;
use s3glob::app::input::{Pane, Says};
use s3glob::app::line_edit::LineBox;
use s3glob::app::sheet::{self, Field, Sheet};
use s3glob::app::state::{App, BoxId, Focus};
use s3glob::app::status::{self, LimitWords, QuestionWords, Said, StatusWords, Tone};
use s3glob::columns::{decimal_format, match_columns, object_columns};
use s3glob::session::ListedAt;

pub mod entries;
mod help;
mod preview;
pub mod start;

use crate::fit::{Measure, drawn};
use crate::keys;
use crate::preview::Preview;
use crate::screen::{Part, Room, TextBoxes};
use crate::text_box::{Style, TextBox};

/// Told the size that a part was drawn with, when it is another one.
pub type Drew = Rc<dyn Fn(Part, Size<Pixels>, &mut Window, &mut Gpui)>;

/// Told what a click is on.
pub type Clicked = Rc<dyn Fn(Target, &mut Window, &mut Gpui)>;

/// Where something was in the last frame, for the press that is on it. `None` if it
/// wasn't drawn.
pub type Place = Rc<RefCell<Option<Hitbox>>>;

/// The state again, for the items that a list makes once it knows its size.
pub type ReadApp = Rc<dyn for<'a> Fn(&'a Gpui) -> &'a App>;

/// What the drawn parts reach of the screen that they are in.
pub struct Hooks {
    pub app: ReadApp,
    pub drew: Drew,
    pub clicked: Clicked,
    /// Where a question's answers are.
    pub answers: Place,
    /// Where the button is that reads on in a preview.
    pub read_on: Place,
    pub text_boxes: TextBoxes,
    /// What has the window's keys.
    pub focus: FocusHandle,
    /// What has them while the help is open.
    pub help_focus: FocusHandle,
    /// An open preview's text, image or list, once there is one.
    pub preview: Option<Preview>,
    /// Where each pane's list is scrolled to.
    pub results: UniformListScrollHandle,
    pub history: UniformListScrollHandle,
}

const WORDS_SIZE: Pixels = px(13.);
/// Of titles, labels and what is said beside something larger.
const SMALL_SIZE: Pixels = px(12.);
const KEY_SIZE: Pixels = px(13.);
const BOX_HEIGHT: Pixels = px(32.);
/// Less high than the title that it is in.
const TITLE_BUTTON_HEIGHT: Pixels = px(22.);
const TITLE_BUTTON_INSET: Pixels = px(8.);
/// Fits its word in bold too, so that focus moves nothing.
const DOWNLOAD_WIDTH: Pixels = px(104.);
const LIMIT_WIDTH: Pixels = px(230.);
/// Of the pattern box: the limit's gives way before it does.
const LEAST_PATTERN_WIDTH: Pixels = px(120.);
const RESULT_HEIGHT: Pixels = px(22.);
const ENTRY_HEIGHT: Pixels = px(42.);
const PREVIEW_HEIGHT: Pixels = px(20.);
/// Of a question's buttons, which are beside two lines of words.
const ANSWER_HEIGHT: Pixels = px(30.);
/// Of a sheet's field.
const FIELD_HEIGHT: Pixels = px(30.);
/// Of a field in a sheet that has no room for its words otherwise.
const LEAST_FIELD_HEIGHT: Pixels = px(20.);
const LABEL_WIDTH: Pixels = px(72.);
/// From a field's label to its value's text: To's box has an edge and a space.
const VALUE_INSET: Pixels = px(9.);
/// Between the window's edge and what is in it.
const WINDOW_INSET: Pixels = px(12.);
/// Between a pane's edge and what is in it.
const INSET: Pixels = px(10.);
/// What a list's items keep free on the right, where the scrollbar lies.
const BAR_INSET: Pixels = px(18.);
/// Of a result's columns, and what is between them.
const MARK_WIDTH: Pixels = px(7.);
const DATE_WIDTH: Pixels = px(160.);
const SIZE_WIDTH: Pixels = px(64.);
const COLUMN_GAP: Pixels = px(12.);
/// What a result's key is left before a column is dropped for it.
const LEAST_KEY_WIDTH: Pixels = px(160.);

/// The height of an item of `pane` in a window of this scale: a whole number of
/// device pixels, as gpui would make it, so that a list's length is its items'.
pub fn item_height(pane: Pane, scale: f32) -> Pixels {
    let height = match pane {
        Pane::Results => RESULT_HEIGHT,
        Pane::History => ENTRY_HEIGHT,
    };
    item_height_of(height, scale)
}

fn item_height_of(height: Pixels, scale: f32) -> Pixels {
    (height * scale).round() / scale
}

/// How many whole items of `pane` a height has room for: the one decider.
pub fn items_in(pane: Pane, height: Pixels, scale: f32) -> usize {
    whole(height, item_height(pane, scale))
}

/// How many times `each` goes into `height`.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a negative count becomes 0, and a window's height is far below 2^24"
)]
pub fn whole(height: Pixels, each: Pixels) -> usize {
    (height / each).floor() as usize
}

/// Which columns are beside a result's key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Columns {
    DateAndSize,
    Size,
    None,
}

impl Columns {
    /// Those that a pane of this width has room for: the one decider. The key
    /// is the last to give way.
    fn in_width(width: Pixels) -> Self {
        let key = width - INSET - BAR_INSET - MARK_WIDTH - COLUMN_GAP;
        let beside_size = key - SIZE_WIDTH - COLUMN_GAP;
        if beside_size - DATE_WIDTH - COLUMN_GAP >= LEAST_KEY_WIDTH {
            Columns::DateAndSize
        } else if beside_size >= LEAST_KEY_WIDTH {
            Columns::Size
        } else {
            Columns::None
        }
    }
}

/// The colours, from the theme's. What tells one thing from another is 3:1 or
/// more from its ground, and text 4.5:1, which a test holds.
#[derive(Debug, Clone, Copy)]
struct Colors {
    background: Hsla,
    /// A pane's and a box's.
    surface: Hsla,
    text: Hsla,
    dim: Hsla,
    /// Of a box, a button or a pane.
    edge: Hsla,
    /// Between a pane's title and what is in it.
    divider: Hsla,
    accent: Hsla,
    /// Under the selected row, the sheet's field that has the keys and what is
    /// selected in a text box, whose words are all `text`.
    selected: Hsla,
    /// Under what is selected in a text box that hasn't the keys.
    left_selected: Hsla,
    alert: Hsla,
}

impl Colors {
    fn new(theme: &Theme) -> Self {
        let dark = theme.is_dark();
        Colors {
            background: theme.sidebar,
            surface: theme.background,
            text: theme.foreground,
            dim: theme.muted_foreground,
            // The theme's border is for lines nobody needs to see.
            edge: theme
                .muted_foreground
                .opacity(if dark { 0.65 } else { 0.85 }),
            divider: theme.border,
            accent: theme.blue,
            selected: theme.blue.opacity(if dark { 0.4 } else { 0.3 }),
            left_selected: theme.muted_foreground.opacity(0.35),
            alert: theme.red,
        }
    }

    /// Of words of this tone, those that are plain being `plain`.
    fn of(&self, tone: Tone, plain: Hsla) -> Hsla {
        match tone {
            Tone::Plain => plain,
            Tone::Question => self.accent,
            Tone::Alert => self.alert,
        }
    }
}

/// What a screen is drawn with, whichever it is: the theme's colours and fonts.
#[derive(Clone)]
pub struct Paint {
    /// The theme's, for a system that hides its scrollbars, or always shown.
    scrollbars: ScrollbarMode,
    text_system: Rc<WindowTextSystem>,
    words: SharedString,
    keys: SharedString,
    colors: Colors,
}

/// What every part of an open bucket's screen is drawn with: how much room there
/// was in the last frame, too.
pub struct Look {
    paint: Paint,
    room: Room,
    hooks: Hooks,
    /// The key that goes back.
    back_chord: &'static str,
}

impl Paint {
    pub fn new(window: &Window, cx: &Gpui) -> Self {
        let theme = cx.theme();
        Paint {
            scrollbars: if cx.should_auto_hide_scrollbars() {
                theme.scrollbar_mode
            } else {
                ScrollbarMode::Always
            },
            text_system: window.text_system().clone(),
            words: theme.font_family.clone(),
            keys: theme.mono_font_family.clone(),
            colors: Colors::new(theme),
        }
    }

    /// The measure of small words.
    pub fn small(&self) -> Measure {
        self.measure_of(&self.words, SMALL_SIZE)
    }

    fn measure_of(&self, family: &SharedString, size: Pixels) -> Measure {
        Measure {
            text_system: self.text_system.clone(),
            font: font(family.clone()),
            size,
        }
    }

    /// The edge of a control or a pane, with a ring while it is `focused`.
    fn framed(&self, id: &'static str, role: Role, focused: bool) -> Stateful<Div> {
        let frame = div()
            .id(id)
            .debug_selector(|| id.to_owned())
            .role(role)
            .rounded(px(6.))
            .border_1()
            .border_color(self.colors.edge)
            .bg(self.colors.surface);
        if !focused {
            return frame;
        }
        let ring = BoxShadow {
            spread_radius: px(2.),
            ..BoxShadow::new(px(0.), px(0.), self.colors.accent.opacity(0.35))
        };
        frame.border_color(self.colors.accent).shadow(vec![ring])
    }

    /// How a text box looks inside its frame.
    fn box_style(&self) -> Style {
        Style {
            measure: self.measure_of(&self.keys, KEY_SIZE),
            empty: None,
            text: self.colors.text,
            caret: self.colors.accent,
            selected: self.colors.selected,
            left_selected: self.colors.left_selected,
            padding: px(8.),
            above: false,
        }
    }

    /// A text box's frame, for its `TextBox::element`.
    fn box_frame(
        &self,
        id: &'static str,
        label: impl Into<SharedString>,
        text: &LineBox,
        focused: bool,
    ) -> Stateful<Div> {
        // No font here, or the box's menu would have it.
        has_keys(self.framed(id, Role::TextInput, focused), focused)
            .aria_label(label)
            .aria_value(drawn(text.value()))
            .w_full()
            .h(BOX_HEIGHT)
            .max_h_full()
            .overflow_hidden()
    }

    /// A line of words, cut with `…` where it doesn't fit.
    fn line(&self, id: impl Into<ElementId>, words: impl AsRef<str>) -> Div {
        div().min_w_0().truncate().child(text(id, words))
    }

    /// A line of small dim words.
    fn aside(&self, id: impl Into<ElementId>, words: impl AsRef<str>) -> Div {
        self.line(id, words)
            .text_size(SMALL_SIZE)
            .text_color(self.colors.dim)
    }
}

impl Look {
    pub fn new(room: Room, hooks: Hooks, window: &Window, cx: &Gpui) -> Self {
        Look {
            paint: Paint::new(window, cx),
            room,
            hooks,
            back_chord: keys::back_chord(cx.platform_info().os),
        }
    }

    /// The width of `part`, for the words that must fit it.
    fn width(&self, part: Part) -> usize {
        pixels(self.room.of(part).width)
    }

    /// Fills its parent, and tells when that is another size than in the last
    /// frame.
    fn measured(&self, part: Part) -> impl gpui::IntoElement {
        let drew = Rc::clone(&self.hooks.drew);
        measured(
            self.room.of(part),
            self.room.scale(),
            move |size, window, cx| drew(part, size, window, cx),
        )
    }

    /// Let a click on `element` be one on `target`.
    fn clicked(&self, element: Stateful<Div>, target: Target) -> Stateful<Div> {
        let clicked = Rc::clone(&self.hooks.clicked);
        on_click(element, move |window, cx| clicked(target, window, cx))
    }
}

/// A width in whole pixels, for the words that must fit it.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a window's width is no less than 0 and far below 2^24"
)]
fn pixels(width: Pixels) -> usize {
    f32::from(width) as usize
}

/// Fills its parent, and tells when that is another size than `last`, which it
/// had in the last frame at `scale`.
fn measured(
    last: Size<Pixels>,
    scale: f32,
    drew: impl Fn(Size<Pixels>, &mut Window, &mut Gpui) + 'static,
) -> impl gpui::IntoElement {
    canvas(
        move |bounds, window, cx| {
            if bounds.size != last || window.scale_factor() != scale {
                drew(bounds.size, window, cx);
            }
        },
        |_, (), _, _| {},
    )
    .absolute()
    .inset_0()
}

/// Fills its parent, and notes in `place` where that is.
fn noted(place: &Place) -> impl gpui::IntoElement {
    let place = Rc::clone(place);
    canvas(
        move |bounds, window, _| {
            let hitbox = window.insert_hitbox(bounds, HitboxBehavior::Normal);
            *place.borrow_mut() = Some(hitbox);
        },
        |_, (), _, _| {},
    )
    .absolute()
    .inset_0()
}

/// Do this on a click on `element`, and on nothing that it lies on.
fn on_click(
    element: Stateful<Div>,
    clicked: impl Fn(&mut Window, &mut Gpui) + 'static,
) -> Stateful<Div> {
    element.on_click(move |_, window, cx| {
        cx.stop_propagation();
        clicked(window, cx);
    })
}

/// Every text but a box's is made here: a key, a glob, a path or an error can
/// have a character that breaks the line or isn't seen, and so has any words
/// that hold one.
pub fn text(id: impl Into<ElementId>, words: impl AsRef<str>) -> Text {
    Text::new(id.into(), drawn(words.as_ref()))
}

/// Tell a screen reader that `element` has the keys, if it is `focused`. One
/// element in a frame may be: gpui panics on a second.
fn has_keys(element: Stateful<Div>, focused: bool) -> Stateful<Div> {
    if focused {
        element.aria_active_descendant()
    } else {
        element
    }
}

/// What a screen's parts are in, one above the other.
fn whole_window(paint: &Paint) -> Div {
    div()
        .relative()
        .size_full()
        .flex()
        .flex_col()
        .gap(px(10.))
        .p(WINDOW_INSET)
        .bg(paint.colors.background)
        .text_color(paint.colors.text)
        .font_family(paint.words.clone())
        .text_size(WORDS_SIZE)
        .line_height(px(18.))
}

/// The whole window, `now` being what listings' ages are counted to.
pub fn screen(app: &App, now: ListedAt, look: &Rc<Look>, window: &Window, cx: &Gpui) -> Div {
    let covered = !app.takes_mouse();
    // The mouse reaches what is in a preview, which is one of the panes.
    let (under, over) = match app.look() {
        Some(_) => (covered, false),
        None => (false, covered),
    };
    whole_window(&look.paint)
        .child(
            div()
                .flex()
                .flex_none()
                .items_end()
                .gap(px(10.))
                .child(back(app, look))
                .child(pattern(app, look))
                .children(limit(app, look))
                .child(download(app, look)),
        )
        .children(under.then(cover))
        .child(div().flex().flex_1().min_h_0().gap(px(10.)).map(|panes| {
            match (app.look(), app.sheet()) {
                (Some(open), _) => panes.child(preview::pane(app, open, look, window, cx)),
                (None, Some(sheet)) => panes
                    .child(sheet_pane(app, sheet, look))
                    .child(history(app, now, look)),
                (None, None) => panes
                    .child(results(app, now, look))
                    .child(history(app, now, look)),
            }
        }))
        // Before the status area, whose answers take a click all the same.
        .children(over.then(cover))
        .child(status_lines(app, now, look))
}

/// Over the whole window where the mouse does nothing: whatever was drawn before
/// it has no click, no wheel and no scrollbar.
pub fn cover() -> Div {
    div().absolute().inset_0().occlude()
}

/// The button that goes back to the start screen. No key of its own needs it, so
/// it is no stop for Tab, and a click leaves the keys where they are. It is dimmed
/// under a cover.
fn back(app: &App, look: &Look) -> impl gpui::IntoElement {
    let clicked = Rc::clone(&look.hooks.clicked);
    let chord = look.back_chord;
    Button::new("back")
        .debug_selector(|| "back".to_owned())
        .label("‹ Back")
        .accessibility_label("Back")
        .tooltip(format!(
            "Open another bucket, or change the options ({chord})"
        ))
        .tab_stop(false)
        .disabled(!app.takes_mouse())
        .h(BOX_HEIGHT)
        .border_color(look.paint.colors.edge)
        .text_size(WORDS_SIZE)
        .on_click(move |_, window, cx| {
            cx.stop_propagation();
            clicked(Target::Back, window, cx);
        })
}

fn pattern(app: &App, look: &Look) -> impl gpui::IntoElement {
    let focused = app.has_keys(Focus::Pattern);
    // A long name gives way to the glob, but for the `/` that tells the two
    // apart. The status area has all of it.
    let bucket = div()
        .flex()
        .flex_none()
        .max_w(gpui::relative(0.5))
        .text_color(look.paint.colors.dim)
        .font_family(look.paint.keys.clone())
        .text_size(KEY_SIZE)
        .child(look.paint.line("bucket", format!("s3://{}", app.bucket())))
        .child(div().flex_none().child(text("bucket-end", "/")))
        .into_any_element();
    div()
        .flex()
        .flex_col()
        .flex_1()
        .min_w(LEAST_PATTERN_WIDTH)
        .gap(px(4.))
        .child(label(
            look.paint.aside("pattern-label", "Pattern"),
            help(app, look),
        ))
        .child(text_box(
            BoxId::Pattern,
            "Pattern",
            app.pattern(),
            focused,
            look,
            Some(bucket),
        ))
}

/// A box's label, and the button of the help beside it.
fn label(words: Div, help: impl gpui::IntoElement) -> Div {
    let line = div().flex().items_center().gap(px(8.));
    line.child(words).child(help)
}

fn help(app: &App, look: &Look) -> impl gpui::IntoElement {
    let it = help::Help {
        of: HelpOf::Bucket,
        delimiter: app.delimiter(),
        tab: app.help(),
        keymap: app.keymap(),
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

/// The limit control, while the core shows it.
fn limit(app: &App, look: &Look) -> Option<impl gpui::IntoElement> {
    let limit = app.limit_box()?;
    let LimitWords { label, note } = status::limit_words(limit);
    let note_color = look.paint.colors.of(note.tone, look.paint.colors.dim);
    let focused = app.has_keys(Focus::Limit);
    Some(
        div()
            .flex()
            .flex_col()
            // In a window that is too narrow for all of the row it gives way.
            .flex_shrink(1.)
            .min_w_0()
            .w(LIMIT_WIDTH)
            .gap(px(4.))
            .child(
                div()
                    .flex()
                    .justify_between()
                    .gap(px(8.))
                    .child(look.paint.aside("limit-label", &label).flex_none())
                    .child(
                        look.paint
                            .aside("limit-found", note.words)
                            .text_color(note_color),
                    ),
            )
            .child(text_box(
                BoxId::Limit,
                label,
                limit.text(),
                focused,
                look,
                None,
            )),
    )
}

fn download(app: &App, look: &Look) -> impl gpui::IntoElement {
    let focused = app.has_keys(Focus::Download);
    let button = look.paint.framed("download", Role::Button, focused);
    let button = look
        .clicked(has_keys(button, focused), Target::Download)
        .aria_label("Download")
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .w(DOWNLOAD_WIDTH)
        .h(BOX_HEIGHT)
        .child(Text::new_inaccessible("Download".into()));
    if !app.takes_mouse() {
        // Under a cover, like Back.
        button.opacity(start::OUT_OF_USE)
    } else if focused {
        button.font_weight(FontWeight::SEMIBOLD)
    } else {
        button
    }
}

/// A text box's frame with its box in it, `before` coming before the text.
fn text_box(
    id: BoxId,
    label: impl Into<SharedString>,
    text: &LineBox,
    focused: bool,
    look: &Look,
    before: Option<AnyElement>,
) -> Stateful<Div> {
    let Hooks {
        text_boxes, focus, ..
    } = &look.hooks;
    let name = match id {
        BoxId::Pattern => "pattern",
        BoxId::Limit => "limit",
        BoxId::To => "to",
    };
    let style = Style {
        // The sheet's cover is under it: the one thing that the mouse reaches.
        above: id == BoxId::To,
        ..look.paint.box_style()
    };
    look.paint
        .box_frame(name, label, text, focused)
        .child(TextBox::element(text_boxes.get(id), style, before, focus))
}

/// A pane: its title, what is at the title's right end, and what is in it.
fn pane(
    id: &'static str,
    title: &str,
    end: impl IntoIterator<Item = AnyElement>,
    focused: bool,
    paint: &Paint,
) -> (Stateful<Div>, Div) {
    let title = title.trim();
    let line = paint.line("title", title);
    pane_with(id, title, line, end, focused, paint)
}

/// A [`pane`] named `name`, whose title is drawn already.
fn pane_with(
    id: &'static str,
    name: &str,
    title: Div,
    end: impl IntoIterator<Item = AnyElement>,
    focused: bool,
    paint: &Paint,
) -> (Stateful<Div>, Div) {
    let frame = paint
        .framed(id, Role::Group, focused)
        .aria_label(drawn(name))
        .flex()
        .flex_col()
        .min_w_0()
        .overflow_hidden()
        .child(
            div()
                .flex()
                .flex_none()
                .items_center()
                .justify_between()
                .gap(px(12.))
                .h(px(30.))
                .px(INSET)
                .border_b_1()
                .border_color(paint.colors.divider)
                .text_size(SMALL_SIZE)
                .child(
                    title
                        .flex_1()
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(paint.colors.text),
                )
                .children(end),
        );
    let body = div().relative().flex_1().min_h_0().my(px(4.));
    (frame, body)
}

/// A button for the end of a pane's title. A key does the same, so it is no stop
/// for Tab, and a click leaves the keys to the core.
fn title_button(
    id: &'static str,
    label: impl Into<SharedString>,
    tooltip: &'static str,
    paint: &Paint,
    clicked: impl Fn(&mut Window, &mut Gpui) + 'static,
) -> Button {
    let label = label.into();
    Button::new(id)
        .debug_selector(|| id.to_owned())
        .xsmall()
        .label(label.clone())
        .accessibility_label(label)
        .tooltip(tooltip)
        .tab_stop(false)
        .flex_none()
        .h(TITLE_BUTTON_HEIGHT)
        .px(TITLE_BUTTON_INSET)
        .border_color(paint.colors.edge)
        .on_click(move |_, window, cx| {
            cx.stop_propagation();
            clicked(window, cx);
        })
}

/// How many files are marked, at the right of a pane's title.
fn marks(total: Matched, paint: &Paint) -> Option<AnyElement> {
    let words = status::marks_words(total)?;
    Some(paint.aside("aside", words).flex_none().into_any_element())
}

/// The items of `pane`, `len` of them: those in view, and a scrollbar while
/// there are more.
fn list(pane: Pane, len: usize, now: ListedAt, look: &Rc<Look>) -> Div {
    let (id, bar, handle) = match pane {
        Pane::Results => ("results-list", "results-bar", &look.hooks.results),
        Pane::History => ("history-list", "history-bar", &look.hooks.history),
    };
    let items = {
        let look = Rc::clone(look);
        move |shown: Range<usize>, _: &mut Window, cx: &mut Gpui| {
            let app = (look.hooks.app)(cx);
            let item = |index| match pane {
                Pane::Results => result(app, index, &look),
                Pane::History => entry(app, index, now, &look),
            };
            shown.filter_map(item).collect::<Vec<_>>()
        }
    };
    scrolled(id, bar, len, handle, items, &look.paint)
}

/// Fills its parent with a list, `items` being those in view, and a scrollbar.
fn scrolled(
    id: &'static str,
    bar: &'static str,
    len: usize,
    handle: &UniformListScrollHandle,
    items: impl Fn(Range<usize>, &mut Window, &mut Gpui) -> Vec<Stateful<Div>> + 'static,
    paint: &Paint,
) -> Div {
    let (thumb, held) = (paint.colors.edge, paint.colors.dim);
    div()
        .absolute()
        .inset_0()
        .child(
            uniform_list(id, len, items)
                .track_scroll(handle)
                .with_sizing_behavior(ListSizingBehavior::Auto)
                .debug_selector(|| id.to_owned())
                .absolute()
                .inset_0(),
        )
        .child(
            div().absolute().inset_0().child(
                Scrollbar::vertical(handle)
                    .id(bar)
                    .mode(paint.scrollbars)
                    .styles(|styles| {
                        styles
                            .thumb(|style| style.bg(thumb).radius(px(3.)))
                            .thumb_hover(|style| style.bg(held).radius(px(4.)))
                            .thumb_active(|style| style.bg(held).radius(px(4.)))
                    }),
            ),
        )
}

/// An item of a pane's list. It is `row`'s wherever that moves to, so a press
/// on it and a release on what has taken its place are no click.
fn item(pane: Pane, row: RowRef, index: usize, selected: bool, look: &Look) -> Stateful<Div> {
    let item = div()
        // The derived `Debug` has every field, so no two rows share an id.
        .id(SharedString::from(format!("{row:?}")))
        .role(Role::ListItem)
        .aria_selected(selected)
        .debug_selector(|| match pane {
            Pane::Results => format!("result-{index}"),
            Pane::History => format!("entry-{index}"),
        })
        .w_full()
        .h(item_height(pane, look.room.scale()));
    let item = look.clicked(item, Target::Row(row));
    if selected {
        item.bg(look.paint.colors.selected)
    } else {
        item
    }
}

/// A pane that says why it has no items. What is wider than it is wrapped.
fn empty(said: &[Said], paint: &Paint) -> Div {
    let lines = said.iter().enumerate().map(|(i, said)| {
        div()
            .w_full()
            .text_center()
            .text_color(paint.colors.of(said.tone, paint.colors.dim))
            .child(text(("empty", i), &said.words))
    });
    div()
        .size_full()
        .flex()
        .flex_col()
        .justify_center()
        .gap(px(4.))
        .px(INSET)
        .children(lines)
}

/// The rows, or why there are none.
fn results(app: &App, now: ListedAt, look: &Rc<Look>) -> Stateful<Div> {
    let view = app.view();
    let (title, _) = status::results_title(app);
    let focused = app.has_keys(Focus::Results);
    let end = marks(view.marks().total(), &look.paint)
        .into_iter()
        .chain([preview::opener(app, look).into_any_element()]);
    let (frame, body) = pane("results", &title, end, focused, &look.paint);
    let frame = has_keys(frame, focused).flex_1();
    let body = body.child(look.measured(Part::Results));
    frame.child(match status::instead_of_rows(app) {
        Some(said) => body.child(empty(&said, &look.paint)),
        None => body.child(
            list(Pane::Results, view.results_len(), now, look)
                .font_family(look.paint.keys.clone())
                .text_size(KEY_SIZE),
        ),
    })
}

/// A row, as `ls` shows it, after its mark; dim while it is an earlier query's.
fn result(app: &App, index: usize, look: &Look) -> Option<Stateful<Div>> {
    let view = app.view();
    let row = view.results_row(index)?;
    let named = view.row_ref(Pane::Results, index)?;
    let sizes = decimal_format();
    let columns = match row {
        ResultsRow::Match(item) => match_columns(item, sizes),
        ResultsRow::Marked(mark) => object_columns(mark.object(), sizes),
    };
    let marked = view.marks().contains(row.key());
    let selected = app.has_keys(Focus::Results) && index == view.results_scroll().selected();
    let (_, old) = status::results_title(app);
    let (with_date, with_size) = match Columns::in_width(look.room.of(Part::Results).width) {
        Columns::DateAndSize => (true, true),
        Columns::Size => (false, true),
        Columns::None => (false, false),
    };
    // Dim words can't be read on the selected row's ground.
    let beside = if selected {
        look.paint.colors.text
    } else {
        look.paint.colors.dim
    };
    let key_color = if old { beside } else { look.paint.colors.text };
    // From the pane's edge, so that the small dot is no small thing to hit.
    let mark = div()
        .id("mark")
        .debug_selector(|| format!("mark-{index}"))
        .flex()
        .flex_none()
        .items_center()
        .justify_end()
        .h_full()
        .w(INSET + MARK_WIDTH)
        .child(div().size(MARK_WIDTH).rounded_full().bg(if marked {
            look.paint.colors.accent
        } else {
            gpui::transparent_black()
        }));
    let row = item(Pane::Results, named, index, selected, look)
        .aria_toggled(if marked {
            Toggled::True
        } else {
            Toggled::False
        })
        .flex()
        .items_center()
        .pr(BAR_INSET)
        .gap(COLUMN_GAP)
        .child(look.clicked(mark, Target::Mark(named)))
        .children(with_date.then(|| {
            look.paint
                .line("date", columns.date.unwrap_or_default())
                .flex_none()
                .w(DATE_WIDTH)
                .text_color(beside)
        }))
        .children(with_size.then(|| {
            look.paint
                .line("size", columns.size)
                .flex_none()
                .w(SIZE_WIDTH)
                .text_right()
                .text_color(beside)
        }))
        .child(
            look.paint
                .line("key", columns.key)
                .flex_1()
                .text_color(key_color),
        );
    Some(row)
}

/// The marked files' entry, then the session's history, newest first.
fn history(app: &App, now: ListedAt, look: &Rc<Look>) -> Stateful<Div> {
    let focused = app.has_keys(Focus::History);
    let (frame, body) = pane("history", "History", None, focused, &look.paint);
    let frame = has_keys(frame, focused)
        .flex_none()
        .w(gpui::relative(0.32))
        .max_w(px(380.));
    let body = body.child(look.measured(Part::History));
    frame.child(match app.view().history_len() {
        0 => body.child(empty(&[status::no_queries()], &look.paint)),
        len => body.child(list(Pane::History, len, now, look)),
    })
}

fn entry(app: &App, index: usize, now: ListedAt, look: &Look) -> Option<Stateful<Div>> {
    let view = app.view();
    let item_at = view.history_item(index)?;
    let named = view.row_ref(Pane::History, index)?;
    let selected = app.has_keys(Focus::History) && index == view.history_scroll().selected();
    let measure = look.paint.small();
    let inset = f32::from(INSET + BAR_INSET) as usize;
    let width = look.width(Part::History).saturating_sub(inset);
    let download = downloads::of_entry(view.downloads(), &item_at.download_of());
    let download = download.as_ref();
    // The marked files' line is words, and a query's a glob.
    let (first, state) = match item_at {
        HistoryItem::Marked => (
            look.paint
                .line("glob", status::marked_words(view.marks().total())),
            status::marked_state(download, &measure, width),
        ),
        HistoryItem::Query(entry) => (
            look.paint
                .line("glob", entry.glob())
                .font_family(look.paint.keys.clone()),
            status::history_state(entry, download, now, &measure, width),
        ),
    };
    let entry = item(Pane::History, named, index, selected, look)
        .flex()
        .flex_col()
        .justify_center()
        .pl(INSET)
        .pr(BAR_INSET)
        .child(first)
        // Its indent is for the terminal, whose mark stands in it.
        .child(
            look.paint
                .aside("state", state.trim_start())
                .text_color(if selected {
                    look.paint.colors.text
                } else {
                    look.paint
                        .colors
                        .of(status::entry_tone(download), look.paint.colors.dim)
                }),
        );
    Some(entry)
}

/// An empty strip that goes when the height is needed.
fn space(height: f32) -> Div {
    div().h(px(height)).min_h_0()
}

/// The directory that the sheet's To names, under To's text, when the text
/// doesn't say it. In a window too low for the sheet's words it gives way.
fn directory(sheet: &Sheet, look: &Look) -> Option<Div> {
    let directory = sheet.directory()?;
    let before = f32::from(INSET + LABEL_WIDTH + VALUE_INSET);
    let around = (before + f32::from(INSET)).ceil() as usize;
    let lines = status::last_lines(
        &directory.to_string_lossy(),
        &look.paint.measure_of(&look.paint.keys, SMALL_SIZE),
        look.width(Part::Results).saturating_sub(around),
        status::DIRECTORY_LINES,
    );
    let lines = lines.into_iter().enumerate();
    Some(
        div()
            .min_h_0()
            .overflow_hidden()
            .pl(px(before))
            .font_family(look.paint.keys.clone())
            .children(lines.map(|(i, line)| look.paint.aside(("directory", i), line))),
    )
}

/// The download sheet: its fields, then what a start would do or why it
/// can't, then the first local paths.
fn sheet_pane(app: &App, sheet: &Sheet, look: &Look) -> Stateful<Div> {
    let view = app.view();
    let marks = marks(view.marks().total(), &look.paint);
    let (frame, body) = pane("sheet", "Download", marks, true, &look.paint);
    let plan = sheet::plan(sheet, view);
    let said = match &plan {
        Ok(plan) => status::plan_words(plan.total(), plan.set(), plan.elsewhere()),
        Err(refusal) => sheet::refusal_words(refusal),
    };
    let fields = Field::ALL.into_iter().flat_map(|field| {
        let under = match field {
            Field::To => directory(sheet, look).map(gpui::IntoElement::into_any_element),
            Field::What | Field::Paths | Field::Flatten => None,
        };
        let field = sheet_field(app, sheet, field, look).into_any_element();
        [Some(field), under].into_iter().flatten()
    });

    // The paths take the room that the rest leaves.
    let room = whole(look.room.of(Part::Preview).height, PREVIEW_HEIGHT);
    let preview = plan.as_ref().ok().map(|plan| plan.preview(room));
    let (paths, unseen) = preview.map_or_else(Default::default, |list| (list.lines, list.more));
    let paths = paths.into_iter().enumerate().map(|(i, line)| {
        let words = look.paint.aside(("path", i), format!("→ {}", line.words()));
        let words = words.h(PREVIEW_HEIGHT).font_family(look.paint.keys.clone());
        if line.keeps_end() {
            words.text_ellipsis_start()
        } else {
            words.text_color(look.paint.colors.alert)
        }
    });
    let said_color = if plan.is_ok() {
        look.paint.colors.text
    } else {
        look.paint.colors.alert
    };
    // With too little height the paths go first, and then the fields and the
    // spaces shrink, so that the plan's words are the last to be cut.
    let content = div()
        .size_full()
        .flex()
        .flex_col()
        .children(fields)
        .child(space(10.))
        .child(
            div()
                .flex_none()
                .px(INSET)
                .debug_selector(|| "plan".to_owned())
                .text_color(said_color)
                .child(text("plan", said)),
        )
        .children(plan.is_ok().then(|| {
            div()
                .flex_none()
                .px(INSET)
                .debug_selector(|| "overwrites".to_owned())
                .text_color(look.paint.colors.dim)
                .child(text("overwrites", sheet::OVERWRITES))
        }))
        .child(space(6.))
        .child(
            div()
                .relative()
                .flex_1()
                .min_h_0()
                .px(INSET)
                .debug_selector(|| "preview".to_owned())
                .overflow_hidden()
                .child(look.measured(Part::Preview))
                .children(paths)
                .children(unseen.map(|unseen| {
                    look.paint
                        .aside("unseen", format!("… and {unseen} more"))
                        .h(PREVIEW_HEIGHT)
                })),
        );
    // The results' room is told of while the sheet is over them, too.
    let body = body.child(look.measured(Part::Results)).child(content);
    frame.flex_1().child(body)
}

/// A field of the sheet: its label and its value, between `‹ ›` when the
/// arrows change it.
fn sheet_field(app: &App, sheet: &Sheet, field: Field, look: &Look) -> Stateful<Div> {
    let focused = sheet.field() == field;
    let changes = sheet.arrows_change(field, app.view());
    let value = match field {
        Field::To => None,
        Field::What => Some(sheet::what_words(sheet, app.view())),
        Field::Paths => Some(sheet.paths_words().to_owned()),
        Field::Flatten => Some(sheet.flatten_words().to_owned()),
    };
    // To's box has the keys itself.
    let row = has_keys(div().id(field.label()), focused && value.is_some())
        .role(Role::ListItem)
        .debug_selector(|| field.label().to_owned())
        .aria_label(field.label())
        .aria_selected(focused)
        .flex()
        .items_center()
        .h(FIELD_HEIGHT)
        .min_h(LEAST_FIELD_HEIGHT)
        .px(INSET)
        .child(
            div()
                .flex_none()
                .w(LABEL_WIDTH)
                .text_color(if focused {
                    look.paint.colors.text
                } else {
                    look.paint.colors.dim
                })
                .child(Text::new_inaccessible(field.label().into())),
        );
    let row = if focused {
        row.font_weight(FontWeight::SEMIBOLD)
            .bg(look.paint.colors.selected)
    } else {
        row
    };
    let Some(words) = value else {
        return row.child(
            div()
                .flex_1()
                .min_w_0()
                .h_full()
                .font_weight(FontWeight::NORMAL)
                .child(text_box(
                    BoxId::To,
                    field.label(),
                    sheet.to(),
                    focused,
                    look,
                    None,
                )),
        );
    };
    let arrow = |id: &'static str, arrow: &'static str| div().flex_none().child(text(id, arrow));
    // In line with the text in To's box.
    let value = div()
        .flex()
        .flex_1()
        .min_w_0()
        .pl(VALUE_INSET)
        .gap(px(6.))
        .children(changes.then(|| arrow("previous", "‹")))
        .child(look.paint.line("value", words))
        .children(changes.then(|| arrow("next", "›")));
    row.child(value)
}

/// The question's answers, each a button. No key of its own needs them, so they are
/// no stops for Tab, and a click leaves the keys where they are.
fn answers(app: &App, words: &QuestionWords, look: &Look) -> Div {
    let QuestionWords { asks: _, yes, no } = words;
    let button = |says, id: &'static str, label: &'static str| {
        let answer = app.view().answer(says)?;
        let clicked = Rc::clone(&look.hooks.clicked);
        // One for each question, or a press on another's would do.
        let button = Button::new(SharedString::from(format!("{answer:?}")))
            .debug_selector(|| id.to_owned())
            .label(label)
            .tab_stop(false)
            .h(ANSWER_HEIGHT)
            .text_size(WORDS_SIZE)
            .border_color(look.paint.colors.edge)
            .on_click(move |_, window, cx| {
                cx.stop_propagation();
                clicked(Target::Answer(answer), window, cx);
            });
        Some(match says {
            // It loses something.
            Says::Yes => button.text_color(look.paint.colors.alert),
            Says::No => button,
        })
    };
    div()
        .relative()
        .flex()
        .flex_none()
        .gap(px(8.))
        .child(noted(&look.hooks.answers))
        .children(button(Says::No, "answer-no", no.button))
        .children(button(Says::Yes, "answer-yes", yes.button))
}

/// The status line, and the hints for where the keys go or why nothing was done.
/// With a question, that and its keys in their place, and its answers beside them.
fn status_lines(app: &App, now: ListedAt, look: &Look) -> impl gpui::IntoElement {
    let view = app.view();
    let line = status::line(app, now);
    let (small, width) = (look.paint.small(), look.width(Part::Status));
    let question = status::question(app);
    let StatusWords { left, right } = match &question {
        Some(QuestionWords {
            asks,
            yes: _,
            no: _,
        }) => StatusWords {
            left: Said {
                words: asks.clone(),
                tone: Tone::Question,
            },
            right: Vec::new(),
        },
        None => status::words(&line, &small, width),
    };
    let bucket = status::bucket_words(app, &small, width);
    let color = look.paint.colors.of(left.tone, look.paint.colors.text);
    let weight = match left.tone {
        Tone::Question => FontWeight::SEMIBOLD,
        Tone::Plain | Tone::Alert => FontWeight::NORMAL,
    };
    let left = look.paint.line("said", left.words).flex_1();
    let left = left.font_weight(weight).text_color(color);
    let right = right.into_iter().enumerate().map(|(i, said)| {
        let color = look.paint.colors.of(said.tone, look.paint.colors.dim);
        look.paint
            .aside(("beside", i), said.words)
            .text_color(color)
    });
    let hints = match view.refused() {
        Some(refused) => look
            .paint
            .line("hints", status::refused_words(refused))
            .text_size(SMALL_SIZE)
            .text_color(look.paint.colors.alert),
        None => {
            let keys = question.iter().flat_map(|it| [&it.yes, &it.no]);
            let keys = keys.filter_map(|answer| answer.by_key.as_deref());
            // Ctrl-C is no quit here.
            let hints = status::current_hints(app)
                .iter()
                .filter(|hint| !hint.is_ctrl_c())
                .map(|hint| hint.words);
            let mut hints: Vec<&str> = hints.collect();
            if let Some(preview) = status::look_hint(app) {
                // Before how to quit.
                hints.insert(hints.len().saturating_sub(1), preview);
            }
            let offers = status::offer_hints(app);
            let offers: Vec<String> = offers.iter().map(ToString::to_string).collect();
            // Before how to close.
            let at = hints.len().saturating_sub(1);
            hints.splice(at..at, offers.iter().map(String::as_str));
            let words: Vec<&str> = keys.chain(hints).collect();
            look.paint.aside("hints", words.join(status::SEPARATOR))
        }
    };
    let lines = div()
        .flex()
        .flex_col()
        .flex_1()
        .min_w_0()
        .gap(px(2.))
        .child(
            div()
                .flex()
                .justify_between()
                .text_size(SMALL_SIZE)
                .child(left)
                .child(div().flex().flex_none().children(right)),
        )
        .child(hints);
    div()
        .id("status")
        .debug_selector(|| "status".to_owned())
        .role(Role::Status)
        .flex()
        .flex_col()
        .flex_none()
        .gap(px(2.))
        .child(look.paint.aside("bucket-name", bucket))
        .child(
            div()
                .relative()
                .flex()
                .items_center()
                .gap(px(12.))
                .child(look.measured(Part::Status))
                .child(lines)
                .children(question.map(|words| answers(app, &words, look))),
        )
}

#[cfg(test)]
mod tests {
    use gpui::{Rgba, TestAppContext};
    use gpui_component::ThemeMode;

    use super::*;

    /// As WCAG has it, of `on`, which may be see-through, on `ground`.
    fn contrast(on: Hsla, ground: Hsla) -> f32 {
        let luminance = |color: Hsla| {
            let Rgba { r, g, b, a } = color.into();
            assert!((a - 1.).abs() < 0.001, "{color:?} is see-through");
            let linear = |c: f32| match c {
                c if c <= 0.04045 => c / 12.92,
                c => ((c + 0.055) / 1.055).powf(2.4),
            };
            0.2126 * linear(r) + 0.7152 * linear(g) + 0.0722 * linear(b)
        };
        let (a, b) = (luminance(ground.blend(on)), luminance(ground));
        (a.max(b) + 0.05) / (a.min(b) + 0.05)
    }

    #[gpui::test]
    fn everything_that_must_be_seen_stands_out_in_both_themes(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        for mode in [ThemeMode::Light, ThemeMode::Dark] {
            let colors = cx.update(|cx| {
                Theme::change(mode, None, cx);
                Colors::new(cx.theme())
            });
            let Colors {
                background,
                surface,
                text,
                dim,
                edge,
                // Only the title above it says what it does too.
                divider: _,
                accent,
                selected,
                left_selected,
                alert,
            } = colors;
            let selected = surface.blend(selected);
            let left_selected = surface.blend(left_selected);
            for (what, on, ground, least) in [
                ("text", text, surface, 4.5),
                ("text", text, background, 4.5),
                ("dim words", dim, surface, 4.5),
                ("dim words", dim, background, 4.5),
                ("alert", alert, surface, 4.5),
                ("alert", alert, background, 4.5),
                ("question", accent, background, 4.5),
                ("selected row's text", text, selected, 4.5),
                ("selected row's mark", accent, selected, 3.),
                ("edge", edge, surface, 3.),
                ("edge", edge, background, 3.),
                ("focused edge", accent, surface, 3.),
                ("selected row", selected, surface, 1.5),
                ("text selected elsewhere", text, left_selected, 4.5),
                ("what is selected elsewhere", left_selected, surface, 1.2),
            ] {
                let is = contrast(on, ground);
                assert!(is >= least, "{what} in {mode:?}: {is:.2} < {least}");
            }
        }
    }

    #[test]
    fn the_key_is_the_last_column_to_give_way() {
        for (width, want) in [
            (700., Columns::DateAndSize),
            (455., Columns::DateAndSize),
            (454., Columns::Size),
            (283., Columns::Size),
            (282., Columns::None),
            (0., Columns::None),
        ] {
            assert_eq!(Columns::in_width(px(width)), want, "{width}");
        }
    }
}
