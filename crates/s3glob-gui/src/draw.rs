//! Draws [`App`]. It reads state only; the words come from the core's `status`
//! and `sheet`.
//!
//! ```text
//! Pattern                                    Raise 100 to   100+ found
//! [ s3://bucket/glob                       ] [ 1000          ] [ Download ]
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
//! Each pane's items are in a gpui list, which makes only those in view. What a
//! click is on is said here, by the element that takes it.

use std::ops::Range;
use std::rc::Rc;

use gpui::{
    AnyElement, App as Gpui, BoxShadow, Div, ElementId, FontWeight, Hsla, InteractiveElement as _,
    IntoElement as _, ListSizingBehavior, MouseButton, ParentElement as _, Pixels, Role,
    SharedString, Size, Stateful, StatefulInteractiveElement as _, Styled as _, Text, Toggled,
    UniformListScrollHandle, Window, WindowTextSystem, canvas, div, fill, font, point, px, size,
    uniform_list,
};
use gpui_component::scroll::{Scrollbar, ScrollbarMode};
use gpui_component::{ActiveTheme as _, Theme};
use s3glob::app::downloads;
use s3glob::app::driver::{HistoryItem, ResultsRow, RowRef, Target};
use s3glob::app::input::Pane;
use s3glob::app::line_edit::LineBox;
use s3glob::app::sheet::{self, Field, Sheet};
use s3glob::app::state::{App, Focus};
use s3glob::app::status::{self, LimitWords, Said, StatusWords, Tone};
use s3glob::columns::{decimal_format, match_columns, object_columns};
use s3glob::session::ListedAt;

use crate::fit::{Measure, cursor_byte, drawn};
use crate::screen::{Part, Room};

/// Told the size that a part was drawn with, when it is another one.
pub type Drew = Rc<dyn Fn(Part, Size<Pixels>, &mut Window, &mut Gpui)>;

/// Told what a click is on.
pub type Clicked = Rc<dyn Fn(Target, &mut Window, &mut Gpui)>;

/// The state again, for the items that a list makes once it knows its size.
pub type ReadApp = Rc<dyn for<'a> Fn(&'a Gpui) -> &'a App>;

/// What the drawn parts reach of the screen that they are in.
pub struct Hooks {
    pub app: ReadApp,
    pub drew: Drew,
    pub clicked: Clicked,
    /// Where each pane's list is scrolled to.
    pub results: UniformListScrollHandle,
    pub history: UniformListScrollHandle,
}

const WORDS_SIZE: Pixels = px(13.);
/// Of titles, labels and what is said beside something larger.
const SMALL_SIZE: Pixels = px(12.);
const KEY_SIZE: Pixels = px(13.);
const BOX_HEIGHT: Pixels = px(32.);
/// Fits its word in bold too, so that focus moves nothing.
const DOWNLOAD_WIDTH: Pixels = px(104.);
const LIMIT_WIDTH: Pixels = px(230.);
const RESULT_HEIGHT: Pixels = px(22.);
const ENTRY_HEIGHT: Pixels = px(42.);
const PREVIEW_HEIGHT: Pixels = px(20.);
/// Of a sheet's field.
const FIELD_HEIGHT: Pixels = px(30.);
/// Of a field in a sheet that has no room for its words otherwise.
const LEAST_FIELD_HEIGHT: Pixels = px(20.);
const LABEL_WIDTH: Pixels = px(72.);
/// From a field's label to its value's text: To's box has an edge and a space.
const VALUE_INSET: Pixels = px(9.);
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
    /// Under the selected row and the sheet's field that has the keys, whose
    /// words are all `text`.
    selected: Hsla,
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

/// What every part is drawn with: the theme's colours and fonts, and how much
/// room there was in the last frame.
pub struct Look {
    room: Room,
    hooks: Hooks,
    /// The theme's, for a system that hides its scrollbars, or always shown.
    scrollbars: ScrollbarMode,
    text_system: Rc<WindowTextSystem>,
    words: SharedString,
    keys: SharedString,
    colors: Colors,
}

impl Look {
    pub fn new(room: Room, hooks: Hooks, window: &Window, cx: &Gpui) -> Self {
        let theme = cx.theme();
        Look {
            room,
            hooks,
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
    fn small(&self) -> Measure {
        self.small_in(&self.words)
    }

    fn small_in(&self, family: &SharedString) -> Measure {
        Measure {
            text_system: self.text_system.clone(),
            font: font(family.clone()),
            size: SMALL_SIZE,
        }
    }

    /// The width of `part` in whole pixels, for the words that must fit it.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a window's width is no less than 0 and far below 2^24"
    )]
    fn width(&self, part: Part) -> usize {
        f32::from(self.room.of(part).width) as usize
    }

    /// Fills its parent, and tells when that is another size than in the last
    /// frame.
    fn measured(&self, part: Part) -> impl gpui::IntoElement {
        let (drew, last) = (Rc::clone(&self.hooks.drew), self.room.of(part));
        let scale = self.room.scale();
        canvas(
            move |bounds, window, cx| {
                if bounds.size != last || window.scale_factor() != scale {
                    drew(part, bounds.size, window, cx);
                }
            },
            |_, (), _, _| {},
        )
        .absolute()
        .inset_0()
    }

    /// Let a click on `element` be one on `target`.
    fn clicked(&self, element: Stateful<Div>, target: Target) -> Stateful<Div> {
        let clicked = Rc::clone(&self.hooks.clicked);
        element.on_click(move |_, window, cx| {
            // What it lies on is not clicked too.
            cx.stop_propagation();
            clicked(target, window, cx);
        })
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

/// The whole window, `now` being what listings' ages are counted to.
pub fn screen(app: &App, now: ListedAt, look: &Rc<Look>) -> Div {
    div()
        .relative()
        .size_full()
        .flex()
        .flex_col()
        .gap(px(10.))
        .p(px(12.))
        .bg(look.colors.background)
        .text_color(look.colors.text)
        .font_family(look.words.clone())
        .text_size(WORDS_SIZE)
        .line_height(px(18.))
        .child(
            div()
                .flex()
                .flex_none()
                .items_end()
                .gap(px(10.))
                .child(pattern(app, look))
                .children(limit(app, look))
                .child(download(app, look)),
        )
        .child(
            div()
                .flex()
                .flex_1()
                .min_h_0()
                .gap(px(10.))
                .child(match app.sheet() {
                    Some(sheet) => sheet_pane(app, sheet, look),
                    None => results(app, now, look),
                })
                .child(history(app, now, look)),
        )
        .child(status_lines(app, now, look))
}

/// Over the whole window while the mouse does nothing: whatever is under it has
/// no click, no wheel and no scrollbar.
pub fn cover() -> Div {
    div().absolute().inset_0().occlude()
}

fn pattern(app: &App, look: &Look) -> impl gpui::IntoElement {
    let focused = app.has_keys(Focus::Pattern);
    let bucket = format!("s3://{}", app.bucket());
    div()
        .flex()
        .flex_col()
        .flex_1()
        .min_w_0()
        .gap(px(4.))
        .child(look.aside("pattern-label", "Pattern"))
        .child(
            text_box("pattern", "Pattern", app.pattern(), focused, false, look)
                .on_press(Target::Pattern, look)
                .child(
                    // A long name gives way to the glob, but for the `/` that
                    // tells the two apart. The status area has all of it.
                    div()
                        .flex()
                        .flex_none()
                        .max_w(gpui::relative(0.5))
                        .text_color(look.colors.dim)
                        .child(look.line("bucket", bucket))
                        .child(div().flex_none().child(text("bucket-end", "/"))),
                ),
        )
}

/// The limit control, while the core shows it.
fn limit(app: &App, look: &Look) -> Option<impl gpui::IntoElement> {
    let limit = app.limit_box()?;
    let LimitWords { label, note } = status::limit_words(limit);
    let note_color = look.colors.of(note.tone, look.colors.dim);
    let focused = app.has_keys(Focus::Limit);
    Some(
        div()
            .flex()
            .flex_col()
            .flex_none()
            .w(LIMIT_WIDTH)
            .gap(px(4.))
            .child(
                div()
                    .flex()
                    .justify_between()
                    .gap(px(8.))
                    .child(look.aside("limit-label", &label).flex_none())
                    .child(look.aside("limit-found", note.words).text_color(note_color)),
            )
            .child(
                text_box("limit", label, limit.text(), focused, false, look)
                    .on_press(Target::Limit, look),
            ),
    )
}

fn download(app: &App, look: &Look) -> impl gpui::IntoElement {
    let focused = app.has_keys(Focus::Download);
    let button = look.framed("download", Role::Button, focused);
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
    if focused {
        button.font_weight(FontWeight::SEMIBOLD)
    } else {
        button
    }
}

/// A text box: its text, the cursor while it is `focused`, and a coloured
/// ground while typing would replace all of it. What is put in it comes before
/// the text.
fn text_box(
    id: &'static str,
    label: impl Into<SharedString>,
    text: &LineBox,
    focused: bool,
    replaced: bool,
    look: &Look,
) -> TextBox {
    TextBox {
        frame: has_keys(look.framed(id, Role::TextInput, focused), focused)
            .aria_label(label)
            .aria_value(drawn(text.value()))
            .aria_selected(replaced)
            .flex()
            .items_center()
            .w_full()
            .h(BOX_HEIGHT)
            .max_h_full()
            .px(px(8.))
            .overflow_hidden()
            .font_family(look.keys.clone())
            .text_size(KEY_SIZE),
        text: box_text(text, focused, replaced, look),
    }
}

/// [`text_box`]'s, so that what is put before its text can be given last.
#[derive(gpui::IntoElement)]
struct TextBox {
    frame: Stateful<Div>,
    text: AnyElement,
}

impl TextBox {
    /// Let a press on it, before the release, be a click on `target`.
    fn on_press(self, target: Target, look: &Look) -> Self {
        let TextBox { frame, text } = self;
        let clicked = Rc::clone(&look.hooks.clicked);
        let frame = frame.on_mouse_down(MouseButton::Left, move |_, window, cx| {
            clicked(target, window, cx);
        });
        TextBox { frame, text }
    }

    fn child(self, before: impl gpui::IntoElement) -> Self {
        TextBox {
            frame: self.frame.child(before),
            text: self.text,
        }
    }
}

impl gpui::RenderOnce for TextBox {
    fn render(self, _: &mut Window, _: &mut Gpui) -> impl gpui::IntoElement {
        self.frame.child(self.text)
    }
}

/// A box's text on one line, moved to the left as far as the cursor needs to
/// be seen.
fn box_text(text: &LineBox, focused: bool, replaced: bool, look: &Look) -> AnyElement {
    let measure = Measure {
        text_system: look.text_system.clone(),
        font: font(look.keys.clone()),
        size: KEY_SIZE,
    };
    let line = measure.shape(drawn(text.value()), look.colors.text);
    let cursor = line.x_for_index(cursor_byte(text.value(), text.cursor()));
    let (caret, ground) = (look.colors.accent, look.colors.accent.opacity(0.25));
    canvas(
        |_, _, _| {},
        move |bounds, (), window, cx| {
            const CARET: Pixels = px(2.);
            let hidden = (cursor + CARET - bounds.size.width).max(px(0.));
            let start = point(bounds.left() - hidden, bounds.top());
            let height = bounds.size.height;
            let mask = Some(gpui::ContentMask { bounds });
            window.with_content_mask(mask, |window| {
                if replaced {
                    let ground_bounds = gpui::Bounds::new(start, size(line.width, height));
                    window.paint_quad(fill(ground_bounds, ground));
                }
                // An error is a glyph no font could draw; the others are.
                let _ = line.paint(start, height, gpui::TextAlign::Left, None, window, cx);
                if focused {
                    let at = point(start.x + cursor, start.y);
                    window.paint_quad(fill(gpui::Bounds::new(at, size(CARET, height)), caret));
                }
            });
        },
    )
    .flex_1()
    .min_w(px(40.))
    .h(px(18.))
    .into_any_element()
}

/// A pane: its title, words at the title's other end, and what is in it.
fn pane(
    id: &'static str,
    title: &str,
    aside: Option<String>,
    focused: bool,
    look: &Look,
) -> (Stateful<Div>, Div) {
    let title = drawn(title.trim());
    let frame = look
        .framed(id, Role::Group, focused)
        .aria_label(title.clone())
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
                .border_color(look.colors.divider)
                .text_size(SMALL_SIZE)
                .child(
                    look.line("title", title)
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(look.colors.text),
                )
                .children(aside.map(|words| look.aside("aside", words).flex_none())),
        );
    let body = div().relative().flex_1().min_h_0().my(px(4.));
    (frame, body)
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
    let (thumb, held) = (look.colors.edge, look.colors.dim);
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
                    .mode(look.scrollbars)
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
        item.bg(look.colors.selected)
    } else {
        item
    }
}

/// A pane that says why it has no items. What is wider than it is wrapped.
fn empty(said: &[Said], look: &Look) -> Div {
    let lines = said.iter().enumerate().map(|(i, said)| {
        div()
            .w_full()
            .text_center()
            .text_color(look.colors.of(said.tone, look.colors.dim))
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
    let marks = status::marks_words(view.marks().total());
    let (frame, body) = pane("results", &title, marks, focused, look);
    let frame = has_keys(frame, focused).flex_1();
    let body = body.child(look.measured(Part::Results));
    frame.child(match status::instead_of_rows(app) {
        Some(said) => body.child(empty(&said, look)),
        None => body.child(
            list(Pane::Results, view.results_len(), now, look)
                .font_family(look.keys.clone())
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
        look.colors.text
    } else {
        look.colors.dim
    };
    let key_color = if old { beside } else { look.colors.text };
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
            look.colors.accent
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
            look.line("date", columns.date.unwrap_or_default())
                .flex_none()
                .w(DATE_WIDTH)
                .text_color(beside)
        }))
        .children(with_size.then(|| {
            look.line("size", columns.size)
                .flex_none()
                .w(SIZE_WIDTH)
                .text_right()
                .text_color(beside)
        }))
        .child(look.line("key", columns.key).flex_1().text_color(key_color));
    Some(row)
}

/// The marked files' entry, then the session's history, newest first.
fn history(app: &App, now: ListedAt, look: &Rc<Look>) -> Stateful<Div> {
    let focused = app.has_keys(Focus::History);
    let (frame, body) = pane("history", "History", None, focused, look);
    let frame = has_keys(frame, focused)
        .flex_none()
        .w(gpui::relative(0.32))
        .max_w(px(380.));
    let body = body.child(look.measured(Part::History));
    frame.child(match app.view().history_len() {
        0 => body.child(empty(&[status::no_queries()], look)),
        len => body.child(list(Pane::History, len, now, look)),
    })
}

fn entry(app: &App, index: usize, now: ListedAt, look: &Look) -> Option<Stateful<Div>> {
    let view = app.view();
    let item_at = view.history_item(index)?;
    let named = view.row_ref(Pane::History, index)?;
    let selected = app.has_keys(Focus::History) && index == view.history_scroll().selected();
    let measure = look.small();
    let inset = f32::from(INSET + BAR_INSET) as usize;
    let width = look.width(Part::History).saturating_sub(inset);
    let download = downloads::of_entry(view.downloads(), &item_at.download_of());
    let download = download.as_ref();
    // The marked files' line is words, and a query's a glob.
    let (first, state) = match item_at {
        HistoryItem::Marked => (
            look.line("glob", status::marked_words(view.marks().total())),
            status::marked_state(download, &measure, width),
        ),
        HistoryItem::Query(entry) => (
            look.line("glob", entry.glob())
                .font_family(look.keys.clone()),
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
            look.aside("state", state.trim_start())
                .text_color(if selected {
                    look.colors.text
                } else {
                    look.colors
                        .of(status::entry_tone(download), look.colors.dim)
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
        &look.small_in(&look.keys),
        look.width(Part::Results).saturating_sub(around),
        status::DIRECTORY_LINES,
    );
    let lines = lines.into_iter().enumerate();
    Some(
        div()
            .min_h_0()
            .overflow_hidden()
            .pl(px(before))
            .font_family(look.keys.clone())
            .children(lines.map(|(i, line)| look.aside(("directory", i), line))),
    )
}

/// The download sheet: its fields, then what a start would do or why it
/// can't, then the first local paths.
fn sheet_pane(app: &App, sheet: &Sheet, look: &Look) -> Stateful<Div> {
    let view = app.view();
    let marks = status::marks_words(view.marks().total());
    let (frame, body) = pane("sheet", "Download", marks, true, look);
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
        let words = look.aside(("path", i), format!("→ {}", line.words()));
        let words = words.h(PREVIEW_HEIGHT).font_family(look.keys.clone());
        if line.keeps_end() {
            words.text_ellipsis_start()
        } else {
            words.text_color(look.colors.alert)
        }
    });
    let said_color = if plan.is_ok() {
        look.colors.text
    } else {
        look.colors.alert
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
                .text_color(look.colors.dim)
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
                    look.aside("unseen", format!("… and {unseen} more"))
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
                    look.colors.text
                } else {
                    look.colors.dim
                })
                .child(Text::new_inaccessible(field.label().into())),
        );
    let row = if focused {
        row.font_weight(FontWeight::SEMIBOLD)
            .bg(look.colors.selected)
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
                    "to",
                    field.label(),
                    sheet.to(),
                    focused,
                    sheet.untouched(),
                    look,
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
        .child(look.line("value", words))
        .children(changes.then(|| arrow("next", "›")));
    row.child(value)
}

/// The status line, and the hints for where the keys go or why a row could not
/// be marked.
fn status_lines(app: &App, now: ListedAt, look: &Look) -> impl gpui::IntoElement {
    let view = app.view();
    let line = status::line(app, now);
    let StatusWords { left, right } = status::words(&line, &look.small(), look.width(Part::Status));
    let color = look.colors.of(left.tone, look.colors.text);
    let weight = match left.tone {
        Tone::Question => FontWeight::SEMIBOLD,
        Tone::Plain | Tone::Alert => FontWeight::NORMAL,
    };
    let left = look.line("said", left.words).flex_1();
    let left = left.font_weight(weight).text_color(color);
    let right = right.into_iter().enumerate().map(|(i, said)| {
        let color = look.colors.of(said.tone, look.colors.dim);
        look.aside(("beside", i), said.words).text_color(color)
    });
    let hints = match view.mark_refused() {
        Some(refusal) => look
            .line("hints", status::mark_refusal_words(refusal))
            .text_size(SMALL_SIZE)
            .text_color(look.colors.alert),
        None => {
            // Ctrl-C is no quit here.
            let words: Vec<&str> = status::current_hints(app)
                .iter()
                .filter(|hint| !hint.is_ctrl_c())
                .map(|hint| hint.words)
                .collect();
            look.aside("hints", words.join(" · "))
        }
    };
    div()
        .id("status")
        .debug_selector(|| "status".to_owned())
        .role(Role::Status)
        .flex()
        .flex_col()
        .flex_none()
        .gap(px(2.))
        .child(look.aside("bucket-name", format!("s3://{}", app.bucket())))
        .child(
            div()
                .relative()
                .flex()
                .justify_between()
                .text_size(SMALL_SIZE)
                .child(look.measured(Part::Status))
                .child(left)
                .child(div().flex().flex_none().children(right)),
        )
        .child(hints)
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
                alert,
            } = colors;
            let selected = surface.blend(selected);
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
