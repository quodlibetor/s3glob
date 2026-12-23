//! The options in a window: the line under the box, and the fields in the rows
//! that `start::flow` gives them. A field with choices has a frame only while it
//! has the keys, and keeps the room for one.

use gpui::{
    Div, FontWeight, InteractiveElement as _, ParentElement as _, Pixels, Role, Stateful,
    StatefulInteractiveElement as _, Styled as _, Text, div, px,
};
use s3glob::app::start::{self, Field, Start, StartFocus, Target, Turn};
use s3glob::app::status::{self, Fit as _};

use super::super::{INSET, KEY_SIZE, WINDOW_INSET, WORDS_SIZE, has_keys, pixels};
use super::{Look, arrow};
use crate::text_box::{Style, TextBox};

const ROW_HEIGHT: Pixels = px(28.);
const ROW_GAP: Pixels = px(6.);
/// Room for the ring of what has the keys.
const RING: Pixels = px(3.);
/// Of the options' name, in bold.
const NAME_WIDTH: Pixels = px(88.);
const NAME_INSET: Pixels = px(6.);
/// Before a field, and between its label and its value.
const FIELD_GAP: Pixels = px(16.);
const LABEL_GAP: Pixels = px(6.);
const ARROW_WIDTH: Pixels = px(24.);
/// What a text has around it: the frame, its padding and the caret.
const AROUND_TEXT: Pixels = px(20.);
const REGION_CHARS: usize = 15;
const LEAST_ENDPOINT_CHARS: usize = 20;
/// Room for the widest character.
const DELIMITER_CHARS: usize = 2;

/// The line, and the fields while they are shown.
pub fn options(start: &Start, look: &Look) -> Div {
    let whole = pixels(look.window_width - WINDOW_INSET * 2.);
    let rows = if start.shows_fields() {
        start::flow(whole, |field| width(field, whole, look))
    } else {
        vec![Vec::new()]
    };
    let rows = rows.into_iter().enumerate().map(|(index, fields)| {
        let name = (index == 0).then(|| line(start, whole, look));
        let fields = fields.into_iter().enumerate().map(|(at, field)| {
            let drawn = drawn_field(start, field, look);
            if index > 0 && at == 0 {
                // Under the options' name.
                drawn.pl(NAME_INSET)
            } else {
                drawn
            }
        });
        div()
            .flex()
            .flex_none()
            .items_center()
            .h(ROW_HEIGHT)
            .children(name)
            .children(fields)
    });
    // In a window that is too low they give way to the foot.
    div()
        .flex()
        .flex_col()
        .min_h_0()
        .overflow_hidden()
        .gap(ROW_GAP)
        .p(RING)
        .m(-RING)
        .children(rows)
}

/// The width that a field needs of rows that are `whole` wide, as
/// [`start::flow`] asks.
fn width(field: Field, whole: usize, look: &Look) -> usize {
    let label = look.paint.small().width(status::field_label(field));
    let before = pixels(FIELD_GAP + LABEL_GAP) + label;
    before
        + match field {
            Field::Endpoint => {
                let least = text_width(LEAST_ENDPOINT_CHARS, look);
                pixels(NAME_WIDTH) + start::least_endpoint(whole, least)
            }
            Field::Region => text_width(REGION_CHARS, look),
            Field::Delimiter => text_width(DELIMITER_CHARS, look),
            Field::BucketIn | Field::CrossDelim => choice_width(field, look),
        }
}

/// Of the frame of a text with so many characters.
fn text_width(chars: usize, look: &Look) -> usize {
    let paint = &look.paint;
    let fit = paint.measure_of(&paint.keys, KEY_SIZE);
    fit.width(&"0".repeat(chars)) + pixels(AROUND_TEXT)
}

/// Of the longest choice between its arrows.
fn choice_width(field: Field, look: &Look) -> usize {
    let paint = &look.paint;
    let fit = paint.measure_of(&paint.words, WORDS_SIZE);
    let choices = status::field_choices(field).iter();
    let widest = choices.map(|words| fit.width(words)).max().unwrap_or(0);
    // Its edges, and what a width that is rounded lacks.
    widest + pixels(ARROW_WIDTH * 2.) + 4
}

fn wide(pixels: usize) -> Pixels {
    px(f32::from(u16::try_from(pixels).unwrap_or(u16::MAX)))
}

/// The options' name, and closed what is said after it. All of it is clicked.
fn line(start: &Start, whole: usize, look: &Look) -> Stateful<Div> {
    let paint = &look.paint;
    let focused = start.has_keys(StartFocus::Options);
    let shown = start.shows_fields();
    let room = whole.saturating_sub(pixels(NAME_WIDTH + INSET * 2.));
    let (words, changed) = status::options_words(start, &paint.small(), room);
    let label = if words.is_empty() {
        status::OPTIONS.to_owned()
    } else {
        format!("{}: {words}", status::OPTIONS)
    };
    let line = look.clicked(
        unframed("options", Role::Button, focused, look),
        Target::Options,
    );
    let line = line
        .aria_label(label)
        .aria_expanded(shown)
        .cursor_pointer()
        .flex()
        .items_center()
        .h_full()
        .overflow_hidden()
        .child(
            div()
                .flex()
                .flex_none()
                .items_center()
                .gap(px(6.))
                .w(NAME_WIDTH - px(2.))
                .pl(NAME_INSET)
                .child(
                    div()
                        .w(px(10.))
                        .child(Text::new_inaccessible(if shown { "⌄" } else { "›" }.into())),
                )
                .child(
                    div()
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(Text::new_inaccessible(status::OPTIONS.into())),
                ),
        );
    if shown {
        return line.flex_none().w(NAME_WIDTH);
    }
    let words = paint.aside("options-words", words);
    line.flex_1().min_w_0().child(if changed {
        words.text_color(paint.colors.text)
    } else {
        words
    })
}

/// An element whose frame is there only while it is `focused`.
fn unframed(id: &'static str, role: Role, focused: bool, look: &Look) -> Stateful<Div> {
    let frame = has_keys(look.paint.framed(id, role, focused), focused);
    if focused {
        return frame;
    }
    let none = gpui::transparent_black();
    frame.border_color(none).bg(none)
}

fn drawn_field(start: &Start, field: Field, look: &Look) -> Div {
    let label = look
        .paint
        .aside(status::field_label(field), status::field_label(field));
    let row = div()
        .flex()
        .items_center()
        .h_full()
        .pl(FIELD_GAP)
        .gap(LABEL_GAP)
        .child(label.flex_none());
    match field {
        Field::Endpoint => {
            let text = text(start, field, "endpoint", look);
            // It takes what its row has left.
            row.flex_1()
                .min_w_0()
                .children(text.map(|text| text.flex_1().min_w_0()))
        }
        Field::Region => {
            let text = text(start, field, "region", look);
            let width = wide(text_width(REGION_CHARS, look));
            row.min_w_0()
                .children(text.map(|text| text.flex_shrink(1.).w(width)))
        }
        Field::Delimiter => {
            let text = text(start, field, "delimiter", look);
            let width = wide(text_width(DELIMITER_CHARS, look));
            row.flex_none().children(text.map(|text| text.w(width)))
        }
        Field::BucketIn => {
            let ids = [
                "bucket-in",
                "bucket-in-previous",
                "bucket-in-words",
                "bucket-in-next",
            ];
            row.min_w_0().child(choices(start, field, ids, look))
        }
        Field::CrossDelim => {
            let ids = [
                "cross-delim",
                "cross-delim-previous",
                "cross-delim-words",
                "cross-delim-next",
            ];
            row.min_w_0().child(choices(start, field, ids, look))
        }
    }
}

/// The box of a field that takes text.
fn text(start: &Start, field: Field, id: &'static str, look: &Look) -> Option<Stateful<Div>> {
    let text_box = field.text_box()?;
    let paint = &look.paint;
    let style = Style {
        empty: Some((status::field_empty(field), paint.colors.dim)),
        ..paint.box_style()
    };
    let focused = start.has_keys(StartFocus::Field(field));
    let of = look.hooks.text_boxes.get(text_box);
    let label = status::field_label(field);
    let frame = paint.box_frame(id, label, start.text_of(text_box), focused);
    let text = TextBox::element(of, style, None, &look.hooks.focus);
    Some(frame.h_full().child(text))
}

/// The current choice between the arrows that change it. The names are of the
/// whole, the arrow back, the choice and the arrow on.
fn choices(
    start: &Start,
    field: Field,
    [id, previous, chosen, next]: [&'static str; 4],
    look: &Look,
) -> Stateful<Div> {
    let focused = start.has_keys(StartFocus::Field(field));
    let turn = |id, turn| {
        let arrow = arrow(id, turn, ARROW_WIDTH, Target::Turn(field, turn), look);
        arrow.text_color(look.paint.colors.accent)
    };
    let words = look.paint.line(chosen, status::field_words(start, field));
    let control = unframed(id, Role::Group, focused, look);
    look.clicked(control, Target::Field(field))
        .aria_label(status::field_name(field))
        .flex()
        .flex_shrink(1.)
        .items_center()
        .w(wide(choice_width(field, look)))
        .h_full()
        .overflow_hidden()
        .child(turn(previous, Turn::Previous))
        .child(
            words
                .debug_selector(|| chosen.to_owned())
                .flex_1()
                .text_center()
                .text_size(WORDS_SIZE),
        )
        .child(turn(next, Turn::Next))
}
