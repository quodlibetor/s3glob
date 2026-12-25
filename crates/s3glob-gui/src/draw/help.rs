//! Draws the help and the button that opens it, for either screen. Its words are the
//! core's, and so is whether it is open: ARCHITECTURE.md § TUI § The help.

use gpui::{
    App as Gpui, Div, FocusHandle, FontWeight, InteractiveElement as _, ParentElement as _, Pixels,
    Role, SharedString, Stateful, StatefulInteractiveElement as _, Styled as _, Window, div, px,
};
use gpui_component::Sizable as _;
use gpui_component::button::Button;
use gpui_component::popover::Popover;
use gpui_component::tab::{Tab, TabBar};
use s3glob::app::help::{self, HelpClick, HelpOf, HelpTab, Place};
use s3glob::app::line_edit::Keymap;

use super::{KEY_SIZE, Paint, TITLE_BUTTON_INSET, WORDS_SIZE, text};

/// The line of a label that has the button in it is no higher than the others.
const BUTTON_HEIGHT: Pixels = px(18.);
/// The Keys tab in two columns, in the smallest window too.
const WIDTH: Pixels = px(680.);
/// Of the Keys tab's keys, and of the Patterns tab's patterns.
const KEYS_WIDTH: Pixels = px(60.);
const PATTERN_WIDTH: Pixels = px(170.);

/// The help of one screen, as the core has it.
#[derive(Debug, Clone, Copy)]
pub struct Help {
    pub of: HelpOf,
    pub delimiter: char,
    pub tab: Option<HelpTab>,
    pub keymap: Keymap,
}

/// The button, with the open help under it, which has `focus`. `clicked` hears what a
/// person does to it with the mouse.
pub fn help(
    it: Help,
    paint: &Paint,
    focus: &FocusHandle,
    clicked: impl Fn(HelpClick, &mut Window, &mut Gpui) + Clone + 'static,
) -> Popover {
    let tab = it.tab;
    let button = Button::new("help")
        .debug_selector(|| "help".to_owned())
        .xsmall()
        .label("Help")
        .accessibility_label("Help")
        .tooltip("Example patterns, and what the keys do (F1)")
        .tab_stop(false)
        .flex_none()
        .h(BUTTON_HEIGHT)
        .px(TITLE_BUTTON_INSET)
        .border_color(paint.colors.edge);
    let opens = clicked.clone();
    let popover = Popover::new("help-popup")
        .open(tab.is_some())
        .track_focus(focus)
        .on_open_change(move |open, window, cx| {
            let click = if *open {
                HelpClick::Open
            } else {
                HelpClick::Close
            };
            opens(click, window, cx);
        })
        .trigger(button)
        .w(WIDTH);
    let Some(tab) = tab else {
        return popover;
    };
    let (paint, focus) = (paint.clone(), focus.clone());
    popover.content(move |_, _, _| open(it, tab, &paint, &focus, clicked.clone()))
}

fn open(
    it: Help,
    tab: HelpTab,
    paint: &Paint,
    focus: &FocusHandle,
    clicked: impl Fn(HelpClick, &mut Window, &mut Gpui) + 'static,
) -> Stateful<Div> {
    let tabs = TabBar::new("help-tabs")
        .segmented()
        .small()
        .selected_index(HelpTab::ALL.iter().position(|&it| it == tab).unwrap_or(0))
        .children(HelpTab::ALL.map(|tab| {
            Tab::new()
                .debug_selector(move || format!("help-{}", tab.words()))
                .label(tab.words())
        }))
        .on_click(move |&index, window, cx| {
            if let Some(&tab) = HelpTab::ALL.get(index) {
                clicked(HelpClick::Show(tab), window, cx);
            }
        });
    let words = match tab {
        HelpTab::Patterns => patterns(it.of, it.delimiter, paint),
        HelpTab::Keys => keys(it.of, it.keymap, paint),
    };
    div()
        .id("help-open")
        .debug_selector(|| "help-open".to_owned())
        .role(Role::Group)
        .aria_label(tab.words())
        // For a screen reader: the page hears every key all the same.
        .track_focus(focus)
        .flex()
        .flex_col()
        .gap(px(10.))
        .font_family(paint.words.clone())
        .text_size(WORDS_SIZE)
        .text_color(paint.colors.text)
        .line_height(px(18.))
        .child(div().flex().child(tabs))
        .child(words)
}

/// Keys or a pattern, and beside them what they do.
fn entry(named: &str, wide: Pixels, does: &'static str, paint: &Paint) -> Div {
    let named_as = |part: &str| SharedString::from(format!("{part} {named} {does}"));
    div()
        .flex()
        .gap(px(8.))
        .child(
            div()
                .flex_none()
                .w(wide)
                .font_family(paint.keys.clone())
                .text_size(KEY_SIZE)
                .child(text(named_as("named"), named)),
        )
        .child(div().flex_1().min_w_0().child(text(named_as("does"), does)))
}

fn patterns(of: HelpOf, delimiter: char, paint: &Paint) -> Div {
    let rows =
        help::examples(delimiter).map(|it| entry(&it.pattern, PATTERN_WIDTH, it.finds, paint));
    let lead = help::lead(of, delimiter);
    div()
        .flex()
        .flex_col()
        .gap(px(6.))
        .child(div().pb(px(4.)).child(text("help-lead", &lead)))
        .children(rows)
}

fn keys(of: HelpOf, keymap: Keymap, paint: &Paint) -> Div {
    let places = help::places(of, keymap);
    // A title takes a row and the space over it about another.
    let height = |places: &[Place]| places.iter().map(|it| it.rows.len() + 2).sum::<usize>();
    let evenest = (0..=places.len()).min_by_key(|&at| {
        let (left, right) = places.split_at(at);
        height(left).max(height(right))
    });
    let (left, right) = places.split_at(evenest.unwrap_or(0));
    let column = |places: &[Place]| {
        div()
            .flex()
            .flex_col()
            .flex_1()
            .min_w_0()
            .gap(px(10.))
            .children(places.iter().map(|it| place(it, paint)))
    };
    div()
        .flex()
        .gap(px(20.))
        .child(column(left))
        .child(column(right))
}

fn place(place: &Place, paint: &Paint) -> Div {
    let Place { title, rows } = place;
    div()
        .flex()
        .flex_col()
        .gap(px(2.))
        .child(paint.aside(*title, title).font_weight(FontWeight::SEMIBOLD))
        .children(
            rows.iter()
                .map(|(keys, does)| entry(keys, KEYS_WIDTH, does, paint)),
        )
}
