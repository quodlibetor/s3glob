//! Draws an open preview, in the place of both lists.

use std::rc::Rc;

use gpui::{
    Div, InteractiveElement as _, IntoElement as _, ParentElement as _, Stateful, Styled as _, div,
    px,
};
use gpui_component::button::Button;
use gpui_component::spinner::Spinner;
use gpui_component::{Disableable as _, Sizable as _};
use s3glob::app::driver::Target;
use s3glob::app::look;
use s3glob::app::state::App;
use s3glob::app::status::{Said, Tone};

use super::{
    INSET, KEY_SIZE, Look, SMALL_SIZE, empty, has_keys, marks, pane_with, text, title_button,
};

/// The button that previews the selected row.
pub(super) fn opener(app: &App, look: &Look) -> Button {
    let tooltip = "Look inside the selected file (Ctrl-L)";
    button("look", "Preview", tooltip, Target::Look, look).disabled(!app.offers_look())
}

fn button(
    id: &'static str,
    label: &'static str,
    tooltip: &'static str,
    target: Target,
    look: &Look,
) -> Button {
    let clicked = Rc::clone(&look.hooks.clicked);
    title_button(id, label, tooltip, &look.paint, move |window, cx| {
        clicked(target, window, cx);
    })
}

/// `open` in a pane of its own.
pub(super) fn pane(app: &App, open: &look::Look, look: &Look) -> Stateful<Div> {
    let close = button("close-look", "Close", "Esc", Target::CloseLook, look);
    let end = marks(app.view().marks().total(), &look.paint)
        .into_iter()
        .chain([close.into_any_element()]);
    // A key's end says the most.
    let title = look
        .paint
        .line("title", open.key())
        .text_ellipsis_start()
        .font_family(look.paint.keys.clone());
    let (frame, body) = pane_with("preview-pane", open.key(), title, end, true, &look.paint);
    let heading = look::heading(open).map(|words| {
        div()
            .flex_none()
            .px(INSET)
            .py(px(4.))
            .text_size(SMALL_SIZE)
            .text_color(look.paint.colors.dim)
            .child(text("heading", words))
    });
    let content = div()
        .size_full()
        .flex()
        .flex_col()
        .children(heading)
        .child(div().flex_1().min_h_0().child(inside(open, look)));
    has_keys(frame, true).flex_1().child(body.child(content))
}

/// The text, or what there is in its place.
fn inside(open: &look::Look, look: &Look) -> Div {
    let whole = div()
        .size_full()
        .debug_selector(|| "preview-text".to_owned());
    if open.is_fetching() {
        let spinner = Spinner::new().color(look.paint.colors.dim);
        return whole.flex().items_center().justify_center().child(spinner);
    }
    if let Some(refusal) = open.refusal() {
        let words = look::refusal_words(refusal).to_owned();
        let said = |words, tone| Said { words, tone };
        let why = refusal.said().map(|why| said(why.to_owned(), Tone::Plain));
        let lines: Vec<Said> = std::iter::once(said(words, Tone::Alert))
            .chain(why)
            .collect();
        return whole.child(empty(&lines, &look.paint));
    }
    whole.children(look.hooks.preview.as_ref().map(|it| {
        it.element()
            .appearance(false)
            .bordered(false)
            .small()
            .h(gpui::relative(1.))
            .aria_label("The file's text")
            .font_family(look.paint.keys.clone())
            .text_size(KEY_SIZE)
            .line_height(px(18.))
    }))
}
