//! Draws an open preview, in the place of both lists.

use std::rc::Rc;
use std::sync::Arc;

use gpui::prelude::FluentBuilder as _;
use gpui::{
    Div, Img, InteractiveElement as _, IntoElement as _, ObjectFit, ParentElement as _,
    RenderImage, Role, Stateful, StatefulInteractiveElement as _, Styled as _, StyledImage as _,
    div, img, px, relative,
};
use gpui_component::button::Button;
use gpui_component::spinner::Spinner;
use gpui_component::{Disableable as _, Sizable as _};
use s3glob::app::driver::Target;
use s3glob::app::look;
use s3glob::app::state::App;
use s3glob::app::status::{Said, Tone};

use crate::preview::Preview;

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
    let label = if open.is_asked() { "Stop" } else { "Close" };
    let close = button("close-look", label, "Esc", Target::CloseLook, look);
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
    let look::Trouble { words, said } = open.trouble();
    let line = |words: &str, tone| Said {
        words: words.to_owned(),
        tone,
    };
    let lines: Vec<Said> = (words.map(|words| line(words, Tone::Alert)).into_iter())
        .chain(said.map(|said| line(said, Tone::Plain)))
        .collect();
    if !lines.is_empty() && look.hooks.preview.is_none() {
        return whole.child(empty(&lines, &look.paint));
    }
    whole.map(|whole| match &look.hooks.preview {
        Some(Preview::Text(text)) => whole.child(
            text.element()
                .appearance(false)
                .bordered(false)
                .small()
                .h(relative(1.))
                .aria_label("The file's text")
                .font_family(look.paint.keys.clone())
                .text_size(KEY_SIZE)
                .line_height(px(18.)),
        ),
        Some(Preview::Image(image)) => whole.p(INSET).child(
            div()
                .id("image")
                .role(Role::Image)
                .aria_label("The image")
                .relative()
                .size_full()
                .child(
                    // No larger than its pixels and the room. In the flow gpui would
                    // take the height from the image's shape, past the room.
                    of_pixels(image)
                        .debug_selector(|| "image".to_owned())
                        .absolute()
                        .size_full()
                        .object_fit(ObjectFit::ScaleDown),
                ),
        ),
        None => whole,
    })
}

/// The one use of gpui's image element, which would load and decode a path or a URL too.
fn of_pixels(image: &Arc<RenderImage>) -> Img {
    #[expect(
        clippy::disallowed_methods,
        reason = "a RenderImage is pixels, and gpui decodes nothing"
    )]
    img(Arc::clone(image))
}
