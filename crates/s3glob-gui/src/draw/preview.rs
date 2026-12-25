//! Draws an open preview, in the place of both lists.

use std::rc::Rc;
use std::sync::Arc;

use gpui::prelude::FluentBuilder as _;
use gpui::{
    App as Gpui, Div, Img, InteractiveElement as _, IntoElement as _, ObjectFit,
    ParentElement as _, Pixels, RenderImage, Role, SharedString, Stateful,
    StatefulInteractiveElement as _, Styled as _, StyledImage as _, Window, div, img, px, relative,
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
    INSET, KEY_SIZE, Look, SMALL_SIZE, TITLE_BUTTON_HEIGHT, empty, has_keys, marks, noted,
    pane_with, text, title_button,
};

/// Of the words above what shows, before the buttons beside them go below them.
const HEADING_WIDTH: Pixels = px(280.);
/// Of what a server says above a list, which can be long. The rest is scrolled to.
const TROUBLE_HEIGHT: Pixels = px(72.);

/// The button that previews the selected row.
pub(super) fn opener(app: &App, look: &Look) -> Button {
    let tooltip = "Look inside the selected file (p)";
    button("look", "Preview", tooltip, Target::Look, look).disabled(!app.offers_look())
}

fn button(
    id: &'static str,
    label: impl Into<SharedString>,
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
pub(super) fn pane(
    app: &App,
    open: &look::Look,
    look: &Look,
    window: &Window,
    cx: &Gpui,
) -> Stateful<Div> {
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
        let words = div()
            .debug_selector(|| "heading".to_owned())
            .flex_grow_1()
            .flex_shrink_1()
            .flex_basis(HEADING_WIDTH)
            .min_w_0()
            .text_size(SMALL_SIZE)
            .text_color(look.paint.colors.dim)
            .child(text("heading", words));
        div()
            .flex()
            .flex_none()
            .flex_wrap()
            .items_center()
            .gap_x(px(12.))
            .gap_y(px(4.))
            .px(INSET)
            .py(px(4.))
            // On a line of their own the buttons are where they are beside the words:
            // the one that stays doesn't come under a pointer that was on the other.
            .justify_end()
            // The buttons come and go. Beside the words, nothing moves for that.
            .min_h(TITLE_BUTTON_HEIGHT + px(8.))
            .child(words)
            .children(offers(open, look))
    });
    let content = div().size_full().flex().flex_col().children(heading).child(
        div()
            .flex_1()
            .min_h_0()
            .child(inside(open, look, window, cx)),
    );
    has_keys(frame, true).flex_1().child(body.child(content))
}

/// A button for each thing that can be done with what shows.
fn offers(open: &look::Look, look: &Look) -> Option<Div> {
    let look::Offers { read_on, download } = look::offers(open);
    let read_on = read_on.map(|what| {
        let tooltip = "Go on past the limit (Ctrl-R)";
        let button = button("read-on", what.to_string(), tooltip, Target::ReadOn, look);
        // The press says whether the click may be the rest of another.
        div()
            .relative()
            .child(noted(&look.hooks.read_on))
            .child(button)
    });
    let download = download.map(|by| {
        let tooltip = match by {
            look::DownloadBy::KeyOrClick => "Download this file (d)",
            look::DownloadBy::Click => "Download this file",
        };
        button(
            "download-looked",
            "Download",
            tooltip,
            Target::DownloadLooked,
            look,
        )
    });
    let shown = read_on.is_some() || download.is_some();
    shown.then(|| {
        div()
            .flex()
            .flex_none()
            .gap(px(8.))
            .children(read_on)
            .children(download)
    })
}

/// The text, or what there is in its place.
fn inside(open: &look::Look, look: &Look, window: &Window, cx: &Gpui) -> Div {
    let whole = div()
        .size_full()
        .debug_selector(|| "preview-text".to_owned());
    // An image that was asked for, too: there is nothing of it before all of it.
    if open.is_fetching() || (open.is_asked() && look.hooks.preview.is_none()) {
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
    let nothing = match &look.hooks.preview {
        None => true,
        Some(Preview::List(_)) => open.entries().is_none_or(look::Entries::is_empty),
        Some(Preview::Text(_) | Preview::Image(_)) => false,
    };
    if nothing {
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
        Some(Preview::List(list)) => whole
            .flex()
            .flex_col()
            .children(trouble(&lines, look))
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .child(list.element(&look.paint, window, cx)),
            ),
        None => whole,
    })
}

/// Why a list isn't longer, above it.
fn trouble(lines: &[Said], look: &Look) -> Option<Stateful<Div>> {
    let lines = lines.iter().enumerate().map(|(i, said)| {
        div()
            .text_color(look.paint.colors.of(said.tone, look.paint.colors.dim))
            .child(text(("trouble", i), &said.words))
    });
    (lines.len() > 0).then(|| {
        div()
            .id("trouble")
            .debug_selector(|| "trouble".to_owned())
            .flex_none()
            .max_h(TROUBLE_HEIGHT)
            .overflow_y_scroll()
            .px(INSET)
            .pb(px(4.))
            .text_size(SMALL_SIZE)
            .children(lines)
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
