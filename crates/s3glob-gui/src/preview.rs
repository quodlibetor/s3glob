//! The text of an open preview: gpui-component's text area, read-only, over what
//! the core's `Passage` gives (ARCHITECTURE.md § TUI § Previewing a file). It
//! wraps, scrolls, and selects with the mouse. The keys never reach it: the page
//! has them first, and what they do to the text is said here.
#![expect(
    clippy::disallowed_types,
    reason = "nobody types in this text, and Passage has made it safe to draw"
)]

use gpui::{App as Gpui, AppContext as _, Entity, Pixels, Window};
use gpui_component::input::{TabSize, Textarea, TextareaState};
use s3glob::app::look::{Passage, TAB};
use s3glob::app::scroll::Move;
use s3glob::app::status::Fit;

/// A preview's text, and where it is scrolled to and what is selected in it. It is
/// freed when the last of these is dropped.
#[derive(Clone)]
pub struct Preview {
    area: Entity<TextareaState>,
}

impl Preview {
    pub fn new(passage: &Passage, fit: &impl Fit, window: &mut Window, cx: &mut Gpui) -> Self {
        let text = passage.unwrapped(fit);
        let tabs = TabSize {
            tab_size: TAB,
            hard_tabs: true,
        };
        let area = cx.new(|cx| {
            TextareaState::new(window, cx)
                // Its search has a box, whose keys the page would take.
                .searchable(false)
                // Cut and Paste do nothing here.
                .context_menu(false)
                .scroll_beyond_last_line(Some(0))
                .tab_size(tabs)
                .default_value(text)
        });
        Preview { area }
    }

    /// It, to be drawn. It takes no edit.
    pub fn element(&self) -> Textarea {
        Textarea::new(&self.area).readonly(true)
    }

    /// Scroll by a key. A page is the whole rows that are shown.
    pub fn scroll(&self, step: Move, cx: &mut Gpui) {
        self.area.update(cx, |area, cx| {
            // It has not been drawn yet.
            let Some(row) = area.line_height() else {
                return;
            };
            let page = (area.input_bounds().size.height / row).floor().max(1.);
            let rows = |rows: f32| points(row * rows);
            let whole = area.content_height_f64();
            // It stops at either end, and is there before the next key.
            area.scroll_by_y_f64(
                match step {
                    Move::Up => rows(1.),
                    Move::Down => rows(-1.),
                    Move::PageUp => rows(page),
                    Move::PageDown => rows(-page),
                    Move::Home => whole,
                    Move::End => -whole,
                },
                cx,
            );
        });
    }

    /// What Copy puts on the clipboard: each selection, for there may be several, on
    /// lines of its own and in the text's order, as the text area's own copy has them.
    pub fn selected(&self, cx: &Gpui) -> Option<String> {
        let area = self.area.read(cx);
        let mut ranges: Vec<_> = area.selections().into_iter().map(|it| it.0).collect();
        ranges.retain(|range| !range.is_empty());
        ranges.sort_by_key(|range| range.start);
        let text = area.value();
        let parts: Vec<_> = ranges
            .into_iter()
            .filter_map(|range| text.get(range))
            .collect();
        (!parts.is_empty()).then(|| parts.join("\n"))
    }

    pub fn select_all(&self, window: &mut Window, cx: &mut Gpui) {
        self.area.update(cx, |area, cx| area.select_all(window, cx));
    }
}

#[cfg(test)]
impl Preview {
    /// How far it is scrolled, in rows, how many it has, and whether it can be edited.
    pub fn drawn(&self, cx: &Gpui) -> (f64, f64, bool) {
        let area = self.area.read(cx);
        let row = points(area.line_height().unwrap());
        let (at, rows) = (-area.scroll_y_f64() / row, area.content_height_f64() / row);
        (at, rows, area.is_editable())
    }

    /// Whether what this gives still has a text.
    pub fn is_freed(&self) -> impl Fn() -> bool + use<> {
        let area = self.area.downgrade();
        move || area.upgrade().is_none()
    }
}

fn points(length: Pixels) -> f64 {
    f64::from(f32::from(length))
}
