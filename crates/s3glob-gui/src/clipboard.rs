//! The clipboard: all of the app that reaches it, which clippy holds.

use gpui::{App as Gpui, ClipboardItem};

#[expect(
    clippy::disallowed_methods,
    reason = "it is the one place that writes the clipboard"
)]
pub fn write(text: String, cx: &Gpui) {
    cx.write_to_clipboard(ClipboardItem::new_string(text));
}

/// The clipboard's text as a box takes it: on one line. `None` is that there is
/// nothing to paste.
#[expect(
    clippy::disallowed_methods,
    reason = "it is the one place that reads the clipboard"
)]
pub fn read(cx: &Gpui) -> Option<String> {
    let mut text = cx.read_from_clipboard()?.text()?;
    text.retain(|c| !matches!(c, '\r' | '\n'));
    Some(text).filter(|text| !text.is_empty())
}
