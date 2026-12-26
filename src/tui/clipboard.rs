//! The one way to the clipboard, and which way a copy goes.
//! ARCHITECTURE.md § TUI § The mouse § Copying.

use std::ffi::OsString;

use tui_panel_select::ClipboardMode;
use tui_panel_select::set_clipboard_mode;

/// Where s3glob runs, as far as reaching the person's clipboard goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Env {
    /// `TUI_PANEL_SELECT_CLIPBOARD`, when it holds a mode the crate knows.
    chosen: Option<ClipboardMode>,
    ssh: bool,
    /// An X11 or Wayland display is named, so a program can reach it.
    display: bool,
    wsl: bool,
    windows: bool,
}

impl Env {
    /// This process's.
    pub(crate) fn read() -> Self {
        Self::from_vars(|name| std::env::var_os(name), cfg!(windows))
    }

    fn from_vars(var: impl Fn(&str) -> Option<OsString>, windows: bool) -> Self {
        // Set but empty counts as set, as it does for the crate.
        let set = |name| var(name).is_some();
        Env {
            chosen: var("TUI_PANEL_SELECT_CLIPBOARD")
                .and_then(|v| ClipboardMode::parse(v.to_str()?)),
            ssh: set("SSH_CONNECTION"),
            display: set("DISPLAY") || set("WAYLAND_DISPLAY"),
            wsl: set("WSL_DISTRO_NAME"),
            windows,
        }
    }

    /// A machine that sets none of the variables.
    #[cfg(test)]
    pub(crate) fn plain() -> Self {
        Self::from_vars(|_| None, false)
    }

    /// As [`Self::plain`], with `TUI_PANEL_SELECT_CLIPBOARD` set to `mode`.
    #[cfg(test)]
    pub(crate) fn choosing(mode: &str) -> Self {
        Self::from_vars(
            |name| (name == "TUI_PANEL_SELECT_CLIPBOARD").then(|| mode.into()),
            false,
        )
    }
}

/// How `text` reaches the clipboard; `None` is not at all.
pub(crate) fn mode(env: &Env, text: &str) -> ClipboardMode {
    let Env {
        chosen,
        ssh,
        display,
        wsl,
        windows,
    } = *env;
    if let Some(chosen) = chosen {
        return chosen;
    }
    // A program on a remote Mac or Windows machine would fill that
    // machine's clipboard; with X forwarding, xclip reaches the person's.
    let remote = ssh && !display;
    // clip.exe reads its input in the console's code page, which garbles
    // anything else.
    let garbled = !text.is_ascii() && (windows || (wsl && !display));
    if remote || garbled {
        ClipboardMode::Osc52
    } else {
        ClipboardMode::Auto
    }
}

/// Send `text` to the clipboard. It can start a program and write an escape
/// sequence to stdout, so call it between frames, on the thread that draws
/// them. Under test it reaches nothing.
pub(crate) fn copy(text: &str, mode: ClipboardMode) {
    let mode = if cfg!(test) {
        ClipboardMode::None
    } else {
        mode
    };
    set_clipboard_mode(mode);
    #[expect(
        clippy::disallowed_methods,
        reason = "the one call that reaches the clipboard"
    )]
    tui_panel_select::clipboard::copy_to_clipboard(text);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_clipboard_mode_by_environment() {
        use ClipboardMode as M;
        const PIN: &str = "TUI_PANEL_SELECT_CLIPBOARD";
        const SSH: (&str, &str) = ("SSH_CONNECTION", "10.0.0.1 1 10.0.0.2 22");
        const X11: (&str, &str) = ("DISPLAY", ":0");
        const WAYLAND: (&str, &str) = ("WAYLAND_DISPLAY", "wayland-0");
        const WSL: (&str, &str) = ("WSL_DISTRO_NAME", "Ubuntu");
        /// The variables, Windows, the mode for an ASCII text, and for
        /// another.
        type Case = (&'static [(&'static str, &'static str)], bool, M, M);
        let cases: &[Case] = &[
            (&[], false, M::Auto, M::Auto),
            (&[X11], false, M::Auto, M::Auto),
            (&[SSH], false, M::Osc52, M::Osc52),
            (&[SSH, X11], false, M::Auto, M::Auto),
            (&[SSH, WAYLAND], false, M::Auto, M::Auto),
            (&[WSL], false, M::Auto, M::Osc52),
            (&[WSL, X11], false, M::Auto, M::Auto),
            (&[WSL, WAYLAND], false, M::Auto, M::Auto),
            (&[], true, M::Auto, M::Osc52),
            (&[SSH], true, M::Osc52, M::Osc52),
            // The variable wins over all of it, unless it names no mode.
            (&[(PIN, "none"), X11], false, M::None, M::None),
            (&[(PIN, "auto"), SSH], false, M::Auto, M::Auto),
            (&[(PIN, "x11")], true, M::X11, M::X11),
            (&[(PIN, "OSC52"), X11], false, M::Osc52, M::Osc52),
            (&[(PIN, "ocs52")], false, M::Auto, M::Auto),
            (&[(PIN, "ocs52"), SSH], false, M::Osc52, M::Osc52),
        ];
        for (vars, windows, ascii, other) in cases {
            let get = |name: &str| {
                vars.iter()
                    .find(|(n, _)| *n == name)
                    .map(|(_, value)| OsString::from(value))
            };
            let env = Env::from_vars(get, *windows);
            assert_eq!(mode(&env, "logs/a.gz"), *ascii, "{vars:?} {windows}");
            assert_eq!(mode(&env, "logs/日.gz"), *other, "{vars:?} {windows}");
        }
    }
}
