//! gpui's keystrokes to [`Key`]s: [`is_systems`] is the one decider for which
//! are not the app's, and [`key`] for which key each other one is.

use gpui::{Keystroke, OperatingSystem};
use s3glob::app::key::{Key, KeyCode, Modifiers};
use s3glob::app::line_edit::{Keymap, is_edit_key};

/// Whose keys edit the texts on `os`.
pub fn keymap(os: OperatingSystem) -> Keymap {
    match os {
        OperatingSystem::Mac => Keymap::Mac,
        OperatingSystem::Windows => Keymap::Windows,
        OperatingSystem::Linux | OperatingSystem::FreeBsd => Keymap::Linux,
        // No build is for these.
        OperatingSystem::Ios | OperatingSystem::Android | OperatingSystem::Unknown => Keymap::Linux,
    }
}

/// Whether `stroke` belongs to `os`: the app neither acts on it nor stops it,
/// so that the platform can. On a Mac what Cmd-H, Cmd-M, Cmd-O, Cmd-Q and
/// Cmd-W do comes from the menus' items (`Shell`).
///
/// - Alt-F4 closes the window, and on Windows Alt-Space opens its menu and F10
///   the app's.
/// - On a Mac, Cmd is the menus' and the system's. The chords that edit a line
///   are the text box's there, too.
pub fn is_systems(stroke: &Keystroke, os: OperatingSystem) -> bool {
    let gpui::Modifiers {
        control,
        alt,
        shift: _,
        platform,
        function: _,
    } = stroke.modifiers;
    let name = stroke.key.as_str();
    let with_alt = alt && !control && !platform;
    match os {
        OperatingSystem::Mac => {
            platform && key(stroke, os).is_some_and(|key| !is_edit_key(&key, Keymap::Mac))
        }
        OperatingSystem::Windows => {
            let alone = !alt && !control && !platform;
            (with_alt && matches!(name, "f4" | "space")) || (alone && name == "f10")
        }
        OperatingSystem::Linux | OperatingSystem::FreeBsd => with_alt && name == "f4",
        // No build is for these.
        OperatingSystem::Ios | OperatingSystem::Android | OperatingSystem::Unknown => false,
    }
}

/// Who closes the window on a chord that does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closer {
    App,
    System,
}

/// Whether `stroke` closes the window, by the app's own doing or by a message
/// of `os`'s that follows it.
///
/// - On a Mac Cmd-Q and Cmd-W are bound to the menu's items, but a bound action
///   doesn't say whether its key is held.
/// - A Linux compositor takes Alt-F4 before any app sees it.
pub fn closes(stroke: &Keystroke, os: OperatingSystem) -> Option<Closer> {
    let name = stroke.key.as_str();
    match os {
        OperatingSystem::Mac
            if stroke.modifiers == gpui::Modifiers::command() && matches!(name, "q" | "w") =>
        {
            Some(Closer::App)
        }
        OperatingSystem::Windows if stroke.modifiers == gpui::Modifiers::alt() && name == "f4" => {
            Some(Closer::System)
        }
        _ => None,
    }
}

/// The chord that goes back from an open bucket, as a person reads it: on a Mac a
/// menu item's, and elsewhere the core's own.
pub fn back_chord(os: OperatingSystem) -> &'static str {
    if os == OperatingSystem::Mac {
        "Cmd-O"
    } else {
        "Ctrl-O"
    }
}

/// What a chord does with the clipboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clip {
    Copy,
    Cut,
    Paste,
}

/// The one decider for which chords are the clipboard's.
pub fn clipboard(stroke: &Keystroke, os: OperatingSystem) -> Option<Clip> {
    let none = gpui::Modifiers::none();
    let ctrl = gpui::Modifiers::control();
    let shift = gpui::Modifiers::shift();
    let letters = if os == OperatingSystem::Mac {
        gpui::Modifiers::command()
    } else {
        ctrl
    };
    match stroke.key.as_str() {
        "c" if stroke.modifiers == letters => Some(Clip::Copy),
        "x" if stroke.modifiers == letters => Some(Clip::Cut),
        "v" if stroke.modifiers == letters => Some(Clip::Paste),
        _ if os == OperatingSystem::Mac => None,
        "insert" if stroke.modifiers == ctrl => Some(Clip::Copy),
        "delete" if stroke.modifiers == shift => Some(Clip::Cut),
        "insert" if stroke.modifiers == shift => Some(Clip::Paste),
        _ if os == OperatingSystem::Windows => None,
        // Keys of their own on some keyboards.
        "copy" if stroke.modifiers == none => Some(Clip::Copy),
        "cut" if stroke.modifiers == none => Some(Clip::Cut),
        "paste" if stroke.modifiers == none => Some(Clip::Paste),
        _ => None,
    }
}

/// Whether `stroke` opens the menu of what has the keys. No key does on a Mac.
pub fn opens_menu(stroke: &Keystroke, os: OperatingSystem) -> bool {
    os != OperatingSystem::Mac
        && match stroke.key.as_str() {
            "menu" => stroke.modifiers == gpui::Modifiers::none(),
            "f10" => stroke.modifiers == gpui::Modifiers::shift(),
            _ => false,
        }
}

/// Whether `stroke` opens a Mac's window of emoji and symbols, which would come
/// from a menu item otherwise.
pub fn opens_palette(stroke: &Keystroke, os: OperatingSystem) -> bool {
    let ctrl_cmd = gpui::Modifiers {
        control: true,
        ..gpui::Modifiers::command()
    };
    os == OperatingSystem::Mac && stroke.key == "space" && stroke.modifiers == ctrl_cmd
}

/// The key that `stroke` presses on `os`. `None` for a modifier tapped alone,
/// which gpui reports as a keystroke.
pub fn key(stroke: &Keystroke, os: OperatingSystem) -> Option<Key> {
    let Keystroke {
        modifiers:
            gpui::Modifiers {
                control: ctrl,
                alt,
                shift,
                platform: sup,
                function,
            },
        key,
        key_char,
    } = stroke;
    if stroke.is_modifier_key() {
        return None;
    }
    let modifiers = Modifiers {
        shift: *shift,
        ctrl: *ctrl,
        alt: *alt,
        sup: *sup,
        // gpui has no name for either.
        meta: false,
        hyper: false,
    };
    let code = match key.as_str() {
        "enter" => KeyCode::Enter,
        "escape" => KeyCode::Esc,
        "tab" if *shift => KeyCode::BackTab,
        "tab" => KeyCode::Tab,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "pageup" => KeyCode::PageUp,
        "pagedown" => KeyCode::PageDown,
        "backspace" => KeyCode::Backspace,
        "delete" => KeyCode::Delete,
        "space" => KeyCode::Char(' '),
        // Before the next: a Mac keyboard gives it with fn.
        "f1" => KeyCode::F1,
        // A shortcut of the Mac's own.
        _ if *function => KeyCode::Other,
        _ => return Some(character(key, key_char.as_deref(), modifiers, os)),
    };
    Some(Key::new(code, modifiers))
}

/// The key that has no name but its character, if it has even that.
///
/// `typed` is the character the keyboard's layout gives with the modifiers
/// held, and `name` the one on the key, in lower case, or its ASCII one on a
/// layout without. A chord goes by the key, so that Alt-b is the same in every
/// layout, and typing by the character.
fn character(name: &str, typed: Option<&str>, modifiers: Modifiers, os: OperatingSystem) -> Key {
    let named = only(name).map(|c| {
        let upper = c.to_uppercase();
        match (modifiers.shift, upper.len()) {
            (true, 1) => upper.last().unwrap_or(c),
            (true, _) | (false, _) => c,
        }
    });
    let typed = typed.and_then(only);
    let Modifiers { ctrl, alt, sup, .. } = modifiers;
    let as_key = |c: Option<char>| Key::new(c.map_or(KeyCode::Other, KeyCode::Char), modifiers);
    match (ctrl, alt, sup) {
        // With no character it is a dead key, or an input method has it.
        (false, false, false) => as_key(typed),
        // How Windows reports AltGr. On a Mac it is a chord.
        (true, true, false) if os != OperatingSystem::Mac => as_key(typed.or(named)),
        // Option types: on a German layout it is what gives `[`, `{` and `|`.
        // The chords that edit a line keep their meaning.
        (false, true, false) if os == OperatingSystem::Mac => match typed {
            Some(c) if typed != named && !is_edit_key(&as_key(named), Keymap::Mac) => {
                let alt = false;
                Key::new(KeyCode::Char(c), Modifiers { alt, ..modifiers })
            }
            Some(_) | None => as_key(named),
        },
        (true, _, _) | (false, true, _) | (false, false, true) => as_key(named.or(typed)),
    }
}

/// The character that `text` is, if it is just one that can be typed.
fn only(text: &str) -> Option<char> {
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) if !c.is_control() => Some(c),
        (Some(_) | None, _) => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const SYSTEMS: [OperatingSystem; 3] = [
        OperatingSystem::Linux,
        OperatingSystem::Mac,
        OperatingSystem::Windows,
    ];

    /// Every modifier gpui has, in every combination.
    fn every_modifier() -> impl Iterator<Item = gpui::Modifiers> {
        (0..32_u8).map(|bits| gpui::Modifiers {
            control: bits & 1 != 0,
            alt: bits & 2 != 0,
            shift: bits & 4 != 0,
            platform: bits & 8 != 0,
            function: bits & 16 != 0,
        })
    }

    fn stroke(modifiers: gpui::Modifiers, key: &str, key_char: Option<&str>) -> Keystroke {
        Keystroke {
            modifiers,
            key: key.to_owned(),
            key_char: key_char.map(str::to_owned),
        }
    }

    fn held(modifiers: gpui::Modifiers) -> Modifiers {
        Modifiers {
            shift: modifiers.shift,
            ctrl: modifiers.control,
            alt: modifiers.alt,
            sup: modifiers.platform,
            meta: false,
            hyper: false,
        }
    }

    /// The name of a key that has one, and what gpui gives as its character.
    fn name_of(code: KeyCode) -> Option<(&'static str, Option<&'static str>)> {
        Some(match code {
            KeyCode::Char(' ') => ("space", Some(" ")),
            KeyCode::Char(_) => return None,
            KeyCode::Enter => ("enter", Some("\n")),
            KeyCode::Esc => ("escape", None),
            KeyCode::Tab | KeyCode::BackTab => ("tab", Some("\t")),
            KeyCode::Up => ("up", None),
            KeyCode::Down => ("down", None),
            KeyCode::Left => ("left", None),
            KeyCode::Right => ("right", None),
            KeyCode::Home => ("home", None),
            KeyCode::End => ("end", None),
            KeyCode::PageUp => ("pageup", None),
            KeyCode::PageDown => ("pagedown", None),
            KeyCode::Backspace => ("backspace", None),
            KeyCode::Delete => ("delete", None),
            KeyCode::F1 => ("f1", None),
            KeyCode::Other => ("f5", None),
        })
    }

    /// The keystroke that a platform sends for a press of `key`.
    pub(crate) fn stroke_of(key: Key) -> Keystroke {
        let Modifiers {
            shift,
            ctrl,
            alt,
            sup,
            meta,
            hyper,
        } = key.modifiers;
        assert!(!meta && !hyper, "gpui has no such modifier: {key:?}");
        let modifiers = gpui::Modifiers {
            control: ctrl,
            alt,
            shift: shift || key.code == KeyCode::BackTab,
            platform: sup,
            function: false,
        };
        match (name_of(key.code), key.code) {
            (Some((name, typed)), _) => stroke(modifiers, name, typed),
            (None, KeyCode::Char(c)) => {
                let typed = (!ctrl && !sup).then(|| c.to_string());
                stroke(modifiers, &c.to_lowercase().to_string(), typed.as_deref())
            }
            (None, code) => panic!("{code:?} has no name"),
        }
    }

    /// Every key that has a name, with every modifier, on every system.
    #[test]
    fn a_named_key_is_its_code_with_every_modifier_it_was_pressed_with() {
        use KeyCode as K;
        let codes = [
            K::Char(' '),
            K::Enter,
            K::Esc,
            K::Tab,
            K::Up,
            K::Down,
            K::Left,
            K::Right,
            K::Home,
            K::End,
            K::PageUp,
            K::PageDown,
            K::Backspace,
            K::Delete,
            K::F1,
            K::Other,
        ];
        for code in codes {
            let (name, typed) = name_of(code).unwrap();
            for modifiers in every_modifier() {
                for os in SYSTEMS {
                    let pressed = key(&stroke(modifiers, name, typed), os).unwrap();
                    let want = match code {
                        K::Tab if modifiers.shift => K::BackTab,
                        code => code,
                    };
                    assert_eq!(pressed, Key::new(want, held(modifiers)), "{name} on {os:?}");
                }
            }
        }
    }

    #[test]
    fn a_modifier_alone_is_no_key_and_a_key_that_types_nothing_is_other() {
        for modifiers in every_modifier() {
            for os in SYSTEMS {
                for name in ["shift", "control", "alt", "platform", "function"] {
                    assert_eq!(key(&stroke(modifiers, name, None), os), None, "{name}");
                }
                for name in ["f2", "f12", "insert", "menu", "dead_acute", "", "\u{1b}"] {
                    let pressed = key(&stroke(modifiers, name, None), os).unwrap();
                    assert_eq!(pressed, Key::new(KeyCode::Other, held(modifiers)), "{name}");
                }
            }
        }
        // An input method has this one: it is named, and types nothing yet.
        let composing = stroke(gpui::Modifiers::none(), "a", None);
        let pressed = key(&composing, OperatingSystem::Linux).unwrap();
        assert_eq!(pressed.code, KeyCode::Other);
    }

    /// A letter with every modifier, as each platform gives its character.
    #[test]
    fn a_letter_keeps_every_modifier_and_has_its_shifted_case() {
        for modifiers in every_modifier() {
            let want = match (modifiers.function, modifiers.shift) {
                (true, _) => KeyCode::Other,
                (false, true) => KeyCode::Char('X'),
                (false, false) => KeyCode::Char('x'),
            };
            let types = !modifiers.control && !modifiers.platform;
            let typed = types.then_some(if modifiers.shift { "X" } else { "x" });
            for os in SYSTEMS {
                let pressed = key(&stroke(modifiers, "x", typed), os).unwrap();
                assert_eq!(pressed, Key::new(want, held(modifiers)), "on {os:?}");
            }
        }
    }

    /// The keys that are the system's with just `modifiers`, and those that
    /// are the app's.
    fn owners(
        os: OperatingSystem,
        modifiers: gpui::Modifiers,
    ) -> (Vec<&'static str>, Vec<&'static str>) {
        let letters = "abcdefghijklmnopqrstuvwxyz0123456789,.;'[]-=`/";
        let letters = letters.split("").filter(|letter| !letter.is_empty());
        let named = [
            "space",
            "enter",
            "escape",
            "tab",
            "up",
            "down",
            "left",
            "right",
            "home",
            "end",
            "pageup",
            "pagedown",
            "backspace",
            "delete",
            "insert",
            "f1",
            "f4",
            "f5",
            "f10",
            "f12",
        ];
        letters
            .chain(named)
            .partition(|name| is_systems(&stroke(modifiers, name, None), os))
    }

    #[test]
    fn the_systems_own_chords_are_told_apart_on_each() {
        use OperatingSystem::{FreeBsd, Linux, Mac, Windows};
        let alt = |m: gpui::Modifiers| m.alt && !m.control && !m.platform;
        let alone = |m: gpui::Modifiers| !m.alt && !m.control && !m.platform;
        let none: &[&str] = &[];
        for modifiers in every_modifier() {
            for os in [Linux, FreeBsd] {
                let want: &[&str] = if alt(modifiers) { &["f4"] } else { none };
                assert_eq!(owners(os, modifiers).0, want, "{modifiers:?} on {os:?}");
            }
            let want: &[&str] = match modifiers {
                m if alt(m) => &["space", "f4"],
                m if alone(m) => &["f10"],
                _ => none,
            };
            assert_eq!(owners(Windows, modifiers).0, want, "{modifiers:?}");
            // Cmd is the system's on a Mac, but for what edits a line.
            let (systems, apps) = owners(Mac, modifiers);
            if modifiers.platform {
                let edits: &[&str] = match modifiers {
                    m if m.control || m.alt => none,
                    // A letter with Fn is the system's.
                    m if m.function && m.shift => &["up", "down", "left", "right"],
                    m if m.function => &["up", "down", "left", "right", "backspace", "delete"],
                    m if m.shift => &["z", "up", "down", "left", "right"],
                    _ => &[
                        "a",
                        "z",
                        "up",
                        "down",
                        "left",
                        "right",
                        "backspace",
                        "delete",
                    ],
                };
                assert_eq!(apps, edits, "{modifiers:?}");
            } else {
                assert_eq!(systems, none, "{modifiers:?}");
            }
        }
        // A modifier is no chord yet.
        let cmd = gpui::Modifiers {
            platform: true,
            ..gpui::Modifiers::none()
        };
        assert!(!is_systems(&stroke(cmd, "platform", None), Mac));
    }

    /// Text goes by the character the layout gives, and a chord by the key.
    #[test]
    fn a_layout_decides_what_is_typed_and_not_what_a_chord_is() {
        use OperatingSystem::{Linux, Mac, Windows};
        let none = gpui::Modifiers::none();
        let shift = gpui::Modifiers::shift();
        let ctrl = gpui::Modifiers::control();
        let alt = gpui::Modifiers::alt();
        let alt_gr = gpui::Modifiers {
            control: true,
            ..alt
        };
        let cmd = gpui::Modifiers {
            platform: true,
            ..none
        };
        let (n, s) = (held(none), held(shift));
        for (os, modifiers, name, typed, want, with) in [
            // Shift, Caps Lock, a composed character, another alphabet.
            (Linux, none, "*", Some("*"), '*', n),
            (Mac, shift, "8", Some("*"), '*', s),
            (Linux, none, "b", Some("B"), 'B', n),
            (Linux, none, "eacute", Some("é"), 'é', n),
            (Linux, none, "b", Some("и"), 'и', n),
            (Linux, alt, "b", Some("и"), 'b', held(alt)),
            (Linux, ctrl, "c", None, 'c', held(ctrl)),
            (Mac, cmd, "c", None, 'c', held(cmd)),
            (Linux, alt, "eacute", Some("é"), 'é', held(alt)),
            // AltGr, whose modifiers the core knows to type.
            (Windows, alt_gr, "8", Some("["), '[', held(alt_gr)),
            // Option types, but for the chords that edit a line.
            (Mac, alt, "5", Some("["), '[', n),
            (Mac, alt, "b", Some("∫"), 'b', held(alt)),
            (Mac, alt_gr, "b", Some("∫"), 'b', held(alt_gr)),
            (Linux, alt, "5", Some("["), '5', held(alt)),
        ] {
            let pressed = key(&stroke(modifiers, name, typed), os);
            let want = Key::new(KeyCode::Char(want), with);
            assert_eq!(pressed, Some(want), "{name} {typed:?} on {os:?}");
        }
    }
}
