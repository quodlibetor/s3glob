//! crossterm's key events to [`Key`]s: [`key`] is the one decider for which
//! event is which key.

use ratatui::crossterm::event::{KeyCode as TerminalCode, KeyEvent, KeyEventKind, KeyModifiers};

use s3glob::app::key::{Key, KeyCode, Modifiers};

/// The key that `event` presses. `None` for a release, which some terminals
/// (Windows) also report, and for a repeat: a key acts once.
pub(crate) fn key(event: &KeyEvent) -> Option<Key> {
    let KeyEvent {
        code,
        modifiers,
        kind,
        // Caps Lock, which the character already has in it, and whether the
        // key is on the keypad, which changes nothing.
        state: _,
    } = *event;
    match kind {
        KeyEventKind::Press => Some(Key::new(code_of(code), modifiers_of(modifiers))),
        KeyEventKind::Repeat | KeyEventKind::Release => None,
    }
}

fn code_of(code: TerminalCode) -> KeyCode {
    match code {
        TerminalCode::Char(c) => KeyCode::Char(c),
        TerminalCode::Enter => KeyCode::Enter,
        TerminalCode::Esc => KeyCode::Esc,
        TerminalCode::Tab => KeyCode::Tab,
        TerminalCode::BackTab => KeyCode::BackTab,
        TerminalCode::Up => KeyCode::Up,
        TerminalCode::Down => KeyCode::Down,
        TerminalCode::Left => KeyCode::Left,
        TerminalCode::Right => KeyCode::Right,
        TerminalCode::Home => KeyCode::Home,
        TerminalCode::End => KeyCode::End,
        TerminalCode::PageUp => KeyCode::PageUp,
        TerminalCode::PageDown => KeyCode::PageDown,
        TerminalCode::Backspace => KeyCode::Backspace,
        TerminalCode::Delete => KeyCode::Delete,
        TerminalCode::F(1) => KeyCode::F1,
        TerminalCode::Insert
        | TerminalCode::F(_)
        | TerminalCode::Null
        | TerminalCode::CapsLock
        | TerminalCode::ScrollLock
        | TerminalCode::NumLock
        | TerminalCode::PrintScreen
        | TerminalCode::Pause
        | TerminalCode::Menu
        | TerminalCode::KeypadBegin
        | TerminalCode::Media(_)
        | TerminalCode::Modifier(_) => KeyCode::Other,
    }
}

fn modifiers_of(modifiers: KeyModifiers) -> Modifiers {
    Modifiers {
        shift: modifiers.contains(KeyModifiers::SHIFT),
        ctrl: modifiers.contains(KeyModifiers::CONTROL),
        alt: modifiers.contains(KeyModifiers::ALT),
        sup: modifiers.contains(KeyModifiers::SUPER),
        meta: modifiers.contains(KeyModifiers::META),
        hyper: modifiers.contains(KeyModifiers::HYPER),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use ratatui::crossterm::event::{KeyEventState, MediaKeyCode, ModifierKeyCode};

    /// The event a terminal sends for a press of `key`.
    pub(crate) fn event_of(key: Key) -> KeyEvent {
        let code = match key.code {
            KeyCode::Char(c) => TerminalCode::Char(c),
            KeyCode::Enter => TerminalCode::Enter,
            KeyCode::Esc => TerminalCode::Esc,
            KeyCode::Tab => TerminalCode::Tab,
            KeyCode::BackTab => TerminalCode::BackTab,
            KeyCode::Up => TerminalCode::Up,
            KeyCode::Down => TerminalCode::Down,
            KeyCode::Left => TerminalCode::Left,
            KeyCode::Right => TerminalCode::Right,
            KeyCode::Home => TerminalCode::Home,
            KeyCode::End => TerminalCode::End,
            KeyCode::PageUp => TerminalCode::PageUp,
            KeyCode::PageDown => TerminalCode::PageDown,
            KeyCode::Backspace => TerminalCode::Backspace,
            KeyCode::Delete => TerminalCode::Delete,
            KeyCode::F1 => TerminalCode::F(1),
            KeyCode::Other => TerminalCode::F(5),
        };
        let Modifiers {
            shift,
            ctrl,
            alt,
            sup,
            meta,
            hyper,
        } = key.modifiers;
        let mut modifiers = KeyModifiers::NONE;
        for (held, flag) in [
            (shift, KeyModifiers::SHIFT),
            (ctrl, KeyModifiers::CONTROL),
            (alt, KeyModifiers::ALT),
            (sup, KeyModifiers::SUPER),
            (meta, KeyModifiers::META),
            (hyper, KeyModifiers::HYPER),
        ] {
            if held {
                modifiers |= flag;
            }
        }
        KeyEvent::new(code, modifiers)
    }

    /// Every key by its name, with any modifiers, and only when it goes down.
    #[test]
    fn a_press_is_its_key_and_a_release_or_a_repeat_is_none() {
        use KeyCode as K;
        use TerminalCode as T;
        let codes = [
            (T::Char('x'), K::Char('x')),
            (T::Char('X'), K::Char('X')),
            (T::Char(' '), K::Char(' ')),
            (T::Enter, K::Enter),
            (T::Esc, K::Esc),
            (T::Tab, K::Tab),
            (T::BackTab, K::BackTab),
            (T::Up, K::Up),
            (T::Down, K::Down),
            (T::Left, K::Left),
            (T::Right, K::Right),
            (T::Home, K::Home),
            (T::End, K::End),
            (T::PageUp, K::PageUp),
            (T::PageDown, K::PageDown),
            (T::Backspace, K::Backspace),
            (T::Delete, K::Delete),
            (T::Insert, K::Other),
            (T::F(1), K::F1),
            (T::F(2), K::Other),
            (T::Null, K::Other),
            (T::Media(MediaKeyCode::Play), K::Other),
            (T::Modifier(ModifierKeyCode::LeftShift), K::Other),
        ];
        for (code, want) in codes {
            for flags in 0..=KeyModifiers::all().bits() {
                let modifiers = KeyModifiers::from_bits(flags).unwrap();
                let event = |kind| KeyEvent {
                    code,
                    modifiers,
                    kind,
                    state: KeyEventState::NONE,
                };
                let pressed = key(&event(KeyEventKind::Press)).unwrap();
                assert_eq!(pressed.code, want, "{code:?}");
                // `event_of` names each modifier too, so none is lost and no
                // two are swapped.
                assert_eq!(event_of(pressed).modifiers, modifiers, "{code:?}");
                assert_eq!(key(&event(KeyEventKind::Release)), None, "{code:?}");
                assert_eq!(key(&event(KeyEventKind::Repeat)), None, "{code:?}");
            }
        }
    }
}
