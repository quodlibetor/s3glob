//! A key press, in the app's own type: an app turns its toolkit's events
//! into these, and every rule about keys is over them.

/// A key that was pressed. A release or a repeat is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key {
    pub(crate) code: KeyCode,
    pub(crate) modifiers: Modifiers,
}

/// Which key, as far as any rule tells keys apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyCode {
    /// The character it types, in the case that Shift gives it.
    Char(char),
    Enter,
    Esc,
    Tab,
    /// Shift-Tab.
    BackTab,
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
    Backspace,
    /// It deletes forwards.
    Delete,
    /// A key that means nothing here.
    Other,
}

/// The modifiers held with a key. The line edits match them exactly, so an
/// app gives every one it is told of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Modifiers {
    pub(crate) shift: bool,
    pub(crate) ctrl: bool,
    /// Option on a Mac.
    pub(crate) alt: bool,
    /// Cmd on a Mac, the Windows key elsewhere.
    pub(crate) sup: bool,
    /// A Meta key apart from Alt, which only some terminals report.
    pub(crate) meta: bool,
    pub(crate) hyper: bool,
}

impl Modifiers {
    pub(crate) const NONE: Modifiers = Modifiers {
        shift: false,
        ctrl: false,
        alt: false,
        sup: false,
        meta: false,
        hyper: false,
    };
    pub(crate) const SHIFT: Modifiers = Modifiers {
        shift: true,
        ..Modifiers::NONE
    };
    pub(crate) const CTRL: Modifiers = Modifiers {
        ctrl: true,
        ..Modifiers::NONE
    };
    pub(crate) const ALT: Modifiers = Modifiers {
        alt: true,
        ..Modifiers::NONE
    };
    pub(crate) const SUPER: Modifiers = Modifiers {
        sup: true,
        ..Modifiers::NONE
    };
    pub(crate) const META: Modifiers = Modifiers {
        meta: true,
        ..Modifiers::NONE
    };
    /// How Windows reports AltGr.
    pub(crate) const CTRL_ALT: Modifiers = Modifiers {
        ctrl: true,
        alt: true,
        ..Modifiers::NONE
    };

    /// Whether there is none but Shift, which a character can need.
    pub(crate) fn at_most_shift(self) -> bool {
        self == Modifiers::NONE || self == Modifiers::SHIFT
    }
}

impl Key {
    pub(crate) fn new(code: KeyCode, modifiers: Modifiers) -> Self {
        Key { code, modifiers }
    }

    /// Whether it is Ctrl-C, whatever else is held.
    pub(crate) fn is_ctrl_c(self) -> bool {
        self.code == KeyCode::Char('c') && self.modifiers.ctrl
    }
}
