//! A key press, in the app's own type: an app turns its toolkit's events
//! into these, and every rule about keys is over them.

/// A key that was pressed. A release or a repeat is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Key {
    pub code: KeyCode,
    pub modifiers: Modifiers,
}

/// Which key, as far as any rule tells keys apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyCode {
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
    F1,
    /// A key that means nothing here.
    Other,
}

/// The modifiers held with a key. The line edits match them exactly, so an
/// app gives every one it is told of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Modifiers {
    pub shift: bool,
    pub ctrl: bool,
    /// Option on a Mac.
    pub alt: bool,
    /// Cmd on a Mac, the Windows key elsewhere.
    pub sup: bool,
    /// A Meta key apart from Alt, which only some terminals report.
    pub meta: bool,
    pub hyper: bool,
}

impl Modifiers {
    pub const NONE: Modifiers = Modifiers {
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
    pub fn new(code: KeyCode, modifiers: Modifiers) -> Self {
        Key { code, modifiers }
    }

    /// Whether it is Ctrl-C, whatever else is held.
    pub fn is_ctrl_c(self) -> bool {
        self.code == KeyCode::Char('c') && self.modifiers.ctrl
    }

    /// Whether it is Ctrl-L, with nothing else held.
    pub fn is_ctrl_l(self) -> bool {
        self.code == KeyCode::Char('l') && self.modifiers == Modifiers::CTRL
    }

    /// Whether it is Ctrl-R, with nothing else held.
    pub fn is_ctrl_r(self) -> bool {
        self.code == KeyCode::Char('r') && self.modifiers == Modifiers::CTRL
    }

    /// Whether it is Ctrl-O, with nothing else held.
    pub fn is_ctrl_o(self) -> bool {
        self.code == KeyCode::Char('o') && self.modifiers == Modifiers::CTRL
    }
}
