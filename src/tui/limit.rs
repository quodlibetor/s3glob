//! The limit control's number: which text is a prefix limit, and the one
//! offered when discovery stops. ARCHITECTURE.md § TUI § The limit control.

use std::num::{IntErrorKind, NonZeroUsize};

use ratatui::crossterm::event::KeyEvent;
use tui_input::InputRequest;

use super::line_edit::{LineBox, request};
use crate::glob_matcher::PrefixLimit;

/// The limit control of a query that stopped at the prefix limit: the
/// limit in force and the text of the one to raise it to.
#[derive(Debug)]
pub(crate) struct LimitBox {
    hit: PrefixLimit,
    text: LineBox,
}

/// Why the box's text can't be run as a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotALimit {
    Empty,
    /// It doesn't fit a `usize`.
    TooLarge,
    /// Not above the limit in force, which it carries: such a run would
    /// stop at the same place or sooner.
    NotAbove(NonZeroUsize),
}

impl LimitBox {
    /// A box offering a limit that lets the stopped step pass.
    pub(crate) fn new(hit: PrefixLimit) -> Self {
        let mut text = LineBox::default();
        text.replace(suggested(&hit).to_string());
        LimitBox { hit, text }
    }

    /// The stop the control raises the limit of.
    pub(crate) fn hit(&self) -> &PrefixLimit {
        &self.hit
    }

    pub(crate) fn text(&self) -> &LineBox {
        &self.text
    }

    /// The limit the text names: the one decider for which text is a limit.
    pub(crate) fn raised(&self) -> Result<NonZeroUsize, NotALimit> {
        let in_force = self.hit.limit();
        match self.text.value().parse::<usize>() {
            Ok(n) => NonZeroUsize::new(n)
                .filter(|n| *n > in_force)
                .ok_or(NotALimit::NotAbove(in_force)),
            Err(e) if *e.kind() == IntErrorKind::Empty => Err(NotALimit::Empty),
            // The text is digits only, so what is left is overflow.
            Err(_) => Err(NotALimit::TooLarge),
        }
    }

    /// Apply `key` as a line edit; a character other than a digit is
    /// ignored.
    pub(crate) fn apply(&mut self, key: &KeyEvent) {
        if let Some(InputRequest::InsertChar(c)) = request(key)
            && !c.is_ascii_digit()
        {
            return;
        }
        self.text.apply(key);
    }
}

/// The limit in force times ten, as often as it takes to pass the step that
/// stopped, and at least once.
fn suggested(hit: &PrefixLimit) -> NonZeroUsize {
    let ten = NonZeroUsize::MIN.saturating_add(9);
    let mut limit = hit.limit().saturating_mul(ten);
    while limit.get() < hit.found() {
        limit = limit.saturating_mul(ten);
    }
    limit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggested_passes_the_step_that_stopped() {
        let max = usize::MAX;
        for (limit, found, want) in [
            (2, 3, 20),
            (2, 20, 20),
            (2, 21, 200),
            (100_000, 100_437, 1_000_000),
            (max / 2, max / 2 + 1, max),
            (max / 10, max, max),
        ] {
            let hit = PrefixLimit::at(NonZeroUsize::new(limit).unwrap(), "*", found);
            assert_eq!(suggested(&hit).get(), want, "{limit} {found}");
        }
    }
}
