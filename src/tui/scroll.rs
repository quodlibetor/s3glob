//! A pane's window onto a list (ARCHITECTURE.md § TUI § Results and history
//! scrolling).
//!
//! [`Scroll::follow`] is the one decider for the visible window: the
//! offset moves only as far as it must to keep the selection in view.
//! [`Scroll::window`] reads it for drawing, [`Scroll::moved`] applies a
//! key's move and [`Scroll::select`] a click's before following, and
//! [`Scroll::scrolled`] turns the wheel, which moves the window itself.
//! Heights are in items, not rows.

/// The selection's index and the first index shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scroll {
    pub(crate) selected: usize,
    pub(crate) offset: usize,
}

/// What to draw: `shown` items from `offset`, then, when `more > 0`, a line
/// counting the items below the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) offset: usize,
    pub(crate) shown: usize,
    pub(crate) more: usize,
}

impl Window {
    /// The indices of the items shown.
    pub(crate) fn items(self) -> std::ops::Range<usize> {
        self.offset..self.offset + self.shown
    }
}

/// A selection move, from a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Move {
    Up,
    Down,
    PageUp,
    PageDown,
    Home,
    End,
}

/// A turn of the wheel, in items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wheel {
    Up(usize),
    Down(usize),
}

impl Scroll {
    pub(crate) const TOP: Scroll = Scroll {
        selected: 0,
        offset: 0,
    };

    /// Clamp the selection into `len` items and move the offset as little
    /// as keeps the selection inside a window of `height` items.
    pub(crate) fn follow(self, len: usize, height: usize) -> Scroll {
        let Some(last) = len.checked_sub(1) else {
            return Scroll::TOP;
        };
        let selected = self.selected.min(last);
        if height == 0 {
            return Scroll {
                selected,
                offset: selected,
            };
        }
        let offset = if selected < self.offset {
            selected
        } else if selected >= self.offset + capacity(len, height, self.offset) {
            // A capacity is at most `height`, so no offset below this shows
            // the selection; `selected` itself always does.
            let from = (selected + 1).saturating_sub(height).max(self.offset);
            (from..=selected)
                .find(|&o| selected < o + capacity(len, height, o))
                .unwrap_or(selected)
        } else {
            self.offset
        };
        Scroll { selected, offset }
    }

    /// The window to draw for `len` items in `height`.
    pub(crate) fn window(self, len: usize, height: usize) -> Window {
        let Scroll {
            selected: _,
            offset,
        } = self.follow(len, height);
        let shown = capacity(len, height, offset).min(len - offset.min(len));
        Window {
            offset,
            shown,
            more: len.saturating_sub(offset + shown),
        }
    }

    /// Apply `step` to the selection, saturating at the ends, then follow.
    pub(crate) fn moved(self, step: Move, len: usize, height: usize) -> Scroll {
        let Some(last) = len.checked_sub(1) else {
            return Scroll::TOP;
        };
        let page = height.saturating_sub(1).max(1);
        let selected = self.selected.min(last);
        let selected = match step {
            Move::Up => selected.saturating_sub(1),
            Move::Down => (selected + 1).min(last),
            Move::PageUp => selected.saturating_sub(page),
            Move::PageDown => (selected + page).min(last),
            Move::Home => 0,
            Move::End => last,
        };
        Scroll {
            selected,
            offset: self.offset,
        }
        .follow(len, height)
    }

    /// Select the item at `index`, which must be in the window, so the
    /// offset stays.
    pub(crate) fn select(self, index: usize, len: usize, height: usize) -> Scroll {
        let next = Scroll {
            selected: index,
            offset: self.offset,
        }
        .follow(len, height);
        debug_assert_eq!(next.offset, self.offset, "{index} is out of view");
        next
    }

    /// Move the window by the wheel, as far as the first item or the last
    /// one, and the selection as little as keeps it inside.
    pub(crate) fn scrolled(self, wheel: Wheel, len: usize, height: usize) -> Scroll {
        let now = self.follow(len, height);
        if len == 0 || height == 0 {
            return now;
        }
        let offset = match wheel {
            Wheel::Up(n) => now.offset.saturating_sub(n),
            // The smallest offset that shows the last item; a pane that grew
            // can be past it, and stays there.
            Wheel::Down(n) => (now.offset + n).min(now.offset.max(len.saturating_sub(height))),
        };
        let last_shown = (offset + capacity(len, height, offset)).min(len) - 1;
        Scroll {
            selected: now.selected.clamp(offset, last_shown),
            offset,
        }
    }
}

/// How many items fit from `offset`: one row goes to the "… and N more"
/// line when more than `height` items lie at or after it.
fn capacity(len: usize, height: usize, offset: usize) -> usize {
    if height >= 2 && len.saturating_sub(offset) > height {
        height - 1
    } else {
        height
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Whether `selected` is drawn from offset `o`, by the window's own
    /// definition written out: the rows from `o` until the "more" line.
    fn shows(len: usize, height: usize, o: usize, selected: usize) -> bool {
        let rest = len - o;
        let rows = if height >= 2 && rest > height {
            height - 1
        } else {
            height.min(rest)
        };
        o <= selected && selected < o + rows
    }

    /// The offset that shows `selected` nearest to `previous`, by trying
    /// every offset.
    fn oracle_offset(len: usize, height: usize, previous: usize, selected: usize) -> usize {
        if len == 0 {
            return 0;
        }
        if height == 0 {
            return selected;
        }
        (0..len)
            .filter(|&o| shows(len, height, o, selected))
            .min_by_key(|&o| o.abs_diff(previous))
            .unwrap()
    }

    fn oracle_selected(step: Move, selected: usize, len: usize, height: usize) -> usize {
        if len == 0 {
            return 0;
        }
        let last = len - 1;
        let selected = selected.min(last);
        let page = std::cmp::max(1, height.saturating_sub(1));
        match step {
            Move::Up => selected.saturating_sub(1),
            Move::Down => std::cmp::min(selected + 1, last),
            Move::PageUp => selected.saturating_sub(page),
            Move::PageDown => std::cmp::min(selected + page, last),
            Move::Home => 0,
            Move::End => last,
        }
    }

    /// The window after the wheel, by trying every offset: up to the first
    /// that shows the last item, or to `previous` when that is past it.
    fn oracle_wheel(len: usize, height: usize, previous: usize, wheel: Wheel) -> usize {
        if len == 0 || height == 0 {
            return previous;
        }
        let end = (0..len).find(|&o| shows(len, height, o, len - 1)).unwrap();
        let (previous, n) = (isize::try_from(previous).unwrap(), |n| {
            isize::try_from(n).unwrap()
        });
        let target = match wheel {
            Wheel::Up(by) => previous - n(by),
            Wheel::Down(by) => previous + n(by),
        };
        (0..=end.max(usize::try_from(previous).unwrap()))
            .min_by_key(|&o| n(o).abs_diff(target))
            .unwrap()
    }

    #[derive(Debug, Clone, Copy)]
    enum Step {
        Key(Move),
        Wheel(Wheel),
        /// A click on a shown item.
        Click(prop::sample::Index),
    }

    fn step_strategy() -> impl Strategy<Value = Step> {
        let moves = prop::sample::select(vec![
            Move::Up,
            Move::Down,
            Move::PageUp,
            Move::PageDown,
            Move::Home,
            Move::End,
        ]);
        prop_oneof![
            4 => moves.prop_map(Step::Key),
            1 => (0usize..6).prop_map(|n| Step::Wheel(Wheel::Up(n))),
            1 => (0usize..6).prop_map(|n| Step::Wheel(Wheel::Down(n))),
            1 => any::<prop::sample::Index>().prop_map(Step::Click),
        ]
    }

    proptest! {
        #![proptest_config(crate::proptest_support::config(256))]

        #[test]
        fn scroll_follow_matches_the_brute_force_window(
            len in 0usize..40,
            height in 0usize..10,
            start in (0usize..45, 0usize..45),
            steps in prop::collection::vec(step_strategy(), 0..20),
        ) {
            let mut scroll = Scroll { selected: start.0, offset: start.1 }.follow(len, height);
            let selected = if len == 0 { 0 } else { start.0.min(len - 1) };
            prop_assert_eq!(scroll.selected, selected);
            let first = if len == 0 { 0 } else { oracle_offset(len, height, start.1, selected) };
            prop_assert_eq!(scroll.offset, first);
            for step in steps {
                let previous = scroll;
                match step {
                    Step::Key(step) => {
                        let want = oracle_selected(step, previous.selected, len, height);
                        scroll = previous.moved(step, len, height);
                        prop_assert_eq!(scroll.selected, want);
                        let offset = oracle_offset(len, height, previous.offset, want);
                        prop_assert_eq!(scroll.offset, offset);
                    }
                    Step::Wheel(wheel) => {
                        scroll = previous.scrolled(wheel, len, height);
                        let offset = oracle_wheel(len, height, previous.offset, wheel);
                        prop_assert_eq!(scroll.offset, offset);
                        let nearest = (0..len)
                            .filter(|&i| shows(len, height, offset, i))
                            .min_by_key(|&i| i.abs_diff(previous.selected));
                        prop_assert_eq!(scroll.selected, nearest.unwrap_or(previous.selected));
                    }
                    Step::Click(index) => {
                        let w = previous.window(len, height);
                        if w.shown == 0 {
                            continue;
                        }
                        let clicked = w.offset + index.index(w.shown);
                        scroll = previous.select(clicked, len, height);
                        prop_assert_eq!(scroll.selected, clicked);
                        prop_assert_eq!(scroll.offset, previous.offset);
                    }
                }
                prop_assert_eq!(scroll.follow(len, height), scroll);
                let w = scroll.window(len, height);
                prop_assert_eq!(w.offset, scroll.offset);
                prop_assert!(w.shown <= height);
                prop_assert_eq!(w.more, len - w.offset.min(len) - w.shown);
                if len > 0 && height > 0 {
                    prop_assert!(w.offset <= scroll.selected);
                    prop_assert!(scroll.selected < w.offset + w.shown);
                }
            }
        }
    }
}
