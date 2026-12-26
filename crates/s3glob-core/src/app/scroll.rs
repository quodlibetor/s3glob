//! A pane's window onto a list (ARCHITECTURE.md § TUI § Results and history
//! scrolling).
//!
//! [`Scroll::follow`] is the one decider for the visible window: the
//! offset moves only as far as it must to keep the selection in view, and
//! not at all once the wheel has left the selection outside.
//! [`Scroll::window`] reads it for drawing, [`Scroll::moved`] applies a
//! key's move and [`Scroll::select`] a click's before showing the result,
//! and [`Scroll::scrolled`] turns the wheel, which moves the window and
//! never the selection. [`Scroll::scrolled_to`] does so for an app whose own
//! list has moved. Heights are in items, not rows.

/// The selection's index and the first index shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scroll {
    pub(crate) selected: usize,
    pub(crate) offset: usize,
    /// Set afresh by whatever returns a `Scroll`. `follow` needs what was so
    /// before the length or the height changed, and is called after.
    keeps: Keeps,
}

/// What stays when the list or the height changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keeps {
    /// The selection stays in the window.
    Selection,
    /// The window stays where the wheel left it, the selection outside. When it
    /// is `cut`, an app's own list was left within an item, so that it shows
    /// one whole item fewer than there is room for.
    Window { cut: bool },
}

/// What a pane has room for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Height {
    /// How many whole items.
    pub(crate) items: usize,
    /// Whether "… and N more" takes the place of the last one while there are
    /// items below it.
    pub(crate) count_line: bool,
}

/// What to draw: `shown` items from `offset`, then, when `more > 0`, a line
/// counting the items below the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub offset: usize,
    pub(crate) shown: usize,
    pub more: usize,
}

impl Window {
    /// The indices of the items shown.
    pub fn items(self) -> std::ops::Range<usize> {
        self.offset..self.offset + self.shown
    }
}

/// A move of a selection, or of a text that is scrolled, from a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Move {
    Up,
    Down,
    PageUp,
    PageDown,
    Home,
    End,
}

/// A turn of the wheel, in items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wheel {
    Up(usize),
    Down(usize),
}

impl Scroll {
    /// The selected item.
    pub fn selected(&self) -> usize {
        self.selected
    }

    /// The first item shown.
    pub fn offset(&self) -> usize {
        self.offset
    }

    pub(crate) const TOP: Scroll = Scroll {
        selected: 0,
        offset: 0,
        keeps: Keeps::Selection,
    };

    /// Clamp the selection into `len` items, and keep it in a window of
    /// `height` items if it was in the window. If the wheel had left it
    /// outside, the window stays.
    pub(crate) fn follow(self, len: usize, height: Height) -> Scroll {
        match (self.keeps, len.checked_sub(1)) {
            (Keeps::Window { cut }, Some(last)) if height.items > 0 || cut => {
                let (selected, offset) = (self.selected.min(last), self.offset.min(last));
                Scroll::at(selected, offset, len, height, cut)
            }
            (Keeps::Window { .. } | Keeps::Selection, _) => self.show(len, height),
        }
    }

    /// As [`Self::follow`], once the selected item is at `selected`.
    pub(crate) fn follow_at(self, selected: usize, len: usize, height: Height) -> Scroll {
        Scroll { selected, ..self }.follow(len, height)
    }

    /// Whether the wheel has left the selection outside the window, or cut.
    pub fn off_screen(self) -> bool {
        matches!(self.keeps, Keeps::Window { .. })
    }

    /// `selected` and `offset` as they are, in a pane that was left `cut` or
    /// has room for an item.
    fn at(selected: usize, offset: usize, len: usize, height: Height, cut: bool) -> Scroll {
        let whole = capacity(len, height, offset).saturating_sub(usize::from(cut));
        let shown = offset..offset + whole;
        Scroll {
            selected,
            offset,
            keeps: if shown.contains(&selected) {
                Keeps::Selection
            } else {
                Keeps::Window { cut }
            },
        }
    }

    /// Clamp the selection into `len` items and move the offset as little
    /// as brings the selection inside a window of `height` items, wherever
    /// the wheel had left it.
    pub(crate) fn show(self, len: usize, height: Height) -> Scroll {
        let Some(last) = len.checked_sub(1) else {
            return Scroll::TOP;
        };
        let selected = self.selected.min(last);
        if height.items == 0 {
            return Scroll {
                selected,
                offset: selected,
                keeps: Keeps::Selection,
            };
        }
        let offset = if selected < self.offset {
            selected
        } else if selected >= self.offset + capacity(len, height, self.offset) {
            // A capacity is at most `items`, so no offset below this shows
            // the selection; `selected` itself always does.
            let from = (selected + 1).saturating_sub(height.items).max(self.offset);
            (from..=selected)
                .find(|&o| selected < o + capacity(len, height, o))
                .unwrap_or(selected)
        } else {
            self.offset
        };
        Scroll {
            selected,
            offset,
            keeps: Keeps::Selection,
        }
    }

    /// The window to draw for `len` items in a pane of `items` that has a
    /// count line.
    pub fn window(self, len: usize, items: usize) -> Window {
        let height = Height {
            items,
            count_line: true,
        };
        let Scroll {
            selected: _,
            offset,
            keeps: _,
        } = self.follow(len, height);
        let shown = capacity(len, height, offset).min(len - offset.min(len));
        Window {
            offset,
            shown,
            more: len.saturating_sub(offset + shown),
        }
    }

    /// Apply `step` to the selection, saturating at the ends, and show it.
    pub(crate) fn moved(self, step: Move, len: usize, height: Height) -> Scroll {
        let Some(last) = len.checked_sub(1) else {
            return Scroll::TOP;
        };
        let page = height.items.saturating_sub(1).max(1);
        let selected = self.selected.min(last);
        let selected = match step {
            Move::Up => selected.saturating_sub(1),
            Move::Down => (selected + 1).min(last),
            Move::PageUp => selected.saturating_sub(page),
            Move::PageDown => (selected + page).min(last),
            Move::Home => 0,
            Move::End => last,
        };
        Scroll { selected, ..self }.show(len, height)
    }

    /// Select the item at `index` and show it: in the window, the offset
    /// stays; outside it, the window moves as little as shows the item.
    pub(crate) fn select(self, index: usize, len: usize, height: Height) -> Scroll {
        Scroll {
            selected: index,
            ..self
        }
        .show(len, height)
    }

    /// Move the window by the wheel, as far as the first item or the last
    /// one. The selection stays.
    pub(crate) fn scrolled(self, wheel: Wheel, len: usize, height: Height) -> Scroll {
        let now = self.follow(len, height);
        if len == 0 || height.items == 0 {
            return now;
        }
        let offset = match wheel {
            Wheel::Up(n) => now.offset.saturating_sub(n),
            // The smallest offset that shows the last item; a pane that grew
            // can be past it, and stays there.
            Wheel::Down(n) => {
                (now.offset + n).min(now.offset.max(len.saturating_sub(height.items)))
            }
        };
        Scroll::at(now.selected, offset, len, height, false)
    }

    /// An app's own list now starts at the item `first`, or at the last one,
    /// and shows `whole` items from there with nothing cut off. The selection
    /// stays.
    pub(crate) fn scrolled_to(
        self,
        first: usize,
        whole: usize,
        len: usize,
        height: Height,
    ) -> Scroll {
        let now = self.follow(len, height);
        let Some(last) = len.checked_sub(1) else {
            return now;
        };
        let offset = first.min(last);
        let room = capacity(len, height, offset).min(len - offset);
        // In a pane lower than an item, every one is cut.
        let cut = whole < room || room == 0;
        Scroll::at(now.selected, offset, len, height, cut)
    }
}

/// How many items fit from `offset`: one row goes to the "… and N more"
/// line, if the pane has one, when more than `items` lie at or after it.
fn capacity(len: usize, height: Height, offset: usize) -> usize {
    let Height { items, count_line } = height;
    if count_line && items >= 2 && len.saturating_sub(offset) > items {
        items - 1
    } else {
        items
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use proptest::prelude::*;

    use super::*;

    /// Whether `selected` is drawn from offset `o`, by the window's own
    /// definition written out: the rows from `o` until the "more" line, if
    /// there is to be one.
    fn shows(len: usize, height: Height, o: usize, selected: usize) -> bool {
        let rest = len - o;
        let rows = if height.count_line && height.items >= 2 && rest > height.items {
            height.items - 1
        } else {
            height.items.min(rest)
        };
        o <= selected && selected < o + rows
    }

    /// Whether the selection is outside the window: with one that is `cut`, its
    /// last item is outside too.
    fn off(len: usize, height: Height, scroll: Scroll, cut: bool) -> bool {
        let Scroll {
            selected,
            offset,
            keeps: _,
        } = scroll;
        let shown = (0..len).filter(|&i| shows(len, height, offset, i));
        let whole = shown.count().saturating_sub(usize::from(cut));
        len > 0 && (height.items > 0 || cut) && !(offset..offset + whole).contains(&selected)
    }

    /// The offset that shows `selected` nearest to `previous`, by trying
    /// every offset.
    fn oracle_offset(len: usize, height: Height, previous: usize, selected: usize) -> usize {
        if len == 0 {
            return 0;
        }
        if height.items == 0 {
            return selected;
        }
        (0..len)
            .filter(|&o| shows(len, height, o, selected))
            .min_by_key(|&o| o.abs_diff(previous))
            .unwrap()
    }

    fn oracle_selected(step: Move, selected: usize, len: usize, height: Height) -> usize {
        if len == 0 {
            return 0;
        }
        let last = len - 1;
        let selected = selected.min(last);
        let page = std::cmp::max(1, height.items.saturating_sub(1));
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
    fn oracle_wheel(len: usize, height: Height, previous: usize, wheel: Wheel) -> usize {
        if len == 0 || height.items == 0 {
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
        /// The app's own list scrolled to an item, and whether it stopped
        /// within one.
        To(usize, bool),
        /// A click on a shown item.
        Click(prop::sample::Index),
        /// A key that only shows the selection, or a download's start.
        Show,
        /// Items arrive or go.
        Len(usize),
        Height(usize),
        /// The history's selected entry is elsewhere in the list.
        At(usize),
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
            2 => (0usize..6).prop_map(|n| Step::Wheel(Wheel::Up(n))),
            2 => (0usize..6).prop_map(|n| Step::Wheel(Wheel::Down(n))),
            3 => (0usize..45, any::<bool>()).prop_map(|(first, cut)| Step::To(first, cut)),
            1 => any::<prop::sample::Index>().prop_map(Step::Click),
            1 => Just(Step::Show),
            2 => (0usize..40).prop_map(Step::Len),
            2 => (0usize..10).prop_map(Step::Height),
            1 => (0usize..45).prop_map(Step::At),
        ]
    }

    /// Where the selection was when the wheel or a change of the list or
    /// the height came: these are the cases the property is about.
    #[derive(Default)]
    struct Seen {
        above: Cell<usize>,
        inside: Cell<usize>,
        below: Cell<usize>,
    }

    /// Every step against an oracle that keeps no flag: whether the wheel
    /// had left the selection outside is worked out from the length and the
    /// height before the step.
    #[test]
    fn scroll_follow_matches_the_brute_force_window() {
        let seen = Seen::default();
        proptest!(crate::proptest_support::config(256), |(
            mut len in 0usize..40,
            (items, count_line) in (0usize..10, any::<bool>()),
            start in (0usize..45, 0usize..45),
            steps in prop::collection::vec(step_strategy(), 0..20),
        )| {
            let mut height = Height { items, count_line };
            // The last scroll left the window within an item.
            let mut cut = false;
            let mut scroll = Scroll { selected: start.0, offset: start.1, keeps: Keeps::Selection }
                .follow(len, height);
            let selected = if len == 0 { 0 } else { start.0.min(len - 1) };
            prop_assert_eq!(scroll.selected, selected);
            let first = if len == 0 { 0 } else { oracle_offset(len, height, start.1, selected) };
            prop_assert_eq!(scroll.offset, first);
            for step in steps {
                let previous = scroll;
                let items = height.items;
                let outside = off(len, height, previous, cut);
                let follows = |len: usize, height: Height, selected: usize| {
                    if outside && len > 0 && (height.items > 0 || cut) {
                        previous.offset.min(len - 1)
                    } else {
                        oracle_offset(len, height, previous.offset, selected)
                    }
                };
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
                        cut &= items == 0;
                        let offset = oracle_wheel(len, height, previous.offset, wheel);
                        prop_assert_eq!(scroll.offset, offset);
                        prop_assert_eq!(scroll.selected, previous.selected);
                    }
                    Step::To(first, within) => {
                        let offset = first.min(len.saturating_sub(1));
                        let room = (offset..len).filter(|&i| shows(len, height, offset, i));
                        let whole = room.count().saturating_sub(usize::from(within));
                        scroll = previous.scrolled_to(first, whole, len, height);
                        cut = len > 0 && (within || items == 0);
                        prop_assert_eq!(scroll.offset, offset);
                        prop_assert_eq!(scroll.selected, previous.selected);
                    }
                    Step::Click(index) => {
                        // Any item: an app may name one it no longer shows.
                        if len == 0 || items == 0 {
                            continue;
                        }
                        let clicked = index.index(len);
                        scroll = previous.select(clicked, len, height);
                        prop_assert_eq!(scroll.selected, clicked);
                        let offset = oracle_offset(len, height, previous.offset, clicked);
                        prop_assert_eq!(scroll.offset, offset);
                        if shows(len, height, previous.offset, clicked) {
                            prop_assert_eq!(scroll.offset, previous.offset);
                        }
                    }
                    Step::Show => {
                        scroll = previous.show(len, height);
                        prop_assert_eq!(scroll.selected, previous.selected);
                        let offset = oracle_offset(len, height, previous.offset, scroll.selected);
                        prop_assert_eq!(scroll.offset, offset);
                    }
                    Step::Len(_) | Step::Height(_) | Step::At(_) => {
                        let at = match step {
                            Step::Len(to) => {
                                len = to;
                                scroll = previous.follow(len, height);
                                previous.selected
                            }
                            Step::Height(to) => {
                                height.items = to;
                                scroll = previous.follow(len, height);
                                previous.selected
                            }
                            Step::At(to) => {
                                scroll = previous.follow_at(to, len, height);
                                to
                            }
                            Step::Key(_)
                            | Step::Wheel(_)
                            | Step::To(_, _)
                            | Step::Click(_)
                            | Step::Show => {
                                unreachable!("matched above")
                            }
                        };
                        let want = at.min(len.saturating_sub(1));
                        prop_assert_eq!(scroll.selected, want);
                        prop_assert_eq!(scroll.offset, follows(len, height, want));
                        let seen = if !outside {
                            &seen.inside
                        } else if previous.selected < previous.offset {
                            &seen.above
                        } else {
                            &seen.below
                        };
                        seen.set(seen.get() + 1);
                    }
                }
                prop_assert_eq!(scroll.follow(len, height), scroll);
                let items = height.items;
                // Once the selection is shown, nothing is left as it was.
                cut &= scroll.off_screen();
                let outside = off(len, height, scroll, cut);
                prop_assert_eq!(scroll.off_screen(), outside);
                if height.count_line && !cut {
                    let w = scroll.window(len, items);
                    prop_assert_eq!(w.offset, scroll.offset);
                    prop_assert!(w.shown <= items);
                    prop_assert_eq!(w.more, len - w.offset.min(len) - w.shown);
                    if len > 0 && items > 0 {
                        prop_assert_eq!(w.items().contains(&scroll.selected), !outside);
                    }
                }
            }
        });
        let Seen {
            above,
            inside,
            below,
        } = seen;
        let seen = [above.get(), inside.get(), below.get()];
        assert!(seen.iter().all(|&n| n > 0), "{seen:?}");
    }
}
