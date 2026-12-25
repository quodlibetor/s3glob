//! Where a list is scrolled to. The core owns that in whole items (`Scroll`);
//! a [`List`] has the pixels, which gpui's list, the wheel and the scrollbar
//! move by themselves, and keeps the two in step (ARCHITECTURE.md § *In the
//! GUI*, *Scrolling*). [`Panes`] has the two lists of an open bucket.

use std::ops::Range;

use gpui::{Pixels, Size, UniformListScrollHandle, point, px};
use s3glob::app::driver::{Driver, Flow, Input};
use s3glob::app::input::Pane;
use s3glob::app::scroll::Scroll;
use s3glob::listing::PageSource;

use crate::draw;
use crate::screen::{Part, Room};

/// An item cut by less than this counts as whole, since a list's length in
/// pixels is too large a number for a `Pixels` to be exact.
const SLACK: Pixels = px(1.);

/// The sizes that a list's scrolling turns on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Shape {
    /// The height of an item, as gpui draws it.
    pub item: Pixels,
    /// The height of the pane.
    pub height: Pixels,
    pub len: usize,
}

impl Shape {
    /// The items shown whole when `top` pixels are scrolled off. There are none
    /// in a pane lower than an item, and then it is where they would start.
    pub fn whole(self, top: Pixels) -> Range<usize> {
        let items = |to: Pixels| f64::from(to.max(px(0.))) / f64::from(self.item);
        let first = count(items(top - SLACK).ceil()).min(self.len.saturating_sub(1));
        let end = count(items(top + self.height + SLACK).floor()).min(self.len);
        let room = draw::whole(self.height, self.item);
        if end <= first + room || room == 0 {
            return first..end.clamp(first, first + room);
        }
        // Both edges cut an item by less than the slack, and the core has room
        // for one of them: that is the one with less cut off.
        let above = top - self.item * first;
        let below = self.item * end - (top + self.height);
        if above > below {
            end - room..end
        } else {
            first..first + room
        }
    }

    /// `top`, or the nearest that the list can be scrolled to.
    pub fn clamped(self, top: Pixels) -> Pixels {
        // The same sum as gpui's list makes, so that it has nothing to add.
        let end = self.item * self.len - self.height;
        top.min(end).max(px(0.))
    }

    /// Whether a list at `top` starts where `scroll` says.
    fn agrees(self, top: Pixels, scroll: Scroll) -> bool {
        self.whole(top).start == scroll.offset()
    }

    /// Where a list at `top` goes to show what `scroll` says, which is as near
    /// as it can be: to all of the core's window, unless it starts there
    /// already, and to the whole selected item, unless that was left off screen.
    fn following(self, top: Pixels, scroll: Scroll) -> Pixels {
        let top = self.clamped(if self.agrees(top, scroll) {
            top
        } else {
            let first = scroll.offset();
            let end = (first + draw::whole(self.height, self.item)).min(self.len);
            self.showing(first..end, top)
        });
        let selected = scroll.selected();
        if scroll.off_screen() || self.whole(top).contains(&selected) {
            return top;
        }
        self.clamped(self.showing(selected..selected + 1, top))
    }

    /// The nearest to `top` that has all of `items` in view, or the first one's
    /// head when they are higher than the pane.
    fn showing(self, items: Range<usize>, top: Pixels) -> Pixels {
        let from = self.item * items.end - self.height;
        top.max(from).min(self.item * items.start)
    }
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "it is not negative, and far below 2^52"
)]
fn count(items: f64) -> usize {
    items as usize
}

/// A move smaller than this is gpui's and no person's: it rounds the end of a
/// list to hundredths of a pixel.
const ROUNDING: Pixels = px(0.02);

/// What the core has of one list.
pub trait Scrolls {
    /// Where it is scrolled to, and its sizes as last drawn.
    fn position(&self) -> (Scroll, Shape);
    /// Whether a person may scroll it now.
    fn takes_mouse(&self) -> bool;
    /// It was scrolled, and shows `whole` items from `first` on.
    fn scrolled_to(&mut self, first: usize, whole: usize);
}

/// The scrolling of one list, by [`Self::hear`] before every input and every
/// frame, and [`Self::follow`] after an input and after a new size.
#[derive(Default)]
pub struct List {
    handle: UniformListScrollHandle,
    /// Where the top is as far as the core knows: it differs from the handle's
    /// once a wheel or the scrollbar has moved the list.
    known: Pixels,
    /// The core's first item and the length when they were last in step.
    followed: (usize, usize),
}

impl List {
    fn top(&self) -> Pixels {
        -self.handle.0.borrow().base_handle.offset().y
    }

    fn put(&mut self, top: Pixels) {
        if top != self.top() {
            let handle = &self.handle.0.borrow().base_handle;
            handle.set_offset(point(px(0.), -top));
        }
        self.known = top;
    }

    /// For gpui's list and its scrollbar.
    pub fn handle(&self) -> &UniformListScrollHandle {
        &self.handle
    }

    /// Tell the core if a person has scrolled the list, so that nothing acts
    /// on, or shows, an older position.
    pub fn hear(&mut self, core: &mut impl Scrolls) {
        if (self.top() - self.known).abs() < ROUNDING {
            self.known = self.top();
        } else if core.takes_mouse() {
            self.tell(core);
        } else {
            self.put(self.known);
        }
    }

    /// Tell the core where the list is.
    fn tell(&mut self, core: &mut impl Scrolls) {
        let (_, shape) = core.position();
        self.put(shape.clamped(self.top()));
        let whole = shape.whole(self.known);
        self.followed = (whole.start, shape.len);
        core.scrolled_to(whole.start, whole.len());
    }

    /// Bring the list to where the core is.
    pub fn follow(&mut self, core: &mut impl Scrolls) {
        let (scroll, shape) = core.position();
        // At its end the list may be short of the core's first item. Once
        // more items come, going there would move it under the pointer.
        let grew = self.followed.0 == scroll.offset() && self.followed.1 < shape.len;
        if grew && !shape.agrees(self.top(), scroll) {
            // Under the sheet it is told later, as `followed` stays.
            if core.takes_mouse() {
                self.tell(core);
            }
            return;
        }
        self.put(shape.following(self.top(), scroll));
        self.followed = (scroll.offset(), shape.len);
        let shown = shape.whole(self.known).contains(&scroll.selected());
        if shown && scroll.off_screen() && core.takes_mouse() {
            self.tell(core);
        }
    }
}

/// The list of `pane` in the core, in this room.
struct OfPane<'a, S: PageSource> {
    driver: &'a mut Driver<S>,
    pane: Pane,
    room: Room,
}

impl<S: PageSource + 'static> Scrolls for OfPane<'_, S> {
    fn position(&self) -> (Scroll, Shape) {
        let view = self.driver.app().view();
        let len = match self.pane {
            Pane::Results => view.results_len(),
            Pane::History => view.history_len(),
        };
        (view.scroll(self.pane), self.room.shape(self.pane, len))
    }

    fn takes_mouse(&self) -> bool {
        self.driver.app().takes_mouse()
    }

    fn scrolled_to(&mut self, first: usize, whole: usize) {
        let pane = self.pane;
        // It never quits.
        let _: Flow = self.driver.apply(Input::ScrolledTo { pane, first, whole });
    }
}

/// The two panes' lists, in the room that they were last drawn in.
pub struct Panes {
    room: Room,
    results: List,
    history: List,
}

impl Panes {
    pub fn new(room: Room) -> Self {
        Panes {
            room,
            results: List::default(),
            history: List::default(),
        }
    }

    pub fn room(&self) -> Room {
        self.room
    }

    /// For gpui's list and its scrollbar.
    pub fn handle(&self, pane: Pane) -> &UniformListScrollHandle {
        match pane {
            Pane::Results => self.results.handle(),
            Pane::History => self.history.handle(),
        }
    }

    fn list(&mut self, pane: Pane) -> &mut List {
        match pane {
            Pane::Results => &mut self.results,
            Pane::History => &mut self.history,
        }
    }

    /// Apply `input`, and bring the lists to where the core is then.
    pub fn apply<S: PageSource + 'static>(&mut self, driver: &mut Driver<S>, input: Input) -> Flow {
        self.hear(driver);
        let flow = driver.apply(input);
        self.follow(driver);
        flow
    }

    /// [`List::hear`] of both.
    pub fn hear<S: PageSource + 'static>(&mut self, driver: &mut Driver<S>) {
        for pane in [Pane::Results, Pane::History] {
            let room = self.room;
            self.list(pane).hear(&mut OfPane { driver, pane, room });
        }
    }

    fn follow<S: PageSource + 'static>(&mut self, driver: &mut Driver<S>) {
        for pane in [Pane::Results, Pane::History] {
            let room = self.room;
            self.list(pane).follow(&mut OfPane { driver, pane, room });
        }
    }

    /// `part` was drawn `size` big. The core hears of it when a pane has room
    /// for another number of items.
    pub fn drew<S: PageSource + 'static>(
        &mut self,
        driver: &mut Driver<S>,
        part: Part,
        size: Size<Pixels>,
        scale: f32,
    ) {
        let before = self.room.viewport();
        self.room.set(part, size, scale);
        let now = self.room.viewport();
        if now != before {
            // It never quits.
            let _: Flow = driver.apply(Input::Viewport(now));
        }
        // gpui has drawn the lists at this size, and kept them within their
        // ends. Nobody did that by hand, so the core doesn't hear of it.
        self.follow(driver);
    }
}
