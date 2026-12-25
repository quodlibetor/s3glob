//! What the window's screens do alike, whichever is shown: where a keystroke
//! goes, what a press ends, the loop that feeds the core's own inputs, the
//! clipboard's commands and closing (ARCHITECTURE.md § *In the GUI*). What an
//! input does is a [`Page`]'s own, which asks its part of the core.

use std::cell::Cell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use gpui::{
    App as Gpui, AppContext as _, Context, Entity, FocusHandle, InteractiveElement as _,
    KeyDownEvent, Keystroke, MouseButton, MouseDownEvent, OperatingSystem, ParentElement as _,
    Render, Role, Stateful, StatefulInteractiveElement as _, Styled as _, Subscription, Task,
    WeakEntity, Window, canvas, div,
};
use gpui_base::actions::Confirm;
use s3glob::app::driver::Held;
use s3glob::app::help::HelpTab;
use s3glob::app::key::{Key, KeyCode};
use s3glob::app::line_edit::{LineBox, TextAct};

use crate::clipboard;
use crate::keys::{self, Clip, Closer};
use crate::text_box::{Content, Do, Out, TextBox, Wants};

/// The longest that inputs are applied before a frame may be drawn.
const BUDGET: Duration = Duration::from_millis(4);

/// Who feeds the core its own inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feed {
    Loop,
    /// A test, one at a time.
    #[cfg(test)]
    ByHand,
}

/// What a person did to a text box.
pub enum BoxAct {
    /// It wants the keys.
    Press,
    Text(TextAct),
}

/// A screen of the window. All of these but the asking ones are called with
/// nothing half done in its boxes.
pub trait Page: Render + Sized + 'static {
    /// Names its text boxes.
    type Box: Copy + 'static;
    const BOXES: &'static [Self::Box];

    fn wires(&self) -> &Wires;
    fn text_box(&self, id: Self::Box) -> &Entity<TextBox>;
    /// `None` while the box isn't shown.
    fn content(&self, id: Self::Box) -> Option<Content>;
    fn line(&self, id: Self::Box) -> Option<&LineBox>;
    fn box_with_keys(&self) -> Option<Self::Box>;
    /// Whether `key` types its character into the box that has the keys.
    fn types_in_box(&self, key: &Key) -> bool;
    /// Where `key` goes if a list of choices gets it, `None` being one without a
    /// name.
    fn list_takes(&self, key: Option<&Key>, cx: &Gpui) -> Option<Route>;
    /// Whether the repeats of a held key do nothing now.
    fn drops_repeats(&self) -> bool;
    /// What Copy puts on the clipboard.
    fn copied(&self, cx: &Gpui) -> Option<String>;
    /// Whether an edit is refused, and so may not reach the clipboard either.
    fn refuses_edits(&self) -> bool;

    /// Apply the core's next own input, if one is ready.
    fn poll_own(
        &mut self,
        task: &mut TaskContext<'_>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Poll<()>;
    /// The left button went down somewhere.
    fn on_press(&mut self, window: &mut Window, cx: &mut Context<Self>);
    fn on_key(&mut self, key: Key, held: Held, window: &mut Window, cx: &mut Context<Self>);
    fn on_box(&mut self, id: Self::Box, act: BoxAct, window: &mut Window, cx: &mut Context<Self>);
    fn on_paste(&mut self, text: String, window: &mut Window, cx: &mut Context<Self>);
    /// The person closes the window, which stays until the page ends the app.
    fn on_close(&mut self, window: &mut Window, cx: &mut Context<Self>);
}

/// What `line` is to a box that shows it.
pub fn content(line: &LineBox, has_keys: bool, types: bool) -> Content {
    Content {
        text: line.value().to_owned(),
        anchor: line.anchor(),
        head: line.cursor(),
        has_keys,
        types,
        can_undo: line.can_undo(),
        can_redo: line.can_redo(),
    }
}

/// What ties a page to its window. Dropped with the page.
pub struct Wires {
    /// Has the keys, so a screen reader follows the core's focus inside it.
    pub focus: FocusHandle,
    /// The open help's, which is drawn inside the page.
    pub help_focus: FocusHandle,
    /// Whether a key has been pressed since the page became what it is.
    pressed: Cell<bool>,
    /// Whether the left button has been pressed since then, but for the rest of
    /// a double click that began before.
    clicked: Cell<bool>,
    /// Feeds the core's own inputs. `None` in a test that does so itself.
    _loop: Option<Task<()>>,
    _keys: Subscription,
    _activation: Subscription,
}

impl Wires {
    /// Give the page that `cx` is making the window's keys and its closing.
    pub fn new<P: Page>(feed: Feed, window: &mut Window, cx: &mut Context<P>) -> Self {
        let focus = cx.focus_handle();
        window.focus(&focus, cx);

        let own = window.window_handle();
        let this = cx.weak_entity();
        // Before any binding, `Root`'s Tab among them. `on_key_down` gets a
        // stopped key even so, as the first listener, and only there does gpui
        // say whether the key is held. So the focus must stay on the page's
        // element or inside it: a key pressed while nothing has the focus is
        // lost.
        let keys = cx.intercept_keystrokes(move |event, window, cx| {
            if window.window_handle() != own {
                return;
            }
            let (stroke, os) = (&event.keystroke, cx.platform_info().os);
            let route = this.read_with(cx, |this, cx| route(this, stroke, Held::No, os, cx));
            // An error is that the page is gone.
            if route.is_ok_and(|route| !route.lets_through()) {
                cx.stop_propagation();
            }
        });
        let activation = cx.observe_window_activation(window, |_, window, cx| {
            if !window.is_window_active() {
                // Afterwards: this page can't be read while it is updated.
                let this = cx.weak_entity();
                window.defer(cx, move |window, cx| settle(&this, window, cx));
            }
        });
        let this = cx.weak_entity();
        window.on_window_should_close(cx, move |window, cx| {
            close(&this, window, cx);
            // Refused while there is a page: ending it closes the window.
            this.upgrade().is_none()
        });
        Wires {
            focus,
            help_focus: cx.focus_handle(),
            pressed: Cell::new(false),
            clicked: Cell::new(false),
            _loop: match feed {
                Feed::Loop => Some(run(window, cx)),
                #[cfg(test)]
                Feed::ByHand => None,
            },
            _keys: keys,
            _activation: activation,
        }
    }

    /// The page is another one to the person from here on: a key that is held
    /// was pressed for the one before, and its repeats do nothing; nor does a
    /// press that continues a double click.
    pub fn becomes_another(&self) {
        self.pressed.set(false);
        self.clicked.set(false);
    }

    /// What was over the page is gone, or something is over it: a press that continues a double click on
    /// it is not for what was under it.
    pub fn uncovered(&self) {
        self.clicked.set(false);
    }

    /// Give the window's keys to the help or back, and end a double click that opened or
    /// closed it. To be called after each click on the help, whatever the core made of
    /// it: gpui-component's popover has taken the keys by then.
    pub fn follow_help(
        &self,
        was: Option<HelpTab>,
        is: Option<HelpTab>,
        window: &mut Window,
        cx: &mut Gpui,
    ) {
        let refused = is.is_none() && self.help_focus.is_focused(window);
        if was == is && !refused {
            return;
        }
        let focus = if is.is_some() {
            &self.help_focus
        } else {
            &self.focus
        };
        window.focus(focus, cx);
        if was.is_some() != is.is_some() {
            self.uncovered();
        }
    }

    /// Whether the left button's press, the `count`th of quick ones, is for the
    /// page as it is now.
    fn takes_press(&self, count: usize) -> bool {
        if count <= 1 {
            self.clicked.set(true);
        }
        self.clicked.get()
    }
}

/// The page's box `id`, over the core's text.
pub fn text_box<P: Page>(id: P::Box, cx: &mut Context<P>) -> Entity<TextBox> {
    let (read, tell) = (cx.weak_entity(), cx.weak_entity());
    let read = move |cx: &Gpui| read.upgrade()?.read(cx).content(id);
    let tell = move |out, window: &mut Window, cx: &mut Gpui| {
        // An error is that the page is gone.
        let _ = tell.update(cx, |this, cx| on_out(this, id, out, window, cx));
    };
    cx.new(|_| TextBox::new(Rc::new(read), Rc::new(tell)))
}

/// The element that a page draws in: it hears the keys and the presses.
pub fn root<P: Page>(page: &P, cx: &Context<P>) -> Stateful<gpui::Div> {
    let this = cx.weak_entity();
    let keys = move |event: &KeyDownEvent, window: &mut Window, cx: &mut Gpui| {
        on_key_down(&this, event, window, cx);
    };
    let this = cx.weak_entity();
    // The window's listener, since an element's hears nothing under the
    // cover. The first in the frame, so the first to hear.
    let presses = canvas(
        |_, _, _| {},
        move |_, (), window, _| {
            window.on_mouse_event(move |event: &MouseDownEvent, phase, window, cx| {
                if phase.capture() {
                    on_mouse_down(&this, event, window, cx);
                }
            });
        },
    )
    .absolute()
    .size_0();
    div()
        .id("screen")
        .relative()
        .size_full()
        .child(presses)
        .role(Role::Application)
        .capture_key_down(keys)
        .track_focus(&page.wires().focus)
}

fn on_out<P: Page>(this: &mut P, id: P::Box, out: Out, window: &mut Window, cx: &mut Context<P>) {
    let act = match out {
        Out::Press => BoxAct::Press,
        Out::Replace { range, text } => BoxAct::Text(TextAct::Replace { range, text }),
        Out::Select { anchor, head } => BoxAct::Text(TextAct::Select { anchor, head }),
        Out::Do(Do::Undo) => BoxAct::Text(TextAct::Undo),
        Out::Do(Do::Redo) => BoxAct::Text(TextAct::Redo),
        Out::Do(Do::SelectAll) => BoxAct::Text(TextAct::Select {
            anchor: 0,
            head: usize::MAX,
        }),
        Out::Do(Do::Copy) => return clip(this, Clip::Copy, window, cx),
        Out::Do(Do::Cut) => return clip(this, Clip::Cut, window, cx),
        Out::Do(Do::Paste) => return clip(this, Clip::Paste, window, cx),
    };
    this.on_box(id, act, window, cx);
}

/// Copy, cut or paste where the keys are.
fn clip<P: Page>(this: &mut P, clip: Clip, window: &mut Window, cx: &mut Context<P>) {
    match clip {
        Clip::Copy => {
            if let Some(copied) = this.copied(cx) {
                clipboard::write(copied, cx);
            }
        }
        Clip::Cut => {
            let in_box = this
                .box_with_keys()
                .and_then(|id| Some((id, this.line(id)?.selection())));
            // With nothing selected, nothing is copied.
            let Some(((id, range), copied)) = in_box.zip(this.copied(cx)) else {
                return;
            };
            // The cut would be refused, so nothing may be copied for it.
            if this.refuses_edits() {
                return;
            }
            clipboard::write(copied, cx);
            let text = String::new();
            let act = TextAct::Replace { range, text };
            this.on_box(id, BoxAct::Text(act), window, cx);
        }
        Clip::Paste => {
            if let Some(text) = clipboard::read(cx) {
                this.on_paste(text, window, cx);
            }
        }
    }
}

/// End what is half done in the boxes: before a key, a press and the close, and
/// when the window loses the keys. Not in an update of a box or of the page.
fn settle<P: Page>(this: &WeakEntity<P>, window: &mut Window, cx: &mut Gpui) {
    for &id in P::BOXES {
        let Ok(text_box) = this.read_with(cx, |this, _| this.text_box(id).clone()) else {
            return;
        };
        let outs = text_box.update(cx, |text_box, cx| text_box.settle(window, cx));
        for out in outs {
            let _ = this.update(cx, |this, cx| on_out(this, id, out, window, cx));
        }
    }
}

/// The loop: apply what the core has ready, for at most [`BUDGET`], ask for a
/// frame, and let the rest of the app run before going on. It borrows the page
/// for one poll at a time.
fn run<P: Page>(window: &Window, cx: &mut Context<P>) -> Task<()> {
    cx.spawn_in(window, async move |this, cx| {
        loop {
            let turn = poll_fn(|task| {
                let turn = this.update_in(cx, |this, window, cx| {
                    let from = Instant::now();
                    let mut applied = false;
                    while from.elapsed() < BUDGET {
                        match this.poll_own(task, window, cx) {
                            Poll::Ready(()) => applied = true,
                            Poll::Pending if applied => break,
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                    Poll::Ready(())
                });
                match turn {
                    Ok(turn) => turn.map(Ok),
                    Err(closed) => Poll::Ready(Err(closed)),
                }
            })
            .await;
            if turn.is_err() {
                return;
            }
            // Not `tokio`'s, which needs its own executor.
            let mut yielded = false;
            poll_fn(|task| {
                if std::mem::replace(&mut yielded, true) {
                    return Poll::Ready(());
                }
                task.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
        }
    })
}

/// A press anywhere, before anything under it hears of it.
fn on_mouse_down<P: Page>(
    this: &WeakEntity<P>,
    event: &MouseDownEvent,
    window: &mut Window,
    cx: &mut Gpui,
) {
    if event.button == MouseButton::Left {
        let count = event.click_count;
        let takes = this.read_with(cx, |this, _| this.wires().takes_press(count));
        // An error is that the page is gone.
        if takes.is_ok_and(|takes| !takes) {
            // Without its press, the release is no click.
            cx.stop_propagation();
            return;
        }
    }
    settle(this, window, cx);
    if event.button == MouseButton::Left {
        // An error is that the page is gone.
        let _ = this.update(cx, |this, cx| this.on_press(window, cx));
    }
}

/// Where a keystroke goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Closes the window or the app.
    Close(Closer),
    /// To the open menu of a box, or to a list of choices.
    Menu,
    /// Opens a list of choices, or picks what is highlighted in it. Once for a
    /// key that is held.
    Confirm,
    /// Types in the search of a list, and does so once for a key that is held.
    TypeOnce,
    Clip(Clip),
    /// Opens a Mac's window of emoji and symbols.
    Palette,
    /// Opens the menu of the box that has the keys.
    OpenMenu,
    /// No key at all, or none of the app's.
    Nothing,
    /// To the platform, which has a use for it.
    System,
    /// To nobody: an input method had it, and will say what comes of it.
    Composing,
    /// To the platform, which gives back what it types.
    Typing,
    Core(Key),
}

impl Route {
    /// Whether the platform and the bindings get the key.
    fn lets_through(self) -> bool {
        match self {
            Route::Close(Closer::System)
            | Route::Menu
            | Route::TypeOnce
            | Route::System
            | Route::Typing => true,
            Route::Close(Closer::App)
            | Route::Clip(_)
            | Route::Palette
            | Route::OpenMenu
            | Route::Nothing
            | Route::Composing
            | Route::Confirm
            | Route::Core(_) => false,
        }
    }
}

/// Where a keystroke goes: the one decider. The interceptor stops the key or
/// lets it through by this, and the listener does the rest.
fn route<P: Page>(
    page: &P,
    stroke: &Keystroke,
    held: Held,
    os: OperatingSystem,
    cx: &Gpui,
) -> Route {
    match route_of_press(page, stroke, os, cx) {
        route @ (Route::Close(_) | Route::Menu | Route::System) => route,
        // A list would open and pick at the rate of the repeats, and what opened
        // it would be typed in its search.
        Route::Confirm | Route::TypeOnce if held == Held::Yes => Route::Nothing,
        // The platform would type it, and its text says of no key that it is
        // held.
        _ if held == Held::Yes && (page.drops_repeats() || !page.wires().pressed.get()) => {
            Route::Nothing
        }
        route @ (Route::Clip(_)
        | Route::Palette
        | Route::OpenMenu
        | Route::Nothing
        | Route::Composing
        | Route::Typing
        | Route::Confirm
        | Route::TypeOnce
        | Route::Core(_)) => route,
    }
}

/// The first that fits is it.
fn route_of_press<P: Page>(page: &P, stroke: &Keystroke, os: OperatingSystem, cx: &Gpui) -> Route {
    if let Some(closer) = keys::closes(stroke, os) {
        return Route::Close(closer);
    }
    if let Some(route) = page.list_takes(keys::key(stroke, os).as_ref(), cx) {
        return route;
    }
    let has_keys = page.box_with_keys();
    let wants = has_keys.map(|id| page.text_box(id).read(cx).wants());
    if wants == Some(Wants::Every) {
        return Route::Menu;
    }
    if let Some(clip) = keys::clipboard(stroke, os) {
        return Route::Clip(clip);
    }
    if keys::opens_palette(stroke, os) {
        return Route::Palette;
    }
    if has_keys.is_some() && keys::opens_menu(stroke, os) {
        return Route::OpenMenu;
    }
    if keys::is_systems(stroke, os) {
        return Route::System;
    }
    let Some(key) = keys::key(stroke, os) else {
        return Route::Nothing;
    };
    // The core quits on it, as a terminal does. On a Mac it is no key.
    if key.is_ctrl_c() {
        return Route::Nothing;
    }
    match wants {
        Some(Wants::Composing) if key.code == KeyCode::Other => Route::Composing,
        Some(Wants::Composing | Wants::Typing) if page.types_in_box(&key) => Route::Typing,
        Some(Wants::Every | Wants::Composing | Wants::Typing | Wants::Nothing) | None => {
            Route::Core(key)
        }
    }
}

/// Whether a key that gpui calls held, or doesn't, is: under X11 it calls none so.
fn held_of(is_held: bool, compositor: &str) -> Held {
    match (is_held, compositor) {
        (true, _) => Held::Yes,
        (false, "X11") => Held::Unknown,
        (false, _) => Held::No,
    }
}

/// Do what the route of a key says. A key that is let through comes here too,
/// and nothing is done.
fn on_key_down<P: Page>(
    this: &WeakEntity<P>,
    event: &KeyDownEvent,
    window: &mut Window,
    cx: &mut Gpui,
) {
    let KeyDownEvent {
        keystroke: stroke,
        is_held,
        prefer_character_input: _,
    } = event;
    let held = held_of(*is_held, cx.compositor_name());
    let os = cx.platform_info().os;
    // An error is that the page is gone.
    let Ok(route) = this.read_with(cx, |this, cx| {
        if held != Held::Yes {
            this.wires().pressed.set(true);
        }
        route(this, stroke, held, os, cx)
    }) else {
        return;
    };
    match route {
        // The system then sends no message to close, either.
        Route::Close(Closer::App | Closer::System) if held == Held::Yes => {}
        Route::Close(Closer::App) => close(this, window, cx),
        Route::Close(Closer::System)
        | Route::Menu
        | Route::TypeOnce
        | Route::System
        | Route::Typing => return,
        // Not by its binding, which comes before gpui says that a key is held.
        Route::Confirm => window.dispatch_action(Box::new(Confirm { secondary: false }), cx),
        Route::Nothing | Route::Composing => {}
        Route::Clip(does) => {
            settle(this, window, cx);
            let _ = this.update(cx, |this, cx| clip(this, does, window, cx));
        }
        Route::Palette => {
            settle(this, window, cx);
            window.show_character_palette();
        }
        Route::OpenMenu => {
            settle(this, window, cx);
            let text_box = this.read_with(cx, |this, _| {
                Some(this.text_box(this.box_with_keys()?).clone())
            });
            if let Ok(Some(text_box)) = text_box {
                text_box.update(cx, |text_box, cx| text_box.open_menu(window, cx));
            }
        }
        Route::Core(key) => {
            settle(this, window, cx);
            let _ = this.update(cx, |this, cx| this.on_key(key, held, window, cx));
        }
    }
    cx.stop_propagation();
}

/// The person closes the window. Not in an update of the page or of a box, as
/// for [`settle`].
pub fn close<P: Page>(this: &WeakEntity<P>, window: &mut Window, cx: &mut Gpui) {
    from_outside(this, window, cx, P::on_close);
}

/// Do `act`, which the person asked for by something that is not in the page, as
/// a menu of the app's or the window's button, and which may ask a question. Not in
/// an update of the page or of a box, as for [`settle`].
pub fn from_outside<P: Page>(
    this: &WeakEntity<P>,
    window: &mut Window,
    cx: &mut Gpui,
    act: impl FnOnce(&mut P, &mut Window, &mut Context<P>),
) {
    // Or an input method would get the answer to what is asked.
    settle(this, window, cx);
    // An error is that the page is gone.
    let _ = this.update(cx, |this, cx| {
        // Closes an open menu, which would get the answer.
        window.focus(&this.wires().focus, cx);
        act(this, window, cx);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names are gpui's own for its clients.
    #[test]
    fn only_x11_does_not_tell_a_repeat_from_a_press() {
        for (is_held, compositor, held) in [
            (false, "X11", Held::Unknown),
            (false, "Wayland", Held::No),
            (false, "", Held::No),
            (true, "Wayland", Held::Yes),
        ] {
            assert_eq!(held_of(is_held, compositor), held, "{compositor}");
        }
    }
}
