//! The GUI's text box, behind the interface that another could fill
//! (ARCHITECTURE.md § *The shared app core* § *The text box*).
//!
//! It holds no text but what an input method is composing. [`Content`] is what
//! it shows, read at each use, and [`Out`] is what a person did to it. All of
//! gpui's text input is in this module, which clippy holds.

use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;

use gpui::{
    AnyElement, App as Gpui, Bounds, Context, CursorStyle, DismissEvent, ElementInputHandler,
    Entity, EntityInputHandler, FocusHandle, Focusable as _, Hitbox, HitboxBehavior, Hsla,
    InteractiveElement as _, IntoElement, MouseButton, MouseDownEvent, MouseMoveEvent,
    MouseUpEvent, OperatingSystem, ParentElement as _, Pixels, Point, Render, ShapedLine,
    Styled as _, Subscription, Task, TextRun, UTF16Selection, UnderlineStyle, Window, anchored,
    canvas, deferred, div, fill, point, px, size,
};
use gpui_component::menu::{PopupMenu, PopupMenuItem};
use s3glob::app::line_edit::word_at;

use crate::fit::{Measure, boundaries, cursor_byte, drawn};

/// What a box shows. Positions count characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Content {
    pub text: String,
    /// The end of the selection that the cursor isn't at, or the cursor.
    pub anchor: usize,
    pub head: usize,
    pub has_keys: bool,
    /// Whether the platform may give it text, typed or composed.
    pub types: bool,
    pub can_undo: bool,
    pub can_redo: bool,
}

/// What a person did to a box, in positions of [`Content::text`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Out {
    /// It was pressed, so it wants the keys.
    Press,
    Replace {
        range: Range<usize>,
        text: String,
    },
    Select {
        anchor: usize,
        head: usize,
    },
    /// Chosen in its menu.
    Do(Do),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Do {
    Undo,
    Redo,
    Cut,
    Copy,
    Paste,
    SelectAll,
}

/// Which keys are to reach a box by the platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wants {
    /// All: its menu is open.
    Every,
    /// Those that type.
    Typing,
    /// Those too, and those that have no name but to an input method.
    Composing,
    /// None: the platform has not heard yet that a composition ended.
    Nothing,
}

/// `None` while the box isn't shown.
pub type Read = Rc<dyn Fn(&Gpui) -> Option<Content>>;
pub type Tell = Rc<dyn Fn(Out, &mut Window, &mut Gpui)>;

/// How a box looks inside its frame.
pub struct Style {
    pub measure: Measure,
    pub text: Hsla,
    pub caret: Hsla,
    /// Under what is selected, in the box that has the keys and in another.
    pub selected: Hsla,
    pub left_selected: Hsla,
    /// What an empty box says that it is for, and in which colour.
    pub empty: Option<(&'static str, Hsla)>,
    /// Of the frame, on the left and the right.
    pub padding: Pixels,
    /// The mouse reaches it over what covers the window.
    pub above: bool,
}

pub struct TextBox {
    read: Read,
    tell: Tell,
    composing: Option<Composing>,
    /// The app ended a composition, and the platform has not heard yet. It asks
    /// whether text is accepted at the end of a frame. Until then its text is
    /// that of the composition that has been settled already.
    ending: bool,
    /// How much of the line is out of sight on the left.
    scroll: Pixels,
    laid: Option<Laid>,
    drag: Option<Drag>,
    /// Where the platform was last told that the caret is.
    told: Option<Point<Pixels>>,
    menu: Option<Menu>,
}

struct Menu {
    popup: Entity<PopupMenu>,
    at: Point<Pixels>,
    /// What had the window's keys, and gets them back.
    back: FocusHandle,
    _closed: [Subscription; 2],
}

struct Composing {
    text: String,
    /// The caret in it, or the part being converted, in characters.
    at: Range<usize>,
}

/// The text with what is composed in the selection's place.
struct View {
    text: String,
    anchor: usize,
    head: usize,
    composed: Option<Range<usize>>,
}

/// The line as last drawn.
struct Laid {
    line: ShapedLine,
    text: String,
    bounds: Bounds<Pixels>,
    /// What has the window's keys while the box has them.
    focus: FocusHandle,
}

struct Drag {
    by: By,
    /// It ends when the text is another one.
    text: String,
    last: Pixels,
    /// Goes on while the mouse rests past an edge.
    ticking: Option<Task<()>>,
}

/// What a drag selects by.
#[derive(Clone)]
enum By {
    Characters {
        anchor: usize,
    },
    /// The word of the double press stays selected.
    Words {
        first: Range<usize>,
    },
}

const CARET: Pixels = px(2.);
/// Between two steps of a drag that rests past an edge.
const TICK: Duration = Duration::from_millis(50);

impl TextBox {
    pub fn new(read: Read, tell: Tell) -> Self {
        TextBox {
            read,
            tell,
            composing: None,
            ending: false,
            scroll: px(0.),
            laid: None,
            drag: None,
            told: None,
            menu: None,
        }
    }

    /// The box, filling its frame: `before`, then the text. `focus` is what has
    /// the window's keys while the box has them.
    pub fn element(
        this: &Entity<Self>,
        style: Style,
        before: Option<AnyElement>,
        focus: &FocusHandle,
    ) -> AnyElement {
        let pressed = {
            let this = this.clone();
            // An element of its own, since what is drawn later leaves its place
            // among what is read aloud, too. The whole frame takes the press,
            // and not the line alone.
            canvas(
                |bounds, window, _| window.insert_hitbox(bounds, HitboxBehavior::Normal),
                move |_, hitbox, window, _| Self::listen(&this, hitbox, window),
            )
            .absolute()
            .inset_0()
        };
        let pressed = if style.above {
            deferred(pressed).into_any_element()
        } else {
            pressed.into_any_element()
        };
        let (laying, painting) = (this.clone(), this.clone());
        let (padding, focus) = (style.padding, focus.clone());
        let back = focus.clone();
        let line = canvas(
            move |bounds, _, cx| laying.update(cx, |this, cx| this.lay(bounds, &style, back, cx)),
            move |bounds, painted, window, cx| {
                if let Some(painted) = painted {
                    painted.paint(&painting, bounds, &focus, window, cx);
                }
            },
        );
        div()
            .relative()
            .flex()
            .items_center()
            .size_full()
            .px(padding)
            .child(pressed)
            .children(before)
            .child(line.flex_1().min_w(px(40.)).h(px(18.)))
            // Its menu, if it is open.
            .child(this.clone())
            .into_any_element()
    }

    pub fn wants(&self) -> Wants {
        if self.menu.is_some() {
            return Wants::Every;
        }
        match (self.ending, &self.composing) {
            (true, _) => Wants::Nothing,
            (false, Some(_)) => Wants::Composing,
            (false, None) => Wants::Typing,
        }
    }

    /// End what is half done, and return what there is to tell of it: before a
    /// key or a press acts, and when the window loses the keys. It tells
    /// nothing itself, so it can be called where `tell` can't.
    pub fn settle(&mut self, window: &mut Window, cx: &mut Context<Self>) -> Vec<Out> {
        self.drag = None;
        // Without one, Ending would keep the input method off for as long as an
        // arrow is held.
        let Some(composing) = self.composing.take() else {
            return Vec::new();
        };
        self.ending = true;
        cx.notify();
        // Two, since the platform asks at the end of a frame: one whole frame
        // has to go by.
        let this = cx.weak_entity();
        window.on_next_frame(move |window, _| {
            window.on_next_frame(move |_, cx| {
                // An error is that the window is gone.
                let _ = this.update(cx, |this, cx| {
                    this.ending = false;
                    cx.notify();
                });
            });
        });
        self.composed(composing, cx).into_iter().collect()
    }

    /// Open the menu at the cursor, for the menu's key.
    pub fn open_menu(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((laid, view)) = self.laid.as_ref().zip(self.view(cx)) else {
            return;
        };
        let head = laid.line.x_for_index(cursor_byte(&laid.text, view.head));
        let at = point(
            laid.bounds.left() - self.scroll + head,
            laid.bounds.bottom(),
        );
        self.open_menu_at(at, window, cx);
    }

    fn open_menu_at(&mut self, at: Point<Pixels>, window: &mut Window, cx: &mut Context<Self>) {
        let (Some(content), Some(laid)) = ((self.read)(cx), &self.laid) else {
            return;
        };
        let back = laid.focus.clone();
        let selects = content.anchor != content.head;
        let item = |label: &'static str, does: Do, can: bool| {
            let tell = self.tell.clone();
            PopupMenuItem::new(label)
                .disabled(!can)
                .on_click(move |_, window, cx| tell(Out::Do(does), window, cx))
        };
        let undo = [
            item("Undo", Do::Undo, content.can_undo),
            item("Redo", Do::Redo, content.can_redo),
        ];
        let clipboard = [
            item("Cut", Do::Cut, selects),
            item("Copy", Do::Copy, selects),
            // Always on: to know better, the clipboard would have to be read
            // when nobody asked to paste, which macOS may tell the person of,
            // and which waits for the app that has it.
            item("Paste", Do::Paste, true),
        ];
        let all = item("Select all", Do::SelectAll, !content.text.is_empty());
        let popup = PopupMenu::build(window, cx, |menu, _, _| {
            let menu = undo.into_iter().fold(menu, PopupMenu::item).separator();
            let menu = clipboard.into_iter().fold(menu, PopupMenu::item);
            menu.separator().item(all)
        });
        let focus = popup.read(cx).focus_handle(cx);
        let closed = [
            cx.subscribe_in(&popup, window, |this, _, _: &DismissEvent, window, cx| {
                this.close_menu(window, cx);
            }),
            // The keys went to another control, or the window lost them.
            cx.on_blur(&focus, window, |this, window, cx| {
                this.close_menu(window, cx);
                // gpui says this at the end of a frame, and asks for no other
                // one: the closed menu would stay on the screen.
                cx.defer_in(window, |_, _, cx| cx.notify());
            }),
        ];
        window.focus(&focus, cx);
        self.menu = Some(Menu {
            popup,
            at,
            back,
            _closed: closed,
        });
        cx.notify();
    }

    fn close_menu(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(menu) = self.menu.take() {
            window.focus(&menu.back, cx);
            cx.notify();
        }
    }

    /// What there is to tell of a composition that is done.
    fn composed(&self, composing: Composing, cx: &Gpui) -> Option<Out> {
        let Content { anchor, head, .. } = (self.read)(cx)?;
        let (range, text) = (ordered(anchor, head), composing.text);
        Some(Out::Replace { range, text })
    }

    fn view(&self, cx: &Gpui) -> Option<View> {
        let Content {
            text, anchor, head, ..
        } = (self.read)(cx)?;
        let Some(composing) = &self.composing else {
            return Some(View {
                text,
                anchor,
                head,
                composed: None,
            });
        };
        let selected = ordered(anchor, head);
        let start = selected.start;
        let after = part(&text, selected.end..chars(&text));
        Some(View {
            text: part(&text, 0..start) + &composing.text + &after,
            anchor: start + composing.at.start,
            head: start + composing.at.end,
            composed: Some(start..start + chars(&composing.text)),
        })
    }

    /// The platform puts `text` in the place of `range` of the view: what of
    /// the held text that replaces with what, when all that is composed goes
    /// in with it, and where in that `text` starts.
    fn put(&self, range: Option<Range<usize>>, text: &str, cx: &Gpui) -> Option<Put> {
        let content = (self.read)(cx)?;
        let view = self.view(cx)?;
        let selected = ordered(content.anchor, content.head);
        let composed = view.composed.clone().unwrap_or(selected.clone());
        let range = match range {
            Some(range) => from_utf16(&view.text, &range),
            None => composed.clone(),
        };
        // Together with the composition, which the held text doesn't have.
        let whole = match view.composed {
            Some(_) => range.start.min(composed.start)..range.end.max(composed.end),
            None => range.clone(),
        };
        let before = part(&view.text, whole.start..range.start);
        let after = part(&view.text, range.end..whole.end);
        let held = |at: usize| {
            if at >= composed.end && view.composed.is_some() {
                at - composed.end + selected.end
            } else {
                at
            }
        };
        Some(Put {
            range: whole.start..held(whole.end),
            at: chars(&before),
            text: before + text + &after,
        })
    }

    /// The places that a cursor can stand at, each with how far right it is on
    /// the line. That is gpui's `x_for_index`, which would search the line from
    /// its start for each of them, at every move of a drag.
    fn places(laid: &Laid) -> impl Iterator<Item = (usize, Pixels)> + '_ {
        let glyphs = laid.line.runs.iter().flat_map(|run| &run.glyphs);
        let mut glyphs = glyphs.peekable();
        boundaries(&laid.text).map(move |(at, byte)| {
            while glyphs.next_if(|glyph| glyph.index < byte).is_some() {}
            let place = glyphs
                .peek()
                .map_or(laid.line.width, |glyph| glyph.position.x);
            (at, place)
        })
    }

    /// The place between two characters that is nearest to `x` of the window.
    fn gap_at(&self, x: Pixels) -> Option<usize> {
        let laid = self.laid.as_ref()?;
        let x = x - laid.bounds.left() + self.scroll;
        // Not gpui's `closest_index_for_x`: a press on the last character is
        // after it there, wherever on it the press is.
        let mut nearest = (0, px(f32::MAX));
        for (at, place) in Self::places(laid) {
            let away = (place - x).abs();
            if away < nearest.1 {
                nearest = (at, away);
            }
        }
        Some(nearest.0)
    }

    /// The character that `x` of the window is on: the first left of the text,
    /// and one past the last right of it.
    fn under(&self, x: Pixels) -> Option<usize> {
        let laid = self.laid.as_ref()?;
        let x = x - laid.bounds.left() + self.scroll;
        let passed = Self::places(laid).take_while(|(_, place)| *place <= x);
        Some(passed.last().map_or(0, |(at, _)| at))
    }

    /// Hear the mouse, `hitbox` being the whole frame.
    fn listen(this: &Entity<Self>, hitbox: Hitbox, window: &mut Window) {
        window.set_cursor_style(CursorStyle::IBeam, &hitbox);
        let to = this.clone();
        window.on_mouse_event(move |event: &MouseDownEvent, phase, window, cx| {
            if !(phase.bubble() && hitbox.is_hovered(window)) {
                return;
            }
            // gpui tells a Mac's Ctrl-click as it is.
            let is_mac = cx.platform_info().os == OperatingSystem::Mac;
            match event.button {
                MouseButton::Left if is_mac && event.modifiers.control => {
                    to.update(cx, |this, cx| this.press_for_menu(event, window, cx));
                }
                MouseButton::Left => to.update(cx, |this, cx| this.press(event, window, cx)),
                MouseButton::Right => {
                    to.update(cx, |this, cx| this.press_for_menu(event, window, cx));
                }
                MouseButton::Middle | MouseButton::Navigate(_) => {}
            }
        });
        let to = this.clone();
        window.on_mouse_event(move |event: &MouseMoveEvent, phase, window, cx| {
            if phase.capture() && to.read(cx).drag.is_some() {
                to.update(cx, |this, cx| {
                    if event.pressed_button == Some(MouseButton::Left) {
                        this.drag_to(event.position.x, window, cx);
                    } else {
                        // Its release never came.
                        this.drag = None;
                    }
                });
            }
        });
        let to = this.clone();
        window.on_mouse_event(move |event: &MouseUpEvent, phase, _, cx| {
            if phase.capture() && event.button == MouseButton::Left && to.read(cx).drag.is_some() {
                to.update(cx, |this, _| this.drag = None);
            }
        });
    }

    fn press(&mut self, event: &MouseDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        (self.tell)(Out::Press, window, cx);
        let x = event.position.x;
        let (Some(gap), Some(under), Some(content)) =
            (self.gap_at(x), self.under(x), (self.read)(cx))
        else {
            return;
        };
        let text = content.text;
        let (by, anchor, head) = match event.click_count {
            _ if event.modifiers.shift => {
                let anchor = content.anchor;
                (Some(By::Characters { anchor }), anchor, gap)
            }
            0 | 1 => (Some(By::Characters { anchor: gap }), gap, gap),
            2 => {
                let first = word_at(&text, under);
                let (anchor, head) = (first.start, first.end);
                (Some(By::Words { first }), anchor, head)
            }
            // All of it: there is no more to drag over.
            _ => (None, 0, chars(&text)),
        };
        self.drag = by.map(|by| Drag {
            by,
            text,
            last: x,
            ticking: None,
        });
        (self.tell)(Out::Select { anchor, head }, window, cx);
    }

    /// A press on what is selected keeps it, for the menu to act on.
    fn press_for_menu(
        &mut self,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        (self.tell)(Out::Press, window, cx);
        let x = event.position.x;
        if let (Some(gap), Some(under), Some(content)) =
            (self.gap_at(x), self.under(x), (self.read)(cx))
            && !ordered(content.anchor, content.head).contains(&under)
        {
            let (anchor, head) = (gap, gap);
            (self.tell)(Out::Select { anchor, head }, window, cx);
        }
        // Or gpui gives the keys to what is under the press.
        window.prevent_default();
        self.open_menu_at(event.position, window, cx);
    }

    fn drag_to(&mut self, x: Pixels, window: &mut Window, cx: &mut Context<Self>) {
        let (Some(gap), Some(under), Some(content)) =
            (self.gap_at(x), self.under(x), (self.read)(cx))
        else {
            self.drag = None;
            return;
        };
        let bounds = self.laid.as_ref().map(|laid| laid.bounds);
        let past = bounds.is_some_and(|at| x < at.left() || x > at.right());
        let Some(drag) = &mut self.drag else {
            return;
        };
        // The text is another one, and the drag's places aren't its. That the box
        // has the keys is asked for safety only: `settle` ends a drag before they
        // go, and an app that is ending takes no `Out`.
        if !content.has_keys || content.text != drag.text {
            self.drag = None;
            return;
        }
        drag.last = x;
        if !past {
            drag.ticking = None;
        } else if drag.ticking.is_none() {
            drag.ticking = Some(Self::tick(window, cx));
        }
        let (anchor, head) = match drag.by.clone() {
            By::Characters { anchor } => (anchor, gap),
            By::Words { first } => {
                let over = word_at(&content.text, under);
                if over.start < first.start {
                    (first.end, over.start)
                } else {
                    (first.start, over.end)
                }
            }
        };
        if (anchor, head) != (content.anchor, content.head) {
            (self.tell)(Out::Select { anchor, head }, window, cx);
        }
    }

    fn tick(window: &Window, cx: &mut Context<Self>) -> Task<()> {
        cx.spawn_in(window, async move |this, cx| {
            loop {
                cx.background_executor().timer(TICK).await;
                let went = this.update_in(cx, |this, window, cx| {
                    if let Some(last) = this.drag.as_ref().map(|drag| drag.last) {
                        this.drag_to(last, window, cx);
                    }
                });
                // The window is gone.
                if went.is_err() {
                    return;
                }
            }
        })
    }

    /// Shape the line and scroll it as little as shows the caret.
    fn lay(
        &mut self,
        bounds: Bounds<Pixels>,
        style: &Style,
        focus: FocusHandle,
        cx: &Gpui,
    ) -> Option<Painted> {
        let has_keys = (self.read)(cx)?.has_keys;
        if !has_keys {
            // It goes with the keys. `settle` came first wherever there was
            // something to keep; when a signal ends the app there isn't.
            self.composing = None;
            self.told = None;
        }
        let view = self.view(cx)?;
        let byte = |at: usize| cursor_byte(&view.text, at);
        let shown = drawn(&view.text);
        let composed = view.composed.clone().unwrap_or(0..0);
        let (from, to) = (byte(composed.start), byte(composed.end));
        let runs: Vec<TextRun> = [(from, false), (to - from, true), (shown.len() - to, false)]
            .into_iter()
            .filter(|(len, _)| *len > 0)
            .map(|(len, underlined)| TextRun {
                len,
                font: style.measure.font.clone(),
                color: style.text,
                background_color: None,
                underline: underlined.then_some(UnderlineStyle {
                    color: Some(style.text),
                    thickness: px(1.),
                    wavy: false,
                }),
                strikethrough: None,
            })
            .collect();
        let measure = &style.measure;
        let line = measure
            .text_system
            .shape_line(shown, measure.size, &runs, None);
        let caret = line.x_for_index(byte(view.head));
        let room = (bounds.size.width - CARET).max(px(0.));
        let most = (line.width - room).max(px(0.));
        self.scroll = self.scroll.min(caret).max(caret - room).min(most);
        let words = style.empty.filter(|_| view.text.is_empty());
        let words = words.map(|(words, color)| measure.shape(drawn(words), color));
        let selected = ordered(view.anchor, view.head);
        let selected = line.x_for_index(byte(selected.start))..line.x_for_index(byte(selected.end));
        self.laid = Some(Laid {
            line: line.clone(),
            text: view.text,
            bounds,
            focus,
        });
        Some(Painted {
            line: words.unwrap_or(line),
            scroll: self.scroll,
            selected,
            ground: if has_keys {
                style.selected
            } else {
                style.left_selected
            },
            caret: has_keys.then_some((caret, style.caret)),
        })
    }

    /// Whether the platform's text is the box's now.
    fn hears(&self, cx: &Gpui) -> bool {
        !self.ending && (self.read)(cx).is_some_and(|content| content.types)
    }
}

/// The menu alone, over all else: the box itself is [`TextBox::element`].
impl Render for TextBox {
    fn render(&mut self, window: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let area = window.viewport_size();
        div().absolute().children(self.menu.as_ref().map(|menu| {
            let placed = anchored()
                .position(menu.at)
                .snap_to_window_with_margin(px(8.))
                .child(menu.popup.clone());
            // A press beside the menu closes it and reaches nothing under it. The
            // screen hears of it first, as of any press, and withdraws a question.
            let beside = div().w(area.width).h(area.height).occlude().child(placed);
            let all = anchored().position(point(px(0.), px(0.))).child(beside);
            deferred(all).with_priority(1)
        }))
    }
}

/// What a platform's text does to the held one.
struct Put {
    range: Range<usize>,
    text: String,
    /// Where in `text` the platform's own starts.
    at: usize,
}

/// What is painted of a line, in places on it.
struct Painted {
    line: ShapedLine,
    scroll: Pixels,
    selected: Range<Pixels>,
    ground: Hsla,
    /// `None` in a box that hasn't the keys.
    caret: Option<(Pixels, Hsla)>,
}

impl Painted {
    fn paint(
        self,
        this: &Entity<TextBox>,
        bounds: Bounds<Pixels>,
        focus: &FocusHandle,
        window: &mut Window,
        cx: &mut Gpui,
    ) {
        let start = point(bounds.left() - self.scroll, bounds.top());
        let height = bounds.size.height;
        if let Some((caret, _)) = self.caret {
            #[expect(
                clippy::disallowed_methods,
                clippy::disallowed_types,
                reason = "it is the one box, and the one with the keys"
            )]
            window.handle_input(focus, ElementInputHandler::new(bounds, this.clone()), cx);
            // gpui says it only when a box gets the keys, and the candidates'
            // window would stay there.
            let at = point(start.x + caret, start.y);
            if this.read(cx).told != Some(at) {
                this.update(cx, |this, _| this.told = Some(at));
                window.invalidate_character_coordinates();
            }
        }
        let mask = Some(gpui::ContentMask { bounds });
        window.with_content_mask(mask, |window| {
            let Range { start: from, end } = self.selected;
            if from != end {
                let at = point(start.x + from.min(end), start.y);
                let ground = Bounds::new(at, size((end - from).abs(), height));
                window.paint_quad(fill(ground, self.ground));
            }
            // An error is a glyph no font could draw; the others are.
            let _ = self
                .line
                .paint(start, height, gpui::TextAlign::Left, None, window, cx);
            if let Some((caret, color)) = self.caret {
                let at = point(start.x + caret, start.y);
                window.paint_quad(fill(Bounds::new(at, size(CARET, height)), color));
            }
        });
    }
}

fn ordered(a: usize, b: usize) -> Range<usize> {
    a.min(b)..a.max(b)
}

fn chars(text: &str) -> usize {
    text.chars().count()
}

/// The characters of `text` in `range`.
fn part(text: &str, range: Range<usize>) -> String {
    text.chars().skip(range.start).take(range.len()).collect()
}

/// A range of characters, in the UTF-16 units that platforms count.
fn to_utf16(text: &str, range: &Range<usize>) -> Range<usize> {
    let units = |at: usize| text.chars().take(at).map(char::len_utf16).sum();
    units(range.start)..units(range.end)
}

/// A platform's range, in characters: one that a unit is inside of is before
/// it, and what is past the end is at it.
fn from_utf16(text: &str, range: &Range<usize>) -> Range<usize> {
    let characters = |to: usize| {
        let mut units = 0;
        let whole = text.chars().take_while(|c| {
            units += c.len_utf16();
            units <= to
        });
        whole.count()
    };
    let start = characters(range.start);
    start..characters(range.end).max(start)
}

#[expect(
    clippy::disallowed_types,
    reason = "this is the module that gpui's text input is for"
)]
impl EntityInputHandler for TextBox {
    fn accepts_text_input(&self, _: &mut Window, cx: &mut Context<Self>) -> bool {
        self.hears(cx)
    }

    fn text_for_range(
        &mut self,
        range: Range<usize>,
        adjusted: &mut Option<Range<usize>>,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<String> {
        let text = self.view(cx)?.text;
        let range = from_utf16(&text, &range);
        *adjusted = Some(to_utf16(&text, &range));
        Some(part(&text, range))
    }

    fn selected_text_range(
        &mut self,
        _: bool,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<UTF16Selection> {
        let View {
            text, anchor, head, ..
        } = self.view(cx)?;
        Some(UTF16Selection {
            range: to_utf16(&text, &ordered(anchor, head)),
            reversed: head < anchor,
        })
    }

    fn marked_text_range(&self, _: &mut Window, cx: &mut Context<Self>) -> Option<Range<usize>> {
        let view = self.view(cx)?;
        Some(to_utf16(&view.text, &view.composed?))
    }

    /// The platform ends the composition, keeping it, as gpui has it do at a
    /// press on macOS and Linux.
    fn unmark_text(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let composing = self.composing.take();
        if let Some(out) = composing.and_then(|composing| self.composed(composing, cx)) {
            (self.tell)(out, window, cx);
        }
    }

    fn replace_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let unasked = range.is_none() || self.composing.is_some();
        let (Some(content), Some(put)) = ((self.read)(cx), self.put(range, text, cx)) else {
            return;
        };
        if !self.hears(cx) {
            return;
        }
        self.composing = None;
        self.drag = None;
        cx.notify();
        let Put { range, text, at: _ } = put;
        // Windows and Wayland give an empty text with nothing composed, which
        // must not delete the selection. With something, it is cancelled.
        let selected = ordered(content.anchor, content.head);
        if !(unasked && text.is_empty() && range == selected) {
            (self.tell)(Out::Replace { range, text }, window, cx);
        }
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        at: Option<Range<usize>>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.hears(cx) || (text.is_empty() && self.composing.is_none()) {
            return;
        }
        let (Some(content), Some(put)) = ((self.read)(cx), self.put(range, text, cx)) else {
            return;
        };
        self.drag = None;
        // What is composed is in the selection's place, so that is what the
        // platform names.
        let Range { start, end } = put.range;
        if (start..end) != ordered(content.anchor, content.head) {
            let (anchor, head) = (start, end);
            (self.tell)(Out::Select { anchor, head }, window, cx);
        }
        let end = chars(text);
        let at = at.map_or(end..end, |at| from_utf16(text, &at));
        self.composing = (!put.text.is_empty()).then(|| Composing {
            text: put.text,
            at: put.at + at.start..put.at + at.end,
        });
        cx.notify();
    }

    fn bounds_for_range(
        &mut self,
        range: Range<usize>,
        bounds: Bounds<Pixels>,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<Bounds<Pixels>> {
        let text = self.view(cx)?.text;
        // Not drawn yet: the platform is told of the caret once it is.
        let laid = self.laid.as_ref().filter(|laid| laid.text == text)?;
        let range = from_utf16(&text, &range);
        let x = |at: usize| {
            let place = laid.line.x_for_index(cursor_byte(&text, at)) - self.scroll;
            bounds.left() + place.clamp(px(0.), bounds.size.width)
        };
        Some(Bounds::from_corners(
            point(x(range.start), bounds.top()),
            point(x(range.end), bounds.bottom()),
        ))
    }

    fn character_index_for_point(
        &mut self,
        point: Point<Pixels>,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<usize> {
        let gap = self.gap_at(point.x)?;
        Some(to_utf16(&self.view(cx)?.text, &(gap..gap)).start)
    }
}

/// The one door for a test to what a platform's input method does: gpui lets no
/// test reach the window's handler. Another box brings its own.
#[cfg(test)]
pub mod testing {
    use super::*;

    /// What an input method knows of a box.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Told {
        pub text: String,
        /// In UTF-16 units, as the platform has it.
        pub composed: Option<Range<usize>>,
        pub selected: Range<usize>,
    }

    /// Where a box's caret was last drawn.
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub struct Caret {
        pub x: Pixels,
        /// Of the line that it is drawn on.
        pub line: Bounds<Pixels>,
        pub scrolled: Pixels,
    }

    impl TextBox {
        pub fn compose(
            &mut self,
            range: Option<Range<usize>>,
            text: &str,
            at: Option<Range<usize>>,
            window: &mut Window,
            cx: &mut Context<Self>,
        ) {
            self.replace_and_mark_text_in_range(range, text, at, window, cx);
        }

        /// `""` with no range cancels.
        pub fn commit(
            &mut self,
            range: Option<Range<usize>>,
            text: &str,
            window: &mut Window,
            cx: &mut Context<Self>,
        ) {
            self.replace_text_in_range(range, text, window, cx);
        }

        pub fn unmark(&mut self, window: &mut Window, cx: &mut Context<Self>) {
            self.unmark_text(window, cx);
        }

        pub fn accepts(&self, window: &mut Window, cx: &mut Context<Self>) -> bool {
            self.accepts_text_input(window, cx)
        }

        pub fn told(&mut self, window: &mut Window, cx: &mut Context<Self>) -> Option<Told> {
            let whole = 0..usize::MAX;
            Some(Told {
                text: self.text_for_range(whole, &mut None, window, cx)?,
                composed: self.marked_text_range(window, cx),
                selected: self.selected_text_range(false, window, cx)?.range,
            })
        }

        /// Where the platform is told that the character numbered `at` is.
        pub fn told_place(
            &mut self,
            at: usize,
            window: &mut Window,
            cx: &mut Context<Self>,
        ) -> Option<Pixels> {
            let text = self.view(cx)?.text;
            let bounds = self.laid.as_ref()?.bounds;
            let range = to_utf16(&text, &(at..at));
            let place = self.bounds_for_range(range, bounds, window, cx)?;
            Some(place.left())
        }

        pub fn caret(&self, cx: &Gpui) -> Option<Caret> {
            Some(Caret {
                x: self.x_of(self.view(cx)?.head)?,
                line: self.laid.as_ref()?.bounds,
                scrolled: self.scroll,
            })
        }

        /// The text that was last drawn, with a mark for each character that
        /// is not seen.
        pub fn drawn_text(&self) -> Option<String> {
            Some(self.laid.as_ref()?.line.text.to_string())
        }

        /// The left edge of the character numbered `at`, in the window.
        pub fn x_of(&self, at: usize) -> Option<Pixels> {
            let laid = self.laid.as_ref()?;
            let place = laid.line.x_for_index(cursor_byte(&laid.text, at));
            Some(laid.bounds.left() - self.scroll + place)
        }
    }
}
