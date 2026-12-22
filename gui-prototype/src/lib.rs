//! Throwaway gpui prototype: pattern box, results list, Download button,
//! status line. tasks/gui/001-gpui-prototype.md has the questions.

use std::ops::Range;
use std::rc::Rc;
use std::time::{Duration, Instant};

use gpui::{
    App, AppContext as _, Bounds, Context, Entity, FocusHandle, Focusable, FontWeight,
    InteractiveElement as _, IntoElement, KeyBinding, ParentElement as _, Render, ScrollStrategy,
    SharedString, StatefulInteractiveElement as _, Styled as _, Subscription, Task,
    UniformListScrollHandle, Window, WindowBounds, WindowOptions, actions, div, prelude::*, px,
    rgb, size, uniform_list,
};
use gpui_base::SelectableText;
use gpui_component::button::{Button, ButtonVariants as _};
use gpui_component::input::{self, Input, InputEvent, InputState};
use gpui_component::{Root, Theme, ThemeMode};
use s3glob::gui_facade::{Core, Event, Query, Row};

actions!(
    results,
    [Down, Up, PageDown, PageUp, First, Last, Pick, FromInput]
);

const MONO: &str = if cfg!(target_os = "macos") {
    "Menlo"
} else if cfg!(target_os = "windows") {
    "Consolas"
} else {
    "DejaVu Sans Mono"
};
const LIST: &str = "Results";
const DEBOUNCE: Duration = Duration::from_millis(200);

/// One drawn row: strings are made once, so a frame only clones handles.
pub struct Shown {
    pub key: SharedString,
    size: SharedString,
    date: SharedString,
    bytes: u64,
}

impl From<Row> for Shown {
    fn from(row: Row) -> Self {
        Self {
            size: row.size.map(human).unwrap_or_default().into(),
            bytes: row.size.unwrap_or(0),
            date: row.date.into(),
            key: row.key.into(),
        }
    }
}

fn human(bytes: u64) -> String {
    let mut n = bytes as f64;
    for unit in ["B", "kB", "MB", "GB"] {
        if n < 1000.0 {
            return format!("{n:.1}{unit}");
        }
        n /= 1000.0;
    }
    format!("{n:.1}TB")
}

pub fn generated(count: usize) -> Vec<Shown> {
    (0..count)
        .map(|i| {
            Row {
                key: format!(
                    "logs/2026-{:02}-{:02}/region-{}/host-{:03}/part-{i:06}.json.gz",
                    i / 28 % 12 + 1,
                    i % 28 + 1,
                    i % 7,
                    i % 400
                ),
                size: Some((i as u64).wrapping_mul(7919) % 90_000_000),
                date: format!("2026-11-{:02}T12:{:02}:00Z", i % 28 + 1, i % 60),
            }
            .into()
        })
        .collect()
}

pub struct Gui {
    pub input: Entity<InputState>,
    pub rows: Vec<Shown>,
    pub selected: Option<usize>,
    pub state: String,
    bytes: u64,
    core: Option<Rc<Core>>,
    results: FocusHandle,
    scroll: UniformListScrollHandle,
    query: Option<Task<()>>,
    _input_events: Subscription,
}

impl Gui {
    pub fn new(
        core: Option<Core>,
        rows: Vec<Shown>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let input = cx.new(|cx| InputState::new(window, cx).placeholder("type a glob"));
        let events = cx.subscribe_in(
            &input,
            window,
            |this, input, event, window, cx| match event {
                InputEvent::Change => this.start(input.read(cx).value(), DEBOUNCE, cx),
                InputEvent::PressEnter { .. } => {
                    this.start(input.read(cx).value(), Duration::ZERO, cx);
                    this.results.focus(window, cx);
                }
                InputEvent::Focus | InputEvent::Blur => cx.notify(),
            },
        );
        let bytes = rows.iter().map(|r| r.bytes).sum();
        Self {
            input,
            selected: None,
            state: "ready".to_owned(),
            bytes,
            rows,
            core: core.map(Rc::new),
            results: cx.focus_handle(),
            scroll: UniformListScrollHandle::new(),
            query: None,
            _input_events: events,
        }
    }

    /// Replacing `query` drops the previous task, and its handle with it,
    /// which cancels the query.
    pub fn start(&mut self, glob: SharedString, wait: Duration, cx: &mut Context<Self>) {
        let Some(core) = self.core.clone() else {
            return;
        };
        self.query = Some(cx.spawn(async move |this, cx| {
            if !wait.is_zero() {
                cx.background_executor().timer(wait).await;
            }
            // `query.next()` is polled by gpui's main-thread executor; the
            // listing runs on tokio's threads.
            let mut query = core.query(&glob);
            let started = this.update(cx, |this, cx| {
                this.rows.clear();
                this.bytes = 0;
                this.selected = None;
                this.state = "listing".to_owned();
                cx.notify();
            });
            if started.is_err() {
                return;
            }
            while let Some(event) = query.next().await {
                if this.update(cx, |this, cx| this.event(event, cx)).is_err() {
                    return;
                }
            }
            let end = Query::finish(query).await;
            let _ = this.update(cx, |this, cx| {
                this.state = end;
                cx.notify();
            });
        }));
    }

    fn event(&mut self, event: Event, cx: &mut Context<Self>) {
        match event {
            Event::Rows(rows) => {
                let rows = rows.into_iter().map(Shown::from);
                let from = self.rows.len();
                self.rows.extend(rows);
                self.bytes += self.rows[from..].iter().map(|r| r.bytes).sum::<u64>();
            }
            Event::Note(note) => self.state = note,
        }
        cx.notify();
    }

    fn step(&mut self, by: isize, cx: &mut Context<Self>) {
        let Some(last) = self.rows.len().checked_sub(1) else {
            return;
        };
        let to = match self.selected {
            None => 0,
            Some(at) => at.saturating_add_signed(by).min(last),
        };
        self.select(to, cx);
    }

    fn select(&mut self, to: usize, cx: &mut Context<Self>) {
        self.selected = Some(to);
        self.scroll.scroll_to_item(to, ScrollStrategy::Nearest);
        cx.notify();
    }

    /// Select `to` and scroll it to the top, for the frame-time test.
    pub fn jump(&mut self, to: usize, cx: &mut Context<Self>) {
        self.selected = Some(to);
        self.scroll.scroll_to_item(to, ScrollStrategy::Top);
        cx.notify();
    }

    fn draw_rows(&mut self, range: Range<usize>, cx: &mut Context<Self>) -> Vec<gpui::AnyElement> {
        range
            .map(|ix| {
                let row = &self.rows[ix];
                let chosen = self.selected == Some(ix);
                div()
                    .id(ix)
                    .w_full()
                    .h(px(22.))
                    .px_2()
                    .flex()
                    .gap_4()
                    .whitespace_nowrap()
                    .when(chosen, |d| d.bg(rgb(0x2f4a6d)))
                    .hover(|d| d.bg(rgb(0x26303c)))
                    .on_click(cx.listener(move |this, _, window, cx| {
                        this.results.focus(window, cx);
                        this.select(ix, cx);
                    }))
                    .child(
                        div()
                            .w(px(170.))
                            .text_color(rgb(0x8b949e))
                            .child(row.date.clone()),
                    )
                    .child(
                        div()
                            .w(px(70.))
                            .text_color(rgb(0x7ee787))
                            .child(row.size.clone()),
                    )
                    .child(div().flex_1().child(
                        SelectableText::new(("key", ix), row.key.clone()).document_order(ix as u64),
                    ))
                    .into_any_element()
            })
            .collect()
    }
}

impl Focusable for Gui {
    fn focus_handle(&self, cx: &App) -> FocusHandle {
        self.input.focus_handle(cx)
    }
}

impl Render for Gui {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let in_results = self.results.is_focused(window);
        let count = self.rows.len();
        let status = format!("{} · {count} matches · {}", self.state, human(self.bytes));
        let border = |on: bool| if on { rgb(0x58a6ff) } else { rgb(0x30363d) };
        div()
            .size_full()
            .flex()
            .flex_col()
            .gap_2()
            .p_2()
            .bg(rgb(0x0d1117))
            .text_color(rgb(0xc9d1d9))
            .text_sm()
            .font_family(MONO)
            .child(
                div()
                    .flex()
                    .gap_2()
                    .on_action(cx.listener(|this, _: &FromInput, window, cx| {
                        this.results.focus(window, cx);
                        this.select(0, cx);
                    }))
                    .child(div().flex_1().child(Input::new(&self.input)))
                    .child(
                        Button::new("download")
                            .primary()
                            .label("Download")
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.state = "Download pressed (prototype: no download)".to_owned();
                                cx.notify();
                            })),
                    ),
            )
            .child(
                div()
                    .id("results")
                    .debug_selector(|| "results".to_owned())
                    .key_context(LIST)
                    .track_focus(&self.results)
                    .on_action(cx.listener(|this, _: &Down, _, cx| this.step(1, cx)))
                    .on_action(cx.listener(|this, _: &Up, window, cx| {
                        if this.selected.unwrap_or(0) == 0 {
                            this.input.update(cx, |input, cx| input.focus(window, cx));
                        } else {
                            this.step(-1, cx);
                        }
                    }))
                    .on_action(cx.listener(|this, _: &PageDown, _, cx| this.step(20, cx)))
                    .on_action(cx.listener(|this, _: &PageUp, _, cx| this.step(-20, cx)))
                    .on_action(cx.listener(|this, _: &First, _, cx| this.select(0, cx)))
                    .on_action(cx.listener(|this, _: &Last, _, cx| {
                        this.select(this.rows.len().saturating_sub(1), cx)
                    }))
                    .on_action(cx.listener(|this, _: &Pick, window, cx| {
                        let Some(key) = this.selected.map(|ix| this.rows[ix].key.clone()) else {
                            return;
                        };
                        this.input.update(cx, |input, cx| {
                            input.set_value(key, window, cx);
                            input.focus(window, cx);
                        });
                    }))
                    .flex_1()
                    .min_h_0()
                    .border_1()
                    .border_color(border(in_results))
                    .child(
                        uniform_list(
                            "rows",
                            count,
                            cx.processor(|this, range: Range<usize>, _, cx| {
                                this.draw_rows(range, cx)
                            }),
                        )
                        .track_scroll(&self.scroll)
                        .size_full(),
                    ),
            )
            .child(
                div()
                    .border_1()
                    .border_color(border(false))
                    .px_2()
                    .font_weight(FontWeight::MEDIUM)
                    .child(status),
            )
    }
}

pub fn init(cx: &mut App) {
    gpui_component::init(cx);
    Theme::change(ThemeMode::Dark, None, cx);
    cx.bind_keys([
        KeyBinding::new("down", Down, Some(LIST)),
        KeyBinding::new("j", Down, Some(LIST)),
        KeyBinding::new("up", Up, Some(LIST)),
        KeyBinding::new("k", Up, Some(LIST)),
        KeyBinding::new("pagedown", PageDown, Some(LIST)),
        KeyBinding::new("pageup", PageUp, Some(LIST)),
        KeyBinding::new("home", First, Some(LIST)),
        KeyBinding::new("end", Last, Some(LIST)),
        KeyBinding::new("enter", Pick, Some(LIST)),
    ]);
    // The TUI's shell keys, over the component's own table. A later binding
    // wins, so this also takes ctrl-a from SelectAll outside macOS.
    cx.bind_keys([
        KeyBinding::new("ctrl-a", input::MoveHome, Some("Input")),
        KeyBinding::new("ctrl-e", input::MoveEnd, Some("Input")),
        KeyBinding::new("ctrl-b", input::MoveLeft, Some("Input")),
        KeyBinding::new("ctrl-f", input::MoveRight, Some("Input")),
        KeyBinding::new("alt-b", input::MoveToPreviousWord, Some("Input")),
        KeyBinding::new("alt-f", input::MoveToNextWord, Some("Input")),
        KeyBinding::new("ctrl-d", input::Delete, Some("Input")),
        KeyBinding::new("ctrl-h", input::Backspace, Some("Input")),
        KeyBinding::new("ctrl-w", input::DeleteToPreviousWordStart, Some("Input")),
        KeyBinding::new("alt-d", input::DeleteToNextWordEnd, Some("Input")),
        KeyBinding::new("ctrl-u", input::DeleteToBeginningOfLine, Some("Input")),
        KeyBinding::new("ctrl-k", input::DeleteToEndOfLine, Some("Input")),
        KeyBinding::new("down", FromInput, Some("Input")),
    ]);
}

pub fn open(core: Option<Core>, rows: Vec<Shown>, cx: &mut App) {
    let bounds = Bounds::centered(None, size(px(1000.), px(640.)), cx);
    let options = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        app_id: Some("s3glob-prototype".to_owned()),
        ..Default::default()
    };
    cx.open_window(options, |window, cx| root(core, rows, window, cx).1)
        .detach_and_log_err(cx);
}

/// The view, and the gpui-component `Root` a window must have around it.
pub fn root(
    core: Option<Core>,
    rows: Vec<Shown>,
    window: &mut Window,
    cx: &mut App,
) -> (Entity<Gui>, Entity<Root>) {
    let gui = cx.new(|cx| Gui::new(core, rows, window, cx));
    gui.focus_handle(cx).focus(window, cx);
    let root = cx.new(|cx| Root::new(gui.clone(), window, cx));
    (gui, root)
}

/// `draw` alone: render, layout, prepaint and paint into a scene, no GPU.
pub fn timed_draw(window: &mut Window, cx: &mut App) -> Duration {
    window.refresh();
    let start = Instant::now();
    window.draw(cx).clear(cx);
    start.elapsed()
}
