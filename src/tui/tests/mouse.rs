//! The mouse: ARCHITECTURE.md § TUI § The mouse, one test per row of its
//! table, with an exhaustiveness guard over (event, place, state). Events go
//! through the event channel; what is highlighted is read from the drawn
//! buffer.

use ratatui::crossterm::event::MouseButton;
use ratatui::layout::Position;
use ratatui::style::Modifier;
use tui_panel_select::ClipboardMode;

use super::*;
use crate::tui::render;
use crate::tui::select::{Notice, Run, Selection, runs};
use assert_fs::TempDir;
use s3glob::app::driver::{DOUBLE_CLICK, Question, QuitBy, Target};
use s3glob::app::look::fake::{Then, cut_tar};
use s3glob::app::look::{Look, offers};
use s3glob::app::scroll::Wheel;

pub(super) const LEFT_DOWN: MouseEventKind = MouseEventKind::Down(MouseButton::Left);
pub(super) const LEFT_DRAG: MouseEventKind = MouseEventKind::Drag(MouseButton::Left);
pub(super) const LEFT_UP: MouseEventKind = MouseEventKind::Up(MouseButton::Left);

/// The first column of a key in the results: after the border, the mark, the
/// date and the size.
const KEY_LEFT: u16 = 32;

/// A cell of Back, in the status block's top border.
const BACK_AT: (u16, u16) = (WIDTH - 5, HEIGHT - 4);

impl<S: PageSource> Harness<S> {
    pub(super) async fn mouse(&mut self, kind: MouseEventKind, (column, row): (u16, u16)) -> Flow {
        self.send(Event::Mouse(MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        }));
        let step = self.step().await;
        assert_eq!(step.input, "mouse");
        step.flow
    }

    pub(super) async fn click(&mut self, at: (u16, u16)) {
        assert_eq!(self.mouse(LEFT_DOWN, at).await, Flow::Continue);
        assert_eq!(self.mouse(LEFT_UP, at).await, Flow::Continue);
    }

    /// Press, drag and release, returning the text copied.
    pub(super) async fn drag(&mut self, from: (u16, u16), to: (u16, u16)) -> String {
        assert_eq!(self.mouse(LEFT_DOWN, from).await, Flow::Continue);
        assert_eq!(self.mouse(LEFT_DRAG, to).await, Flow::Continue);
        copied(self.mouse(LEFT_UP, to).await)
    }

    pub(super) async fn resize(&mut self, width: u16, height: u16) {
        self.send(Event::Resize(width, height));
        assert_eq!(self.step().await.input, "terminal");
    }

    /// The app drawn on a terminal of the size the driver was told.
    pub(super) fn drawn(&self) -> Buffer {
        let size = self.screen.size();
        let mut terminal = Terminal::new(TestBackend::new(size.width, size.height)).unwrap();
        let now = self.fixture.clock.now();
        terminal.draw(|frame| self.screen.draw(frame, now)).unwrap();
        terminal.backend().buffer().clone()
    }

    pub(super) fn held(&self) -> &'static str {
        self.screen
            .selection()
            .map_or("None", Selection::state_name)
    }

    /// The highlighted cells of `pane`, joined per line, as (line, text).
    fn highlighted(&self, pane: Pane) -> Vec<(u16, String)> {
        let view = self.app().view();
        let buf = self.drawn();
        let areas = render::layout(buf.area, LimitShown::No);
        let inner = render::inside(areas.pane(pane));
        let (focus, scroll, lead) = match pane {
            Pane::Results => (Focus::Results, view.results_scroll(), 31),
            Pane::History => (Focus::History, view.history_scroll(), 0),
        };
        let mut lines = Vec::new();
        for line in 0..u16::try_from(render::pane_height(pane, areas.pane(pane))).unwrap() {
            let y = inner.y + line * render::rows_each(pane);
            let selected = self.app().focus() == focus
                && scroll.offset() + usize::from(line) == scroll.selected();
            // A selected line is reversed up to the end of its text.
            let cells: Vec<_> = (inner.x + lead..inner.right())
                .map(|x| &buf[(x, y)])
                .collect();
            let end = cells
                .iter()
                .rposition(|c| c.symbol() != " " || c.modifier.contains(Modifier::REVERSED))
                .map_or(0, |last| last + 1);
            let text: String = cells[..end]
                .iter()
                .filter(|c| c.modifier.contains(Modifier::REVERSED) != selected)
                .map(|c| c.symbol())
                .collect();
            if !text.is_empty() {
                lines.push((line, text));
            }
        }
        lines
    }

    /// What is highlighted is the selection's text: a `…` for the rest of
    /// the line it ends.
    fn assert_highlight_is_the_text(&self, case: &str) {
        let selection = self.screen.selection();
        let drawn: Vec<(u16, String)> = [Pane::Results, Pane::History]
            .into_iter()
            .flat_map(|pane| self.highlighted(pane))
            .collect();
        let text = selection.and_then(Selection::text).unwrap_or_default();
        let text: Vec<&str> = text.lines().collect();
        assert_eq!(drawn.len(), text.len(), "{case}: {drawn:?} {text:?}");
        for ((_, drawn), text) in drawn.iter().zip(text) {
            match drawn.strip_suffix('…') {
                Some(start) => assert!(
                    text.starts_with(start) && text.len() > start.len(),
                    "{case}: {drawn:?} {text:?}"
                ),
                None => assert_eq!(drawn, text, "{case}"),
            }
        }
    }

    /// Both panes' selected items, and where their windows start.
    fn scrolls(&self) -> (Option<Scroll>, Scroll) {
        let view = self.app().view();
        (
            view.rows().map(|_| view.results_scroll()),
            view.history_scroll(),
        )
    }

    /// Bring the selection to `held` through real events, on the first two
    /// characters of the results' first key.
    async fn hold(&mut self, held: Held) {
        let at = |x| (KEY_LEFT + x, RESULTS_TOP);
        let events: &[(MouseEventKind, (u16, u16))] = match held {
            Held::Nothing => &[],
            Held::Pressed => &[(LEFT_DOWN, at(0))],
            Held::Dragging => &[(LEFT_DOWN, at(0)), (LEFT_DRAG, at(1))],
            Held::Copied => &[(LEFT_DOWN, at(0)), (LEFT_UP, at(1))],
        };
        for (kind, at) in events {
            self.mouse(*kind, *at).await;
        }
        assert_eq!(self.held(), held.name());
    }
}

fn copied(flow: Flow) -> String {
    match flow {
        Flow::Copy {
            text,
            mode: ClipboardMode::Auto,
        } => text,
        other => panic!("no copy: {other:?}"),
    }
}

/// The states of the table, `None` as `Nothing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held {
    Nothing,
    Pressed,
    Dragging,
    Copied,
}

const HELD: [Held; 4] = [Held::Nothing, Held::Pressed, Held::Dragging, Held::Copied];

impl Held {
    fn name(self) -> &'static str {
        match self {
            Held::Nothing => "None",
            Held::Pressed => "Pressed",
            Held::Dragging => "Dragging",
            Held::Copied => "Copied",
        }
    }
}

/// `keys` listed by `glob` and settled.
async fn listing(keys: &[&str], glob: &str) -> Harness<FakeKeyspace> {
    let (mut h, _fake) = Harness::fake(keys, 100);
    h.list(glob).await;
    h.step_until(Harness::settled).await;
    h
}

/// The forty rows of `k/??`, `k/0?` in the history below it, and the limit
/// control shown: every control is there.
async fn everything() -> (Harness<FakeKeyspace>, FakeKeyspace) {
    let keys = forty_keys();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (mut h, fake) = Harness::fake(&keys, 100);
    h.list("k/0?").await;
    h.clear_line().await;
    h.type_text("k/??").await;
    h.press(KeyCode::Enter).await;
    let hit = PrefixLimit::at(small(2), "*", 5);
    h.screen
        .apply(Input::Driver(driver::Input::Query(
            QueryEvent::LimitReached(hit),
        )))
        .unwrap();
    h.run_to_end().await;
    h.step_until(Harness::settled).await;
    assert_eq!(h.row_keys().len(), 40);
    assert_eq!(h.history().len(), 2);
    assert!(h.app().limit_box().is_some());
    (h, fake)
}

/// M1, M2 and M8.
#[tokio::test(start_paused = true)]
async fn a_click_selects_the_row_and_focuses_its_pane() {
    let (mut h, fake) = everything().await;
    let requests = fake.requests().len();
    let results = [(KEY_LEFT + 1, 3), (3, 7), (KEY_LEFT + 30, 25)];
    // The second entry, on its glob and on its state.
    let history = [(HISTORY_LEFT, 2), (HISTORY_LEFT + 5, 3)];
    let clicks = results
        .map(|(x, line)| (Pane::Results, (x, RESULTS_TOP + line), usize::from(line)))
        .into_iter()
        .chain(history.map(|(x, y)| (Pane::History, (x, RESULTS_TOP + y), 1)));
    for (pane, at, item) in clicks {
        for focus in Focus::ALL {
            let case = format!("{pane:?} {at:?} from {focus:?}");
            // An old text selection, and the first item of each pane
            // selected.
            h.focus_on(Focus::Results).await;
            h.press(KeyCode::Home).await;
            h.focus_on(Focus::History).await;
            h.press(KeyCode::Home).await;
            h.focus_on(focus).await;
            h.drag((KEY_LEFT, RESULTS_TOP), (KEY_LEFT + 1, RESULTS_TOP))
                .await;
            let before = h.scrolls();

            assert_eq!(h.mouse(LEFT_DOWN, at).await, Flow::Continue);
            assert_eq!(h.held(), "Pressed", "{case}");
            h.assert_highlight_is_the_text(&case);
            assert_eq!((h.app().focus(), h.scrolls()), (focus, before), "{case}");

            assert_eq!(h.mouse(LEFT_UP, at).await, Flow::Continue);
            assert_eq!(h.held(), "None", "{case}");
            let position = |scroll: Scroll| (scroll.offset(), scroll.selected());
            let positions = |(results, history): (Option<Scroll>, Scroll)| {
                (results.map(position), position(history))
            };
            let mut want = positions(before);
            let to = match pane {
                Pane::Results => {
                    want.0.as_mut().unwrap().1 = item;
                    Focus::Results
                }
                Pane::History => {
                    want.1.1 = item;
                    Focus::History
                }
            };
            assert_eq!(
                (h.app().focus(), positions(h.scrolls())),
                (to, want),
                "{case}"
            );
            assert_eq!(h.app().pattern().value(), "k/??", "nothing is recalled");
            assert!(!h.app().view().typing(), "{case}");
        }
    }
    assert_eq!(fake.requests().len(), requests, "no query was issued");

    // The clicked entry stays selected under a newer one.
    h.click((HISTORY_LEFT, RESULTS_TOP + 2)).await;
    h.click((20, 1)).await;
    h.clear_line().await;
    h.list("k/1?").await;
    h.step_until(Harness::settled).await;
    assert_eq!(h.history().len(), 3);
    assert_eq!(h.selected_glob().as_deref(), Some("k/0?"));

    // Too narrow to show a key, a row can still be clicked.
    h.resize(72, HEIGHT).await;
    let shown = row(&h.drawn(), RESULTS_TOP);
    assert!(!shown.chars().take(32).any(|c| c == 'k'), "{shown}");
    h.click((5, RESULTS_TOP + 2)).await;
    assert_eq!(h.app().focus(), Focus::Results);
    assert_eq!(h.scrolls().0.unwrap().selected(), 2);

    // A drag that came back is still a drag.
    h.resize(WIDTH, HEIGHT).await;
    let at = (KEY_LEFT, RESULTS_TOP);
    h.mouse(LEFT_DOWN, at).await;
    h.mouse(LEFT_DRAG, (KEY_LEFT + 3, RESULTS_TOP)).await;
    h.mouse(LEFT_DRAG, at).await;
    assert_eq!(copied(h.mouse(LEFT_UP, at).await), "k");
    assert_eq!(h.scrolls().0.unwrap().selected(), 2);
}

/// M8 and M12: a click lands only on the row that was pressed.
#[tokio::test(start_paused = true)]
async fn a_click_is_lost_when_its_row_moves() {
    let at = (KEY_LEFT, RESULTS_TOP + 5);
    // The count line's first appearance moves the window down one; under a
    // window with the line already there, rows arrive out of sight.
    for (pages, lands) in [(2, false), (0, true)] {
        let (mut h, release) = forty_arrived_then_paged(pages).await;
        h.click((20, 1)).await;
        assert_eq!(h.app().focus(), Focus::Pattern);
        h.mouse(LEFT_DOWN, at).await;
        let offset = h.scrolls().0.unwrap().offset();
        release.cancel();
        h.run_to_end().await;
        let now = h.scrolls().0.unwrap();
        assert_eq!(now.offset(), offset + usize::from(!lands), "{pages}");
        h.mouse(LEFT_UP, at).await;
        let after = h.scrolls().0.unwrap();
        if lands {
            assert_eq!((after.selected(), h.app().focus()), (5, Focus::Results));
        } else {
            assert_eq!((after, h.app().focus()), (now, Focus::Pattern));
        }
    }

    // A new query's rows arrive: the same key in the same place keeps the
    // click, another key loses it.
    let mut h = listing(&KEYS, "foo/?").await;
    let first = (KEY_LEFT, RESULTS_TOP);
    for (typed, key, held, focus) in [
        ("*", "foo/a", "Pressed", Focus::Results),
        ("b", "foo/b", "None", Focus::Pattern),
    ] {
        h.click((20, 1)).await;
        h.backspaces(1).await;
        h.type_text(typed).await;
        h.mouse(LEFT_DOWN, first).await;
        h.run_to_end().await;
        assert_eq!(h.row_keys()[0], key);
        assert_eq!(h.held(), held, "{key}");
        h.mouse(LEFT_UP, first).await;
        assert_eq!(h.app().focus(), focus, "{key}");
    }

    // The wheel, in the middle of the list and at its end.
    let (mut h, _fake) = everything().await;
    h.mouse(LEFT_DOWN, at).await;
    h.mouse(MouseEventKind::ScrollDown, at).await;
    let scrolled = h.scrolls();
    h.mouse(LEFT_UP, at).await;
    assert_eq!((h.scrolls(), h.app().focus()), (scrolled, Focus::Pattern));
    for _ in 0..10 {
        h.mouse(MouseEventKind::ScrollDown, at).await;
    }
    h.mouse(LEFT_DOWN, at).await;
    h.mouse(MouseEventKind::ScrollDown, at).await;
    h.mouse(LEFT_UP, at).await;
    let end = h.scrolls().0.unwrap();
    assert_eq!((end.offset(), end.selected()), (13, 18));
    assert_eq!(h.app().focus(), Focus::Results);
}

/// A `RowRef` names one row, whatever has taken its place since, and the open
/// sheet takes no click or wheel from any app.
#[tokio::test(start_paused = true)]
async fn a_click_on_a_row_that_is_gone_does_nothing() {
    use driver::{Input as I, Target, Viewport};
    let mut h = listing(&KEYS, "foo/?").await;
    let row = |h: &Harness<_>, pane, index| h.app().view().row_ref(pane, index).unwrap();
    let does_nothing = |h: &mut Harness<FakeKeyspace>, input, case: &str| {
        let seen = |h: &Harness<FakeKeyspace>| {
            let view = h.app().view();
            let marks: Vec<String> = h.marked().into_iter().map(str::to_owned).collect();
            (h.scrolls(), h.app().focus(), marks, view.asked())
        };
        let before = seen(h);
        h.screen.driver_mut().apply(input);
        assert_eq!(seen(h), before, "{case}");
    };

    // One that is there, and its mark.
    let old = row(&h, Pane::Results, 1);
    h.screen.driver_mut().apply(I::Click(Target::Mark(old)));
    assert_eq!(h.app().focus(), Focus::Results);
    assert_eq!(h.marked(), ["foo/b"]);
    let listed = row(&h, Pane::History, 1);
    let marked_entry = row(&h, Pane::History, 0);

    // The same keys are there, in another query's rows, then a list of marks.
    h.search("foo/*").await;
    assert_eq!(h.row_keys()[1], "foo/b");
    does_nothing(&mut h, I::Click(Target::Mark(old)), "another query");
    let now = row(&h, Pane::Results, 0);
    h.show_marked().await;
    does_nothing(&mut h, I::Click(Target::Mark(now)), "the marked list");
    let first_showing = row(&h, Pane::Results, 0);
    h.press(KeyCode::Esc).await;
    does_nothing(
        &mut h,
        I::Click(Target::Row(first_showing)),
        "the list is left",
    );
    h.show_marked().await;
    does_nothing(
        &mut h,
        I::Click(Target::Mark(first_showing)),
        "another showing",
    );
    h.press(KeyCode::Esc).await;

    // An entry keeps its name where it moves to.
    h.screen.driver_mut().apply(I::Click(Target::Row(listed)));
    assert_eq!(h.app().focus(), Focus::History);
    assert_eq!(h.app().view().selected_entry().unwrap().glob(), "foo/?");

    // An entry has no mark: a click there is one on the entry.
    let newest = row(&h, Pane::History, 1);
    h.screen.driver_mut().apply(I::Click(Target::Pattern));
    h.screen.driver_mut().apply(I::Click(Target::Mark(newest)));
    assert_eq!(h.app().focus(), Focus::History);
    assert_eq!(h.app().view().selected_entry().unwrap().glob(), "foo/*");
    assert_eq!(h.marked(), ["foo/b"]);
    let now = row(&h, Pane::Results, 1);
    h.screen.driver_mut().apply(I::Click(Target::Mark(now)));
    assert!(h.marked().is_empty());
    does_nothing(&mut h, I::Click(Target::Row(marked_entry)), "no marks");

    // Panes with rows left to scroll to.
    h.screen.driver_mut().apply(I::Viewport(Viewport {
        results: 1,
        history: 1,
        count_line: true,
    }));
    h.press(KeyCode::Char('d')).await;
    assert!(!h.app().takes_mouse());
    let wheel = I::Wheel {
        pane: Pane::Results,
        wheel: Wheel::Down(1),
    };
    for input in [I::Click(Target::Row(now)), I::Click(Target::Pattern), wheel] {
        does_nothing(&mut h, input, "the sheet is open");
    }
}

/// M3 and M4.
#[tokio::test(start_paused = true)]
async fn a_press_elsewhere_drops_the_text_selection() {
    let (mut h, _fake) = everything().await;
    let count = (KEY_LEFT, RESULTS_TOP + RESULTS_ROWS - 1);
    assert!(row(&h.drawn(), count.1).contains("… and 14 more"));
    let places = [
        ("a border", (0, RESULTS_TOP)),
        ("the empty part of a pane", (HISTORY_LEFT, RESULTS_TOP + 10)),
        ("the count line", count),
        ("the status block", (10, HEIGHT - 2)),
    ];
    for (place, at) in places {
        for held in HELD {
            h.hold(held).await;
            let before = (h.app().focus(), h.scrolls());
            assert_eq!(h.mouse(LEFT_DOWN, at).await, Flow::Continue);
            assert_eq!(h.held(), "None", "{place} {held:?}");
            assert_eq!(h.mouse(LEFT_UP, at).await, Flow::Continue);
            assert_eq!((h.app().focus(), h.scrolls()), before, "{place} {held:?}");
        }
    }
}

/// M5 and M6.
#[tokio::test(start_paused = true)]
async fn a_drag_or_release_without_a_press_does_nothing() {
    let mut h = listing(&KEYS, "foo/*").await;
    for held in [Held::Nothing, Held::Copied] {
        h.hold(held).await;
        let before = (h.scrolls(), h.app().focus(), h.highlighted(Pane::Results));
        for kind in [LEFT_DRAG, LEFT_UP] {
            for at in [(KEY_LEFT, RESULTS_TOP), (KEY_LEFT + 2, RESULTS_TOP + 1)] {
                assert_eq!(h.mouse(kind, at).await, Flow::Continue);
                assert_eq!(h.held(), held.name());
            }
        }
        let after = (h.scrolls(), h.app().focus(), h.highlighted(Pane::Results));
        assert_eq!(after, before);
    }
    // Inside the pressed cell it is not a drag yet.
    h.hold(Held::Pressed).await;
    h.mouse(LEFT_DRAG, (KEY_LEFT, RESULTS_TOP)).await;
    assert_eq!(h.held(), "Pressed");
}

/// M7 and M9.
#[tokio::test(start_paused = true)]
async fn a_drag_selects_and_the_release_copies_it() {
    let mut h = listing(&KEYS, "foo/*").await;
    let at = |x, line| (KEY_LEFT + x, RESULTS_TOP + line);
    let cases: [(&str, _, _, &[(u16, &str)]); 5] = [
        ("forwards", at(1, 0), at(3, 0), &[(0, "oo/")]),
        ("backwards", at(3, 0), at(1, 0), &[(0, "oo/")]),
        (
            "over rows",
            at(4, 0),
            at(2, 2),
            &[(0, "a"), (1, "foo/b"), (2, "foo")],
        ),
        (
            "backwards over rows",
            at(2, 2),
            at(4, 0),
            &[(0, "a"), (1, "foo/b"), (2, "foo")],
        ),
        // The date stands for the key's start.
        (
            "from the date",
            (3, RESULTS_TOP),
            at(0, 1),
            &[(0, "foo/a"), (1, "f")],
        ),
    ];
    for focus in [Focus::Pattern, Focus::Results] {
        h.focus_on(focus).await;
        let before = h.scrolls();
        for (name, from, to, want) in cases {
            let want: Vec<(u16, String)> =
                want.iter().map(|(y, s)| (*y, (*s).to_owned())).collect();
            let text: Vec<&str> = want.iter().map(|(_, s)| s.as_str()).collect();
            let text = text.join("\n");
            h.mouse(LEFT_DOWN, from).await;
            h.mouse(LEFT_DRAG, at(1, 1)).await;
            h.mouse(LEFT_DRAG, to).await;
            assert_eq!(h.highlighted(Pane::Results), want, "{name} {focus:?}");
            assert_eq!(copied(h.mouse(LEFT_UP, to).await), text, "{name}");
            assert_eq!(h.highlighted(Pane::Results), want, "after: {name}");

            // A terminal that reports no drags.
            h.mouse(LEFT_DOWN, from).await;
            assert_eq!(copied(h.mouse(LEFT_UP, to).await), text, "{name}");
            assert_eq!((h.app().focus(), h.scrolls()), (focus, before), "{name}");
        }
    }
}

/// M7 and M9 outside the pane.
#[tokio::test(start_paused = true)]
async fn a_drag_out_of_the_pane_stays_in_it() {
    let mut h = listing(&KEYS, "foo/*").await;
    let from = (KEY_LEFT + 2, RESULTS_TOP + 1);
    for (edge, to, want) in [
        ("above", (KEY_LEFT + 4, 0), "a\nfoo"),
        ("below", (KEY_LEFT, HEIGHT - 1), "o/b\nf"),
        ("left", (0, RESULTS_TOP + 1), "foo"),
        ("over the history", (WIDTH - 1, RESULTS_TOP + 1), "o/b"),
        ("the far corner", (WIDTH - 1, HEIGHT - 1), "o/b\nfoo/c"),
    ] {
        assert_eq!(h.drag(from, to).await, want, "{edge}");
        assert!(h.highlighted(Pane::History).is_empty(), "{edge}");
        h.assert_highlight_is_the_text(edge);
    }
}

/// M10 and M17.
#[tokio::test(start_paused = true)]
async fn a_drag_over_no_text_copies_nothing() {
    let mut h = listing(&["a/   "], "a/*").await;
    let to = (KEY_LEFT + 4, RESULTS_TOP);
    h.mouse(LEFT_DOWN, (KEY_LEFT + 2, RESULTS_TOP)).await;
    h.mouse(LEFT_DRAG, to).await;
    assert_eq!(h.held(), "Dragging");
    assert_eq!(h.mouse(LEFT_UP, to).await, Flow::Continue);
    assert_eq!(h.held(), "None");

    h.resize(72, HEIGHT).await;
    for kind in [LEFT_DRAG, LEFT_UP] {
        h.mouse(LEFT_DOWN, (3, RESULTS_TOP)).await;
        assert_eq!(h.held(), "Pressed");
        assert_eq!(h.mouse(kind, (9, RESULTS_TOP)).await, Flow::Continue);
        assert_eq!(h.held(), "None", "{kind:?}");
    }
}

/// M11 and M14.
#[tokio::test(start_paused = true)]
async fn the_wheel_scrolls_the_pane_under_the_pointer() {
    use MouseEventKind::{ScrollDown, ScrollUp};
    let (mut h, _fake) = everything().await;
    // A history longer than its pane.
    h.clear_line().await;
    for i in 0..20 {
        h.list(&format!("k/{i:02}")).await;
        h.step_until(Harness::settled).await;
        h.clear_line().await;
    }
    h.list("k/*").await;
    h.step_until(Harness::settled).await;
    let entries = h.history().len();
    assert_eq!(entries, 23);
    let results = (0, RESULTS_TOP - 1);
    let history = (HISTORY_LEFT, RESULTS_TOP + 3);
    let of = |scroll: Scroll| (scroll.offset(), scroll.selected());
    // One down in each, so that no selection is at an end of its list.
    for pane in [Focus::Results, Focus::History] {
        h.focus_on(pane).await;
        h.press(KeyCode::Down).await;
    }
    let entry = h.selected_glob();
    for focus in [Focus::Pattern, Focus::Results, Focus::History] {
        h.focus_on(focus).await;
        h.mouse(ScrollDown, results).await;
        assert_eq!(of(h.scrolls().0.unwrap()), (3, 1), "{focus:?}");
        assert_eq!(of(h.scrolls().1), (0, 1), "{focus:?}");
        h.mouse(ScrollDown, results).await;
        assert_eq!(of(h.scrolls().0.unwrap()), (6, 1));
        h.mouse(ScrollUp, results).await;
        assert_eq!(of(h.scrolls().0.unwrap()), (3, 1));
        for _ in 0..20 {
            h.mouse(ScrollDown, results).await;
        }
        assert_eq!(of(h.scrolls().0.unwrap()), (13, 1), "the last row shows");
        assert!(row(&h.drawn(), RESULTS_TOP + RESULTS_ROWS - 1).contains("k/39"));
        for _ in 0..20 {
            h.mouse(ScrollUp, results).await;
        }
        assert_eq!(of(h.scrolls().0.unwrap()), (0, 1));

        // An entry a turn. The window stays through the refresh of a tick.
        h.mouse(ScrollDown, history).await;
        h.mouse(ScrollDown, history).await;
        assert_eq!(h.step().await.input, "tick");
        assert_eq!(of(h.scrolls().1), (2, 1), "{focus:?}");
        for _ in 0..30 {
            h.mouse(ScrollDown, history).await;
        }
        assert_eq!(of(h.scrolls().1), (entries - 13, 1));
        for _ in 0..30 {
            h.mouse(ScrollUp, history).await;
        }
        assert_eq!(of(h.scrolls().1), (0, 1));
        assert_eq!(h.selected_glob(), entry);
        assert_eq!(h.app().focus(), focus);
    }
    let before = h.scrolls();
    for at in [(5, 1), (WIDTH - 3, 1), (5, HEIGHT - 2)] {
        for kind in [ScrollDown, ScrollUp] {
            h.mouse(kind, at).await;
            assert_eq!(h.scrolls(), before);
        }
    }
}

/// M12, M13 and *When it is dropped*: the selection stays exactly while its
/// text is drawn where it was.
#[tokio::test(start_paused = true)]
async fn a_selection_lasts_while_its_lines_stay_put() {
    use MouseEventKind::{ScrollDown, ScrollUp};
    for held in [Held::Dragging, Held::Copied] {
        // Rows arrive below, and a tick and a finish pass.
        let (mut h, release) = forty_arrived_then_paged(0).await;
        h.hold(held).await;
        release.cancel();
        h.run_to_end().await;
        h.step_until(Harness::settled).await;
        assert_eq!(h.step().await.input, "tick");
        assert_eq!(h.row_keys().len(), 100);
        assert_eq!(h.held(), held.name());
        assert_eq!(h.highlighted(Pane::Results), [(0, "p/".to_owned())]);
        h.assert_highlight_is_the_text("rows below");

        // The wheel at that end, and then away from it.
        h.mouse(ScrollUp, (5, RESULTS_TOP)).await;
        assert_eq!(h.held(), held.name());
        h.mouse(ScrollDown, (5, RESULTS_TOP)).await;
        assert_eq!(h.held(), "None");
        let end = h.mouse(LEFT_UP, (KEY_LEFT + 4, RESULTS_TOP)).await;
        assert_eq!(end, Flow::Continue, "nothing is copied");
        assert!(h.highlighted(Pane::Results).is_empty());

        // The count line's first appearance moves the window.
        let (mut h, release) = forty_arrived_then_paged(2).await;
        h.hold(held).await;
        release.cancel();
        h.run_to_end().await;
        assert_eq!(h.held(), "None", "{held:?}");

        // Another query's rows.
        let mut h = listing(&KEYS, "foo/?").await;
        h.backspaces(1).await;
        h.type_text("b").await;
        h.hold(held).await;
        assert_eq!(h.step().await.input, "deadline");
        assert_eq!(h.held(), held.name(), "the old rows stay for now");
        h.run_to_end().await;
        assert_eq!(h.held(), "None", "{held:?}");

        // The same rows from another query.
        let mut h = listing(&KEYS, "foo/?").await;
        h.backspaces(1).await;
        h.type_text("*").await;
        h.hold(held).await;
        h.run_to_end().await;
        assert_eq!(h.held(), held.name());
        h.assert_highlight_is_the_text("the same keys");

        // A history entry is added above.
        h.backspaces(1).await;
        h.type_text("b").await;
        let entry = (HISTORY_LEFT, RESULTS_TOP);
        h.mouse(LEFT_DOWN, entry).await;
        h.mouse(LEFT_DRAG, (HISTORY_LEFT + 2, RESULTS_TOP)).await;
        if held == Held::Copied {
            h.mouse(LEFT_UP, (HISTORY_LEFT + 2, RESULTS_TOP)).await;
        }
        assert_eq!(h.held(), held.name());
        h.run_to_end().await;
        assert_eq!(h.held(), "None", "{held:?}");

        // A resize. At 80 columns the key's end is under the `…`.
        let mut h = listing(&["logs/2026-12-21.gz"], "logs/*").await;
        let (from, to) = ((KEY_LEFT, RESULTS_TOP), (KEY_LEFT + 9, RESULTS_TOP));
        for (width, height, stays) in [(WIDTH, HEIGHT, true), (80, HEIGHT, false)] {
            h.mouse(LEFT_DOWN, from).await;
            h.mouse(LEFT_DRAG, to).await;
            if held == Held::Copied {
                h.mouse(LEFT_UP, to).await;
            }
            h.resize(width, height).await;
            assert_eq!(h.screen.selection().is_some(), stays, "{held:?}");
            h.assert_highlight_is_the_text("a resize");
        }
    }

    // The count line takes a selected line's row: forty rows fill the pane,
    // and more arrive.
    let (mut h, release) = forty_arrived_then_paged(0).await;
    h.resize(WIDTH, 36 + 13).await;
    h.mouse(LEFT_DOWN, (KEY_LEFT, RESULTS_TOP + 39)).await;
    h.mouse(LEFT_DRAG, (KEY_LEFT + 1, RESULTS_TOP + 39)).await;
    assert_eq!(h.highlighted(Pane::Results), [(39, "p/".to_owned())]);
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.scrolls().0.unwrap().offset(), 0, "the window didn't move");
    assert_eq!(h.held(), "None");
}

/// Any key press drops the selection; a release a terminal reports doesn't.
#[tokio::test(start_paused = true)]
async fn a_key_press_drops_the_selection() {
    let mut h = listing(&KEYS, "foo/*").await;
    for held in [Held::Pressed, Held::Dragging, Held::Copied] {
        h.hold(held).await;
        h.send(released(KeyCode::Char('x')));
        h.step().await;
        assert_eq!(h.held(), held.name());
        h.press(KeyCode::Other).await;
        assert_eq!(h.held(), "None", "{held:?}");
    }
}

/// M15.
#[tokio::test(start_paused = true)]
async fn other_mouse_events_change_nothing() {
    let mut h = listing(&KEYS, "foo/*").await;
    let mut kinds = vec![
        MouseEventKind::Moved,
        MouseEventKind::ScrollLeft,
        MouseEventKind::ScrollRight,
    ];
    for button in [MouseButton::Right, MouseButton::Middle] {
        kinds.extend([
            MouseEventKind::Down(button),
            MouseEventKind::Drag(button),
            MouseEventKind::Up(button),
        ]);
    }
    for held in HELD {
        h.hold(held).await;
        let before = (h.scrolls(), h.app().focus(), h.drawn());
        for kind in &kinds {
            for at in [(KEY_LEFT, RESULTS_TOP), (KEY_LEFT, RESULTS_TOP + 2), (5, 1)] {
                assert_eq!(h.mouse(*kind, at).await, Flow::Continue);
                assert_eq!(h.held(), held.name(), "{kind:?}");
            }
        }
        assert_eq!(
            (h.scrolls(), h.app().focus(), h.drawn()),
            before,
            "{held:?}"
        );
        h.press(KeyCode::Other).await;
    }
}

/// M16.
#[tokio::test(start_paused = true)]
async fn a_press_on_a_text_box_focuses_it() {
    let (mut h, _fake) = everything().await;
    // A half-typed limit, and both cursors away from the ends.
    h.press(KeyCode::Left).await;
    h.focus_on(Focus::Limit).await;
    h.type_text("7").await;
    h.press(KeyCode::Left).await;
    let texts = |h: &Harness<FakeKeyspace>| {
        let limit = h.app().limit_box().map(|limit| {
            let text = limit.text();
            (text.value().to_owned(), text.cursor())
        });
        let pattern = h.app().pattern();
        (pattern.value().to_owned(), pattern.cursor(), limit)
    };
    let before = texts(&h);
    let limit_at = (WIDTH - 12 - 5, 1);
    for (at, to) in [((3, 1), Focus::Pattern), (limit_at, Focus::Limit)] {
        for focus in Focus::ALL {
            for held in HELD {
                h.focus_on(focus).await;
                h.hold(held).await;
                assert_eq!(h.mouse(LEFT_DOWN, at).await, Flow::Continue);
                assert_eq!((h.app().focus(), h.held()), (to, "None"), "{focus:?}");
                h.mouse(LEFT_UP, at).await;
                assert_eq!(h.app().focus(), to);
            }
        }
    }
    assert_eq!(texts(&h), before);

    // Hidden, the control has no cell: the pattern box covers them.
    h.click((3, 1)).await;
    h.type_text("x").await;
    assert!(h.app().limit_box().is_none());
    h.focus_on(Focus::Download).await;
    h.click(limit_at).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.backspaces(1).await;
    assert!(h.app().limit_box().is_some());
    assert_eq!(h.app().focus(), Focus::Pattern);
}

/// M18: from any focus, and with any text selected, a press on the button
/// is Enter on it. With an empty pattern it leads to the box.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_button_opens_the_sheet() {
    let (mut h, fake) = everything().await;
    let requests = fake.requests().len();
    let button = (WIDTH - 5, 1);
    for focus in Focus::ALL {
        for held in HELD {
            h.focus_on(focus).await;
            h.hold(held).await;
            assert_eq!(h.mouse(LEFT_DOWN, button).await, Flow::Continue);
            assert!(h.app().sheet().is_some(), "{focus:?} {held:?}");
            assert_eq!((h.app().focus(), h.held()), (Focus::Download, "None"));
            h.mouse(LEFT_UP, button).await;
            assert!(h.app().sheet().is_some(), "{focus:?} {held:?}");
            h.press(KeyCode::Esc).await;
            assert!(h.app().sheet().is_none());
            assert_eq!(h.app().focus(), Focus::Download);
        }
    }
    assert_eq!(fake.requests().len(), requests);

    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    h.focus_on(Focus::Results).await;
    h.click(button).await;
    assert!(h.app().sheet().is_none());
    assert_eq!(h.app().focus(), Focus::Pattern);
}

/// M21: from any focus, and with any text selected, a press on it is Ctrl-O, and
/// moves nothing. With a question it asks the same again.
#[tokio::test(start_paused = true)]
async fn a_click_on_back_goes_back() {
    let (mut h, _fake) = everything().await;
    for focus in Focus::ALL {
        for held in HELD {
            h.focus_on(focus).await;
            h.hold(held).await;
            let scrolls = h.scrolls();
            let flow = h.mouse(LEFT_DOWN, BACK_AT).await;
            assert_eq!(flow, Flow::Back("bkt/k/??".to_owned()));
            let after = (h.app().focus(), h.scrolls(), h.held());
            assert_eq!(after, (focus, scrolls, "None"), "{focus:?} {held:?}");
            assert_eq!(h.mouse(LEFT_UP, BACK_AT).await, Flow::Continue);
        }
    }
    h.mark("k/00").await;
    for _ in 0..2 {
        h.click(BACK_AT).await;
        assert!(h.status().starts_with("│go back? clears 1 mark · y: "));
    }
    // A press elsewhere takes the question away.
    h.click((3, 1)).await;
    assert_eq!(h.app().view().asked(), None);
}

/// Preview's row, the results' bottom border, and its columns.
const PREVIEW_ROW: u16 = HEIGHT - 5;
const PREVIEW: std::ops::Range<u16> = WIDTH - 40 - 13..WIDTH - 40 - 1;
/// Close's columns, on the row above [`RESULTS_TOP`].
const CLOSE: std::ops::Range<u16> = WIDTH - 13..WIDTH - 1;

/// M23 and M24: each of their cells, and none beside them.
#[tokio::test(start_paused = true)]
async fn a_click_previews_and_a_click_closes() {
    let (mut h, _fake) = everything().await;
    h.fixture.s3.objects.put_bytes("k/00", "text");
    let close = |x| (x, RESULTS_TOP - 1);
    for at in (0..WIDTH - 40).flat_map(|x| [PREVIEW_ROW - 1, PREVIEW_ROW].map(|y| (x, y))) {
        h.focus_on(Focus::Results).await;
        h.press(KeyCode::Home).await;
        let on = at.1 == PREVIEW_ROW && PREVIEW.contains(&at.0);
        h.click(at).await;
        assert_eq!(h.app().look().is_some(), on, "{at:?}");
        if on {
            h.click(close(CLOSE.start)).await;
            assert!(h.app().look().is_none());
        }
    }
    let preview = (PREVIEW.start, PREVIEW_ROW);
    for held in HELD {
        h.focus_on(Focus::Results).await;
        h.hold(held).await;
        let scrolls = h.scrolls();
        h.click(preview).await;
        assert!(h.app().look().is_some());
        assert_eq!((h.held(), h.scrolls()), ("None", scrolls), "{held:?}");
        h.click(close(CLOSE.start)).await;
    }
    h.click(preview).await;
    for (x, y) in (0..WIDTH).flat_map(|x| [RESULTS_TOP - 1, RESULTS_TOP].map(|y| (x, y))) {
        let on = y == RESULTS_TOP - 1 && CLOSE.contains(&x);
        h.mouse(LEFT_DOWN, (x, y)).await;
        assert_eq!(h.app().look().is_none(), on, "{x} {y}");
        h.mouse(LEFT_UP, (x, y)).await;
        assert_eq!((h.app().focus(), h.held()), (Focus::Results, "None"));
        if on {
            h.click(preview).await;
        }
    }
    h.click(close(CLOSE.start)).await;

    // It is there only while the results have the keys.
    let shows = |h: &Harness<_>| row(&h.drawn(), PREVIEW_ROW).contains(" Preview: p ┛");
    for focus in Focus::ALL {
        h.focus_on(focus).await;
        assert_eq!(shows(&h), focus == Focus::Results, "{focus:?}");
        h.click(preview).await;
        assert_eq!(h.app().look().is_some(), focus == Focus::Results);
        h.click(close(CLOSE.start)).await;
    }

    // The row that the wheel left off screen is shown first.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Home).await;
    h.mouse(MouseEventKind::ScrollDown, (KEY_LEFT, RESULTS_TOP))
        .await;
    assert!(h.app().view().results_scroll().off_screen());
    h.click(preview).await;
    assert!(!h.app().view().results_scroll().off_screen());
    assert!(h.app().look().is_none());
    h.click(preview).await;
    assert!(h.app().look().is_some());
}

/// The columns of what a preview of [`cut_tar`] offers, on [`PREVIEW_ROW`].
const DOWNLOAD: std::ops::Range<u16> = WIDTH - 3 - 13..WIDTH - 3;
const READ_ON: std::ops::Range<u16> = DOWNLOAD.start - 1 - 30..DOWNLOAD.start - 1;

/// M27: each cell of both, and none beside them; and Stop, in Close's place.
#[tokio::test(start_paused = true)]
async fn a_click_on_an_offer_takes_it() {
    let (mut h, _fake) = everything().await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Home).await;
    let open = async |h: &mut Harness<_>| {
        h.fixture
            .s3
            .objects
            .put("k/00", cut_tar(100_000, Then::Breaks));
        h.class(KeyClass::P).await;
        h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
            .await;
        h.fixture
            .s3
            .objects
            .put("k/00", cut_tar(100_000, Then::Waits));
        tokio::time::advance(DOUBLE_CLICK).await;
    };
    open(&mut h).await;
    let bottom = row(&h.drawn(), PREVIEW_ROW);
    let words = "━ List all (308.22 kB): Ctrl-R ━ Download: d ━━┛";
    assert!(bottom.ends_with(words), "{bottom}");
    for at in (0..WIDTH).flat_map(|x| [PREVIEW_ROW - 1, PREVIEW_ROW].map(|y| (x, y))) {
        let (x, is_there) = (at.0, at.1 == PREVIEW_ROW);
        h.click(at).await;
        let reads_on = h.app().look().is_some_and(Look::is_asked);
        assert_eq!(reads_on, is_there && READ_ON.contains(&x), "{at:?}");
        let has_sheet = h.app().sheet().is_some();
        assert_eq!(has_sheet, is_there && DOWNLOAD.contains(&x), "{at:?}");
        assert_eq!(h.app().focus(), Focus::Results, "{at:?}");
        if reads_on {
            let title = row(&h.drawn(), RESULTS_TOP - 1);
            assert!(title.ends_with("━ Stop: Esc ┓"), "{title}");
            h.click((WIDTH - 12, RESULTS_TOP - 1)).await;
            assert!(!h.app().look().unwrap().is_asked());
            tokio::time::advance(DOUBLE_CLICK).await;
        }
        if has_sheet {
            h.press(KeyCode::Esc).await;
            open(&mut h).await;
        }
    }
}

/// M25 and M26.
#[tokio::test(start_paused = true)]
async fn an_open_preview_takes_the_wheel_and_nothing_else() {
    use MouseEventKind as K;
    let (mut h, _fake) = everything().await;
    let text: String = (0..100).map(|i| format!("line {i}\n")).collect();
    h.fixture.s3.objects.put_bytes("k/00", text);
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Home).await;
    h.class(KeyClass::P).await;
    h.step_until(|h| h.app().look().unwrap().passage().is_some())
        .await;
    let first = |h: &Harness<_>| {
        let line = row(&h.drawn(), RESULTS_TOP + 2);
        let words = line.trim_matches(['┃', ' ']);
        words
            .strip_prefix("line ")
            .unwrap()
            .parse::<usize>()
            .unwrap()
    };
    let in_it = [(5, RESULTS_TOP + 4), (WIDTH - 5, PREVIEW_ROW - 1)];
    for at in in_it {
        for (kind, line) in [
            (K::ScrollUp, 0),
            (K::ScrollDown, 3),
            (K::ScrollDown, 6),
            (K::ScrollUp, 3),
            (K::ScrollUp, 0),
        ] {
            assert_eq!(h.mouse(kind, at).await, Flow::Continue);
            assert_eq!(first(&h), line, "{at:?}");
        }
    }

    let before = (h.scrolls(), h.app().focus(), h.drawn());
    let mut kinds = vec![K::Moved, K::ScrollLeft, K::ScrollRight];
    for button in [MouseButton::Left, MouseButton::Right, MouseButton::Middle] {
        kinds.extend([K::Down(button), K::Drag(button), K::Up(button)]);
    }
    let beside = [(5, 1), (WIDTH - 5, 1), (5, HEIGHT - 2), BACK_AT];
    let turns = [K::ScrollUp, K::ScrollDown];
    let turned = beside.iter().flat_map(|at| turns.map(|kind| (*at, kind)));
    let pressed = beside
        .iter()
        .chain(&in_it)
        .flat_map(|at| kinds.iter().map(|kind| (*at, *kind)));
    for (at, kind) in turned.chain(pressed) {
        assert_eq!(h.mouse(kind, at).await, Flow::Continue);
        let after = (h.scrolls(), h.app().focus(), h.drawn());
        assert_eq!(after, before, "{kind:?} {at:?}");
        assert_eq!(h.held(), "None", "{kind:?} {at:?}");
    }
}

/// M22: every cell of the question's line, and none of another. Under the sheet, a
/// press beside the answers does nothing.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_questions_words_answers_it() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let line = HEIGHT - 3;
    let quit = "stop it and quit";
    for (question, yes, no) in [
        (
            Question::Quit(QuitBy::Key),
            format!("q again: {quit}"),
            true,
        ),
        (
            Question::Quit(QuitBy::Window),
            format!("close the window again, or y: {quit}"),
            true,
        ),
        (Question::ClearMarks, "Esc again: clear".to_owned(), false),
        (Question::Leave, "y: go back".to_owned(), true),
    ] {
        let mut answered = [0, 0];
        for at in (0..WIDTH).map(|x| (x, line)).chain([(20, line + 1)]) {
            if h.marked().is_empty() {
                h.mark("d/whole-1").await;
            }
            match question {
                Question::Quit(QuitBy::Window) => h.feed(driver::Input::Close),
                Question::Leave => h.feed(driver::Input::Click(Target::Back)),
                Question::Quit(QuitBy::Key) => h.press(KeyCode::Char('q')).await.flow,
                Question::ClearMarks => h.press(KeyCode::Esc).await.flow,
            };
            assert_eq!(h.app().view().asked(), Some(question));
            let status = h.status();
            let is_on = |words: &str| {
                let before = status.find(words).expect(words);
                let from = status[..before].chars().count();
                let x = usize::from(at.0);
                at.1 == line && (from..from + words.len()).contains(&x)
            };
            let on_yes = is_on(&yes);
            let on_no = no && is_on("Esc or n: stay");
            tokio::time::advance(DOUBLE_CLICK).await;
            let flow = h.mouse(LEFT_DOWN, at).await;
            let want = match question {
                _ if !on_yes => Flow::Continue,
                Question::Quit(_) => Flow::Quit,
                Question::ClearMarks => Flow::Continue,
                Question::Leave => Flow::Back("bkt/d/*".to_owned()),
            };
            assert_eq!(flow, want, "{question:?} {at:?}");
            // Elsewhere it is withdrawn, as ever.
            assert_eq!(h.app().view().asked(), None, "{question:?} {at:?}");
            let cleared = on_yes && question == Question::ClearMarks;
            assert_eq!(h.marked().is_empty(), cleared, "{question:?} {at:?}");
            h.mouse(LEFT_UP, at).await;
            answered[0] += usize::from(on_yes);
            answered[1] += usize::from(on_no);
        }
        let no = if no { "Esc or n: stay".len() } else { 0 };
        assert_eq!(answered, [yes.len(), no], "{question:?}");
    }

    h.press(KeyCode::Char('d')).await;
    h.feed(driver::Input::Close);
    let status = h.status();
    let column = |words: &str| {
        let before = status.find(words).unwrap();
        u16::try_from(status[..before].chars().count()).unwrap()
    };
    let (asks, no) = (column("1 download running"), column("Esc or n"));
    h.click((asks, line)).await;
    assert!(h.app().view().asked().is_some());
    h.click((no, line)).await;
    assert_eq!(h.app().view().asked(), None);
    assert!(h.app().sheet().is_some());
}

/// M19: every event, on every control.
#[tokio::test(start_paused = true)]
async fn the_open_sheet_ignores_the_mouse() {
    use MouseEventKind as K;
    let (mut h, _fake) = everything().await;
    h.click((WIDTH - 5, 1)).await;
    let before = (h.scrolls(), h.app().focus(), h.drawn());
    let mut kinds = vec![K::Moved, K::ScrollUp, K::ScrollDown];
    for button in [MouseButton::Left, MouseButton::Right] {
        kinds.extend([K::Down(button), K::Drag(button), K::Up(button)]);
    }
    for at in [
        (5, 1),
        (WIDTH - 12 - 5, 1),
        (WIDTH - 5, 1),
        (KEY_LEFT, RESULTS_TOP + 2),
        (HISTORY_LEFT, RESULTS_TOP + 2),
        (5, HEIGHT - 2),
        BACK_AT,
    ] {
        for kind in &kinds {
            assert_eq!(h.mouse(*kind, at).await, Flow::Continue);
            let after = (h.scrolls(), h.app().focus(), h.drawn());
            assert_eq!(after, before, "{kind:?} {at:?}");
            assert_eq!(h.held(), "None", "{kind:?} {at:?}");
        }
    }
}

// ---------------------------------------------------------------------
// What is copied
// ---------------------------------------------------------------------

/// On 80 columns the results have seven columns for a key.
#[tokio::test(start_paused = true)]
async fn a_cut_key_is_copied_to_its_end() {
    const LONG: [&str; 3] = [
        "logs/2026-01/a.gz",
        "logs/2026-01/b.gz",
        "logs/2026-01/c.gz",
    ];
    let mut h = listing(&LONG, "logs/2026-01/*").await;
    h.resize(80, HEIGHT).await;
    assert!(row(&h.drawn(), RESULTS_TOP).contains(" logs/2…│"));
    let at = |x, line| (KEY_LEFT + x, RESULTS_TOP + line);
    for (name, from, to, want) in [
        ("to the …", at(1, 0), at(6, 0), "ogs/2026-01/a.gz"),
        ("past it", at(1, 0), at(9, 0), "ogs/2026-01/a.gz"),
        ("back from it", at(6, 0), at(0, 0), LONG[0]),
        ("a column before it", at(0, 0), at(5, 0), "logs/2"),
        (
            "over a middle row",
            at(5, 0),
            at(3, 2),
            "2026-01/a.gz\nlogs/2026-01/b.gz\nlogs",
        ),
    ] {
        assert_eq!(h.drag(from, to).await, want, "{name}");
        h.assert_highlight_is_the_text(name);
    }
}

#[tokio::test(start_paused = true)]
async fn a_history_drag_copies_the_globs() {
    let (mut h, _fake) = everything().await;
    let at = |x, y| (HISTORY_LEFT + x, RESULTS_TOP + y);
    // Entries `k/??` and `k/0?`, two rows each.
    for (from, to, want) in [
        (at(0, 0), at(3, 2), "k/??\nk/0?"),
        (at(2, 1), at(1, 3), "??\nk/"),
        (at(20, 3), at(2, 2), "0?"),
    ] {
        assert_eq!(h.drag(from, to).await, want);
        assert!(h.highlighted(Pane::Results).is_empty());
        h.assert_highlight_is_the_text(want);
    }
}

/// A key holds what whoever wrote it chose. A character that isn't drawn
/// shows as a mark, and is copied as one.
#[tokio::test(start_paused = true)]
async fn an_undrawn_character_in_a_key_shows_and_copies_as_a_mark() {
    for hidden in ["\n", "\u{1b}", "\u{200b}", "\u{202e}"] {
        let key = format!("a/rm{hidden}x");
        let mut h = listing(&[&key], "a/*").await;
        assert_eq!(h.row_keys(), [key.as_str()]);
        let line = row(&h.drawn(), RESULTS_TOP);
        assert!(line.contains(" a/rm\u{FFFD}x "), "{hidden:?}: {line}");
        let text = h.drag((3, RESULTS_TOP), (WIDTH - 1, RESULTS_TOP)).await;
        assert_eq!(text, "a/rm\u{FFFD}x", "{hidden:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_copy_notice_fits_80_columns_and_goes_with_the_selection() {
    let mut h = listing(&KEYS, "foo/*").await;
    h.resize(80, HEIGHT).await;
    let hint_line = |h: &Harness<FakeKeyspace>| {
        let line = row(&h.drawn(), HEIGHT - 2);
        line.trim_matches('│').trim_end().to_owned()
    };
    let hints = hint_line(&h);
    let from = (KEY_LEFT, RESULTS_TOP);
    for (to, sent) in [(0, "sent 1 line "), (2, "sent 3 lines ")] {
        h.mouse(LEFT_DOWN, from).await;
        h.mouse(LEFT_DRAG, (KEY_LEFT + 1, RESULTS_TOP + to)).await;
        assert_eq!(hint_line(&h), hints, "nothing is copied yet");
        copied(h.mouse(LEFT_UP, (KEY_LEFT + 1, RESULTS_TOP + to)).await);
        let want = "to the clipboard · not there? Shift+drag (iTerm2: Option+drag)";
        assert_eq!(hint_line(&h), format!("{sent}{want}"));
    }
    h.press(KeyCode::Other).await;
    assert_eq!(hint_line(&h), hints);
    // As many lines as any screen has.
    let words = crate::tui::select::copy_words(Notice::Sent { lines: 999 });
    assert!(words.chars().count() <= 78, "{words}");

    // With copying turned off, the line says so, and nothing is sent.
    let fake = FakeKeyspace::new(KEYS.iter().map(|k| (*k).to_owned()), 10);
    let options = glob_options(10_000);
    let mut h = Harness::starting_with(fake, "foo/*", options, ErrorPolicy::KeepGoing);
    h.screen.set_clipboard(clipboard::Env::choosing("none"));
    h.run_to_end().await;
    h.resize(80, HEIGHT).await;
    h.mouse(LEFT_DOWN, from).await;
    let to = (KEY_LEFT + 1, RESULTS_TOP);
    assert_eq!(h.mouse(LEFT_UP, to).await, Flow::Continue);
    assert_eq!(h.held(), "Copied");
    assert_eq!(
        hint_line(&h),
        "not copied: TUI_PANEL_SELECT_CLIPBOARD turns copying off"
    );
}

mod properties {
    use proptest::prelude::*;

    use super::*;
    use crate::tui::line_view::{columns, graphemes};

    const PIECES: [&str; 22] = [
        "a",
        "/",
        ".",
        " ",
        "日",
        "の",
        "é",
        "u\u{308}",
        "\u{301}",
        "\u{200d}",
        "\u{fe0f}",
        "👩",
        "👩\u{200d}💻",
        "🎉",
        "🇳",
        "ｶﾞ",
        "\n",
        "\r",
        "\u{1b}",
        "\u{200b}",
        "\u{202e}",
        "\u{903}",
    ];

    proptest! {
        #![proptest_config(s3glob::proptest_support::config(1024))]

        /// On the text `shown` makes of a key.
        #[test]
        fn runs_cover_the_text_and_fit_the_width(
            pieces in prop::collection::vec(prop::sample::select(PIECES.to_vec()), 1..20),
            width in 0usize..45,
        ) {
            let marked = |text: &str| -> String {
                graphemes(text).into_iter().map(|g| g.symbol).collect()
            };
            let text = marked(&pieces.concat());
            prop_assert_eq!(&marked(&text), &text, "a second pass changes it");
            prop_assert!(!text.contains(char::is_control));
            let runs = runs(&text, width);
            if width == 0 {
                prop_assert!(runs.is_empty());
                return Ok(());
            }
            let chars: Vec<char> = text.chars().collect();
            let mut next = 0;
            for run in &runs {
                prop_assert_eq!(run.first, next);
                prop_assert!(run.last >= run.first && run.columns >= 1, "{:?}", run);
                prop_assert_eq!(columns(&run.symbol), run.columns);
                next = run.last + 1;
            }
            prop_assert_eq!(next, chars.len());
            let used: usize = runs.iter().map(|run| run.columns).sum();
            prop_assert!(used <= width);
            // Only a last `…` is drawn for other characters than its own.
            let own = |run: &Run| chars[run.first..=run.last].iter().collect::<String>();
            let (last, others) = runs.split_last().unwrap();
            prop_assert!(others.iter().all(|run| own(run) == run.symbol));
            let whole = runs_whole(&text);
            if whole <= width {
                prop_assert_eq!(own(last), &last.symbol[..]);
            } else {
                prop_assert_eq!(&last.symbol, "…");
                // It is cut only as far as it must be.
                let hidden = own(last);
                let first = graphemes(&hidden).remove(0);
                prop_assert!(used + columns(&first.symbol) > width, "{:?}", runs);
            }

            // As drawn: every run is there.
            let area = ratatui::layout::Rect::new(0, 0, u16::try_from(width).unwrap(), 1);
            let mut buf = Buffer::empty(area);
            let spans: Vec<_> = runs
                .iter()
                .map(|run| ratatui::text::Span::from(run.symbol.as_str()))
                .collect();
            ratatui::widgets::Widget::render(
                ratatui::widgets::Paragraph::new(ratatui::text::Line::from(spans)),
                area,
                &mut buf,
            );
            let mut x = 0;
            for run in &runs {
                let at = Position::new(u16::try_from(x).unwrap(), 0);
                prop_assert_eq!(buf[at].symbol(), &run.symbol);
                x += run.columns;
            }
        }
    }

    fn runs_whole(text: &str) -> usize {
        graphemes(text).iter().map(|g| columns(&g.symbol)).sum()
    }
}

// ---------------------------------------------------------------------
// The exhaustiveness guard
// ---------------------------------------------------------------------

/// Where an event is, as far as the table tells places apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// The pressed cell: the first character of the first row.
    Pressed,
    /// The first row's mark column, which was pressed.
    PressedMark,
    /// Another cell of that row.
    OtherCell,
    Elsewhere,
    TextBox,
    DownloadButton,
    BackButton,
    /// The words of a question's no.
    Answer,
    /// Anywhere, with the download sheet open. A text selection can't be:
    /// what opens the sheet drops it.
    UnderSheet,
    PreviewButton,
    /// An open preview's.
    CloseButton,
    /// Over an open preview's text. No text selection can be, as under the sheet.
    UnderLook,
    /// The words that open the help.
    HelpButton,
    /// Over the open help's text. No text selection can be, as under the sheet.
    UnderHelp,
    /// Over a pane the wheel moves, or can't move further that way.
    PaneMoves,
    PaneAtEnd,
    NotAPane,
}

/// The places the table splits an event into.
fn places(kind: MouseEventKind) -> &'static [Place] {
    use MouseEventKind as K;
    match kind {
        K::Down(MouseButton::Left) => &[
            Place::OtherCell,
            Place::Elsewhere,
            Place::TextBox,
            Place::DownloadButton,
            Place::BackButton,
            Place::Answer,
            Place::UnderSheet,
            Place::PreviewButton,
            Place::CloseButton,
            Place::UnderLook,
            Place::HelpButton,
            Place::UnderHelp,
        ],
        K::Drag(MouseButton::Left) | K::Up(MouseButton::Left) => &[
            Place::Pressed,
            Place::PressedMark,
            Place::OtherCell,
            Place::UnderSheet,
            Place::UnderLook,
            Place::UnderHelp,
        ],
        K::ScrollUp | K::ScrollDown => &[
            Place::PaneMoves,
            Place::PaneAtEnd,
            Place::NotAPane,
            Place::UnderSheet,
            Place::UnderLook,
            Place::UnderHelp,
        ],
        K::Down(MouseButton::Right | MouseButton::Middle)
        | K::Drag(MouseButton::Right | MouseButton::Middle)
        | K::Up(MouseButton::Right | MouseButton::Middle)
        | K::Moved
        | K::ScrollLeft
        | K::ScrollRight => &[
            Place::OtherCell,
            Place::UnderSheet,
            Place::UnderLook,
            Place::UnderHelp,
        ],
    }
}

/// The state a cell of the table leads to, and the test of its row.
fn mouse_row(kind: MouseEventKind, place: Place, held: Held) -> (Held, &'static str) {
    use Held as H;
    use MouseEventKind as K;
    use Place as P;
    match (kind, place, held) {
        (_, P::UnderSheet, _) => (H::Nothing, "the_open_sheet_ignores_the_mouse"),
        (_, P::UnderLook, _) => (
            H::Nothing,
            "an_open_preview_takes_the_wheel_and_nothing_else",
        ),
        (_, P::UnderHelp, _) | (K::Down(MouseButton::Left), P::HelpButton, _) => {
            (H::Nothing, "a_click_opens_turns_and_closes_the_help")
        }
        (K::Down(MouseButton::Left), P::PreviewButton | P::CloseButton, _) => {
            (H::Nothing, "a_click_previews_and_a_click_closes")
        }
        (K::Down(MouseButton::Left), P::DownloadButton, _) => {
            (H::Nothing, "a_click_on_the_button_opens_the_sheet")
        }
        (K::Down(MouseButton::Left), P::BackButton, _) => (H::Nothing, "a_click_on_back_goes_back"),
        (K::Down(MouseButton::Left), P::Answer, _) => {
            (H::Nothing, "a_click_on_the_questions_words_answers_it")
        }
        (K::Up(MouseButton::Left), P::PressedMark, H::Pressed) => {
            (H::Nothing, "a_click_in_the_mark_column_marks_the_row")
        }
        (K::Down(MouseButton::Left), P::Pressed | P::PressedMark | P::OtherCell, _) => {
            (H::Pressed, "a_click_selects_the_row_and_focuses_its_pane")
        }
        (K::Down(MouseButton::Left), P::TextBox, _) => {
            (H::Nothing, "a_press_on_a_text_box_focuses_it")
        }
        (K::Down(MouseButton::Left), _, _) => {
            (H::Nothing, "a_press_elsewhere_drops_the_text_selection")
        }
        (K::Drag(MouseButton::Left) | K::Up(MouseButton::Left), _, H::Nothing | H::Copied)
        | (K::Drag(MouseButton::Left), P::Pressed | P::PressedMark, H::Pressed) => {
            (held, "a_drag_or_release_without_a_press_does_nothing")
        }
        (K::Up(MouseButton::Left), P::Pressed, H::Pressed) => {
            (H::Nothing, "a_click_selects_the_row_and_focuses_its_pane")
        }
        (K::Drag(MouseButton::Left), _, H::Pressed | H::Dragging) => {
            (H::Dragging, "a_drag_selects_and_the_release_copies_it")
        }
        (K::Up(MouseButton::Left), _, H::Pressed | H::Dragging) => {
            (H::Copied, "a_drag_selects_and_the_release_copies_it")
        }
        (K::ScrollUp | K::ScrollDown, P::PaneMoves, _) => {
            (H::Nothing, "the_wheel_scrolls_the_pane_under_the_pointer")
        }
        (K::ScrollUp | K::ScrollDown, P::PaneAtEnd, _) => {
            (held, "a_selection_lasts_while_its_lines_stay_put")
        }
        (K::ScrollUp | K::ScrollDown, _, _) => {
            (held, "the_wheel_scrolls_the_pane_under_the_pointer")
        }
        (
            K::Down(MouseButton::Right | MouseButton::Middle)
            | K::Drag(MouseButton::Right | MouseButton::Middle)
            | K::Up(MouseButton::Right | MouseButton::Middle)
            | K::Moved
            | K::ScrollLeft
            | K::ScrollRight,
            _,
            _,
        ) => (held, "other_mouse_events_change_nothing"),
    }
}

/// Every cell of the table, driven: it leaves the state the table says, no
/// query and no phase changes, and the test it names is in this file.
#[tokio::test(start_paused = true)]
async fn mouse_table_is_exhaustive() {
    use MouseEventKind as K;
    let mut kinds = vec![
        K::Moved,
        K::ScrollUp,
        K::ScrollDown,
        K::ScrollLeft,
        K::ScrollRight,
    ];
    for button in [MouseButton::Left, MouseButton::Right, MouseButton::Middle] {
        kinds.extend([K::Down(button), K::Drag(button), K::Up(button)]);
    }
    let (mut h, fake) = everything().await;
    let requests = fake.requests().len();
    let mut cells = 0;
    for kind in kinds {
        for &place in places(kind) {
            for held in HELD {
                let covered = [
                    Place::UnderSheet,
                    Place::CloseButton,
                    Place::UnderLook,
                    Place::UnderHelp,
                ];
                if covered.contains(&place) && held != Held::Nothing {
                    continue;
                }
                let case = format!("{kind:?} {place:?} {held:?}");
                // The results are where the wheel can move them that way,
                // or can't.
                h.focus_on(Focus::Results).await;
                let end = match (kind, place) {
                    (K::ScrollUp, Place::PaneMoves) | (K::ScrollDown, Place::PaneAtEnd) => {
                        KeyCode::End
                    }
                    _ => KeyCode::Home,
                };
                h.press(end).await;
                let mark = (1, RESULTS_TOP);
                if place == Place::PressedMark && held == Held::Pressed {
                    h.mouse(LEFT_DOWN, mark).await;
                } else {
                    if place == Place::Answer {
                        h.mark("k/00").await;
                    }
                    h.hold(held).await;
                }
                if place == Place::UnderSheet {
                    h.press(KeyCode::Char('d')).await;
                    assert!(h.app().sheet().is_some());
                }
                if matches!(place, Place::CloseButton | Place::UnderLook) {
                    h.class(KeyClass::P).await;
                    assert!(h.app().look().is_some());
                }
                if place == Place::UnderHelp {
                    h.class(KeyClass::F1).await;
                    assert!(h.app().help().is_some());
                }
                let at = match place {
                    Place::Answer => {
                        h.feed(driver::Input::Click(Target::Back));
                        let status = h.status();
                        let before = status.find("n: stay").unwrap();
                        let column = status[..before].chars().count();
                        (u16::try_from(column).unwrap(), HEIGHT - 3)
                    }
                    Place::Pressed | Place::UnderSheet | Place::UnderLook | Place::UnderHelp => {
                        (KEY_LEFT, RESULTS_TOP)
                    }
                    Place::HelpButton => (column_of(&h.screen(), 0, "Help: ?"), 0),
                    Place::PreviewButton => (PREVIEW.start, PREVIEW_ROW),
                    Place::CloseButton => (CLOSE.start, RESULTS_TOP - 1),
                    Place::PressedMark => mark,
                    Place::OtherCell | Place::PaneMoves | Place::PaneAtEnd => {
                        (KEY_LEFT + 2, RESULTS_TOP)
                    }
                    Place::Elsewhere | Place::NotAPane => (5, HEIGHT - 2),
                    Place::TextBox => (5, 1),
                    Place::DownloadButton => (WIDTH - 5, 1),
                    Place::BackButton => BACK_AT,
                };
                let flow = h.mouse(kind, at).await;
                let (want, test) = mouse_row(kind, place, held);
                assert_eq!(h.held(), want.name(), "{case}");
                let copies = want == Held::Copied && held != Held::Copied;
                match flow {
                    Flow::Continue => assert!(!copies && place != Place::BackButton, "{case}"),
                    Flow::Copy { .. } => assert!(copies, "{case}"),
                    Flow::Back(_) => assert_eq!(place, Place::BackButton, "{case}"),
                    Flow::Quit => panic!("{case}"),
                }
                let tests = [
                    include_str!("mouse.rs"),
                    include_str!("marks.rs"),
                    include_str!("help.rs"),
                ];
                assert!(
                    tests
                        .iter()
                        .any(|file| file.contains(&format!("async fn {test}()"))),
                    "{case}: no test {test}"
                );
                let opens = matches!(place, Place::DownloadButton | Place::UnderSheet);
                assert_eq!(h.app().sheet().is_some(), opens, "{case}");
                let looks = matches!(place, Place::PreviewButton | Place::UnderLook);
                assert_eq!(h.app().look().is_some(), looks, "{case}");
                let helps = matches!(place, Place::HelpButton | Place::UnderHelp);
                assert_eq!(h.app().help().is_some(), helps, "{case}");
                if opens || looks || helps {
                    h.press(KeyCode::Esc).await;
                }
                // The next one is a press of its own.
                tokio::time::advance(DOUBLE_CLICK).await;
                if place == Place::Answer {
                    assert_eq!(h.app().view().asked(), None, "{case}");
                    h.focus_on(Focus::Results).await;
                    h.select_row("k/00").await;
                    h.press(KeyCode::Char(' ')).await;
                    assert!(h.marked().is_empty(), "{case}");
                }
                cells += 1;
            }
        }
    }
    assert!(cells > 0);
    assert_eq!(fake.requests().len(), requests);

    // Row 26a in every phase.
    for kind in PHASES {
        let (mut p, _release) = Harness::in_phase(kind).await;
        for event in [LEFT_DOWN, LEFT_DRAG, LEFT_UP, K::ScrollDown, K::Moved] {
            p.mouse(event, (KEY_LEFT, RESULTS_TOP)).await;
        }
        assert_eq!(phase(&p), format!("{kind:?}"));
        assert!(!p.app().view().typing(), "{kind:?}");
    }
}
