//! Scrolling and clicks, by gpui's own mouse events. What a click or a new
//! position does to the state is the core's to test; here it is that each one
//! reaches the core as what is under the pointer, and that the lists and the
//! core stay where the other is.

use std::num::NonZeroUsize;

use gpui::{
    Modifiers, MouseButton, MouseDownEvent, MouseUpEvent, Point, ScrollDelta, ScrollEvent, point,
};
use proptest::prelude::*;
use s3glob::app::driver::{DOUBLE_CLICK, Held, Question, QuitBy, Selected, Target};
use s3glob::app::input::Pane;
use s3glob::app::scroll::Scroll;
use s3glob::glob_matcher::{PrefixLimit, PrefixResult};
use s3glob::proptest_support;

use s3glob::session::QueryEvent;

use super::*;
use crate::draw::items_in;
use crate::list::{Panes, Shape};
use crate::screen::{Part, Room};

const LEFT: MouseButton = MouseButton::Left;

impl<S: PageSource + 'static> Harness<S> {
    /// Where the element with this debug selector is, if it is drawn.
    pub(super) fn find(&mut self, selector: &str) -> Option<Bounds<Pixels>> {
        let selector: &'static str = selector.to_owned().leak();
        self.act(|cx, _| cx.debug_bounds(selector))
    }

    pub(super) fn at(&mut self, selector: &str) -> Bounds<Pixels> {
        self.find(selector)
            .unwrap_or_else(|| panic!("no {selector}"))
    }

    fn down(&mut self, at: Point<Pixels>, button: MouseButton) {
        self.act(|cx, _| cx.simulate_mouse_down(at, button, Modifiers::none()));
    }

    fn up(&mut self, at: Point<Pixels>, button: MouseButton) {
        self.act(|cx, _| cx.simulate_mouse_up(at, button, Modifiers::none()));
    }

    /// In one go, since a button is drawn only while the driver is in the window.
    pub(super) fn click_at(&mut self, at: Point<Pixels>) {
        self.act(|cx, _| cx.simulate_click(at, Modifiers::none()));
    }

    pub(super) fn click(&mut self, selector: &str) {
        let at = self.at(selector).center();
        self.click_at(at);
    }

    /// Scroll what is at `at` down by `by`.
    pub(super) fn wheel(&mut self, at: Point<Pixels>, by: f32) {
        let delta = ScrollDelta::Pixels(point(px(0.), px(-by)));
        self.act(|cx, _| {
            cx.simulate_event(ScrollEvent {
                position: at,
                delta,
                ..ScrollEvent::default()
            });
        });
    }

    /// A pane's first item and its selected one, in the core.
    fn scroll(&self, pane: Pane) -> (usize, usize) {
        let scroll = self.app().view().scroll(pane);
        (scroll.offset(), scroll.selected())
    }

    /// How far below the top of the results the row at `index` starts.
    fn row_top(&mut self, index: usize) -> f32 {
        let top = self.at(&format!("result-{index}")).top() - self.at("results-list").top();
        f32::from(top)
    }
}

/// `n` keys, `a/000` and on.
fn numbered(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("a/{i:03}")).collect()
}

async fn listing_of(n: usize) -> Harness<FakeKeyspace> {
    let keys = numbered(n);
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    Harness::listing(&keys, "a/*").await
}

/// Each control and row is what a click on it says it is, whatever has the
/// focus before.
#[tokio::test(start_paused = true)]
async fn a_click_is_on_what_is_under_the_pointer() {
    let mut h = Harness::listing(&["a/b", "a/c", "a/d"], "a/b").await;
    h.issue("a/*").await;
    // As if there had been more prefixes than the limit.
    let hit = PrefixLimit::at(NonZeroUsize::MIN, "*", 5);
    h.feed(Input::Query(QueryEvent::LimitReached(hit)));
    h.run_to_end().await;
    assert!(h.app().limit_box().is_some());
    for from in Focus::ALL {
        for (on, focus) in [
            ("pattern", Focus::Pattern),
            ("limit", Focus::Limit),
            ("result-1", Focus::Results),
            ("entry-1", Focus::History),
        ] {
            h.focus_on(from).await;
            h.click(on);
            assert_eq!(h.app().focus(), focus, "{on} from {from:?}");
        }
    }
    assert_eq!(h.scroll(Pane::Results).1, 1);
    assert_eq!(h.selected_glob().as_deref(), Some("a/b"));
    assert!(h.marked().is_empty());

    // A row goes on after its words, as far as the pane does.
    for (list, row) in [("results-list", "result-0"), ("history-list", "entry-1")] {
        let (list, row) = (h.at(list), h.at(row));
        assert_eq!((row.left(), row.right()), (list.left(), list.right()));
    }

    // The mark's column marks, and a click beside it doesn't.
    h.click("mark-0");
    assert_eq!((h.scroll(Pane::Results).1, h.marked()), (0, vec!["a/b"]));
    h.click("result-1");
    assert_eq!((h.scroll(Pane::Results).1, h.marked()), (1, vec!["a/b"]));

    // Pressed on a text box, not on its release. The others are clicked by
    // both.
    let (pattern, row) = (h.at("pattern").center(), h.at("result-0").center());
    h.down(pattern, LEFT);
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.up(pattern, LEFT);
    h.down(row, LEFT);
    assert_eq!(h.app().focus(), Focus::Pattern);
    h.up(pattern, LEFT);
    assert_eq!(h.app().focus(), Focus::Pattern, "released elsewhere");
    // The other buttons do nothing.
    h.down(row, MouseButton::Right);
    h.up(row, MouseButton::Right);
    h.down(pattern, MouseButton::Middle);
    assert_eq!(h.scroll(Pane::Results).1, 1);
    assert_eq!(h.app().focus(), Focus::Pattern);

    h.click("download");
    assert!(h.app().sheet().is_some());
}

/// Any press of the left button takes a question away, before what it is on
/// acts.
#[tokio::test(start_paused = true)]
async fn a_press_anywhere_withdraws_a_question() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    for on in ["pattern", "entry-0", "status"] {
        h.focus_on(Focus::Results).await;
        h.press(KeyCode::Char('q')).await;
        assert!(h.app().view().asked().is_some());
        let at = h.at(on).center();
        h.down(at, MouseButton::Right);
        assert!(h.app().view().asked().is_some(), "{on}");
        if on == "pattern" {
            // Its menu, which would take the next press.
            h.press(KeyCode::Esc).await;
            assert!(h.app().view().asked().is_some());
        }
        h.down(at, LEFT);
        assert!(h.app().view().asked().is_none(), "{on}");
        h.up(at, LEFT);
    }
}

/// Each of the questions, over the sheet too, answered by the mouse alone. A press
/// on an answer that is let go elsewhere is none, and the keys stay where they were.
#[tokio::test(start_paused = true)]
async fn each_question_is_answered_by_its_buttons() {
    type Ask = fn(&mut Harness<FakeKeyspace>);
    let close: Ask = |h| h.act(|cx, _| assert!(!cx.simulate_close()));
    let q: Ask = |h| h.act(|cx, _| press(cx, KeyCode::Char('q')));
    let esc: Ask = |h| h.act(|cx, _| press(cx, KeyCode::Esc));
    let back: Ask = |h| h.click("back");
    let quit = ["Stop and quit", "Keep going"];
    for (question, ask, sheet, buttons) in [
        (Question::Quit(QuitBy::Window), close, false, quit),
        (Question::Quit(QuitBy::Window), close, true, quit),
        (Question::Quit(QuitBy::Key), q, false, quit),
        (
            Question::ClearMarks,
            esc,
            false,
            ["Clear marks", "Keep marks"],
        ),
        (Question::Leave, back, false, ["Go back", "Stay"]),
    ] {
        let name = format!("{question:?}, sheet: {sheet}");
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        h.mark("d/whole-1").await;
        if sheet {
            h.press(KeyCode::Char('d')).await;
        }
        let viewport =
            |h: &mut Harness<_>| h.act(|cx, screen| screen.read_with(cx, |it, _| it.viewport()));
        let state = |h: &mut Harness<_>| {
            let focused = h.see().focused().to_owned();
            let asked = h.app().view().asked();
            (asked, h.app().sheet().is_some(), h.marked().len(), focused)
        };
        let before = (viewport(&mut h), state(&mut h));
        assert!(h.find("answer-yes").is_none());

        ask(&mut h);
        let up = (Some(question), sheet, 1, before.1.3.clone());
        assert_eq!(state(&mut h), up, "{name}");
        assert_eq!(viewport(&mut h), before.0, "{name}: nothing moves");
        let words = h.lines().join("\n");
        for button in buttons {
            assert!(words.contains(button), "{name}: {words}");
        }
        let (yes, no) = (h.at("answer-yes").center(), h.at("answer-no").center());
        // The rest of a double click.
        h.click("answer-yes");
        assert_eq!(state(&mut h), up, "{name}: too soon");
        tokio::time::advance(DOUBLE_CLICK).await;
        h.act(|cx, _| {
            cx.simulate_mouse_down(yes, LEFT, Modifiers::none());
            cx.simulate_mouse_up(no, LEFT, Modifiers::none());
        });
        assert_eq!(state(&mut h), up, "{name}: let go elsewhere");
        h.click("answer-no");
        assert_eq!(state(&mut h), before.1, "{name}: declined");
        assert!(h.find("answer-yes").is_none());

        ask(&mut h);
        tokio::time::advance(DOUBLE_CLICK).await;
        h.click("answer-yes");
        for _ in 0..50 {
            tokio::time::advance(Duration::from_millis(100)).await;
            h.cx.run_until_parked();
        }
        let ended = (h.exits.all().len(), h.back.all());
        let want = match question {
            Question::Quit(_) => (1, vec![]),
            Question::ClearMarks => (0, vec![]),
            Question::Leave => (0, vec!["bkt/d/*".to_owned()]),
        };
        assert_eq!(ended, want, "{name}: agreed to");
        if question == Question::ClearMarks {
            assert_eq!(state(&mut h).2, 0, "{name}: agreed to");
        }
    }
}

/// Another item has taken its place between the press and the release.
#[tokio::test(start_paused = true)]
async fn a_click_is_lost_when_another_item_is_there_at_its_release() {
    let mut h = Harness::listing(&["a/b", "a/c"], "a/*").await;
    for moved in [true, false] {
        h.focus_on(Focus::Pattern).await;
        h.press(KeyCode::Backspace).await;
        let at = h.at("entry-0").center();
        // All in one go: between steps the harness has an idle driver in the
        // window, which draws no items and so forgets the press.
        h.act(|cx, screen| {
            cx.simulate_mouse_down(at, LEFT, Modifiers::none());
            if moved {
                let key = Key::new(KeyCode::Enter, s3glob::app::key::Modifiers::NONE);
                let selected = Selected::Nothing;
                cx.update(|window, cx| {
                    screen.update(cx, |screen, cx| {
                        screen.send(
                            Input::Key {
                                key,
                                held: Held::No,
                                selected,
                            },
                            window,
                            cx,
                        );
                    });
                });
            }
            cx.simulate_mouse_up(at, LEFT, Modifiers::none());
        });
        let focus = h.app().focus();
        assert_eq!(focus == Focus::History, !moved, "{focus:?}");
    }
}

/// The wheel moves the list by pixels, the core hears which row is first, and
/// the selected row stays the selected one.
#[tokio::test(start_paused = true)]
async fn the_wheel_moves_the_window_and_not_the_selection() {
    let mut h = listing_of(200).await;
    h.focus_on(Focus::Results).await;
    let middle = h.at("results-list").center();
    h.wheel(middle, 30.);
    assert_eq!(h.scroll(Pane::Results), (2, 0));
    assert!((h.row_top(2) - 14.).abs() < 0.01, "{}", h.row_top(2));
    // Not over a list.
    let title = h.at("pattern").center();
    h.wheel(title, 300.);
    assert_eq!(h.scroll(Pane::Results), (2, 0));

    // A key that acts on the row only shows it.
    h.press(KeyCode::Char(' ')).await;
    assert!(h.marked().is_empty());
    assert_eq!(h.scroll(Pane::Results), (0, 0));
    assert!(h.row_top(0).abs() < 0.01);
    h.press(KeyCode::Char(' ')).await;
    assert_eq!(h.marked(), ["a/000"]);

    // The last row is reached, by the wheel as by End.
    h.wheel(middle, 1e6);
    let (first, _) = h.scroll(Pane::Results);
    let ends = h.at("result-199").bottom();
    assert!((ends - h.at("results-list").bottom()).abs() < px(0.01));
    h.press(KeyCode::Home).await;
    h.press(KeyCode::End).await;
    assert_eq!(h.scroll(Pane::Results), (first, 199));
    assert_eq!(h.at("result-199").bottom(), ends);
}

/// A key that acts on the selected row only shows it while an edge cuts it off.
/// What nobody did, or a key that is about something else, moves nothing.
#[tokio::test(start_paused = true)]
async fn a_key_shows_a_cut_row_before_it_acts() {
    // The list starts 44 px down, so rows 2 to 20 are in view. Then 1.5 px are
    // left of the last, or 2 px are cut off the first.
    for (index, by, bottom) in [(20, -20.5, 418. + 20.5), (2, 2., 20.)] {
        let mut h = listing_of(200).await;
        let around = 600. - f32::from(resized(&mut h, 600.));
        assert_eq!(resized(&mut h, around + 418.), px(418.));
        let pane = h.at("results-list");
        h.wheel(pane.center(), 44.);
        let row = format!("result-{index}");
        h.click(&row);
        h.wheel(pane.center(), by);
        let cut = h.at(&row);
        assert_eq!(cut.bottom() - pane.top(), px(bottom), "{row}");
        h.feed(Input::Tick);
        h.feed(Input::Progress);
        h.press(KeyCode::Esc).await;
        assert_eq!(h.at(&row), cut, "{row}");

        h.press(KeyCode::Char(' ')).await;
        assert!(h.marked().is_empty(), "{row} was marked while cut");
        let shown = h.at(&row);
        assert!(shown.top() >= pane.top() && shown.bottom() <= pane.bottom());
        h.press(KeyCode::Char(' ')).await;
        assert_eq!(h.marked(), [format!("a/{index:03}")]);
    }
}

/// Whatever chooses a row shows it.
#[tokio::test(start_paused = true)]
async fn a_click_on_a_cut_row_shows_all_of_it() {
    let mut h = listing_of(200).await;
    let pane = h.at("results-list");
    h.wheel(pane.center(), 30.);
    assert!(h.row_top(1) < 0.);
    h.click_at(pane.origin + point(px(60.), px(2.)));
    assert_eq!(h.scroll(Pane::Results), (1, 1));
    assert!(h.row_top(1).abs() < 0.01);
}

/// As in the results. `x` would cancel a download.
#[tokio::test(start_paused = true)]
async fn a_key_shows_a_cut_entry_before_it_acts() {
    for key in [KeyCode::Enter, KeyCode::Char('r'), KeyCode::Char('x')] {
        // How far the list is scrolled: the entry's foot is cut, or its head.
        for top in [10., 90.] {
            let dir = TempDir::new().unwrap();
            let mut h = Harness::half_saved(dir.path()).await;
            let glob = h.app().pattern().value().to_owned();
            for other in ["d/w*", "d/h*", "d/wh*", &glob, "d/he*", "d/who*"] {
                h.search(other).await;
            }
            // Room for two and a half entries.
            let around = 600. - f32::from(resized(&mut h, 600.));
            resized(&mut h, around + 105.);
            let pane = h.at("history-list");
            h.wheel(pane.center(), -1e6);
            h.wheel(pane.center(), 60.);
            h.click("entry-2");
            assert_eq!(h.selected_glob().as_deref(), Some(glob.as_str()));
            h.wheel(pane.center(), -1e6);
            h.wheel(pane.center(), top);
            let cut = h.at("entry-2");
            assert!(cut.top() < pane.top() || cut.bottom() > pane.bottom());

            let state = |h: &Harness<_>| {
                let history = format!("{:?}", h.history());
                (h.app().focus(), history, h.app().view().live_downloads())
            };
            let before = state(&h);
            assert_eq!(before.2, 1);
            h.press(key).await;
            assert_eq!(state(&h), before, "{key:?} acted on a cut entry");
            let shown = h.at("entry-2");
            assert!(shown.top() >= pane.top() && shown.bottom() <= pane.bottom());
            h.press(key).await;
            if key == KeyCode::Char('x') {
                h.until_ended().await;
            }
            assert_ne!(state(&h), before, "{key:?}");
        }
    }
}

/// The window at this height; the height of its history's list.
fn resized<S: PageSource>(h: &mut Harness<S>, height: f32) -> Pixels {
    h.act(|cx, _| cx.simulate_resize(size(px(900.), px(height))));
    h.at("history-list").size.height
}

/// No row can be whole in it. What the core has shown counts as on screen until
/// something scrolls, or no key could ever act.
#[tokio::test(start_paused = true)]
async fn a_pane_lower_than_a_row_traps_nobody() {
    let mut h = listing_of(20).await;
    let around = 600. - f32::from(resized(&mut h, 600.));
    assert!(resized(&mut h, around + 15.) < px(22.));
    h.focus_on(Focus::Results).await;
    let space = KeyCode::Char(' ');
    // It marks the row, and goes on to the next.
    h.press(space).await;
    assert_eq!(h.marked(), ["a/000"], "nothing has scrolled");
    assert!(h.row_top(1).abs() < 0.01);
    let pane = h.at("results-list").center();
    h.wheel(pane, 30.);
    let left = h.row_top(2);
    assert!((left + 8.).abs() < 0.01, "{left}");
    h.feed(Input::Tick);
    assert_eq!(h.row_top(2).to_bits(), left.to_bits());
    h.press(space).await;
    assert_eq!(h.marked(), ["a/000"], "only shown");
    assert!(h.row_top(1).abs() < 0.01);
    h.press(space).await;
    assert_eq!(h.marked(), ["a/000", "a/001"]);
}

/// The list can't go as far as the core's first row until the rows are there.
/// Then it stays where it is, and so do a click and a move.
#[tokio::test(start_paused = true)]
async fn rows_that_arrive_leave_a_grown_pane_where_it_is() {
    let mut h = listing_of(3).await;
    h.issue("b/*").await;
    let feed = |h: &mut Harness<_>, range: std::ops::Range<usize>| {
        let rows = range.map(|i| PrefixResult::Prefix(format!("b/{i:03}")));
        h.feed(Input::Query(QueryEvent::Matches(rows.collect())));
    };
    feed(&mut h, 0..100);
    resized(&mut h, 500.);
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::End).await;
    resized(&mut h, 900.);
    let last = h.at("result-99");
    feed(&mut h, 100..200);
    assert_eq!(h.at("result-99"), last);
    h.click("result-80");
    assert_eq!(h.at("result-99"), last);
    h.press(KeyCode::Down).await;
    assert_eq!(h.scroll(Pane::Results).1, 81);
    assert_eq!(h.at("result-99"), last);
}

/// Another query's rows start at the top, though there are more of them.
#[tokio::test(start_paused = true)]
async fn a_longer_list_of_another_query_starts_at_the_top() {
    let mut h = listing_of(200).await;
    h.search("a/0*").await;
    let pane = h.at("results-list").center();
    h.wheel(pane, 330.);
    assert_eq!(h.scroll(Pane::Results), (15, 0));
    h.search("a/*").await;
    assert_eq!(h.scroll(Pane::Results), (0, 0));
    assert!(h.row_top(0).abs() < 0.01);
}

#[tokio::test(start_paused = true)]
async fn the_scrollbar_moves_the_window() {
    let mut h = listing_of(200).await;
    let list = h.at("results-list");
    let bar = |y: f32| point(list.right() - px(7.), list.top() + px(y));
    h.act(|cx, _| cx.simulate_mouse_move(bar(10.), None, Modifiers::none()));
    h.down(bar(10.), LEFT);
    h.act(|cx, _| cx.simulate_mouse_move(bar(60.), LEFT, Modifiers::none()));
    h.up(bar(60.), LEFT);
    let (first, selected) = h.scroll(Pane::Results);
    assert!(first > 5 && selected == 0, "{first} {selected}");
    let shown = h.row_top(first);
    assert!((-1. ..22.).contains(&shown), "{shown}");
    assert_eq!(h.app().focus(), Focus::Pattern, "no row was clicked");
}

/// The open sheet covers the rows, and the mouse does nothing anywhere.
#[tokio::test(start_paused = true)]
async fn the_mouse_does_nothing_under_an_open_sheet() {
    let dir = TempDir::new().unwrap();
    let mut h = listing_of(3).await;
    h.search("a/00*").await;
    h.search("a/*").await;
    h.search("a/0*").await;
    h.act(|cx, _| cx.simulate_resize(size(px(800.), px(270.))));
    h.destination(dir.path());
    let entries = h.at("history-list").center();
    h.wheel(entries, 40.);
    assert_eq!(h.scroll(Pane::History).0, 1, "the wheel works without it");

    h.open_sheet().await;
    let drawn = h.lines();
    let before = h.scroll(Pane::History);
    h.wheel(entries, 200.);
    let bar = point(h.at("history-list").right() - px(7.), entries.y);
    h.click_at(bar);
    h.click_at(entries);
    for on in ["pattern", "download", "plan", "back"] {
        h.click(on);
    }
    assert_eq!(h.lines(), drawn);
    assert_eq!(h.scroll(Pane::History), before);
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().focus(), Focus::Download);
    assert_eq!(h.scroll(Pane::History), before);

    // A wheel that comes before the first frame with the sheet in it, and so
    // before the cover.
    let entry = h.at("entry-2");
    h.act(|cx, screen| {
        cx.update(|window, cx| {
            screen.update(cx, |screen, cx| {
                let key = Key::new(KeyCode::Enter, s3glob::app::key::Modifiers::NONE);
                let selected = Selected::Nothing;
                screen.send(
                    Input::Key {
                        key,
                        held: Held::No,
                        selected,
                    },
                    window,
                    cx,
                );
            });
            let wheel = ScrollEvent {
                position: entries,
                delta: ScrollDelta::Pixels(point(px(0.), px(30.))),
                ..ScrollEvent::default()
            };
            window.dispatch_event(PlatformInput::Scroll(wheel), cx);
        });
    });
    assert!(h.app().sheet().is_some());
    assert_eq!(h.at("entry-2"), entry);
}

/// Only the rows in view are made, however many there are, and however far
/// down.
#[tokio::test(start_paused = true)]
async fn only_the_rows_in_view_are_drawn() {
    let keys: Vec<String> = (0..100_000).map(|i| format!("a/{i:06}")).collect();
    let rows = keys.iter().map(|key| PrefixResult::Prefix(key.clone()));
    let mut h = Harness::listing(&["a/b"], "a/*").await;
    h.search_finds("a/**", rows.collect()).await;
    let end = h.app().view().results_len() - 1;
    let pane = h.at("results-list");
    let fit = items_in(Pane::Results, pane.size.height, 2.);
    for (first, by) in [(0, 0.), (45_455, 1e6), (end + 1 - fit, 1e7)] {
        h.wheel(pane.center(), by);
        assert_eq!(h.scroll(Pane::Results).0, first);
        let drawn = h.pane("results").len() - 1;
        assert!((fit..=fit + 2).contains(&drawn), "{drawn} for {fit}");
    }
    assert!(h.find(&format!("result-{end}")).is_some());
}

/// gpui moves a list that is at its end when its pane grows, and at a scale
/// that isn't whole it rounds where the end is. Nobody scrolled it, so the core
/// keeps its position, and the same size gives the same view.
#[tokio::test(start_paused = true)]
async fn a_pane_that_grows_at_the_end_is_not_a_scroll() {
    for scale in [1., 1.25, 1.5] {
        for low in [600., 607., 613., 619.] {
            let mut h = listing_of(200).await;
            let resize = |h: &mut Harness<_>, height| {
                h.act(|cx, _| cx.simulate_resize(size(px(900.), px(height))));
            };
            h.act(|cx, _| cx.simulate_scale_factor_change(scale));
            resize(&mut h, low);
            h.focus_on(Focus::Results).await;
            h.press(KeyCode::End).await;
            let (before, top) = (h.scroll(Pane::Results), h.row_top(199));
            resize(&mut h, low + 200.);
            h.feed(Input::Tick);
            h.feed(Input::Tick);
            assert_eq!(h.scroll(Pane::Results), before, "{low} by {scale}");
            let list = h.at("results-list").bottom();
            assert!((h.at("result-199").bottom() - list).abs() < px(1.));
            resize(&mut h, low);
            assert_eq!(h.scroll(Pane::Results), before, "{low} by {scale}");
            assert!((h.row_top(199) - top).abs() < 0.05, "{low} by {scale}");
        }
    }
}

/// Closing the window has begun: a click may start nothing more.
#[tokio::test(start_paused = true)]
async fn the_mouse_does_nothing_once_the_app_ends() {
    let mut window = looped(pages_of_100(&["a/b"]), "a/*", None, Handle::current());
    let cx = &mut window.cx;
    wait_for_rows(cx, &window.screen, 1).await;
    let click = |cx: &mut VisualTestContext, on| {
        let at = cx.debug_bounds(on).unwrap().center();
        cx.simulate_click(at, Modifiers::none());
    };
    let focus = |cx: &mut VisualTestContext| {
        window
            .screen
            .read_with(cx, |screen, _| screen.driver().app().focus())
    };
    click(cx, "result-0");
    assert_eq!(focus(cx), Focus::Results);
    // The window stays until the end is reached, which takes the loop.
    let at = cx.debug_bounds("entry-0").unwrap().center();
    cx.update(|native, cx| {
        crate::page::close(&window.screen.downgrade(), native, cx);
        let (button, click_count, position) = (LEFT, 1, at);
        let down = MouseDownEvent {
            button,
            click_count,
            position,
            ..MouseDownEvent::default()
        };
        native.dispatch_event(PlatformInput::MouseDown(down), cx);
        let up = MouseUpEvent {
            button,
            click_count,
            position,
            ..MouseUpEvent::default()
        };
        native.dispatch_event(PlatformInput::MouseUp(up), cx);
        let focus = window.screen.read(cx).driver().app().focus();
        assert_eq!(focus, Focus::Results);
    });
}

async fn wait_for_rows(
    cx: &mut VisualTestContext,
    screen: &Entity<Screen<FakeKeyspace>>,
    rows: usize,
) {
    wait(cx, |cx| {
        screen.read_with(cx, |screen, _| {
            screen.driver().app().view().results_len() == rows
        })
    })
    .await;
}

// ---------------------------------------------------------------------
// The pixels and the core's items
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum Turn {
    Key(KeyCode),
    /// The wheel, a trackpad or the scrollbar.
    Wheel(f32),
    /// A click, this part of the way down the pane.
    Click(f32),
    /// The pane's new height.
    Height(f32),
    /// So many more rows arrive.
    Rows(usize),
    Tick,
}

/// Heights of a pane as a window gives them: whole pixels, and a row at least.
fn heights() -> impl Strategy<Value = f32> {
    (23u16..260).prop_map(f32::from)
}

fn turn() -> impl Strategy<Value = Turn> {
    let keys = prop::sample::select(vec![
        KeyCode::Up,
        KeyCode::Down,
        KeyCode::PageUp,
        KeyCode::PageDown,
        KeyCode::Home,
        KeyCode::End,
    ]);
    prop_oneof![
        5 => keys.prop_map(Turn::Key),
        3 => (-150f32..150.).prop_map(Turn::Wheel),
        1 => prop::sample::select(vec![-1e6f32, 1e6]).prop_map(Turn::Wheel),
        1 => (0f32..1.).prop_map(Turn::Click),
        2 => heights().prop_map(Turn::Height),
        2 => (1usize..30).prop_map(Turn::Rows),
        1 => Just(Turn::Tick),
    ]
}

/// `n` more rows of the running query.
fn arriving(n: usize) -> Input {
    let rows = (0..n).map(|i| PrefixResult::Prefix(format!("b/{i:03}")));
    Input::Query(QueryEvent::Matches(rows.collect()))
}

/// The results' list and the core, with no window between them.
struct Paired<'a> {
    driver: &'a mut Driver<FakeKeyspace>,
    panes: Panes,
    scale: f32,
}

impl<'a> Paired<'a> {
    /// A running query with `len` rows, the first one selected.
    fn new(driver: &'a mut Driver<FakeKeyspace>, scale: f32, height: f32, len: usize) -> Self {
        let panes = Panes::new(Room::new(scale));
        driver.apply(Input::Viewport(panes.room().viewport()));
        let mut paired = Paired {
            driver,
            panes,
            scale,
        };
        paired.send(Input::Click(Target::Pattern));
        paired.key(KeyCode::Enter);
        paired.send(arriving(len));
        paired.resize(height);
        paired.click(0);
        paired
    }

    fn scroll(&self) -> Scroll {
        self.driver.app().view().results_scroll()
    }

    fn shape(&self) -> Shape {
        let len = self.driver.app().view().results_len();
        self.panes.room().shape(Pane::Results, len)
    }

    fn top(&self) -> Pixels {
        let handle = self.panes.handle(Pane::Results);
        -handle.0.borrow().base_handle.offset().y
    }

    /// As gpui's list does, by itself.
    fn move_to(&self, top: Pixels, shape: Shape) {
        let to = point(px(0.), -shape.clamped(top));
        let handle = self.panes.handle(Pane::Results);
        handle.0.borrow().base_handle.set_offset(to);
    }

    fn send(&mut self, input: Input) {
        self.panes.apply(self.driver, input);
    }

    fn key(&mut self, code: KeyCode) {
        self.send(Input::Key {
            key: Key::new(code, s3glob::app::key::Modifiers::NONE),
            held: Held::No,
            selected: Selected::Nothing,
        });
    }

    fn click(&mut self, index: usize) {
        let row = self.driver.app().view().row_ref(Pane::Results, index);
        self.send(Input::Click(Target::Row(row.unwrap())));
    }

    fn resize(&mut self, height: f32) {
        let height = px(height);
        let shape = self.shape();
        self.move_to(self.top(), Shape { height, ..shape });
        let size = size(px(500.), height);
        self.panes
            .drew(self.driver, Part::Results, size, self.scale);
    }

    /// Whether all of the item is in view, or `None` for one that is so but for
    /// an edge of about a pixel.
    fn in_view(&self, index: usize) -> Option<bool> {
        let Shape { item, height, .. } = self.shape();
        let from = item * index - self.top();
        let out = (-from).max(from + item - height);
        if out < px(0.01) {
            Some(true)
        } else {
            (out > px(1.01)).then_some(false)
        }
    }

    fn take(&mut self, turn: Turn) -> Result<(), TestCaseError> {
        let (top, selected) = (self.top(), self.scroll().selected());
        let len = self.shape().len;
        match turn {
            // They leave the results for the pattern box.
            Turn::Key(KeyCode::Up | KeyCode::PageUp) if selected == 0 => return Ok(()),
            Turn::Key(code) => {
                self.key(code);
                if code == KeyCode::End {
                    prop_assert_eq!(self.scroll().selected(), len - 1);
                }
            }
            Turn::Wheel(by) => {
                self.move_to(top + px(by), self.shape());
                let to = self.top();
                self.panes.hear(self.driver);
                prop_assert_eq!(self.top(), to);
            }
            Turn::Click(at) => {
                let Shape { item, height, .. } = self.shape();
                #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let on = ((top + height * at) / item) as usize;
                if on < len {
                    self.click(on);
                    prop_assert_eq!(self.scroll().selected(), on);
                }
            }
            Turn::Height(to) => self.resize(to),
            Turn::Rows(n) => {
                self.send(arriving(n));
                prop_assert_eq!(self.shape().len, len + n);
            }
            Turn::Tick => self.send(Input::Tick),
        }
        match turn {
            Turn::Key(_) | Turn::Click(_) => {
                self.shows_the_selected()?;
                // No further than the row was from being in view.
                let Shape { item, height, .. } = self.shape();
                let from = item * self.scroll().selected() - top;
                let out = (-from).max(from + item - height).max(px(0.));
                let moved = (self.top() - top).abs();
                prop_assert!(moved < out + px(1.02), "{moved:?} for {out:?}");
            }
            Turn::Wheel(_) | Turn::Height(_) => {
                prop_assert_eq!(self.scroll().selected(), selected);
            }
            Turn::Rows(_) | Turn::Tick => {
                prop_assert_eq!(self.scroll().selected(), selected);
                prop_assert_eq!(self.top(), top, "nobody moved it");
            }
        }
        self.agree()?;
        let settled = self.top();
        self.send(Input::Other);
        // `Panes::hear` takes less than this for rounding.
        let moved = (self.top() - settled).abs();
        prop_assert!(moved < px(0.02), "a second input moved it by {moved:?}");
        Ok(())
    }

    fn shows_the_selected(&self) -> Result<(), TestCaseError> {
        let Shape { item, height, .. } = self.shape();
        let from = item * self.scroll().selected() - self.top();
        prop_assert!(!self.scroll().off_screen());
        prop_assert!(
            self.in_view(self.scroll().selected()) != Some(false),
            "{from:?} in {height:?}"
        );
        Ok(())
    }

    /// The selected row is on screen for the core just when all of it is in
    /// view, and the core's first item is the first whole one. At the list's end
    /// all the items from the core's first are in view, as they are while the
    /// list is an edge of a pixel short of it.
    fn agree(&self) -> Result<(), TestCaseError> {
        let (shape, top, scroll) = (self.shape(), self.top(), self.scroll());
        prop_assert_eq!(top, shape.clamped(top));
        if let Some(whole) = self.in_view(scroll.selected()) {
            prop_assert_eq!(!scroll.off_screen(), whole, "{:?} at {:?}", scroll, top);
        }
        let from = shape.item * scroll.offset() - top;
        let end =
            (scroll.offset() + items_in(Pane::Results, shape.height, self.scale)).min(shape.len);
        let starts = from > px(-1.01) && from < shape.item;
        let holds = from > px(-1.01) && self.in_view(end - 1) != Some(false);
        prop_assert!(starts || holds, "{:?} at {:?}", scroll, top);
        Ok(())
    }
}

/// A list and the core's `Scroll` agree in a pane of any height, at any scale:
/// a row is on screen only when all of it is in view, a second input moves
/// nothing, nor do rows that arrive, what a person chose is shown whole by the
/// least move, and the last row can be reached by scrolling and by End.
#[tokio::test(start_paused = true)]
async fn a_list_in_pixels_and_the_cores_items_agree() {
    let mut h = listing_of(1).await;
    h.issue("b/*").await;
    let driver = RefCell::new(h.driver_mut());
    proptest!(proptest_support::config(512), |(
        scale in prop::sample::select(vec![1f32, 1.25, 1.5, 2.]),
        height in heights(),
        len in prop::sample::select(vec![1usize, 9, 60]),
        turns in prop::collection::vec(turn(), 1..25),
    )| {
        let mut driver = driver.borrow_mut();
        let mut paired = Paired::new(&mut driver, scale, height, len);
        for turn in turns {
            paired.take(turn)?;
        }
        // Both ways to the last row.
        paired.resize(100.);
        for by in [Turn::Wheel(1e6), Turn::Key(KeyCode::End)] {
            paired.take(Turn::Key(KeyCode::Home))?;
            paired.take(by)?;
            let Shape { item, len, .. } = paired.shape();
            let last = item * len - paired.top();
            prop_assert!((last - px(100.).min(item * len)).abs() < px(0.01), "{:?}", last);
        }
    });
}
