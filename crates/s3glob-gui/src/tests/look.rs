//! A preview in the window (ARCHITECTURE.md § TUI § Previewing a file). What is
//! fetched, what is made of it and what a key does are the core's to test; here it
//! is what is drawn, that the text area gets none of the app's keys, and that
//! nothing stays.

use gpui::{Modifiers, MouseButton, MouseDownEvent, MouseUpEvent, point};
use image::ImageEncoder as _;
use s3glob::app::driver::Question;
use s3glob::app::look::fake::{Reply, Then, cut_tar};
use s3glob::app::look::offers;
use s3glob::app::scroll::Move;

use super::*;

const LEFT: MouseButton = MouseButton::Left;

impl<S: PageSource + 'static> Harness<S> {
    fn answers(&mut self, key: &str, bytes: impl Into<Vec<u8>>) {
        self.fixture.s3.objects.put_bytes(key, bytes);
    }

    async fn looked(&mut self) {
        self.step_until(|h| h.app().look().is_some_and(|look| !look.is_fetching()))
            .await;
    }

    /// Preview the row of `key`, and wait for its answer.
    async fn look_at(&mut self, key: &str) {
        self.focus_on(Focus::Results).await;
        self.select_row(key).await;
        self.strike("ctrl-l");
        self.looked().await;
    }

    fn preview(&mut self) -> Vec<String> {
        self.pane("preview-pane")
    }

    /// How far the text is scrolled, in rows, and how many there are.
    fn scrolled(&mut self) -> (f64, f64) {
        self.act(|cx, screen| {
            screen.read_with(cx, |screen, cx| {
                let (at, rows, can_be_edited) = screen.preview().text().unwrap().drawn(cx);
                // An input method would reach it past the page.
                assert!(!can_be_edited);
                (at, rows)
            })
        })
    }

    fn clipboard(&mut self) -> Option<String> {
        self.act(|cx, _| cx.read_from_clipboard()?.text())
    }
}

/// Two files and a common prefix, listed, with the keys in the results.
async fn listed() -> Harness<FakeKeyspace> {
    let mut h = Harness::listing(&["d/a", "d/b", "d/c/x"], "d/*").await;
    h.focus_on(Focus::Results).await;
    h
}

const SAID: &str = "2026-01-02T03:04:06Z";

/// By the key and by the mouse, and closed by each.
#[tokio::test(start_paused = true)]
async fn a_preview_takes_the_place_of_the_lists() {
    let mut h = listed().await;
    h.answers("d/a", "one\ntwo\n");
    h.mark("d/a").await;
    h.press(KeyCode::Home).await;
    let lists = h.lines();
    for by_mouse in [false, true] {
        if by_mouse {
            h.click("look");
        } else {
            h.strike("ctrl-l");
        }
        let reading = h.preview();
        assert_eq!(reading[..3], ["d/a", "1 marked · 0 B", "(Close)"]);
        assert!(reading[3].ends_with(" · reading"), "{reading:?}");
        h.looked().await;
        let shown = h.lines();
        let mut want = vec!["(Back)", "Pattern", "[s3://bkt/d/*]", "(Download)", "d/a"];
        let heading = format!("8 B · {SAID}");
        want.extend(["1 marked · 0 B", "(Close)", &heading, "one", "two"]);
        assert_eq!(shown[..want.len()], want);
        assert!(shown.last().unwrap().ends_with("Esc: back"), "{shown:?}");
        assert_eq!(h.see().focused(), "preview-pane");
        // Back is under the cover, and says so.
        assert!(!h.see().acts("back"));
        h.click("back");
        assert_eq!(h.lines(), shown);
        if by_mouse {
            h.click("close-look");
        } else {
            h.strike("escape");
        }
        assert_eq!(h.lines(), lists, "by mouse: {by_mouse}");
        assert_eq!(h.see().focused(), "results");
        assert!(h.see().acts("back"));
    }
    assert_eq!(h.fixture.s3.objects.gets().len(), 2);

    // The button is off where the key does nothing, and stays where it is.
    let at = h.at("look");
    let shown = [
        Focus::Pattern,
        Focus::Download,
        Focus::Results,
        Focus::History,
    ];
    for focus in shown {
        h.focus_on(focus).await;
        assert_eq!(h.at("look"), at);
        assert_eq!(h.see().acts("look"), focus == Focus::Results);
        let hints = h.lines().pop().unwrap();
        assert_eq!(hints.contains("Ctrl-L: preview"), focus == Focus::Results);
        h.click("look");
        assert_eq!(h.app().look().is_some(), focus == Focus::Results);
        h.strike("escape");
    }
}

/// An archive shows no less than its heading, and the hints name each key while it does
/// something. ARCHITECTURE.md: V21, V22 and V25.
#[tokio::test(start_paused = true)]
async fn the_hints_name_what_a_preview_offers() {
    let mut h = listed().await;
    let hints = |h: &mut Harness<_>| h.lines().pop().unwrap();
    h.fixture
        .s3
        .objects
        .put("d/a", cut_tar(100_000, Then::Breaks));
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    let shown = h.preview();
    assert!(shown[2].contains("tar · the first 65 files"), "{shown:?}");
    let offered = "Ctrl-R: list all (308.22 kB) · d: download · Esc: back";
    assert!(hints(&mut h).ends_with(offered), "{}", hints(&mut h));

    h.fixture
        .s3
        .objects
        .put("d/a", cut_tar(100_000, Then::Waits));
    h.strike("ctrl-r");
    assert_eq!(h.preview()[1], "(Stop)");
    assert!(hints(&mut h).ends_with("scroll · Esc: stop"));
    h.click("close-look");
    assert_eq!(h.preview()[1], "(Close)");
    assert!(hints(&mut h).ends_with(offered));

    h.strike("d");
    assert!(h.app().look().is_none() && h.app().sheet().is_some());
}

/// The rest of a double click on Close is not for what was under it.
#[tokio::test(start_paused = true)]
async fn a_double_click_on_close_does_nothing_more() {
    let mut h = listed().await;
    h.answers("d/a", "one");
    h.look_at("d/a").await;
    let press = |cx: &mut VisualTestContext, at, click_count| {
        let modifiers = Modifiers::none();
        cx.simulate_event(MouseDownEvent {
            position: at,
            modifiers,
            button: LEFT,
            click_count,
            first_mouse: false,
        });
        cx.simulate_event(MouseUpEvent {
            position: at,
            modifiers,
            button: LEFT,
            click_count,
        });
    };
    let at = h.at("close-look").center();
    // What would be under it.
    let row = {
        h.strike("escape");
        let row = h.at("result-1").center();
        h.look_at("d/a").await;
        row
    };
    h.act(|cx, _| {
        press(cx, at, 1);
        press(cx, row, 2);
    });
    assert!(h.app().look().is_none());
    assert_eq!(h.selected_file(), 0);
    h.act(|cx, _| press(cx, row, 1));
    assert_eq!(h.selected_file(), 1);
}

/// A press in the text gives it the platform's focus, and still each key is the
/// app's: none types, none opens the library's search, and Esc closes at once.
#[tokio::test(start_paused = true)]
async fn the_text_takes_no_key_and_no_edit() {
    let mut h = listed().await;
    h.answers("d/a", "one two\nthree");
    h.look_at("d/a").await;
    let before = h.preview();
    let at = h.at("preview-text");
    let place = |x: f32| at.origin + point(px(x), px(14.));
    h.act(|cx, _| {
        cx.simulate_click(place(30.), Modifiers::none());
        // With an edit's bindings, these would do something.
        cx.write_to_clipboard(gpui::ClipboardItem::new_string("pasted".to_owned()));
    });
    for stroke in [
        "x",
        "q",
        "enter",
        "tab",
        "backspace",
        "delete",
        "ctrl-v",
        "ctrl-x",
        "ctrl-f",
        "ctrl-h",
        "ctrl-z",
        "ctrl-l",
        "ctrl-o",
        "ctrl-k",
        "ctrl-a",
        "shift-insert",
        "menu",
    ] {
        h.strike(stroke);
        assert_eq!(h.preview(), before, "{stroke}");
    }
    h.act(|cx, _| {
        cx.simulate_input("type");
        cx.simulate_mouse_down(place(30.), MouseButton::Middle, Modifiers::none());
        cx.simulate_mouse_up(place(30.), MouseButton::Middle, Modifiers::none());
        cx.simulate_mouse_down(place(30.), MouseButton::Right, Modifiers::none());
        cx.simulate_mouse_up(place(30.), MouseButton::Right, Modifiers::none());
    });
    assert_eq!(h.preview(), before);
    assert!(!h.see().0.to_string().contains("MenuItem"));

    // Nothing is selected: nothing is copied, not the selected row's key either.
    h.strike("ctrl-c");
    assert_eq!(h.clipboard().as_deref(), Some("pasted"));
    // A triple click selects a line.
    h.act(|cx, _| {
        cx.simulate_event(MouseDownEvent {
            position: place(30.),
            modifiers: Modifiers::none(),
            button: LEFT,
            click_count: 3,
            first_mouse: false,
        });
        cx.simulate_mouse_up(place(30.), LEFT, Modifiers::none());
    });
    h.strike("ctrl-c");
    assert_eq!(h.clipboard().unwrap().trim_end(), "one two");
    h.strike("ctrl-/ ctrl-c");
    assert_eq!(h.clipboard().as_deref(), Some("one two\nthree"));
    // The same columns of both lines, from the last one up, and a caret.
    h.act(|cx, _| {
        let at = |x: f32, line: f32| at.origin + point(px(x), px(14. + 18. * line));
        let columns = Modifiers {
            alt: true,
            shift: true,
            ..Modifiers::none()
        };
        cx.simulate_mouse_down(at(0., 1.), LEFT, columns);
        cx.simulate_mouse_move(at(30., 0.), Some(LEFT), columns);
        cx.simulate_mouse_up(at(30., 0.), LEFT, columns);
        cx.simulate_click(at(300., 0.), Modifiers::alt());
    });
    h.strike("ctrl-c");
    assert_eq!(h.clipboard().as_deref(), Some("one\nthr"), "columns");

    h.strike("escape");
    assert!(h.app().look().is_none());
    // The results have the keys again.
    h.strike("down");
    assert_eq!(h.selected_file(), 1);
}

/// Over a preview, whose text has the platform's focus.
#[tokio::test(start_paused = true)]
async fn a_question_is_asked_and_answered_over_a_preview() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.answers("d/whole-1", "text");
    h.look_at("d/whole-1").await;
    let text = h.at("preview-text").center();
    h.act(|cx, _| cx.simulate_click(text, Modifiers::none()));
    let close = |h: &mut Harness<_>| h.act(|cx, _| assert!(!cx.simulate_close()));
    let asked = |h: &Harness<_>| h.app().view().asked();
    let quit = Some(Question::Quit(s3glob::app::driver::QuitBy::Window));
    for decline in ["n", "escape", "x"] {
        close(&mut h);
        assert_eq!(asked(&h), quit, "{decline}");
        // A press in the text answers nothing.
        h.act(|cx, _| cx.simulate_click(text, Modifiers::none()));
        assert_eq!(asked(&h), quit, "{decline}");
        h.strike(decline);
        assert_eq!(asked(&h), None, "{decline}");
        assert!(h.app().look().is_some(), "{decline}");
    }
    close(&mut h);
    tokio::time::advance(DOUBLE_CLICK).await;
    h.click("answer-no");
    assert_eq!((asked(&h), h.app().look().is_some()), (None, true));
    close(&mut h);
    h.strike("y");
    h.act(|cx, screen| screen.read_with(cx, |screen, _| assert!(screen.is_ending())));
}

#[tokio::test(start_paused = true)]
async fn the_keys_and_the_wheel_scroll_the_text() {
    let mut h = listed().await;
    let lines: Vec<String> = (0..500).map(|i| format!("line {i}")).collect();
    h.answers("d/a", lines.join("\n"));
    h.look_at("d/a").await;
    let near = |(at, _): (f64, f64), want: f64| assert!((at - want).abs() < 0.1, "{at} {want}");
    let height = h.at("preview-text").size.height;
    let page = f64::from((height / px(18.)).floor());
    assert!(page > 10.);
    near(h.scrolled(), 0.);
    h.strike("down down j up");
    near(h.scrolled(), 2.);
    h.strike("space");
    let (after, _) = h.scrolled();
    assert!((after - 2. - page).abs() < 2., "{after} {page}");
    h.strike("pageup");
    near(h.scrolled(), 2.);
    h.strike("home up");
    near(h.scrolled(), 0.);
    h.strike("end down pagedown");
    let (end, rows) = h.scrolled();
    assert!((rows - end - page).abs() < 2., "{end} of {rows}, {page}");
    // Two keys before the next frame.
    h.act(|cx, screen| {
        let preview = screen.read_with(cx, |screen, _| screen.preview().clone());
        cx.update(|_, cx| [Move::Up; 2].map(|step| preview.text().unwrap().scroll(step, cx)));
    });
    near(h.scrolled(), end - 2.);
    h.strike("home");
    let at = h.at("preview-text").center();
    h.wheel(at, 45.);
    near(h.scrolled(), 2.5);

    // Another file's starts at its top.
    h.strike("escape");
    h.answers("d/b", lines.join("\n"));
    h.look_at("d/b").await;
    near(h.scrolled(), 0.);
}

/// What is said in the place of a text, and a text that would hide something.
#[tokio::test(start_paused = true)]
async fn whatever_a_file_or_a_server_says_is_safe_to_draw() {
    let mut h = listed().await;
    let hostile = "a\u{1b}[31mb\u{202e}c\rd\u{e0041}\n\te\u{200b}\u{2028}";
    h.answers("d/a", hostile);
    h.look_at("d/a").await;
    let shown = h.preview()[3..].to_vec();
    assert_eq!(shown[0], "a\u{FFFD}[31mb\u{FFFD}c\u{FFFD}d\u{FFFD}");
    assert!(shown[1].starts_with("\te\u{FFFD}"), "{shown:?}");
    h.strike("escape");

    let refuses = Reply::Refuses {
        status: 403,
        says: Some(("AccessDenied", "no\u{202e}\u{200b} way")),
    };
    h.fixture.s3.objects.put("d/b", refuses);
    h.look_at("d/b").await;
    let shown = h.preview();
    assert!(shown[3].starts_with("not allowed to read it"), "{shown:?}");
    assert!(shown[4].contains("no\u{FFFD}\u{FFFD} way"), "{shown:?}");
    h.strike("escape");

    h.look_at("d/c/").await;
    assert!(h.preview()[2].starts_with("a prefix, not a file"));
}

fn png(width: u32, height: u32) -> Vec<u8> {
    let (mut bytes, color) = (Vec::new(), image::ExtendedColorType::L8);
    let grey = vec![90; (width * height) as usize];
    image::codecs::png::PngEncoder::new(&mut bytes)
        .write_image(&grey, width, height, color)
        .unwrap();
    bytes
}

#[tokio::test(start_paused = true)]
async fn an_image_shows_or_the_reason_why_not() {
    let mut h = listed().await;
    h.answers("d/a", png(40, 20));
    h.look_at("d/a").await;
    let len = png(40, 20).len();
    let heading = format!("{len} B · {SAID} · a PNG image");
    assert_eq!(h.preview(), ["d/a", "(Close)", &heading]);
    assert!(h.see().0.to_string().contains("The image"));
    // No key moves it, and there is nothing to copy.
    let before = h.lines();
    h.strike("down end ctrl-a ctrl-/ ctrl-c");
    assert_eq!(h.lines(), before);
    assert_eq!(h.clipboard(), None);
    h.strike("escape");

    // Its shape makes no room.
    for (width, height) in [(1500, 1400), (40, 2000), (2000, 40)] {
        h.answers("d/a", png(width, height));
        h.look_at("d/a").await;
        let (image, room) = (h.at("image"), h.at("preview-text"));
        assert!(image.bottom() <= room.bottom(), "{image:?} {room:?}");
        assert!(image.right() <= room.right(), "{image:?} {room:?}");
        h.strike("escape");
    }

    h.answers("d/b", b"\x89PNG\r\n\x1a\nno more".to_vec());
    h.look_at("d/b").await;
    assert!(h.preview()[2].ends_with("a PNG image: it can't be decoded"));
}

/// Looked at again and again, whichever way it is closed.
#[tokio::test(start_paused = true)]
async fn a_closed_preview_leaves_nothing_in_the_window() {
    let mut h = listed().await;
    h.answers("d/a", "x".repeat(64_000));
    let mut texts = Vec::new();
    h.answers("d/b", png(40, 20));
    for round in 0..8 {
        h.look_at(["d/a", "d/b"][round / 2 % 2]).await;
        h.lines();
        texts.push(h.act(|cx, screen| screen.read_with(cx, |it, _| it.preview().is_freed())));
        assert!(!texts[round]());
        if round % 2 == 0 {
            h.strike("escape");
        } else {
            h.click("close-look");
        }
        // gpui keeps what the last frame drew.
        h.lines();
        h.lines();
        assert!(texts.iter().all(|is_freed| is_freed()), "{round}");
    }
}
