//! A preview in the window (ARCHITECTURE.md § TUI § Previewing a file). What is
//! fetched, what is made of it and what a key does are the core's to test; here it
//! is what is drawn, that the text area gets none of the app's keys, and that
//! nothing stays.

use gpui::{Modifiers, MouseButton, MouseDownEvent, MouseUpEvent, point};
use image::ImageEncoder as _;
use s3glob::app::driver::Question;
use s3glob::app::look::fake::{Reply, Then, cut_tar, tar_header, tar_of};
use s3glob::app::look::offers;
use s3glob::app::scroll::Move;

use super::picture::{just_over, png_header};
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
        self.strike("p");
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
            h.strike("p");
        }
        let reading = h.preview();
        assert_eq!(reading[..3], ["d/a", "1 marked · 0 B", "(Close)"]);
        assert!(reading[3].ends_with(" · reading"), "{reading:?}");
        h.looked().await;
        let shown = h.lines();
        let mut want = vec![
            "(Back)",
            "Pattern",
            "(Help)",
            "[s3://bkt/d/*]",
            "(Download)",
            "d/a",
        ];
        let heading = format!("8 B · {SAID}");
        want.extend(["1 marked · 0 B", "(Close)", &heading]);
        want.extend(["(Download)", "one", "two"]);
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
        assert_eq!(hints.contains("p: preview"), focus == Focus::Results);
        h.click("look");
        assert_eq!(h.app().look().is_some(), focus == Focus::Results);
        h.strike("escape");
    }
}

/// By its buttons and in the hints, while it does something. ARCHITECTURE.md: V21, V22 and V25.
#[tokio::test(start_paused = true)]
async fn a_preview_says_what_it_offers() {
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
    let buttons = ["(List all (308.22 kB))", "(Download)"];
    assert_eq!(shown[3..5], buttons);

    h.fixture
        .s3
        .objects
        .put("d/a", cut_tar(100_000, Then::Waits));
    let place = h.at("close-look");
    // Just after it came, a click may be the rest of another.
    h.click("read-on");
    assert_eq!(h.preview()[1], "(Close)");
    for by_mouse in [false, true] {
        tokio::time::advance(DOUBLE_CLICK).await;
        if by_mouse {
            h.click("read-on");
        } else {
            h.strike("ctrl-r");
        }
        let shown = h.preview();
        assert_eq!(shown[1], "(Stop)", "by mouse: {by_mouse}");
        assert!(!shown.contains(&buttons[1].to_owned()), "{shown:?}");
        assert!(hints(&mut h).ends_with("scroll · Esc: stop"));
        assert_eq!(h.at("close-look").top_right(), place.top_right());
        h.click("close-look");
        assert_eq!(h.preview()[1], "(Close)");
        assert_eq!(h.preview()[3..5], buttons);
        assert!(hints(&mut h).ends_with(offered));
    }
    // One that was meant to stop it.
    h.click("close-look");
    assert!(h.app().look().is_some());

    let breaks = cut_tar(100_000, Then::Breaks);
    h.fixture.s3.objects.put("d/a", breaks);
    for by_mouse in [false, true] {
        if by_mouse {
            h.click("download-looked");
        } else {
            h.strike("d");
        }
        assert!(h.app().look().is_none() && h.app().sheet().is_some());
        h.strike("escape");
        h.look_at("d/a").await;
        h.step_until(|h| offers(h.app().look().unwrap()).download.is_some())
            .await;
    }
}

/// A tar of a file for each of `names`, of 0 bytes.
fn tar_with(names: &[&str]) -> Vec<u8> {
    let headers = names
        .iter()
        .map(|name| tar_header(name.as_bytes(), 0, b'0'));
    let mut tar = headers.collect::<Vec<_>>().concat();
    tar.resize(tar.len() + 1024, 0);
    tar
}

/// Only to be read: by the keys and the wheel, and nothing that the mouse does in it
/// changes what is drawn.
#[tokio::test(start_paused = true)]
async fn an_archive_shows_a_list_that_only_scrolls() {
    let mut h = listed().await;
    let long = format!("{}/the-end", "long".repeat(20));
    h.answers("d/a", tar_with(&["../up", "a\u{1b}[31m\nb\u{202e}", &long]));
    h.look_at("d/a").await;
    let shown = h.preview();
    let date = "2021-05-07T22:56:00Z";
    let want = [
        [date, "0 B", "../up"],
        [date, "0 B", "a\u{FFFD}[31m\u{FFFD}b\u{FFFD}"],
        [date, "0 B", &long],
    ];
    assert_eq!(shown[4..], want.concat(), "{shown:?}");
    let tree = h.see().0.to_string();
    for head in ["Date", "Size", "Name"] {
        assert!(tree.contains(&format!("\"label\":\"{head}\"")), "{head}");
    }
    h.strike("escape");

    h.answers("d/b", tar_of(3000));
    h.look_at("d/b").await;
    h.step_until(|h| offers(h.app().look().unwrap()).download.is_some())
        .await;
    let names = |h: &mut Harness<_>| -> Vec<String> {
        let shown = h.preview().into_iter();
        shown.filter(|line| line.starts_with("f/")).collect()
    };
    let height = h.at("entry-row-1").top() - h.at("entry-row-0").top();
    let page = ((h.at("entries").size.height - height) / height).floor() as usize;
    let first = |h: &mut Harness<_>, first: usize| {
        let names = names(h);
        assert_eq!(names[0], format!("f/{first}"));
        // Those in view, and one that is cut at each end.
        assert!(names.len() <= page + 2, "{} of {page}", names.len());
    };
    first(&mut h, 0);
    h.strike("down down j up");
    first(&mut h, 2);
    h.strike("space");
    first(&mut h, 2 + page);
    h.strike("pageup up home up");
    first(&mut h, 0);
    let at = h.at("entries").center();
    h.wheel(at, 45.);
    first(&mut h, 1);
    for keys in ["end", "down pagedown"] {
        h.strike(keys);
        assert_eq!(names(&mut h).last().unwrap(), "f/2999");
        let (last, list) = (h.at("entry-row-2999"), h.at("entries"));
        assert!((last.bottom() - list.bottom()).abs() < px(1.), "{last:?}");
    }

    let before = h.lines();
    h.act(|cx, screen| {
        for button in [LEFT, MouseButton::Middle, MouseButton::Right] {
            for click_count in [1, 2] {
                cx.simulate_event(MouseDownEvent {
                    position: at,
                    modifiers: Modifiers::none(),
                    button,
                    click_count,
                    first_mouse: false,
                });
                cx.simulate_mouse_up(at, button, Modifiers::none());
            }
        }
        screen.read_with(cx, |screen, cx| match screen.preview() {
            Preview::List(table) => assert_eq!(table.pointed_at(cx), None),
            Preview::Text(_) | Preview::Image(_) => panic!("no list"),
        });
    });
    // A click on the heads gives the table the platform's focus. The keys do the same.
    let list = h.at("entries");
    let focus = |h: &mut Harness<_>| h.see().0["gpui_focus"].to_string();
    let screen = focus(&mut h);
    h.click_at(point(list.center().x, list.top() + height / 2.));
    assert_ne!(focus(&mut h), screen);
    h.strike("enter ctrl-a ctrl-c left right shift-f10");
    assert_eq!(h.lines(), before);
    assert_eq!(h.clipboard(), None);
    let tree = h.see().0.to_string();
    assert!(!tree.contains("\"selected\":true") && !tree.contains("Menu"));
    // Esc closes at once, with the focus in the table.
    h.strike("escape");
    assert!(h.app().look().is_none());
    h.look_at("d/b").await;
    first(&mut h, 0);
}

/// While what was asked for is read, and once that breaks off.
#[tokio::test(start_paused = true)]
async fn a_list_that_grows_stays_where_it_is_scrolled_to() {
    let mut h = listed().await;
    let cut = |at, then| cut_tar(at, then);
    h.fixture.s3.objects.put("d/a", cut(100_000, Then::Breaks));
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    let entries = |h: &Harness<_>| h.app().look().unwrap().entries().unwrap().len();
    assert_eq!(entries(&h), 65);
    // The server's words are there beside the list.
    let said = h.at("trouble");
    assert!(said.bottom() <= h.at("entries").top(), "{said:?}");

    h.fixture.s3.objects.put("d/a", cut(250_000, Then::Waits));
    let at = h.at("entries").center();
    h.wheel(at, 100.);
    h.strike("ctrl-r");
    let top = |h: &mut Harness<_>| {
        h.act(|cx, screen| {
            screen.read_with(cx, |screen, cx| match screen.preview() {
                Preview::List(list) => list.top(cx),
                Preview::Text(_) | Preview::Image(_) => panic!("no list"),
            })
        })
    };
    assert_eq!(top(&mut h), px(100.));
    let (row, list) = (h.at("entry-row-10"), h.at("entries"));
    h.step_until(|h| entries(h) > 65).await;
    assert_eq!((top(&mut h), h.at("entry-row-10")), (px(100.), row));
    // From its end, too, which is no longer one.
    h.strike("end");
    let (end, before) = (top(&mut h), entries(&h));
    h.fixture.s3.objects.release.notify_one();
    h.step_until(|h| !h.app().look().unwrap().is_asked()).await;
    assert!(entries(&h) > before);
    // The buttons that are back have moved nothing.
    assert_eq!((top(&mut h), h.at("entries")), (end, list));
    h.strike("end");
    assert!(top(&mut h) > end);
}

/// Whatever the window's size, each is whole, in the pane, and over no other.
#[tokio::test(start_paused = true)]
async fn the_buttons_of_a_preview_lie_on_nothing() {
    let mut h = listed().await;
    h.fixture
        .s3
        .objects
        .put("d/a", cut_tar(100_000, Then::Breaks));
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    for (width, height) in [(1100., 700.), (800., 500.), (560., 500.), (380., 500.)] {
        h.act(|cx, _| cx.simulate_resize(size(px(width), px(height))));
        let pane = h.at("preview-pane");
        let parts = [
            "close-look",
            "heading",
            "read-on",
            "download-looked",
            "trouble",
            "entries",
        ];
        let places = parts.map(|part| (part, h.at(part)));
        for (i, (part, place)) in places.iter().enumerate() {
            let is_in = pane.contains(&place.origin) && place.right() <= pane.right();
            assert!(
                is_in && place.bottom() <= pane.bottom(),
                "{part} at {width}"
            );
            assert!(place.size.width > px(40.), "{part} at {width}");
            for (other, on) in &places[i + 1..] {
                assert!(!place.intersects(on), "{part} on {other} at {width}");
            }
        }
        // Wherever they are, "Download" is at the right, and "List all" isn't.
        let (read_on, download) = (h.at("read-on"), h.at("download-looked"));
        assert!(pane.right() - download.right() < px(20.), "at {width}");
        assert!(read_on.right() < download.left(), "at {width}");
        // The names have the rest of the width, but for the scrollbar's.
        if width >= 560. {
            let (name, list) = (h.at("entry-Name"), h.at("entries"));
            let rest = list.right() - name.right();
            assert!(rest > px(16.) && rest < px(40.), "{rest:?} at {width}");
        }
        // Three rows, below the heads.
        assert!(h.at("entries").size.height > px(120.), "at {width}");
    }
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
/// app's: none edits, none opens the library's search, and Esc closes at once.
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
        "p",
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
        cx.simulate_input("pq");
        cx.simulate_mouse_down(place(30.), MouseButton::Middle, Modifiers::none());
        cx.simulate_mouse_up(place(30.), MouseButton::Middle, Modifiers::none());
        cx.simulate_mouse_down(place(30.), MouseButton::Right, Modifiers::none());
        cx.simulate_mouse_up(place(30.), MouseButton::Right, Modifiers::none());
    });
    assert_eq!(h.preview(), before);
    assert!(!h.see().0.to_string().contains("MenuItem"));
    // Any other letter goes to the pattern box, once.
    let pattern = h.app().pattern().value().to_owned();
    h.strike("z");
    assert!(h.app().look().is_none());
    assert_eq!(h.app().pattern().value(), format!("{pattern}z"));
    h.strike("backspace");
    h.look_at("d/a").await;
    h.act(|cx, _| cx.simulate_click(place(30.), Modifiers::none()));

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
    for decline in ["n", "escape", "p"] {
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
    let shown = h.preview()[4..].to_vec();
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
    assert_eq!(h.preview(), ["d/a", "(Close)", &heading, "(Download)"]);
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

/// ARCHITECTURE.md: V22 and V19 of an image.
#[tokio::test(start_paused = true)]
async fn an_image_past_the_limits_shows_when_asked_for() {
    let mut h = listed().await;
    h.answers("d/a", just_over());
    h.look_at("d/a").await;
    let shown = h.preview();
    let words = "a PNG image: too large to decode: 50000008 × 1 pixels";
    assert!(shown[2].ends_with(words), "{shown:?}");
    assert!(shown[3].starts_with("(View anyway ("), "{shown:?}");
    tokio::time::advance(DOUBLE_CLICK).await;
    h.click("read-on");
    assert_eq!(h.preview()[1], "(Stop)");
    h.step_until(|h| !h.app().look().unwrap().is_asked()).await;
    let shown = h.preview();
    assert!(shown[2].ends_with(" · a PNG image"), "{shown:?}");
    assert_eq!(shown[3..], ["(Download)"]);
    assert!(h.at("image").size.width > px(100.));
    // Just after it was read, Esc may be meant to stop that.
    tokio::time::advance(Duration::from_secs(1)).await;
    h.strike("escape");

    let color = image::ExtendedColorType::L8;
    h.answers("d/b", png_header(200_000_001, 1, color));
    h.look_at("d/b").await;
    let shown = h.preview();
    let words = "too large to decode: 200000001 × 1 pixels";
    assert!(shown[2].ends_with(words), "{shown:?}");
    assert_eq!(shown[3..], ["(Download)"]);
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
