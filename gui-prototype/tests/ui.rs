//! The UI without a display. `cargo test --release -- --nocapture` also
//! prints frame times (`frame_times`) and writes a PNG (`screenshot`).

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gpui::{
    ClipboardItem, Entity, HeadlessAppContext, Modifiers, MouseButton, TestAppContext,
    VisualTestContext, point, px, size,
};
use gui_prototype::{Gui, generated, init, root, timed_draw};

fn open<'a>(
    core: Option<s3glob::gui_facade::Core>,
    rows: usize,
    cx: &'a mut TestAppContext,
) -> (Entity<Gui>, &'a mut VisualTestContext) {
    cx.update(init);
    let gui = Rc::new(RefCell::new(None));
    let made = gui.clone();
    let window = cx.add_window(move |window, cx| {
        let (gui, _) = root(core, generated(rows), window, cx);
        *made.borrow_mut() = Some(gui.clone());
        gpui_component::Root::new(gui, window, cx)
    });
    let gui = gui.borrow_mut().take().unwrap();
    let cx = VisualTestContext::from_window(window.into(), cx).into_mut();
    cx.update(|window, _| window.activate_window());
    cx.run_until_parked();
    (gui, cx)
}

fn text(gui: &Entity<Gui>, cx: &mut VisualTestContext) -> String {
    gui.read_with(cx, |gui, cx| gui.input.read(cx).value().to_string())
}

#[gpui::test]
fn typing_line_edits_and_clipboard(cx: &mut TestAppContext) {
    let (gui, cx) = open(None, 10, cx);
    cx.simulate_input("logs/foo bar/*.gz");
    assert_eq!(text(&gui, cx), "logs/foo bar/*.gz");
    cx.simulate_keystrokes("ctrl-w ctrl-w");
    eprintln!("after ctrl-w twice: {:?}", text(&gui, cx));
    cx.simulate_keystrokes("ctrl-u");
    assert_eq!(text(&gui, cx), "");
    cx.write_to_clipboard(ClipboardItem::new_string("a\nb".to_owned()));
    cx.simulate_keystrokes(if cfg!(target_os = "macos") {
        "cmd-v"
    } else {
        "ctrl-v"
    });
    eprintln!("a two-line paste becomes {:?}", text(&gui, cx));
}

#[gpui::test]
fn keys_and_clicks_move_the_selection(cx: &mut TestAppContext) {
    let (gui, cx) = open(None, 500_000, cx);
    let at = |cx: &mut VisualTestContext| gui.read_with(cx, |gui, _| gui.selected);
    cx.simulate_keystrokes("down");
    assert_eq!(at(cx), Some(0));
    cx.simulate_keystrokes("down down k end");
    assert_eq!(at(cx), Some(499_999));
    cx.simulate_keystrokes("home");
    let list = cx.debug_bounds("results").expect("the results are drawn");
    cx.simulate_click(
        list.origin + point(px(300.), px(22. * 4. + 5.)),
        Modifiers::none(),
    );
    assert_eq!(at(cx), Some(4));
    cx.simulate_keystrokes("enter");
    assert_eq!(
        text(&gui, cx),
        "logs/2026-01-05/region-4/host-004/part-000004.json.gz"
    );
}

#[gpui::test]
fn dragged_text_is_copied(cx: &mut TestAppContext) {
    let (_gui, cx) = open(None, 100, cx);
    let list = cx.debug_bounds("results").expect("the results are drawn");
    let row = |ix: f32, x: f32| list.origin + point(px(x), px(22. * ix + 11.));
    cx.simulate_mouse_down(row(2., 330.), MouseButton::Left, Modifiers::none());
    cx.simulate_mouse_move(row(3., 400.), MouseButton::Left, Modifiers::none());
    cx.simulate_mouse_move(row(4., 400.), MouseButton::Left, Modifiers::none());
    cx.simulate_mouse_up(row(4., 400.), MouseButton::Left, Modifiers::none());
    cx.simulate_keystrokes(if cfg!(target_os = "macos") {
        "cmd-c"
    } else {
        "ctrl-c"
    });
    let copied = cx.read_from_clipboard().and_then(|item| item.text());
    assert_eq!(copied.map(|text| text.lines().count()), Some(3));
}

/// Needs a bucket: `GUI_TEST_BUCKET` and the AWS variables of a fake S3.
/// The session's tokio threads wake a deterministic executor, so parking has
/// to be allowed and the wait is real time.
#[gpui::test]
async fn a_real_query_fills_the_list(cx: &mut TestAppContext) {
    let Ok(bucket) = std::env::var("GUI_TEST_BUCKET") else {
        eprintln!("skipped: no GUI_TEST_BUCKET");
        return;
    };
    cx.executor().allow_parking();
    let core = s3glob::gui_facade::Core::connect(&bucket).unwrap();
    let (gui, cx) = open(Some(core), 0, cx);
    cx.simulate_input("logs/*/host-1/*");
    cx.executor().advance_clock(Duration::from_millis(200));
    let start = Instant::now();
    loop {
        cx.run_until_parked();
        if gui.read_with(cx, |gui, _| gui.state == "complete") {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "no end after 5 s");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(gui.read_with(cx, |gui, _| gui.rows.len()), 2100);
}

/// Real text shaping, so frame times and pictures mean something.
fn headless() -> HeadlessAppContext {
    HeadlessAppContext::with_platform(
        Arc::new(gpui_renderer_wgpu::CosmicTextSystem::new(
            "DejaVu Sans Mono",
        )),
        Arc::new(()),
        gpui_platform::current_headless_renderer,
    )
}

#[test]
fn screenshot() {
    let mut cx = headless();
    cx.update(init);
    let window = cx
        .open_window(size(px(1000.), px(640.)), |window, cx| {
            root(None, generated(500_000), window, cx).1
        })
        .unwrap();
    cx.run_until_parked();
    match cx.capture_screenshot(window.into()) {
        Ok(image) => {
            let path = std::env::temp_dir().join("gui-prototype-headless.png");
            image.save(&path).unwrap();
            eprintln!("wrote {}", path.display());
        }
        Err(why) => eprintln!("no headless picture: {why:#}"),
    }
}

/// CPU time of one whole frame, without the GPU: render, layout, prepaint
/// and paint, for a list scrolled to a new place each time.
#[test]
fn frame_times() {
    for rows in [1_000, 500_000] {
        let mut cx = headless();
        cx.update(init);
        let window = cx
            .open_window(size(px(1000.), px(640.)), |window, cx| {
                root(None, generated(rows), window, cx).1
            })
            .unwrap();
        cx.run_until_parked();
        let mut times: Vec<Duration> = (0..400)
            .map(|frame: usize| {
                cx.update_window(window.into(), |view, window, cx| {
                    let root = view.downcast::<gpui_component::Root>().unwrap();
                    let gui = root.read(cx).view().clone().downcast::<Gui>().unwrap();
                    // A prime stride, so every frame shapes rows it has not
                    // drawn lately.
                    gui.update(cx, |gui, cx| gui.jump(frame * 7919 % rows, cx));
                    timed_draw(window, cx)
                })
                .unwrap()
            })
            .collect();
        times.drain(..20);
        times.sort();
        let at = |p: usize| times[times.len() * p / 100];
        eprintln!(
            "{rows} rows: p50 {:?}, p95 {:?}, p99 {:?}",
            at(50),
            at(95),
            at(99)
        );
    }
}
