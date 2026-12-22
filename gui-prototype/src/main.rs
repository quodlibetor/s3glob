//! `gui-prototype` shows 500,000 made-up rows; `gui-prototype <bucket>`
//! queries that bucket with the environment's AWS settings.

use gui_prototype::{generated, init, open};

fn main() -> anyhow::Result<()> {
    let start = std::time::Instant::now();
    let (core, rows) = match std::env::args().nth(1) {
        Some(bucket) => (Some(s3glob::gui_facade::Core::connect(&bucket)?), vec![]),
        None => (None, generated(500_000)),
    };
    eprintln!("data ready after {:?}", start.elapsed());
    gpui_platform::application().run(move |cx| {
        init(cx);
        open(core, rows, cx);
        cx.on_window_closed(|cx, _| cx.quit()).detach();
        cx.activate(true);
    });
    Ok(())
}
