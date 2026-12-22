//! The window on gpui's test platform, which has no display. What is drawn is
//! read back from the accessibility tree: a screen reader's text is the
//! screen's.

use clap::Parser as _;
use gpui::{AppContext as _, TestAppContext, VisualTestContext};
use gpui_component::Root;
use s3glob::options::GuiOpts;
use tokio::runtime::Runtime;

use crate::shell::Shell;

/// The value of every text of the last frame, in the order drawn.
fn texts(cx: &mut VisualTestContext) -> Vec<String> {
    cx.run_until_parked();
    let json = cx.update(|window, _| window.debug_a11y_tree_json());
    let tree: serde_json::Value = serde_json::from_str(&json.unwrap()).unwrap();
    let nodes = &tree["nodes"];
    let mut found = Vec::new();
    let mut unread = vec![tree["root"].as_str().unwrap()];
    while let Some(id) = unread.pop() {
        let node = &nodes[id];
        if node["aria"]["role"] == "Label" {
            found.push(node["aria"]["value"].as_str().unwrap().to_owned());
        }
        let children = node["children"].as_array().into_iter().flatten();
        unread.extend(children.rev().map(|child| child.as_str().unwrap()));
    }
    found
}

/// What each failure before a connection says is what the command line prints
/// for it.
#[gpui::test]
fn a_window_that_cannot_connect_says_why(cx: &mut TestAppContext) {
    let runtime = Runtime::new().unwrap();
    cx.update(gpui_component::init);
    let cases: [(&[&str], &[&str]); 3] = [
        (
            &[],
            &["Error: no bucket given: start it as `s3glob gui <bucket>[/<glob>]`"],
        ),
        (
            &["/x"],
            &[
                "Error: pattern must have a <bucket>/<pattern> format, with an optional s3:// prefix",
            ],
        ),
        (
            &["b", "--max-backoff=-1"],
            &[
                "Error: invalid --max-backoff -1: cannot convert float seconds to Duration: value is negative",
            ],
        ),
    ];
    for (args, want) in cases {
        let args = ["s3glob-gui"].iter().chain(args);
        let GuiOpts { pattern, global } = GuiOpts::parse_from(args);
        let handle = runtime.handle().clone();
        let (_root, cx) = cx.add_window_view(|window, cx| {
            let shell = cx.new(|cx| Shell::new(pattern, global, handle, window, cx));
            Root::new(shell, window, cx)
        });
        cx.simulate_accessibility_activation();
        cx.update(|window, _| window.refresh());
        assert_eq!(texts(cx), want);
    }
}
