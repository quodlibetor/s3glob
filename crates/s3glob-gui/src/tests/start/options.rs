//! The options in a window: what is where, and what a click on it is.

use s3glob::app::status;

use super::*;

impl Choosing {
    fn bounds(&mut self, name: &'static str) -> gpui::Bounds<Pixels> {
        let bounds = self.cx.debug_bounds(name);
        bounds.unwrap_or_else(|| panic!("no {name}"))
    }

    pub(super) fn settings(&mut self) -> [String; 5] {
        self.state(|start| {
            let text = |id| start.text_of(id).value().to_owned();
            let chosen = |field| status::field_words(start, field).to_owned();
            [
                text(StartBox::Endpoint),
                text(StartBox::Region),
                chosen(Setting::BucketIn),
                text(StartBox::Delimiter),
                chosen(Setting::CrossDelim),
            ]
        })
    }
}

const FIELDS: [(&str, Setting); 5] = [
    ("endpoint", Setting::Endpoint),
    ("region", Setting::Region),
    ("bucket-in", Setting::BucketIn),
    ("delimiter", Setting::Delimiter),
    ("cross-delim", Setting::CrossDelim),
];

/// Closed, open and changed, and what is typed goes to the field that has the
/// keys.
#[tokio::test(start_paused = true)]
async fn the_options_are_drawn() {
    let mut window = choosing().await;
    window.click("options");
    assert_eq!(
        window.lines()[4..15],
        [
            "(Options)",
            "Endpoint",
            "[]",
            "Region",
            "[us-east-1]",
            "Bucket in",
            "auto (host name)",
            "Delimiter",
            "[/]",
            "? and [!a]",
            "match it",
        ]
    );
    window.strike("right");
    assert_eq!(Seen::of(&mut window.cx).focused(), "endpoint");
    window.puts("http://minio:9000\n");
    window.strike("ctrl-v tab shift-home g a r a g e tab");
    assert_eq!(Seen::of(&mut window.cx).focused(), "bucket-in");
    window.strike("right right tab | tab right");
    assert_eq!(
        window.settings(),
        [
            "http://minio:9000",
            "garage",
            "host name",
            "|",
            "don't match it"
        ]
    );
    window.click("options");
    let line = "(Options: endpoint http://minio:9000 · region garage · bucket in the host name \
                · delimiter “|” · ? and [!a] don't match the delimiter)";
    assert_eq!(window.lines()[4], line);
    assert_eq!(window.text(), "");
    // The bucket that opens has the same after its name.
    window.click("bucket");
    window.strike("b k t enter");
    window
        .begun()
        .answer(GuiOpts::parse_from(["s3glob-gui"]).global);
    wait_for(&mut window.cx, "Type a glob to list s3://bkt/").await;
    let name = "s3://bkt · at http://minio:9000 · region garage · bucket in the host name \
                · delimiter “|” · ? and [!a] don't match the delimiter";
    let seen = Seen::of(&mut window.cx);
    assert_eq!(seen.lines_in("status")[0], name);
    assert_eq!(
        window.cx.window_title().as_deref(),
        Some("s3://bkt · s3glob")
    );
}

/// Each is what a click on it says it is, at each number of rows, and the fields
/// are inside the window and apart.
#[tokio::test(start_paused = true)]
async fn a_click_on_the_options_is_on_what_is_drawn_there() {
    let mut window = choosing().await;
    window.click("options");
    let mut seen = Vec::new();
    for width in [1600., 1100., 800., 420.] {
        window.resize(width, 600.);
        let mut tops = Vec::new();
        let mut last: Option<gpui::Bounds<Pixels>> = None;
        for (name, field) in FIELDS {
            window.click("bucket");
            window.click(name);
            let focus = window.state(Start::focus);
            assert_eq!(focus, StartFocus::Field(field), "{width}");
            // Closes the list of one that has choices.
            window.strike("escape");
            let at = window.bounds(name);
            assert!(at.right() <= px(width - 12.), "{name} in {width}: {at:?}");
            let least = if name == "delimiter" { 30. } else { 100. };
            assert!(at.size.width > px(least), "{name} in {width}: {at:?}");
            if let Some(last) = last {
                assert!(!last.intersects(&at), "{name} in {width}");
            }
            last = Some(at);
            tops.push(at.top());
        }
        tops.dedup();
        seen.push(tops.len());
        let list = window.bounds("searches");
        assert!(last.unwrap().bottom() < list.top(), "{width}");
    }
    assert_eq!(seen, [1, 2, 2, 4]);
    window.click("options");
    assert!(!window.state(Start::shows_fields));
    // Hidden, they are nowhere.
    assert!(window.cx.debug_bounds("endpoint").is_none());
    window.click("search-0");
    assert!(window.attempted().is_some());
}

/// Nothing moves with a choice, and focus moves nothing.
#[tokio::test(start_paused = true)]
async fn a_choice_changes_only_its_word() {
    let mut window = choosing().await;
    window.resize(800., 500.);
    window.click("options");
    let places = |window: &mut Choosing| {
        let names = [
            "options",
            "endpoint",
            "region",
            "bucket-in",
            "delimiter",
            "cross-delim",
            "searches",
        ];
        names.map(|name| window.bounds(name))
    };
    let before = places(&mut window);
    let mut words = Vec::new();
    for (keys, at) in [
        ("right", 2),
        ("right", 2),
        ("right", 2),
        ("tab tab right", 4),
        ("right", 4),
    ] {
        if words.is_empty() {
            window.strike("tab tab tab");
        }
        window.strike(keys);
        words.push(window.settings()[at].clone());
        assert_eq!(places(&mut window), before);
    }
    let bucket_in = ["path", "host name", "auto (host name)"];
    assert_eq!(words[..3], bucket_in);
    assert_eq!(words[3..], ["don't match it", "match it"]);
}

/// Of each refusal, a click on the line that says what Tab does is Tab, and one
/// on the other line is nothing.
#[tokio::test(start_paused = true)]
async fn a_click_on_a_refusal_goes_to_what_helps() {
    let mut helped = 0;
    for index in 0..count_of_refusals() {
        for line in ["message-0", "message-1"] {
            let mut window = choosing().await;
            window.strike("b enter");
            let attempt = window.begun();
            window.refused(attempt, index).await;
            let said = window.foot();
            let at = usize::from(line == "message-1");
            let names = at + 1 < said.len()
                && (said[at].contains("(Tab") || said[at].contains("press Tab"));
            window.click(line);
            let to = window.state(Start::focus);
            assert_eq!(to != StartFocus::Box, names, "{line} of {said:?}");
            if names {
                helped += 1;
                let mut other = choosing().await;
                other.strike("b enter");
                let attempt = other.begun();
                other.refused(attempt, index).await;
                other.strike("tab");
                assert_eq!(other.state(Start::focus), to, "{said:?}");
            }
        }
    }
    assert!(helped > 10, "{helped}");
}

/// A composition is its own text's, and a press on another settles it there.
#[tokio::test(start_paused = true)]
async fn each_text_is_composed_in_by_itself() {
    let mut window = choosing().await;
    window.click("options");
    window.click("endpoint");
    let screen = window.screen();
    let of = screen.read_with(&window.cx, |screen, _| screen.the_box(StartBox::Endpoint));
    window.cx.update(|gpui, cx| {
        of.update(cx, |this, cx| this.compose(None, "名", None, gpui, cx));
    });
    window.cx.run_until_parked();
    window.click("region");
    assert_eq!(window.settings()[..2], ["名", "us-east-1"]);
    assert_eq!(window.text(), "");
}
