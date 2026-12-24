//! What an app's own text boxes do to the texts, and what goes to the
//! clipboard: ARCHITECTURE.md § The shared app core § What the GUI adds.

use assert_fs::TempDir;

use super::*;
use crate::listing::fake::FakeKeyspace;

/// One in a window: with Linux's keys, and a query from `glob`.
fn windowed(keys: &[&str], glob: &str, max_prefixes: usize) -> Harness<FakeKeyspace> {
    let Harness { fixture, .. } = Harness::fake(keys, 100).0;
    let options = glob_options(max_prefixes);
    let policy = ErrorPolicy::KeepGoing;
    let (cache, s3) = (&fixture.cache, &fixture.s3);
    let config = config(cache, s3, "bkt", glob, options, policy, None);
    let config = with_keymap(config, Keymap::Linux);
    Harness::on(fixture, config)
}

impl Harness<FakeKeyspace> {
    fn act(&mut self, text_box: BoxId, act: TextAct) -> Flow {
        self.driver.apply(Input::Text { text_box, act })
    }

    fn put(&mut self, text_box: BoxId, range: std::ops::Range<usize>, text: &str) {
        let text = text.to_owned();
        let flow = self.act(text_box, TextAct::Replace { range, text });
        assert_eq!(flow, Flow::Continue);
    }

    fn select(&mut self, text_box: BoxId, anchor: usize, head: usize) {
        let flow = self.act(text_box, TextAct::Select { anchor, head });
        assert_eq!(flow, Flow::Continue);
    }

    fn text(&self, text_box: BoxId) -> &str {
        self.app().text_box(text_box).unwrap().value()
    }

    fn click(&mut self, target: Target) {
        assert_eq!(self.driver.apply(Input::Click(target)), Flow::Continue);
    }

    async fn chord(&mut self, c: char, modifiers: Modifiers) -> Flow {
        self.send_key(Key::new(KeyCode::Char(c), modifiers));
        self.step().await.flow
    }
}

const TO: BoxId = BoxId::To;
const PATTERN: BoxId = BoxId::Pattern;
const LIMIT: BoxId = BoxId::Limit;

/// Which text an app's box changes, over the sheet closed and open and the
/// limit control shown and not.
#[tokio::test(start_paused = true)]
async fn a_box_changes_its_own_text_while_it_is_shown() {
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    // No limit yet, and no sheet.
    for text_box in [LIMIT, TO] {
        h.put(text_box, 0..0, "7");
        assert!(h.app().text_box(text_box).is_none());
    }
    h.until_limit().await;
    let limit = h.text(LIMIT).to_owned();
    // Wherever the focus is.
    h.focus_on(Focus::Results).await;
    h.put(LIMIT, 0..0, "a7-");
    assert_eq!(h.text(LIMIT), format!("7{limit}"), "only its digits");
    h.put(LIMIT, 0..1, "none");
    assert_eq!(h.text(LIMIT), format!("7{limit}"), "no digit does nothing");
    h.put(LIMIT, 0..1, "");
    assert_eq!(h.text(LIMIT), limit);
    h.put(PATTERN, 3..99, "x");
    assert_eq!(h.text(PATTERN), "*/*x");
    assert!(h.app().view().typing(), "the debounce is armed");
    h.put(PATTERN, 0..9, "");
    assert!(!h.app().view().typing() && h.app().view().rows().is_none());

    let dir = TempDir::new().unwrap();
    let mut h = windowed(&["d/whole"], "d/*", 100);
    h.until_quiet().await;
    h.destination(dir.path());
    h.open_sheet().await;
    let to = h.text(TO).to_owned();
    h.put(PATTERN, 0..0, "x");
    h.put(TO, 0..0, "x");
    assert_eq!((h.text(PATTERN), h.text(TO)), ("d/*", &*format!("x{to}")));
    assert!(!h.app().view().typing());
    assert_eq!(h.act(TO, TextAct::Undo), Flow::Continue);
    assert_eq!(h.text(TO), to);
}

/// A changed text drops the question whether to quit, as any key does; a
/// selection leaves it, since the press it comes from was heard.
#[tokio::test(start_paused = true)]
async fn a_changed_text_answers_the_question() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Char('q')).await;
    assert!(h.app().view().asked().is_some());
    h.select(PATTERN, 0, 1);
    assert!(h.app().view().asked().is_some());
    h.put(PATTERN, 0..1, "e");
    assert!(h.app().view().asked().is_none());
}

/// It also ends the words about a row that can't be marked, as any key does.
#[tokio::test(start_paused = true)]
async fn a_changed_text_ends_a_refused_marks_words() {
    let mut h = windowed(&["d/a/x"], "d/*", 100);
    h.until_quiet().await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Char(' ')).await;
    assert!(h.app().view().refused().is_some());
    h.select(PATTERN, 0, 1);
    assert!(h.app().view().refused().is_some());
    h.put(PATTERN, 0..1, "e");
    assert!(h.app().view().refused().is_none());
}

/// With the sheet open a press takes To, and nothing else.
#[tokio::test(start_paused = true)]
async fn a_press_on_to_gives_it_the_keys() {
    let dir = TempDir::new().unwrap();
    let mut h = windowed(&["d/whole"], "d/*", 100);
    h.until_quiet().await;
    h.click(Target::To);
    assert_eq!(h.app().focus(), Focus::Pattern, "no sheet, no To");
    h.destination(dir.path());
    h.open_sheet().await;
    assert_eq!(h.app().sheet().unwrap().field(), Field::What);
    for target in [Target::Pattern, Target::Limit, Target::Download] {
        h.click(target);
        assert_eq!(h.app().sheet().unwrap().field(), Field::What);
    }
    h.click(Target::To);
    assert_eq!(h.app().sheet().unwrap().field(), Field::To);
    assert_eq!(h.app().box_with_keys(), Some(TO));
    // It opened selected, so that what is typed takes its place.
    assert_eq!(h.app().copied().as_deref(), Some(h.text(TO)));
    h.press(KeyCode::Char('n')).await;
    assert_eq!(h.text(TO), "n");
}

/// What Copy takes, by where the keys are.
#[tokio::test(start_paused = true)]
async fn copy_takes_the_selection_or_the_row() {
    let dir = TempDir::new().unwrap();
    let mut h = windowed(&["d/a", "d/b"], "d/*", 100);
    h.until_quiet().await;
    assert_eq!(h.app().copied(), None, "nothing selected");
    h.select(PATTERN, 0, 2);
    assert_eq!(h.app().copied().as_deref(), Some("d/"));
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Down).await;
    assert_eq!(h.app().copied().as_deref(), Some("d/b"));
    // Not one that nobody sees.
    h.feed(Input::Viewport(Viewport {
        results: 1,
        history: 1,
        count_line: false,
    }));
    let (pane, wheel) = (Pane::Results, Wheel::Up(1));
    h.feed(Input::Wheel { pane, wheel });
    assert!(h.app().view().results_scroll().off_screen());
    assert_eq!(h.app().copied(), None, "the row is out of the window");
    for focus in [Focus::Download, Focus::History] {
        h.focus_on(focus).await;
        assert_eq!(h.app().copied(), None, "{focus:?}");
    }
    h.focus_on(Focus::Results).await;
    h.destination(dir.path());
    h.open_sheet().await;
    assert_eq!(h.app().copied(), None, "What has the keys, not the row");
}

/// `C-k` gives the clipboard what goes, in each box, and the pattern's text
/// changes as by any other key.
#[tokio::test(start_paused = true)]
async fn a_kill_goes_to_the_clipboard() {
    let copy = |text: &str| Flow::Copy(text.to_owned());
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    h.until_limit().await;
    let limit = h.text(LIMIT).to_owned();
    h.click(Target::Limit);
    h.press(KeyCode::Home).await;
    assert_eq!(h.chord('k', Modifiers::CTRL).await, copy(&limit));
    assert_eq!(h.chord('k', Modifiers::CTRL).await, Flow::Continue);
    h.click(Target::Pattern);
    h.put(PATTERN, 3..3, "ab");
    h.select(PATTERN, 3, 3);
    assert_eq!(h.chord('k', Modifiers::CTRL).await, copy("ab"));
    assert!(h.app().view().typing(), "the debounce is armed");
    h.press(KeyCode::Home).await;
    assert_eq!(h.chord('k', Modifiers::CTRL).await, copy("*/*"));
    assert!(!h.app().view().typing() && h.app().view().rows().is_none());

    let dir = TempDir::new().unwrap();
    let mut h = windowed(&["d/whole"], "d/*", 100);
    h.until_quiet().await;
    h.destination(dir.path());
    h.open_sheet().await;
    h.click(Target::To);
    let to = h.text(TO).to_owned();
    assert_eq!(h.chord('k', Modifiers::CTRL).await, copy(&to));
    assert_eq!(h.text(TO), "");
}

/// Every box starts with its text and nothing to undo.
#[tokio::test(start_paused = true)]
async fn a_new_box_has_no_history() {
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    h.until_limit().await;
    h.until_quiet().await;
    h.destination(std::path::Path::new("out"));
    for text_box in [PATTERN, LIMIT, TO] {
        if text_box == TO {
            h.open_sheet().await;
        }
        let before = h.text(text_box).to_owned();
        assert!(!before.is_empty());
        assert!(!h.app().text_box(text_box).unwrap().can_undo());
        h.act(text_box, TextAct::Undo);
        assert_eq!(h.text(text_box), before, "{text_box:?}");
    }
}

/// A window's keys that leave a box do so alone, and with nothing selected at
/// the end that they leave from.
#[tokio::test(start_paused = true)]
async fn an_arrow_at_an_end_ends_a_selection_before_it_leaves() {
    let mut h = windowed(&["d/a"], "d/*", 100);
    h.until_quiet().await;
    h.select(PATTERN, 0, 3);
    h.press(KeyCode::Right).await;
    assert_eq!(h.app().focus(), Focus::Pattern);
    assert_eq!(h.app().copied(), None, "nothing is selected");
    for modifiers in [Modifiers::CTRL, Modifiers::ALT, Modifiers::SHIFT] {
        for code in [KeyCode::Right, KeyCode::Down] {
            h.send_key(Key::new(code, modifiers));
            h.step().await;
            assert_eq!(h.app().focus(), Focus::Pattern, "{modifiers:?} {code:?}");
        }
    }
    h.press(KeyCode::Right).await;
    assert_eq!(h.app().focus(), Focus::Download);
    h.focus_on(Focus::Pattern).await;
    h.chord('n', Modifiers::CTRL).await;
    assert_eq!(h.app().focus(), Focus::Results);

    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    h.until_limit().await;
    h.click(Target::Limit);
    h.select(LIMIT, 1, 0);
    h.press(KeyCode::Left).await;
    assert_eq!(h.app().focus(), Focus::Limit);
    assert_eq!(h.app().copied(), None, "nothing is selected");
    h.press(KeyCode::Left).await;
    assert_ne!(h.app().focus(), Focus::Limit);
}

#[tokio::test(start_paused = true)]
async fn ctrl_p_and_ctrl_n_go_through_the_sheet_from_to() {
    let mut h = windowed(&["d/whole"], "d/*", 100);
    h.until_quiet().await;
    h.destination(std::path::Path::new("out"));
    h.open_sheet().await;
    for (c, want) in [('p', Field::What), ('n', Field::Paths)] {
        h.click(Target::To);
        h.chord(c, Modifiers::CTRL).await;
        assert_eq!(h.app().sheet().unwrap().field(), want, "C-{c}");
    }
}

/// A platform may compose what a key types where a text takes it, and nowhere
/// else.
#[tokio::test(start_paused = true)]
async fn a_key_types_only_where_a_text_takes_it() {
    let types = |h: &Harness<FakeKeyspace>, c, modifiers| {
        h.app().types_in_box(&Key::new(KeyCode::Char(c), modifiers))
    };
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    h.until_limit().await;
    for focus in Focus::ALL {
        h.focus_on(focus).await;
        let pattern = focus == Focus::Pattern;
        assert_eq!(types(&h, 'n', Modifiers::NONE), pattern, "{focus:?}");
        assert!(!types(&h, 'a', Modifiers::CTRL), "{focus:?}");
    }
}

/// The words in the place of the hints when an edit is refused.
const TOO_LONG: &str = "Too long: a text box takes at most 4,096 bytes. Nothing was put in.";

/// What the keys can't do is not done by their characters in a paste, and where no
/// box has the keys it does nothing.
#[tokio::test(start_paused = true)]
async fn a_paste_is_text_for_the_box_with_the_keys() {
    let paste = |text: &str| Input::Paste(text.to_owned());
    // As keys they answer each question, quit, mark, run and download.
    let commands = "yq\t \r\nyd\r\r\r";
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    for focus in [Focus::Results, Focus::History, Focus::Download] {
        h.focus_on(focus).await;
        for asks in [None, Some('q')] {
            if let Some(c) = asks {
                h.press(KeyCode::Char(c)).await;
            }
            let asked = h.app().view().asked();
            assert_eq!(asked.is_some(), asks.is_some());
            for text in [commands, &"y".repeat(5000)] {
                assert_eq!(h.driver.apply(paste(text)), Flow::Continue);
                assert_eq!(h.app().focus(), focus);
                assert_eq!(h.text(PATTERN), "d/*");
                assert_eq!(h.app().view().asked(), asked);
                assert_eq!(h.app().view().refused(), None);
                assert!(h.app().view().marks().is_empty() && h.app().sheet().is_none());
            }
        }
    }
    // In a box they are its text, and take the question away unanswered.
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Char('q')).await;
    h.click(Target::Pattern);
    h.feed(Input::Close);
    assert!(h.app().view().asked().is_some());
    h.feed(paste("\r\n"));
    assert!(h.app().view().asked().is_some(), "nothing was pasted");
    assert_eq!(h.driver.apply(paste(commands)), Flow::Continue);
    assert_eq!(h.text(PATTERN), "d/*yq\t yd");
    assert!(h.app().view().asked().is_none() && h.app().view().typing());
    assert_eq!(h.app().focus(), Focus::Pattern);
}

/// In the sheet a paste is To's alone, starts nothing, and takes the place of the
/// text that To opened with.
#[tokio::test(start_paused = true)]
async fn a_paste_in_the_sheet_is_tos() {
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.list("d/*").await;
    h.destination(std::path::Path::new("out"));
    h.open_sheet().await;
    let paste = |text: &str| Input::Paste(text.to_owned());
    h.feed(paste("x\r\n"));
    let sheet = |h: &Harness<_>| format!("{:?}", h.app().sheet());
    assert_eq!((h.text(TO), h.text(PATTERN)), ("out", "d/*"));
    h.press(KeyCode::Down).await;
    assert_eq!(h.app().box_with_keys(), Some(TO));
    let opened = sheet(&h);
    // One that is refused, or has nothing, leaves it untouched.
    for text in ["\r\n", &"x".repeat(5000)] {
        h.feed(paste(text));
        assert_eq!(sheet(&h), opened);
    }
    assert_eq!(
        status::refused_words(h.app().view().refused().unwrap()),
        TOO_LONG
    );
    h.feed(paste("/a b\r\nq\r\r"));
    assert_eq!(h.text(TO), "/a bq");
    assert!(h.app().view().refused().is_none());
    h.feed(paste("c"));
    assert_eq!(h.text(TO), "/a bqc");
    assert!(h.app().view().downloads().is_empty());

    // One that is the very text it opened with has been put in as any other.
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.list("d/*").await;
    h.destination(std::path::Path::new("out"));
    h.open_sheet().await;
    h.press(KeyCode::Down).await;
    h.feed(paste("out"));
    h.type_text("/zz").await;
    assert_eq!(h.text(TO), "out/zz");
}

/// Typed or pasted, in each box; the next key takes the words away, and none of it
/// answers the question that is up.
#[tokio::test(start_paused = true)]
async fn a_text_that_is_too_long_is_refused_with_words() {
    let keys = five_dirs();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut h = windowed(&keys, "*/*", 2);
    h.until_limit().await;
    h.destination(std::path::Path::new("out"));
    // The limit is there only while the pattern is as it ran.
    for text_box in [LIMIT, TO, PATTERN] {
        match text_box {
            BoxId::Pattern => {
                h.press(KeyCode::Esc).await;
                h.click(Target::Pattern);
            }
            BoxId::Limit => h.click(Target::Limit),
            BoxId::To => {
                h.open_sheet().await;
                h.click(Target::To);
            }
        }
        assert_eq!(h.app().box_with_keys(), Some(text_box));
        let full = "7".repeat(4096);
        h.put(text_box, 0..usize::MAX, &full);
        assert_eq!(h.text(text_box), full);
        for pasted in [false, true] {
            if pasted {
                h.feed(Input::Paste("7".to_owned()));
            } else {
                h.press(KeyCode::Char('7')).await;
            }
            let refused = h.app().view().refused().map(status::refused_words);
            assert_eq!(refused, Some(TOO_LONG), "{text_box:?}");
            assert_eq!(h.text(text_box), full);
            h.press(KeyCode::Left).await;
            assert_eq!(h.app().view().refused(), None, "{text_box:?}");
        }
    }
}
