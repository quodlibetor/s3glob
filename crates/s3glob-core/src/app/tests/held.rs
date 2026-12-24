//! Keys that are held down, from an app that can't tell a repeat from a press
//! (ARCHITECTURE.md § TUI § Downloading § Focus, `d`, `x` and `q`).

use assert_fs::TempDir;

use super::*;
use crate::app::driver::{Question, QuitBy};

impl<S: PageSource> Harness<S> {
    /// Let `time` pass, with all that the driver does by itself. How the app
    /// ended, if it did.
    pub(super) async fn pass(&mut self, time: Duration) -> Flow {
        let until = tokio::time::Instant::now() + time;
        while let Ok(step) = tokio::time::timeout_at(until, self.step()).await {
            if step.flow != Flow::Continue {
                return step.flow;
            }
        }
        Flow::Continue
    }

    /// A key press, or a repeat, from an app that can't tell which.
    fn unsure(&mut self, code: KeyCode) -> Flow {
        self.feed(Input::Key {
            key: plain(code),
            held: Held::Unknown,
            selected: Selected::Nothing,
        })
    }

    fn state(&self) -> (Option<Question>, usize) {
        let view = self.app().view();
        (view.asked(), view.marks().total().objects)
    }
}

const ESC: KeyCode = KeyCode::Esc;
const Q: KeyCode = KeyCode::Char('q');

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A download that runs, with a file marked.
async fn with_a_mark(dir: &std::path::Path) -> Harness<FakeKeyspace> {
    let mut h = Harness::half_saved(dir).await;
    h.mark("d/whole-1").await;
    h
}

/// Where a repeat looks like a press, a held key answers nothing: neither the
/// question that its press asked nor one that its first repeat did. Two presses
/// answer.
#[tokio::test(start_paused = true)]
async fn a_held_key_that_looks_like_presses_answers_nothing() {
    let quit = (Some(Question::Quit(QuitBy::Key)), 1);
    let clear = (Some(Question::ClearMarks), 1);
    for (key, in_sheet, asked) in [(Q, false, quit), (ESC, false, clear), (ESC, true, clear)] {
        // An odd number of repeats and an even one, let go at the end.
        for repeats in 2..12 {
            let dir = TempDir::new().unwrap();
            let mut h = with_a_mark(dir.path()).await;
            if in_sheet {
                h.press(KeyCode::Char('d')).await;
                assert!(h.app().sheet().is_some());
            }
            assert_eq!(h.unsure(key), Flow::Continue);
            assert!(h.app().sheet().is_none());
            assert_eq!(h.pass(ms(500)).await, Flow::Continue);
            for _ in 0..repeats {
                assert_eq!(h.unsure(key), Flow::Continue);
                assert_eq!(h.pass(ms(30)).await, Flow::Continue);
            }
            assert_eq!(h.pass(ms(1000)).await, Flow::Continue);
            assert_eq!(h.state(), asked, "{key:?}, {repeats} repeats");
        }
    }

    for (key, flow, left) in [(Q, Flow::Quit, 1), (ESC, Flow::Continue, 0)] {
        let dir = TempDir::new().unwrap();
        let mut h = with_a_mark(dir.path()).await;
        h.unsure(key);
        h.pass(ms(200)).await;
        assert_eq!(h.unsure(key), Flow::Continue);
        assert_eq!(h.pass(ms(99)).await, Flow::Continue);
        assert!(h.app().view().asked().is_some(), "it waits");
        assert_eq!(h.pass(ms(2)).await, flow);
        assert_eq!(h.state(), (None, left));
    }

    // An app that can tell doesn't wait, however quick the presses are.
    for (key, flow, left) in [(Q, Flow::Quit, 1), (ESC, Flow::Continue, 0)] {
        let dir = TempDir::new().unwrap();
        let mut h = with_a_mark(dir.path()).await;
        h.press(key).await;
        assert_eq!(h.press(key).await.flow, flow);
        assert_eq!(h.state(), (None, left));
    }
}

/// What comes while an answer waits does what it does as ever, and takes the
/// answer with it.
#[tokio::test(start_paused = true)]
async fn an_answer_that_waits_goes_with_its_question() {
    async fn waiting(dir: &TempDir, key: KeyCode) -> Harness<FakeKeyspace> {
        let mut h = with_a_mark(dir.path()).await;
        h.unsure(key);
        h.pass(ms(200)).await;
        h.unsure(key);
        h.pass(ms(50)).await;
        assert!(h.app().view().asked().is_some());
        h
    }
    // Closing asks its own in the place of "clear marks?", and is too soon after `q`.
    let by_closing = Some(Question::Quit(QuitBy::Window));
    let by_q = Some(Question::Quit(QuitBy::Key));
    for (key, then, asked) in [
        (Q, press_of(KeyCode::Char('n')), None),
        (Q, press_of(ESC), None),
        (Q, press_of(KeyCode::Down), None),
        (Q, Input::Press(PressOn::Elsewhere), None),
        (ESC, press_of(KeyCode::Down), None),
        (ESC, press_of(Q), by_q),
        (ESC, Input::Press(PressOn::Elsewhere), None),
        (ESC, Input::Close, by_closing),
    ] {
        let dir = TempDir::new().unwrap();
        let mut h = waiting(&dir, key).await;
        let name = input_name(&then);
        assert_eq!(h.feed(then), Flow::Continue);
        assert_eq!(h.pass(ms(1000)).await, Flow::Continue);
        assert_eq!(h.state(), (asked, 1), "{key:?}, then a {name}");
    }

    // The download that `q` asked about ends.
    let dir = TempDir::new().unwrap();
    let mut h = waiting(&dir, Q).await;
    h.fixture().s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(h.app().view().asked(), None);
    assert_eq!(h.pass(ms(1000)).await, Flow::Continue);

    // Ctrl-C waits for nothing.
    let dir = TempDir::new().unwrap();
    let mut h = waiting(&dir, Q).await;
    assert_eq!(h.class(KeyClass::CtrlC).await.flow, Flow::Quit);
}

fn press_of(code: KeyCode) -> Input {
    Input::Key {
        key: plain(code),
        held: Held::Unknown,
        selected: Selected::Nothing,
    }
}
