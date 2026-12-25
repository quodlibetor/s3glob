//! Clicks on a question's answers (ARCHITECTURE.md § TUI § Downloading
//! § Questions, and what answers them).

use assert_fs::TempDir;

use super::*;
use crate::app::driver::{AnswerRef, DOUBLE_CLICK, Question, QuitBy};
use crate::app::input::Says;

type Asker = fn() -> Input;

/// What asks each question.
const ASKERS: [(Question, Asker); 4] = [
    (Question::Quit(QuitBy::Key), || {
        press_of(KeyClass::Q.example())
    }),
    (Question::Quit(QuitBy::Window), || Input::Close),
    (Question::ClearMarks, || press_of(KeyClass::Esc.example())),
    (Question::Leave, || Input::Click(Target::Back)),
];

fn press_of(key: Key) -> Input {
    Input::Key {
        key,
        held: Held::No,
        selected: Selected::Nothing,
    }
}

impl<S: PageSource> Harness<S> {
    fn answer(&self, says: Says) -> AnswerRef {
        self.app().view().answer(says).unwrap()
    }

    /// Press the left button on an answer, and let it go there.
    fn click_answer(&mut self, answer: AnswerRef) -> Flow {
        assert_eq!(self.feed(Input::Press(PressOn::Answer)), Flow::Continue);
        self.feed(Input::Click(Target::Answer(answer)))
    }

    pub(super) fn marks(&self) -> usize {
        self.app().view().marks().total().objects
    }
}

/// A yes counts from [`DOUBLE_CLICK`] on, so that what asked can't also answer, and
/// a no at once. An answer to a question that has gone is none to the next.
#[tokio::test(start_paused = true)]
async fn a_click_on_an_answer_is_for_the_question_it_was_drawn_for() {
    for (question, asker) in ASKERS {
        let dir = TempDir::new().unwrap();
        let mut h = Harness::half_saved(dir.path()).await;
        h.mark("d/whole-1").await;
        assert_eq!(h.app().view().answer(Says::Yes), None);

        h.feed(asker());
        assert_eq!(h.app().view().asked(), Some(question));
        let gone = [h.answer(Says::Yes), h.answer(Says::No)];
        assert_eq!(h.click_answer(gone[1]), Flow::Continue);
        assert_eq!(
            (h.app().view().asked(), h.marks()),
            (None, 1),
            "{question:?}: no"
        );
        assert_eq!(h.click_answer(gone[0]), Flow::Continue);

        h.feed(asker());
        let yes = h.answer(Says::Yes);
        let nearly = DOUBLE_CLICK - Duration::from_millis(1);
        for wait in [Duration::ZERO, nearly] {
            tokio::time::advance(wait).await;
            assert_eq!(h.click_answer(yes), Flow::Continue);
            assert_eq!(
                (h.app().view().asked(), h.marks()),
                (Some(question), 1),
                "too soon"
            );
        }
        tokio::time::advance(Duration::from_millis(1)).await;
        for old in gone {
            assert_eq!(h.click_answer(old), Flow::Continue);
            assert_eq!(
                (h.app().view().asked(), h.marks()),
                (Some(question), 1),
                "not its own"
            );
        }
        let (flow, marks) = match question {
            Question::Quit(_) => (Flow::Quit, 1),
            Question::ClearMarks => (Flow::Continue, 0),
            Question::Leave => (Flow::Back("bkt/d/*".to_owned()), 1),
        };
        assert_eq!(h.click_answer(yes), flow, "{question:?}: yes");
        assert_eq!(
            (h.app().view().asked(), h.marks()),
            (None, marks),
            "{question:?}: yes"
        );
    }
}

/// The open sheet covers no answer, and stays with a no.
#[tokio::test(start_paused = true)]
async fn the_open_sheet_leaves_the_answers_their_clicks() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('d')).await;
    for (says, flow) in [(Says::No, Flow::Continue), (Says::Yes, Flow::Quit)] {
        h.feed(Input::Close);
        tokio::time::advance(DOUBLE_CLICK).await;
        let answer = h.answer(says);
        assert_eq!(h.feed(Input::Press(PressOn::Elsewhere)), Flow::Continue);
        assert_eq!(h.app().view().asked(), Some(Question::Quit(QuitBy::Window)));
        assert_eq!(h.click_answer(answer), flow);
        assert_eq!(h.app().view().asked(), None);
        assert!(h.app().sheet().is_some());
    }
}

/// The rest of a double click may be held for longer than one takes: it is the press
/// that is too soon.
#[tokio::test(start_paused = true)]
async fn a_press_that_came_too_soon_says_no_yes_however_late_its_release() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.feed(Input::Close);
    let yes = h.answer(Says::Yes);
    tokio::time::advance(Duration::from_millis(200)).await;
    h.feed(Input::Press(PressOn::Answer));
    tokio::time::advance(DOUBLE_CLICK).await;
    let release = Input::Click(Target::Answer(yes));
    assert_eq!(h.feed(release), Flow::Continue);
    assert!(h.app().view().asked().is_some());
    assert_eq!(h.click_answer(yes), Flow::Quit);
}

/// The press is the answer's: a yes by the key that asked waits no longer.
#[tokio::test(start_paused = true)]
async fn a_press_on_an_answer_ends_the_wait_of_a_key() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    for _ in 0..2 {
        tokio::time::advance(Duration::from_millis(200)).await;
        h.feed(Input::Key {
            key: KeyClass::Q.example(),
            held: Held::Unknown,
            selected: Selected::Nothing,
        });
    }
    h.feed(Input::Press(PressOn::Answer));
    let until = tokio::time::Instant::now() + Duration::from_secs(1);
    while let Ok(step) = tokio::time::timeout_at(until, h.step()).await {
        assert_eq!(step.flow, Flow::Continue);
    }
    assert_eq!(h.app().view().asked(), Some(Question::Quit(QuitBy::Key)));
}
