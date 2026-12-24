//! Going back to the start screen: ARCHITECTURE.md § The start screen § Back from
//! an open bucket. That an endpoint is agreed to by nobody but the person is
//! `connect`'s to test, over a real server.

use clap::Parser as _;

use super::*;
use crate::app::driver::{Driver, Question, QuitBy, STOP_WAIT};
use crate::app::start::{self, Kept, Start, StartBox, StartViewport};
use crate::bucket::Bucket;
use crate::cache::Cache;
use crate::connect::Access;
use crate::options::{GlobalOpts, GuiOpts};
use crate::settings::Endpoint;

fn key(key: Key, held: Held) -> Input {
    Input::Key {
        key,
        held,
        selected: Selected::Nothing,
    }
}

impl<S: PageSource> Harness<S> {
    /// Go back, answering the question if there is one, and take no step.
    fn go_back(&mut self) -> Flow {
        match self.feed(key(KeyClass::CtrlO.example(), Held::No)) {
            Flow::Continue => self.feed(key(plain(KeyCode::Char('y')), Held::No)),
            flow => flow,
        }
    }

    pub(super) fn asked(&self) -> Option<Question> {
        self.app().view().asked()
    }
}

/// `d/held-1` being downloaded, if `downloads`, and `d/whole-1` marked, if
/// `marks`.
async fn with(downloads: bool, marks: bool) -> (Harness<FakeKeyspace>, TempDir) {
    let dir = TempDir::new().unwrap();
    let mut h = match downloads {
        true => Harness::half_saved(dir.path()).await,
        false => Harness::listing(&["d/held-1", "d/whole-1"], "d/*").await,
    };
    if marks {
        h.mark("d/whole-1").await;
    }
    (h, dir)
}

/// B1 to B6, by the key and by a click.
#[tokio::test(start_paused = true)]
async fn going_back_asks_about_what_it_loses() {
    let back = || Flow::Back("bkt/d/*".to_owned());
    let click = || Input::Click(Target::Back);
    for (downloads, marks, asks) in [
        (false, false, None),
        (true, false, Some("stops 1 download")),
        (false, true, Some("clears 1 mark")),
        (true, true, Some("stops 1 download, clears 1 mark")),
    ] {
        for by_key in [true, false] {
            let act = || {
                if by_key {
                    key(KeyClass::CtrlO.example(), Held::No)
                } else {
                    click()
                }
            };
            let (mut h, _dir) = with(downloads, marks).await;
            let focus = h.app().focus();
            let Some(lost) = asks else {
                assert_eq!(h.feed(act()), back());
                continue;
            };
            assert_eq!(h.feed(act()), Flow::Continue);
            let question = format!("go back? {lost} · y: go back · Esc or n: stay");
            assert_eq!(h.says(), question);
            // The same act asks the same again, and a press is an act of its own
            // until it is a click on Back.
            for held in [Held::No, Held::Yes] {
                assert_eq!(h.feed(key(KeyClass::CtrlO.example(), held)), Flow::Continue);
                assert_eq!(h.says(), question);
            }
            h.feed(Input::Press(PressOn::Elsewhere));
            assert_eq!(h.asked(), None);
            assert_eq!(h.feed(click()), Flow::Continue);
            assert_eq!(h.says(), question);
            assert_eq!(h.app().focus(), focus);
            assert_eq!(h.feed(key(plain(KeyCode::Char('y')), Held::No)), back());
        }
    }

    // Any other key than an answer does what it does with no question.
    for &class in KEY_CLASSES {
        // With no limit reached there is no other control.
        for focus in Focus::ALL.into_iter().filter(|it| *it != Focus::Limit) {
            let (mut asked, _dir) = with(true, true).await;
            let (mut control, _dir) = with(true, true).await;
            asked.focus_on(focus).await;
            control.focus_on(focus).await;
            asked.feed(key(KeyClass::CtrlO.example(), Held::No));
            assert_eq!(asked.asked(), Some(Question::Leave));
            let flow = asked.feed(key(class.example(), Held::No));
            // It stays, and does nothing else.
            if class != KeyClass::Esc {
                assert_eq!(flow, control.feed(key(class.example(), Held::No)));
            }
            let state = |h: &Harness<_>| {
                let app = h.app();
                let text = app.pattern().value().to_owned();
                let sheet = app.sheet().is_some();
                let marks = app.view().marks().total().objects;
                (
                    h.asked(),
                    app.focus(),
                    text,
                    sheet,
                    marks,
                    h.selected_file(),
                )
            };
            assert_eq!(state(&asked), state(&control), "{class:?} {focus:?}");
            let still = asked.asked() == Some(Question::Leave);
            assert_eq!(still, class == KeyClass::CtrlO, "{class:?} {focus:?}");
        }
    }
    let answer = |c| key(plain(KeyCode::Char(c)), Held::No);
    let (mut h, _dir) = with(true, true).await;
    h.feed(key(KeyClass::CtrlO.example(), Held::No));
    assert_eq!(h.feed(answer('n')), Flow::Continue);
    assert_eq!((h.asked(), h.marked()), (None, vec!["d/whole-1"]));
    h.feed(key(KeyClass::CtrlO.example(), Held::No));
    assert_eq!(h.feed(Input::Close), Flow::Continue);
    assert_eq!(h.asked(), Some(Question::Quit(QuitBy::Window)));

    // The question goes when nothing is lost any more, and says what still is.
    for marks in [false, true] {
        let (mut h, _dir) = with(true, marks).await;
        h.feed(key(KeyClass::CtrlO.example(), Held::No));
        h.fixture().s3.release.notify_one();
        h.until_ended().await;
        let still = marks.then_some(Question::Leave);
        assert_eq!(h.asked(), still);
        if marks {
            assert!(h.says().starts_with("go back? clears 1 mark · "));
        }
    }

    // Under the sheet nothing goes back, or asks.
    for marks in [false, true] {
        let (mut h, _dir) = with(false, marks).await;
        h.open_sheet().await;
        for act in [key(KeyClass::CtrlO.example(), Held::No), click()] {
            assert_eq!(h.feed(act), Flow::Continue);
            assert!(h.app().sheet().is_some() && h.asked().is_none());
        }
    }
}

/// A Mac's menu has the key, so that there Ctrl-O is any other Ctrl key.
#[tokio::test(start_paused = true)]
async fn ctrl_o_goes_back_but_on_a_mac() {
    for keymap in [
        Keymap::Terminal,
        Keymap::Linux,
        Keymap::Windows,
        Keymap::Mac,
    ] {
        let fixture = Fixture::over(|clock| Cache::new(FakeKeyspace::new([""; 0], 1), clock));
        let Fixture {
            clock: _,
            cache,
            s3,
        } = &fixture;
        let config = config(
            cache,
            s3,
            "bkt",
            "",
            glob_options(1),
            ErrorPolicy::KeepGoing,
            None,
        );
        let mut h = Harness::on(fixture, with_keymap(config, keymap));
        let flow = match keymap {
            Keymap::Terminal | Keymap::Linux | Keymap::Windows => Flow::Back("bkt/".to_owned()),
            Keymap::Mac => Flow::Continue,
        };
        assert_eq!(
            h.feed(key(KeyClass::CtrlO.example(), Held::No)),
            flow,
            "{keymap:?}"
        );
    }
}

/// B7, and the same with a quit: a search, the one it replaced and a download,
/// each in the middle of a request. Each search is waited for, also when only it
/// takes long to end.
#[tokio::test(start_paused = true)]
async fn going_back_leaves_nothing_running() {
    let keys: Vec<String> = (0..10).map(|i| format!("p/held-{i}")).collect();
    let quit = |h: &mut Harness<Parked>| h.feed(key(KeyClass::CtrlC.example(), Held::No));
    let ways: [fn(&mut Harness<Parked>) -> Flow; 2] = [Harness::go_back, quit];
    let flows = [Flow::Back("bkt/p/held*".to_owned()), Flow::Quit];
    let cases = ways.into_iter().zip(flows);
    for ((goes, flow), slow) in cases.flat_map(|way| [(way.clone(), 0), (way, 1)]) {
        let dir = TempDir::new().unwrap();
        let fake = FakeKeyspace::new(keys.clone(), 1);
        let (parked, reached, release) = Parked::new(&fake, |request, n| {
            request.max_keys.is_none() && n >= PARK_AT
        });
        let mut h = Harness::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing);
        h.destination(dir.path());
        h.type_text("p/**").await;
        h.press(KeyCode::Enter).await;
        h.step_until(|h| h.row_keys().len() == PARK_AT).await;
        h.until_parked(&reached, 1).await;
        h.open_sheet().await;
        h.press(KeyCode::Right).await;
        h.start().await;
        h.until_received(4 * u64::try_from(PARK_AT).unwrap()).await;
        assert_eq!(files(dir.path()).len(), PARK_AT);

        h.focus_on(Focus::Pattern).await;
        h.clear_line().await;
        h.type_text("p/held*").await;
        // No step lets the replaced search end first.
        h.feed(key(plain(KeyCode::Enter), Held::No));
        assert_eq!(goes(&mut h), flow);
        let runs = h.driver().runs();
        // The replaced search, the other one, and the download.
        assert_eq!(runs.len(), 3);
        let held = runs[slow].hold_task();
        let began = Instant::now();
        h.driver_mut().close().await;
        assert_eq!(began.elapsed(), STOP_WAIT, "{flow:?} {slow}");
        // A second call waits for what is left.
        drop(held);
        h.driver_mut().close().await;
        assert_eq!(began.elapsed(), STOP_WAIT);
        assert_eq!(h.driver().runs().len(), 0, "{flow:?}");
        assert_eq!(files(dir.path()), Vec::<String>::new());
        let asked = fake.requests().len();
        release.cancel();
        tokio::time::sleep(DEBOUNCE * 4).await;
        assert_eq!(fake.requests().len(), asked);
    }

    // What was typed is not searched for while a download's files are removed,
    // whoever waits for the driver meanwhile.
    let dir = TempDir::new().unwrap();
    let (mut h, fake) = Harness::fake(&["d/held-1"], 100);
    h.listed("d/*", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    // Of which nothing is listed yet.
    h.type_text("e/*").await;
    let asked = fake.requests().len();
    let stuck = h.hold_download(0);
    assert_eq!(h.go_back(), Flow::Back("bkt/e/*".to_owned()));
    let closed = h.driver_mut().close();
    let polls = async {
        loop {
            h.step().await;
        }
    };
    let polled: Result<(), _> = tokio::time::timeout(DEBOUNCE * 4, polls).await;
    assert!(polled.is_err());
    assert_eq!(fake.requests().len(), asked);
    drop(stuck);
    closed.await;
}

const VIEWPORT: StartViewport = StartViewport {
    rows: 3,
    count_line: true,
};

/// The bucket that `start` opens now, and what is kept of it.
async fn open(
    start: &mut Start,
    probe: &mut StartProbe,
    opts: GlobalOpts,
) -> (Driver<Bucket>, Kept) {
    probe.attempted().unwrap().answer(opts);
    loop {
        let input = start.next_input().await;
        if let start::Flow::Open(opened) = start.apply(input) {
            let clock = Arc::new(crate::session::WallClock);
            let config = opened.connected.into_config(clock, Keymap::Linux);
            return (Driver::new(config, Viewport::default()), opened.kept);
        }
    }
}

/// The screen after the bucket has what the bucket was opened with, but for the
/// text, which is what the pattern box has. A row there gets nothing from that
/// bucket which it wouldn't have got before.
#[tokio::test(start_paused = true)]
async fn going_back_fills_the_screen_in() {
    let flags = ["--delimiter=:", "--region=flag"];
    let opts = || GuiOpts::parse_from(["s3glob-gui"].iter().chain(&flags)).global;
    let log = r#"{"at":"2026-12-24T16:02:12Z","bucket":"other","glob":"a/*","matches":1,"end":"complete"}"#;
    let click = |target| start::Input::Click(target);
    let key_of = |class: KeyClass| start::Input::Key {
        key: class.example(),
        held: Held::No,
    };
    let enter = || key_of(KeyClass::Enter);
    let text = |at, text: &str| {
        let text = text.to_owned();
        let range = 0..usize::MAX;
        start::Input::Text(at, TextAct::Replace { range, text })
    };
    let (mut start, mut probe) = start_with_flags(&flags, true, Keymap::Linux, VIEWPORT);
    probe.read(&mut start, log, &["work"]).await;
    start.apply(click(start::Target::Options));
    start.apply(text(StartBox::Delimiter, "|"));
    start.apply(text(StartBox::Endpoint, "http://minio:9000"));
    start.apply(click(start::Target::Change(start::Turn::Next)));
    let access = start.access().clone();
    assert_ne!(access, Access::Usual);
    start.apply(click(start::Target::Box));
    start.apply(text(StartBox::Bucket, "bkt/a*"));
    start.apply(enter());
    let typed = start.fields().read().unwrap();
    assert_eq!((typed.delimiter, typed.region.said()), ('|', Some("flag")));

    // Twice, since the screen that is made again is left as the first was.
    let mut pattern = "a*".to_owned();
    for _ in 0..2 {
        let (mut driver, kept) = open(&mut start, &mut probe, opts()).await;
        assert_eq!(driver.app().pattern().value(), pattern);
        driver.apply(key(plain(KeyCode::Char('é')), Held::No));
        pattern.push('é');
        let Flow::Back(text) = driver.apply(key(KeyClass::CtrlO.example(), Held::No)) else {
            panic!("nothing is lost");
        };
        drop(driver);
        (start, probe) = start_again(kept, text, true, VIEWPORT);
        assert_eq!(start.text().value(), format!("bkt/{pattern}"));
        assert_eq!(
            start.text().cursor(),
            format!("bkt/{pattern}").chars().count()
        );
        assert_eq!(start.box_with_keys(), Some(StartBox::Bucket));
        assert_eq!(start.fields().read().unwrap(), typed);
        assert_eq!(*start.access(), access);
        assert!(!start.shows_fields());
        assert!(status::start_message(&start, &Chars(1), 78).is_empty());
        probe.read(&mut start, log, &[]).await;
        start.apply(enter());
    }

    probe.attempted().unwrap();
    start.apply(key_of(KeyClass::Esc));
    start.apply(click(start::Target::Row(start.row_ref(0).unwrap())));
    let of_row = probe.attempted().unwrap().wanted;
    assert_eq!(of_row.settings.delimiter, ':');
    assert_eq!(of_row.settings.endpoint, Endpoint::AsSet);
    assert_eq!(of_row.access, access);
}
