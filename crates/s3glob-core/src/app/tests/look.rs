//! A preview of a file, as the driver has it (ARCHITECTURE.md § TUI § Previewing
//! a file). What its bytes are is `look::tests`'s.

use assert_fs::TempDir;

use super::*;
use crate::app::driver::{DOUBLE_CLICK, Question, QuitBy, STOP_WAIT};
use crate::app::help::HelpClick;
use crate::app::input::Says;
use crate::app::look::fake::{Reply, Then, cut_tar, tar_of};
use crate::app::look::{
    Decode, Ended, First, Got, Limits, Look, Looked, NotShown, NotText, Picture, heading, offers,
};
use crate::cache::Cache;

const LOOK: KeyClass = KeyClass::P;
const ESC: KeyClass = KeyClass::Esc;
const READ_ON: KeyClass = KeyClass::CtrlR;

/// What stops nothing any more closes the preview after this.
const AFTER_STOP: Duration = Duration::from_millis(800);

fn key(class: KeyClass, held: Held) -> Input {
    Input::Key {
        key: class.example(),
        held,
        selected: Selected::Nothing,
    }
}

fn press(class: KeyClass) -> Input {
    key(class, Held::No)
}

fn bytes(bytes: &[u8]) -> Reply {
    Reply::Object {
        bytes: bytes.to_vec(),
        etag: "e1",
    }
}

/// All that a preview says, and its text, one line a row.
fn said(look: &Look) -> String {
    let mut lines = vec![look.key().to_owned()];
    lines.extend(heading(look));
    let trouble = look.trouble();
    lines.extend(trouble.words.map(str::to_owned));
    lines.extend(trouble.said.map(str::to_owned));
    if let Some(passage) = look.passage() {
        let text = passage.wrap(usize::MAX, &Chars(1));
        lines.extend((0..text.len()).map(|i| text.row(i).unwrap().to_owned()));
    }
    if let Some(entries) = look.entries() {
        lines.extend((0..entries.len()).map(|i| entries.row(i, &Chars(1)).unwrap().name));
    }
    lines.join("\n")
}

impl<S: PageSource> Harness<S> {
    fn gets(&self) -> usize {
        self.fixture().s3.objects.gets().len()
    }

    fn holds(&self, key: &str, reply: Reply) {
        self.fixture().s3.objects.put(key, reply);
    }

    /// What the open preview says.
    fn look_says(&self) -> Option<String> {
        self.app().look().map(said)
    }

    async fn looked(&mut self) {
        self.step_until(|h| h.app().look().is_none_or(|look| !look.is_fetching()))
            .await;
    }

    /// Preview the row of `key`, and wait for its answer.
    async fn look_at(&mut self, key: &str) {
        self.focus_on(Focus::Results).await;
        self.select_row(key).await;
        self.feed(press(LOOK));
        self.looked().await;
        assert_eq!(self.app().look().map(Look::key), Some(key));
    }
}

/// Two files and a common prefix, listed, with the keys in the results.
async fn listed() -> Harness<FakeKeyspace> {
    let mut h = Harness::listing(&["d/a", "d/b", "d/c/x"], "d/*").await;
    h.focus_on(Focus::Results).await;
    h
}

/// As [`listed`], in an app that shows images.
async fn listed_with(decode: Decode) -> Harness<FakeKeyspace> {
    let keys = ["d/a", "d/b", "d/c/x"].map(str::to_owned);
    let fixture = Fixture::over(|clock| Cache::new(FakeKeyspace::new(keys, 100), clock));
    let Fixture {
        clock: _,
        cache,
        s3,
    } = &fixture;
    let policy = ErrorPolicy::KeepGoing;
    let config = config(cache, s3, "bkt", "d/*", glob_options(100), policy, None);
    let mut h = Harness::on(fixture, config.showing_images(decode));
    h.run_to_end().await;
    h.focus_on(Focus::Results).await;
    h
}

const GIF: &[u8] = b"GIF89a\x01\0";

/// Decodes that wait to be let go, one for each message.
struct HeldDecodes {
    begun: Arc<AtomicUsize>,
    go: std::sync::mpsc::Sender<()>,
}

impl HeldDecodes {
    fn new() -> (Self, Decode) {
        let (go, wait) = std::sync::mpsc::channel();
        let begun = Arc::new(AtomicUsize::new(0));
        let (wait, counts) = (parking_lot::Mutex::new(wait), Arc::clone(&begun));
        let decode = move |_, _: &[u8], _: &Limits| {
            counts.fetch_add(1, Ordering::SeqCst);
            // An error is that the test is over.
            let _ = wait.lock().recv();
            Err(NotShown::Broken)
        };
        (HeldDecodes { begun, go }, Arc::new(decode))
    }

    fn begun(&self) -> usize {
        self.begun.load(Ordering::SeqCst)
    }

    async fn until_begun(&self, n: usize) {
        while self.begun() < n {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Any request that a key has begun has been sent by then.
const SENT: Duration = Duration::from_millis(1);

/// The invariant's name in ARCHITECTURE.md. Typed text is
/// `only_the_listed_strings_start_a_download`'s.
#[tokio::test(start_paused = true)]
async fn only_p_and_its_click_fetch() {
    let at = async |focus| {
        let mut h = listed().await;
        let hit = PrefixLimit::at(small(2), "*", 5);
        h.issue("d/*").await;
        h.feed(Input::Query(QueryEvent::LimitReached(hit)));
        h.run_to_end().await;
        h.focus_on(focus).await;
        h
    };
    let view = at(Focus::Results).await;
    let row = view.app().view().row_ref(Pane::Results, 0).unwrap();
    let clicks = [
        Target::Pattern,
        Target::Limit,
        Target::Download,
        Target::To,
        Target::Row(row),
        Target::Mark(row),
        Target::Back,
        Target::Look,
        Target::CloseLook,
        Target::Help(HelpClick::Open),
    ];
    let mut fetched = 0;
    for focus in Focus::ALL {
        let keys = KEY_CLASSES.iter().map(|&class| (Some(class), None));
        let clicks = clicks.iter().map(|&click| (None, Some(click)));
        for (class, click) in keys.chain(clicks) {
            let mut h = at(focus).await;
            h.feed(match (class, click) {
                (Some(class), _) => press(class),
                (None, Some(click)) => Input::Click(click),
                (None, None) => unreachable!(),
            });
            h.pass(SENT).await;
            let asks = class == Some(LOOK) || click == Some(Target::Look);
            let want = usize::from(asks && focus == Focus::Results);
            assert_eq!(h.gets(), want, "{focus:?} {class:?} {click:?}");
            assert_eq!(h.app().look().is_some(), want == 1, "{focus:?} {class:?}");
            fetched += want;
        }
    }
    assert_eq!(fetched, 2);
}

/// Rows V2 to V4: a common prefix, no row, and one that the wheel left off screen.
#[tokio::test(start_paused = true)]
async fn what_is_no_file_on_screen_is_not_fetched() {
    for act in [|| press(LOOK), || Input::Click(Target::Look)] {
        let mut h = listed().await;
        h.select_row("d/c/").await;
        h.feed(act());
        h.pass(SENT).await;
        let words = "d/c/\na prefix, not a file · Esc, then Tab: list what is under it";
        assert_eq!(h.look_says().as_deref(), Some(words));
        assert_eq!(h.gets(), 0);

        let mut h = Harness::listing(&["a"], "b*").await;
        h.focus_on(Focus::Results).await;
        h.feed(act());
        h.pass(SENT).await;
        assert!(h.app().look().is_none());

        let mut h = listed().await;
        h.feed(Input::Viewport(Viewport {
            results: 2,
            history: 1,
            count_line: true,
        }));
        let (pane, wheel) = (Pane::Results, Wheel::Down(3));
        h.feed(Input::Wheel { pane, wheel });
        assert!(h.app().view().results_scroll().off_screen());
        h.feed(act());
        h.pass(SENT).await;
        assert!(!h.app().view().results_scroll().off_screen());
        assert_eq!((h.app().look().is_some(), h.gets()), (false, 0));
        h.feed(act());
        h.pass(SENT).await;
        assert_eq!((h.app().look().is_some(), h.gets()), (true, 1));
    }

    // A file of the marked list.
    let mut h = listed().await;
    h.holds("d/b", bytes(b"of b"));
    h.mark("d/b").await;
    h.search("d/a").await;
    h.show_marked().await;
    h.feed(press(LOOK));
    h.looked().await;
    assert!(h.look_says().unwrap().ends_with("\nof b"));
}

/// How large the tar of [`cut_tar`] is.
const TAR: usize = 308_224;

/// Every state that an open preview can be in. An app that shows images has
/// what [`decode_of`] makes of [`GIF`].
fn states() -> Vec<(&'static str, Reply)> {
    let refuses = Reply::Refuses {
        status: 403,
        says: Some(("AccessDenied", "Not you")),
    };
    vec![
        ("fetching", Reply::Held { bytes: vec![b'x'] }),
        ("empty", bytes(b"")),
        ("text", bytes(b"one\ntwo\n")),
        ("no images", bytes(GIF)),
        ("picture", bytes(GIF)),
        ("too large", bytes(GIF)),
        ("too many pixels", bytes(GIF)),
        ("broken", bytes(GIF)),
        ("binary", bytes(b"a\0b")),
        ("gzip", bytes(b"\x1f\x8b\0")),
        ("other", bytes(b"%PDF-1.7")),
        ("not listed", bytes(b"PK\x03\x04")),
        ("list", bytes(&tar_of(3))),
        (
            "growing list",
            Reply::StopsAt {
                bytes: tar_of(200),
                etag: "e1",
                at: 100_000,
                then: Then::Waits,
            },
        ),
        ("cut list", cut_tar(100_000, Then::Breaks)),
        // What was asked for, of the one before.
        ("asked list", cut_tar(100_000, Then::Breaks)),
        ("refused", refuses),
    ]
}

fn decode_of(state: &'static str) -> Option<Decode> {
    let (width, height) = (1, 1);
    let made = move || match state {
        "picture" => Ok(Picture {
            width,
            height,
            pixels: vec![0; 4],
        }),
        "too large" => Err(NotShown::TooLarge),
        "too many pixels" => Err(NotShown::TooManyPixels {
            width,
            height,
            decoded: 4,
        }),
        _ => Err(NotShown::Broken),
    };
    (state != "no images").then(|| Arc::new(move |_, _: &[u8], _: &Limits| made()) as Decode)
}

/// Which of [`states`] `look` is in: a new `Got` fails to compile here.
fn state_of(got: Option<&Got>, look: &Look) -> &'static str {
    match got {
        Some(Got::Empty) => "empty",
        Some(Got::Text { .. }) => "text",
        Some(Got::Picture(..)) => "picture",
        Some(Got::PictureNotShown(_, why)) => match why {
            NotShown::NoImagesHere => "no images",
            NotShown::TooLarge => "too large",
            NotShown::TooManyPixels { .. } => "too many pixels",
            NotShown::Broken => "broken",
        },
        Some(Got::NotText(NotText::Binary)) => "binary",
        Some(Got::NotText(NotText::Gzip)) => "gzip",
        Some(Got::NotText(NotText::Other(_))) => "other",
        Some(Got::NotListed(_)) => "not listed",
        Some(Got::Archive { .. }) if look.is_asked() => "asked list",
        Some(Got::Archive { ended, .. }) => match ended {
            None => "growing list",
            Some(Ended::All) => "list",
            Some(_) => "cut list",
        },
        None if look.refusal().is_some() => "refused",
        None => "fetching",
    }
}

/// What a key or a click does to an open preview.
#[derive(Debug, PartialEq, Eq)]
enum Does {
    Nothing,
    Closes,
    Stops,
    ReadsOn,
    OpensSheet,
    /// Closes it, and is typed in the pattern box.
    Types,
    Scrolls(Move),
    Quits,
}

/// The table of ARCHITECTURE.md § TUI § Previewing a file § Its states, written
/// out.
fn look_row(class: KeyClass, state: &str) -> Does {
    use KeyClass as K;
    let step = match class {
        K::CtrlC => return Does::Quits,
        K::Esc if state == "asked list" => return Does::Stops,
        K::Esc => return Does::Closes,
        K::CtrlR => {
            return match state {
                "cut list" | "too large" | "too many pixels" => Does::ReadsOn,
                _ => Does::Nothing,
            };
        }
        K::D => {
            return match state {
                "fetching" | "growing list" | "asked list" | "refused" => Does::Nothing,
                _ => Does::OpensSheet,
            };
        }
        K::Up | K::ShiftUp | K::K => Move::Up,
        K::Down | K::ShiftDown | K::CtrlDown | K::J => Move::Down,
        K::PageUp => Move::PageUp,
        K::PageDown | K::Space => Move::PageDown,
        K::Home => Move::Home,
        K::End => Move::End,
        // V27.
        K::R | K::E | K::X | K::Char | K::Digit | K::ShiftChar | K::Question => {
            return match state {
                "asked list" => Does::Nothing,
                _ => Does::Types,
            };
        }
        K::CtrlO
        | K::CtrlL
        | K::Tab
        | K::BackTab
        | K::Right
        | K::RightNotAtEnd
        | K::CtrlRight
        | K::Left
        | K::LeftNotAtStart
        | K::CtrlLeft
        | K::Enter
        | K::Q
        | K::P
        | K::CtrlChar
        | K::AltChar
        | K::SuperChar
        | K::Backspace
        | K::F1
        | K::Unused => return Does::Nothing,
    };
    match state {
        "text" | "list" | "growing list" | "cut list" | "asked list" => Does::Scrolls(step),
        _ => Does::Nothing,
    }
}

/// The invariant's name in ARCHITECTURE.md: V6 to V10, V17, V21 to V23 and V25 to V28.
#[tokio::test(start_paused = true)]
async fn look_table_is_exhaustive() {
    let goes_on = cut_tar(100_000, Then::Waits);
    for (state, reply) in states() {
        let mut h = match decode_of(state) {
            Some(decode) => listed_with(decode).await,
            None => listed().await,
        };
        let row = h.app().view().row_ref(Pane::Results, 1).unwrap();
        let open = async |h: &mut Harness<_>| {
            h.holds("d/a", reply.clone());
            if state == "fetching" {
                h.select_row("d/a").await;
                h.feed(press(LOOK));
                h.pass(SENT).await;
            } else {
                h.look_at("d/a").await;
                if state.contains("cut") || state.contains("asked") {
                    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
                        .await;
                }
            }
            if state == "asked list" {
                h.holds("d/a", goes_on.clone());
                h.feed(press(READ_ON));
                h.pass(SENT).await;
            }
        };
        open(&mut h).await;
        let look = h.app().look().unwrap();
        assert_eq!(state_of(look.got(), look), state);
        let before = h.look_says();
        let pattern = h.app().pattern().value().to_owned();

        let mut did = async |input: Input| {
            let gets = h.gets();
            let was_asked = h.app().look().unwrap().is_asked();
            h.holds("d/a", goes_on.clone());
            let flow = h.feed(input);
            let look = h.app().look();
            let is_asked = look.is_some_and(Look::is_asked);
            let does = if h.app().sheet().is_some() {
                Some(Does::OpensSheet)
            } else if look.is_none() && h.app().focus() == Focus::Pattern {
                Some(Does::Types)
            } else if look.is_none() {
                Some(Does::Closes)
            } else if was_asked && !is_asked {
                Some(Does::Stops)
            } else if is_asked && !was_asked {
                Some(Does::ReadsOn)
            } else {
                None
            };
            h.pass(SENT).await;
            if does == Some(Does::Types) {
                // The one more character is at the end. Back to what it was.
                assert_eq!(h.app().pattern().value().len(), pattern.len() + 1);
                assert!(h.app().pattern().value().starts_with(&pattern));
                assert_eq!(h.gets(), gets);
                h.press(KeyCode::Backspace).await;
                h.run_to_end().await;
                h.focus_on(Focus::Results).await;
                open(&mut h).await;
                return Does::Types;
            }
            assert_eq!(h.app().focus(), Focus::Results);
            assert_eq!(h.app().pattern().value(), pattern);
            assert_eq!(h.gets(), gets + usize::from(does == Some(Does::ReadsOn)));
            assert_eq!((h.marks(), h.selected_file()), (0, 0));
            if let Some(does) = does {
                assert_eq!(flow, Flow::Continue);
                while h.app().look().is_some() || h.app().sheet().is_some() {
                    h.feed(press(ESC));
                    h.pass(AFTER_STOP).await;
                }
                open(&mut h).await;
                return does;
            }
            assert_eq!(h.look_says(), before);
            match flow {
                Flow::Continue => Does::Nothing,
                Flow::Scroll(step) => Does::Scrolls(step),
                Flow::Quit => Does::Quits,
                flow @ (Flow::Copy(_) | Flow::Back(_)) => panic!("{flow:?}"),
            }
        };
        for &class in KEY_CLASSES {
            let want = look_row(class, state);
            assert_eq!(did(press(class)).await, want, "{state} {class:?}");
        }
        for target in [
            Target::Pattern,
            Target::Limit,
            Target::Download,
            Target::To,
            Target::Row(row),
            Target::Mark(row),
            Target::Back,
            Target::Look,
        ] {
            let does = did(Input::Click(target)).await;
            assert_eq!(does, Does::Nothing, "{state} {target:?}");
        }
        for (target, class) in [
            (Target::CloseLook, ESC),
            (Target::DownloadLooked, KeyClass::D),
        ] {
            let does = did(Input::Click(target)).await;
            assert_eq!(does, look_row(class, state), "{state} {target:?}");
        }
        // One whose press was too early.
        let read_on = Input::Click(Target::ReadOn);
        assert_eq!(did(read_on).await, Does::Nothing, "{state}");
        let (pane, wheel) = (Pane::Results, Wheel::Down(1));
        for (name, input) in [
            ("press", Input::Press(PressOn::Elsewhere)),
            ("wheel", Input::Wheel { pane, wheel }),
            ("paste", Input::Paste("\u{c}d".to_owned())),
            ("tick", Input::Tick),
        ] {
            assert_eq!(did(input).await, Does::Nothing, "{state} {name}");
        }
        if state != "fetching" {
            // V17: it has its answer.
            let late = Input::Looked(Looked::First(First::Refused(LookRefusal::Lost)));
            assert_eq!(did(late).await, Does::Nothing, "{state}");
        }

        let hints = status::current_hints(h.app());
        let words: Vec<&str> = hints.iter().map(|hint| hint.words).collect();
        let offered = status::offer_hints(h.app());
        for class in [READ_ON, KeyClass::D] {
            let is_named = offered.iter().any(|hint| match class {
                READ_ON => hint.short.starts_with("Ctrl-R: "),
                _ => hint.to_string() == "d: download",
            });
            let does = look_row(class, state) != Does::Nothing;
            assert_eq!(is_named, does, "{state} {offered:?}");
        }
        let want = match state {
            "fetching" => "Esc: stop",
            "asked list" => "↑↓ PgUp PgDn: scroll · Esc: stop",
            "text" | "list" | "growing list" | "cut list" => "↑↓ PgUp PgDn: scroll · Esc: back",
            _ => "Esc: back",
        };
        assert_eq!(words.join(" · "), want);
        for class in hints.iter().flat_map(|hint| hint.keys) {
            assert_ne!(look_row(*class, state), Does::Nothing, "{state} {class:?}");
        }
    }

    // With none open.
    let mut h = listed().await;
    h.feed(Input::Looked(Looked::First(First::Refused(
        LookRefusal::Lost,
    ))));
    assert!(h.app().look().is_none());
}

/// Rows V13 to V16.
#[tokio::test(start_paused = true)]
async fn a_question_is_answered_over_a_preview() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.holds("d/whole-1", bytes(b"one\ntwo\n"));
    h.look_at("d/whole-1").await;
    let asked = Some(Question::Quit(QuitBy::Window));
    for (input, flow) in [
        (press(ESC), Flow::Continue),
        (press(KeyClass::Q), Flow::Continue),
        (press(KeyClass::Down), Flow::Scroll(Move::Down)),
    ] {
        h.feed(Input::Close);
        assert_eq!(h.asked(), asked);
        assert_eq!(h.feed(Input::Press(PressOn::Elsewhere)), Flow::Continue);
        assert_eq!(h.asked(), asked, "a press withdraws nothing");
        assert_eq!(h.feed(input), flow);
        assert_eq!(h.asked(), None);
        assert!(h.app().look().is_some());
    }
    // A letter withdraws it, and is typed.
    h.feed(Input::Close);
    h.press(KeyCode::Char('z')).await;
    assert_eq!(h.asked(), None);
    assert!(h.app().look().is_none());
    assert!(h.app().pattern().value().ends_with('z'));
    h.focus_on(Focus::Results).await;
    h.look_at("d/whole-1").await;
    // Nor does the rest of an Esc that is held as it says no.
    h.feed(Input::Close);
    for held in [Held::No, Held::Yes] {
        h.feed(key(ESC, held));
        assert!(h.app().look().is_some());
    }

    h.feed(Input::Close);
    tokio::time::advance(DOUBLE_CLICK).await;
    let yes = h.app().view().answer(Says::Yes).unwrap();
    // Close is none of its answers.
    h.feed(Input::Click(Target::CloseLook));
    assert!(h.app().look().is_none());
    assert_eq!(h.asked(), asked);
    h.feed(press(ESC));
    h.look_at("d/whole-1").await;
    h.feed(Input::Close);
    let next = h.app().view().answer(Says::Yes).unwrap();
    assert_ne!(yes, next);
    tokio::time::advance(DOUBLE_CLICK).await;
    h.feed(Input::Press(PressOn::Answer));
    assert_eq!(h.feed(Input::Click(Target::Answer(next))), Flow::Quit);
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn a_late_answer_is_never_shown() {
    let mut h = listed().await;
    let first = b"first".to_vec();
    h.holds("d/a", Reply::Held { bytes: first });
    h.holds("d/b", bytes(b"second"));
    h.feed(press(LOOK));
    h.pass(SENT).await;
    let reading = "d/a\n0 B · 1970-01-01T00:00:00Z · reading";
    assert_eq!(h.look_says().as_deref(), Some(reading));
    h.feed(press(ESC));
    h.feed(press(KeyClass::Down));
    h.feed(press(LOOK));
    h.fixture().s3.objects.release.notify_waiters();
    h.looked().await;
    let second = h.look_says().unwrap();
    assert!(second.starts_with("d/b\n"), "{second}");
    assert!(second.ends_with("\nsecond"), "{second}");
    h.fixture().s3.objects.release.notify_waiters();
    h.pass(STOP_WAIT).await;
    assert_eq!(h.look_says(), Some(second));
}

/// The invariant's name in ARCHITECTURE.md: V8 and V11.
#[tokio::test(start_paused = true)]
async fn every_way_out_of_a_preview_stops_it() {
    let held = || Reply::Held { bytes: vec![b'x'] };
    for way in [press(ESC), Input::Click(Target::CloseLook)] {
        let mut h = listed().await;
        h.holds("d/a", held());
        h.feed(press(LOOK));
        h.pass(SENT).await;
        assert_eq!(h.driver().runs().len(), 1);
        h.feed(way);
        h.pass(SENT).await;
        assert_eq!(h.driver().runs().len(), 0);
    }

    // While a list grows by itself: nothing more of the body is read.
    for way in [press(ESC), Input::Click(Target::CloseLook)] {
        let mut h = listed().await;
        let (at, then) = (100_000, Then::Waits);
        let (bytes, etag) = (tar_of(20_000), "e1");
        h.holds(
            "d/a",
            Reply::StopsAt {
                bytes,
                etag,
                at,
                then,
            },
        );
        h.look_at("d/a").await;
        assert_eq!(h.driver().runs().len(), 1);
        h.feed(way);
        h.fixture().s3.objects.release.notify_waiters();
        h.pass(SENT).await;
        assert_eq!(h.driver().runs().len(), 0);
        assert!(h.app().look().is_none());
        assert_eq!(
            h.fixture().s3.objects.sent(),
            crate::app::look::LOOK_BYTES + at
        );
    }

    // Nor while what was asked for is read, of each kind, whatever stops it.
    for is_image in [false, true] {
        for stop in [
            Some(press(ESC)),
            Some(Input::Click(Target::CloseLook)),
            None,
        ] {
            let mut h = asked_for(is_image).await;
            let sent = h.fixture().s3.objects.sent();
            let closes = stop.is_none();
            match stop {
                Some(stop) => drop(h.feed(stop)),
                None => h.driver_mut().close().await,
            }
            h.fixture().s3.objects.release.notify_waiters();
            h.pass(SENT).await;
            assert_eq!(h.driver().runs().len(), 0, "{is_image}");
            assert_eq!(h.fixture().s3.objects.sent(), sent, "{is_image}");
            assert!(closes || !h.app().look().unwrap().is_asked());
        }
    }

    // The driver waits for one that is slow to end, closed before or not.
    for closed_before in [false, true] {
        let mut h = listed().await;
        h.holds("d/a", held());
        h.feed(press(LOOK));
        h.pass(SENT).await;
        let runs = h.driver().runs();
        let slow = runs[0].hold_task();
        if closed_before {
            h.feed(press(ESC));
            // Another one drops no run that still goes on.
            h.feed(press(LOOK));
            h.feed(press(ESC));
        }
        let began = tokio::time::Instant::now();
        h.driver_mut().close().await;
        assert_eq!(began.elapsed(), STOP_WAIT, "{closed_before}");
        drop(slow);
        h.driver_mut().close().await;
        assert_eq!(began.elapsed(), STOP_WAIT, "{closed_before}");
        assert_eq!(h.driver().runs().len(), 0);
    }
}

/// The invariant's name in ARCHITECTURE.md. Not on a paused clock, which stands
/// still while blocking work runs. Of `every_way_out_of_a_preview_stops_it`, it has
/// what a decode adds.
#[tokio::test]
async fn text_opens_while_a_decode_is_held() {
    let (held, decode) = HeldDecodes::new();
    let mut h = listed_with(decode).await;
    h.holds("d/a", bytes(GIF));
    h.holds("d/b", bytes(b"text"));
    h.feed(press(LOOK));
    held.until_begun(1).await;
    h.feed(press(ESC));
    h.look_at("d/b").await;
    assert!(h.look_says().unwrap().ends_with("\ntext"));
    h.feed(press(ESC));

    // A second image waits for the first, which goes on though it is closed.
    h.select_row("d/a").await;
    h.feed(press(LOOK));
    h.pass(Duration::from_millis(20)).await;
    assert_eq!((held.begun(), h.gets()), (1, 3));
    assert_eq!(h.driver().runs().len(), 2);
    held.go.send(()).unwrap();
    held.until_begun(2).await;
    assert!(h.app().look().unwrap().is_fetching());

    // The driver waits for the one that has begun.
    let mut closing = std::pin::pin!(h.driver_mut().close());
    let soon = Duration::from_millis(20);
    assert!(tokio::time::timeout(soon, &mut closing).await.is_err());
    held.go.send(()).unwrap();
    closing.await;
    assert_eq!(h.driver().runs().len(), 0);
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn a_held_key_closes_a_preview_and_nothing_more() {
    for marks in [0, 1] {
        let mut h = listed().await;
        if marks > 0 {
            h.mark("d/b").await;
        }
        h.holds("d/a", bytes(b"text"));
        h.look_at("d/a").await;
        for held in [Held::No, Held::Yes, Held::Yes] {
            assert_eq!(h.feed(key(KeyClass::Q, held)), Flow::Continue);
            assert!(h.app().look().is_some());
        }
        for held in [Held::No, Held::Yes, Held::Yes, Held::Yes] {
            assert_eq!(h.feed(key(ESC, held)), Flow::Continue);
            assert!(h.app().look().is_none());
            assert_eq!((h.asked(), h.marks()), (None, marks));
        }
        // A new press is the results' again.
        h.feed(press(ESC));
        let asks = (marks > 0).then_some(Question::ClearMarks);
        assert_eq!((h.asked(), h.marks()), (asks, marks));
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn new_rows_leave_the_preview_alone() {
    let mut h = listed().await;
    h.holds("d/a", bytes(b"text"));
    // What was typed is searched for once the preview is open.
    h.type_text("zz").await;
    assert!(h.app().view().typing());
    h.look_at("d/a").await;
    let says = h.look_says();
    let seen = h
        .step_until(|h| !h.app().view().typing() && phase(h) == "Ended")
        .await;
    assert!(seen.contains(&"deadline"), "{seen:?}");
    assert_eq!(h.app().view().results_len(), 0);
    h.feed(Input::Tick);
    assert_eq!(h.look_says(), says);
    h.feed(press(ESC));
    assert_eq!(
        (h.app().look().is_none(), h.app().focus()),
        (true, Focus::Results)
    );
}

/// Row V7. Nothing else ends with it.
#[tokio::test(start_paused = true)]
async fn a_preview_whose_task_panics_says_so() {
    let mut h = listed().await;
    h.holds("d/a", Reply::Panics);
    h.look_at("d/a").await;
    let says = h.look_says().unwrap();
    assert!(says.ends_with("\ns3glob failed while reading it"), "{says}");

    // A decoder that does is no different, and another can run after it.
    let mut h = listed_with(Arc::new(|_, _, _| {
        panic!("a decode panicked, as the test asked")
    }))
    .await;
    h.holds("d/a", bytes(GIF));
    for _ in 0..2 {
        h.look_at("d/a").await;
        assert_eq!(h.look_says(), Some(says.clone()));
        h.feed(press(ESC));
    }
}

/// A preview of "d/a" that reads on because it was asked to: a tar, whose list shows
/// already, or an image. 200 kB of it have come, and the rest does when it is let go.
async fn asked_for(is_image: bool) -> Harness<FakeKeyspace> {
    let mut h = offered(is_image).await;
    h.pass(DOUBLE_CLICK).await;
    h.holds("d/a", kept(is_image, 200_000, Then::Waits));
    h.feed(press(READ_ON));
    h.step_until(|h| h.look_says().unwrap().contains("reading: 200 kB of "))
        .await;
    h
}

/// Rows V25 and V28: text that is typed while what was asked for is read starts no
/// download with a `d` that comes after the read's end, however late. A text of commands
/// alone does, as in § What typed text can start.
#[tokio::test(start_paused = true)]
async fn text_typed_over_an_asked_read_starts_no_download() {
    for late in [Duration::ZERO, Duration::from_secs(60)] {
        for (typed, opens) in [("ro", false), ("Z", false), ("djkpq ", true), ("", true)] {
            let mut h = asked_for(false).await;
            for c in typed.chars() {
                h.press(KeyCode::Char(c)).await;
            }
            assert!(h.app().look().unwrap().is_asked(), "{typed}");
            h.feed(press(ESC));
            assert!(!h.app().look().unwrap().is_asked(), "{typed}");
            h.pass(late).await;
            h.press(KeyCode::Char('d')).await;
            assert_eq!(h.app().sheet().is_some(), opens, "{typed:?} {late:?}");
            // Nor does the hint name a key that does nothing.
            let named = crate::app::status::offer_hints(h.app());
            assert!(named.iter().all(|hint| hint.short != "d: download"));
            if !opens {
                h.press(KeyCode::Enter).await;
                assert!(h.app().look().is_some());
                assert!(h.app().view().downloads().is_empty());
                // A click is no text.
                h.feed(Input::Click(Target::DownloadLooked));
                assert!(h.app().sheet().is_some());
            }
        }
    }
}

/// What [`offered`] is of, of which only the first `at` bytes come.
fn kept(is_image: bool, at: usize, then: Then) -> Reply {
    let bytes = if is_image {
        [GIF, &vec![1; 300_000]].concat()
    } else {
        tar_of(200)
    };
    let etag = "e1";
    Reply::StopsAt {
        bytes,
        etag,
        at,
        then,
    }
}

/// A preview of "d/a" that offers to read on: a tar, whose list was cut, or an image.
async fn offered(is_image: bool) -> Harness<FakeKeyspace> {
    let mut h = listed_with(decode_of("too many pixels").unwrap()).await;
    h.mark("d/b").await;
    let at = if is_image { usize::MAX } else { 100_000 };
    h.holds("d/a", kept(is_image, at, Then::Breaks));
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    h
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn only_ctrl_r_and_a_late_click_read_on() {
    let cut = async || {
        let h = listed().await;
        h.holds("d/a", cut_tar(100_000, Then::Breaks));
        h
    };
    let click = |h: &mut Harness<_>| {
        h.feed(Input::Press(PressOn::ReadOn));
        h.feed(Input::Click(Target::ReadOn));
    };

    // `p` that is held over the opening, and a paste.
    let mut h = cut().await;
    h.look_at("d/a").await;
    for held in [Held::Yes, Held::Unknown] {
        for _ in 0..20 {
            h.feed(key(LOOK, held));
            h.pass(Duration::from_millis(30)).await;
        }
    }
    let (gets, says) = (h.gets(), h.look_says());
    assert!(!offers(h.app().look().unwrap()).read_on.is_none());
    h.feed(Input::Paste("\u{12}r\u{12}".to_owned()));
    h.pass(SENT).await;
    assert_eq!((h.gets(), h.look_says()), (gets, says));
    // What is typed for a glob goes to the pattern box.
    for c in "rod*/{a,r}?[0-9] ".chars() {
        h.feed(Input::Key {
            key: Key::new(KeyCode::Char(c), Modifiers::NONE),
            held: Held::Unknown,
            selected: Selected::Nothing,
        });
    }
    h.pass(SENT).await;
    assert_eq!(h.gets(), gets);
    assert!(h.app().look().is_none() && h.app().sheet().is_none());
    assert!(h.app().pattern().value().ends_with("rod*/{a,r}?[0-9] "));

    // A click where the offer has just appeared, and each of a double one.
    let mut h = cut().await;
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    let gets = h.gets();
    for wait in [0, 200, 250] {
        h.pass(Duration::from_millis(wait)).await;
        click(&mut h);
        h.pass(SENT).await;
        assert_eq!(h.gets(), gets, "{wait}");
    }
    h.pass(DOUBLE_CLICK).await;
    // A click whose press was on nothing.
    h.feed(Input::Click(Target::ReadOn));
    h.pass(SENT).await;
    assert_eq!(h.gets(), gets);
    h.holds("d/a", cut_tar(200_000, Then::Waits));
    click(&mut h);
    h.pass(SENT).await;
    assert_eq!(h.gets(), gets + 1);
    let last = h.fixture().s3.objects.gets().pop().unwrap();
    assert_eq!(last.etag.as_deref(), Some("e1"));
    assert_eq!(last.range, Some(format!("bytes=0-{}", TAR - 1)));

    // The key does so at once, and its repeats nothing.
    let mut h = cut().await;
    h.look_at("d/a").await;
    h.step_until(|h| offers(h.app().look().unwrap()).read_on.is_some())
        .await;
    let gets = h.gets();
    h.feed(press(READ_ON));
    for _ in 0..20 {
        h.pass(Duration::from_millis(30)).await;
        h.feed(key(READ_ON, Held::Unknown));
    }
    // It broke off again meanwhile, and offers the same.
    assert!(offers(h.app().look().unwrap()).read_on.is_some());
    assert_eq!(h.gets(), gets + 1);
}

/// The invariant's name in ARCHITECTURE.md: V21 and V24.
#[tokio::test(start_paused = true)]
async fn esc_stops_then_closes() {
    let ms = Duration::from_millis;
    for is_image in [false, true] {
        for held in [Held::Yes, Held::Unknown] {
            for first in [200, 700] {
                let mut h = asked_for(is_image).await;
                let case = format!("{is_image} {held:?} {first}");
                h.feed(key(ESC, if held == Held::Yes { Held::No } else { held }));
                let says = h.look_says().unwrap();
                let words = if is_image {
                    "a GIF image: too large to decode: 1 × 1 pixels"
                } else {
                    "tar · the first 130 files, from the first 200 kB: stopped"
                };
                assert!(says.contains(words), "{case}: {says}");
                assert!(offers(h.app().look().unwrap()).read_on.is_some());
                h.pass(ms(first)).await;
                for _ in 0..40 {
                    h.feed(key(ESC, held));
                    h.pass(ms(30)).await;
                }
                assert_eq!(h.look_says(), Some(says), "{case}");
                assert_eq!((h.asked(), h.marks()), (None, 1), "{case}");
                h.pass(ms(200)).await;
                h.feed(key(ESC, if held == Held::Yes { Held::No } else { held }));
                assert!(h.app().look().is_none(), "{case}");
                assert_eq!((h.asked(), h.marks()), (None, 1), "{case}");
            }
        }

        // It ends by itself just before somebody stops it.
        for held in [Some(Held::No), Some(Held::Unknown), None] {
            let mut h = asked_for(is_image).await;
            h.fixture().s3.objects.release.notify_waiters();
            h.step_until(|h| !h.app().look().unwrap().is_asked()).await;
            let stop = || held.map_or(Input::Click(Target::CloseLook), |held| key(ESC, held));
            for wait in [0, 300, 499] {
                h.pass(ms(wait)).await;
                h.feed(stop());
                assert!(h.app().look().is_some(), "{is_image} {held:?} {wait}");
            }
            h.pass(ms(200)).await;
            h.feed(stop());
            assert!(h.app().look().is_none(), "{is_image} {held:?}");
        }
    }
}

/// The invariant's name in ARCHITECTURE.md.
#[tokio::test(start_paused = true)]
async fn a_read_that_breaks_off_keeps_the_list() {
    let refuses = Reply::Refuses {
        status: 403,
        says: Some(("AccessDenied", "Not you")),
    };
    for is_image in [false, true] {
        for (reply, words) in [
            (kept(is_image, 100_000, Then::Breaks), "bytes were received"),
            (refuses.clone(), "AccessDenied: Not you"),
        ] {
            let mut h = offered(is_image).await;
            let look = h.app().look().unwrap();
            let (offer, shown) = (offers(look), look.entries().cloned());
            h.holds("d/a", reply);
            h.feed(press(READ_ON));
            while h.app().look().unwrap().is_asked() {
                h.step().await;
            }
            let look = h.app().look().unwrap();
            let says = said(look);
            assert_eq!(look.entries().cloned(), shown);
            assert!(!is_image || says.contains("1 × 1 pixels"), "{says}");
            assert!(says.contains(words), "{says}");
            assert_eq!(offers(look), offer, "{says}");
        }
    }
}

/// The invariant's name in ARCHITECTURE.md: V25 and V26.
#[tokio::test(start_paused = true)]
async fn the_sheet_is_of_the_file_looked_at() {
    let paths = [
        ("from first glob", "out/b.zip"),
        ("absolute", "out/d/sub/b.zip"),
        ("shortest", "out/b.zip"),
    ];
    for from_marks in [false, true] {
        for by_key in [false, true] {
            let mut h = Harness::listing(&["d/sub/a", "d/sub/b.zip", "e/x"], "d/sub/*").await;
            h.focus_on(Focus::Results).await;
            h.holds("d/sub/b.zip", bytes(b"PK\x03\x04"));
            if from_marks {
                h.mark("d/sub/b.zip").await;
                h.search("e/*").await;
                h.show_marked().await;
            } else {
                // It is searched for once the preview is open.
                h.focus_on(Focus::Pattern).await;
                h.type_text("zz").await;
            }
            if from_marks {
                h.feed(press(LOOK));
                h.looked().await;
            } else {
                h.look_at("d/sub/b.zip").await;
            }
            h.step_until(|h| !h.app().view().typing()).await;
            h.feed(if by_key {
                press(KeyClass::D)
            } else {
                Input::Click(Target::DownloadLooked)
            });
            assert!(h.app().look().is_none());
            let requests = h.gets();
            h.feed(press(KeyClass::Down));
            h.type_text("out").await;
            h.feed(press(KeyClass::Down));
            for (words, path) in paths {
                let (sheet, view) = (h.app().sheet().unwrap(), h.app().view());
                assert_eq!(sheet::what_words(sheet, view), "d/sub/b.zip");
                assert_eq!(sheet.paths_words(), words);
                let plan = sheet::plan(sheet, view).unwrap();
                assert_eq!(plan.total().objects, 1);
                let lines = plan.preview(5).lines;
                assert_eq!(lines, [sheet::PreviewLine::Path(path.to_owned())]);
                h.feed(press(KeyClass::Right));
            }
            assert_eq!(h.gets(), requests);

            // Without a directory it can't, and Esc is back to the results.
            h.feed(press(KeyClass::Up));
            for _ in 0..3 {
                h.feed(press(KeyClass::Backspace));
            }
            let sheet = h.app().sheet().unwrap();
            let refused = sheet::plan(sheet, h.app().view()).unwrap_err();
            assert_eq!(refused, sheet::StartRefusal::NoDestination);
            h.feed(press(ESC));
            assert!(h.app().sheet().is_none() && h.app().look().is_none());
            assert_eq!(h.app().focus(), Focus::Results);
        }
    }

    // What starts is the one file, under the glob that found it.
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/a", "d/whole-1"], "d/*", dir.path()).await;
    h.feed(press(ESC));
    h.holds("d/whole-1", bytes(b"PK\x03\x04"));
    h.look_at("d/whole-1").await;
    h.feed(press(KeyClass::D));
    h.feed(press(KeyClass::Enter));
    assert_eq!(h.app().focus(), Focus::History);
    let [download] = h.app().view().downloads() else {
        panic!("not one download");
    };
    assert_eq!(
        *download.of(),
        crate::app::downloads::DownloadOf::Glob("d/*".to_owned())
    );
}
