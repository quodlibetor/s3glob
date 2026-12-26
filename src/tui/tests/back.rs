//! Leaving a bucket for the start screen, in cells: ARCHITECTURE.md § The start
//! screen § Back from an open bucket. What asks, what is stopped and what the start
//! screen has then is the core's to test.

use assert_fs::TempDir;
use futures_util::StreamExt as _;
use ratatui::layout::Size;

use super::mouse::{LEFT_DOWN, LEFT_UP};
use super::*;
use crate::tui::reader::Reader;
use crate::tui::{Ending, show};
use s3glob::app::driver::STOP_WAIT;

const BACK: &str = " ◂ Back: Ctrl-O ┐";

/// How it ends when `way` comes while a bucket is left whose download doesn't stop
/// in time, or the text that it goes back with. The keys of `before` are pressed
/// meanwhile.
async fn left_with(
    before: &[Event],
    way: impl FnOnce(UnboundedSender<io::Result<Event>>, UnboundedSender<Stop>),
) -> Result<String, anyhow::Result<()>> {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let stuck = h.hold_download(0);
    h.send_key(KeyClass::CtrlO.example());
    h.key(KeyCode::Char('y'));
    let Harness {
        screen,
        keys,
        mut events,
        stop,
        mut stops,
        fixture,
    } = h;
    let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
    let began = Instant::now();
    // A clone keeps an input from ending that this doesn't end.
    let (_keys, _stop) = (keys.clone(), stop.clone());
    let come = async {
        tokio::time::sleep(STOP_WAIT / 2).await;
        for event in before {
            keys.unbounded_send(Ok(event.clone())).unwrap();
        }
        way(keys, stop);
    };
    let clock = &*fixture.clock;
    let copy = |_: &str, _| panic!("nothing is copied");
    let shows = show(&mut terminal, screen, &mut events, &mut stops, clock, copy);
    let (shown, ()) = tokio::join!(shows, come);
    let last = terminal.backend().buffer().clone();
    assert!(row(&last, HEIGHT - 4).ends_with(BACK));
    assert!(!row(&last, HEIGHT - 3).contains("go back?"));
    let ended = match shown {
        Ok(text) => Ok(text),
        Err(ending) => {
            assert_eq!(began.elapsed(), STOP_WAIT / 2, "it ends at once");
            let mut restored_at = None;
            let restore = || {
                restored_at = Some(began.elapsed());
                Ok(())
            };
            let ended = Ending::finish(ending, terminal, restore, events).await;
            assert_eq!(restored_at, Some(STOP_WAIT / 2));
            Err(ended)
        }
    };
    assert_eq!(began.elapsed(), STOP_WAIT, "the bucket is waited for");
    drop(stuck);
    ended
}

/// B9 and B10: each end of the TUI, with the status that it has in an open bucket.
/// Nothing else that comes does anything.
#[tokio::test(start_paused = true)]
async fn an_end_while_leaving_ends_the_app() {
    let mouse = |kind, column, row| {
        Event::Mouse(MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        })
    };
    let typed = |class: KeyClass| Event::Key(event_of(class.example()));
    let others = [
        typed(KeyClass::Q),
        typed(KeyClass::Esc),
        typed(KeyClass::CtrlO),
        typed(KeyClass::Enter),
        released(KeyCode::Char('y')),
        mouse(LEFT_DOWN, WIDTH - 5, HEIGHT - 4),
        mouse(LEFT_UP, WIDTH - 5, HEIGHT - 4),
        mouse(MouseEventKind::ScrollDown, 5, 5),
        Event::Paste("text".to_owned()),
        Event::Resize(10, 10),
    ];
    let back = left_with(&others, |_, _| {}).await;
    assert_eq!(back.unwrap(), "bkt/d/*");

    let ended = |left: Result<String, anyhow::Result<()>>| left.unwrap_err();
    let of = |ended: anyhow::Result<()>| ended.map_err(|e| e.to_string());
    let by_key = left_with(&others, |keys, _| {
        keys.unbounded_send(Ok(typed(KeyClass::CtrlC))).unwrap();
    });
    assert_eq!(of(ended(by_key.await)), Ok(()));
    let input_ends = left_with(&[], |keys, _| keys.close_channel());
    assert_eq!(of(ended(input_ends.await)), Ok(()));
    let input_fails = left_with(&[], |keys, _| {
        let error = io::Error::other("no more input");
        keys.unbounded_send(Err(error)).unwrap();
    });
    assert_eq!(
        of(ended(input_fails.await)),
        Err("no more input".to_owned())
    );
    for stop in [Stop::Signal(StopSignal::Terminate), Stop::InputEnded] {
        let stopped = left_with(&[], |_, stops| stops.unbounded_send(stop).unwrap());
        assert_eq!(of(ended(stopped.await)), Err(stop.to_string()));
    }
}

/// All that was read before the bucket has closed is dropped, however much it is,
/// though this has closed as soon as it is asked; and nothing that comes after.
#[tokio::test]
async fn what_is_typed_for_a_bucket_is_not_for_the_start_screen() {
    let (h, _fake) = Harness::fake(&KEYS, 100);
    let Harness {
        screen,
        mut stops,
        fixture,
        ..
    } = h;
    let (read, reading) = std::sync::mpsc::channel();
    let mut typed = [KeyClass::CtrlO].into_iter().chain([KeyClass::Char; 1000]);
    let (last, after) = std::sync::mpsc::channel();
    let mut events = Reader::over(move |_| {
        let next = typed.next().or_else(|| {
            let _ = read.send(());
            after.recv().ok()
        });
        Ok(next.map(|class: KeyClass| Event::Key(event_of(class.example()))))
    });
    while reading.try_recv().is_err() {
        tokio::task::yield_now().await;
    }
    let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
    let clock = &*fixture.clock;
    let copy = |_: &str, _| panic!("nothing is copied");
    let shows = show(&mut terminal, screen, &mut events, &mut stops, clock, copy);
    assert_eq!(shows.await.ok().unwrap(), "bkt/");
    last.send(KeyClass::Enter).unwrap();
    let event = events.next().await.unwrap().unwrap();
    assert_eq!(event, Event::Key(event_of(KeyClass::Enter.example())));
}

/// In the border's right end on any terminal with room for a name, whatever the
/// name, the settings and what else is shown, but not over the open sheet; and each
/// of its cells goes back, and none beside it.
#[tokio::test(start_paused = true)]
async fn back_is_always_shown() {
    let long = format!("company{}logs", "-".repeat(52));
    let set = [
        "--region=garage",
        "--force-path-style",
        "--delimiter=|",
        "--no-cross-delim",
    ];
    for (bucket, flags) in [("bkt", &[][..]), ("bkt", &set), (&long, &[]), (&long, &set)] {
        for width in (0..=100).chain([200]) {
            let size = Size::new(width, 24);
            let driver = super::start::opened(flags, bucket).await;
            let mut screen = Screen::over(driver, clipboard::Env::plain(), size);
            let mut terminal = Terminal::new(TestBackend::new(width, size.height)).unwrap();
            let mut border = |screen: &Screen<_>| {
                terminal.draw(|frame| screen.draw(frame, at(0))).unwrap();
                row(terminal.backend().buffer(), size.height - 4)
            };
            let line = border(&screen);
            assert_eq!(line.ends_with(BACK), width >= 32, "{width}: {line}");
            if width < 32 {
                continue;
            }
            assert!(line.starts_with("┌ s"), "{line}");
            let whole = line.contains(&format!("s3://{bucket} "));
            assert!(whole || line.contains('…'), "{line}");
            if width != 80 {
                continue;
            }
            let click = |x, y| {
                Input::Terminal(Event::Mouse(MouseEvent {
                    kind: LEFT_DOWN,
                    column: x,
                    row: y,
                    modifiers: KeyModifiers::NONE,
                }))
            };
            for x in 0..width {
                for y in [size.height - 5, size.height - 4, size.height - 3] {
                    let is_back = y == size.height - 4 && (width - 17..width - 1).contains(&x);
                    let flow = screen.apply(click(x, y)).unwrap();
                    assert_eq!(matches!(flow, Flow::Back(_)), is_back, "{x} {y}");
                }
            }
        }
    }

    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    let border = |h: &Harness<_>| row(&h.screen(), HEIGHT - 4);
    h.list("foo/*").await;
    h.mark("foo/a").await;
    for focus in [
        Focus::Pattern,
        Focus::Download,
        Focus::Results,
        Focus::History,
    ] {
        h.focus_on(focus).await;
        assert!(border(&h).ends_with(BACK), "{focus:?}");
    }
    h.send_key(KeyClass::CtrlO.example());
    h.step().await;
    assert!(h.status().contains("go back? clears 1 mark"));
    assert!(border(&h).ends_with(BACK));
    h.press(KeyCode::Esc).await;
    h.open_sheet().await;
    assert!(border(&h).ends_with("──┐"), "{}", border(&h));
}
