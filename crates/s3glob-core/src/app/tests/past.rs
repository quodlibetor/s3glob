//! The history across runs, through the driver: row 49 and H12 to H14 of
//! ARCHITECTURE.md § TUI § History. The log is a file of the test's own.

use super::*;
use crate::cache::Cache;
use std::path::PathBuf;

/// An app over `source` whose query log is at `log`.
fn logging<S: PageSource>(source: S, log: PathBuf) -> Harness<S> {
    Harness::with_log(
        "bkt",
        |clock| Cache::new(source, clock),
        "",
        glob_options(10_000),
        ErrorPolicy::KeepGoing,
        Some(log),
    )
}

fn keys() -> FakeKeyspace {
    FakeKeyspace::new(KEYS.iter().map(|k| (*k).to_owned()), 10)
}

fn lines(log: &std::path::Path) -> Vec<String> {
    let text = std::fs::read_to_string(log).unwrap();
    let lines = text.lines().filter(|line| !line.is_empty());
    lines.map(str::to_owned).collect()
}

fn globs<S: PageSource>(h: &Harness<S>) -> Vec<&str> {
    h.history().into_iter().map(|(glob, _)| glob).collect()
}

/// Row 49, H12 and H2. The first app leaves the two of its queries that
/// matched something. The next shows them once the log is read, in every
/// phase, below its own and without moving a person who is in the history, and
/// runs them again.
#[tokio::test(start_paused = true)]
async fn past_queries_show_below_this_runs_and_run_again() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("state/queries.jsonl");
    let mut first = logging(keys(), log.clone());
    first.step_until(|h| !h.driver.reads_log()).await;
    assert_eq!(first.app().view().history_len(), 0);
    first.search("foo/*").await;
    first.search("bar/*").await;
    first.search("none/*").await;
    first.driver_mut().stop_downloads().await;
    drop(first);

    for kind in PHASES {
        let mut h = logging(keys(), log.clone());
        let past = h.driver_mut().take_past().unwrap().await.unwrap();
        // So that the history's window can be off its top.
        h.feed(Input::Viewport(Viewport {
            results: 10,
            history: 3,
            count_line: true,
        }));
        let mut want = vec!["bar/*", "foo/*"];
        if kind != PhaseKind::Idle {
            h.search("foo/b").await;
            h.search("foo/c").await;
            h.search("bar/x").await;
            h.issue("foo/a").await;
            h.focus_history().await;
            // The first row of the last window.
            h.press(KeyCode::End).await;
            h.press(KeyCode::Up).await;
            h.press(KeyCode::Up).await;
            if matches!(kind, PhaseKind::Ending | PhaseKind::Ended) {
                h.step_until(|h| phase(h) == format!("{kind:?}")).await;
            }
            want.splice(0..0, ["foo/a", "bar/x", "foo/c", "foo/b"]);
        }
        let before = h.app().view().history_scroll();
        assert_eq!(phase(&h), format!("{kind:?}"));
        h.feed(Input::Past(past));
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert_eq!(globs(&h), want, "{kind:?}");
        // With nothing run yet, the newest past one.
        let selected = if kind == PhaseKind::Idle {
            "bar/*"
        } else {
            assert_eq!(before.offset(), 1, "{kind:?}");
            "bar/x"
        };
        assert_eq!(h.selected_glob().as_deref(), Some(selected), "{kind:?}");
        assert_eq!(h.app().view().history_scroll(), before, "{kind:?}");
        h.until_quiet().await;
        let last = want.len() - 1;
        assert_eq!(h.entry_line_of(last), "  3 matches · ran just now");
        h.fixture.clock.set(1000 + 3 * 86_400);
        assert_eq!(h.entry_line_of(last), "  3 matches · ran 3d ago");

        // Enter puts one in the box, and it runs like any other.
        let id = h.app().view().history()[last].id();
        h.focus_on(Focus::History).await;
        h.press(KeyCode::End).await;
        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().pattern().value(), "foo/*");
        h.run_to_end().await;
        assert_eq!(h.history()[0], ("foo/*", RunState::Complete));
        assert_eq!(h.app().view().history()[0].id(), id);
        assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
        assert_eq!(globs(&h)[last], "bar/*", "still below");
        // `r` runs the other.
        h.focus_on(Focus::History).await;
        h.press(KeyCode::End).await;
        h.press(KeyCode::Char('r')).await;
        h.run_to_end().await;
        assert_eq!(h.history()[0], ("bar/*", RunState::Complete));
        assert_eq!(h.row_keys(), ["bar/x"]);
        // Put the log back as the first app left it.
        h.driver_mut().stop_downloads().await;
        let kept = lines(&log)[..2].join("\n");
        std::fs::write(&log, kept).unwrap();
    }
}

/// H14, of an app that stops twice: each stop waits until the line is there,
/// and there is one.
#[tokio::test(start_paused = true)]
async fn ending_logs_the_query_still_listing() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("queries.jsonl");
    let names: Vec<String> = (0..100).map(|i| format!("p/{i:03}")).collect();
    let (parked, _reached, _release) = Parked::new(&FakeKeyspace::new(names, 1), park_late_p);
    let mut h = logging(parked, log.clone());
    h.issue("p/**").await;
    h.step_until(|h| h.row_keys().len() == PARK_AT).await;
    assert_eq!(phase(&h), "Running");
    let first = h.driver_mut().stop_downloads();
    let second = h.driver_mut().stop_downloads();
    second.await;
    let written = lines(&log);
    assert_eq!(written.len(), 1, "{written:?}");
    let says = format!(r#""glob":"p/**","matches":{PARK_AT},"end":"cancelled","sign_in":"none""#);
    assert!(written[0].contains(&says), "{written:?}");
    first.await;
    drop(h);
    assert_eq!(lines(&log), written, "the dropped query says no more");
}

/// On `main`'s kind of runtime with one worker, and the real clock, since a
/// paused one stands still while a call blocks; so this takes `LOG_WAIT`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_log_that_hangs_delays_nothing() {
    use crate::app::driver::{LOG_WAIT, STOP_WAIT};

    /// Lets the log's `open` go, however the test ends: the runtime waits for
    /// the thread that is in it.
    struct Fifo(PathBuf);
    impl Drop for Fifo {
        fn drop(&mut self) {
            let mut both = std::fs::OpenOptions::new();
            let other_end = both.read(true).write(true).open(&self.0);
            // So that the next open makes a file.
            let _ = std::fs::remove_file(&self.0);
            drop(other_end);
        }
    }
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("queries.jsonl");
    let made = std::process::Command::new("mkfifo").arg(&log).status();
    assert!(made.unwrap().success());
    let fifo = Fifo(log.clone());

    let mut h = logging(keys(), log.clone());
    h.search("foo/*").await;
    assert_eq!(h.row_keys(), ["foo/a", "foo/b", "foo/c"]);
    assert!(h.driver.reads_log());
    let start = Instant::now();
    h.driver_mut().stop_downloads().await;
    assert!(start.elapsed() >= LOG_WAIT);
    assert!(start.elapsed() < STOP_WAIT, "{:?}", start.elapsed());

    drop(fifo);
    h.driver_mut().stop_downloads().await;
    let written = lines(&log);
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].contains(r#""glob":"foo/*""#), "{written:?}");
}
