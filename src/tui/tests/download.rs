//! Downloading, as a terminal shows it: the sheet's lines, the panes' and
//! the status line's words at 80 columns, and how the loop's end stops a
//! download. The lifecycle and the sheet's keys are tested in
//! `s3glob::app::tests`. Objects come from `FakeS3`, which answers by
//! the key's file name; every file goes to a temporary directory.

use std::collections::BTreeSet;
use std::path::Path;

use assert_fs::TempDir;
use ratatui::backend::{Backend, ClearType, WindowSize};
use ratatui::buffer::Cell;
use ratatui::layout::{Position, Size};
use ratatui::style::Modifier;

use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use crate::download::fake::names;
use crate::tui::render;
use s3glob::app::sheet::{Field, StartRefusal, refusal_words};
use s3glob::glob_matcher::pattern_for_match;

impl<S: PageSource> Harness<S> {
    /// The status line without its frame.
    pub(super) fn says(&self) -> String {
        let line = self.status();
        line.trim_matches('│').trim_end().to_owned()
    }

    /// The hints' line without its frame.
    pub(super) fn hint_line(&self) -> String {
        let line = row(&self.screen(), HEIGHT - 2);
        line.trim_matches('│').trim_end().to_owned()
    }

    /// The first entry's second line in the history.
    pub(super) fn entry_line(&self) -> String {
        history_text(&self.screen(), RESULTS_TOP + 1)
    }

    /// The lines inside the open sheet on a terminal `width` wide.
    pub(super) fn sheet_lines(&self, width: u16) -> Vec<String> {
        inside_sheet(&render_wide(self.app(), self.fixture.clock.now(), width))
    }

    /// The value drawn for `field`, without the arrows.
    pub(super) fn sheet_value(&self, field: Field) -> String {
        let row = Field::ALL.iter().position(|f| *f == field).unwrap();
        let line = &self.sheet_lines(300)[row];
        let value = line.strip_prefix(field.label()).unwrap().trim();
        let value = value.strip_prefix("‹ ").unwrap_or(value);
        value.strip_suffix(" ›").unwrap_or(value).to_owned()
    }

    /// What is drawn under the fields, its lines joined.
    pub(super) fn sheet_says(&self, width: u16) -> String {
        let lines = self.sheet_lines(width);
        lines[Field::ALL.len()..].join(" ").trim().to_owned()
    }

    /// The preview's paths, on a terminal wide enough for them.
    pub(super) fn preview(&self) -> Vec<String> {
        self.sheet_lines(300)
            .iter()
            .filter_map(|line| line.strip_prefix("→ "))
            .map(str::to_owned)
            .collect()
    }
}

fn inside_sheet(buf: &Buffer) -> Vec<String> {
    let areas = render::layout(buf.area, LimitShown::No);
    let inner = render::inside(areas.pane(Pane::Results));
    (inner.y..inner.bottom())
        .map(|y| {
            let line: String = (inner.x..inner.right()).map(|x| cell(buf, x, y)).collect();
            line.trim_end().to_owned()
        })
        .collect()
}

// ---------------------------------------------------------------------
// The lifecycle, a test a row
// ---------------------------------------------------------------------

/// One of every refusal, with the sheet open on it.
async fn refused(refusal: &StartRefusal, dir: &TempDir) -> Harness<Parked> {
    let keys = ["d/a/whole", "d/whole"]
        .map(str::to_owned)
        .into_iter()
        .chain((0..10).map(|i| format!("p/whole-{i}")));
    let fake = FakeKeyspace::new(keys, 1);
    let (parked, _reached, _release) = match refusal {
        StartRefusal::NoMatchesYet => Parked::new(&fake, |_, _| true),
        _ => Parked::new(&fake, park_late_p),
    };
    let mut h = Harness::over(parked, glob_options(10_000), ErrorPolicy::KeepGoing);
    h.destination(dir.path());
    let glob = match refusal {
        StartRefusal::NoMatchesYet | StartRefusal::ShortestNeedsAll => "p/**",
        StartRefusal::NoMatches => "zz/*",
        StartRefusal::OnlyPrefixes { prefixes: _ } => "d/?",
        StartRefusal::RowIsPrefix | StartRefusal::NoMarks | StartRefusal::NoDestination => "d/*",
        StartRefusal::BadGlob { message: _ } => "{",
    };
    h.type_text(glob).await;
    h.press(KeyCode::Enter).await;
    match refusal {
        StartRefusal::NoMatchesYet => {}
        StartRefusal::ShortestNeedsAll => {
            h.step_until(|h| h.row_keys().len() == PARK_AT).await;
        }
        _ => h.run_to_end().await,
    }
    if *refusal == StartRefusal::RowIsPrefix {
        h.focus_on(Focus::Results).await;
        h.select_row("d/a/").await;
    }
    if *refusal == StartRefusal::NoMarks {
        h.focus_on(Focus::Results).await;
        h.select_row("d/whole").await;
        h.press(KeyCode::Char(' ')).await;
        h.show_marked().await;
        h.press(KeyCode::Char(' ')).await;
    }
    h.open_sheet().await;
    match refusal {
        StartRefusal::ShortestNeedsAll => {
            h.choose(Field::What, 1).await;
            h.choose(Field::Paths, 2).await;
        }
        StartRefusal::RowIsPrefix => h.choose(Field::What, 1).await,
        StartRefusal::NoDestination => {
            h.choose(Field::To, 0).await;
            h.clear_line().await;
        }
        StartRefusal::NoMatchesYet
        | StartRefusal::NoMatches
        | StartRefusal::NoMarks
        | StartRefusal::OnlyPrefixes { prefixes: _ }
        | StartRefusal::BadGlob { message: _ } => {}
    }
    h
}

/// D2.
#[tokio::test(start_paused = true)]
async fn the_sheet_says_why_it_cannot_start() {
    for refusal in refusals() {
        let dir = TempDir::new().unwrap();
        let mut h = refused(&refusal, &dir).await;
        let got = plan_refusal(&h).unwrap_or_else(|| panic!("{refusal:?} {:?}", h.row_keys()));
        assert_eq!(
            std::mem::discriminant(&got),
            std::mem::discriminant(&refusal),
            "{got:?}"
        );
        assert_eq!(h.sheet_says(WIDTH), refusal_words(&got));
        assert!(!h.hint_line().contains("Enter"), "{}", h.hint_line());
        let focus = h.app().focus();
        h.press(KeyCode::Enter).await;
        assert!(h.app().sheet().is_some(), "{refusal:?}");
        assert!(h.app().view().downloads().is_empty(), "{refusal:?}");
        assert_eq!(h.app().focus(), focus, "{refusal:?}");
    }

    // A sheet opened before the first match becomes startable by itself.
    let dir = TempDir::new().unwrap();
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.destination(dir.path());
    h.type_text("d/*").await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    h.run_to_end().await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole"]);
}

/// A backend whose draws fail, if `fails`.
struct Flaky {
    inner: TestBackend,
    fails: bool,
}

impl Backend for Flaky {
    type Error = io::Error;

    fn draw<'a, I>(&mut self, content: I) -> io::Result<()>
    where
        I: Iterator<Item = (u16, u16, &'a Cell)>,
    {
        if self.fails {
            return Err(io::Error::other("the terminal is gone"));
        }
        let Ok(()) = self.inner.draw(content);
        Ok(())
    }
    fn hide_cursor(&mut self) -> io::Result<()> {
        let Ok(()) = self.inner.hide_cursor();
        Ok(())
    }
    fn show_cursor(&mut self) -> io::Result<()> {
        let Ok(()) = self.inner.show_cursor();
        Ok(())
    }
    fn get_cursor_position(&mut self) -> io::Result<Position> {
        let Ok(at) = self.inner.get_cursor_position();
        Ok(at)
    }
    fn set_cursor_position<P: Into<Position>>(&mut self, at: P) -> io::Result<()> {
        let Ok(()) = self.inner.set_cursor_position(at);
        Ok(())
    }
    fn clear(&mut self) -> io::Result<()> {
        let Ok(()) = self.inner.clear();
        Ok(())
    }
    fn clear_region(&mut self, region: ClearType) -> io::Result<()> {
        let Ok(()) = self.inner.clear_region(region);
        Ok(())
    }
    fn size(&self) -> io::Result<Size> {
        let Ok(size) = self.inner.size();
        Ok(size)
    }
    fn window_size(&mut self) -> io::Result<WindowSize> {
        let Ok(size) = self.inner.window_size();
        Ok(size)
    }
    fn flush(&mut self) -> io::Result<()> {
        let Ok(()) = self.inner.flush();
        Ok(())
    }
}

/// Runs the loop to its end from a held download, and checks that the
/// terminal was restored before the download was stopped.
async fn run_until_end(events: Vec<io::Result<Event>>, draw_fails: bool) -> anyhow::Result<()> {
    let dir = TempDir::new().unwrap();
    let h = Harness::half_saved(dir.path()).await;
    run_from(h, &dir, &["whole-1"], events, draw_fails).await
}

/// As [`run_until_end`], from `h`, whose download into `dir` has partial
/// files there beside the `complete` ones.
async fn run_from<S: PageSource>(
    h: Harness<S>,
    dir: &TempDir,
    complete: &[&str],
    events: Vec<io::Result<Event>>,
    draw_fails: bool,
) -> anyhow::Result<()> {
    let on_disk = names(dir.path()).len();
    assert!(on_disk > complete.len());
    for event in events {
        h.keys.unbounded_send(event).unwrap();
    }
    let Harness {
        screen,
        // Held, or the input would have ended.
        keys: _keys,
        mut events,
        stop: _stop,
        mut stops,
        fixture,
    } = h;
    let mut terminal = Terminal::new(Flaky {
        inner: TestBackend::new(WIDTH, HEIGHT),
        fails: draw_fails,
    })
    .unwrap();
    let mut on_disk_at_restore = 0;
    let restore = || {
        on_disk_at_restore = names(dir.path()).len();
        Ok(())
    };
    let copy = |_: &str, _| {};
    let clock = &*fixture.clock;
    let shown = crate::tui::show(&mut terminal, screen, &mut events, &mut stops, clock, copy).await;
    let Err(ending) = shown else {
        panic!("it goes back");
    };
    let ended = ending.finish(terminal, restore, events).await;
    assert_eq!(on_disk_at_restore, on_disk, "restored first");
    assert_eq!(names(dir.path()), complete, "no partial file is left");
    ended
}

/// D11.
#[tokio::test(start_paused = true)]
async fn quitting_stops_downloads_and_leaves_no_partial_file() {
    let ctrl_c = || Ok(Event::Key(event_of(KeyClass::CtrlC.example())));
    run_until_end(vec![ctrl_c()], false).await.unwrap();
    let q = || Ok(Event::Key(press_key(KeyCode::Char('q'))));
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('q')).await;
    tokio::time::advance(SECOND_PRESS).await;
    run_from(h, &dir, &["whole-1"], vec![q()], false)
        .await
        .unwrap();

    // One whose listing still runs.
    let dir = TempDir::new().unwrap();
    let (mut h, _release) = Harness::growing_of("held", dir.path()).await;
    h.until_received(20).await;
    assert_eq!(h.download(0).state_name(), "Growing");
    run_from(h, &dir, &[], vec![ctrl_c()], false).await.unwrap();
}

/// D11, and row 29.
#[tokio::test(start_paused = true)]
async fn an_input_or_draw_error_stops_downloads_and_leaves_no_partial_file() {
    let input = run_until_end(vec![Err(io::Error::other("no more input"))], false).await;
    assert_eq!(input.unwrap_err().to_string(), "no more input");
    let draw = run_until_end(Vec::new(), true).await;
    assert_eq!(draw.unwrap_err().to_string(), "the terminal is gone");
}

/// D11, and row 29a, with the sheet open.
#[tokio::test(start_paused = true)]
async fn a_stop_during_a_download_leaves_no_partial_file() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.press(KeyCode::Char('d')).await;
    assert!(h.app().sheet().is_some());
    let stop = Stop::Signal(StopSignal::Terminate);
    h.stop.unbounded_send(stop).unwrap();
    let ended = run_from(h, &dir, &["whole-1"], Vec::new(), false).await;
    assert_eq!(ended.unwrap_err().to_string(), "stopped by SIGTERM");
}

// ---------------------------------------------------------------------
// The sheet
// ---------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn what_starts_is_what_the_sheet_showed() {
    let keys = ["a/b/c/whole-2", "a/b/whole-1"];
    let mut written = BTreeSet::new();
    for what in 0..2 {
        for paths in 0..3 {
            for flatten in 0..2 {
                let dir = TempDir::new().unwrap();
                let mut h = Harness::sheet_on(&keys, "a/**", dir.path()).await;
                h.choose(Field::What, what).await;
                h.choose(Field::Paths, paths).await;
                h.choose(Field::Flatten, flatten).await;
                let mut shown = h.preview();
                shown.sort();
                h.start().await;
                h.until_ended().await;
                let found = files(dir.path());
                let want: Vec<String> = found
                    .iter()
                    .map(|file| dir.path().join(file).display().to_string())
                    .collect();
                assert_eq!(shown, want, "{what} {paths} {flatten}");
                written.insert(found);
            }
        }
    }
    // A single row with `shortest` is its bare file name.
    assert!(written.contains(&vec!["whole-2".to_owned()]), "{written:?}");
    assert!(written.contains(&vec!["c/whole-2".to_owned(), "whole-1".to_owned()]));

    // A picked folder's escaped glob character is literal, so the file
    // lands in the destination itself.
    let picked = pattern_for_match("logs/a*b/", '/');
    assert_eq!(picked, "logs/a[*]b/*");
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(
        &["logs/a*b/whole-1", "logs/aXb/whole-2"],
        &picked,
        dir.path(),
    )
    .await;
    assert_eq!(
        h.preview(),
        [dir.path().join("whole-1").display().to_string()]
    );
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-1"]);

    // With later matches, those shown are among them.
    for paths in 0..2 {
        let dir = TempDir::new().unwrap();
        let (mut h, release) =
            Harness::five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
        h.open_sheet().await;
        h.choose(Field::What, 1).await;
        h.choose(Field::Paths, paths).await;
        let shown = h.preview();
        assert_eq!(shown.len(), 5);
        h.start().await;
        release.cancel();
        h.until_ended().await;
        assert_eq!(files(dir.path()).len(), 10);
        assert!(shown.iter().all(|path| Path::new(path).is_file()));
    }
}

#[tokio::test(start_paused = true)]
async fn typing_in_the_destination_replaces_the_default() {
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.list("d/*").await;
    let reversed = |h: &Harness<FakeKeyspace>| {
        let buf = h.screen();
        let x = column_of(&buf, RESULTS_TOP + 1, "To") + 8;
        buf[(x, RESULTS_TOP + 1)]
            .modifier
            .contains(Modifier::REVERSED)
    };
    for (keys, want) in [
        (vec![KeyCode::Char('o'), KeyCode::Char('u')], "ou"),
        (vec![KeyCode::Left, KeyCode::Char('x')], "x."),
        (vec![KeyCode::End, KeyCode::Char('.')], ".."),
        (vec![KeyCode::Backspace, KeyCode::Char('x')], "x"),
    ] {
        h.open_sheet().await;
        assert_eq!(h.sheet_value(Field::To), ".");
        assert_eq!(h.preview(), ["whole"]);
        assert!(reversed(&h));
        h.press(KeyCode::Down).await;
        assert!(reversed(&h), "moving there edits nothing");
        for key in keys {
            h.press(key).await;
            assert!(!reversed(&h));
        }
        assert_eq!(h.app().sheet().unwrap().to().value(), want);
        h.press(KeyCode::Esc).await;
    }
}

/// On 80 by 24, with a long key, destination and message.
#[tokio::test(start_paused = true)]
async fn the_sheet_and_the_result_fit_80_columns() {
    let drawn = |app: &App| {
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| draw(frame, app, TextSelection::default(), None, None, at(1000)))
            .unwrap();
        terminal.backend().buffer().clone()
    };
    for refusal in refusals() {
        let dir = TempDir::new().unwrap();
        let h = refused(&refusal, &dir).await;
        let lines = inside_sheet(&drawn(h.app()));
        let said = lines[Field::ALL.len()..].join(" ");
        assert_eq!(
            said.trim(),
            refusal_words(&plan_refusal(&h).unwrap()),
            "{lines:?}"
        );
    }

    // The directory is under a To that doesn't say it, its end in view.
    let relative = Path::new("out").join("n".repeat(30)).join("to-the-end");
    let h = Harness::sheet_on(&["d/a"], "d/*", &relative).await;
    let lines = inside_sheet(&drawn(h.app()));
    assert!(lines[1].starts_with("To      …nnn"), "{lines:#?}");
    let (first, last) = (&lines[2], &lines[3]);
    assert!(first.starts_with("        …"), "{lines:#?}");
    assert!(last.starts_with("        "), "{lines:#?}");
    assert!(last.ends_with("/to-the-end"), "{lines:#?}");
    assert_eq!(lines[4], "Paths   from first glob");
    assert_eq!(lines[7], "1 object · 0 B");

    let long = "n".repeat(60);
    let dir = TempDir::new().unwrap();
    let key = format!("d/sub/whole-{long}.gz");
    let missing = format!("d/sub/missing-{long}.gz");
    let mut keys: Vec<String> = (0..20).map(|i| format!("d/sub/whole-{i}")).collect();
    keys.extend([key.clone(), missing, "d/sub/prefix/x".to_owned()]);
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let deep = dir.path().join(&long);
    let (mut h, _fake) = Harness::fake(&keys, 100);
    h.listed("d/sub/*", &deep).await;
    h.open_sheet().await;
    let lines = inside_sheet(&drawn(h.app()));
    assert_eq!(lines[0], "What    ‹ all matches ›");
    assert_eq!(lines[2..5], ["Paths   from first glob", "Flatten no", ""]);
    assert_eq!(
        lines[5..8],
        [
            "22 objects · 0 B · 1 prefix left out",
            "Overwrites files already there.",
            &lines[7],
        ]
    );
    assert!(lines[7].starts_with("→ …"), "{lines:?}");
    let more = lines.iter().position(|l| l.starts_with("… and "));
    let more = more.unwrap_or_else(|| panic!("{lines:#?}"));
    let previews = more - 7;
    assert_eq!(lines[more], format!("… and {} more", 22 - previews));
    h.press(KeyCode::Esc).await;
    assert!(h.app().sheet().is_none());
    // The end of a long key is what What shows.
    h.focus_on(Focus::Results).await;
    h.select_row(&key).await;
    h.press(KeyCode::Char('d')).await;
    h.press(KeyCode::Right).await;
    let lines = inside_sheet(&drawn(h.app()));
    assert!(lines[0].starts_with("What    ‹ …nn"), "{}", lines[0]);
    assert!(lines[0].ends_with("nn.gz ›"), "{}", lines[0]);

    h.press(KeyCode::Left).await;
    h.start().await;
    h.until_ended().await;
    let line = row(&drawn(h.app()), 24 - 3);
    let want = "│saved 21 of 22 files · 1 prefix left out · 1 failed: NoSuchKey, d";
    assert!(line.starts_with(want), "{line}");
    assert!(line.trim_end_matches('│').trim_end().ends_with('…'));

    let dir = TempDir::new().unwrap();
    let (mut h, _release) = Harness::five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
    h.open_sheet().await;
    h.press(KeyCode::Right).await;
    let lines = inside_sheet(&drawn(h.app()));
    assert_eq!(lines[0], "What    ‹ all, with later matches ›");
    assert_eq!(
        lines[5..8],
        [
            "5 objects · 0 B · later matches join",
            "until you run another glob",
            "Overwrites files already there.",
        ]
    );
}

/// Keys are written by strangers: a character that isn't drawn is marked.
#[tokio::test(start_paused = true)]
async fn keys_in_the_sheet_and_the_words_are_marked() {
    let dir = TempDir::new().unwrap();
    let key = "d/missing-\n\u{200b}x";
    let mut h = Harness::sheet_on(&[key], "d/*", dir.path()).await;
    let marked = "missing-\u{FFFD}\u{FFFD}x";
    let shown = h.preview();
    assert!(shown[0].ends_with(&format!("/{marked}")), "{shown:?}");
    h.press(KeyCode::Right).await;
    assert_eq!(h.sheet_value(Field::What), format!("d/{marked}"));
    h.start().await;
    h.until_ended().await;
    let says = h.says();
    let failed = format!("NoSuchKey, downloading s3://bucket/d/{marked} · ");
    assert!(says.contains(&failed), "{says}");

    // The destination too, which a person can paste.
    let to = dir.path().join("a\u{202e}b");
    let mut h = Harness::sheet_on(&["d/whole"], "d/*", &to).await;
    h.start().await;
    h.until_ended().await;
    assert!(h.says().ends_with("/a\u{FFFD}b"), "{}", h.says());
}

// ---------------------------------------------------------------------
// The history and quitting
// ---------------------------------------------------------------------

/// Row 44, in every phase.
#[tokio::test(start_paused = true)]
async fn q_asks_before_stopping_a_download_and_ctrl_c_does_not() {
    const ASKED: &str = "1 download running · q again: stop it and quit · Esc or n: stay";
    let q = KeyCode::Char('q');
    for kind in PHASES {
        let dir = TempDir::new().unwrap();
        let (mut h, release) =
            Harness::five_of_ten("held", dir.path(), ErrorPolicy::KeepGoing).await;
        h.open_sheet().await;
        h.start().await;
        match kind {
            PhaseKind::Idle => {
                h.focus_on(Focus::Pattern).await;
                h.clear_line().await;
                h.focus_on(Focus::History).await;
            }
            PhaseKind::Running => {}
            PhaseKind::Ending => {
                release.cancel();
                h.step_until(|h| phase(h) == "Ending").await;
            }
            PhaseKind::Ended => {
                release.cancel();
                h.run_to_end().await;
            }
        }
        assert_eq!(phase(&h), format!("{kind:?}"));
        assert_eq!(h.press(q).await.flow, Flow::Continue, "{kind:?}");
        assert_eq!(h.says(), ASKED, "{kind:?}");

        // Another key or a press withdraws it; a release or the wheel don't.
        h.press(KeyCode::Down).await;
        assert_ne!(h.says(), ASKED);
        assert_eq!(h.press(q).await.flow, Flow::Continue, "asked anew");
        h.send(released(KeyCode::Char('x')));
        h.step().await;
        h.mouse(MouseEventKind::ScrollDown, (5, 1)).await;
        assert_eq!(h.says(), ASKED);
        h.mouse(LEFT_DOWN, (5, HEIGHT - 2)).await;
        assert_ne!(h.says(), ASKED);

        assert_eq!(h.press(q).await.flow, Flow::Continue);
        if kind == PhaseKind::Ended {
            // The last download ending withdraws it.
            for _ in 0..PARK_AT {
                h.fixture().s3.release.notify_one();
                h.step().await;
            }
            h.until_ended().await;
            assert!(h.says().starts_with("saved 5 files"), "{}", h.says());
        }
        // The question has gone with the last download.
        let flow = if kind == PhaseKind::Ended {
            h.press(q).await.flow
        } else {
            h.press_again(q).await
        };
        assert_eq!(flow, Flow::Quit, "{kind:?}");
    }

    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    h.send_key(KeyClass::CtrlC.example());
    assert_eq!(h.step().await.flow, Flow::Quit);
}

#[tokio::test(start_paused = true)]
async fn a_copy_notice_leaves_the_download_on_the_status_line() {
    let dir = TempDir::new().unwrap();
    let mut h = Harness::half_saved(dir.path()).await;
    let says = h.says();
    assert!(says.starts_with("downloading 1 of 2 files"), "{says}");
    let at = |x| (HISTORY_LEFT + x, RESULTS_TOP);
    h.mouse(LEFT_DOWN, at(0)).await;
    h.mouse(LEFT_DRAG, at(2)).await;
    let copied = h.mouse(LEFT_UP, at(2)).await;
    assert!(matches!(copied, Flow::Copy { .. }), "{copied:?}");
    assert_eq!(h.says(), says);
    assert!(h.hint_line().starts_with("sent 1 line "));
    h.press(KeyCode::Char('q')).await;
    assert!(h.says().starts_with("1 download running · q again"));
    assert!(!h.hint_line().contains("sent"), "{}", h.hint_line());
}

// ---------------------------------------------------------------------
// The words
// ---------------------------------------------------------------------

// ---------------------------------------------------------------------
// The exhaustiveness guards
// ---------------------------------------------------------------------
