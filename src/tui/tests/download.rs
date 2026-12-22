//! Downloading: ARCHITECTURE.md § TUI § Downloading, one test per row of
//! its lifecycle table, with exhaustiveness guards over that table and over
//! the sheet's keys. Objects come from `FakeS3`, which answers by the
//! key's file name; every file goes to a temporary directory. On the paused
//! clock the progress frame fires only once nothing else can go on, file
//! writes included, so waiting for a condition by steps is enough.

use std::path::Path;

use assert_fs::TempDir;
use ratatui::backend::{Backend, ClearType, WindowSize};
use ratatui::buffer::Cell;
use ratatui::layout::{Position, Size};
use ratatui::style::Modifier;

use super::mouse::{LEFT_DOWN, LEFT_DRAG, LEFT_UP};
use super::*;
use crate::cache::Break;
use crate::download::fake::{Disk, DiskFault, names};
use crate::glob_matcher::pattern_for_match;
use crate::session::HistoryEntry;
use crate::tui::downloads::{
    Download, DownloadEnd, DownloadOf, DownloadOutcome, EntryDownload, SetOf,
};
use crate::tui::driver::STOP_WAIT;
use crate::tui::line_view::{Columns, columns};
use crate::tui::render;
use crate::tui::sheet::{
    self, About, Field, Offer, PlannedSet, Sheet, SheetOutcome, SheetSettings, StartRefusal, What,
    refusal_words, set_words,
};
use crate::tui::status::{self, Age, QueryState, StatusLine};

impl<S: PageSource> Harness<S> {
    /// List `glob`, with the next sheet's To naming `dir`.
    pub(super) async fn listed(&mut self, glob: &str, dir: &Path) {
        self.screen
            .driver_mut()
            .set_destination(dir.to_str().unwrap());
        self.focus_on(Focus::Pattern).await;
        self.clear_line().await;
        self.type_text(glob).await;
        self.press(KeyCode::Enter).await;
        self.run_to_end().await;
    }

    /// Tab, Enter from the pattern box.
    pub(super) async fn open_sheet(&mut self) {
        self.focus_on(Focus::Pattern).await;
        self.press(KeyCode::Tab).await;
        self.press(KeyCode::Enter).await;
        assert!(self.app().sheet.is_some());
    }

    /// Enter in the sheet starts a download, and leaves its entry selected.
    pub(super) async fn start(&mut self) {
        let before = self.app().view.downloads().len();
        self.press(KeyCode::Enter).await;
        assert!(self.app().sheet.is_none(), "{:?}", self.sheet_lines(WIDTH));
        assert_eq!(self.app().view.downloads().len(), before + 1);
        assert_eq!(self.app().focus(), Focus::History);
        match self.download(before).of() {
            DownloadOf::Glob(started) => {
                assert_eq!(self.selected_glob().as_ref(), Some(started));
            }
            DownloadOf::Marked => assert_eq!(self.app().view.history_at(), HistoryAt::Marked),
        }
    }

    pub(super) fn download(&self, i: usize) -> &Download {
        &self.app().view.downloads()[i]
    }

    fn live(&self) -> usize {
        let downloads = self.app().view.downloads();
        downloads.iter().filter(|d| d.is_live()).count()
    }

    /// Until no query and no debounce is under way.
    pub(super) async fn until_quiet(&mut self) {
        self.step_until(|h| h.settled() && !h.app().view.typing())
            .await;
    }

    pub(super) async fn until_ended(&mut self) {
        self.step_until(|h| h.live() == 0).await;
    }

    /// Until every notification sent by now has been read: on the paused
    /// clock a progress frame comes only once nothing else can go on.
    async fn until_read(&mut self) {
        for _ in 0..2 {
            while self.step().await.input != "progress" {}
        }
    }

    /// Until the selected entry's downloads have received `bytes`.
    pub(super) async fn until_received(&mut self, bytes: u64) {
        self.step_until(|h| {
            matches!(
                h.app().view.selected_download(),
                Some(EntryDownload::Live { received, .. }) if received == bytes
            )
        })
        .await;
    }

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
        inside_sheet(&render_wide(self.app(), self.clock.now(), width))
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

    /// Move to `field` from the first one and press Right `n` times.
    pub(super) async fn choose(&mut self, field: Field, n: usize) {
        while self.app().sheet.as_ref().unwrap().field() != field {
            self.press(KeyCode::Down).await;
        }
        for _ in 0..n {
            self.press(KeyCode::Right).await;
        }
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

/// Every file under `dir`, relative to it, sorted.
pub(super) fn files(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_owned()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let path = path.strip_prefix(dir).unwrap();
                found.push(path.to_str().unwrap().to_owned());
            }
        }
    }
    found.sort();
    found
}

/// `keys` listed by `glob`, with the sheet open.
pub(super) async fn sheet_on(keys: &[&str], glob: &str, dir: &TempDir) -> Harness<FakeKeyspace> {
    let (mut h, _fake) = Harness::fake(keys, 100);
    h.listed(glob, dir.path()).await;
    h.open_sheet().await;
    h
}

/// Ten objects `p/<name>-0` and on, one a page, whose recursive listing has
/// sent the first five and is parked.
pub(super) async fn five_of_ten(
    name: &str,
    dir: &Path,
    policy: ErrorPolicy,
) -> (Harness<Parked>, CancellationToken) {
    let keys: Vec<String> = (0..10).map(|i| format!("p/{name}-{i}")).collect();
    let fake = FakeKeyspace::new(keys, 1);
    let (parked, _reached, release) = Parked::new(&fake, park_late_p);
    let mut h = Harness::over(parked, glob_options(10_000), policy);
    h.screen.driver_mut().set_destination(dir.to_str().unwrap());
    h.type_text("p/**").await;
    h.press(KeyCode::Enter).await;
    h.step_until(|h| h.row_keys().len() == PARK_AT).await;
    assert_eq!(phase(&h), "Running");
    (h, release)
}

/// As [`five_of_ten`], with all, with later matches, started.
async fn growing(dir: &TempDir) -> (Harness<Parked>, CancellationToken) {
    growing_of("whole", dir).await
}

async fn growing_of(name: &str, dir: &TempDir) -> (Harness<Parked>, CancellationToken) {
    let (mut h, release) = five_of_ten(name, dir.path(), ErrorPolicy::KeepGoing).await;
    h.open_sheet().await;
    h.press(KeyCode::Right).await;
    h.start().await;
    assert_eq!(h.download(0).state_name(), "Growing");
    (h, release)
}

fn whole(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("whole-{i}")).collect()
}

/// `d/whole-1` and `d/held-1` being downloaded: the first is saved and the
/// second has its first chunk on disk.
async fn held(dir: &TempDir) -> Harness<FakeKeyspace> {
    let mut h = sheet_on(&["d/held-1", "d/whole-1"], "d/*", dir).await;
    h.start().await;
    h.until_received(9).await;
    let on_disk = names(dir.path());
    assert!(on_disk[0].starts_with(".s3glob-tmp-"), "{on_disk:?}");
    assert_eq!(on_disk[1..], ["whole-1"]);
    h
}

// ---------------------------------------------------------------------
// The lifecycle, a test a row
// ---------------------------------------------------------------------

/// D1 and D7, and row 40 in every phase it can happen in.
#[tokio::test(start_paused = true)]
async fn download_from_the_matches_writes_the_files_and_shows_them_on_the_entry() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/sub/whole", "d/whole-1", "d/whole-2", "e/whole"];
    let mut h = sheet_on(&keys, "d/*", &dir).await;
    assert_eq!(h.sheet_value(Field::What), "all matches");
    assert_eq!(
        h.sheet_says(WIDTH)
            .split(" Overwrites")
            .next()
            .unwrap_or_default(),
        "2 objects · 0 B · 1 prefix left out"
    );
    assert!(h.hint_line().starts_with("Enter: download · "));
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-1", "whole-2"]);
    assert_eq!(std::fs::read(dir.path().join("whole-1")).unwrap(), b"whole");
    let to = dir.path().display();
    assert_eq!(
        h.says(),
        format!("saved all 2 files · 1 prefix left out · 0 B · to {to}")
    );
    assert_eq!(h.entry_line(), "✓ 3 matches · just now");

    // Away from the history the line is the query's again.
    h.focus_on(Focus::Results).await;
    assert!(h.says().starts_with("3 matches · "), "{}", h.says());

    for kind in [PhaseKind::Running, PhaseKind::Ending, PhaseKind::Ended] {
        let (mut p, _release) = in_phase(kind).await;
        p.type_text("x").await;
        p.backspaces(1).await;
        assert!(p.app().view.typing());
        let query = p.app().view.phase().id();
        p.press(KeyCode::Tab).await;
        p.press(KeyCode::Enter).await;
        assert!(p.app().sheet.is_some(), "{kind:?}");
        assert!(!p.app().view.typing(), "{kind:?}");
        assert_eq!(p.app().view.phase().id(), query, "{kind:?}");
        assert_eq!(phase(&p), format!("{kind:?}"));
    }
}

/// The sheet opens with the last started download's directory, paths and
/// flatten, and always on the matches.
#[tokio::test(start_paused = true)]
async fn the_next_sheet_keeps_all_but_what() {
    let dir = TempDir::new().unwrap();
    let mut h = sheet_on(&["d/a/whole", "d/b/whole"], "d/*/*", &dir).await;
    h.choose(Field::What, 1).await;
    h.choose(Field::Paths, 1).await;
    h.choose(Field::Flatten, 1).await;
    // Closing without a start keeps nothing.
    h.press(KeyCode::Esc).await;
    assert_eq!(h.app().focus(), Focus::Download);
    h.press(KeyCode::Enter).await;
    assert_eq!(h.sheet_value(Field::Paths), "from first glob");
    h.choose(Field::What, 1).await;
    assert_eq!(h.sheet_value(Field::What), "d/a/whole");
    h.choose(Field::Paths, 1).await;
    h.choose(Field::Flatten, 1).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["d-a-whole"]);
    assert!(h.says().starts_with("saved 1 file · 0 B"), "{}", h.says());
    h.press(KeyCode::Char('d')).await;
    let values = Field::ALL.map(|field| h.sheet_value(field));
    let to = dir.path().to_str().unwrap();
    assert_eq!(values, ["all matches", to, "absolute", "yes"]);
}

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
    h.screen
        .driver_mut()
        .set_destination(dir.path().to_str().unwrap());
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

/// Every refusal. A new one fails to compile in `refused`; add it here too.
fn refusals() -> [StartRefusal; 8] {
    [
        StartRefusal::NoMatchesYet,
        StartRefusal::NoMatches,
        StartRefusal::OnlyPrefixes { prefixes: 1 },
        StartRefusal::RowIsPrefix,
        StartRefusal::NoMarks,
        StartRefusal::ShortestNeedsAll,
        StartRefusal::BadGlob {
            message: "first line\nsecond".to_owned(),
        },
        StartRefusal::NoDestination,
    ]
}

pub(super) fn plan_refusal<S: PageSource>(h: &Harness<S>) -> Option<StartRefusal> {
    sheet::plan(h.app().sheet.as_ref().unwrap(), &h.app().view).err()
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
        assert!(h.app().sheet.is_some(), "{refusal:?}");
        assert!(h.app().view.downloads().is_empty(), "{refusal:?}");
        assert_eq!(h.app().focus(), focus, "{refusal:?}");
    }

    // A sheet opened before the first match becomes startable by itself.
    let dir = TempDir::new().unwrap();
    let (mut h, _fake) = Harness::fake(&["d/whole"], 100);
    h.screen
        .driver_mut()
        .set_destination(dir.path().to_str().unwrap());
    h.type_text("d/*").await;
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    h.run_to_end().await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole"]);
}

/// D3.
#[tokio::test(start_paused = true)]
async fn progress_shows_on_the_entry_while_a_body_is_held() {
    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
    assert_eq!(h.entry_line(), "↓ 1 of 2 files · 9 of 0 B");
    let to = dir.path().display();
    let says = format!("downloading 1 of 2 files · 9 of 0 B · to {to}");
    assert_eq!(h.says(), says);
    assert!(h.hint_line().contains("x: cancel download"));
    assert_eq!(h.step().await.input, "progress");
    assert_eq!(h.says(), says);
    h.s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
    assert!(h.says().starts_with("saved all 2 files"), "{}", h.says());
    assert!(!h.hint_line().contains("x: cancel"));
}

/// D4. The last key's path climbs out of the destination, so it is a failed
/// file, though its object could be fetched.
#[tokio::test(start_paused = true)]
async fn a_failed_file_is_counted_and_the_rest_are_saved() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/missing", "d/whole-1", "d/../whole-out"];
    let (mut h, _fake) = Harness::fake(&keys, 100);
    h.listed("d/**", &dir.path().join("in")).await;
    h.open_sheet().await;
    let refused = |line: &String| line.starts_with("refused: its local path contains");
    assert!(h.preview().iter().any(refused), "{:?}", h.preview());
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["in/whole-1"]);
    let says = h.says();
    let want = "saved 1 of 3 files · 2 failed: ";
    assert!(says.starts_with(want), "{says}");
    assert_eq!(h.entry_line(), "! 3 matches · just now");

    // A growing one still takes the matches found after the failures.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = growing_of("missing", &dir).await;
    h.until_read().await;
    assert_eq!(h.download(0).failed(), PARK_AT);
    assert_eq!(h.download(0).state_name(), "Growing");
    release.cancel();
    h.until_ended().await;
    let says = h.says();
    let want = "saved 0 of 10 files · 10 failed: ";
    assert!(says.starts_with(want), "{says}");
}

/// D5.
#[tokio::test(start_paused = true)]
async fn fail_fast_stops_the_download_at_the_first_failure() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/held-1", "d/missing"];
    let (mut h, _fake) =
        Harness::fake_with(&keys, 100, glob_options(10_000), ErrorPolicy::FailFast);
    h.listed("d/*", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.until_ended().await;
    let says = h.says();
    let want = "saved 0 of 2 files · --fail-fast: downloading s3://bucket/d/missing: ";
    assert!(says.starts_with(want), "{says}");
    assert_eq!(names(dir.path()), [""; 0]);
    assert_eq!(h.entry_line(), "! 2 matches · just now");
}

/// D6.
#[tokio::test(start_paused = true)]
async fn x_cancels_the_download_keeps_whole_files_and_leaves_no_partial_one() {
    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
    // A second download of the entry, and one of another entry.
    let again = TempDir::new().unwrap();
    h.screen
        .driver_mut()
        .set_destination(again.path().to_str().unwrap());
    h.press(KeyCode::Char('d')).await;
    h.start().await;
    h.until_received(18).await;
    let other = TempDir::new().unwrap();
    h.listed("d/held*", other.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.until_received(4).await;
    h.press(KeyCode::Down).await;
    assert_eq!(h.selected_glob().as_deref(), Some("d/*"));
    h.press(KeyCode::Char('x')).await;
    h.step_until(|h| h.live() == 1).await;
    assert!(h.download(2).is_live(), "another entry's goes on");
    assert_eq!(names(dir.path()), ["whole-1"]);
    assert_eq!(names(again.path()), ["whole-1"]);
    assert!(
        h.says().starts_with("saved 1 of 2 files · cancelled · to "),
        "{}",
        h.says()
    );
    let line = history_text(&h.screen(), RESULTS_TOP + 3);
    assert_eq!(line, "✗ 2 matches · just now");

    // A growing one takes no more, and the listing goes on.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = growing(&dir).await;
    h.press(KeyCode::Char('x')).await;
    assert_ne!(h.download(0).state_name(), "Growing");
    h.until_ended().await;
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 10);
    assert!(files(dir.path()).len() <= PARK_AT);
    assert!(h.says().contains(" · matches so far · "), "{}", h.says());
}

/// D8.
#[tokio::test(start_paused = true)]
async fn x_does_nothing_without_a_live_download() {
    let dir = TempDir::new().unwrap();
    let mut h = sheet_on(&["d/whole"], "d/*", &dir).await;
    h.press(KeyCode::Esc).await;
    h.focus_on(Focus::History).await;
    for downloaded in [false, true] {
        if downloaded {
            h.press(KeyCode::Char('d')).await;
            h.start().await;
            h.until_ended().await;
        }
        let before = (h.says(), h.entry_line());
        assert_eq!(h.press(KeyCode::Char('x')).await.flow, Flow::Continue);
        assert_eq!((h.says(), h.entry_line()), before);
        assert_eq!(h.app().focus(), Focus::History);
    }
}

/// D9.
#[tokio::test(start_paused = true)]
async fn a_new_query_leaves_the_download_running() {
    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
    h.press(KeyCode::Char('r')).await;
    h.run_to_end().await;
    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    h.list("d/w*").await;
    h.step_until(Harness::settled).await;
    assert_eq!(h.live(), 1);
    h.s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["held-1", "whole-1"]);
    let line = history_text(&h.screen(), RESULTS_TOP + 3);
    assert_eq!(line, "✓ 2 matches · just now");
}

/// D9: no later match joins a set taken while the query listed.
#[tokio::test(start_paused = true)]
async fn matches_so_far_are_the_matches_at_enter() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
    h.open_sheet().await;
    assert_eq!(h.sheet_value(Field::What), "matches so far");
    assert!(h.sheet_says(WIDTH).contains("5 objects · 0 B · still"));
    h.start().await;
    release.cancel();
    h.run_to_end().await;
    h.until_ended().await;
    assert_eq!(h.row_keys().len(), 10);
    assert_eq!(files(dir.path()), whole(0..5));
    let says = h.says();
    assert!(says.starts_with("saved 5 files · matches so far"), "{says}");
    assert_eq!(h.entry_line(), "! 10 matches · just now");
}

/// D10. The cache never answers, so a re-run after the object is deleted
/// matches nothing.
#[tokio::test(start_paused = true)]
async fn an_entry_with_a_download_survives_a_rerun_that_matches_nothing() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/held-1", "d/held-2", "e/whole"].map(str::to_owned);
    let fake = FakeKeyspace::new(keys, 100);
    let source = fake.clone();
    let mut h = Harness::with_cache(
        "bkt",
        |clock| Cache::with_break(source, clock, Break::NeverAnswer),
        "",
        glob_options(10_000),
        ErrorPolicy::KeepGoing,
    );
    h.listed("d/held-2", dir.path()).await;
    h.listed("d/held-1", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    for (key, keeps) in [("d/held-2", false), ("d/held-1", true)] {
        fake.remove(key);
        h.focus_on(Focus::Pattern).await;
        h.clear_line().await;
        h.list(key).await;
        assert_eq!(h.row_keys(), [""; 0], "{key}");
        h.clear_line().await;
        h.list("e/*").await;
        h.step_until(Harness::settled).await;
        let shown = h.history().iter().any(|(glob, _)| *glob == key);
        assert_eq!(shown, keeps, "{key}");
    }
    h.focus_history().await;
    h.press(KeyCode::End).await;
    assert_eq!(h.selected_glob().as_deref(), Some("d/held-1"));
    h.until_received(4).await;
    h.press(KeyCode::Char('x')).await;
    h.until_ended().await;
    assert!(h.says().contains("cancelled"), "{}", h.says());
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
    let h = held(&dir).await;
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
    let terminal = Terminal::new(Flaky {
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
    let ended = crate::tui::run_on(
        terminal, restore, h.screen, h.events, h.stops, &*h.clock, copy,
    )
    .await;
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
    run_until_end(vec![q(), q()], false).await.unwrap();

    // One whose listing still runs.
    let dir = TempDir::new().unwrap();
    let (mut h, _release) = growing_of("held", &dir).await;
    h.until_received(20).await;
    assert_eq!(h.download(0).state_name(), "Growing");
    run_from(h, &dir, &[], vec![ctrl_c()], false).await.unwrap();
}

/// D11 on a disk that hangs, on `main`'s kind of runtime with one worker: a
/// download blocked in any of its filesystem calls stops neither the timers
/// nor the stop's bound. The real clock, since a paused one stands still
/// while such a call blocks; so this takes [`STOP_WAIT`].
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop() {
    let dir = TempDir::new().unwrap();
    let keys = ["d/a/whole", "d/b/whole", "d/c/whole", "d/e/held"];
    let mut h = sheet_on(&keys, "d/**", &dir).await;
    let mut faults = [
        (Disk::MakeDir, "a"),
        (Disk::Create, "b"),
        (Disk::Persist, "c"),
        (Disk::Remove, "e"),
    ]
    .map(|(call, sub)| DiskFault::hold(call, &dir.path().join(sub)));
    h.start().await;
    for fault in &mut faults[..3] {
        fault.reached().await;
    }
    let held = |faults: &[DiskFault]| faults.iter().all(DiskFault::is_held);
    assert!(held(&faults), "one call waited for another");
    // `c`'s body and the first chunk of `e`'s, read on the progress timer.
    h.until_received(9).await;
    // Typing searches, after the debounce.
    h.focus_on(Focus::Pattern).await;
    h.clear_line().await;
    h.list("d/a/*").await;
    assert_eq!(h.row_keys(), ["d/a/whole"]);

    h.screen.stop_downloads().await;
    faults[3].reached().await;
    assert!(held(&faults), "the stop waited past its bound");

    let run = h.download(0).live_run().unwrap().clone();
    assert!(!run.is_over());
    drop(faults);
    run.drained().await;
    // The rename had begun, so its file is whole; the rest left nothing.
    assert_eq!(files(dir.path()), ["c/whole"]);
    assert_eq!(std::fs::read(dir.path().join("c/whole")).unwrap(), b"whole");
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
    let mut h = held(&dir).await;
    h.press(KeyCode::Char('d')).await;
    assert!(h.app().sheet.is_some());
    let stop = Stop::Signal(StopSignal::Terminate);
    h.stop.unbounded_send(stop).unwrap();
    let ended = run_from(h, &dir, &["whole-1"], Vec::new(), false).await;
    assert_eq!(ended.unwrap_err().to_string(), "stopped by SIGTERM");
}

/// D11's bound, over all the downloads together.
#[tokio::test(start_paused = true)]
async fn a_stop_that_cannot_drain_returns_after_the_bound() {
    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
    h.press(KeyCode::Char('d')).await;
    h.start().await;
    let stuck = [0, 1].map(|i| h.download(i).live_run().unwrap().hold_task());
    let start = Instant::now();
    h.screen.stop_downloads().await;
    assert_eq!(start.elapsed(), STOP_WAIT);
    drop(stuck);
}

/// D12.
#[tokio::test(start_paused = true)]
async fn a_panicking_download_is_lost_and_the_rest_are_saved() {
    let dir = TempDir::new().unwrap();
    let mut h = sheet_on(&["d/panics", "d/whole-1"], "d/*", &dir).await;
    h.start().await;
    h.until_received(9).await;
    h.s3.release.notify_one();
    h.until_ended().await;
    assert_eq!(names(dir.path()), ["whole-1"]);
    let says = h.says();
    assert!(says.starts_with("saved 1 of 2 files · 1 lost: "), "{says}");
    assert_eq!(h.entry_line(), "! 2 matches · just now");

    // A growing one still takes the matches found after the panic.
    let dir = TempDir::new().unwrap();
    let (mut h, release) = growing_of("panics", &dir).await;
    h.until_received(20).await;
    h.s3.release.notify_one();
    h.until_read().await;
    let lost = h.download(0).live_run().unwrap().end().into_parts().1;
    assert_eq!(lost.len(), 1, "{lost:?}");
    assert_eq!(h.download(0).state_name(), "Growing");
    release.cancel();
    while h.live() > 0 {
        h.s3.release.notify_one();
        h.step().await;
    }
    assert_eq!(names(dir.path()), [""; 0]);
    let says = h.says();
    assert!(
        says.starts_with("saved 0 of 10 files · 10 lost: "),
        "{says}"
    );
}

/// D13, and D14 for a listing that completes.
#[tokio::test(start_paused = true)]
async fn all_with_later_matches_saves_what_the_listing_finds_after_the_start() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = growing(&dir).await;
    h.step_until(|h| {
        h.says()
            .starts_with("downloading 5 of 5+ files · still listing")
    })
    .await;
    assert_eq!(h.entry_line(), "↓ 5 of 5+ files · 25 of 0+ B");
    release.cancel();
    h.until_ended().await;
    assert_eq!(files(dir.path()), whole(0..10));
    // Ten files were counted, so none was taken twice.
    let says = h.says();
    assert!(says.starts_with("saved all 10 files · 0 B"), "{says}");
}

/// D14: a listing that ends short, for a set that grew and for one taken
/// after the end.
#[tokio::test(start_paused = true)]
async fn an_incomplete_listing_never_reports_all() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Short {
        Failed,
        AtTheLimit,
    }
    for short in [Short::Failed, Short::AtTheLimit] {
        for later in [true, false] {
            let case = format!("{short:?} {later}");
            let dir = TempDir::new().unwrap();
            // The stopped scan's own matches are sent, prefixes among them.
            let keys = ["a/x", "b/x", "c/x", "whole-0", "whole-1"];
            let (mut h, glob) = match short {
                Short::Failed => {
                    let keys: Vec<String> = whole(0..10).iter().map(|k| format!("p/{k}")).collect();
                    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
                    let (h, fake) = Harness::fake(&keys, 1);
                    fake.fail_page("p/", None, None, 7);
                    (h, "p/**")
                }
                Short::AtTheLimit => {
                    let options = glob_options(2);
                    let h = Harness::fake_with(&keys, 100, options, ErrorPolicy::KeepGoing).0;
                    (h, "*{/,}*")
                }
            };
            h.screen
                .driver_mut()
                .set_destination(dir.path().to_str().unwrap());
            h.type_text(glob).await;
            h.press(KeyCode::Enter).await;
            if later {
                h.step_until(|h| !h.row_keys().is_empty()).await;
                assert_eq!(phase(&h), "Running", "{case}");
                h.open_sheet().await;
                h.press(KeyCode::Right).await;
                h.start().await;
                assert_eq!(h.download(0).state_name(), "Growing", "{case}");
                h.step_until(|h| phase(h) == "Ended").await;
            } else {
                h.run_to_end().await;
                h.open_sheet().await;
                assert_eq!(h.sheet_value(Field::What), "matches found", "{case}");
                assert!(h.sheet_says(300).contains("listing incomplete"), "{case}");
                h.start().await;
            }
            h.until_ended().await;
            let found = h.row_keys().iter().filter(|k| !k.ends_with('/')).count();
            assert!(found > 0 && found < 10, "{case}: {found}");
            assert_eq!(files(dir.path()).len(), found, "{case}");
            let s = if found == 1 { "" } else { "s" };
            let want = format!("saved {found} file{s} · listing incomplete · ");
            assert!(h.says().starts_with(&want), "{case}: {}", h.says());
            assert!(h.entry_line().starts_with("! "), "{case}");
        }
    }
}

/// D15, for every way the current query is replaced.
#[tokio::test(start_paused = true)]
async fn a_new_glob_ends_the_later_matches_and_the_result_says_so() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum By {
        Typing,
        Enter,
        Pick,
        Recall,
        Rerun,
        RaisedLimit,
        EmptiedPattern,
    }
    for by in [
        By::Typing,
        By::Enter,
        By::Pick,
        By::Recall,
        By::Rerun,
        By::RaisedLimit,
        By::EmptiedPattern,
    ] {
        let dir = TempDir::new().unwrap();
        let (mut h, release) = growing(&dir).await;
        match by {
            By::Typing => {
                h.focus_on(Focus::Pattern).await;
                h.type_text("0").await;
                assert_eq!(h.download(0).state_name(), "Growing", "not yet issued");
                h.step_until(|h| !h.app().view.typing()).await;
            }
            By::Enter => {
                h.focus_on(Focus::Pattern).await;
                h.press(KeyCode::Enter).await;
            }
            By::Pick => {
                h.focus_on(Focus::Results).await;
                h.press(KeyCode::Tab).await;
            }
            // Recalling the running query's own glob issues nothing, so
            // the box holds another first.
            By::Recall => {
                h.press(KeyCode::Enter).await;
                h.type_text("0").await;
                h.focus_on(Focus::History).await;
                h.press(KeyCode::Enter).await;
                h.step_until(|h| !h.app().view.typing()).await;
                assert_eq!(h.download(0).state_name(), "Growing", "the same glob");
                h.type_text("0").await;
                h.step_until(|h| !h.app().view.typing()).await;
            }
            By::Rerun => {
                h.press(KeyCode::Char('r')).await;
            }
            By::RaisedLimit => {
                let hit = PrefixLimit::at(small(2), "*", 5);
                h.screen
                    .apply(Input::Driver(driver::Input::Query(
                        QueryEvent::LimitReached(hit),
                    )))
                    .unwrap();
                h.focus_on(Focus::Limit).await;
                h.press(KeyCode::Enter).await;
            }
            By::EmptiedPattern => {
                h.focus_on(Focus::Pattern).await;
                h.clear_line().await;
                assert_eq!(phase(&h), "Idle");
            }
        }
        assert_ne!(h.download(0).state_name(), "Growing", "{by:?}");
        release.cancel();
        h.until_ended().await;
        h.step_until(Harness::settled).await;
        assert_eq!(files(dir.path()), whole(0..5), "{by:?}");
        h.focus_on(Focus::History).await;
        h.press(KeyCode::End).await;
        assert_eq!(h.selected_glob().as_deref(), Some("p/**"), "{by:?}");
        let says = h.says();
        let want = "saved 5 files · listing stopped early · ";
        assert!(says.starts_with(want), "{by:?}: {says}");
    }
}

/// `x` after the last task has ended, with its failure not yet read: the
/// cancel stopped nothing, so the failure is what the result says.
#[tokio::test(start_paused = true)]
async fn a_failure_read_after_a_late_cancel_is_some_failed() {
    for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
        let dir = TempDir::new().unwrap();
        let (mut h, _fake) = Harness::fake_with(&["d/missing"], 100, glob_options(9), policy);
        h.listed("d/*", dir.path()).await;
        h.open_sheet().await;
        h.start().await;
        h.download(0).live_run().unwrap().drained().await;
        h.press(KeyCode::Char('x')).await;
        assert_eq!(h.live(), 1, "not yet read");
        h.until_ended().await;
        let says = h.says();
        let want = "saved 0 of 1 file · 1 failed: ";
        assert!(says.starts_with(want), "{policy:?}: {says}");
    }
}

// ---------------------------------------------------------------------
// The sheet
// ---------------------------------------------------------------------

/// Row 39, in every phase and within the debounce, and after Enter picked a
/// match: the rows still on screen are the earlier query's.
#[tokio::test(start_paused = true)]
async fn opening_the_sheet_issues_the_pattern_in_the_box() {
    for kind in PHASES {
        let (mut h, _release) = in_phase(kind).await;
        let old = h.app().view.phase().id();
        h.clear_line().await;
        // A glob of its own, so that nothing on screen matches it.
        h.type_text("p/09?").await;
        assert!(h.app().view.typing());
        h.press(KeyCode::Tab).await;
        h.press(KeyCode::Enter).await;
        assert_eq!(h.app().view.phase().pattern(), Some("p/09?"), "{kind:?}");
        assert_ne!(h.app().view.phase().id(), old, "{kind:?}");
        assert_eq!(phase(&h), "Running", "{kind:?}");
        assert!(!h.app().view.typing(), "{kind:?}");
        assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    }

    let (mut h, _fake) = Harness::fake(&KEYS, 100);
    h.list("foo/*").await;
    h.focus_on(Focus::Results).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(h.app().pattern.value(), "foo/a");
    assert_eq!(h.row_keys().len(), 3);
    h.press(KeyCode::Tab).await;
    h.press(KeyCode::Enter).await;
    assert_eq!(plan_refusal(&h), Some(StartRefusal::NoMatchesYet));
    h.step_until(|h| plan_refusal(h).is_none()).await;
    assert_eq!(h.preview().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn what_starts_is_what_the_sheet_showed() {
    let keys = ["a/b/c/whole-2", "a/b/whole-1"];
    let mut written = BTreeSet::new();
    for what in 0..2 {
        for paths in 0..3 {
            for flatten in 0..2 {
                let dir = TempDir::new().unwrap();
                let mut h = sheet_on(&keys, "a/**", &dir).await;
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
    let mut h = sheet_on(&["logs/a*b/whole-1", "logs/aXb/whole-2"], &picked, &dir).await;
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
        let (mut h, release) = five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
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
        assert_eq!(h.app().sheet.as_ref().unwrap().to().value(), want);
        h.press(KeyCode::Esc).await;
    }
}

#[test]
fn a_destination_is_a_path_with_the_home_directory_expanded() {
    let home = std::env::home_dir().unwrap();
    for (text, want) in [
        ("", None),
        ("  ", None),
        (".", Some(".".into())),
        ("out dir/x", Some("out dir/x".into())),
        ("~", Some(home.clone())),
        ("~/x/y", Some(home.join("x/y"))),
        ("~x", Some("~x".into())),
        ("a/~", Some("a/~".into())),
    ] {
        assert_eq!(sheet::destination(text), want, "{text:?}");
    }
}

/// The words change with the listing and the choice doesn't.
#[tokio::test(start_paused = true)]
async fn a_listing_that_ends_under_the_sheet_keeps_the_choice() {
    for (rights, before, after, files_saved) in [
        (0, "matches so far", "all matches", 10),
        (1, "all, with later matches", "all matches", 10),
        (2, "p/whole-0", "p/whole-0", 1),
    ] {
        let dir = TempDir::new().unwrap();
        let (mut h, release) = five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
        h.open_sheet().await;
        h.choose(Field::What, rights).await;
        assert_eq!(h.sheet_value(Field::What), before);
        release.cancel();
        h.run_to_end().await;
        assert_eq!(h.sheet_value(Field::What), after);
        h.start().await;
        h.until_ended().await;
        assert_eq!(files(dir.path()).len(), files_saved);
    }
}

/// On 80 by 24, with a long key, destination and message.
#[tokio::test(start_paused = true)]
async fn the_sheet_and_the_result_fit_80_columns() {
    let drawn = |app: &App| {
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| draw(frame, app, TextSelection::default(), at(1000)))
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
    assert!(h.app().sheet.is_none());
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
    let want = "│saved 21 of 22 files · 1 prefix left out · 1 failed: downloading s3://";
    assert!(line.starts_with(want), "{line}");
    assert!(line.trim_end_matches('│').trim_end().ends_with('…'));

    // Every other set's words, in the sheet's 38 columns.
    for set in planned_sets() {
        let (covers, value) = set_words(set);
        assert!(value.is_none_or(|value| 8 + 4 + columns(value) <= 38));
        assert!(
            covers.is_none_or(|c| c.split(' ').all(|word| columns(word) <= 38)),
            "{set:?}"
        );
        let whole = set == PlannedSet::Fixed(SetOf::Whole);
        assert_eq!(value == Some("all matches"), whole, "{set:?}");
    }
    let dir = TempDir::new().unwrap();
    let (mut h, _release) = five_of_ten("whole", dir.path(), ErrorPolicy::KeepGoing).await;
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

fn planned_sets() -> Vec<PlannedSet> {
    let mut sets: Vec<PlannedSet> = SETS.into_iter().map(PlannedSet::Fixed).collect();
    sets.push(PlannedSet::Growing);
    sets
}

/// Keys are written by strangers: a character that isn't drawn is marked.
#[tokio::test(start_paused = true)]
async fn keys_in_the_sheet_and_the_words_are_marked() {
    let dir = TempDir::new().unwrap();
    let key = "d/missing-\n\u{200b}x";
    let mut h = sheet_on(&[key], "d/*", &dir).await;
    let marked = "missing-\u{FFFD}\u{FFFD}x";
    let shown = h.preview();
    assert!(shown[0].ends_with(&format!("/{marked}")), "{shown:?}");
    h.press(KeyCode::Right).await;
    assert_eq!(h.sheet_value(Field::What), format!("d/{marked}"));
    h.start().await;
    h.until_ended().await;
    let says = h.says();
    assert!(says.contains(&format!("/d/{marked}: ")), "{says}");

    // The destination too, which a person can paste.
    let h_end = DownloadEnd {
        outcome: DownloadOutcome::Saved,
        set: SetOf::Whole,
        lost: Vec::new(),
    };
    let to = EntryDownload::Ended {
        files: 1,
        bytes: 5,
        failed: 0,
        first_error: None,
        total: Matched::default(),
        end: h_end,
        to: "a\u{202e}b".into(),
    };
    assert!(said(&to, 78).ends_with("to a\u{FFFD}b"));
}

// ---------------------------------------------------------------------
// The history and quitting
// ---------------------------------------------------------------------

/// Row 41, in every phase.
#[tokio::test(start_paused = true)]
async fn d_in_the_history_downloads_that_entry() {
    for kind in PHASES {
        let (mut h, _release) = with_history(kind).await;
        h.focus_history().await;
        let glob = h.selected_glob().unwrap();
        let query = h.app().view.phase().id();
        h.press(KeyCode::Char('d')).await;
        assert!(h.app().sheet.is_some(), "{kind:?}");
        assert_eq!(h.app().pattern.value(), glob, "{kind:?}");
        assert_eq!(h.app().view.phase().pattern(), Some(glob.as_str()));
        let same = h.app().view.phase().id() == query;
        assert_eq!(same, kind != PhaseKind::Idle, "{kind:?}");
    }

    let dir = TempDir::new().unwrap();
    let (mut h, _fake) = Harness::fake(&["a/whole-a", "b/whole-b"], 100);
    h.listed("a/*", dir.path()).await;
    h.listed("b/*", dir.path()).await;
    h.focus_history().await;
    h.press(KeyCode::Down).await;
    h.press(KeyCode::Char('d')).await;
    h.step_until(|h| plan_refusal(h).is_none()).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(files(dir.path()), ["whole-a"]);
    assert_eq!(h.selected_glob().as_deref(), Some("a/*"));
}

/// Row 44, in every phase.
#[tokio::test(start_paused = true)]
async fn q_asks_before_stopping_a_download_and_ctrl_c_does_not() {
    const ASKED: &str = "1 download running · q again: stop it and quit";
    let q = KeyCode::Char('q');
    for kind in PHASES {
        let dir = TempDir::new().unwrap();
        let (mut h, release) = five_of_ten("held", dir.path(), ErrorPolicy::KeepGoing).await;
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
                h.s3.release.notify_one();
                h.step().await;
            }
            h.until_ended().await;
            assert!(h.says().starts_with("saved 5 files"), "{}", h.says());
        }
        assert_eq!(h.press(q).await.flow, Flow::Quit, "{kind:?}");
    }

    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
    h.send(Event::Key(event_of(KeyClass::CtrlC.example())));
    assert_eq!(h.step().await.flow, Flow::Quit);
}

#[tokio::test(start_paused = true)]
async fn a_copy_notice_leaves_the_download_on_the_status_line() {
    let dir = TempDir::new().unwrap();
    let mut h = held(&dir).await;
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

const OUTCOMES: [DownloadOutcome; 4] = [
    DownloadOutcome::Saved,
    DownloadOutcome::SomeFailed,
    DownloadOutcome::StoppedAtFailure,
    DownloadOutcome::Cancelled,
];

const SETS: [SetOf; 6] = [
    SetOf::Whole,
    SetOf::SoFar,
    SetOf::Incomplete,
    SetOf::ListingStopped,
    SetOf::Row,
    SetOf::Marked,
];

fn said(download: &EntryDownload, width: usize) -> String {
    let line = StatusLine {
        state: QueryState::Download(download.clone()),
        cache_bytes: 0,
        age: Age::NotListed,
    };
    let (left, right) = status::words(&line, &Columns, width);
    assert_eq!(right, "", "the download takes the whole line");
    left
}

/// What an ended download of 42 objects must say at any width.
fn must_say(outcome: DownloadOutcome, set: SetOf, lost: bool) -> Vec<&'static str> {
    let mut must = vec![match (outcome, set) {
        (DownloadOutcome::Saved, SetOf::Whole) => "saved all 42 files",
        (DownloadOutcome::Saved, SetOf::Marked) => "saved 42 marked files",
        (_, SetOf::Marked) => "saved 40 of 42 marked files",
        (DownloadOutcome::Saved, _) => "saved 42 files",
        (DownloadOutcome::SomeFailed, _) => "saved 40 of 42 files",
        (DownloadOutcome::StoppedAtFailure | DownloadOutcome::Cancelled, _) => {
            "saved 40 of 42 files"
        }
    }];
    must.extend(match set {
        SetOf::Whole | SetOf::Row | SetOf::Marked => None,
        SetOf::SoFar => Some("matches so far"),
        SetOf::Incomplete => Some("listing incomplete"),
        SetOf::ListingStopped => Some("listing stopped early"),
    });
    must.extend(match outcome {
        DownloadOutcome::Saved => None,
        DownloadOutcome::SomeFailed => Some("2 failed"),
        DownloadOutcome::StoppedAtFailure => Some("--fail-fast"),
        DownloadOutcome::Cancelled => Some("cancelled"),
    });
    must.extend(lost.then_some("1 lost"));
    must
}

#[test]
fn every_download_has_words() {
    let entry = |end: DownloadEnd, prefixes| EntryDownload::Ended {
        files: if end.outcome == DownloadOutcome::Saved {
            42
        } else {
            40
        },
        bytes: 142_800_000,
        failed: 2,
        first_error: Some(format!("downloading s3://bucket/{}: gone", "k".repeat(80))),
        total: Matched {
            objects: 42,
            prefixes,
            bytes: 142_800_000,
        },
        end,
        to: "out".into(),
    };
    for outcome in OUTCOMES {
        for set in SETS {
            for lost in [false, true] {
                for prefixes in [0, 3] {
                    let case = format!("{outcome:?} {set:?} {lost} {prefixes}");
                    if lost && outcome == DownloadOutcome::Saved {
                        // Unreachable: `DownloadOutcome::of` gives `SomeFailed`.
                        continue;
                    }
                    let end = DownloadEnd {
                        outcome,
                        set,
                        lost: if lost {
                            vec![Lost::Download("d/x".to_owned())]
                        } else {
                            Vec::new()
                        },
                    };
                    let entry = entry(end, prefixes);
                    let wide = said(&entry, 400);
                    let narrow = said(&entry, 78);
                    assert!(columns(&narrow) <= 78, "{case}: {narrow}");
                    for words in must_say(outcome, set, lost) {
                        assert!(wide.contains(words), "{case}: {wide}");
                        assert!(narrow.contains(words), "{case}: {narrow}");
                    }
                    let left_out = wide.contains(" · 3 prefixes left out");
                    assert_eq!(left_out, prefixes > 0, "{case}: {wide}");
                    assert!(wide.ends_with(" · to out"), "{case}: {wide}");
                    let all = outcome == DownloadOutcome::Saved && set == SetOf::Whole;
                    assert_eq!(wide.contains("all"), all, "{case}: {wide}");
                    // The entry says at a glance whether all that was asked
                    // for is there.
                    let sign = match (outcome, set, lost) {
                        (DownloadOutcome::Saved, SetOf::Whole | SetOf::Row | SetOf::Marked, _) => {
                            "✓ "
                        }
                        (DownloadOutcome::Cancelled, _, false) => "✗ ",
                        _ => "! ",
                    };
                    let query = HistoryEntry::for_test("d/*", RunState::Complete, 42, None);
                    let line = status::history_state(&query, Some(&entry), at(0), &Columns, 38);
                    assert_eq!(line, format!("{sign}42 matches · not listed yet"), "{case}");
                    let saved = if outcome == DownloadOutcome::Saved {
                        "saved 42 files"
                    } else {
                        "saved 40 of 42 files"
                    };
                    let line = status::marked_state(Some(&entry), &Columns, 38);
                    assert_eq!(line, format!("{sign}{saved}"), "{case}");
                    if lost {
                        let words = Lost::Download("d/x".to_owned()).to_string();
                        assert!(wide.contains(&format!("1 lost: {words}")), "{wide}");
                    }
                }
            }
        }
    }

    let live = |growing, bytes| EntryDownload::Live {
        files: 12,
        received: 44_100_000,
        total: Matched {
            objects: 42,
            prefixes: 0,
            bytes,
        },
        growing,
        to: Some("out".into()),
    };
    let whole = "downloading 12 of 42 files · 44.10 of 142.80 MB · to out";
    assert_eq!(said(&live(false, 142_800_000), 78), whole);
    let growing = "downloading 12 of 42+ files · still listing · 44.10 of 142.80+ MB · to out";
    assert_eq!(said(&live(true, 142_800_000), 78), growing);
    // The destination goes first, then the sizes.
    for (width, want) in [
        (columns(growing) - 1, " · 44.10 of 142.80+ MB"),
        (columns(growing) - 10, " · still listing"),
    ] {
        let words = said(&live(true, 142_800_000), width);
        assert!(words.ends_with(want), "{width}: {words}");
    }
    assert!(said(&live(false, 2_000_000_000), 78).contains("0.04 of 2 GB"));
}

#[test]
fn every_refusal_has_words() {
    let words: Vec<String> = refusals().iter().map(refusal_words).collect();
    let distinct: BTreeSet<&String> = words.iter().collect();
    assert_eq!(distinct.len(), words.len());
    for words in &words {
        assert!(!words.is_empty() && !words.contains('\n'), "{words:?}");
    }
    let prefixes = refusal_words(&StartRefusal::OnlyPrefixes { prefixes: 3 });
    let want = "prefixes hold no data: end the glob with `**` to match the objects under them";
    assert_eq!(prefixes, format!("3 prefixes, no objects · {want}"));
    assert_eq!(refusal_words(&StartRefusal::RowIsPrefix), want);
}

// ---------------------------------------------------------------------
// The exhaustiveness guards
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum StateKind {
    Growing,
    Fixed,
    Ended,
}

/// What can happen to a download.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Happens {
    ProgressNotOver,
    ProgressOver,
    AFileFails,
    ATaskPanics,
    X,
    Matches,
    QueryFinished,
    QueryReplaced,
    EntryRerunEmpty,
    TuiEnds,
}

/// The test of a cell of the lifecycle table, or why it can't happen.
fn download_row(state: StateKind, happens: Happens, policy: ErrorPolicy) -> &'static str {
    use Happens as H;
    use StateKind as S;
    match (state, happens) {
        (S::Growing, H::ProgressNotOver) => {
            "all_with_later_matches_saves_what_the_listing_finds_after_the_start"
        }
        (S::Fixed, H::ProgressNotOver) => "progress_shows_on_the_entry_while_a_body_is_held",
        // Its run ends before its listing only when it is stopped.
        (S::Growing, H::ProgressOver) => "a_growing_download_stopped_by_a_failure_took_so_far",
        (S::Fixed, H::ProgressOver) => {
            "download_from_the_matches_writes_the_files_and_shows_them_on_the_entry"
        }
        (S::Growing | S::Fixed, H::AFileFails) => match (policy, state) {
            (ErrorPolicy::KeepGoing, _) => "a_failed_file_is_counted_and_the_rest_are_saved",
            (ErrorPolicy::FailFast, S::Growing) => {
                "a_growing_download_stopped_by_a_failure_took_so_far"
            }
            (ErrorPolicy::FailFast, _) => "fail_fast_stops_the_download_at_the_first_failure",
        },
        (S::Growing | S::Fixed, H::ATaskPanics) => {
            "a_panicking_download_is_lost_and_the_rest_are_saved"
        }
        (S::Growing | S::Fixed, H::X) => {
            "x_cancels_the_download_keeps_whole_files_and_leaves_no_partial_one"
        }
        (S::Ended, H::X) => "x_does_nothing_without_a_live_download",
        (S::Growing, H::Matches) => {
            "all_with_later_matches_saves_what_the_listing_finds_after_the_start"
        }
        (S::Growing, H::QueryFinished) => "an_incomplete_listing_never_reports_all",
        (S::Growing, H::QueryReplaced) => {
            "a_new_glob_ends_the_later_matches_and_the_result_says_so"
        }
        (S::Fixed, H::Matches | H::QueryFinished) => "matches_so_far_are_the_matches_at_enter",
        (S::Fixed, H::QueryReplaced) => "a_new_query_leaves_the_download_running",
        (S::Ended, H::Matches | H::QueryFinished | H::QueryReplaced) => {
            "the_next_sheet_keeps_all_but_what"
        }
        (S::Growing, H::EntryRerunEmpty) => "unreachable: a re-run replaces the query first",
        (S::Fixed | S::Ended, H::EntryRerunEmpty) => {
            "an_entry_with_a_download_survives_a_rerun_that_matches_nothing"
        }
        (S::Growing | S::Fixed, H::TuiEnds) => {
            "quitting_stops_downloads_and_leaves_no_partial_file"
        }
        (S::Ended, H::TuiEnds) => "unreachable: it has no run to stop",
        (S::Ended, H::ProgressNotOver | H::ProgressOver | H::AFileFails | H::ATaskPanics) => {
            "unreachable: an ended download has no run"
        }
    }
}

#[test]
fn download_table_is_exhaustive() {
    use Happens as H;
    for state in [StateKind::Growing, StateKind::Fixed, StateKind::Ended] {
        for happens in [
            H::ProgressNotOver,
            H::ProgressOver,
            H::AFileFails,
            H::ATaskPanics,
            H::X,
            H::Matches,
            H::QueryFinished,
            H::QueryReplaced,
            H::EntryRerunEmpty,
            H::TuiEnds,
        ] {
            for policy in [ErrorPolicy::KeepGoing, ErrorPolicy::FailFast] {
                let test = download_row(state, happens, policy);
                assert!(
                    test.starts_with("unreachable: ")
                        || include_str!("download.rs").contains(&format!("async fn {test}()")),
                    "{state:?} {happens:?} {policy:?}: no test {test}"
                );
            }
        }
    }
}

/// D7 for a feed that still grows: `--fail-fast` stops the download, and
/// the listing goes on.
#[tokio::test(start_paused = true)]
async fn a_growing_download_stopped_by_a_failure_took_so_far() {
    let dir = TempDir::new().unwrap();
    let (mut h, release) = five_of_ten("missing", dir.path(), ErrorPolicy::FailFast).await;
    h.open_sheet().await;
    h.press(KeyCode::Right).await;
    h.start().await;
    h.until_ended().await;
    assert_eq!(phase(&h), "Running");
    let says = h.says();
    let want = "saved 0 of 5 files · matches so far · --fail-fast: ";
    assert!(says.starts_with(want), "{says}");
    release.cancel();
    h.run_to_end().await;
    assert_eq!(h.row_keys().len(), 10);
}

/// What a key does in the sheet.
#[derive(Debug, Clone, Copy, PartialEq)]
enum SheetDid {
    Nothing,
    /// To this field.
    Field(Field),
    /// Changes the field's value, or To's text or cursor.
    Changes,
    Closes,
    Starts,
    Types,
    Quits,
}

/// The table of ARCHITECTURE.md § TUI § Downloading § Keys in the sheet,
/// written out.
fn sheet_row(field: Field, class: KeyClass, startable: bool, choices: &[What]) -> SheetDid {
    use Field as F;
    use KeyClass as K;
    use SheetDid as D;
    match (field, class) {
        (_, K::CtrlC) => D::Quits,
        (_, K::Esc) => D::Closes,
        (_, K::Enter) if startable => D::Starts,
        (_, K::Enter) => D::Nothing,
        (F::What, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::To),
        (F::To, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::Paths),
        (F::Paths, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::Flatten),
        (F::Flatten, K::Tab | K::Down | K::CtrlDown | K::ShiftDown) => D::Field(F::What),
        (F::What, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::Flatten),
        (F::To, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::What),
        (F::Paths, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::To),
        (F::Flatten, K::BackTab | K::Up | K::ShiftUp) => D::Field(F::Paths),
        (
            F::To,
            K::Q
            | K::R
            | K::D
            | K::X
            | K::J
            | K::K
            | K::Space
            | K::Char
            | K::Digit
            | K::ShiftChar
            | K::Backspace
            | K::Left
            | K::LeftNotAtStart
            | K::CtrlLeft
            | K::Right
            | K::RightNotAtEnd
            | K::CtrlRight
            | K::Home
            | K::End,
        ) => D::Changes,
        (
            F::What,
            K::Left | K::LeftNotAtStart | K::CtrlLeft | K::Right | K::RightNotAtEnd | K::CtrlRight,
        ) if choices.len() == 1 => D::Nothing,
        (
            F::What | F::Paths | F::Flatten,
            K::Left | K::LeftNotAtStart | K::CtrlLeft | K::Right | K::RightNotAtEnd | K::CtrlRight,
        ) => D::Changes,
        (F::What | F::Paths | F::Flatten, K::Q) => D::Closes,
        (
            F::What | F::Paths | F::Flatten,
            K::R | K::D | K::X | K::J | K::K | K::Space | K::Char | K::Digit | K::ShiftChar,
        ) => D::Types,
        (F::What | F::Paths | F::Flatten, K::Home | K::End | K::Backspace)
        | (_, K::PageUp | K::PageDown | K::CtrlChar | K::AltChar | K::Unused) => D::Nothing,
    }
}

/// Some lists What can have; `the_sheet_offers_what_the_person_is_working_on`
/// says when it has which.
const CHOICES: [&[What]; 3] = [
    &[What::Matched, What::WithLater, What::Row, What::Marked],
    &[What::Matched, What::Row],
    &[What::Marked],
];

#[tokio::test(start_paused = true)]
async fn sheet_key_table_is_exhaustive() {
    let dir = TempDir::new().unwrap();
    let h = sheet_on(&["d/whole"], "d/*", &dir).await;
    let mut settings = SheetSettings::default();
    settings.set_to("out");
    let at = |field, choices: &[What]| {
        let offer = Offer {
            about: About::Search,
            first: choices[0],
        };
        let mut sheet = Sheet::open(&settings, offer);
        while sheet.field() != field {
            let refused = Err(StartRefusal::NoMatches);
            let key = pressed(press_key(KeyCode::Down));
            let _ = sheet::handle_key(&mut sheet, choices, refused, key);
        }
        sheet
    };
    let did = |field, class: KeyClass, choices, startable| {
        let mut sheet = at(field, choices);
        let before = format!("{sheet:?}");
        let plan = if startable {
            let open = h.app().sheet.as_ref().unwrap();
            Ok(sheet::plan(open, &h.app().view).unwrap())
        } else {
            Err(StartRefusal::NoMatches)
        };
        match sheet::handle_key(
            &mut sheet,
            choices,
            plan,
            pressed(event_of(class.example())),
        ) {
            SheetOutcome::Quit => SheetDid::Quits,
            SheetOutcome::Close => SheetDid::Closes,
            SheetOutcome::Start(_) => SheetDid::Starts,
            SheetOutcome::Type => SheetDid::Types,
            SheetOutcome::Stay if sheet.field() != field => SheetDid::Field(sheet.field()),
            SheetOutcome::Stay if format!("{sheet:?}") != before => SheetDid::Changes,
            SheetOutcome::Stay => SheetDid::Nothing,
        }
    };
    for field in Field::ALL {
        for startable in [false, true] {
            for choices in CHOICES {
                for &class in KEY_CLASSES {
                    let case = format!("{field:?} {class:?} {startable} {choices:?}");
                    let want = sheet_row(field, class, startable, choices);
                    assert_eq!(did(field, class, choices, startable), want, "{case}");
                }
                let hints = sheet::hints(field, startable, choices);
                let words: Vec<&str> = hints.iter().map(|h| h.words).collect();
                assert!(columns(&words.join(" · ")) <= 78, "{words:?}");
                assert!(!hints.is_empty());
                for Hint { keys, words, to } in hints {
                    assert!(to.is_none(), "{words}");
                    for class in *keys {
                        let did = did(field, *class, choices, startable);
                        assert_ne!(did, SheetDid::Nothing, "{field:?} {words}");
                    }
                }
            }
        }
    }

    // The choices of What, and Paths, wrap.
    for choices in CHOICES {
        let mut sheet = at(Field::What, choices);
        let after: Vec<What> = (0..choices.len())
            .map(|_| {
                let refused = Err(StartRefusal::NoMatches);
                let key = pressed(press_key(KeyCode::Right));
                let _ = sheet::handle_key(&mut sheet, choices, refused, key);
                sheet.what(choices)
            })
            .collect();
        let (first, rest) = choices.split_first().unwrap();
        assert_eq!(after, [rest, &[*first]].concat());
    }

    // Typed text goes to the end of the pattern, and `q` alone closes.
    for (code, pattern, focus) in [
        (KeyCode::Char('q'), "d/*", Focus::Download),
        (KeyCode::Esc, "d/*", Focus::Download),
        (KeyCode::Char(' '), "d/* ", Focus::Pattern),
        (KeyCode::Char('d'), "d/*d", Focus::Pattern),
    ] {
        let mut h = sheet_on(&["d/whole"], "d/*", &dir).await;
        h.press(code).await;
        assert!(h.app().sheet.is_none(), "{code:?}");
        assert_eq!(h.app().pattern.value(), pattern, "{code:?}");
        assert_eq!(h.app().focus(), focus, "{code:?}");
    }
}

/// As [`listed_start`], where the wheel has left the selected row, the
/// first, off screen: a key that acts on it only shows it.
fn listed_start_off_screen(focus: Focus, text: &str, rows: usize) -> bool {
    match (focus, text.chars().next()) {
        (Focus::Results, Some(' ' | 'k')) | (Focus::History, Some('d' | 'r' | 'x')) => {
            listed_start(focus, &text[1..], rows)
        }
        // The sheet opens over the window and leaves it where it was.
        (Focus::Results, Some('d')) if text.starts_with("dq") => {
            listed_start_off_screen(focus, &text[2..], rows)
        }
        _ => listed_start(focus, text, rows),
    }
}

/// Whether the design lists `text` as typed text that a following Enter
/// turns into a download, from `focus` with the first of `rows` selected:
/// `([jk ]|dq)*d` from the results, less those whose `k` is on the first
/// row, and `([jkrx]|dq)*d` from the history.
fn listed_start(focus: Focus, text: &str, rows: usize) -> bool {
    let moves = match focus {
        Focus::Results => "jk ",
        Focus::History => "jkrx",
        Focus::Pattern | Focus::Limit | Focus::Download => return false,
    };
    let Some(mut rest) = text.strip_suffix('d') else {
        return false;
    };
    let mut selected = 0;
    while let Some(c) = rest.chars().next() {
        if let Some(after) = rest.strip_prefix("dq") {
            rest = after;
            continue;
        }
        if !moves.contains(c) {
            return false;
        }
        if focus == Focus::Results {
            match (c, selected) {
                ('k', 0) => return false,
                ('k', _) => selected -= 1,
                _ => selected = (selected + 1).min(rows - 1),
            }
        }
        rest = &rest[1..];
    }
    true
}

/// Files are overwritten without asking, so typed text must not start a
/// download by accident.
#[tokio::test(start_paused = true)]
async fn only_the_listed_strings_start_a_download() {
    const LETTERS: [char; 8] = ['d', 'j', 'k', 'q', 'r', 'x', 'a', ' '];
    const ROWS: [&str; 3] = ["foo/missing-1", "foo/missing-2", "foo/missing-3"];
    let dir = TempDir::new().unwrap();
    let mut started = [0, 0];
    let on_screen = Focus::ALL.map(|from| (from, false));
    let off_screen = [(Focus::Results, true), (Focus::History, true)];
    for (from, off) in on_screen.into_iter().chain(off_screen) {
        let listed = if off {
            listed_start_off_screen
        } else {
            listed_start
        };
        let mut texts = vec![String::new()];
        while let Some(text) = texts.pop() {
            let case = format!("{text:?} from {from:?}, off screen: {off}");
            let (mut h, _fake) = Harness::fake(&ROWS, 100);
            if off {
                // An older entry, to turn the history to.
                h.list("foo/m*").await;
                h.clear_line().await;
            }
            h.screen
                .driver_mut()
                .set_destination(dir.path().to_str().unwrap());
            h.type_text("foo/*").await;
            h.press(KeyCode::Enter).await;
            if from == Focus::Limit {
                let hit = PrefixLimit::at(small(2), "*", 5);
                h.screen
                    .apply(Input::Driver(driver::Input::Query(
                        QueryEvent::LimitReached(hit),
                    )))
                    .unwrap();
            }
            h.run_to_end().await;
            h.focus_on(from).await;
            if off {
                // Two rows of the three, and one entry of the two.
                h.resize(WIDTH, 11).await;
                for x in [5, WIDTH - 5] {
                    h.mouse(MouseEventKind::ScrollDown, (x, RESULTS_TOP)).await;
                }
                let view = &h.app().view;
                assert!(view.results_scroll().off_screen());
                assert!(view.history_scroll().off_screen());
            }
            let mut quit = false;
            for c in text.chars() {
                quit |= h.press(KeyCode::Char(c)).await.flow == Flow::Quit;
                // In the pattern box a key only moves the deadline, and
                // Enter doesn't read the matches.
                if h.app().sheet.is_some() || h.app().focus() != Focus::Pattern {
                    h.until_quiet().await;
                }
            }
            // What follows a `q` that quits is never read. What follows a
            // character that led to the pattern box is typed there, which
            // the strings from the pattern box have.
            let typed = h.app().focus() == Focus::Pattern && h.app().sheet.is_none();
            if !quit {
                h.press(KeyCode::Enter).await;
                let starts = !h.app().view.downloads().is_empty();
                assert_eq!(starts, listed(from, &text, ROWS.len()), "{case}");
                started[usize::from(off)] += usize::from(starts);
            }
            let ends = quit || (typed && from != Focus::Pattern);
            if text.chars().count() == 3 {
                continue;
            }
            for c in LETTERS {
                let longer = format!("{text}{c}");
                if ends {
                    for last in std::iter::once(String::new()).chain(LETTERS.map(String::from)) {
                        let longer = format!("{longer}{last}");
                        assert!(!listed(from, &longer, ROWS.len()), "{longer:?}");
                    }
                } else {
                    texts.push(longer);
                }
            }
        }
    }
    assert!(started.iter().all(|&n| n > 0), "{started:?}");
}
