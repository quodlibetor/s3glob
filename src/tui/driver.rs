//! The query state machine (ARCHITECTURE.md § TUI § Queries).
//!
//! [`Driver::next_input`] waits for the next input, and [`Driver::apply`]
//! is the one decider for what it does to the phase, the rows and their
//! scroll, the history snapshot and its selection, the text selected with
//! the mouse, the debounce deadline and the downloads. Those live in
//! [`QueryView`], whose fields are private to this module, so nothing else
//! writes them.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, Stream, StreamExt as _};
use ratatui::crossterm::event::{Event, KeyEventKind, MouseButton, MouseEvent, MouseEventKind};
use ratatui::layout::{Position, Rect, Size};
use tokio::time::{Instant, Interval, MissedTickBehavior};
use tui_panel_select::ClipboardMode;

use super::clipboard;
use super::downloads::{self, Download, EntryDownload, SetOf};
use super::input::{
    Click, KeyOutcome, Pane, Quit, ResultsAt, Then, handle_click, handle_key, handle_sheet_key,
};
use super::limit::LimitBox;
use super::render;
use super::scroll::{Move, Scroll, Wheel};
use super::select::{Act, Button, PaneText, Selection};
use super::sheet::{self, Listing, Sheet, SheetSettings, StartRequest};
use super::state::{App, Focus, LimitShown};
use super::stop::Stop;
use crate::bucket::Bucket;
use crate::cache::Cache;
use crate::download::CommonDir;
use crate::glob_matcher::{GlobOptions, LiteralLead, PrefixResult, pattern_for_match};
use crate::listing::PageSource;
use crate::run_control::{ErrorPolicy, Lost};
use crate::session::history::EntryId;
use crate::session::{
    Failure, HistoryEntry, ListedAt, QueryEvent, QueryHandle, Session, SessionOptions,
    Supersession, TerminalStatus,
};

/// How long typing must pause before the pattern is issued. About the pause
/// between words for a quick typist; the choice would be the same at 150 or
/// 300 ms, since a needless query costs a cancel and a cache-served replan,
/// never a wrong answer.
pub(crate) const DEBOUNCE: Duration = Duration::from_millis(200);

/// How often the age's words and a stale cache size are refreshed.
const TICK: Duration = Duration::from_secs(1);

/// How often the running downloads are read and drawn. A fast one reports
/// thousands of chunks a second, so they are read on a clock, not as they
/// report.
pub(crate) const PROGRESS_EVERY: Duration = Duration::from_millis(100);

/// How long the TUI's end waits for the downloads it stopped to remove
/// their temporary files. It takes a disk that doesn't answer to need more.
pub(crate) const STOP_WAIT: Duration = Duration::from_secs(2);

/// How far one turn of the wheel scrolls a pane, in screen rows.
const WHEEL_ROWS: u16 = 3;

/// One issued query, numbered by the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueryId(u64);

/// What a query matched. A common prefix has no size, so `bytes` is the
/// objects' alone and the two are counted apart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Matched {
    pub(crate) objects: usize,
    pub(crate) prefixes: usize,
    pub(crate) bytes: u64,
}

impl Matched {
    pub(crate) fn total(self) -> usize {
        self.objects + self.prefixes
    }

    /// Both sets together.
    pub(super) fn plus(self, other: Matched) -> Matched {
        Matched {
            objects: self.objects + other.objects,
            prefixes: self.prefixes + other.prefixes,
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }

    pub(super) fn add(&mut self, batch: &[PrefixResult]) {
        for item in batch {
            match item {
                PrefixResult::Object(object) => {
                    self.objects += 1;
                    let size = u64::try_from(object.size).unwrap_or(0);
                    self.bytes = self.bytes.saturating_add(size);
                }
                PrefixResult::Prefix(_) => self.prefixes += 1,
            }
        }
    }
}

/// What a query has sent so far.
#[derive(Debug, Default)]
pub(crate) struct Progress {
    pub(crate) matched: Matched,
    /// The messages of its `ListingFailed` events.
    pub(crate) failures: Vec<String>,
    /// The limit control, once the query stopped at the prefix limit.
    limit: Option<LimitBox>,
}

/// The current query while its events are read.
pub(crate) struct Running {
    id: QueryId,
    pattern: String,
    /// The only handle whose events the loop reads.
    handle: QueryHandle,
    progress: Progress,
}

/// The current query once its stream has ended, until its finish resolves.
pub(crate) struct Ending {
    id: QueryId,
    pattern: String,
    /// `QueryHandle::literal_lead`: `None` exactly for a rejected glob.
    lead: Option<LiteralLead>,
    progress: Progress,
}

/// The current query with its terminal status.
pub(crate) struct Ended {
    id: QueryId,
    pattern: String,
    matched: Matched,
    outcome: Outcome,
    limit: Option<LimitBox>,
}

pub(crate) enum Phase {
    /// The pattern is empty, or nothing has been issued.
    Idle,
    Running(Running),
    Ending(Ending),
    Ended(Ended),
}

impl Phase {
    /// The current query's id; `None` in `Idle`.
    pub(crate) fn id(&self) -> Option<QueryId> {
        match self {
            Phase::Idle => None,
            Phase::Running(r) => Some(r.id),
            Phase::Ending(e) => Some(e.id),
            Phase::Ended(e) => Some(e.id),
        }
    }

    /// The current query's pattern, the last issued; `None` in `Idle`.
    pub(crate) fn pattern(&self) -> Option<&str> {
        match self {
            Phase::Idle => None,
            Phase::Running(r) => Some(&r.pattern),
            Phase::Ending(e) => Some(&e.pattern),
            Phase::Ended(e) => Some(&e.pattern),
        }
    }

    /// The current query's limit control, if it stopped at the limit.
    fn limit(&self) -> Option<&LimitBox> {
        match self {
            Phase::Idle => None,
            Phase::Running(r) => r.progress.limit.as_ref(),
            Phase::Ending(e) => e.progress.limit.as_ref(),
            Phase::Ended(e) => e.limit.as_ref(),
        }
    }

    fn limit_mut(&mut self) -> Option<&mut LimitBox> {
        match self {
            Phase::Idle => None,
            Phase::Running(r) => r.progress.limit.as_mut(),
            Phase::Ending(e) => e.progress.limit.as_mut(),
            Phase::Ended(e) => e.limit.as_mut(),
        }
    }
}

/// The view of a phase that the status line reads.
pub(crate) enum PhaseView<'a> {
    Idle,
    /// `Running` or `Ending`.
    Listing(&'a Progress),
    Ended {
        matched: Matched,
        outcome: &'a Outcome,
    },
}

impl Phase {
    pub(crate) fn view(&self) -> PhaseView<'_> {
        match self {
            Phase::Idle => PhaseView::Idle,
            Phase::Running(r) => PhaseView::Listing(&r.progress),
            Phase::Ending(e) => PhaseView::Listing(&e.progress),
            Phase::Ended(e) => PhaseView::Ended {
                matched: e.matched,
                outcome: &e.outcome,
            },
        }
    }
}

/// How a query ended, from its `TerminalStatus`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Outcome {
    Complete,
    Incomplete {
        messages: Vec<String>,
        lost: Vec<Lost>,
    },
    Cancelled,
    ParseError {
        message: String,
    },
}

/// The state of the query whose matches the results show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowsState {
    Live,
    Complete,
    Incomplete,
    Cancelled,
}

/// The matches of one query, its owner.
pub(crate) struct Rows {
    owner: QueryId,
    pattern: String,
    /// The pattern's. A rejected glob has none, so it never builds rows.
    lead: LiteralLead,
    items: Vec<PrefixResult>,
    /// The common directory of the objects among `items`.
    common: CommonDir,
    state: RowsState,
    /// `CoverageReport::oldest_listed_at` of the owner's terminal status:
    /// no match is older. `None` while it runs, or if it read nothing.
    listed_at: Option<ListedAt>,
    /// The selection and window. New rows start at the top; arriving
    /// matches only append, so they leave it alone.
    scroll: Scroll,
}

impl Rows {
    fn new(owner: QueryId, pattern: String, lead: LiteralLead, batch: Vec<PrefixResult>) -> Self {
        let mut rows = Rows {
            owner,
            pattern,
            lead,
            items: Vec::new(),
            common: CommonDir::default(),
            state: RowsState::Live,
            listed_at: None,
            scroll: Scroll::TOP,
        };
        rows.append(batch);
        rows
    }

    fn append(&mut self, batch: Vec<PrefixResult>) {
        for item in &batch {
            match item {
                PrefixResult::Object(object) => self.common.add(&object.key),
                // It is not downloaded.
                PrefixResult::Prefix(_) => {}
            }
        }
        self.items.extend(batch);
    }

    pub(crate) fn common(&self) -> &CommonDir {
        &self.common
    }

    /// The selected row, if there is any row.
    pub(crate) fn selected(&self) -> Option<&PrefixResult> {
        let last = self.items.len().checked_sub(1)?;
        self.items.get(self.scroll.selected.min(last))
    }

    pub(crate) fn owner(&self) -> QueryId {
        self.owner
    }

    pub(crate) fn pattern(&self) -> &str {
        &self.pattern
    }

    pub(crate) fn literal_lead(&self) -> &LiteralLead {
        &self.lead
    }

    pub(crate) fn items(&self) -> &[PrefixResult] {
        &self.items
    }

    pub(crate) fn state(&self) -> RowsState {
        self.state
    }

    pub(crate) fn listed_at(&self) -> Option<ListedAt> {
        self.listed_at
    }

    pub(crate) fn scroll(&self) -> Scroll {
        self.scroll
    }
}

/// The queries' and the downloads' state as shown. Only `Driver::apply` writes it.
pub(crate) struct QueryView {
    phase: Phase,
    rows: Option<Rows>,
    /// `Session::history()` as of the last input: the TUI keeps no record
    /// of past queries of its own.
    history: Vec<HistoryEntry>,
    /// The history's window; its `selected` is `history_selected`'s index.
    history_scroll: Scroll,
    /// The selected entry, written only by a move, a recall, a re-run, a
    /// download, a click, or a wheel that moves it.
    /// `None` selects the newest entry, worked out again at each refresh.
    history_selected: Option<EntryId>,
    /// The debounce deadline: the last edit plus [`DEBOUNCE`], while set.
    deadline: Option<Instant>,
    /// A query finished since the cache size was read.
    size_stale: bool,
    /// The terminal's. `render::layout` of it says where the panes are and
    /// how many items they hold.
    size: Size,
    /// The text selected with the mouse, checked after every input.
    selection: Option<Selection>,
    /// Every download, in start order. An ended one stays, to be shown on
    /// its entry.
    downloads: Vec<Download>,
    /// `q` was pressed while a download runs: another quits.
    quit_asked: bool,
}

impl Default for QueryView {
    fn default() -> Self {
        QueryView {
            phase: Phase::Idle,
            rows: None,
            history: Vec::new(),
            history_scroll: Scroll::TOP,
            history_selected: None,
            deadline: None,
            size_stale: false,
            size: Size::ZERO,
            selection: None,
            downloads: Vec::new(),
            quit_asked: false,
        }
    }
}

impl QueryView {
    pub(crate) fn phase(&self) -> &Phase {
        &self.phase
    }

    pub(crate) fn rows(&self) -> Option<&Rows> {
        self.rows.as_ref()
    }

    /// The history, newest first, as the session last reported it.
    pub(crate) fn history(&self) -> &[HistoryEntry] {
        &self.history
    }

    pub(crate) fn history_scroll(&self) -> Scroll {
        self.history_scroll
    }

    /// The selected history entry, if there is any entry.
    pub(crate) fn selected_entry(&self) -> Option<&HistoryEntry> {
        self.history.get(self.history_scroll.selected)
    }

    pub(crate) fn size(&self) -> Size {
        self.size
    }

    /// The text selected with the mouse.
    pub(crate) fn selection(&self) -> Option<&Selection> {
        self.selection.as_ref()
    }

    pub(crate) fn downloads(&self) -> &[Download] {
        &self.downloads
    }

    /// What the selected history entry shows of its downloads.
    pub(crate) fn selected_download(&self) -> Option<EntryDownload> {
        downloads::of_entry(&self.downloads, self.selected_entry()?.glob())
    }

    fn live_downloads(&self) -> usize {
        self.downloads.iter().filter(|d| d.is_live()).count()
    }

    /// How many downloads run, while the person is asked whether to stop
    /// them and quit.
    pub(crate) fn quit_asked(&self) -> Option<usize> {
        self.quit_asked.then(|| self.live_downloads())
    }

    /// End the later matches of every download that still takes them.
    fn fix_downloads(&mut self, set: SetOf) {
        for download in &mut self.downloads {
            download.fix(set);
        }
    }

    /// Whether the debounce deadline is set.
    pub(crate) fn typing(&self) -> bool {
        self.deadline.is_some()
    }

    /// Whether the current query stopped at the prefix limit, whatever the
    /// pattern box holds now.
    pub(crate) fn limit_hit(&self) -> bool {
        self.phase.limit().is_some()
    }

    /// The limit control, when it is shown: the current query stopped at
    /// the limit, and the pattern box, holding `pattern`, still has its
    /// glob. So Enter in the control runs what the box shows.
    pub(crate) fn limit_box(&self, pattern: &str) -> Option<&LimitBox> {
        self.phase.limit().filter(|_| self.issued_is(pattern))
    }

    /// As [`Self::limit_box`], to edit. It takes the text, so the driver
    /// can lend the pattern box and the focus out beside it.
    pub(super) fn limit_box_mut(&mut self, pattern: &str) -> Option<&mut LimitBox> {
        if self.issued_is(pattern) {
            self.phase.limit_mut()
        } else {
            None
        }
    }

    /// Whether `pattern` is the current query's glob.
    fn issued_is(&self, pattern: &str) -> bool {
        self.phase.pattern() == Some(pattern)
    }

    /// Where the controls are.
    fn areas(&self, limit: LimitShown) -> render::Areas {
        render::layout(Rect::from((Position::ORIGIN, self.size)), limit)
    }

    /// Where a pane is. The limit control takes its room from the pattern
    /// box alone, so the panes are the same with it and without.
    fn pane_area(&self, pane: Pane) -> Rect {
        self.areas(LimitShown::No).pane(pane)
    }

    /// A pane's capacity in items.
    fn height(&self, pane: Pane) -> usize {
        render::pane_height(pane, self.pane_area(pane))
    }

    /// The lines of a pane that can be selected, and where they are.
    fn pane_text(&self, pane: Pane) -> PaneText {
        PaneText {
            inner: render::inside(self.pane_area(pane)),
            rows_each: render::rows_each(pane),
            lines: render::shown(self, pane, self.height(pane)),
        }
    }

    /// Record the terminal's size, and re-follow the selections with its
    /// pane heights. A new width moves the `…` of a cut line, so a text
    /// selection could come to end inside what it hides: it goes.
    fn set_size(&mut self, size: Size) {
        if size != self.size {
            self.selection = None;
        }
        self.size = size;
        let height = self.height(Pane::Results);
        if let Some(rows) = &mut self.rows {
            rows.scroll = rows.scroll.follow(rows.items.len(), height);
        }
        self.follow_history();
    }

    /// Drop a text selection whose lines are no longer as they were.
    fn check_selection(&mut self) {
        if let Some(selection) = self.selection.take() {
            let pane = selection.pane();
            let lines = render::shown(self, pane, self.height(pane));
            self.selection = selection.check(&lines);
        }
    }

    /// Replace the history snapshot and re-follow its selection.
    fn refresh_history(&mut self, history: Vec<HistoryEntry>) {
        self.history = history;
        self.follow_history();
    }

    /// Point the history's scroll at the selected id (the newest entry when
    /// there is none, or it is not listed) and follow it.
    fn follow_history(&mut self) {
        let selected = self
            .history_selected
            .and_then(|id| self.history.iter().position(|e| e.id() == id))
            .unwrap_or(0);
        self.history_scroll = Scroll {
            selected,
            offset: self.history_scroll.offset,
        }
        .follow(self.history.len(), self.height(Pane::History));
    }

    /// Change a pane's scroll by `change`, given its scroll, its length and
    /// its height.
    fn scroll_pane(&mut self, pane: Pane, change: impl Fn(Scroll, usize, usize) -> Scroll) {
        let height = self.height(pane);
        match pane {
            Pane::Results => {
                if let Some(rows) = &mut self.rows {
                    rows.scroll = change(rows.scroll, rows.items.len(), height);
                }
            }
            Pane::History => {
                self.history_scroll = change(self.history_scroll, self.history.len(), height);
            }
        }
    }

    /// Keep the entry the history's selection is on.
    fn store_selected_entry(&mut self) {
        self.history_selected = self.selected_entry().map(HistoryEntry::id);
    }

    /// Apply a move key to a pane's selection.
    fn move_in(&mut self, pane: Pane, step: Move) {
        self.scroll_pane(pane, |scroll, len, height| scroll.moved(step, len, height));
        if pane == Pane::History {
            self.store_selected_entry();
        }
    }

    /// Select the item on `line` of a pane's window.
    fn select_line(&mut self, pane: Pane, line: usize) {
        self.scroll_pane(pane, |scroll, len, height| {
            scroll.select(scroll.offset + line, len, height)
        });
        if pane == Pane::History {
            self.store_selected_entry();
        }
    }

    /// Scroll a pane by the wheel.
    fn wheel(&mut self, pane: Pane, wheel: Wheel) {
        let entry = self.history_scroll.selected;
        self.scroll_pane(pane, |scroll, len, height| {
            scroll.scrolled(wheel, len, height)
        });
        // Else the next refresh would follow the newest entry back to the
        // top.
        if self.history_scroll.selected != entry {
            self.store_selected_entry();
        }
    }

    /// Where the results' selection is: Up's row in `handle_key`.
    fn results_at(&self) -> ResultsAt {
        match &self.rows {
            Some(rows) if rows.scroll.selected > 0 && !rows.items.is_empty() => ResultsAt::Below,
            _ => ResultsAt::FirstRow,
        }
    }

    /// The selected row of the results, any owner's; `None` with no rows.
    fn selected_row(&self) -> Option<&PrefixResult> {
        self.rows.as_ref()?.selected()
    }

    /// Select the current entry by id, and return its glob.
    fn take_selected_glob(&mut self) -> Option<String> {
        let entry = self.selected_entry()?;
        let glob = entry.glob().to_owned();
        self.history_selected = Some(entry.id());
        Some(glob)
    }
}

/// What the TUI's queries are run with.
pub(crate) struct Config {
    /// The bucket's name.
    pub(crate) bucket: String,
    /// What downloads come from: the bucket that the cache lists.
    pub(crate) objects: Bucket,
    pub(crate) max_parallelism: usize,
    /// The pattern box's first text, issued at once when non-empty.
    pub(crate) glob: String,
    pub(crate) glob_options: GlobOptions,
    pub(crate) error_policy: ErrorPolicy,
    /// What decides how a copy reaches the clipboard.
    pub(crate) clipboard: clipboard::Env,
}

/// A query's finish, resolved.
pub(crate) struct Finished {
    id: QueryId,
    pattern: String,
    matched: Matched,
    status: TerminalStatus,
}

#[cfg(test)]
impl Finished {
    pub(crate) fn status(&self) -> &TerminalStatus {
        &self.status
    }

    /// A resolved finish with a status, of an id no issued query has.
    pub(crate) fn sample(status: TerminalStatus) -> Self {
        Finished {
            id: QueryId(u64::MAX),
            pattern: String::new(),
            matched: Matched::default(),
            status,
        }
    }
}

/// One thing the loop woke for.
pub(crate) enum Input {
    /// The TUI must end, whatever it is doing.
    Stop(Stop),
    Terminal(Event),
    /// The terminal's event stream ended.
    TerminalEnded,
    TerminalError(io::Error),
    /// The debounce deadline passed.
    Deadline,
    /// An event of the current query.
    Query(QueryEvent),
    /// The current query's stream ended.
    StreamEnded,
    Finished(Finished),
    /// Time to read the running downloads.
    Progress,
    Tick,
}

/// What the loop does after an input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Flow {
    Continue,
    /// Send this to the clipboard, then go on.
    Copy {
        text: String,
        mode: ClipboardMode,
    },
    Quit,
}

/// The session, the queries still finishing, and what is shown.
pub(crate) struct Driver<S: PageSource> {
    app: App,
    session: Session<Cache<S>>,
    cache: Arc<Cache<S>>,
    /// What every query is issued with. Only a raise (row 33a) changes it,
    /// and only its prefix limit, upwards.
    glob_options: GlobOptions,
    clipboard: clipboard::Env,
    error_policy: ErrorPolicy,
    objects: Bucket,
    max_parallelism: usize,
    /// What the next sheet opens with.
    sheet_settings: SheetSettings,
    next_id: u64,
    /// The `finish()` of every handle that left `Phase::Running`.
    finishing: FuturesUnordered<BoxFuture<'static, Finished>>,
    /// Polled only while a download runs.
    progress: Interval,
    tick: Interval,
}

impl<S: PageSource> Driver<S> {
    /// Must be called inside a tokio runtime. `size` is the terminal's.
    pub(crate) fn new(cache: Arc<Cache<S>>, config: Config, size: Size) -> Self {
        let Config {
            bucket,
            objects,
            max_parallelism,
            glob,
            glob_options,
            error_policy,
            clipboard,
        } = config;
        let session = Session::new(
            Arc::clone(&cache),
            SessionOptions {
                supersession: Supersession::CancelPrevious,
                error_policy,
            },
        );
        let mut app = App::new(bucket);
        app.cache_bytes = cache.stats().stored_bytes;
        app.view.set_size(size);
        let every = |period| {
            let mut interval = tokio::time::interval_at(Instant::now() + period, period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            interval
        };
        let mut driver = Driver {
            app,
            session,
            cache,
            glob_options,
            clipboard,
            error_policy,
            objects,
            max_parallelism,
            sheet_settings: SheetSettings::default(),
            next_id: 0,
            finishing: FuturesUnordered::new(),
            progress: every(PROGRESS_EVERY),
            tick: every(TICK),
        };
        // Row 38: the startup glob is issued as Enter would, cursor at its end.
        if !glob.is_empty() {
            driver.app.pattern.replace(glob);
            driver.issue();
            let history = driver.session.history();
            driver.app.view.refresh_history(history);
        }
        driver
    }

    pub(crate) fn app(&self) -> &App {
        &self.app
    }

    #[cfg(test)]
    pub(crate) fn finishing(&self) -> usize {
        self.finishing.len()
    }

    /// The session's history now, to check the driver's snapshot against.
    #[cfg(test)]
    pub(crate) fn session_history(&self) -> Vec<HistoryEntry> {
        self.session.history()
    }

    /// Open the next sheet with this text in To.
    #[cfg(test)]
    pub(crate) fn set_destination(&mut self, to: &str) {
        self.sheet_settings.set_to(to);
    }

    #[cfg(test)]
    pub(crate) fn set_clipboard(&mut self, env: clipboard::Env) {
        self.clipboard = env;
    }

    /// Wait for the next input. A stop comes first: it must not wait behind
    /// a stream of keys, and `stops` must see that the input has ended
    /// before `events` reads it. The terminal comes next, so typing stays
    /// responsive under a stream of matches; the deadline comes before
    /// query events, so a long stream can't delay a refinement, and so do
    /// the downloads, whose clock can't starve what is below it. Every arm
    /// is cancel-safe.
    pub(crate) async fn next_input<E, T>(&mut self, events: &mut E, stops: &mut T) -> Input
    where
        E: Stream<Item = io::Result<Event>> + Unpin,
        T: Stream<Item = Stop> + Unpin,
    {
        let Driver {
            app,
            session: _,
            cache: _,
            glob_options: _,
            clipboard: _,
            error_policy: _,
            objects: _,
            max_parallelism: _,
            sheet_settings: _,
            next_id: _,
            finishing,
            progress,
            tick,
        } = self;
        let downloading = app.view.live_downloads() > 0;
        let deadline = app.view.deadline;
        let running = match &mut app.view.phase {
            Phase::Running(r) => Some(&mut r.handle),
            Phase::Idle | Phase::Ending(_) | Phase::Ended(_) => None,
        };
        let reading = running.is_some();
        tokio::select! {
            biased;
            Some(stop) = stops.next() => Input::Stop(stop),
            event = events.next() => match event {
                Some(Ok(event)) => Input::Terminal(event),
                Some(Err(e)) => Input::TerminalError(e),
                None => Input::TerminalEnded,
            },
            // The expression is built even when disabled, so it needs some
            // instant; it is never polled then.
            () = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)),
                if deadline.is_some() => Input::Deadline,
            Some(done) = finishing.next(), if !finishing.is_empty() => Input::Finished(done),
            _ = progress.tick(), if downloading => Input::Progress,
            event = next_event(running), if reading => match event {
                Some(event) => Input::Query(event),
                None => Input::StreamEnded,
            },
            _ = tick.tick() => Input::Tick,
        }
    }

    /// Apply `input`: the one decider for the query state machine. After
    /// every input, whatever it was, the history snapshot is refreshed
    /// from the session, and then the text selection is checked against the
    /// lines as they are now.
    pub(crate) fn apply(&mut self, input: Input) -> io::Result<Flow> {
        let flow = self.apply_input(input);
        let history = self.session.history();
        self.app.view.refresh_history(history);
        self.app.view.check_selection();
        flow
    }

    fn apply_input(&mut self, input: Input) -> io::Result<Flow> {
        match input {
            Input::Terminal(Event::Key(key)) => {
                let asked = self.app.view.quit_asked;
                if key.kind == KeyEventKind::Press {
                    self.app.view.selection = None;
                    self.app.view.quit_asked = false;
                }
                let App {
                    bucket: _,
                    focus,
                    pattern,
                    cache_bytes: _,
                    sheet,
                    view,
                } = &mut self.app;
                let outcome = if let Some(open) = sheet {
                    let plan = sheet::plan(open, view);
                    handle_sheet_key(focus, pattern, sheet, Listing::of(view), plan, key)
                } else {
                    let results_at = view.results_at();
                    let limit = view.limit_box_mut(pattern.value());
                    handle_key(focus, pattern, limit, results_at, key)
                };
                return Ok(self.apply_outcome(outcome, asked));
            }
            Input::Terminal(Event::Resize(width, height)) => {
                self.app.view.set_size(Size { width, height });
            }
            Input::Terminal(Event::Mouse(event)) => return Ok(self.on_mouse(event)),
            Input::Terminal(Event::FocusGained | Event::FocusLost | Event::Paste(_)) => {}
            Input::Stop(stop) => return Err(io::Error::other(stop)),
            Input::TerminalEnded => return Ok(Flow::Quit),
            Input::TerminalError(e) => return Err(e),
            Input::Deadline => {
                self.app.view.deadline = None;
                let pattern = self.app.pattern.value();
                // In `Idle` the rows are empty, so even a pattern an earlier
                // query had is issued.
                let issued = self.app.view.issued_is(pattern);
                if !issued && !pattern.is_empty() {
                    self.issue();
                }
            }
            Input::Query(event) => self.on_event(event),
            Input::StreamEnded => self.on_stream_end(),
            Input::Finished(done) => self.on_finished(done),
            Input::Progress => {
                let view = &mut self.app.view;
                for download in &mut view.downloads {
                    download.drain();
                }
                if view.live_downloads() == 0 {
                    view.quit_asked = false;
                }
            }
            Input::Tick => {
                if self.app.view.size_stale {
                    self.app.cache_bytes = self.cache.stats().stored_bytes;
                    self.app.view.size_stale = false;
                }
            }
        }
        Ok(Flow::Continue)
    }

    /// Act on what a key, or a click on a control, asks for. `quit_asked` is
    /// whether the question of `q` was on the screen.
    fn apply_outcome(&mut self, outcome: KeyOutcome, quit_asked: bool) -> Flow {
        match outcome {
            KeyOutcome::Quit(Quit::Now) => return Flow::Quit,
            KeyOutcome::Quit(Quit::Ask) => {
                if quit_asked || self.app.view.live_downloads() == 0 {
                    return Flow::Quit;
                }
                self.app.view.quit_asked = true;
            }
            KeyOutcome::Nothing => {}
            KeyOutcome::Move(pane, step) => self.app.view.move_in(pane, step),
            // Recall acts as an edit: the debounce issues it unless it is
            // the last issued pattern (row 7).
            KeyOutcome::Recall => {
                if let Some(glob) = self.app.view.take_selected_glob() {
                    self.app.pattern.replace(glob);
                    self.app.view.deadline = Some(Instant::now() + DEBOUNCE);
                }
            }
            KeyOutcome::Rerun => {
                if let Some(glob) = self.app.view.take_selected_glob() {
                    self.app.pattern.replace(glob);
                    self.issue();
                }
            }
            // Rows 35-37: a pick replaces the pattern with the selected
            // match; Tab runs it, Enter leaves it to edit.
            KeyOutcome::Pick(then) => {
                if let Some(row) = self.app.view.selected_row() {
                    let key = match row {
                        PrefixResult::Object(object) => &object.key,
                        PrefixResult::Prefix(prefix) => prefix,
                    };
                    let text = pattern_for_match(key, self.glob_options.delimiter);
                    self.app.pattern.replace(text);
                    match then {
                        Then::Run => self.issue(),
                        Then::Edit => self.app.view.deadline = None,
                    }
                }
            }
            // Row 33a: the raised limit holds for every later query.
            KeyOutcome::Raise(limit) => {
                self.glob_options.max_prefixes = limit;
                self.issue();
            }
            KeyOutcome::RunNow => {
                if !self.app.pattern.value().is_empty() {
                    self.issue();
                }
            }
            KeyOutcome::Edited => {
                if self.app.pattern.value().is_empty() {
                    self.clear();
                } else {
                    self.app.view.deadline = Some(Instant::now() + DEBOUNCE);
                }
            }
            KeyOutcome::OpenSheet => self.open_sheet(),
            // Rows 41 and 42.
            KeyOutcome::OpenSheetForEntry => {
                if let Some(glob) = self.app.view.take_selected_glob() {
                    self.app.pattern.replace(glob);
                    self.open_sheet();
                }
            }
            KeyOutcome::StartDownload(request) => self.start_download(request),
            // Rows D6 and D8.
            KeyOutcome::CancelDownloads => {
                let view = &mut self.app.view;
                let entry = view.history.get(view.history_scroll.selected);
                if let Some(entry) = entry {
                    for download in &mut view.downloads {
                        if download.glob() == entry.glob() {
                            download.cancel();
                        }
                    }
                }
            }
        }
        Flow::Continue
    }

    /// Rows 39 and 40: the sheet is about the pattern box's glob, so that is
    /// made the current query first. Nothing can issue another while the
    /// sheet is open.
    fn open_sheet(&mut self) {
        if self.app.view.issued_is(self.app.pattern.value()) {
            self.app.view.deadline = None;
        } else {
            self.issue();
        }
        self.app.sheet = Some(Sheet::open(&self.sheet_settings));
    }

    /// Row D1.
    fn start_download(&mut self, request: StartRequest) {
        let request = request.into_parts();
        // `None` would leave the selection where it is; an entry whose query
        // has matches is never gone.
        if let Some(id) = self.session.keep_entry(&request.glob) {
            self.app.view.history_selected = Some(id);
        }
        self.sheet_settings = request.settings.clone();
        self.app.view.downloads.push(Download::start(
            self.objects.clone(),
            self.error_policy,
            self.max_parallelism,
            request,
        ));
    }

    /// Row D11: cancel every running download, and wait, for at most
    /// [`STOP_WAIT`] in all, until they have removed their temporary files.
    pub(crate) async fn stop_downloads(&mut self) {
        for download in &mut self.app.view.downloads {
            download.cancel();
        }
        let drained = async {
            for run in self
                .app
                .view
                .downloads
                .iter()
                .filter_map(Download::live_run)
            {
                run.drained().await;
            }
        };
        // Past the bound the files may stay: a disk has stopped answering.
        let _ = tokio::time::timeout(STOP_WAIT, drained).await;
    }

    /// Apply a mouse event (ARCHITECTURE.md § TUI § The mouse has the table).
    fn on_mouse(&mut self, event: MouseEvent) -> Flow {
        // The sheet covers the rows, and a click elsewhere would move the
        // focus from under it.
        if self.app.sheet.is_some() {
            return Flow::Continue;
        }
        let MouseEvent {
            kind,
            column,
            row,
            // A terminal that keeps Shift for itself sends no event.
            modifiers: _,
        } = event;
        let at = Position::new(column, row);
        let App {
            bucket: _,
            focus,
            pattern,
            cache_bytes: _,
            sheet: _,
            view,
        } = &mut self.app;
        if kind == MouseEventKind::Down(MouseButton::Left) {
            view.quit_asked = false;
        }
        let limit = view.limit_box(pattern.value());
        let control = view.areas(LimitShown::of(limit)).control_at(at);
        let pane = match control {
            Some(Focus::Results) => Some(Pane::Results),
            Some(Focus::History) => Some(Pane::History),
            Some(Focus::Pattern | Focus::Download | Focus::Limit) | None => None,
        };
        let button = match kind {
            MouseEventKind::Down(MouseButton::Left) => {
                // A control that takes no drag acts on the press.
                let click = match (control, limit) {
                    (Some(Focus::Pattern), _) => Some(Click::Pattern),
                    (Some(Focus::Limit), Some(limit)) => Some(Click::Limit(limit)),
                    (Some(Focus::Download), _) => Some(Click::Download(pattern)),
                    (Some(Focus::Limit), None)
                    | (Some(Focus::Results | Focus::History) | None, _) => None,
                };
                if let Some(click) = click {
                    let outcome = handle_click(focus, click);
                    view.selection = None;
                    return self.apply_outcome(outcome, false);
                }
                Button::Press(pane)
            }
            MouseEventKind::Drag(MouseButton::Left) => Button::Drag,
            MouseEventKind::Up(MouseButton::Left) => Button::Release,
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                if let Some(pane) = pane {
                    let items = usize::from(WHEEL_ROWS / render::rows_each(pane));
                    view.wheel(
                        pane,
                        if kind == MouseEventKind::ScrollUp {
                            Wheel::Up(items)
                        } else {
                            Wheel::Down(items)
                        },
                    );
                }
                return Flow::Continue;
            }
            MouseEventKind::Down(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Drag(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Up(MouseButton::Right | MouseButton::Middle)
            | MouseEventKind::Moved
            | MouseEventKind::ScrollLeft
            | MouseEventKind::ScrollRight => return Flow::Continue,
        };
        let held = view.selection.take();
        let text = |pane| view.pane_text(pane);
        let (selection, act) = Selection::on_mouse(held, button, at, text, &self.clipboard);
        view.selection = selection;
        match act {
            Act::Nothing => Flow::Continue,
            Act::Copy { text, mode } => Flow::Copy { text, mode },
            Act::Click(pane, line) => {
                view.select_line(pane, line);
                let outcome = handle_click(focus, Click::Row(pane));
                self.apply_outcome(outcome, false)
            }
        }
    }

    /// Start the pattern as the current query. The session cancels the one
    /// in flight; a `Running` handle moves to `finishing`, and an `Ending`
    /// query's finish, already there, becomes another's.
    fn issue(&mut self) {
        let pattern = self.app.pattern.value().to_owned();
        self.app.view.deadline = None;
        let id = QueryId(self.next_id);
        self.next_id += 1;
        let handle = self.session.query_glob(&pattern, &self.glob_options);
        self.retire_current(Phase::Running(Running {
            id,
            pattern,
            handle,
            progress: Progress::default(),
        }));
    }

    /// The pattern was emptied: cancel the running query, clear the rows.
    fn clear(&mut self) {
        self.app.view.deadline = None;
        self.app.view.rows = None;
        self.retire_current(Phase::Idle);
    }

    /// Put `next` in place of the current query: the one way it stops being
    /// current. Its later matches no longer join a download (row D15), and
    /// it is cancelled if it still runs. A query whose stream or finish ends
    /// stays current: its phase changes without this.
    fn retire_current(&mut self, next: Phase) {
        self.app.view.fix_downloads(SetOf::ListingStopped);
        match std::mem::replace(&mut self.app.view.phase, next) {
            Phase::Running(old) => {
                // The session cancelled it already if `next` is a query.
                old.handle.canceller().cancel();
                self.finish(old.id, old.pattern, old.progress.matched, old.handle);
            }
            Phase::Idle | Phase::Ending(_) | Phase::Ended(_) => {}
        }
    }

    /// Wait for a query that left `Running` among the finishing ones.
    fn finish(&mut self, id: QueryId, pattern: String, matched: Matched, handle: QueryHandle) {
        self.finishing.push(Box::pin(async move {
            Finished {
                id,
                pattern,
                matched,
                status: handle.finish().await,
            }
        }));
    }

    fn on_event(&mut self, event: QueryEvent) {
        let height = self.app.view.height(Pane::Results);
        let QueryView {
            phase,
            rows,
            history: _,
            history_scroll: _,
            history_selected: _,
            deadline: _,
            size_stale: _,
            size: _,
            selection: _,
            downloads,
            quit_asked: _,
        } = &mut self.app.view;
        // Events come only from the handle inside `Running`.
        let Phase::Running(running) = phase else {
            return;
        };
        match event {
            QueryEvent::Matches(batch) => {
                running.progress.matched.add(&batch);
                // Row D13: a download that grows does so with the current
                // query, since one that stops being current ends that.
                for download in downloads {
                    download.grow(&batch);
                }
                match rows {
                    // Arriving rows can bring the count line under a view
                    // that showed the last row; the window that follows
                    // is stored, so the next move starts from what is
                    // drawn.
                    Some(rows) if rows.owner == running.id => {
                        rows.append(batch);
                        rows.scroll = rows.scroll.follow(rows.items.len(), height);
                    }
                    Some(_) | None => {
                        // Always there: a rejected glob sends no event.
                        if let Some(lead) = running.handle.literal_lead() {
                            let pattern = running.pattern.clone();
                            *rows = Some(Rows::new(running.id, pattern, lead.clone(), batch));
                        }
                    }
                }
            }
            QueryEvent::ListingFailed { message } => running.progress.failures.push(message),
            QueryEvent::LimitReached(limit) => {
                running.progress.limit = Some(LimitBox::new(limit));
            }
        }
    }

    fn on_stream_end(&mut self) {
        match std::mem::replace(&mut self.app.view.phase, Phase::Idle) {
            Phase::Running(running) => {
                let Running {
                    id,
                    pattern,
                    handle,
                    progress,
                } = running;
                let lead = handle.literal_lead().cloned();
                self.finish(id, pattern.clone(), progress.matched, handle);
                self.app.view.phase = Phase::Ending(Ending {
                    id,
                    pattern,
                    lead,
                    progress,
                });
            }
            other @ (Phase::Idle | Phase::Ending(_) | Phase::Ended(_)) => {
                self.app.view.phase = other;
            }
        }
    }

    fn on_finished(&mut self, done: Finished) {
        let Finished {
            id,
            pattern,
            matched,
            status,
        } = done;
        let (outcome, listed_at) = outcome_of(status);
        let view = &mut self.app.view;
        view.size_stale = true;
        let ending = match &view.phase {
            Phase::Ending(e) if e.id == id => Some(e),
            Phase::Idle | Phase::Running(_) | Phase::Ending(_) | Phase::Ended(_) => None,
        };
        let current = ending.is_some();
        let lead = ending.and_then(|e| e.lead.clone());
        if current {
            view.fix_downloads(SetOf::of_outcome(&outcome));
            // A query that ended having sent no match owns the rows, empty;
            // a rejected glob has no lead, and never touches them.
            if let Some(lead) = lead
                && view.rows.as_ref().is_none_or(|r| r.owner != id)
            {
                view.rows = Some(Rows::new(id, pattern.clone(), lead, Vec::new()));
            }
        }
        if let Some(rows) = view.rows.as_mut().filter(|r| r.owner == id) {
            if let Some(state) = rows_state(&outcome) {
                rows.state = state;
            }
            rows.listed_at = listed_at;
        }
        if current {
            let limit = match std::mem::replace(&mut view.phase, Phase::Idle) {
                Phase::Running(Running { progress, .. })
                | Phase::Ending(Ending { progress, .. }) => progress.limit,
                Phase::Ended(ended) => ended.limit,
                Phase::Idle => None,
            };
            view.phase = Phase::Ended(Ended {
                id,
                pattern,
                matched,
                outcome,
                limit,
            });
        }
    }
}

async fn next_event(handle: Option<&mut QueryHandle>) -> Option<QueryEvent> {
    match handle {
        Some(handle) => handle.next().await,
        None => std::future::pending().await,
    }
}

/// `TerminalStatus` field by field, with the listing age of what it read.
fn outcome_of(status: TerminalStatus) -> (Outcome, Option<ListedAt>) {
    match status {
        TerminalStatus::Completed { report } => (Outcome::Complete, report.oldest_listed_at()),
        TerminalStatus::Cancelled { report } => (Outcome::Cancelled, report.oldest_listed_at()),
        TerminalStatus::Failed(Failure::InvalidGlob { message }) => {
            (Outcome::ParseError { message }, None)
        }
        TerminalStatus::Failed(Failure::Incomplete {
            messages,
            lost,
            // Its `LimitReached` event put the control in the query's phase.
            limit: _,
            report,
        }) => (
            Outcome::Incomplete { messages, lost },
            report.oldest_listed_at(),
        ),
    }
}

/// The rows' state when their owner ends this way; a parse error never owns
/// rows.
fn rows_state(outcome: &Outcome) -> Option<RowsState> {
    match outcome {
        Outcome::Complete => Some(RowsState::Complete),
        Outcome::Incomplete { .. } => Some(RowsState::Incomplete),
        Outcome::Cancelled => Some(RowsState::Cancelled),
        Outcome::ParseError { .. } => None,
    }
}
