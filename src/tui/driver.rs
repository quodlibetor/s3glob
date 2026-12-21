//! The query state machine (ARCHITECTURE.md § TUI § Queries).
//!
//! [`Driver::next_input`] waits for the next input, and [`Driver::apply`]
//! is the one decider for what it does to the phase, the rows and their
//! scroll, the history snapshot and its selection, and the debounce
//! deadline. Those live in [`QueryView`], whose fields
//! are private to this module, so nothing else writes them.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, Stream, StreamExt as _};
use ratatui::crossterm::event::Event;
use ratatui::layout::{Rect, Size};
use tokio::time::{Instant, Interval, MissedTickBehavior};

use super::input::{KeyOutcome, Pane, ResultsAt, Then, handle_key};
use super::limit::LimitBox;
use super::render;
use super::scroll::{Move, Scroll};
use super::state::{App, LimitShown};
use crate::cache::Cache;
use crate::glob_matcher::{GlobOptions, PrefixResult, pattern_for_match};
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
    items: Vec<PrefixResult>,
    state: RowsState,
    /// `CoverageReport::oldest_listed_at` of the owner's terminal status:
    /// no match is older. `None` while it runs, or if it read nothing.
    listed_at: Option<ListedAt>,
    /// The selection and window. New rows start at the top; arriving
    /// matches only append, so they leave it alone.
    scroll: Scroll,
}

impl Rows {
    pub(crate) fn owner(&self) -> QueryId {
        self.owner
    }

    pub(crate) fn pattern(&self) -> &str {
        &self.pattern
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

/// The queries' state as shown. Only `Driver::apply` writes it.
pub(crate) struct QueryView {
    phase: Phase,
    rows: Option<Rows>,
    /// `Session::history()` as of the last input: the TUI keeps no record
    /// of past queries of its own.
    history: Vec<HistoryEntry>,
    /// The history's window; its `selected` is `history_selected`'s index.
    history_scroll: Scroll,
    /// The selected entry, written only by a move, a recall or a re-run.
    /// `None` selects the newest entry, worked out again at each refresh.
    history_selected: Option<EntryId>,
    /// The debounce deadline: the last edit plus [`DEBOUNCE`], while set.
    deadline: Option<Instant>,
    /// A query finished since the cache size was read.
    size_stale: bool,
    /// The results pane's height in rows, from `render::layout` of the
    /// terminal's size.
    results_height: usize,
    /// The history pane's height in entries, likewise.
    history_height: usize,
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
            results_height: 0,
            history_height: 0,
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

    /// Record the pane heights for a terminal of `size`, and re-follow the
    /// selection with them.
    fn set_size(&mut self, size: Size) {
        // The limit control takes its room from the pattern box alone, so
        // the panes' heights are the same with it and without.
        let areas = render::layout(Rect::new(0, 0, size.width, size.height), LimitShown::No);
        self.results_height = render::results_height(areas.results);
        self.history_height = render::history_height(areas.history);
        if let Some(rows) = &mut self.rows {
            rows.scroll = rows.scroll.follow(rows.items.len(), self.results_height);
        }
        self.follow_history();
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
        .follow(self.history.len(), self.history_height);
    }

    /// Move the history's selection, and keep the entry it lands on.
    fn move_history(&mut self, step: Move) {
        self.history_scroll =
            self.history_scroll
                .moved(step, self.history.len(), self.history_height);
        self.history_selected = self.selected_entry().map(HistoryEntry::id);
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
        let rows = self.rows.as_ref()?;
        let last = rows.items.len().checked_sub(1)?;
        rows.items.get(rows.scroll.selected.min(last))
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
    pub(crate) bucket: String,
    /// The pattern box's first text, issued at once when non-empty.
    pub(crate) glob: String,
    pub(crate) glob_options: GlobOptions,
    pub(crate) error_policy: ErrorPolicy,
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
    Tick,
}

/// What the loop does after an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flow {
    Continue,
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
    next_id: u64,
    /// The `finish()` of every handle that left `Phase::Running`.
    finishing: FuturesUnordered<BoxFuture<'static, Finished>>,
    tick: Interval,
}

impl<S: PageSource> Driver<S> {
    /// Must be called inside a tokio runtime. `size` is the terminal's.
    pub(crate) fn new(cache: Arc<Cache<S>>, config: Config, size: Size) -> Self {
        let Config {
            bucket,
            glob,
            glob_options,
            error_policy,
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
        let mut tick = tokio::time::interval_at(Instant::now() + TICK, TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut driver = Driver {
            app,
            session,
            cache,
            glob_options,
            next_id: 0,
            finishing: FuturesUnordered::new(),
            tick,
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

    /// Wait for the next input. Input comes first, so typing stays
    /// responsive under a stream of matches; the deadline comes before
    /// query events, so a long stream can't delay a refinement. Every arm is
    /// cancel-safe.
    pub(crate) async fn next_input<E>(&mut self, events: &mut E) -> Input
    where
        E: Stream<Item = io::Result<Event>> + Unpin,
    {
        let Driver {
            app,
            session: _,
            cache: _,
            glob_options: _,
            next_id: _,
            finishing,
            tick,
        } = self;
        let deadline = app.view.deadline;
        let running = match &mut app.view.phase {
            Phase::Running(r) => Some(&mut r.handle),
            Phase::Idle | Phase::Ending(_) | Phase::Ended(_) => None,
        };
        let reading = running.is_some();
        tokio::select! {
            biased;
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
            event = next_event(running), if reading => match event {
                Some(event) => Input::Query(event),
                None => Input::StreamEnded,
            },
            _ = tick.tick() => Input::Tick,
        }
    }

    /// Apply `input`: the one decider for the query state machine. After
    /// every input, whatever it was, the history snapshot is refreshed
    /// from the session.
    pub(crate) fn apply(&mut self, input: Input) -> io::Result<Flow> {
        let flow = self.apply_input(input);
        let history = self.session.history();
        self.app.view.refresh_history(history);
        flow
    }

    fn apply_input(&mut self, input: Input) -> io::Result<Flow> {
        match input {
            Input::Terminal(Event::Key(key)) => {
                let App {
                    bucket: _,
                    focus,
                    pattern,
                    cache_bytes: _,
                    view,
                } = &mut self.app;
                let results_at = view.results_at();
                let limit = view.limit_box_mut(pattern.value());
                match handle_key(focus, pattern, limit, results_at, key) {
                    KeyOutcome::Quit => return Ok(Flow::Quit),
                    KeyOutcome::Nothing => {}
                    KeyOutcome::Move(Pane::Results, step) => {
                        let height = self.app.view.results_height;
                        if let Some(rows) = &mut self.app.view.rows {
                            rows.scroll = rows.scroll.moved(step, rows.items.len(), height);
                        }
                    }
                    KeyOutcome::Move(Pane::History, step) => self.app.view.move_history(step),
                    // Recall acts as an edit: the debounce issues it unless
                    // it is the last issued pattern (row 7).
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
                    // Rows 35-37: a pick replaces the pattern with the
                    // selected match; Tab runs it, Enter leaves it to edit.
                    KeyOutcome::Pick(then) => {
                        if let Some(row) = self.app.view.selected_row() {
                            let text = pattern_for_match(row, self.glob_options.delimiter);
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
                }
            }
            Input::Terminal(Event::Resize(width, height)) => {
                self.app.view.set_size(Size { width, height });
            }
            Input::Terminal(
                Event::FocusGained | Event::FocusLost | Event::Mouse(_) | Event::Paste(_),
            ) => {}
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
            Input::Tick => {
                if self.app.view.size_stale {
                    self.app.cache_bytes = self.cache.stats().stored_bytes;
                    self.app.view.size_stale = false;
                }
            }
        }
        Ok(Flow::Continue)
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
        let old = std::mem::replace(
            &mut self.app.view.phase,
            Phase::Running(Running {
                id,
                pattern,
                handle,
                progress: Progress::default(),
            }),
        );
        match old {
            Phase::Running(old) => {
                self.finish(old.id, old.pattern, old.progress.matched, old.handle);
            }
            Phase::Idle | Phase::Ending(_) | Phase::Ended(_) => {}
        }
    }

    /// The pattern was emptied: cancel the running query, clear the rows.
    fn clear(&mut self) {
        self.app.view.deadline = None;
        self.app.view.rows = None;
        match std::mem::replace(&mut self.app.view.phase, Phase::Idle) {
            Phase::Running(running) => {
                running.handle.canceller().cancel();
                let matched = running.progress.matched;
                self.finish(running.id, running.pattern, matched, running.handle);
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
        let QueryView {
            phase,
            rows,
            history: _,
            history_scroll: _,
            history_selected: _,
            deadline: _,
            size_stale: _,
            results_height,
            history_height: _,
        } = &mut self.app.view;
        // Events come only from the handle inside `Running`.
        let Phase::Running(running) = phase else {
            return;
        };
        match event {
            QueryEvent::Matches(batch) => {
                running.progress.matched.add(&batch);
                match rows {
                    // Arriving rows can bring the count line under a view
                    // that showed the last row; the window that follows
                    // is stored, so the next move starts from what is
                    // drawn.
                    Some(rows) if rows.owner == running.id => {
                        rows.items.extend(batch);
                        rows.scroll = rows.scroll.follow(rows.items.len(), *results_height);
                    }
                    Some(_) | None => {
                        *rows = Some(Rows {
                            owner: running.id,
                            pattern: running.pattern.clone(),
                            items: batch,
                            state: RowsState::Live,
                            listed_at: None,
                            scroll: Scroll::TOP,
                        });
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
                self.finish(id, pattern.clone(), progress.matched, handle);
                self.app.view.phase = Phase::Ending(Ending {
                    id,
                    pattern,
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
        let current = matches!(&view.phase, Phase::Ending(e) if e.id == id);
        let parse_error = matches!(outcome, Outcome::ParseError { .. });
        if current {
            // A query that ended having sent no match owns the rows, empty;
            // a parse error never touches them.
            if !parse_error && view.rows.as_ref().is_none_or(|r| r.owner != id) {
                view.rows = Some(Rows {
                    owner: id,
                    pattern: pattern.clone(),
                    items: Vec::new(),
                    state: RowsState::Live,
                    listed_at: None,
                    scroll: Scroll::TOP,
                });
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
