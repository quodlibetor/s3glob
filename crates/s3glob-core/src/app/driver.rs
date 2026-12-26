//! The query state machine (ARCHITECTURE.md § TUI § Queries).
//!
//! [`Driver::poll_input`] gives the next input of the driver's own, and
//! [`Driver::apply`] is the one decider for what any input does to the phase,
//! the rows and their scroll, the history snapshot and its selection, the
//! marks, the debounce deadline and the downloads. Those live in
//! [`QueryView`], whose fields are private to this module, so nothing else
//! writes them. [`QueryView::mark`] is the one decider for what marking does,
//! and [`QueryView::esc_does`] for what Esc does in the results. All of it
//! counts in items: which item a point of the window is on is the app's to know.

use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use tokio::sync::oneshot;
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep};

use super::downloads::{self, Download, DownloadOf, EntryDownload, SetOf};
use super::help::{self, HelpClick, HelpDoes};
use super::input::{
    Click, HistoryAt, KeyOutcome, Pane, Panes, Quit, ResultsAt, ResultsShow, Says, Then, answers,
    handle_click, handle_key, handle_look_key, handle_sheet_key, look, look_download,
    pattern_outcome, read_on,
};
use super::key::Key;
use super::limit::LimitBox;
use super::line_edit::{Applied, Keymap, LineBox, TextAct};
use super::look::{Decode, Images, Look, Looked};
use super::marks::{ListId, Mark, MarkRefusal, MarkedList, Marking, Marks, Source, can_mark};
use super::scroll::{Height, Move, Scroll, Wheel};
use super::sheet::{self, About, BoxHolds, Opener, Sheet, SheetSettings, StartRequest, What};
use super::state::{App, BoxId, Over};
use crate::bucket::Bucket;
use crate::cache::Cache;
use crate::connect::{self, Access};
use crate::download::CommonDir;
use crate::glob_matcher::{GlobOptions, LiteralLead, PrefixResult, pattern_for_match};
use crate::listing::PageSource;
use crate::object::S3Object;
use crate::options::pattern_text;
use crate::query_log::{self, Place, QueryLog};
use crate::run_control::{ErrorPolicy, Lost, RunControl, Unfinished};
use crate::session::history::{EntryId, Past};
use crate::session::{
    Failure, HistoryEntry, ListedAt, QueryEvent, QueryHandle, Session, SessionOptions,
    Supersession, TerminalStatus,
};
use crate::settings::Settings;
use crate::waits::Reason;

/// How long typing must pause before the pattern is issued. About the pause
/// between words for a quick typist; the choice would be the same at 150 or
/// 300 ms, since a needless query costs a cancel and a cache-served replan,
/// never a wrong answer.
pub const DEBOUNCE: Duration = Duration::from_millis(200);

/// How often the age's words and a stale cache size are refreshed.
const TICK: Duration = Duration::from_secs(1);

/// How often the running downloads are read and drawn. A fast one reports
/// thousands of chunks a second, so they are read on a clock, not as they
/// report.
pub(crate) const PROGRESS_EVERY: Duration = Duration::from_millis(100);

/// How long [`Driver::close`] waits for the downloads it stopped to remove
/// their temporary files. It takes a disk that doesn't answer to need more.
pub const STOP_WAIT: Duration = Duration::from_secs(2);

/// How long [`Driver::close`] waits for the last queries to be in the query log.
/// It is part of [`STOP_WAIT`], not after it.
pub(crate) const LOG_WAIT: Duration = Duration::from_millis(500);

/// One issued query, numbered by the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueryId(u64);

/// What a query matched. A common prefix has no size, so `bytes` is the
/// objects' alone and the two are counted apart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Matched {
    pub objects: usize,
    pub prefixes: usize,
    pub bytes: u64,
}

impl Matched {
    pub fn total(self) -> usize {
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
                PrefixResult::Object(object) => self.add_object(object),
                PrefixResult::Prefix(_) => self.prefixes += 1,
            }
        }
    }

    pub(super) fn add_object(&mut self, object: &S3Object) {
        self.objects += 1;
        self.bytes = self.bytes.saturating_add(size_of(object));
    }

    /// Undo [`Self::add_object`] of an object that was added.
    pub(super) fn remove_object(&mut self, object: &S3Object) {
        self.objects -= 1;
        self.bytes = self.bytes.saturating_sub(size_of(object));
    }
}

fn size_of(object: &S3Object) -> u64 {
    u64::try_from(object.size).unwrap_or(0)
}

/// What a query has sent so far.
#[derive(Debug, Default)]
pub struct Progress {
    pub matched: Matched,
    /// The messages of its `ListingFailed` events.
    pub(crate) failures: Vec<String>,
    /// The limit control, once the query stopped at the prefix limit.
    limit: Option<LimitBox>,
}

/// The current query while its events are read.
pub struct Running {
    id: QueryId,
    pattern: String,
    /// The only handle whose events the loop reads.
    handle: QueryHandle,
    progress: Progress,
    /// Why it gets nowhere, as of the last input.
    waits_for: Option<Reason>,
}

/// The current query once its stream has ended, until its finish resolves.
pub struct Ending {
    id: QueryId,
    pattern: String,
    /// `QueryHandle::literal_lead`: `None` exactly for a rejected glob.
    lead: Option<LiteralLead>,
    progress: Progress,
}

/// The current query with its terminal status.
pub struct Ended {
    id: QueryId,
    pattern: String,
    matched: Matched,
    outcome: Outcome,
    limit: Option<LimitBox>,
}

pub enum Phase {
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
    pub fn pattern(&self) -> Option<&str> {
        match self {
            Phase::Idle => None,
            Phase::Running(r) => Some(&r.pattern),
            Phase::Ending(e) => Some(&e.pattern),
            Phase::Ended(e) => Some(&e.pattern),
        }
    }

    /// Why the current query gets nowhere, if it doesn't.
    pub(crate) fn waits_for(&self) -> Option<&Reason> {
        match self {
            Phase::Running(r) => r.waits_for.as_ref(),
            Phase::Idle | Phase::Ending(_) | Phase::Ended(_) => None,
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
pub enum PhaseView<'a> {
    Idle,
    /// `Running` or `Ending`.
    Listing(&'a Progress),
    Ended {
        matched: Matched,
        outcome: &'a Outcome,
    },
}

impl Phase {
    pub fn view(&self) -> PhaseView<'_> {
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
pub enum Outcome {
    Complete,
    Incomplete {
        messages: Vec<String>,
        lost: Vec<Lost>,
        /// What S3 gave no answer for, if the query gave up for that.
        unfinished: Option<Unfinished>,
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
pub struct Rows {
    owner: QueryId,
    /// The owner's glob and its lead. A rejected glob has no lead, so it
    /// never builds rows.
    source: Arc<Source>,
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
            source: Arc::new(Source {
                glob: pattern,
                lead,
            }),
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
        &self.source.glob
    }

    pub(crate) fn literal_lead(&self) -> &LiteralLead {
        &self.source.lead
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
}

/// What the person was asked. The next press of a key or of the left button
/// withdraws it, but for the keys that answer it, which [`answers`] has, and a press
/// on its answers. The same act again says yes, but for [`Question::Leave`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Question {
    /// While a download runs: stop it and quit?
    Quit(QuitBy),
    /// By Esc in the results: clear all the marks?
    ClearMarks,
    /// While something is [`AtStake`]: go back to the start screen?
    Leave,
}

/// What going back to the start screen loses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AtStake {
    /// How many run.
    pub(crate) downloads: usize,
    pub(crate) marks: usize,
}

impl AtStake {
    const NOTHING: AtStake = AtStake {
        downloads: 0,
        marks: 0,
    };
}

/// What asked to end the app, which the question names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuitBy {
    /// `q`.
    Key,
    /// Closing the app's window.
    Window,
}

/// A question that is up.
struct Asked {
    id: AskedId,
    question: Question,
    since: Instant,
    /// Set while a yes by the key that asked waits: see [`REPEAT_GAP`].
    answer: Timer,
    /// Whether the last press on its answers came [`DOUBLE_CLICK`] or more after
    /// `since`. One before may be the rest of what asked.
    pressed_late: bool,
}

/// Tells a question from any other that is asked before or after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AskedId(u64);

/// An answer to the question that was up when it was made, from
/// [`QueryView::answer`], and to no other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnswerRef {
    to: AskedId,
    says: Says,
}

/// What the left button went down on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PressOn {
    /// What answers the question that is up.
    Answer,
    /// What reads on in the preview.
    ReadOn,
    Elsewhere,
}

/// The repeats of a held key come closer together than this, but for the first,
/// which comes after the keyboard's delay as a second press would. So where a
/// repeat looks like a press, an answer by the key that asked waits for this
/// long: if the key comes again meanwhile, it is held.
const REPEAT_GAP: Duration = Duration::from_millis(100);

/// No second click of a double click comes later than this, by most systems'
/// settings. So a click that means another thing than the last one did, on the
/// close button or the start screen's, counts only from then on.
pub const DOUBLE_CLICK: Duration = Duration::from_millis(500);

/// What Esc in the results takes away, the first of these that there is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EscDoes {
    /// It answers [`Question::ClearMarks`].
    Clear,
    /// The question before quitting or going back, the selected text and a mark's
    /// refusal, which every key press drops: those that there are.
    TakeAway,
    /// Back from the marked list to the search's rows.
    LeaveList,
    /// It asks [`Question::ClearMarks`].
    Ask,
    Nothing,
}

/// What marking does with a row that is marked already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IfMarked {
    Unmark,
    Keep,
}

/// What was there before a key press dropped it, for the keys that act on
/// it.
struct Before {
    asked: Option<Asked>,
    esc: EscDoes,
    held: Held,
}

/// Which item the history's selection is on. An entry that is no longer
/// listed, and the marked one once it has gone, select the newest query's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HistorySelected {
    /// The newest query's entry, worked out again at each refresh.
    Newest,
    Entry(EntryId),
    Marked,
}

/// An item of the history pane.
#[derive(Debug, Clone, Copy)]
pub enum HistoryItem<'a> {
    /// The marked files, above the newest query.
    Marked,
    Query(&'a HistoryEntry),
}

impl HistoryItem<'_> {
    /// The downloads that are shown on it.
    pub fn download_of(self) -> DownloadOf {
        match self {
            HistoryItem::Marked => DownloadOf::Marked,
            HistoryItem::Query(entry) => DownloadOf::Glob(entry.glob().to_owned()),
        }
    }
}

/// A row of what the results show.
#[derive(Debug, Clone, Copy)]
pub enum ResultsRow<'a> {
    Match(&'a PrefixResult),
    /// A file of the marked list.
    Marked(&'a Mark),
}

impl<'a> ResultsRow<'a> {
    pub fn key(self) -> &'a str {
        match self {
            ResultsRow::Match(PrefixResult::Object(object)) => &object.key,
            ResultsRow::Match(PrefixResult::Prefix(prefix)) => prefix,
            ResultsRow::Marked(mark) => &mark.object.key,
        }
    }
}

/// How many whole items each pane has room for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Viewport {
    pub results: usize,
    pub history: usize,
    /// Whether a pane says how many items are below it, on a line that takes
    /// the last item's place.
    pub count_line: bool,
}

/// Whether the app holds text that is selected on the screen. The app drops
/// it at a key press, whatever the key does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selected {
    Nothing,
    /// In a pane, or a press or a drag there still goes on.
    InPane,
}

/// A row of a pane, from [`QueryView::row_ref`]. It goes on naming that row,
/// or nothing once the row is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowRef(RowAt);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowAt {
    /// By its place: a query's rows only append.
    Match(QueryId, usize),
    /// By its place: one showing's files are fixed.
    Marked(ListId, usize),
    Entry(EntryId),
    MarkedEntry,
}

/// What a click is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Pattern,
    Limit,
    Download,
    /// The sheet's box: the one place that takes a click while it is open.
    To,
    Row(RowRef),
    /// The mark of a row of the results.
    Mark(RowRef),
    /// The control that goes back to the start screen.
    Back,
    /// The control that opens the help, or one of the open help's.
    Help(HelpClick),
    /// The control that previews the selected row.
    Look,
    /// The one that closes the preview, or stops what was asked for in it.
    CloseLook,
    /// The preview's offer to read on, and to download the file.
    ReadOn,
    DownloadLooked,
    /// An answer to a question. It takes a click whatever covers the rest.
    Answer(AnswerRef),
}

/// The queries' and the downloads' state as shown. Only `Driver::apply` writes it.
pub struct QueryView {
    phase: Phase,
    rows: Option<Rows>,
    /// `Session::history()` as of the last input: the driver keeps no
    /// record of past queries of its own.
    history: Vec<HistoryEntry>,
    /// The history's window; its `selected` is `history_selected`'s index.
    history_scroll: Scroll,
    /// The selected item, written only by a move, a recall, a re-run, a
    /// download or a click.
    history_selected: HistorySelected,
    marks: Marks,
    /// The marked files, while the results show them in place of the rows.
    marked_list: Option<MarkedList>,
    /// The next showing's.
    next_list: ListId,
    /// Why the last key, click or paste did nothing, until the next press.
    refused: Option<Refused>,
    /// Set to the last edit plus [`DEBOUNCE`].
    debounce: Timer,
    /// A query finished since the cache size was read.
    size_stale: bool,
    viewport: Viewport,
    /// Every download, in start order. An ended one stays, to be shown on
    /// its entry.
    downloads: Vec<Download>,
    asked: Option<Asked>,
    /// The next question's.
    next_asked: AskedId,
}

/// Why what the person did did nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The selected row can't be marked.
    Mark(MarkRefusal),
    /// A text would have become longer than `line_edit::MAX_BYTES`.
    TooLong,
}

impl Default for QueryView {
    fn default() -> Self {
        QueryView {
            phase: Phase::Idle,
            rows: None,
            history: Vec::new(),
            history_scroll: Scroll::TOP,
            history_selected: HistorySelected::Newest,
            marks: Marks::default(),
            marked_list: None,
            next_list: ListId(0),
            refused: None,
            debounce: Timer::default(),
            size_stale: false,
            viewport: Viewport::default(),
            downloads: Vec::new(),
            asked: None,
            next_asked: AskedId(0),
        }
    }
}

impl QueryView {
    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    /// The search's rows, which the marked list can be in place of.
    pub fn rows(&self) -> Option<&Rows> {
        self.rows.as_ref()
    }

    pub fn marks(&self) -> &Marks {
        &self.marks
    }

    pub fn refused(&self) -> Option<Refused> {
        self.refused
    }

    pub fn results_show(&self) -> ResultsShow {
        match &self.marked_list {
            Some(_) => ResultsShow::MarkedList,
            None => ResultsShow::Search,
        }
    }

    /// How many rows the results have, on screen or not.
    pub fn results_len(&self) -> usize {
        match (&self.marked_list, &self.rows) {
            (Some(list), _) => list.files().len(),
            (None, Some(rows)) => rows.items.len(),
            (None, None) => 0,
        }
    }

    pub fn results_scroll(&self) -> Scroll {
        match (&self.marked_list, &self.rows) {
            (Some(list), _) => list.scroll,
            (None, Some(rows)) => rows.scroll,
            (None, None) => Scroll::TOP,
        }
    }

    pub fn results_row(&self, index: usize) -> Option<ResultsRow<'_>> {
        match (&self.marked_list, &self.rows) {
            (Some(list), _) => list.files().get(index).map(ResultsRow::Marked),
            (None, Some(rows)) => rows.items.get(index).map(ResultsRow::Match),
            (None, None) => None,
        }
    }

    /// The queries of the history, newest first, as the session last
    /// reported them.
    #[cfg(any(test, feature = "test-support"))]
    pub fn history(&self) -> &[HistoryEntry] {
        &self.history
    }

    /// Whether the history has the marked files' entry: while there are
    /// marks, or something of theirs is followed there.
    fn marked_entry(&self) -> bool {
        !self.marks.is_empty()
            || self.marked_list.is_some()
            || self.downloads.iter().any(|d| *d.of() == DownloadOf::Marked)
    }

    /// How many items the history pane has.
    pub fn history_len(&self) -> usize {
        usize::from(self.marked_entry()) + self.history.len()
    }

    pub fn history_item(&self, index: usize) -> Option<HistoryItem<'_>> {
        let query = match (self.marked_entry(), index) {
            (true, 0) => return Some(HistoryItem::Marked),
            (true, _) => index - 1,
            (false, _) => index,
        };
        self.history.get(query).map(HistoryItem::Query)
    }

    pub fn history_scroll(&self) -> Scroll {
        self.history_scroll
    }

    /// The selected item of the history, if it has any.
    pub(crate) fn selected_item(&self) -> Option<HistoryItem<'_>> {
        self.history_item(self.history_scroll.selected)
    }

    pub fn history_at(&self) -> HistoryAt {
        if self.history_scroll.off_screen() {
            return HistoryAt::OffScreen;
        }
        match self.selected_item() {
            Some(HistoryItem::Marked) => HistoryAt::Marked,
            Some(HistoryItem::Query(_)) | None => HistoryAt::Query,
        }
    }

    /// The selected query's entry.
    pub fn selected_entry(&self) -> Option<&HistoryEntry> {
        match self.selected_item()? {
            HistoryItem::Marked => None,
            HistoryItem::Query(entry) => Some(entry),
        }
    }

    pub fn downloads(&self) -> &[Download] {
        &self.downloads
    }

    /// What the history's selected item shows of its downloads.
    pub(crate) fn selected_download(&self) -> Option<EntryDownload> {
        downloads::of_entry(&self.downloads, &self.selected_item()?.download_of())
    }

    pub fn live_downloads(&self) -> usize {
        self.downloads.iter().filter(|d| d.is_live()).count()
    }

    /// What going back now loses: whether that asks, what the question says, and
    /// whether it still stands.
    pub(crate) fn at_stake(&self) -> AtStake {
        AtStake {
            downloads: self.live_downloads(),
            marks: self.marks.total().objects,
        }
    }

    /// The question on the screen.
    pub fn asked(&self) -> Option<Question> {
        self.asked.as_ref().map(|asked| asked.question)
    }

    /// An answer to that question, for a click.
    pub fn answer(&self, says: Says) -> Option<AnswerRef> {
        let to = self.asked.as_ref()?.id;
        Some(AnswerRef { to, says })
    }

    fn ask(&mut self, question: Question) {
        let id = self.next_asked;
        self.next_asked = AskedId(id.0 + 1);
        self.asked = Some(Asked {
            id,
            question,
            since: Instant::now(),
            answer: Timer::default(),
            pressed_late: false,
        });
    }

    /// End the later matches of every download that still takes them.
    fn fix_downloads(&mut self, set: SetOf) {
        for download in &mut self.downloads {
            download.fix(set);
        }
    }

    /// Whether the debounce deadline is set.
    pub fn typing(&self) -> bool {
        self.debounce.is_set()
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

    /// Whether the pattern box, holding `pattern`, has the current query's
    /// glob.
    fn box_holds(&self, pattern: &str) -> BoxHolds {
        if self.issued_is(pattern) {
            BoxHolds::Issued
        } else {
            BoxHolds::Other
        }
    }

    /// What a pane has room for.
    fn height(&self, pane: Pane) -> Height {
        let Viewport {
            results,
            history,
            count_line,
        } = self.viewport;
        let items = match pane {
            Pane::Results => results,
            Pane::History => history,
        };
        Height { items, count_line }
    }

    /// Record the panes' heights, and re-follow the selections with them.
    fn set_viewport(&mut self, viewport: Viewport) {
        self.viewport = viewport;
        let height = self.height(Pane::Results);
        if let Some(rows) = &mut self.rows {
            rows.scroll = rows.scroll.follow(rows.items.len(), height);
        }
        if let Some(list) = &mut self.marked_list {
            list.scroll = list.scroll.follow(list.files().len(), height);
        }
        self.follow_history();
    }

    pub fn scroll(&self, pane: Pane) -> Scroll {
        match pane {
            Pane::Results => self.results_scroll(),
            Pane::History => self.history_scroll(),
        }
    }

    /// A name for the item at `index` of a pane, if it has one there.
    pub fn row_ref(&self, pane: Pane, index: usize) -> Option<RowRef> {
        let at = match pane {
            Pane::Results => {
                self.results_row(index)?;
                match (&self.marked_list, &self.rows) {
                    (Some(list), _) => RowAt::Marked(list.id, index),
                    (None, Some(rows)) => RowAt::Match(rows.owner, index),
                    (None, None) => return None,
                }
            }
            Pane::History => match self.history_item(index)? {
                HistoryItem::Marked => RowAt::MarkedEntry,
                HistoryItem::Query(entry) => RowAt::Entry(entry.id()),
            },
        };
        Some(RowRef(at))
    }

    /// Where the row is that `row` names, if it is still there.
    fn find(&self, RowRef(at): RowRef) -> Option<(Pane, usize)> {
        match at {
            RowAt::Match(_, index) | RowAt::Marked(_, index) => {
                (self.row_ref(Pane::Results, index) == Some(RowRef(at)))
                    .then_some((Pane::Results, index))
            }
            RowAt::Entry(_) | RowAt::MarkedEntry => (0..self.history_len())
                .find(|&index| self.row_ref(Pane::History, index) == Some(RowRef(at)))
                .map(|index| (Pane::History, index)),
        }
    }

    /// Replace the history snapshot and re-follow its selection.
    fn refresh_history(&mut self, history: Vec<HistoryEntry>) {
        self.history = history;
        self.follow_history();
    }

    /// Point the history's scroll at the selected item and follow it.
    fn follow_history(&mut self) {
        let newest = usize::from(self.marked_entry());
        let selected = match self.history_selected {
            HistorySelected::Newest => newest,
            HistorySelected::Entry(id) => {
                let listed = self.history.iter().position(|e| e.id() == id);
                newest + listed.unwrap_or(0)
            }
            // It is first while it is there, and else the newest query is.
            HistorySelected::Marked => 0,
        };
        let (len, height) = (self.history_len(), self.height(Pane::History));
        self.history_scroll = self.history_scroll.follow_at(selected, len, height);
    }

    /// Change a pane's scroll by `change`, given its scroll, its length and
    /// its height.
    fn scroll_pane(&mut self, pane: Pane, change: impl Fn(Scroll, usize, Height) -> Scroll) {
        let height = self.height(pane);
        match pane {
            Pane::Results => match (&mut self.marked_list, &mut self.rows) {
                (Some(list), _) => list.scroll = change(list.scroll, list.files().len(), height),
                (None, Some(rows)) => {
                    rows.scroll = change(rows.scroll, rows.items.len(), height);
                }
                (None, None) => {}
            },
            Pane::History => {
                self.history_scroll = change(self.history_scroll, self.history_len(), height);
            }
        }
    }

    /// Keep the item the history's selection is on.
    fn store_selected_entry(&mut self) {
        self.history_selected = match self.selected_item() {
            Some(HistoryItem::Marked) => HistorySelected::Marked,
            Some(HistoryItem::Query(entry)) => HistorySelected::Entry(entry.id()),
            None => HistorySelected::Newest,
        };
    }

    /// Apply a move key to a pane's selection.
    fn move_in(&mut self, pane: Pane, step: Move) {
        self.scroll_pane(pane, |scroll, len, height| scroll.moved(step, len, height));
        if pane == Pane::History {
            self.store_selected_entry();
        }
    }

    /// Select the row that `row` names, if it is still there, and say which
    /// pane it is in.
    fn select_row(&mut self, row: RowRef) -> Option<Pane> {
        let (pane, index) = self.find(row)?;
        self.scroll_pane(pane, |scroll, len, height| {
            scroll.select(index, len, height)
        });
        if pane == Pane::History {
            self.store_selected_entry();
        }
        Some(pane)
    }

    /// Bring a pane's selected row into its window.
    fn show(&mut self, pane: Pane) {
        self.scroll_pane(pane, Scroll::show);
    }

    /// Move a pane's window by `change`, which leaves the selection where it
    /// is.
    fn move_window(&mut self, pane: Pane, change: impl Fn(Scroll, usize, Height) -> Scroll) {
        self.scroll_pane(pane, change);
        // A mark's refusal is about the selected row, and Tab, which its words
        // name, would now only show that.
        if self.results_scroll().off_screen() && matches!(self.refused, Some(Refused::Mark(_))) {
            self.refused = None;
        }
    }

    /// What the panes hold, as far as the keys' meaning turns on it.
    pub(crate) fn panes(&self) -> Panes {
        let scroll = self.results_scroll();
        Panes {
            results_at: if scroll.off_screen() {
                ResultsAt::OffScreen
            } else if scroll.selected > 0 && self.results_len() > 0 {
                ResultsAt::Below
            } else {
                ResultsAt::FirstRow
            },
            results: self.results_show(),
            history: self.history_at(),
        }
    }

    /// The selected row of the results, any query's; `None` with no rows.
    fn selected_row(&self) -> Option<ResultsRow<'_>> {
        let last = self.results_len().checked_sub(1)?;
        self.results_row(self.results_scroll().selected.min(last))
    }

    /// The key of the results' selected row, while the row is on screen.
    pub(super) fn shown_selected_key(&self) -> Option<&str> {
        if self.results_scroll().off_screen() {
            return None;
        }
        self.selected_row().map(ResultsRow::key)
    }

    /// Apply a key or click that marks: K1 to K4 of ARCHITECTURE.md § TUI §
    /// Marking files § Keys and clicks.
    fn mark(&mut self, marking: Marking) {
        match marking {
            Marking::ToggleAndDown => {
                self.refused = self.toggle_mark();
                // A refused row stays selected: the words are about it.
                if self.refused.is_none() {
                    self.move_in(Pane::Results, Move::Down);
                }
            }
            Marking::Toggle => self.refused = self.toggle_mark(),
            Marking::RunDown => self.mark_run(Move::Down),
            Marking::RunUp => self.mark_run(Move::Up),
        }
    }

    /// Mark the selected row or unmark it, or say why not.
    fn toggle_mark(&mut self) -> Option<Refused> {
        self.mark_row(IfMarked::Unmark).err().map(Refused::Mark)
    }

    /// Mark the selected row and the one `step` leads to. What can't be
    /// marked is passed over.
    fn mark_run(&mut self, step: Move) {
        let _ = self.mark_row(IfMarked::Keep);
        self.move_in(Pane::Results, step);
        let _ = self.mark_row(IfMarked::Keep);
    }

    /// Mark the selected row, or do what `if_marked` says. Nothing with no
    /// rows.
    fn mark_row(&mut self, if_marked: IfMarked) -> Result<(), MarkRefusal> {
        let index = self.results_scroll().selected;
        let (object, source) = match (&self.marked_list, &self.rows) {
            (Some(list), _) => match list.files().get(index) {
                Some(Mark { object, source }) => (object, source),
                None => return Ok(()),
            },
            (None, Some(rows)) => match rows.items.get(index) {
                Some(row) => (can_mark(row)?, &rows.source),
                None => return Ok(()),
            },
            (None, None) => return Ok(()),
        };
        if if_marked == IfMarked::Unmark && self.marks.contains(&object.key) {
            self.marks.remove(&object.key);
        } else {
            self.marks.add(object, source);
        }
        Ok(())
    }

    /// What Esc in the results does now: E1 to E5 of ARCHITECTURE.md § TUI §
    /// Marking files § Keys and clicks.
    pub(crate) fn esc_does(&self, selected: Selected) -> EscDoes {
        match self.asked() {
            Some(Question::ClearMarks) => EscDoes::Clear,
            Some(Question::Quit(_) | Question::Leave) => EscDoes::TakeAway,
            None if selected == Selected::InPane || self.refused.is_some() => EscDoes::TakeAway,
            None if self.marked_list.is_some() => EscDoes::LeaveList,
            None if !self.marks.is_empty() => EscDoes::Ask,
            None => EscDoes::Nothing,
        }
    }

    /// Show the marks as they are now in the results, from the top.
    fn show_marked(&mut self) {
        let id = self.next_list;
        self.next_list = ListId(id.0 + 1);
        self.marked_list = Some(MarkedList::of(id, &self.marks));
    }

    /// Select the current query's entry by id, and return its glob, to go in
    /// the pattern box: the person is back to searches, so the marked list
    /// is left.
    fn take_selected_glob(&mut self) -> Option<String> {
        let entry = self.selected_entry()?;
        let glob = entry.glob().to_owned();
        self.history_selected = HistorySelected::Entry(entry.id());
        self.marked_list = None;
        Some(glob)
    }
}

/// What a [`Driver`] starts from. An app gets one from `connect::Connected`, and
/// can't make one, or change what it lists and downloads from, so its listings,
/// its downloads and its glob are of one bucket.
pub struct Config<S> {
    /// What queries list.
    pub(crate) cache: Arc<Cache<S>>,
    /// The bucket's name.
    pub(crate) bucket: String,
    /// What downloads come from: the bucket that the cache lists.
    pub(crate) objects: Bucket,
    pub(crate) max_parallelism: usize,
    /// The pattern box's first text, issued at once when non-empty.
    pub(crate) glob: String,
    pub(crate) glob_options: GlobOptions,
    pub(crate) error_policy: ErrorPolicy,
    /// How `objects` signs its requests, for the query log.
    pub(crate) access: Access,
    /// What the bucket was opened with, for the words and the query log:
    /// `objects` and `glob_options` are made of it.
    pub(crate) settings: Settings,
    /// The region that was asked first, for both.
    pub(crate) asked: connect::Asked,
    /// The query log, `query_log::path`; `None` keeps no history across runs.
    pub(crate) log: Option<PathBuf>,
    /// Whose keys edit the texts.
    pub(crate) keymap: Keymap,
    /// What the first download sheet opens with.
    pub(crate) sheet_settings: SheetSettings,
    /// How previews make an image, in an app that shows them.
    pub(crate) decode: Option<Decode>,
}

impl<S> Config<S> {
    /// The bucket's name.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// With `to` in the first download sheet's To, which is
    /// [`sheet::HERE`] without this.
    pub fn saving_to(mut self, to: String) -> Self {
        self.sheet_settings.set_to(&to);
        self
    }

    /// With images in previews, which `decode` makes.
    pub fn showing_images(mut self, decode: Decode) -> Self {
        self.decode = Some(decode);
        self
    }
}

/// A query's finish, resolved.
pub struct Finished {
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

/// Whether a key press is the repeat of a key that is held down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// The first press.
    No,
    Yes,
    /// The app can't tell.
    Unknown,
}

/// What the app did, or the driver waited for.
pub enum Input {
    Key {
        key: Key,
        held: Held,
        selected: Selected,
    },
    /// What the app's own text box did to a text, wherever the focus is.
    Text {
        text_box: BoxId,
        act: TextAct,
    },
    /// A text was pasted, for the box that has the keys. Without one it does
    /// nothing.
    Paste(String),
    /// The left button went down. Elsewhere than on an answer it withdraws a
    /// question and the words of a refusal, so an app sends it before the press's
    /// `Click`.
    Press(PressOn),
    /// The press was on `Target`. `Press` comes before it.
    Click(Target),
    /// The wheel turned over a pane.
    Wheel {
        pane: Pane,
        wheel: Wheel,
    },
    /// The app's own list of a pane was scrolled. It shows `whole` items from
    /// `first` on with nothing cut off.
    ScrolledTo {
        pane: Pane,
        first: usize,
        whole: usize,
    },
    /// The panes' heights changed.
    Viewport(Viewport),
    /// The person closes the app's window, which stays until the app ends.
    Close,
    /// An event of the app's that means nothing here.
    Other,
    /// The time that an answer waited for is over.
    AnswerDue,
    /// The debounce deadline passed.
    Deadline,
    /// An event of the current query.
    Query(QueryEvent),
    /// The current query's stream ended.
    StreamEnded,
    Finished(Finished),
    /// The query log has been read, once: what earlier apps ran here.
    Past(Vec<Past>),
    /// What the open preview's fetch came to.
    #[expect(private_interfaces, reason = "only a preview's own work makes one")]
    Looked(Looked),
    /// Time to read the running downloads.
    Progress,
    Tick,
}

/// What the app does after an input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Flow {
    Continue,
    /// Put this on the clipboard.
    Copy(String),
    /// [`Driver::close`] this bucket, then show the start screen with this text in
    /// its box, `Start::again`.
    Back(String),
    /// Move the preview's text, whose place the app has.
    Scroll(Move),
    Quit,
}

/// A deadline, while set. It holds the timer, so a poll that finds it pending
/// leaves its wake-up in place.
#[derive(Default)]
struct Timer(Option<Pin<Box<Sleep>>>);

impl Timer {
    /// Set it afresh. Must be called inside a tokio runtime.
    fn arm(&mut self, after: Duration) {
        self.0 = Some(Box::pin(tokio::time::sleep(after)));
    }

    fn clear(&mut self) {
        self.0 = None;
    }

    fn is_set(&self) -> bool {
        self.0.is_some()
    }

    /// Ready while a deadline is set and has passed.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            Some(sleep) => sleep.as_mut().poll(cx),
            None => Poll::Pending,
        }
    }
}

/// The session, the queries still finishing, and what is shown.
pub struct Driver<S: PageSource> {
    app: App,
    session: Session<Cache<S>>,
    cache: Arc<Cache<S>>,
    /// What every query is issued with. Only a raise (row 33a) changes it,
    /// and only its prefix limit, upwards.
    glob_options: GlobOptions,
    error_policy: ErrorPolicy,
    objects: Bucket,
    max_parallelism: usize,
    /// What the next sheet opens with.
    sheet_settings: SheetSettings,
    next_id: u64,
    /// The `finish()` of every handle that left `Phase::Running`.
    finishing: FuturesUnordered<BoxFuture<'static, Finished>>,
    /// What the query log held, until it has been read.
    past: Option<oneshot::Receiver<Vec<Past>>>,
    /// The query log's task, if there is a log.
    log: Option<RunControl>,
    /// The previews' runs, the closed ones' too, until they are over.
    looks: Vec<RunControl>,
    /// What previews make images with, in an app that shows them.
    images: Option<Images>,
    /// Polled only while a download runs.
    progress: Interval,
    tick: Interval,
    /// The last press answered a question, so its repeats do nothing.
    answered: bool,
    /// The last key and when it came, whatever it did.
    last_key: Option<(Key, Instant)>,
    /// Who waits for the next input, when the last poll found none.
    waker: Option<Waker>,
}

impl<S: PageSource> Driver<S> {
    /// Must be called inside a tokio runtime.
    pub fn new(config: Config<S>, viewport: Viewport) -> Self {
        let Config {
            cache,
            bucket,
            objects,
            max_parallelism,
            glob,
            glob_options,
            error_policy,
            access,
            settings,
            asked,
            log,
            keymap,
            sheet_settings,
            decode,
        } = config;
        let session = Session::new(
            Arc::clone(&cache),
            SessionOptions {
                supersession: Supersession::CancelPrevious,
                error_policy,
            },
        );
        // Before any query is issued. An endpoint that names no host has no
        // log, since its lines could not be told from another's.
        let place = Place::of(cache.identity());
        let endpoint = place.as_ref().and_then(Place::endpoint).map(str::to_owned);
        let (past, log) = match log.zip(place) {
            Some((path, place)) => {
                let clock = cache.clock();
                let (log, task) = query_log::start(path, place, access, &settings, &asked, clock);
                session.log_to(log);
                let QueryLog { past, run } = task;
                (Some(past), Some(run))
            }
            None => (None, None),
        };
        let mut app = App::new(bucket, endpoint, settings, asked, keymap);
        app.cache_bytes = cache.stats().stored_bytes;
        app.view.set_viewport(viewport);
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
            error_policy,
            objects,
            max_parallelism,
            sheet_settings,
            next_id: 0,
            finishing: FuturesUnordered::new(),
            past,
            log,
            looks: Vec::new(),
            images: decode.map(Images::new),
            progress: every(PROGRESS_EVERY),
            tick: every(TICK),
            answered: false,
            last_key: None,
            waker: None,
        };
        // Row 38: the startup glob is issued as Enter would, cursor at its end.
        if !glob.is_empty() {
            driver.app.pattern = LineBox::new(glob);
            driver.issue();
            let history = driver.session.history();
            driver.app.view.refresh_history(history);
        }
        driver
    }

    pub fn app(&self) -> &App {
        &self.app
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn finishing(&self) -> usize {
        self.finishing.len()
    }

    /// The runs of its queries and downloads, while they may still do something.
    #[cfg(test)]
    pub(crate) fn runs(&self) -> Vec<RunControl> {
        let downloads = self
            .app
            .view
            .downloads
            .iter()
            .filter_map(Download::live_run);
        let mut runs = self.session.runs();
        runs.extend(downloads.cloned());
        runs.extend(self.looks.iter().cloned());
        runs.retain(|run| !run.is_over());
        runs
    }

    /// Whether the query log is still to be read.
    #[cfg(test)]
    pub(crate) fn reads_log(&self) -> bool {
        self.past.is_some()
    }

    /// Take the read of the query log, so that a test says when it is done.
    #[cfg(test)]
    pub(crate) fn take_past(&mut self) -> Option<oneshot::Receiver<Vec<Past>>> {
        self.past.take()
    }

    /// The session's history now, to check the driver's snapshot against.
    #[cfg(any(test, feature = "test-support"))]
    pub fn session_history(&self) -> Vec<HistoryEntry> {
        self.session.history()
    }

    /// Open the next sheet with this text in To.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn set_destination(&mut self, to: &str) {
        self.sheet_settings.set_to(to);
    }

    /// As [`Self::poll_input`]. Cancel-safe: a poll that finds nothing leaves
    /// everything in the driver.
    pub async fn next_input(&mut self) -> Input {
        std::future::poll_fn(|cx| self.poll_input(cx)).await
    }

    /// The next input of the driver's own, for an app that can't stay borrowed
    /// across an await. The deadline comes before query events, so a long
    /// stream can't delay a refinement, and so do the downloads, whose clock
    /// can't starve what is below it. A pending poll is woken by each of them
    /// and by [`Self::apply`]. Any executor can poll it.
    pub fn poll_input(&mut self, cx: &mut Context<'_>) -> Poll<Input> {
        let next = self.poll_sources(cx);
        self.waker = next.is_pending().then(|| cx.waker().clone());
        next
    }

    fn poll_sources(&mut self, cx: &mut Context<'_>) -> Poll<Input> {
        let Driver {
            app,
            session: _,
            cache: _,
            glob_options: _,
            error_policy: _,
            objects: _,
            max_parallelism: _,
            sheet_settings: _,
            next_id: _,
            finishing,
            past,
            log: _,
            looks: _,
            images: _,
            progress,
            tick,
            answered: _,
            last_key: _,
            waker: _,
        } = self;
        if let Some(asked) = &mut app.view.asked
            && asked.answer.poll(cx).is_ready()
        {
            return Poll::Ready(Input::AnswerDue);
        }
        if app.view.debounce.poll(cx).is_ready() {
            return Poll::Ready(Input::Deadline);
        }
        // `None` is that nothing is finishing.
        if let Poll::Ready(Some(done)) = finishing.poll_next_unpin(cx) {
            return Poll::Ready(Input::Finished(done));
        }
        if let Some(reading) = past
            && let Poll::Ready(read) = Pin::new(reading).poll(cx)
        {
            *past = None;
            // An error is that the log's task has died.
            if let Ok(read) = read {
                return Poll::Ready(Input::Past(read));
            }
        }
        if let Over::Look(look) = &mut app.over
            && let Poll::Ready(looked) = look.poll_answer(cx)
        {
            return Poll::Ready(Input::Looked(looked));
        }
        if app.view.live_downloads() > 0 && progress.poll_tick(cx).is_ready() {
            return Poll::Ready(Input::Progress);
        }
        if let Phase::Running(running) = &mut app.view.phase {
            // The handle keeps what it waits on, so a new future each time
            // loses neither an event nor the wake-up.
            if let Poll::Ready(event) = pin!(running.handle.next()).poll(cx) {
                return Poll::Ready(event.map_or(Input::StreamEnded, Input::Query));
            }
        }
        tick.poll_tick(cx).map(|_| Input::Tick)
    }

    /// Apply `input`: the one decider for the query state machine. After
    /// every input, whatever it was, the history snapshot is refreshed
    /// from the session, and what the runs wait for from their records. Must be called inside a tokio runtime.
    pub fn apply(&mut self, input: Input) -> Flow {
        let flow = self.apply_input(input);
        let history = self.session.history();
        self.app.view.refresh_history(history);
        if let Phase::Running(running) = &mut self.app.view.phase {
            running.waits_for = running.handle.waits_for();
        }
        for download in &mut self.app.view.downloads {
            download.ask_waits();
        }
        let (at, followed) = (self.app.at_entry(), self.app.followed());
        downloads::hear(&mut self.app.view.downloads, at.as_ref(), followed.as_ref());
        // There may be a deadline, a query or a download to wait for that the
        // pending poll knew nothing of.
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        flow
    }

    /// Whether the repeats of a held key do nothing: a question is up, or the
    /// last press answered one.
    pub fn drops_repeats(&self) -> bool {
        self.answered || self.app.view.asked.is_some()
    }

    /// Whether this key press is the repeat of a key that is held: the app says
    /// so, or, where it can't tell, the same key came just before, or its answer
    /// waits.
    fn is_repeat(&mut self, key: Key, held: Held) -> bool {
        let now = Instant::now();
        let last = self.last_key.replace((key, now));
        match held {
            Held::No => false,
            Held::Yes => true,
            Held::Unknown => {
                let asked = self.app.view.asked.as_ref();
                let waits = asked.is_some_and(|asked| asked.answer.is_set());
                last.is_some_and(|(last, at)| last == key && (waits || now - at < REPEAT_GAP))
            }
        }
    }

    fn apply_input(&mut self, input: Input) -> Flow {
        match input {
            Input::Key {
                key,
                held,
                selected,
            } => {
                let repeat = self.is_repeat(key, held);
                if repeat && self.drops_repeats() {
                    if let Some(asked) = &mut self.app.view.asked {
                        asked.answer.clear();
                    }
                    return Flow::Continue;
                }
                let esc = self.app.view.esc_does(selected);
                let before = Before {
                    asked: self.app.view.asked.take(),
                    esc,
                    held,
                };
                if !repeat {
                    self.answered = false;
                }
                self.app.view.refused = None;
                if let Some(asked) = &before.asked
                    && let Some(says) = answers(asked.question, &key)
                {
                    return self.answer(asked.question, says);
                }
                let App {
                    keymap,
                    bucket: _,
                    endpoint: _,
                    settings: _,
                    asked: _,
                    focus,
                    pattern,
                    cache_bytes: _,
                    over,
                    view,
                } = &mut self.app;
                let outcome = match over {
                    Over::Sheet(sheet) => {
                        let plan = sheet::plan(sheet, view);
                        let choices = sheet.choices(view);
                        handle_sheet_key(focus, pattern, over, choices, plan, *keymap, key)
                    }
                    Over::Look(_) => handle_look_key(focus, pattern, over, *keymap, key),
                    Over::Help(tab) => KeyOutcome::InHelp(help::handle_key(*tab, key)),
                    Over::Nothing => {
                        let panes = view.panes();
                        let limit = view.limit_box_mut(pattern.value());
                        handle_key(focus, pattern, limit, panes, *keymap, key)
                    }
                };
                return self.apply_outcome(outcome, before);
            }
            Input::Text { text_box, act } => return self.on_text(text_box, act),
            Input::Paste(text) => {
                if let Some(text_box) = self.app.box_with_keys() {
                    return self.on_text(text_box, TextAct::Paste(text));
                }
            }
            // The question stays for the click, and has no other answer by then.
            Input::Press(PressOn::Answer) => {
                if let Some(asked) = &mut self.app.view.asked {
                    asked.answer.clear();
                    asked.pressed_late = asked.since.elapsed() >= DOUBLE_CLICK;
                }
            }
            Input::Press(PressOn::ReadOn) => {
                if let Over::Look(look) = &mut self.app.over {
                    look.press();
                }
            }
            Input::Press(PressOn::Elsewhere) => {
                if self.app.takes_mouse() {
                    self.app.view.asked = None;
                    self.app.view.refused = None;
                }
            }
            Input::Click(target) => return self.on_click(target),
            Input::Wheel { pane, wheel } => {
                if self.app.takes_mouse() {
                    let view = &mut self.app.view;
                    view.move_window(pane, |scroll, len, height| {
                        scroll.scrolled(wheel, len, height)
                    });
                }
            }
            Input::ScrolledTo { pane, first, whole } => {
                if self.app.takes_mouse() {
                    let view = &mut self.app.view;
                    view.move_window(pane, |scroll, len, height| {
                        scroll.scrolled_to(first, whole, len, height)
                    });
                }
            }
            Input::Viewport(viewport) => self.app.view.set_viewport(viewport),
            Input::Close => {
                let asked = self.app.view.asked.take();
                return self.quit_or_ask(QuitBy::Window, asked, Held::No);
            }
            Input::Other => {}
            Input::AnswerDue => return self.answer_due(),
            Input::Deadline => {
                self.app.view.debounce.clear();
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
            // Row 49.
            Input::Past(past) => self.session.adopt(past),
            Input::Looked(looked) => {
                if let Over::Look(look) = &mut self.app.over {
                    look.arrive(looked);
                }
            }
            Input::Progress => {
                let view = &mut self.app.view;
                for download in &mut view.downloads {
                    download.drain();
                }
                let stands = match view.asked() {
                    Some(Question::Quit(_)) => view.live_downloads() > 0,
                    Some(Question::Leave) => view.at_stake() != AtStake::NOTHING,
                    Some(Question::ClearMarks) | None => true,
                };
                if !stands {
                    view.asked = None;
                }
            }
            Input::Tick => {
                if self.app.view.size_stale {
                    self.app.cache_bytes = self.cache.stats().stored_bytes;
                    self.app.view.size_stale = false;
                }
            }
        }
        Flow::Continue
    }

    /// The key that asked `asked` came again, which says yes: at once, or, where it
    /// may be held, once [`REPEAT_GAP`] has passed without another.
    fn again(&mut self, mut asked: Asked, held: Held) -> Flow {
        match held {
            Held::No => self.answer(asked.question, Says::Yes),
            // A repeat never comes here: it does nothing while a question is up.
            Held::Unknown | Held::Yes => {
                asked.answer.arm(REPEAT_GAP);
                self.app.view.asked = Some(asked);
                Flow::Continue
            }
        }
    }

    /// An answer has waited for long enough.
    fn answer_due(&mut self) -> Flow {
        match self.app.view.asked.take() {
            Some(asked) => self.answer(asked.question, Says::Yes),
            None => Flow::Continue,
        }
    }

    /// Do what `question`, which is up no more, was answered.
    fn answer(&mut self, question: Question, says: Says) -> Flow {
        self.answered = true;
        match (question, says) {
            (_, Says::No) => Flow::Continue,
            (Question::Quit(_), Says::Yes) => Flow::Quit,
            (Question::ClearMarks, Says::Yes) => {
                self.app.view.marks.clear();
                Flow::Continue
            }
            (Question::Leave, Says::Yes) => self.back(),
        }
    }

    /// An answer was clicked. One to a question that is no longer up does nothing,
    /// and neither does a yes whose press came too soon.
    fn on_answer(&mut self, AnswerRef { to, says }: AnswerRef) -> Flow {
        let counts = |asked: &mut Asked| {
            asked.id == to
                && match says {
                    Says::Yes => asked.pressed_late,
                    Says::No => true,
                }
        };
        match self.app.view.asked.take_if(counts) {
            Some(asked) => {
                self.app.view.refused = None;
                self.answer(asked.question, says)
            }
            None => Flow::Continue,
        }
    }

    /// `q` or closing the window: quit, or ask first while a download runs. With that
    /// question up already, whichever way it was asked, it says yes. `q`'s own may be
    /// `q` that is held, and closing says nothing to it before [`DOUBLE_CLICK`].
    fn quit_or_ask(&mut self, by: QuitBy, asked: Option<Asked>, held: Held) -> Flow {
        if self.app.view.live_downloads() == 0 {
            return Flow::Quit;
        }
        if let Some(asked) = asked {
            match (asked.question, by) {
                (Question::Quit(QuitBy::Key), QuitBy::Key) => return self.again(asked, held),
                (Question::Quit(_), QuitBy::Window) if asked.since.elapsed() < DOUBLE_CLICK => {
                    self.app.view.asked = Some(asked);
                    return Flow::Continue;
                }
                (Question::Quit(_), _) => return self.answer(asked.question, Says::Yes),
                (Question::ClearMarks | Question::Leave, _) => {}
            }
        }
        self.app.view.ask(Question::Quit(by));
        Flow::Continue
    }

    /// Go back to the start screen, or ask first: while something is at stake.
    /// The same act again doesn't answer that question, so that a held key or a second
    /// click can't.
    fn back_or_ask(&mut self) -> Flow {
        if self.app.view.at_stake() == AtStake::NOTHING {
            return self.back();
        }
        self.app.view.ask(Question::Leave);
        Flow::Continue
    }

    /// With the bucket and what the pattern box has now, issued or not.
    fn back(&self) -> Flow {
        Flow::Back(pattern_text(&self.app.bucket, self.app.pattern.value()))
    }

    /// Act on what a key, or a click on a control, asks for.
    fn apply_outcome(&mut self, outcome: KeyOutcome, before: Before) -> Flow {
        match outcome {
            KeyOutcome::Quit(Quit::Now) => return Flow::Quit,
            KeyOutcome::Quit(Quit::Ask) => {
                return self.quit_or_ask(QuitBy::Key, before.asked, before.held);
            }
            KeyOutcome::Leave => return self.back_or_ask(),
            KeyOutcome::Mark(marking) => self.app.view.mark(marking),
            KeyOutcome::ShowMarked => self.app.view.show_marked(),
            KeyOutcome::Back => match before.esc {
                EscDoes::Clear => {
                    if let Some(asked) = before.asked {
                        return self.again(asked, before.held);
                    }
                }
                EscDoes::LeaveList => self.app.view.marked_list = None,
                EscDoes::Ask => self.app.view.ask(Question::ClearMarks),
                // The press has taken it away already.
                EscDoes::TakeAway | EscDoes::Nothing => {}
            },
            KeyOutcome::Nothing => {}
            KeyOutcome::Move(pane, step) => self.app.view.move_in(pane, step),
            KeyOutcome::Show(pane) => self.app.view.show(pane),
            // Recall acts as an edit: the debounce issues it unless it is
            // the last issued pattern (row 7).
            KeyOutcome::Recall => {
                if let Some(glob) = self.app.view.take_selected_glob() {
                    self.app.pattern.replace(glob);
                    self.app.view.debounce.arm(DEBOUNCE);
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
                    let text = pattern_for_match(row.key(), self.glob_options.delimiter);
                    self.app.pattern.replace(text);
                    match then {
                        Then::Run => self.issue(),
                        Then::Edit => self.app.view.debounce.clear(),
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
            KeyOutcome::Edited => self.on_edited(),
            KeyOutcome::Killed(text) => {
                self.on_edited();
                return Flow::Copy(text);
            }
            KeyOutcome::Copy(text) => return Flow::Copy(text),
            KeyOutcome::TooLong => self.app.view.refused = Some(Refused::TooLong),
            KeyOutcome::OpenSheet => self.open_sheet(Opener::Box),
            KeyOutcome::OpenMarkedSheet => self.open_sheet(Opener::Marks),
            // Rows 41 and 42.
            KeyOutcome::OpenSheetForEntry => {
                if let Some(glob) = self.app.view.take_selected_glob() {
                    self.app.pattern.replace(glob);
                    self.open_sheet(Opener::Entry);
                }
            }
            KeyOutcome::StartDownload(request) => self.start_download(request),
            KeyOutcome::Look => self.open_look(),
            KeyOutcome::CloseLook => {
                self.close_look();
                // Its repeats would close it, clear the marks, or ask to.
                self.answered = true;
            }
            KeyOutcome::ReadOn => {
                self.read_on();
                self.answered = true;
            }
            KeyOutcome::OpenSheetForLook => self.open_sheet_for_look(),
            KeyOutcome::Scroll(step) | KeyOutcome::InHelp(HelpDoes::Scroll(step)) => {
                return Flow::Scroll(step);
            }
            KeyOutcome::InHelp(HelpDoes::Nothing) => {}
            KeyOutcome::InHelp(HelpDoes::Quit) => return Flow::Quit,
            KeyOutcome::OpenHelp(tab) | KeyOutcome::InHelp(HelpDoes::Show(tab)) => {
                self.app.over = Over::Help(tab);
            }
            KeyOutcome::InHelp(HelpDoes::Close) => {
                self.app.over = Over::Nothing;
                // Its repeats would clear the marks, or ask to.
                self.answered = true;
            }
            // Rows D6 and D8.
            KeyOutcome::CancelDownloads => {
                let view = &mut self.app.view;
                if let Some(of) = view.selected_item().map(HistoryItem::download_of) {
                    for download in &mut view.downloads {
                        if *download.of() == of {
                            download.cancel();
                        }
                    }
                }
            }
        }
        Flow::Continue
    }

    /// The pattern's text changed.
    fn on_edited(&mut self) {
        if self.app.pattern.value().is_empty() {
            self.clear();
        } else {
            self.app.view.debounce.arm(DEBOUNCE);
        }
    }

    /// Do what the app's box did to the text that it draws. A text that isn't
    /// shown, or is under the open sheet or preview, stays as it is.
    fn on_text(&mut self, text_box: BoxId, act: TextAct) -> Flow {
        let App {
            keymap: _,
            bucket: _,
            endpoint: _,
            settings: _,
            asked: _,
            focus: _,
            pattern,
            cache_bytes: _,
            over,
            view,
        } = &mut self.app;
        let applied = match (text_box, over) {
            (BoxId::To, Over::Sheet(sheet)) => sheet.act(act),
            (BoxId::Pattern, Over::Nothing) => pattern.act(act),
            (BoxId::Limit, Over::Nothing) => match view.limit_box_mut(pattern.value()) {
                Some(limit) => limit.act(act),
                None => return Flow::Continue,
            },
            (BoxId::To, Over::Nothing)
            | (BoxId::Pattern | BoxId::Limit, Over::Sheet(_))
            | (_, Over::Look(_) | Over::Help(_)) => return Flow::Continue,
        };
        match applied {
            // As a key does. A press that only selects has done it already.
            Applied::Changed | Applied::Killed(_) => {
                view.asked = None;
                view.refused = None;
            }
            Applied::TooLong => {
                view.refused = Some(Refused::TooLong);
                return Flow::Continue;
            }
            Applied::Unchanged | Applied::Unbound => return Flow::Continue,
        }
        let outcome = match text_box {
            BoxId::Pattern => pattern_outcome(applied),
            BoxId::Limit | BoxId::To => KeyOutcome::Nothing,
        };
        let before = Before {
            asked: None,
            esc: EscDoes::Nothing,
            held: Held::No,
        };
        self.apply_outcome(outcome, before)
    }

    /// Rows 39, 40 and 48. A sheet about a search is about the pattern box's
    /// glob, so that is made the current query first. Nothing can issue
    /// another while the sheet is open.
    fn open_sheet(&mut self, opener: Opener) {
        let view = &self.app.view;
        let in_box = self.app.pattern.value();
        let holds = view.box_holds(in_box);
        let offer = sheet::offer(opener, view.results_show(), in_box, holds, view.marks());
        match (&offer.about, holds) {
            (About::Search, BoxHolds::Other) => self.issue(),
            (About::Search, BoxHolds::Issued) | (About::Marked | About::File(_), _) => {
                self.app.view.debounce.clear();
            }
        }
        let sheet = Sheet::open(&self.sheet_settings, offer, self.app.keymap);
        self.app.over = Over::Sheet(Box::new(sheet));
    }

    /// Row V25: a sheet for the previewed file, in the preview's place. As under any
    /// sheet, no search begins.
    fn open_sheet_for_look(&mut self) {
        let Over::Look(look) = &self.app.over else {
            return;
        };
        let Some(file) = look.listed() else {
            return;
        };
        let offer = sheet::Offer {
            about: About::File(file.clone()),
            first: What::File,
        };
        self.app.view.debounce.clear();
        let sheet = Sheet::open(&self.sheet_settings, offer, self.app.keymap);
        self.app.over = Over::Sheet(Box::new(sheet));
    }

    /// Rows V8, V21 and V24.
    fn close_look(&mut self) {
        if let Over::Look(look) = &mut self.app.over
            && look.close()
        {
            self.app.over = Over::Nothing;
        }
    }

    /// Row V22.
    fn read_on(&mut self) {
        if let Over::Look(look) = &mut self.app.over
            && let Some(run) = look.read_on(&self.objects, self.images.as_ref())
        {
            self.keep_look(run);
        }
    }

    /// Keep the run of a preview's work until it is over, for [`Self::close`].
    fn keep_look(&mut self, run: RunControl) {
        self.looks.retain(|run| !run.is_over());
        self.looks.push(run);
    }

    /// Rows V1, V2 and V4: preview the selected row, if there is one.
    fn open_look(&mut self) {
        let view = &self.app.view;
        let file = match (view.selected_row(), &view.rows) {
            (Some(ResultsRow::Match(row)), Some(rows)) => match can_mark(row) {
                Ok(object) => Ok(Mark {
                    object: object.clone(),
                    source: Arc::clone(&rows.source),
                }),
                Err(_) => Err(row),
            },
            (Some(ResultsRow::Marked(mark)), _) => Ok(mark.clone()),
            // Only rows have a row of theirs.
            (Some(ResultsRow::Match(_)) | None, _) => return,
        };
        let look = match file {
            Ok(file) => {
                let (look, run) = Look::start(&self.objects, file, self.images.as_ref());
                self.keep_look(run);
                look
            }
            Err(prefix) => Look::of_prefix(ResultsRow::Match(prefix).key()),
        };
        self.app.over = Over::Look(Box::new(look));
    }

    /// Row D1.
    fn start_download(&mut self, request: StartRequest) {
        let request = request.into_parts();
        let selected = match &request.of {
            // `None` would leave the selection where it is; an entry whose
            // query has matches is never gone.
            DownloadOf::Glob(glob) => self.session.keep_entry(glob).map(HistorySelected::Entry),
            DownloadOf::Marked => Some(HistorySelected::Marked),
        };
        if let Some(selected) = selected {
            self.app.view.history_selected = selected;
            // Where the download is followed, wherever the wheel had left
            // the window. The index comes first.
            self.app.view.follow_history();
            self.app.view.show(Pane::History);
        }
        self.sheet_settings = request.settings.clone();
        self.app.view.downloads.push(Download::start(
            self.objects.clone(),
            self.error_policy,
            self.max_parallelism,
            request,
        ));
    }

    /// Close the bucket, to go back or to end the app (rows B7 and D11). Now:
    /// clear the debounce, so that no search begins; close the query log, with
    /// the search that still lists; and cancel every download, every preview's work
    /// and every query, the replaced ones too. A second call cancels nothing more, and waits for
    /// what is left.
    ///
    /// The future waits, for at most [`STOP_WAIT`] in all, until those have
    /// ended, the downloads with their temporary files removed, and, for at most
    /// [`LOG_WAIT`] of it, until the log is written. It borrows nothing, so the
    /// driver can be dropped before it, and must be polled inside a tokio
    /// runtime.
    pub fn close(&mut self) -> impl Future<Output = ()> + Send + use<S> {
        self.app.view.debounce.clear();
        self.session.close_log();
        let mut runs = Vec::new();
        for download in &mut self.app.view.downloads {
            runs.extend(download.live_run().cloned());
            download.cancel();
        }
        for run in &self.looks {
            run.cancel();
        }
        runs.extend(self.looks.iter().cloned());
        runs.extend(self.session.cancel_all());
        let log = self.log.clone();
        async move {
            let logged = async {
                if let Some(log) = log {
                    log.drained().await;
                }
            };
            let drained = async {
                for run in runs {
                    run.drained().await;
                }
            };
            // Past the bound the files may stay: a disk has stopped answering.
            let _ = tokio::join!(
                tokio::time::timeout(STOP_WAIT, drained),
                tokio::time::timeout(LOG_WAIT, logged),
            );
        }
    }

    /// Apply a click: M8, M16, M18 and M20 to M24 of the table in ARCHITECTURE.md §
    /// TUI § The mouse. One on a control or a row that is gone does nothing.
    fn on_click(&mut self, target: Target) -> Flow {
        match (&mut self.app.over, target) {
            (_, Target::Answer(answer)) => return self.on_answer(answer),
            (Over::Sheet(sheet), Target::To) => {
                sheet.go_to_to();
                return Flow::Continue;
            }
            (Over::Look(_), Target::CloseLook) => {
                self.close_look();
                return Flow::Continue;
            }
            (Over::Look(look), Target::ReadOn) => {
                if look.pressed_late() && read_on(look) == KeyOutcome::ReadOn {
                    self.read_on();
                }
                return Flow::Continue;
            }
            (Over::Look(look), Target::DownloadLooked) => {
                if look_download(look) == KeyOutcome::OpenSheetForLook {
                    self.open_sheet_for_look();
                }
                return Flow::Continue;
            }
            (over @ (Over::Nothing | Over::Help(_)), Target::Help(click)) => {
                let open = match over {
                    Over::Help(tab) => Some(*tab),
                    Over::Nothing | Over::Sheet(_) | Over::Look(_) => None,
                };
                *over = help::on_click(open, click).map_or(Over::Nothing, Over::Help);
                return Flow::Continue;
            }
            (Over::Sheet(_) | Over::Look(_) | Over::Help(_), _) => return Flow::Continue,
            (Over::Nothing, _) => {}
        }
        // A question that is up has its own targets, which are handled above: a click on
        // anything else is no key that answers it, and no Esc. It can still ask one, as
        // Back does.
        let before = Before {
            asked: None,
            esc: EscDoes::Nothing,
            held: Held::No,
        };
        if target == Target::Look {
            if !self.app.offers_look() {
                return Flow::Continue;
            }
            return self.apply_outcome(look(self.app.view.panes()), before);
        }
        let App {
            keymap: _,
            bucket: _,
            endpoint: _,
            settings: _,
            asked: _,
            focus,
            pattern,
            cache_bytes: _,
            over: _,
            view,
        } = &mut self.app;
        let click = match target {
            Target::Pattern => Click::Pattern,
            Target::Limit => match view.limit_box(pattern.value()) {
                Some(limit) => Click::Limit(limit),
                None => return Flow::Continue,
            },
            Target::Download => Click::Download(pattern),
            // It is no place for the keys.
            Target::Back => return self.back_or_ask(),
            Target::To
            | Target::Look
            | Target::CloseLook
            | Target::ReadOn
            | Target::DownloadLooked
            | Target::Help(_)
            | Target::Answer(_) => {
                return Flow::Continue;
            }
            Target::Row(row) => match view.select_row(row) {
                Some(pane) => Click::Row(pane),
                None => return Flow::Continue,
            },
            Target::Mark(row) => match view.select_row(row) {
                Some(Pane::Results) => Click::Mark,
                // It has no marks.
                Some(Pane::History) => Click::Row(Pane::History),
                None => return Flow::Continue,
            },
        };
        let outcome = handle_click(focus, click);
        self.apply_outcome(outcome, before)
    }

    /// Start the pattern as the current query. The session cancels the one
    /// in flight; a `Running` handle moves to `finishing`, and an `Ending`
    /// query's finish, already there, becomes another's.
    fn issue(&mut self) {
        let pattern = self.app.pattern.value().to_owned();
        self.app.view.debounce.clear();
        let id = QueryId(self.next_id);
        self.next_id += 1;
        let handle = self.session.query_glob(&pattern, &self.glob_options);
        self.retire_current(Phase::Running(Running {
            id,
            pattern,
            handle,
            progress: Progress::default(),
            waits_for: None,
        }));
    }

    /// The pattern was emptied: cancel the running query, clear the rows.
    fn clear(&mut self) {
        self.app.view.debounce.clear();
        self.app.view.rows = None;
        self.retire_current(Phase::Idle);
    }

    /// Put `next` in place of the current query: the one way it stops being
    /// current. Its later matches no longer join a download (row D15), and
    /// it is cancelled if it still runs. The marked list is left, and the
    /// marks stay. A query whose stream or finish ends stays current: its
    /// phase changes without this.
    fn retire_current(&mut self, next: Phase) {
        self.app.view.marked_list = None;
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
            marks: _,
            marked_list: _,
            next_list: _,
            refused: _,
            debounce: _,
            size_stale: _,
            viewport: _,
            downloads,
            asked: _,
            next_asked: _,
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
                    waits_for: _,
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
            unfinished,
            // Its `LimitReached` event put the control in the query's phase.
            limit: _,
            report,
        }) => (
            Outcome::Incomplete {
                messages,
                lost,
                unfinished,
            },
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
