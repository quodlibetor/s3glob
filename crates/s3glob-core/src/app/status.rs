//! What the status line says, the results pane's title and the count of the
//! marks on its border, and the history's entries.
//!
//! [`line`] is the one decider for the status line and [`words`] its one
//! wording map; [`results_title`] shares the state words. [`history_state`]
//! words a query's entry and [`marked_state`] the marked files' one,
//! [`limit_words`] the limit control, [`refused_words`] a row that can't be
//! marked or a text that is too long and [`instead_of_rows`] a results pane with none, and [`age`] is
//! the one rule from a listing's time to an [`Age`]. A line that must fit is
//! measured by the app's [`Fit`]. [`Said`] is words with their [`Tone`].

use std::fmt;
use std::time::Duration;

use humansize::{DECIMAL, FixedAt, SizeFormatter};

use super::downloads::{self, DownloadEnd, DownloadOutcome, EntryDownload, News, SetOf};
use super::driver::{
    AtStake, Matched, Outcome, PhaseView, QueryView, Question, QuitBy, Refused, RowsState, Target,
};
use super::help;
use super::input::{self, HasMarks, LiveDownload, ResultsShow, Says};
use super::limit::{LimitBox, NotALimit};
use super::line_edit::MAX_BYTES;
use super::look;
use super::marks::MarkRefusal;
use super::sheet::{self, PlannedSet, set_words};
use super::state::{App, LimitShown, Over};
use crate::retry::NO_ANSWER;
use crate::run_control::Unfinished;
use crate::session::history::RanAt;
use crate::session::{Ended, HistoryEntry, ListedAt, Partial, RunState};
use crate::waits::Reason;

mod start;

use start::characters;

pub(crate) use start::refusal_line;
#[cfg(test)]
pub(crate) use start::words_of;
pub use start::{
    OPTIONS, SIGN_IN, START_BOX, action_words, bucket_words, choice_words, field_choices,
    field_empty, field_label, field_name, field_words, lent_words, no_rows, options_words,
    pane_act_words, pane_title, remedy_line, row_words, rows_below, sign_in_words, start_hints,
    start_message,
};

/// How an app measures and draws text.
pub trait Fit {
    /// How much of a line `text` takes.
    fn width(&self, text: &str) -> usize;

    /// `text` as it is drawn, in the units that a cut keeps or drops whole.
    /// Each is seen, and at least 1 wide: an app draws a mark for a control
    /// character and for one that has no width, so that a key can't hide one.
    fn symbols(&self, text: &str) -> Vec<String>;
}

/// Stands for text that is cut off or hidden.
pub const HIDDEN: &str = "…";

/// How words ask to be noticed. What that looks like is the app's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Plain,
    /// The next key answers it.
    Question,
    /// Something the person asked for can't be done, or wasn't.
    Alert,
}

/// Words and their tone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Said {
    pub words: String,
    pub tone: Tone,
}

impl Said {
    fn plain(words: String) -> Self {
        Said {
            words,
            tone: Tone::Plain,
        }
    }

    fn alert(words: String) -> Self {
        Said {
            words,
            tone: Tone::Alert,
        }
    }
}

/// What the history says while it has no entry.
pub fn no_queries() -> Said {
    Said::plain("No queries yet".to_owned())
}

/// What the status line says.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusLine {
    pub(crate) state: QueryState,
    /// Of the downloads. It is drawn unless `state` takes the whole line.
    pub(crate) news: Option<News>,
    pub(crate) cache_bytes: usize,
    pub(crate) age: Age,
}

/// The left side: the query's state, or a download's.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum QueryState {
    Asked(Asks),
    /// The history has focus, on an entry with a download.
    Download(EntryDownload),
    /// The pattern is empty.
    Prompt,
    /// The debounce deadline is set.
    Typing,
    Listing {
        matched: Matched,
        failures: usize,
        limit: bool,
        /// Why it gets nowhere.
        waits_for: Option<Reason>,
    },
    Complete {
        matched: Matched,
    },
    Incomplete {
        matched: Matched,
        why: Why,
    },
    Cancelled {
        matched: Matched,
    },
    ParseError {
        message: String,
    },
}

/// The question that is up, with what it is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Asks {
    /// The app was to end while this many downloads run.
    Quit { downloads: usize, by: QuitBy },
    /// Esc was pressed in the results with this many files marked.
    Clear { marks: usize },
    /// The person was to go back to the start screen, which loses this.
    Leave(AtStake),
}

impl Asks {
    fn of(view: &QueryView) -> Option<Self> {
        Some(match view.asked()? {
            Question::Quit(by) => Asks::Quit {
                downloads: view.live_downloads(),
                by,
            },
            Question::ClearMarks => Asks::Clear {
                marks: view.marks().total().objects,
            },
            Question::Leave => Asks::Leave(view.at_stake()),
        })
    }
}

/// Why a query is incomplete, the first that applies.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Why {
    /// S3 gave no answer for the first of these, and for so many `more`.
    NoAnswer {
        part: Part,
        more: usize,
        /// The messages of other failures.
        errors: usize,
    },
    /// Discovery stopped at the prefix limit.
    Limit,
    Failed {
        count: usize,
        first: String,
    },
    /// Tasks panicked: what they lost, worded by `Lost`'s `Display`.
    Lost(String),
}

/// What of the bucket is missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Part {
    /// All that a glob like `*` asks for first.
    Bucket,
    /// A prefix or a key, or a whole URI of another bucket's.
    Named(String),
    /// The run can't say.
    Unknown,
}

impl Part {
    /// The first of `unfinished` in `bucket`, and how many more there are.
    fn first(unfinished: &Unfinished, bucket: &str) -> (Self, usize) {
        let Some((uri, more)) = unfinished.first() else {
            return (Part::Unknown, 0);
        };
        let key = uri
            .strip_prefix("s3://")
            .and_then(|rest| rest.strip_prefix(bucket))
            .and_then(|rest| rest.strip_prefix('/'));
        let part = match key {
            Some("") => Part::Bucket,
            Some(key) => Part::Named(key.to_owned()),
            None => Part::Named(uri.to_owned()),
        };
        (part, more)
    }
}

/// The right side's age: of the rows shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Age {
    NotListed,
    Listing,
    Listed(Duration),
}

/// The status line for `app` at `now`.
pub fn line(app: &App, now: ListedAt) -> StatusLine {
    let view = &app.view;
    let download = app
        .followed()
        .and_then(|of| downloads::of_entry(view.downloads(), &of));
    let state = match (Asks::of(view), download) {
        (Some(asks), _) => QueryState::Asked(asks),
        (None, Some(download)) => QueryState::Download(download),
        (None, None) => query_state(app),
    };
    let age = match view.rows() {
        None => Age::NotListed,
        Some(rows) => age(rows.state() == RowsState::Live, rows.listed_at(), now),
    };
    StatusLine {
        state,
        news: downloads::news(view.downloads()),
        cache_bytes: app.cache_bytes,
        age,
    }
}

/// The current query's state.
fn query_state(app: &App) -> QueryState {
    let view = &app.view;
    match view.phase().view() {
        // The error stays until the next query replaces it.
        PhaseView::Ended {
            outcome: Outcome::ParseError { message },
            ..
        } => QueryState::ParseError {
            message: message.clone(),
        },
        _ if view.typing() => QueryState::Typing,
        PhaseView::Idle => QueryState::Prompt,
        PhaseView::Listing(progress) => QueryState::Listing {
            matched: progress.matched,
            failures: progress.failures.len(),
            limit: view.limit_hit(),
            waits_for: view.phase().waits_for().cloned(),
        },
        PhaseView::Ended { matched, outcome } => match outcome {
            Outcome::Complete => QueryState::Complete { matched },
            Outcome::Cancelled => QueryState::Cancelled { matched },
            Outcome::Incomplete {
                messages,
                lost,
                unfinished,
            } => {
                let why = if let Some(unfinished) = unfinished {
                    let (part, more) = Part::first(unfinished, &app.bucket);
                    Why::NoAnswer {
                        part,
                        more,
                        errors: messages.len(),
                    }
                } else if view.limit_hit() {
                    Why::Limit
                } else if let Some(first) = messages.first() {
                    Why::Failed {
                        count: messages.len(),
                        first: first.clone(),
                    }
                } else {
                    Why::Lost(
                        lost.iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join("; "),
                    )
                };
                QueryState::Incomplete { matched, why }
            }
            // Matched by the first arm.
            Outcome::ParseError { message } => QueryState::ParseError {
                message: message.clone(),
            },
        },
    }
}

/// A listing's age at `now`: `Listing` while it is `live`, otherwise how
/// long ago `listed_at` was, if it read anything.
pub(crate) fn age(live: bool, listed_at: Option<ListedAt>, now: ListedAt) -> Age {
    match (live, listed_at) {
        (true, _) => Age::Listing,
        (false, None) => Age::NotListed,
        (false, Some(at)) => Age::Listed(at.age_at(now)),
    }
}

/// An entry's second line, under its glob, `width` wide: a running
/// download's progress, else its match count and state, after a mark for how
/// its newest download ended. Words for every `RunState` and `Annotation`;
/// the age in the status line's words, without "listed" before a time (the
/// pane is narrow, and it is implied there). "ran" before one says that it is
/// the query's age, an earlier app's: nothing of it is cached.
pub fn history_state(
    entry: &HistoryEntry,
    download: Option<&EntryDownload>,
    now: ListedAt,
    fit: &dyn Fit,
    width: usize,
) -> String {
    let mark = match download {
        None => "  ",
        Some(EntryDownload::Live {
            files,
            received,
            total,
            growing,
            to: _,
            // It has no room.
            waits_for: _,
        }) => return live_words(*files, *received, *total, *growing, fit, width),
        Some(EntryDownload::Ended { end, .. }) => end_mark(end),
    };
    let state = entry.state();
    let age = age_words(age(state == RunState::Listing, entry.listed_at(), now), "");
    let matches = count(entry.matches());
    let incomplete = state_word(RowsState::Incomplete);
    let words = match state {
        RunState::Listing | RunState::Complete => format!("{mark}{matches} · {age}"),
        RunState::Incomplete(Partial::Cancelled | Partial::Failed) => {
            format!("{mark}{matches} · {incomplete} · {age}")
        }
        RunState::Past { ended, ran_at } => {
            format!("{mark}{matches} · {}", past_words(ended, ran_at, now))
        }
    };
    // Task 007 words each variant here, at the end of the line.
    if let Some(annotation) = entry.annotation() {
        match annotation {}
    }
    words
}

/// The tone of an entry's second line.
pub fn entry_tone(download: Option<&EntryDownload>) -> Tone {
    match download {
        Some(EntryDownload::Ended { end, .. }) if end.failed() => Tone::Alert,
        Some(EntryDownload::Ended { .. } | EntryDownload::Live { .. }) | None => Tone::Plain,
    }
}

/// The second line of the marked files' entry, `width` wide: how its
/// newest download is doing, else what Enter does there.
pub fn marked_state(download: Option<&EntryDownload>, fit: &dyn Fit, width: usize) -> String {
    match download {
        None => "  Enter: show them".to_owned(),
        Some(EntryDownload::Live {
            files,
            received,
            total,
            growing,
            to: _,
            // It has no room.
            waits_for: _,
        }) => live_words(*files, *received, *total, *growing, fit, width),
        Some(EntryDownload::Ended {
            files, total, end, ..
        }) => {
            let saved = match end.outcome {
                DownloadOutcome::Saved => plural(*files, "file"),
                DownloadOutcome::SomeFailed
                | DownloadOutcome::StoppedAtFailure
                | DownloadOutcome::NoAnswer
                | DownloadOutcome::Cancelled => files_of(*files, *total, false, ""),
            };
            format!("{}saved {saved}", end_mark(end))
        }
    }
}

/// The first line of the marked files' entry.
pub fn marked_words(total: Matched) -> String {
    match total.objects {
        0 => "Marked: no files".to_owned(),
        n => {
            let size = SizeFormatter::new(total.bytes, DECIMAL);
            format!("Marked: {} · {size}", plural(n, "file"))
        }
    }
}

/// The count and size of the marked files, for the border of the results'
/// place; `None` with none.
pub fn marks_words(total: Matched) -> Option<String> {
    let size = SizeFormatter::new(total.bytes, DECIMAL);
    (total.objects > 0).then(|| format!("{} marked · {size}", total.objects))
}

/// Why nothing was done, in place of the key hints.
pub fn refused_words(refused: Refused) -> &'static str {
    match refused {
        Refused::Mark(MarkRefusal::Prefix) => {
            "only files can be marked · Tab: list what is under this prefix"
        }
        Refused::TooLong => TOO_LONG,
    }
}

/// That an edit was refused: `line_edit::MAX_BYTES` is what a box takes.
const TOO_LONG: &str = "Too long: a text box takes at most 4,096 bytes. Nothing was put in.";
const _: () = assert!(MAX_BYTES == 4096);

fn plural(count: usize, noun: &str) -> String {
    let s = if count == 1 { "" } else { "s" };
    format!("{count} {noun}{s}")
}

/// A live download's progress in an entry's second line. The sizes go when
/// they don't fit.
fn live_words(
    files: usize,
    received: u64,
    total: Matched,
    growing: bool,
    fit: &dyn Fit,
    width: usize,
) -> String {
    let short = format!("↓ {}", files_of(files, total, growing, ""));
    let whole = format!("{short} · {}", bytes_of(received, total, growing));
    if fit.width(&whole) <= width {
        whole
    } else {
        short
    }
}

/// The mark of an entry whose newest download ended: whether everything
/// asked for is there, something isn't, or the person stopped it.
fn end_mark(end: &DownloadEnd) -> &'static str {
    let DownloadEnd { outcome, set, lost } = end;
    match (outcome, set) {
        (DownloadOutcome::Saved, SetOf::Whole | SetOf::Row | SetOf::Marked) => "✓ ",
        (DownloadOutcome::Cancelled, _) if lost.is_empty() => "✗ ",
        (DownloadOutcome::Saved, SetOf::SoFar | SetOf::Incomplete | SetOf::ListingStopped)
        | (
            DownloadOutcome::SomeFailed
            | DownloadOutcome::StoppedAtFailure
            | DownloadOutcome::NoAnswer
            | DownloadOutcome::Cancelled,
            _,
        ) => "! ",
    }
}

/// "12 of 42 files", of the objects in `total`; `kind` goes before "files".
fn files_of(files: usize, total: Matched, growing: bool, kind: &str) -> String {
    let plus = if growing { "+" } else { "" };
    let s = if total.objects == 1 && !growing {
        ""
    } else {
        "s"
    };
    format!("{files} of {}{plus} {kind}file{s}", total.objects)
}

/// "44.10 of 142.80 MB", both in the unit of the total.
fn bytes_of(received: u64, total: Matched, growing: bool) -> String {
    let plus = if growing { "+" } else { "" };
    let (unit, all) = in_unit_of(total.bytes, total.bytes);
    let (_, done) = in_unit_of(received, total.bytes);
    format!("{done} of {all}{plus} {unit}")
}

/// `bytes` in the unit that `of` is shown in, apart from it.
fn in_unit_of(bytes: u64, of: u64) -> (String, String) {
    let at = match of {
        0..1_000 => FixedAt::Base,
        1_000..1_000_000 => FixedAt::Kilo,
        1_000_000..1_000_000_000 => FixedAt::Mega,
        1_000_000_000..1_000_000_000_000 => FixedAt::Giga,
        1_000_000_000_000..1_000_000_000_000_000 => FixedAt::Tera,
        _ => FixedAt::Peta,
    };
    let sized = SizeFormatter::new(bytes, DECIMAL.fixed_at(Some(at))).to_string();
    match sized.split_once(' ') {
        Some((number, unit)) => (unit.to_owned(), number.to_owned()),
        None => (String::new(), sized),
    }
}

/// One part of a download's words, in the order they are drawn. What can be
/// left out, or cut, when they don't fit is told apart.
enum Piece {
    /// Never cut.
    Fixed(String),
    /// That more can join, beside a reason to wait.
    Growing(String),
    /// What is waited for, which is never cut, and what comes next.
    Waits(String, Option<String>),
    Prefixes(String),
    Sizes(String),
    /// A heading that is never cut, and text whose end is.
    Message(String, Vec<String>),
    To(String),
}

fn to_part(to: &std::path::Path, fit: &dyn Fit) -> Piece {
    let to = fit.symbols(&to.to_string_lossy()).concat();
    Piece::To(format!("to {to}"))
}

fn prefixes_left_out(total: Matched) -> Option<String> {
    match total.prefixes {
        0 => None,
        1 => Some("1 prefix left out".to_owned()),
        n => Some(format!("{n} prefixes left out")),
    }
}

/// What the sheet's plan takes: the count and size, what they cover, how
/// many were marked `elsewhere` than in the sheet's search, and the prefixes
/// left out.
pub fn plan_words(total: Matched, set: PlannedSet, elsewhere: usize) -> String {
    let s = if total.objects == 1 { "" } else { "s" };
    let size = SizeFormatter::new(total.bytes, DECIMAL);
    let mut words = format!("{} object{s} · {size}", total.objects);
    let (covers, _) = set_words(set);
    let covers = covers.map(str::to_owned);
    let elsewhere =
        (elsewhere > 0).then(|| format!("{elsewhere} of them marked in other searches"));
    for part in [covers, elsewhere, prefixes_left_out(total)]
        .into_iter()
        .flatten()
    {
        words.push_str(" · ");
        words.push_str(&part);
    }
    words
}

/// Which part of the matches an ended download covered, when it wasn't what
/// the words before it say.
fn set_part(set: SetOf) -> Option<&'static str> {
    match set {
        SetOf::Whole | SetOf::Row | SetOf::Marked => None,
        SetOf::SoFar => Some("matches so far"),
        SetOf::Incomplete => Some("listing incomplete"),
        SetOf::ListingStopped => Some("listing stopped early"),
    }
}

/// A download's words, at most `width` wide if they can be.
fn download_words(download: &EntryDownload, fit: &dyn Fit, width: usize) -> String {
    let mut parts = Vec::new();
    match download {
        EntryDownload::Live {
            files,
            received,
            total,
            growing,
            to,
            waits_for,
        } => {
            let files = files_of(*files, *total, *growing, "");
            parts.push(Piece::Fixed(format!("downloading {files}")));
            if *growing {
                let words = "still listing".to_owned();
                parts.push(match waits_for {
                    Some(_) => Piece::Growing(words),
                    None => Piece::Fixed(words),
                });
            }
            parts.extend(prefixes_left_out(*total).map(Piece::Prefixes));
            if let Some(reason) = waits_for {
                let (head, tail) = reason.words();
                parts.push(Piece::Waits(head, tail));
            }
            parts.push(Piece::Sizes(bytes_of(*received, *total, *growing)));
            parts.extend(to.as_deref().map(|to| to_part(to, fit)));
        }
        EntryDownload::Ended {
            files,
            bytes,
            failed,
            first_error,
            total,
            end: DownloadEnd { outcome, set, lost },
            to,
        } => {
            let kind = match set {
                SetOf::Marked => "marked ",
                SetOf::Whole
                | SetOf::SoFar
                | SetOf::Incomplete
                | SetOf::ListingStopped
                | SetOf::Row => "",
            };
            let count = match (outcome, set) {
                (DownloadOutcome::Saved, SetOf::Whole) if *files != 1 => {
                    format!("saved all {files} files")
                }
                (DownloadOutcome::Saved, _) => {
                    format!("saved {}", plural(*files, &format!("{kind}file")))
                }
                (
                    DownloadOutcome::SomeFailed
                    | DownloadOutcome::StoppedAtFailure
                    | DownloadOutcome::NoAnswer
                    | DownloadOutcome::Cancelled,
                    _,
                ) => format!("saved {}", files_of(*files, *total, false, kind)),
            };
            parts.push(Piece::Fixed(count));
            parts.extend(set_part(*set).map(|set| Piece::Fixed(set.to_owned())));
            parts.extend(prefixes_left_out(*total).map(Piece::Prefixes));
            let error = || fit.symbols(first_error.as_deref().unwrap_or_default());
            match outcome {
                DownloadOutcome::Saved => {
                    parts.push(Piece::Sizes(
                        SizeFormatter::new(*bytes, DECIMAL).to_string(),
                    ));
                }
                DownloadOutcome::SomeFailed if *failed > 0 => {
                    parts.push(Piece::Message(format!("{failed} failed"), error()));
                }
                // What it lost says why.
                DownloadOutcome::SomeFailed => {}
                DownloadOutcome::StoppedAtFailure => {
                    parts.push(Piece::Message("--fail-fast".to_owned(), error()));
                }
                DownloadOutcome::NoAnswer => {
                    parts.push(Piece::Message(NO_ANSWER.to_owned(), error()));
                }
                DownloadOutcome::Cancelled => parts.push(Piece::Fixed("cancelled".to_owned())),
            }
            if let Some(first) = lost.first() {
                let heading = format!("{} lost", lost.len());
                parts.push(Piece::Message(heading, fit.symbols(&first.to_string())));
            }
            parts.extend(to.as_deref().map(|to| to_part(to, fit)));
        }
    }
    fitted(parts, fit, width)
}

/// The parts joined, at most `width` wide if they can be. The
/// destination goes first, then the sizes, what comes after a wait, that more can
/// join, then the ends of the messages, then the prefixes left out.
fn fitted(mut parts: Vec<Piece>, fit: &dyn Fit, width: usize) -> String {
    let too_wide = |parts: &[Piece]| fit.width(&joined(parts, None)) > width;
    if too_wide(&parts) {
        parts.retain(|part| !matches!(part, Piece::To(_)));
    }
    if too_wide(&parts) {
        parts.retain(|part| !matches!(part, Piece::Sizes(_)));
    }
    if too_wide(&parts) {
        for part in &mut parts {
            if let Piece::Waits(_, next) = part {
                *next = None;
            }
        }
    }
    if too_wide(&parts) {
        parts.retain(|part| !matches!(part, Piece::Growing(_)));
    }
    if !too_wide(&parts) {
        return joined(&parts, None);
    }
    if fit.width(&joined(&parts, Some(0))) > width {
        parts.retain(|part| !matches!(part, Piece::Prefixes(_)));
    }
    // The most of each message that fits, all cut at the same length.
    (0..width)
        .rev()
        .map(|kept| joined(&parts, Some(kept)))
        .find(|words| fit.width(words) <= width)
        .unwrap_or_else(|| joined(&parts, Some(0)))
}

/// The parts joined, each message cut to `kept` of its symbols; 0 leaves its
/// heading alone.
fn joined(parts: &[Piece], kept: Option<usize>) -> String {
    let words: Vec<String> = parts
        .iter()
        .map(|part| match part {
            Piece::Fixed(words)
            | Piece::Growing(words)
            | Piece::Prefixes(words)
            | Piece::Sizes(words)
            | Piece::To(words) => words.clone(),
            Piece::Waits(head, next) => in_whole(head, next.as_deref()),
            Piece::Message(heading, _) if kept == Some(0) => heading.clone(),
            Piece::Message(heading, text) => match kept {
                Some(kept) if kept < text.len() => {
                    format!("{heading}: {}{HIDDEN}", text[..kept].concat())
                }
                Some(_) | None => format!("{heading}: {}", text.concat()),
            },
        })
        .collect();
    words.join(" · ")
}

/// The status line's words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusWords {
    pub left: Said,
    /// At the line's other end, drawn one right after the other.
    pub right: Vec<Said>,
}

impl StatusWords {
    /// Words that take the whole line.
    fn alone(words: String, tone: Tone) -> Self {
        StatusWords {
            left: Said { words, tone },
            right: Vec::new(),
        }
    }
}

/// The first line of what the parser says.
pub(super) fn parse_error_words(message: &str) -> String {
    let first = message.lines().next().unwrap_or_default();
    format!("parse error: {first}")
}

/// Between the parts of a line.
pub const SEPARATOR: &str = " · ";

/// What a question asks, and its two answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionWords {
    pub asks: String,
    pub yes: AnswerWords,
    pub no: AnswerWords,
}

/// An answer to a question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnswerWords {
    /// Its keys and what they do. `None` if no key gives it.
    pub by_key: Option<String>,
    /// A button's label.
    pub button: &'static str,
}

impl QuestionWords {
    /// The question's line, part by part, with the answer that a part is about.
    pub fn parts(self) -> Vec<(String, Option<Says>)> {
        let QuestionWords { asks, yes, no } = self;
        let answer = |words: AnswerWords, says| Some((words.by_key?, Some(says)));
        let answers = [answer(yes, Says::Yes), answer(no, Says::No)];
        std::iter::once((asks, None))
            .chain(answers.into_iter().flatten())
            .collect()
    }
}

/// The words of the question that is up.
pub fn question(app: &App) -> Option<QuestionWords> {
    Asks::of(&app.view).map(question_words)
}

fn question_words(asks: Asks) -> QuestionWords {
    let answer = |by_key: Option<String>, button| AnswerWords { by_key, button };
    let stay = || Some("Esc or n: stay".to_owned());
    match asks {
        Asks::Quit { downloads, by } => {
            let them = if downloads == 1 { "it" } else { "them" };
            let again = match by {
                QuitBy::Key => "q again",
                QuitBy::Window => "close the window again, or y",
            };
            QuestionWords {
                asks: format!("{} running", plural(downloads, "download")),
                yes: answer(
                    Some(format!("{again}: stop {them} and quit")),
                    "Stop and quit",
                ),
                no: answer(stay(), "Keep going"),
            }
        }
        Asks::Clear { marks } => QuestionWords {
            asks: format!("clear {}?", plural(marks, "mark")),
            yes: answer(Some("Esc again: clear".to_owned()), "Clear marks"),
            no: answer(None, "Keep marks"),
        },
        Asks::Leave(AtStake { downloads, marks }) => {
            let stops = (downloads > 0).then(|| format!("stops {}", plural(downloads, "download")));
            let clears = (marks > 0).then(|| format!("clears {}", plural(marks, "mark")));
            let lost: Vec<String> = stops.into_iter().chain(clears).collect();
            QuestionWords {
                asks: format!("go back? {}", lost.join(", ")),
                yes: answer(Some("y: go back".to_owned()), "Go back"),
                no: answer(stay(), "Stay"),
            }
        }
    }
}

/// The status line's words, in a line `width` wide. The one wording map. A
/// download and a question take the whole line: the right side is about
/// something else.
pub fn words(line: &StatusLine, fit: &dyn Fit, width: usize) -> StatusWords {
    let StatusLine {
        state,
        news,
        cache_bytes,
        age,
    } = line;
    let mut tone = Tone::Plain;
    let left: Left<'_> = match state {
        QueryState::Asked(asks) => {
            let parts = question_words(*asks).parts();
            let words: Vec<String> = parts.into_iter().map(|(words, _)| words).collect();
            return StatusWords::alone(words.join(SEPARATOR), Tone::Question);
        }
        QueryState::Download(download) => {
            let words = download_words(download, fit, width);
            return StatusWords::alone(words, entry_tone(Some(download)));
        }
        QueryState::Prompt => Left::Cut("type a glob".to_owned()),
        QueryState::Typing => Left::Cut("…".to_owned()),
        QueryState::Listing {
            matched,
            failures,
            limit,
            waits_for,
        } => {
            let mut s = String::new();
            if *failures > 0 {
                s.push_str(&format!(" · {}", errors(*failures)));
            }
            if *limit {
                s.push_str(" · prefix limit");
            }
            let sized = count_and_size(*matched);
            match waits_for {
                None => Left::Cut(format!("listing · {sized}{s}")),
                Some(reason) => {
                    let (head, tail) = reason.words();
                    let whole = in_whole(&head, tail.as_deref());
                    let count = count(matched.total());
                    Left::Ways(vec![
                        format!("listing · {whole} · {sized}{s}"),
                        format!("listing · {whole} · {count}{s}"),
                        format!("listing · {head} · {count}{s}"),
                        format!("listing · {head} · {count}"),
                        format!("listing · {head}"),
                    ])
                }
            }
        }
        QueryState::Complete { matched } => Left::Cut(count_and_size(*matched)),
        QueryState::Incomplete { matched, why } => {
            let cut = |why: String| {
                let incomplete = state_word(RowsState::Incomplete);
                Left::Cut(format!(
                    "{} · {incomplete} · {why}",
                    count_and_size(*matched)
                ))
            };
            match why {
                Why::NoAnswer { part, more, errors } => Left::Missing(Missing {
                    matched: *matched,
                    part,
                    more: *more,
                    errors: *errors,
                }),
                Why::Limit => cut("prefix limit".to_owned()),
                Why::Failed { count, first } => cut(format!("{}: {first}", errors(*count))),
                Why::Lost(lost) => cut(format!("a listing task failed: {lost}")),
            }
        }
        QueryState::Cancelled { matched } => Left::Cut(format!(
            "{} · {}",
            count_and_size(*matched),
            state_word(RowsState::Cancelled)
        )),
        QueryState::ParseError { message } => {
            tone = Tone::Alert;
            Left::Cut(parse_error_words(message))
        }
    };
    let cache = SizeFormatter::new(*cache_bytes as u64, DECIMAL);
    let age = age_words(*age, "listed ");
    let news = news.as_ref().map(news_words);
    let after_news = |words: String| {
        let words = match &news {
            Some(_) => format!(" · {words}"),
            None => words,
        };
        (news.iter().cloned().chain([Said::plain(words)])).collect::<Vec<_>>()
    };
    // What the left says comes first: the cache and the age go for it.
    let gap = if news.is_some() { NEWS_GAP } else { GAP };
    let room = |right: &[Said]| {
        let right: usize = right.iter().map(|said| fit.width(&said.words)).sum();
        let taken = if right == 0 {
            0
        } else {
            fit.width(gap) + right
        };
        width.saturating_sub(taken)
    };
    let only_news: Vec<Said> = news.iter().cloned().collect();
    let Some(left) = left.within(fit, room(&only_news)) else {
        let left = first_line(&left.at_most(fit, width), fit, width);
        return StatusWords::alone(left, tone);
    };
    let more = [
        after_news(format!("cache {cache} · {age}")),
        after_news(age),
    ];
    let right = (more.into_iter())
        .find(|right| fit.width(&left) <= room(right))
        .unwrap_or(only_news);
    let left = first_line(&left, fit, room(&right));
    StatusWords {
        left: Said { words: left, tone },
        right,
    }
}

/// A reason to wait, and what comes after it.
fn in_whole(head: &str, tail: Option<&str>) -> String {
    match tail {
        Some(tail) => format!("{head}, {tail}"),
        None => head.to_owned(),
    }
}

/// The left side, and what gives way when it doesn't fit.
enum Left<'a> {
    /// Its end.
    Cut(String),
    /// The first of these that fits.
    Ways(Vec<String>),
    Missing(Missing<'a>),
}

impl Left<'_> {
    /// The most of it for `room`; `None` if the news has to go for it.
    fn within(&self, fit: &dyn Fit, room: usize) -> Option<String> {
        match self {
            Left::Cut(words) => Some(words.clone()),
            Left::Ways(ways) => (ways.iter())
                .find(|words| fit.width(words) <= room)
                .cloned(),
            Left::Missing(missing) => missing.within(fit, room),
        }
    }

    /// The least of it, for a line that has nothing else.
    fn at_most(&self, fit: &dyn Fit, width: usize) -> String {
        self.within(fit, width).unwrap_or_else(|| match self {
            Left::Cut(words) => words.clone(),
            Left::Ways(ways) => ways.last().cloned().unwrap_or_default(),
            Left::Missing(missing) => missing.least(fit, width),
        })
    }
}

/// The end of a search that got no answer for a part of the bucket.
struct Missing<'a> {
    matched: Matched,
    part: &'a Part,
    more: usize,
    errors: usize,
}

/// How many characters a missing part's name keeps while news stands beside it.
const LEAST_OF_A_NAME: usize = 20;

impl Missing<'_> {
    /// First the size goes, then the other errors, then the name's middle.
    fn within(&self, fit: &dyn Fit, room: usize) -> Option<String> {
        let name = self.name(fit);
        let (sized, count) = (count_and_size(self.matched), count(self.matched.total()));
        let errors = (self.errors > 0).then_some(self.errors);
        let whole = [
            self.with(&sized, &name, errors),
            self.with(&count, &name, errors),
            self.with(&count, &name, None),
        ];
        if let Some(words) = whole.into_iter().find(|words| fit.width(words) <= room) {
            return Some(words);
        }
        let least = characters(fit, LEAST_OF_A_NAME).min(fit.width(&name));
        let left = self.room_for_name(fit, room);
        (left >= least).then(|| self.least(fit, room))
    }

    /// Without the size and the errors, and the name cut to what is left.
    fn least(&self, fit: &dyn Fit, room: usize) -> String {
        let name = middle_cut(&self.name(fit), fit, self.room_for_name(fit, room));
        self.with(&count(self.matched.total()), &name, None)
    }

    fn room_for_name(&self, fit: &dyn Fit, room: usize) -> usize {
        let rest = self.with(&count(self.matched.total()), "", None);
        room.saturating_sub(fit.width(&rest))
    }

    /// As the app draws it: a key can hold anything.
    fn name(&self, fit: &dyn Fit) -> String {
        match self.part {
            Part::Bucket => "the bucket".to_owned(),
            Part::Named(name) => fit.symbols(name).concat(),
            Part::Unknown => String::new(),
        }
    }

    fn with(&self, count: &str, name: &str, errors: Option<usize>) -> String {
        let incomplete = state_word(RowsState::Incomplete);
        let mut words = match self.part {
            Part::Unknown => format!("{count} · {incomplete} · {NO_ANSWER}"),
            Part::Bucket | Part::Named(_) => {
                format!("{count} · {incomplete} · no answer for {name}")
            }
        };
        if self.more > 0 {
            words.push_str(&format!(" and {} more", self.more));
        }
        if let Some(count) = errors {
            words.push_str(&format!(" · {}", self::errors(count)));
        }
        words
    }
}

/// The least that is left clear between the status line's ends.
const GAP: &str = " ";
/// The same before news, which would read as the end of what the left says.
const NEWS_GAP: &str = "   ";

/// `words` in one line `width` wide, marked at its end when that is left out.
fn first_line(words: &str, fit: &dyn Fit, width: usize) -> String {
    if fit.width(words) <= width {
        return words.to_owned();
    }
    let mut line = String::new();
    for symbol in fit.symbols(words) {
        let longer = format!("{line}{symbol}");
        if fit.width(&format!("{longer}{HIDDEN}")) > width {
            break;
        }
        line = longer;
    }
    line + HIDDEN
}

/// `name` in `width`, what doesn't fit cut out of its middle: names that begin
/// alike differ at their ends.
fn middle_cut(name: &str, fit: &dyn Fit, width: usize) -> String {
    if fit.width(name) <= width {
        return name.to_owned();
    }
    let symbols = fit.symbols(name);
    let (mut from, mut to) = (0, symbols.len());
    let joined = |from: usize, to: usize| {
        let (start, end) = (symbols[..from].concat(), symbols[to..].concat());
        format!("{start}{HIDDEN}{end}")
    };
    let mut cut = joined(from, to);
    // The end has the odd one.
    while from < to {
        let at_end = symbols.len() - to <= from;
        let (next_from, next_to) = if at_end {
            (from, to - 1)
        } else {
            (from + 1, to)
        };
        let longer = joined(next_from, next_to);
        if fit.width(&longer) > width {
            break;
        }
        (from, to, cut) = (next_from, next_to, longer);
    }
    cut
}

fn news_words(news: &News) -> Said {
    match news {
        News::Live {
            files,
            total,
            growing,
        } => Said::plain(format!(
            "downloading {}",
            files_of(*files, *total, *growing, "")
        )),
        News::Saved { files } => Said::plain(format!("saved {}", plural(*files, "file"))),
        News::NotSaved { missing, total } => Said::alert(format!(
            "{} not saved",
            files_of(*missing, *total, false, "")
        )),
    }
}

/// The limit control's words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitWords {
    /// For above its text.
    pub label: String,
    /// For below it: how much the stopped search needs, or why the text is
    /// refused, before Enter is tried.
    pub note: Said,
}

pub fn limit_words(limit: &LimitBox) -> LimitWords {
    let hit = limit.hit();
    LimitWords {
        label: format!("Raise {} to", hit.limit()),
        note: match limit.raised() {
            // A lower bound: scans aborted at the stop might have added more.
            Ok(_) => Said::plain(format!("{}+ found", hit.found())),
            Err(NotALimit::Empty) => Said::alert("type a number".to_owned()),
            Err(NotALimit::TooLarge) => Said::alert("too large".to_owned()),
            Err(NotALimit::NotAbove(limit)) => Said::alert(format!("not over {limit}")),
        },
    }
}

/// The results pane's title, and whether it, and its rows, are dim: the
/// rows belong to an earlier query than the current one.
pub fn results_title(app: &App) -> (String, bool) {
    let view = &app.view;
    match view.results_show() {
        ResultsShow::MarkedList => return (" Marked files ".to_owned(), false),
        ResultsShow::Search => {}
    }
    match view.rows() {
        None => (" Results ".to_owned(), false),
        Some(rows) if Some(rows.owner()) == view.phase().id() => {
            let mut title = format!(" Results: {} · {}", rows.pattern(), rows.items().len());
            match rows.state() {
                RowsState::Complete => {}
                state @ (RowsState::Live | RowsState::Incomplete | RowsState::Cancelled) => {
                    title.push_str(&format!(" · {}", state_word(state)));
                }
            }
            title.push(' ');
            (title, false)
        }
        // There is nothing of theirs to name.
        Some(rows) if rows.items().is_empty() => (" Results ".to_owned(), false),
        Some(rows) => (format!(" previous results: {} ", rows.pattern()), true),
    }
}

/// What the results say when they have no rows, in lines that the app wraps:
/// the one decider for why there are none.
pub fn instead_of_rows(app: &App) -> Option<Vec<Said>> {
    let view = &app.view;
    if view.results_len() > 0 {
        return None;
    }
    let plain = |words: &str| Said::plain(words.to_owned());
    Some(match (view.results_show(), view.phase().view()) {
        (ResultsShow::MarkedList, _) => vec![plain("no marked files")],
        (ResultsShow::Search, PhaseView::Idle) => vec![
            Said::plain(format!("Type a glob to list s3://{}/", app.bucket)),
            plain("For example: logs/**/*.gz"),
        ],
        (ResultsShow::Search, PhaseView::Listing(_)) => vec![plain("Listing: no matches yet")],
        (
            ResultsShow::Search,
            PhaseView::Ended {
                matched: _,
                outcome,
            },
        ) => match outcome {
            Outcome::Complete => vec![plain("No matches")],
            Outcome::Cancelled => vec![plain("No matches before the listing stopped")],
            Outcome::Incomplete { .. } if view.limit_hit() => {
                let mut lines = vec![plain("No matches before the prefix limit")];
                // It goes while the pattern box holds another glob.
                if app.limit_box().is_some() {
                    lines.push(plain("Raise it in the box beside Download"));
                }
                lines
            }
            Outcome::Incomplete { .. } => vec![plain("No matches, but part was not listed")],
            Outcome::ParseError { message } => vec![Said::alert(parse_error_words(message))],
        },
    })
}

/// The most lines that the directory under To takes, for [`last_lines`].
pub const DIRECTORY_LINES: usize = 2;

/// The end of `text` in at most `most` lines `width` wide, each as full as it
/// can be, after a mark when the start is left out: for a path, whose end says
/// the most.
pub fn last_lines(text: &str, fit: &dyn Fit, width: usize, most: usize) -> Vec<String> {
    let measured = |symbol: String| (fit.width(&symbol), symbol);
    let symbols: Vec<(usize, String)> = fit.symbols(text).into_iter().map(measured).collect();
    let hidden = measured(HIDDEN.to_owned());
    let lines_from = |from: usize| -> Option<Vec<String>> {
        let mut lines: Vec<String> = Vec::new();
        let mut used = 0;
        let mark = (from > 0).then_some(&hidden);
        for (wide, symbol) in mark.into_iter().chain(&symbols[from..]) {
            used += wide;
            if used > width || lines.is_empty() {
                if lines.len() == most {
                    return None;
                }
                lines.push(String::new());
                used = *wide;
            }
            if let Some(line) = lines.last_mut() {
                line.push_str(symbol);
            }
        }
        Some(lines)
    };
    (0..=symbols.len()).find_map(lines_from).unwrap_or_default()
}

/// The hints for where the keys go. None while a question is up: it names its
/// own keys, and Esc and typing don't do then what these say.
pub fn current_hints(app: &App) -> &'static [input::Hint] {
    if app.view.asked().is_some() {
        return &[];
    }
    match &app.over {
        Over::Look(look) => look::hints(look),
        Over::Help(_) => help::HINTS,
        Over::Sheet(sheet) => sheet::hints(
            sheet.field(),
            sheet::plan(sheet, &app.view).is_ok(),
            sheet.choices(&app.view),
        ),
        Over::Nothing => input::hints(
            app.focus(),
            LimitShown::of(app.limit_box()),
            app.view.panes(),
            LiveDownload::of(app.view.selected_download().as_ref()),
            if app.view.marks().is_empty() {
                HasMarks::No
            } else {
                HasMarks::Yes
            },
        ),
    }
}

/// The hint for `p` while it previews the selected row. Apart from
/// [`current_hints`], which have no room for it at 80 columns: the terminal has the
/// key on the results' border. Of a row off screen the key only shows the row.
pub fn look_hint(app: &App) -> Option<&'static str> {
    let previews = app.offers_look()
        && app.view.asked().is_none()
        && !app.view.panes().off_screen(input::Pane::Results);
    previews.then_some("p: preview")
}

/// The hint for something that the open preview offers. In full it has the size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfferHint {
    /// A click on it.
    pub target: Target,
    /// Without the size.
    pub short: &'static str,
    size: Option<u64>,
}

impl fmt::Display for OfferHint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.short)?;
        match self.size {
            Some(size) => write!(f, " ({})", SizeFormatter::new(size, DECIMAL)),
            None => Ok(()),
        }
    }
}

/// The hints for what the open preview offers. Apart from [`current_hints`]: an app has
/// them only for what it doesn't name where it offers it.
pub fn offer_hints(app: &App) -> Vec<OfferHint> {
    use look::ReadOn::{ListAll, ListMore, ViewAnyway};
    let (Some(look), None) = (app.look(), app.view.asked()) else {
        return Vec::new();
    };
    let look::Offers { read_on, download } = look::offers(look);
    let read_on = read_on.map(|what| {
        let (short, size) = match what {
            ListAll(size) => ("Ctrl-R: list all", size),
            ListMore(size) => ("Ctrl-R: list more", size),
            ViewAnyway(size) => ("Ctrl-R: view anyway", size),
        };
        OfferHint {
            target: Target::ReadOn,
            short,
            size: Some(size),
        }
    });
    let download = download.map(|by| OfferHint {
        target: Target::DownloadLooked,
        short: match by {
            look::DownloadBy::KeyOrClick => "d: download",
            look::DownloadBy::Click => "download",
        },
        size: None,
    });
    read_on.into_iter().chain(download).collect()
}

/// How a query of an earlier app ended, and when.
fn past_words(ended: Ended, ran_at: RanAt, now: ListedAt) -> String {
    let ran = ago(ran_at.ago(now));
    match ended {
        Ended::Complete => format!("ran {ran}"),
        Ended::Incomplete(Partial::Cancelled | Partial::Failed) => {
            format!("{} · ran {ran}", state_word(RowsState::Incomplete))
        }
    }
}

fn state_word(state: RowsState) -> &'static str {
    match state {
        RowsState::Live => "listing",
        RowsState::Complete => "complete",
        RowsState::Incomplete => "incomplete",
        RowsState::Cancelled => "cancelled",
    }
}

fn count(matches: usize) -> String {
    match matches {
        1 => "1 match".to_owned(),
        n => format!("{n} matches"),
    }
}

/// The match count, then the objects' total size. Common prefixes have no
/// size: when some matched, the words say how many objects the size is
/// of, and with no object there is no size to show.
fn count_and_size(matched: Matched) -> String {
    let count = count(matched.total());
    let size = SizeFormatter::new(matched.bytes, DECIMAL);
    match matched {
        Matched { objects: 0, .. } => count,
        Matched { prefixes: 0, .. } => format!("{count} · {size}"),
        Matched { objects: 1, .. } => format!("{count} · {size} in 1 object"),
        Matched { objects, .. } => format!("{count} · {size} in {objects} objects"),
    }
}

fn errors(count: usize) -> String {
    match count {
        1 => "1 listing error".to_owned(),
        n => format!("{n} listing errors"),
    }
}

/// The one wording of an `Age`; `before_time` goes before a time ago.
fn age_words(age: Age, before_time: &str) -> String {
    match age {
        Age::NotListed => "not listed yet".to_owned(),
        Age::Listing => "listing".to_owned(),
        Age::Listed(age) => format!("{before_time}{}", ago(age)),
    }
}

fn ago(age: Duration) -> String {
    let secs = age.as_secs();
    match secs {
        0..10 => "just now".to_owned(),
        10..60 => format!("{secs}s ago"),
        60..3600 => format!("{}m ago", secs / 60),
        3600..86_400 => format!("{}h ago", secs / 3600),
        _ => format!("{}d ago", secs / 86_400),
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::Chars;
    use super::*;
    use crate::session::history::RanAt;
    use crate::waits::{Trying, Why as Told};

    /// Every width a line is held to is in the app's measure, which needn't
    /// be a character's.
    #[test]
    fn a_line_fits_by_the_apps_measure() {
        let live = EntryDownload::Live {
            files: 1,
            received: 1,
            total: matched(3, 2),
            growing: true,
            to: Some("a/directory".into()),
            waits_for: Some(Reason::NoAnswer {
                lasted: Duration::from_secs(75),
                trying: Some(Trying { count: None }),
            }),
        };
        let ended = EntryDownload::Ended {
            files: 1,
            bytes: 1,
            failed: 2,
            first_error: Some("the disk is full".to_owned()),
            total: matched(3, 2),
            end: DownloadEnd {
                outcome: DownloadOutcome::SomeFailed,
                set: SetOf::Whole,
                lost: Vec::new(),
            },
            to: Some("a/directory".into()),
        };
        let mut lengths = std::collections::BTreeSet::new();
        for download in [&live, &ended] {
            for width in 0..120 {
                let narrow = download_words(download, &Chars(1), width);
                assert_eq!(download_words(download, &Chars(9), 9 * width), narrow);
                let entry = marked_state(Some(download), &Chars(1), width);
                assert_eq!(marked_state(Some(download), &Chars(9), 9 * width), entry);
                lengths.insert(narrow.len());
            }
        }
        assert!(lengths.len() > 10, "{lengths:?}");
    }

    fn said(state: QueryState, age: Age) -> (String, String) {
        let line = StatusLine {
            state,
            news: None,
            cache_bytes: 1_200_000,
            age,
        };
        ends(words(&line, &Chars(1), 120))
    }

    fn ends(StatusWords { left, right }: StatusWords) -> (String, String) {
        let right = right.into_iter().map(|said| said.words).collect();
        (left.words, right)
    }

    /// The right side gives way to the left: the cache's size first, then the
    /// age. News never does.
    #[test]
    fn the_right_side_gives_up_all_but_the_news() {
        let line = |news| StatusLine {
            state: QueryState::Incomplete {
                matched: matched(2, 0),
                why: Why::Limit,
            },
            news,
            cache_bytes: 1_200_000,
            age: Age::Listing,
        };
        let right = |news, width| ends(words(&line(news), &Chars(1), width)).1;
        for (width, want) in [
            (78, "cache 1.20 MB · listing"),
            (70, "listing"),
            (55, "listing"),
            (54, ""),
        ] {
            assert_eq!(right(None, width), want, "{width}");
        }
        let news = Some(News::NotSaved {
            missing: 2,
            total: matched(42, 0),
        });
        for (width, want) in [
            (100, "2 of 42 files not saved · cache 1.20 MB · listing"),
            (85, "2 of 42 files not saved · listing"),
            (78, "2 of 42 files not saved"),
            (0, "2 of 42 files not saved"),
        ] {
            assert_eq!(right(news, width), want, "{width}");
        }
        // The left's end is marked before it would run into the news.
        let left = ends(words(&line(news), &Chars(1), 40)).0;
        assert_eq!(left, "2 matches · 1…");
    }

    #[test]
    fn the_questions_before_leaving_fit_80_columns() {
        let asked = QueryState::Asked(Asks::Quit {
            downloads: 42,
            by: QuitBy::Key,
        });
        let (asked, _) = said(asked, Age::NotListed);
        assert!(asked.contains("q again: stop them and quit"), "{asked}");
        assert!(asked.ends_with(" · Esc or n: stay"), "{asked}");
        assert!(Chars(1).width(&asked) <= 78, "{asked}");
        let at_stake = AtStake {
            downloads: 42,
            marks: 9999,
        };
        let (asked, _) = said(QueryState::Asked(Asks::Leave(at_stake)), Age::NotListed);
        assert!(asked.ends_with(" · Esc or n: stay"), "{asked}");
        assert!(Chars(1).width(&asked) <= 78, "{asked}");
    }

    #[test]
    fn last_lines_keep_the_end_and_mark_what_is_left_out() {
        let path = "/home/me/a/long/way/down";
        for width in 0..30 {
            let lines = last_lines(path, &Chars(1), width, 2);
            assert_eq!(last_lines(path, &Chars(9), 9 * width, 2), lines);
            let (whole, all) = (lines.concat(), 2 * width >= path.len());
            assert_eq!(whole.starts_with(HIDDEN), !all, "{width}: {lines:?}");
            assert!(path.ends_with(whole.trim_start_matches(HIDDEN)));
            if width > 0 {
                assert!(lines.iter().all(|line| Chars(1).width(line) <= width));
                let shown = Chars(1).width(&whole);
                assert_eq!(shown, path.len().min(2 * width), "{lines:?}");
            }
        }
    }

    /// `objects` objects of 1.5 MB in all, and `prefixes` common prefixes.
    fn matched(objects: usize, prefixes: usize) -> Matched {
        Matched {
            objects,
            prefixes,
            bytes: if objects == 0 { 0 } else { 1_500_000 },
        }
    }

    #[test]
    fn an_unanswered_part_is_named_at_eighty_columns() {
        let first = |uris: &[&str]| Part::first(&Unfinished::sample(uris), "team");
        let line = |part: &(Part, usize), errors, news, width| {
            let (part, more) = (part.0.clone(), part.1);
            let line = StatusLine {
                state: QueryState::Incomplete {
                    matched: Matched {
                        objects: 1204,
                        prefixes: 0,
                        bytes: 142_800_000,
                    },
                    why: Why::NoAnswer { part, more, errors },
                },
                news,
                cache_bytes: 1_200_000,
                age: Age::Listed(Duration::ZERO),
            };
            let said = ends(words(&line, &Chars(1), width));
            assert_eq!(ends(words(&line, &Chars(9), 9 * width)), said, "{width}");
            let gap = if said.1.is_empty() { 0 } else { 1 };
            let whole = Chars(1).width(&said.0) + gap + Chars(1).width(&said.1);
            assert!(whole <= width, "{said:?}");
            said
        };
        let news = Some(News::NotSaved {
            missing: 2,
            total: matched(42, 0),
        });
        let four = first(&[
            "s3://team/logs/b/",
            "s3://team/logs/api/",
            "s3://team/x/",
            "s3://team/y/",
        ]);
        let start = "1204 matches · 142.80 MB · incomplete";
        let few = "1204 matches · incomplete";
        let (left, right) = line(&four, 0, None, 78);
        assert_eq!(
            left,
            format!("{start} · no answer for logs/api/ and 3 more")
        );
        assert_eq!(right, "");
        let (left, _) = line(&four, 2, None, 200);
        assert!(left.ends_with(" and 3 more · 2 listing errors"), "{left}");
        // The size goes, then the errors.
        let (left, _) = line(&four, 2, None, 90);
        let sizeless = format!("{few} · no answer for logs/api/ and 3 more");
        assert_eq!(left, format!("{sizeless} · 2 listing errors"));
        assert_eq!(line(&four, 2, None, 78).0, sizeless);
        // Then the news, unless a long name can be cut for it.
        let not_saved = "2 of 42 files not saved";
        let (left, right) = line(&four, 0, news, 78);
        // What the news leaves is room for the size.
        assert_eq!(
            left,
            format!("{start} · no answer for logs/api/ and 3 more")
        );
        assert_eq!(right, "");
        let one = first(&["s3://team/logs/2026-12-24/api/errors/"]);
        let (left, right) = line(&one, 0, news, 90);
        assert_eq!(
            left,
            format!("{few} · no answer for logs/2026-…api/errors/")
        );
        assert_eq!(right, not_saved);
        assert_eq!(
            line(&one, 0, news, 78),
            (
                format!("{few} · no answer for logs/2026-12-24/api/errors/"),
                String::new()
            )
        );
        // Of a name with no room the middle goes, and never the number after it.
        let long = format!("s3://team/{}/z", "a".repeat(300));
        let long = first(&[&long, "s3://team/zz/"]);
        let (left, _) = line(&long, 0, None, 78);
        assert!(left.ends_with("a/z and 1 more"), "{left}");
        assert_eq!(Chars(1).width(&left), 78);
        // The bucket itself, another's, a name that would draw, and none.
        for (uri, want) in [
            ("s3://team/", "the bucket"),
            ("s3://teams/a", "s3://teams/a"),
        ] {
            let (left, _) = line(&first(&[uri]), 0, None, 78);
            assert_eq!(left, format!("{start} · no answer for {want}"));
        }
        struct Marks;
        impl Fit for Marks {
            fn width(&self, text: &str) -> usize {
                Chars(1).width(text)
            }
            fn symbols(&self, text: &str) -> Vec<String> {
                Chars(1).symbols(&text.replace('\n', "\u{fffd}"))
            }
        }
        let (part, more) = first(&["s3://team/a\nb"]);
        let missing = Missing {
            matched: matched(0, 0),
            part: &part,
            more,
            errors: 0,
        };
        let drawn = missing.within(&Marks, 78).unwrap();
        assert!(drawn.ends_with(" for a\u{fffd}b"), "{drawn:?}");
        let (left, _) = line(&first(&[]), 0, None, 78);
        assert_eq!(left, format!("{start} · {NO_ANSWER}"));
    }

    fn told(why: Told, secs: u64) -> Reason {
        Reason::Told {
            why,
            again_in: Some(Duration::from_secs(secs)),
        }
    }

    fn silent(lasted: u64) -> Reason {
        Reason::NoAnswer {
            lasted: Duration::from_secs(lasted),
            trying: Some(Trying {
                count: Some((3, 3)),
            }),
        }
    }

    /// The longest news there is.
    const LIVE: News = News::Live {
        files: 12345,
        total: Matched {
            objects: 123_456,
            prefixes: 0,
            bytes: 0,
        },
        growing: false,
    };

    #[test]
    fn a_reason_fits_beside_the_news() {
        let line = |reason: &Reason, news, failures, limit| {
            let line = StatusLine {
                state: QueryState::Listing {
                    matched: Matched {
                        objects: 1204,
                        prefixes: 0,
                        bytes: 142_800_000,
                    },
                    failures,
                    limit,
                    waits_for: Some(reason.clone()),
                },
                news,
                cache_bytes: 1_200_000,
                age: Age::Listing,
            };
            let (left, right) = ends(words(&line, &Chars(1), 78));
            assert!(Chars(1).width(&left) + Chars(1).width(&right) < 78 || right.is_empty());
            assert!(Chars(1).width(&left) <= 78, "{left}");
            assert!(!left.contains(HIDDEN), "{left}");
            (left, right)
        };
        let slow = told(Told::SlowDown, 12);
        let said = "listing · S3 asks to slow down, trying again in 12s";
        let (left, right) = line(&slow, None, 0, false);
        assert_eq!(left, format!("{said} · 1204 matches · 142.80 MB"));
        assert_eq!(right, "");
        // The size goes first.
        let (left, _) = line(&told(Told::SlowDown, 300), None, 0, false);
        let said = "listing · S3 asks to slow down, trying again in 300s";
        assert_eq!(left, format!("{said} · 1204 matches"));
        // Then what comes next.
        let news = Some(News::Live {
            files: 12,
            total: matched(42, 0),
            growing: false,
        });
        let (left, right) = line(&slow, news, 0, false);
        assert_eq!(left, "listing · S3 asks to slow down · 1204 matches");
        assert_eq!(right, "downloading 12 of 42 files");
        // Then the counts, and never what is waited for.
        let (left, right) = line(&Reason::InLine, Some(LIVE), 2, true);
        assert_eq!(left, "listing · waiting for a free request slot");
        assert_eq!(right, "downloading 12345 of 123456 files");
        for reason in [
            Reason::SignIn,
            Reason::InLine,
            slow,
            told(Told::Error, 300),
            silent(210),
        ] {
            let (head, _) = reason.words();
            for news in [None, news, Some(LIVE)] {
                for (failures, limit) in [(0, false), (99, true)] {
                    let (left, right) = line(&reason, news, failures, limit);
                    assert!(left.starts_with(&format!("listing · {head}")), "{left}");
                    let has_news = right.starts_with("downloading");
                    assert_eq!(has_news, news.is_some(), "{left}{right}");
                }
            }
        }
    }

    #[test]
    fn a_reason_fits_a_downloads_line() {
        let line = |reason: &Reason, growing, total| {
            let download = EntryDownload::Live {
                files: 12345,
                received: 1,
                total,
                growing,
                to: Some("out".into()),
                waits_for: Some(reason.clone()),
            };
            let said = download_words(&download, &Chars(1), 78);
            assert!(Chars(1).width(&said) <= 78, "{said}");
            said
        };
        let few = matched(3, 0);
        let slow = told(Told::SlowDown, 12);
        let said = line(&slow, false, few);
        assert_eq!(
            said,
            "downloading 12345 of 3 files · S3 asks to slow down, trying again in 12s"
        );
        let said = line(&Reason::InLine, false, few);
        let (count, slot) = (
            "downloading 12345 of 3 files",
            "waiting for a free request slot",
        );
        assert_eq!(said, format!("{count} · {slot}"));
        let many = Matched {
            objects: 123_456,
            ..few
        };
        let said = line(&slow, true, many);
        let count = "downloading 12345 of 123456+ files";
        assert_eq!(
            said,
            format!("{count} · still listing · S3 asks to slow down")
        );
        let said = line(&Reason::InLine, true, many);
        assert_eq!(said, format!("{count} · {slot}"));
        for reason in [Reason::SignIn, told(Told::Error, 300), silent(210)] {
            let (head, _) = reason.words();
            for growing in [true, false] {
                assert!(line(&reason, growing, many).contains(&head));
            }
        }
    }

    #[test]
    fn the_size_says_which_matches_it_covers() {
        let cases = [
            (matched(0, 0), "0 matches"),
            (matched(1, 0), "1 match · 1.50 MB"),
            (matched(3, 0), "3 matches · 1.50 MB"),
            (matched(0, 2), "2 matches"),
            (matched(1, 2), "3 matches · 1.50 MB in 1 object"),
            (matched(3, 2), "5 matches · 1.50 MB in 3 objects"),
            // Empty objects have a size, and it is zero.
            (
                Matched {
                    bytes: 0,
                    ..matched(2, 0)
                },
                "2 matches · 0 B",
            ),
        ];
        for (matched, want) in cases {
            assert_eq!(count_and_size(matched), want);
        }
    }

    #[test]
    fn every_status_has_words() {
        let cases = [
            (QueryState::Prompt, "type a glob"),
            (QueryState::Typing, "…"),
            (
                QueryState::Listing {
                    matched: matched(3, 0),
                    failures: 1,
                    limit: true,
                    waits_for: None,
                },
                "listing · 3 matches · 1.50 MB · 1 listing error · prefix limit",
            ),
            (
                QueryState::Complete {
                    matched: matched(1, 0),
                },
                "1 match · 1.50 MB",
            ),
            (
                QueryState::Incomplete {
                    matched: matched(2, 0),
                    why: Why::Limit,
                },
                "2 matches · 1.50 MB · incomplete · prefix limit",
            ),
            (
                QueryState::Incomplete {
                    matched: matched(2, 0),
                    why: Why::Failed {
                        count: 2,
                        first: "boom".into(),
                    },
                },
                "2 matches · 1.50 MB · incomplete · 2 listing errors: boom",
            ),
            (
                QueryState::Incomplete {
                    matched: matched(0, 0),
                    why: Why::Lost("x".into()),
                },
                "0 matches · incomplete · a listing task failed: x",
            ),
            (
                QueryState::Cancelled {
                    matched: matched(4, 0),
                },
                "4 matches · 1.50 MB · cancelled",
            ),
            (
                QueryState::ParseError {
                    message: "bad\nmore".into(),
                },
                "parse error: bad",
            ),
        ];
        for (state, want) in cases {
            assert_eq!(said(state, Age::NotListed).0, want);
        }
        let ages = [
            (Age::NotListed, "cache 1.20 MB · not listed yet"),
            (Age::Listing, "cache 1.20 MB · listing"),
            (
                Age::Listed(Duration::from_secs(9)),
                "cache 1.20 MB · listed just now",
            ),
            (
                Age::Listed(Duration::from_secs(42)),
                "cache 1.20 MB · listed 42s ago",
            ),
            (
                Age::Listed(Duration::from_secs(180)),
                "cache 1.20 MB · listed 3m ago",
            ),
            (
                Age::Listed(Duration::from_secs(5 * 3600)),
                "cache 1.20 MB · listed 5h ago",
            ),
            (
                Age::Listed(Duration::from_secs(3 * 86_400)),
                "cache 1.20 MB · listed 3d ago",
            ),
        ];
        for (age, want) in ages {
            assert_eq!(said(QueryState::Prompt, age).1, want);
        }

        let at = |secs| {
            ListedAt::from_clock(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
        };
        let past = |ended, ran_at| RunState::Past {
            ended,
            ran_at: RanAt::from_clock(at(ran_at)),
        };
        let entries = [
            (RunState::Listing, 2, None, "  2 matches · listing"),
            (RunState::Complete, 1, Some(at(0)), "  1 match · 42s ago"),
            (RunState::Complete, 0, None, "  0 matches · not listed yet"),
            (
                RunState::Incomplete(Partial::Cancelled),
                3,
                Some(at(40)),
                "  3 matches · incomplete · just now",
            ),
            (
                RunState::Incomplete(Partial::Failed),
                3,
                Some(at(0)),
                "  3 matches · incomplete · 42s ago",
            ),
            (
                past(Ended::Complete, 0),
                3,
                None,
                "  3 matches · ran 42s ago",
            ),
            // A clock that was ahead.
            (
                past(Ended::Complete, 99),
                1,
                None,
                "  1 match · ran just now",
            ),
            (
                past(Ended::Incomplete(Partial::Cancelled), 40),
                3,
                None,
                "  3 matches · incomplete · ran just now",
            ),
            (
                past(Ended::Incomplete(Partial::Failed), 0),
                3,
                None,
                "  3 matches · incomplete · ran 42s ago",
            ),
        ];
        for (state, matches, listed_at, want) in entries {
            let entry = HistoryEntry::for_test("a/*", state, matches, listed_at);
            assert_eq!(
                history_state(&entry, None, at(42), &Chars(1), 38),
                want,
                "{state:?}"
            );
        }
    }
}
