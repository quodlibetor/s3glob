//! What the status line says, the results pane's title and the count of the
//! marks on its border, and the history's entries.
//!
//! [`line`] is the one decider for the status line and [`words`] its one
//! wording map; [`results_title`] shares the state words. [`history_state`]
//! words a query's entry and [`marked_state`] the marked files' one,
//! [`limit_words`] the limit control, [`mark_refusal_words`] a row that can't
//! be marked and [`instead_of_rows`] a results pane with none, and [`age`] is
//! the one rule from a listing's time to an [`Age`]. A line that must fit is
//! measured by the app's [`Fit`].

use std::time::Duration;

use humansize::{DECIMAL, FixedAt, SizeFormatter};

use super::downloads::{DownloadEnd, DownloadOutcome, EntryDownload, SetOf};
use super::driver::{Matched, Outcome, PhaseView, Question, RowsState};
use super::input::{self, HasMarks, LiveDownload, ResultsShow};
use super::limit::{LimitBox, NotALimit};
use super::marks::MarkRefusal;
use super::sheet::{self, PlannedSet, set_words};
use super::state::{App, Focus, LimitShown};
use crate::session::{Ended, HistoryEntry, ListedAt, Partial, RunState};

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

/// What the history says while it has no entry.
pub const NO_QUERIES: &str = "No queries yet";

/// What the status line says.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusLine {
    pub(crate) state: QueryState,
    pub(crate) cache_bytes: usize,
    pub(crate) age: Age,
}

/// The left side: the query's state, or a download's.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum QueryState {
    /// `q` was pressed while this many downloads run.
    QuitAsked {
        downloads: usize,
    },
    /// Esc was pressed in the results with this many files marked.
    ClearAsked {
        marks: usize,
    },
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

/// Why a query is incomplete, the first that applies.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Why {
    /// Discovery stopped at the prefix limit.
    Limit,
    Failed {
        count: usize,
        first: String,
    },
    /// Tasks panicked: what they lost, worded by `Lost`'s `Display`.
    Lost(String),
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
    let download = if app.focus() == Focus::History {
        view.selected_download()
    } else {
        None
    };
    let state = match (view.asked(), download) {
        (Some(Question::Quit), _) => QueryState::QuitAsked {
            downloads: view.live_downloads(),
        },
        (Some(Question::ClearMarks), _) => QueryState::ClearAsked {
            marks: view.marks().total().objects,
        },
        (None, Some(download)) => QueryState::Download(download),
        (None, None) => query_state(app),
    };
    let age = match view.rows() {
        None => Age::NotListed,
        Some(rows) => age(rows.state() == RowsState::Live, rows.listed_at(), now),
    };
    StatusLine {
        state,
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
        },
        PhaseView::Ended { matched, outcome } => match outcome {
            Outcome::Complete => QueryState::Complete { matched },
            Outcome::Cancelled => QueryState::Cancelled { matched },
            Outcome::Incomplete { messages, lost } => {
                let why = if view.limit_hit() {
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
            let ran = ago(ran_at.ago(now));
            match ended {
                Ended::Complete => format!("{mark}{matches} · ran {ran}"),
                Ended::Incomplete(Partial::Cancelled | Partial::Failed) => {
                    format!("{mark}{matches} · {incomplete} · ran {ran}")
                }
            }
        }
    };
    // Task 007 words each variant here, at the end of the line.
    if let Some(annotation) = entry.annotation() {
        match annotation {}
    }
    words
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
        }) => live_words(*files, *received, *total, *growing, fit, width),
        Some(EntryDownload::Ended {
            files, total, end, ..
        }) => {
            let saved = match end.outcome {
                DownloadOutcome::Saved => plural(*files, "file"),
                DownloadOutcome::SomeFailed
                | DownloadOutcome::StoppedAtFailure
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

/// Why a row wasn't marked, and what to do about it, in place of the key
/// hints.
pub fn mark_refusal_words(refusal: MarkRefusal) -> &'static str {
    match refusal {
        MarkRefusal::Prefix => "only files can be marked · Tab: list what is under this prefix",
    }
}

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
enum Part {
    /// Never cut.
    Fixed(String),
    Prefixes(String),
    Sizes(String),
    /// A heading that is never cut, and text whose end is.
    Message(String, Vec<String>),
    To(String),
}

fn to_part(to: &std::path::Path, fit: &dyn Fit) -> Part {
    let to = fit.symbols(&to.to_string_lossy()).concat();
    Part::To(format!("to {to}"))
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
        } => {
            let files = files_of(*files, *total, *growing, "");
            parts.push(Part::Fixed(format!("downloading {files}")));
            if *growing {
                parts.push(Part::Fixed("still listing".to_owned()));
            }
            parts.extend(prefixes_left_out(*total).map(Part::Prefixes));
            parts.push(Part::Sizes(bytes_of(*received, *total, *growing)));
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
                    | DownloadOutcome::Cancelled,
                    _,
                ) => format!("saved {}", files_of(*files, *total, false, kind)),
            };
            parts.push(Part::Fixed(count));
            parts.extend(set_part(*set).map(|set| Part::Fixed(set.to_owned())));
            parts.extend(prefixes_left_out(*total).map(Part::Prefixes));
            let error = || fit.symbols(first_error.as_deref().unwrap_or_default());
            match outcome {
                DownloadOutcome::Saved => {
                    parts.push(Part::Sizes(SizeFormatter::new(*bytes, DECIMAL).to_string()));
                }
                DownloadOutcome::SomeFailed if *failed > 0 => {
                    parts.push(Part::Message(format!("{failed} failed"), error()));
                }
                // What it lost says why.
                DownloadOutcome::SomeFailed => {}
                DownloadOutcome::StoppedAtFailure => {
                    parts.push(Part::Message("--fail-fast".to_owned(), error()));
                }
                DownloadOutcome::Cancelled => parts.push(Part::Fixed("cancelled".to_owned())),
            }
            if let Some(first) = lost.first() {
                let heading = format!("{} lost", lost.len());
                parts.push(Part::Message(heading, fit.symbols(&first.to_string())));
            }
            parts.push(to_part(to, fit));
        }
    }
    fitted(parts, fit, width)
}

/// The parts joined, at most `width` wide if they can be. The
/// destination goes first, then the sizes, then the ends of the messages,
/// then the prefixes left out.
fn fitted(mut parts: Vec<Part>, fit: &dyn Fit, width: usize) -> String {
    let too_wide = |parts: &[Part]| fit.width(&joined(parts, None)) > width;
    if too_wide(&parts) {
        parts.retain(|part| !matches!(part, Part::To(_)));
    }
    if too_wide(&parts) {
        parts.retain(|part| !matches!(part, Part::Sizes(_)));
    }
    if !too_wide(&parts) {
        return joined(&parts, None);
    }
    if fit.width(&joined(&parts, Some(0))) > width {
        parts.retain(|part| !matches!(part, Part::Prefixes(_)));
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
fn joined(parts: &[Part], kept: Option<usize>) -> String {
    let words: Vec<String> = parts
        .iter()
        .map(|part| match part {
            Part::Fixed(words) | Part::Prefixes(words) | Part::Sizes(words) | Part::To(words) => {
                words.clone()
            }
            Part::Message(heading, _) if kept == Some(0) => heading.clone(),
            Part::Message(heading, text) => match kept {
                Some(kept) if kept < text.len() => {
                    format!("{heading}: {}{HIDDEN}", text[..kept].concat())
                }
                Some(_) | None => format!("{heading}: {}", text.concat()),
            },
        })
        .collect();
    words.join(" · ")
}

/// The status line's words: (left, right), in a line `width` wide.
/// The one wording map. A download and a question take the whole line: the
/// right side describes the rows.
pub fn words(line: &StatusLine, fit: &dyn Fit, width: usize) -> (String, String) {
    let StatusLine {
        state,
        cache_bytes,
        age,
    } = line;
    let left = match state {
        QueryState::QuitAsked { downloads } => {
            let (s, them) = match downloads {
                1 => ("", "it"),
                _ => ("s", "them"),
            };
            let words = format!("{downloads} download{s} running · q again: stop {them} and quit");
            return (words, String::new());
        }
        QueryState::ClearAsked { marks } => {
            let words = format!("clear {}? · Esc again: clear", plural(*marks, "mark"));
            return (words, String::new());
        }
        QueryState::Download(download) => {
            return (download_words(download, fit, width), String::new());
        }
        QueryState::Prompt => "type a glob".to_owned(),
        QueryState::Typing => "…".to_owned(),
        QueryState::Listing {
            matched,
            failures,
            limit,
        } => {
            let mut s = format!("listing · {}", count_and_size(*matched));
            if *failures > 0 {
                s.push_str(&format!(" · {}", errors(*failures)));
            }
            if *limit {
                s.push_str(" · prefix limit");
            }
            s
        }
        QueryState::Complete { matched } => count_and_size(*matched),
        QueryState::Incomplete { matched, why } => {
            let why = match why {
                Why::Limit => "prefix limit".to_owned(),
                Why::Failed { count, first } => format!("{}: {first}", errors(*count)),
                Why::Lost(lost) => format!("a listing task failed: {lost}"),
            };
            format!(
                "{} · {} · {why}",
                count_and_size(*matched),
                state_word(RowsState::Incomplete)
            )
        }
        QueryState::Cancelled { matched } => {
            format!(
                "{} · {}",
                count_and_size(*matched),
                state_word(RowsState::Cancelled)
            )
        }
        QueryState::ParseError { message } => {
            format!(
                "parse error: {}",
                message.lines().next().unwrap_or_default()
            )
        }
    };
    let age = age_words(*age, "listed ");
    let right = format!(
        "cache {} · {age}",
        SizeFormatter::new(*cache_bytes as u64, DECIMAL)
    );
    (left, right)
}

/// The limit control's words, for its top border and its bottom one. The
/// bottom one says why the text is refused, before Enter is tried.
pub fn limit_words(limit: &LimitBox) -> (String, String) {
    let hit = limit.hit();
    let below = match limit.raised() {
        // A lower bound: scans aborted at the stop might have added more.
        Ok(_) => format!("{}+ found", hit.found()),
        Err(NotALimit::Empty) => "type a number".to_owned(),
        Err(NotALimit::TooLarge) => "too large".to_owned(),
        Err(NotALimit::NotAbove(limit)) => format!("not over {limit}"),
    };
    (format!("Raise {} to", hit.limit()), below)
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
        Some(rows) => (format!(" previous results: {} ", rows.pattern()), true),
    }
}

/// What the results say in place of rows, when they show none for want of a
/// search or of marks.
pub fn instead_of_rows(app: &App) -> Option<String> {
    match app.view.results_show() {
        ResultsShow::MarkedList if app.view.results_len() == 0 => {
            Some("no marked files".to_owned())
        }
        ResultsShow::Search if app.view.rows().is_none() => {
            Some(format!("Type a glob to list s3://{}/", app.bucket))
        }
        ResultsShow::MarkedList | ResultsShow::Search => None,
    }
}

/// The hints for where the keys go.
pub fn current_hints(app: &App) -> &'static [input::Hint] {
    match &app.sheet {
        Some(sheet) => sheet::hints(
            sheet.field(),
            sheet::plan(sheet, &app.view).is_ok(),
            sheet.choices(&app.view),
        ),
        None => input::hints(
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
            to: "a/directory".into(),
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
        words(
            &StatusLine {
                state,
                cache_bytes: 1_200_000,
                age,
            },
            &Chars(1),
            78,
        )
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
