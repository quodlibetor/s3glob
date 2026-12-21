//! What the status line says, the results pane's title, and the history's
//! entries.
//!
//! [`line`] is the one decider for the status line and [`words`] its one
//! wording map; [`results_title`] shares the state words. [`history_state`]
//! words an entry's state, [`limit_words`] the limit control and
//! [`copy_words`] a copy, and [`age`] is the one rule from a listing's time
//! to an [`Age`].

use std::time::Duration;

use humansize::{DECIMAL, SizeFormatter};

use super::driver::{Matched, Outcome, PhaseView, RowsState};
use super::limit::{LimitBox, NotALimit};
use super::select::Notice;
use super::state::App;
use crate::session::{HistoryEntry, ListedAt, Partial, RunState};

/// What the status line says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StatusLine {
    pub(crate) state: QueryState,
    pub(crate) cache_bytes: usize,
    pub(crate) age: Age,
}

/// The left side: the query's state.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum QueryState {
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
pub(crate) fn line(app: &App, now: ListedAt) -> StatusLine {
    let view = &app.view;
    let phase = view.phase().view();
    let state = match phase {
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

/// A listing's age at `now`: `Listing` while it is `live`, otherwise how
/// long ago `listed_at` was, if it read anything.
pub(crate) fn age(live: bool, listed_at: Option<ListedAt>, now: ListedAt) -> Age {
    match (live, listed_at) {
        (true, _) => Age::Listing,
        (false, None) => Age::NotListed,
        (false, Some(at)) => Age::Listed(at.age_at(now)),
    }
}

/// An entry's second line, under its glob: its match count and state. Words
/// for every `RunState` and `Annotation`; the age in the status line's
/// words, without "listed" before a time (the pane is narrow, and it is
/// implied there).
pub(crate) fn history_state(entry: &HistoryEntry, now: ListedAt) -> String {
    let state = entry.state();
    let age = age_words(age(state == RunState::Listing, entry.listed_at(), now), "");
    let matches = count(entry.matches());
    let words = match state {
        RunState::Listing | RunState::Complete => format!("  {matches} · {age}"),
        RunState::Incomplete(Partial::Cancelled | Partial::Failed) => format!(
            "  {matches} · {} · {age}",
            state_word(RowsState::Incomplete)
        ),
    };
    // Task 007 words each variant here, at the end of the line.
    if let Some(annotation) = entry.annotation() {
        match annotation {}
    }
    words
}

/// The status line's words: (left, right). The one wording map.
pub(crate) fn words(line: &StatusLine) -> (String, String) {
    let StatusLine {
        state,
        cache_bytes,
        age,
    } = line;
    let left = match state {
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
pub(crate) fn limit_words(limit: &LimitBox) -> (String, String) {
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

/// What the person is told after a copy, in place of the key hints. Whether
/// the text arrived can't be known: no reply says so.
pub(crate) fn copy_words(notice: Notice) -> String {
    match notice {
        Notice::Sent { lines } => {
            let s = if lines == 1 { "" } else { "s" };
            format!(
                "sent {lines} line{s} to the clipboard · not there? \
                 Shift+drag (iTerm2: Option+drag)"
            )
        }
        Notice::Off => "not copied: TUI_PANEL_SELECT_CLIPBOARD turns copying off".to_owned(),
    }
}

/// The results pane's title, and whether it, and its rows, are dim: the
/// rows belong to an earlier query than the current one.
pub(crate) fn results_title(app: &App) -> (String, bool) {
    let view = &app.view;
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
    use super::*;

    fn said(state: QueryState, age: Age) -> (String, String) {
        words(&StatusLine {
            state,
            cache_bytes: 1_200_000,
            age,
        })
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
        ];
        for (state, matches, listed_at, want) in entries {
            let entry = HistoryEntry::for_test("a/*", state, matches, listed_at);
            assert_eq!(history_state(&entry, at(42)), want, "{state:?}");
        }
    }
}
