//! What the status line says, and the results pane's title.
//!
//! [`line`] is the one decider for the status line and [`words`] its one
//! wording map; [`results_title`] shares the state words.

use std::time::Duration;

use humansize::{DECIMAL, SizeFormatter};

use super::driver::{Outcome, PhaseView, RowsState};
use super::state::App;
use crate::session::ListedAt;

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
        matches: usize,
        failures: usize,
        limit: bool,
    },
    Complete {
        matches: usize,
    },
    Incomplete {
        matches: usize,
        why: Why,
    },
    Cancelled {
        matches: usize,
    },
    ParseError {
        message: String,
    },
}

/// Why a query is incomplete, the first that applies.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Why {
    /// Discovery stopped at `--max-prefixes`.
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
            matches: progress.matches,
            failures: progress.failures.len(),
            limit: progress.limit.is_some(),
        },
        PhaseView::Ended { matches, outcome } => match outcome {
            Outcome::Complete => QueryState::Complete { matches },
            Outcome::Cancelled => QueryState::Cancelled { matches },
            Outcome::Incomplete {
                messages,
                lost,
                limit,
            } => {
                let why = if limit.is_some() {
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
                QueryState::Incomplete { matches, why }
            }
            // Matched by the first arm.
            Outcome::ParseError { message } => QueryState::ParseError {
                message: message.clone(),
            },
        },
    };
    let age = match view.rows() {
        None => Age::NotListed,
        Some(rows) => match (rows.state(), rows.listed_at()) {
            (RowsState::Live, _) => Age::Listing,
            (_, None) => Age::NotListed,
            (_, Some(at)) => Age::Listed(at.age_at(now)),
        },
    };
    StatusLine {
        state,
        cache_bytes: app.cache_bytes,
        age,
    }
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
            matches,
            failures,
            limit,
        } => {
            let mut s = format!("listing · {}", count(*matches));
            if *failures > 0 {
                s.push_str(&format!(" · {}", errors(*failures)));
            }
            if *limit {
                s.push_str(" · discovery stopped at --max-prefixes");
            }
            s
        }
        QueryState::Complete { matches } => count(*matches),
        QueryState::Incomplete { matches, why } => {
            let why = match why {
                Why::Limit => {
                    "discovery stopped at the prefix limit; raise --max-prefixes".to_owned()
                }
                Why::Failed { count, first } => format!("{}: {first}", errors(*count)),
                Why::Lost(lost) => format!("a listing task failed: {lost}"),
            };
            format!(
                "{} · {} · {why}",
                count(*matches),
                state_word(RowsState::Incomplete)
            )
        }
        QueryState::Cancelled { matches } => {
            format!("{} · {}", count(*matches), state_word(RowsState::Cancelled))
        }
        QueryState::ParseError { message } => {
            format!(
                "parse error: {}",
                message.lines().next().unwrap_or_default()
            )
        }
    };
    let age = match age {
        Age::NotListed => "not listed yet".to_owned(),
        Age::Listing => "listing".to_owned(),
        Age::Listed(age) => format!("listed {}", ago(*age)),
    };
    let right = format!(
        "cache {} · {age}",
        SizeFormatter::new(*cache_bytes as u64, DECIMAL)
    );
    (left, right)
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

fn errors(count: usize) -> String {
    match count {
        1 => "1 listing error".to_owned(),
        n => format!("{n} listing errors"),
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

    #[test]
    fn every_status_has_words() {
        let cases = [
            (QueryState::Prompt, "type a glob"),
            (QueryState::Typing, "…"),
            (
                QueryState::Listing {
                    matches: 3,
                    failures: 1,
                    limit: true,
                },
                "listing · 3 matches · 1 listing error · discovery stopped at --max-prefixes",
            ),
            (QueryState::Complete { matches: 1 }, "1 match"),
            (
                QueryState::Incomplete {
                    matches: 2,
                    why: Why::Limit,
                },
                "2 matches · incomplete · discovery stopped at the prefix limit; raise --max-prefixes",
            ),
            (
                QueryState::Incomplete {
                    matches: 2,
                    why: Why::Failed {
                        count: 2,
                        first: "boom".into(),
                    },
                },
                "2 matches · incomplete · 2 listing errors: boom",
            ),
            (
                QueryState::Incomplete {
                    matches: 0,
                    why: Why::Lost("x".into()),
                },
                "0 matches · incomplete · a listing task failed: x",
            ),
            (
                QueryState::Cancelled { matches: 4 },
                "4 matches · cancelled",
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
    }
}
