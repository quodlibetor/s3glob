//! The start screen's words. [`refusal_words`] has those for each reason that a
//! bucket didn't open.

use super::{Fit, HIDDEN, Said, count, first_line, middle_cut, past_words};
use crate::app::input::{Hint, KeyClass as K};
use crate::app::start::{Action, ListAt, Message, Searches, Start, StartFocus};
use crate::connect::{Access, Refusal};
use crate::session::ListedAt;

/// What the box is for: its title, or its words while it is empty.
pub const START_BOX: &str = "Bucket, or bucket/glob";

/// The button's word. It is as wide with each of them, and so moves nothing.
pub const fn action_words(action: Action) -> &'static str {
    match action {
        Action::Open => "Open",
        Action::Stop => "Stop",
    }
}

pub const SIGN_IN: &str = "Sign in with";

const HOW_TO_CHOOSE: &str = "(Tab, then ←→)";

/// How long an attempt takes before its seconds are shown.
const SECONDS_FROM: u64 = 3;

/// The least of a row that its search has, in characters.
const LEAST_FOR_SEARCH: usize = 20;

/// The least of a profile's name in a row, before the row's words are cut at
/// their end, in characters.
const LEAST_FOR_PROFILE: usize = 9;

/// The present choice of the sign-in control, in `width`. The usual credentials
/// have the name of the profile that they are, if `AWS_PROFILE` says one.
pub fn sign_in_words(start: &Start, fit: &dyn Fit, width: usize) -> String {
    let words = match start.access() {
        Access::Usual => start.usual_profile().unwrap_or("AWS default"),
        Access::Profile(name) => name,
        Access::Unsigned => "no credentials",
    };
    middle_cut(words, fit, width)
}

/// The list's title; `None` while there is no list.
pub fn searches_title(start: &Start) -> Option<String> {
    match start.searches() {
        Searches::None => None,
        Searches::Reading => Some("Recent searches".to_owned()),
        Searches::Read(rows) => Some(format!("Recent searches · {}", rows.len())),
    }
}

/// What a list that was read and has no row says.
pub fn no_searches(start: &Start) -> Option<&'static str> {
    match start.searches() {
        Searches::Read([]) => {
            Some("No searches yet: they show here once one has matched something")
        }
        Searches::None | Searches::Reading | Searches::Read(_) => None,
    }
}

/// The search of the row at `index`, and what is said of it, which together and
/// with a gap are at most `width`. The search is cut first. An app whose two are
/// in different fonts measures them by `searches` and `fit`.
pub fn search_words(
    start: &Start,
    index: usize,
    now: ListedAt,
    searches: &dyn Fit,
    fit: &dyn Fit,
    width: usize,
) -> Option<(String, String)> {
    let row = start.row(index)?;
    let mut before = format!(
        "{} · {}",
        count(row.past.matches),
        past_words(row.past.ended, row.past.ran_at, now)
    );
    let profile = match &row.access {
        None | Some(Access::Usual) => "",
        Some(Access::Unsigned) => {
            before += " · no credentials";
            ""
        }
        Some(Access::Profile(name)) => {
            before += " · profile ";
            name
        }
    };
    let after = match row.place.endpoint() {
        Some(endpoint) => format!(" · at {endpoint}"),
        None => String::new(),
    };
    let gap = searches.width("  ");
    let characters = |fit: &dyn Fit, count: usize| fit.width(&"0".repeat(count));
    let room = width.saturating_sub(characters(searches, LEAST_FOR_SEARCH) + gap);
    let others = fit.width(&before) + fit.width(&after);
    let profile = middle_cut(
        profile,
        fit,
        room.saturating_sub(others)
            .max(characters(fit, LEAST_FOR_PROFILE)),
    );
    let words = first_line(&format!("{before}{profile}{after}"), fit, room);
    let left = width.saturating_sub(fit.width(&words) + gap);
    Some((first_line(&row.text(), searches, left), words))
}

/// What the message lines say, at most two.
pub fn start_message(start: &Start, fit: &dyn Fit, width: usize) -> Vec<Said> {
    let cut = |words: &str| first_line(words, fit, width);
    match start.message() {
        Message::Nothing => Vec::new(),
        Message::Connecting {
            bucket,
            elapsed,
            helper,
        } => {
            let waits = elapsed.as_secs() >= SECONDS_FROM;
            // The seconds are never what is cut.
            let time = if waits {
                format!(" {}s", elapsed.as_secs())
            } else {
                String::new()
            };
            let left = width.saturating_sub(fit.width(&format!("{HIDDEN}{time}")));
            let to = first_line(&format!("Connecting to s3://{bucket}"), fit, left);
            let mut said = vec![Said::plain(format!("{to}{HIDDEN}{time}"))];
            if waits && helper {
                let words = if start.has_terminal() {
                    "Waiting for the profile's credential_process, which may ask you for something"
                } else {
                    "Waiting for the profile's credential_process, which may open a window or a browser page"
                };
                said.push(Said::plain(cut(words)));
            }
            said
        }
        Message::Refused(refusal) => {
            let (first, second) = refusal_words(refusal, start.sign_in_changes());
            match second {
                Some(second) => vec![Said::alert(cut(&first)), Said::alert(cut(&second))],
                None => in_two_lines(&first, fit, width)
                    .into_iter()
                    .map(Said::alert)
                    .collect(),
            }
        }
    }
}

/// What to tell the person as the terminal is given back to them.
pub fn lent_words(start: &Start) -> String {
    let bucket = match start.message() {
        Message::Connecting { bucket, .. } => bucket,
        Message::Nothing | Message::Refused(_) => "",
    };
    format!(
        "Connecting to s3://{bucket}: running the profile's credential_process, \
         which may ask you for something. Ctrl-C quits."
    )
}

/// `text` with a line's end between two words, if one line is too short.
fn in_two_lines(text: &str, fit: &dyn Fit, width: usize) -> Vec<String> {
    if fit.width(text) <= width {
        return vec![text.to_owned()];
    }
    let fits = |at: &usize| fit.width(&text[..*at]) <= width;
    let Some(at) = text
        .match_indices(' ')
        .map(|(at, _)| at)
        .filter(fits)
        .last()
    else {
        return vec![first_line(text, fit, width)];
    };
    let (first, second) = text.split_at(at);
    vec![
        first.to_owned(),
        first_line(second.trim_start(), fit, width),
    ]
}

/// As [`refusal_words`], for an error's one line.
pub(crate) fn refusal_line(refusal: &Refusal, may_choose: bool) -> String {
    match refusal_words(refusal, may_choose) {
        (first, None) => first,
        (first, Some(second)) => format!("{first}. {second}"),
    }
}

/// Why a bucket didn't open, and what helps, which is no other sign-in unless
/// the person `may_choose`. A first line without a second may take both.
pub(crate) fn refusal_words(refusal: &Refusal, may_choose: bool) -> (String, Option<String>) {
    let two = |first: String, second: String| (first, Some(second));
    let store = |endpoint: &Option<String>, aws: &str| match endpoint {
        Some(endpoint) => endpoint.clone(),
        None => aws.to_owned(),
    };
    // A public bucket opens without credentials, whatever is wrong with these.
    let or_unsigned = |words: &str| match may_choose {
        true => format!("{words} · try “no credentials” {HOW_TO_CHOOSE}"),
        false => words.to_owned(),
    };
    match refusal {
        Refusal::NothingNamed => (
            "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz".to_owned(),
            None,
        ),
        Refusal::NoSuchBucket { bucket } => two(
            format!("There is no bucket named “{bucket}”"),
            "Correct the name, then press Enter".to_owned(),
        ),
        Refusal::NotAllowed { uri, signed: true } => two(
            format!("You may not list {uri}"),
            if may_choose {
                format!(
                    "Add the part you may list (team/dir/), or pick “no credentials” {HOW_TO_CHOOSE}"
                )
            } else {
                "If you may list part of it, type that part too: team/dir/".to_owned()
            },
        ),
        Refusal::NotAllowed { uri, signed: false } => two(
            format!("{uri} is not public"),
            if may_choose {
                format!("Choose the credentials to use {HOW_TO_CHOOSE}")
            } else {
                "s3glob was started with --no-sign-request, so it uses no credentials".to_owned()
            },
        ),
        Refusal::NoCredentials { profile } => two(
            match profile {
                None => "No AWS credentials were found".to_owned(),
                Some(name) => {
                    format!("~/.aws has no profile “{name}”, or no credentials in it")
                }
            },
            format!("Choose a profile, or “no credentials” for a public bucket {HOW_TO_CHOOSE}"),
        ),
        Refusal::CredentialsFailed { detail } => two(
            or_unsigned("Your AWS credentials could not be loaded"),
            format!("With SSO, run `aws sso login` first. {detail}"),
        ),
        Refusal::HelperFailed(failed) => (format!("Could not sign in: {failed}"), None),
        Refusal::Expired => two(
            "Your AWS credentials have expired".to_owned(),
            if may_choose {
                format!("Renew them, then press Enter, or choose “no credentials” {HOW_TO_CHOOSE}")
            } else {
                "Renew them, then press Enter".to_owned()
            },
        ),
        Refusal::Rejected { detail } => two(
            or_unsigned("S3 did not accept your credentials"),
            detail.clone(),
        ),
        Refusal::Unreachable { endpoint, detail } => two(
            format!("Could not reach {}", store(endpoint, "S3")),
            detail.clone(),
        ),
        Refusal::WrongRegion => two(
            "The bucket is in another region".to_owned(),
            "Start s3glob with --region".to_owned(),
        ),
        Refusal::BadEndpoint => two(
            "The endpoint that is set can't be used".to_owned(),
            "Look at AWS_ENDPOINT_URL, and at endpoint_url in ~/.aws/config".to_owned(),
        ),
        Refusal::BadName { bucket, detail } => two(
            format!("“{bucket}” is not a bucket s3glob can open"),
            detail.clone(),
        ),
        Refusal::OtherEndpoint { was, now } => two(
            format!(
                "That search was at {}, and s3glob now uses {}",
                store(was, "AWS"),
                store(now, "AWS")
            ),
            match (was, may_choose) {
                (Some(_), true) => {
                    "Start it with AWS_ENDPOINT_URL set, or choose the profile that has it"
                }
                (Some(_), false) => "Start it with AWS_ENDPOINT_URL set",
                (None, true) => "Start it without that endpoint, or choose a profile that has none",
                (None, false) => "Start it without that endpoint",
            }
            .to_owned(),
        ),
        Refusal::Other { bucket, detail } => {
            two(format!("Could not open s3://{bucket}"), detail.clone())
        }
    }
}

/// Whether the same text can open once something outside s3glob has changed. Else
/// it is the text, or how s3glob was started, that is wrong.
fn again_can_help(refusal: &Refusal) -> bool {
    match refusal {
        Refusal::NothingNamed
        | Refusal::NoSuchBucket { .. }
        | Refusal::BadName { .. }
        | Refusal::WrongRegion
        | Refusal::BadEndpoint
        | Refusal::OtherEndpoint { .. } => false,
        Refusal::NotAllowed { .. }
        | Refusal::NoCredentials { .. }
        | Refusal::CredentialsFailed { .. }
        | Refusal::HelperFailed(_)
        | Refusal::Expired
        | Refusal::Rejected { .. }
        | Refusal::Unreachable { .. }
        | Refusal::Other { .. } => true,
    }
}

/// The keys that do something now. `the_words_fit_80_columns_and_name_keys_that_act` checks that each
/// does.
pub fn start_hints(start: &Start) -> &'static [Hint] {
    const STOP: Hint = Hint::acts(&[K::Esc], "Esc: stop");
    const Q_QUITS: Hint = Hint::acts(&[K::Q], "q quit");
    const CTRL_C: Hint = Hint::acts(&[K::CtrlC], "Ctrl-C quit");
    const OPEN: Hint = Hint::acts(&[K::Enter], "Enter: open what you type");
    const AGAIN: Hint = Hint::acts(&[K::Enter], "Enter: try again");
    const RECENT: Hint = Hint::acts(&[K::Down], "↓: recent");
    // With the other hints it has no room in 80 columns.
    const RECENT_IN_A_WINDOW: Hint = Hint::acts(&[K::Down], "↓: recent · click: open one");
    const SIGN_IN: Hint = Hint::acts(&[K::Tab], "Tab: sign in");
    const CHANGE: Hint = Hint::acts(&[K::Left, K::Right], "←→: change");
    const MOVES: Hint = Hint::acts(&[K::Up, K::Down, K::J, K::K], "↑↓ j k: move");
    const BACK: Hint = Hint::acts(&[K::Esc], "Esc: back");
    let (focus, list) = (start.focus(), start.list_at());
    let again = match start.message() {
        Message::Connecting { .. } => {
            return match focus {
                StartFocus::Box => const { &[STOP, CTRL_C] },
                StartFocus::Button | StartFocus::SignIn | StartFocus::List => {
                    const { &[STOP, Q_QUITS] }
                }
            };
        }
        Message::Nothing => false,
        Message::Refused(refusal) => again_can_help(refusal),
    };
    match (focus, list, again) {
        (StartFocus::Box, ListAt::NoRows, false) => const { &[OPEN, SIGN_IN, CTRL_C] },
        (StartFocus::Box, ListAt::NoRows, true) => const { &[AGAIN, SIGN_IN, CTRL_C] },
        (StartFocus::Box, _, false) if !start.has_terminal() => {
            const { &[OPEN, RECENT_IN_A_WINDOW, SIGN_IN, CTRL_C] }
        }
        (StartFocus::Box, _, true) if !start.has_terminal() => {
            const { &[AGAIN, RECENT_IN_A_WINDOW, SIGN_IN, CTRL_C] }
        }
        (StartFocus::Box, _, false) => const { &[OPEN, RECENT, SIGN_IN, CTRL_C] },
        (StartFocus::Box, _, true) => const { &[AGAIN, RECENT, SIGN_IN, CTRL_C] },
        (StartFocus::SignIn, ListAt::NoRows, _) if start.sign_in_changes() => {
            const { &[CHANGE, OPEN, BACK, Q_QUITS] }
        }
        (StartFocus::SignIn, _, _) if start.sign_in_changes() => {
            const { &[CHANGE, OPEN, RECENT, BACK, Q_QUITS] }
        }
        (StartFocus::Button | StartFocus::SignIn, ListAt::NoRows, _) => {
            const { &[OPEN, BACK, Q_QUITS] }
        }
        (StartFocus::Button | StartFocus::SignIn, _, _) => const { &[OPEN, RECENT, BACK, Q_QUITS] },
        (StartFocus::List, ListAt::OffScreen, _) => {
            const {
                &[
                    MOVES,
                    Hint::acts(&[K::Enter, K::E], "Enter e: show selected row"),
                    BACK,
                    Q_QUITS,
                ]
            }
        }
        (StartFocus::List, _, _) => {
            const {
                &[
                    MOVES,
                    Hint::acts(&[K::Enter], "Enter or click: open this search"),
                    Hint::acts(&[K::E], "e: edit"),
                    BACK,
                    Q_QUITS,
                ]
            }
        }
    }
}
