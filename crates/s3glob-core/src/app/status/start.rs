//! The start screen's words, and those of its options once a bucket is open.
//! [`refusal_words`] has those for each reason that a bucket didn't open, or that
//! the account's buckets weren't listed.

use super::{Fit, HIDDEN, Said, TOO_LONG, count, first_line, in_whole, middle_cut, past_words};
use crate::app::help;
use crate::app::input::{Hint, KeyClass as K};
use crate::app::start::{
    Action, Addressing, Choice, Chosen, Field, ListAt, Message, Pane, PaneAct, Start, StartFocus,
};
use crate::app::state::App;
use crate::connect::{
    AWS_DEFAULT_REGION, AWS_REGION, Access, Asked, BadEndpoint, BadRegion, Refusal, Refused,
    RegionFrom, Remedy, SsoLogin, Tried,
};
use crate::query_log::Saved;
use crate::session::ListedAt;
use crate::settings::{Endpoint, PLAIN_DELIMITER, PLAIN_DELIMITER_TEXT, Settings};
use crate::waits::Reason;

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

/// The name of the line that shows the options' fields.
pub const OPTIONS: &str = "Options";

/// What that line says of them while nothing is changed, so that somebody who
/// needs one finds it.
const OPTIONS_ARE: &str = "endpoint, region, delimiter";

/// Whether the bucket's name is what can't be reached is a question that a
/// detail never pushes off the line.
const IN_THE_PATH: &str = "Does the bucket go in the path? See Options (Tab)";

/// The least of an endpoint in the line of the options, before what comes after
/// it is only counted, in characters.
const LEAST_FOR_ENDPOINT: usize = 16;

/// The least that a detail has beside the region that was asked, before the name
/// of a profile is cut, in characters.
const LEAST_FOR_DETAIL: usize = 20;

const HOW_TO_CHOOSE: &str = "(Tab, then ←→)";

/// How long an attempt takes before its seconds are shown.
const SECONDS_FROM: u64 = 3;

/// The least of a row that its search has, in characters.
const LEAST_FOR_SEARCH: usize = 20;

/// The least of a profile's name in a row, before the row's words are cut at
/// their end, in characters.
const LEAST_FOR_PROFILE: usize = 9;

/// The present choice of the sign-in control, in `width`.
pub fn sign_in_words(start: &Start, fit: &dyn Fit, width: usize) -> String {
    middle_cut(access_words(start, start.access()), fit, width)
}

/// The usual credentials have the name of the profile that they are, if
/// `AWS_PROFILE` says one.
fn access_words<'a>(start: &'a Start, access: &'a Access) -> &'a str {
    match access {
        Access::Usual => start.usual_profile().unwrap_or("AWS default"),
        Access::Profile(name) => name,
        Access::Unsigned => "no credentials",
    }
}

/// A choice of the sign-in control or of a field, whole.
pub fn choice_words<'a>(start: &'a Start, choice: &'a Choice) -> &'a str {
    match &choice.0 {
        Chosen::SignIn(access) => access_words(start, access),
        Chosen::BucketIn(addressing) => addressing_words(start, *addressing),
        Chosen::CrossDelim(cross_delim) => cross_delim_words(*cross_delim),
    }
}

/// What the line of the options says after its name, in `width`, and whether
/// that is what has been changed. With the fields shown they say it themselves.
pub fn options_words(start: &Start, fit: &dyn Fit, width: usize) -> (String, bool) {
    if start.shows_fields() {
        return (String::new(), false);
    }
    let (said, bad_delimiter) = start.fields().said();
    let endpoint = typed_endpoint(&said).map(|it| ("endpoint", it));
    match settings_words(
        endpoint,
        said.region.said(),
        &said,
        bad_delimiter,
        fit,
        width,
    ) {
        Some(words) => (words, true),
        None => (first_line(OPTIONS_ARE, fit, width), false),
    }
}

/// The open bucket and what it was opened with, in `width`: its name, where it
/// is if that isn't AWS or was said to be, and each setting that isn't what it is
/// by itself. A long name leaves them half of it, and is cut in its middle.
pub fn bucket_words(app: &App, fit: &dyn Fit, width: usize) -> String {
    let name = format!("s3://{}", app.bucket);
    let left = width.saturating_sub(fit.width(&format!("{name} · ")));
    // The environment's or a profile's too, or a row that names it would open as
    // if it were AWS's.
    let endpoint = typed_endpoint(&app.settings).or_else(|| app.endpoint.clone());
    let endpoint = endpoint.map(|it| ("at", it));
    let left = left.max(width / 2);
    // One that was found changes no match, nor within a partition the store.
    let region = match app.asked.from {
        RegionFrom::Said | RegionFrom::Row | RegionFrom::Listed => Some(&*app.asked.name),
        RegionFrom::AwsRegion
        | RegionFrom::AwsDefaultRegion
        | RegionFrom::Profile(_)
        | RegionFrom::Plain => None,
    };
    let Some(words) = settings_words(endpoint, region, &app.settings, None, fit, left) else {
        return middle_cut(&name, fit, width);
    };
    let after = format!(" · {words}");
    let left = width.saturating_sub(fit.width(&after));
    format!("{}{after}", middle_cut(&name, fit, left))
}

/// The endpoint that the person typed, as a `Place` has it.
fn typed_endpoint(settings: &Settings) -> Option<String> {
    match &settings.endpoint {
        Endpoint::AsSet => None,
        Endpoint::Aws => Some("AWS".to_owned()),
        Endpoint::Typed(url) => Some(url.origin().unwrap_or_else(|| "(no address)".to_owned())),
    }
}

/// The `said_endpoint`, a word and its place, the `region` if one was said, and
/// each other setting that isn't what it is by itself, in `width`, or `None`.
/// The endpoint is cut first; what still has no room is counted. A
/// `bad_delimiter` is one that is typed and can't be used.
fn settings_words(
    said_endpoint: Option<(&str, String)>,
    region: Option<&str>,
    settings: &Settings,
    bad_delimiter: Option<&str>,
    fit: &dyn Fit,
    width: usize,
) -> Option<String> {
    let Settings {
        endpoint,
        path_style,
        region: _,
        delimiter,
        cross_delim,
    } = settings;
    let delimiter = match bad_delimiter {
        Some(text) => Some(text.to_owned()),
        None => (*delimiter != PLAIN_DELIMITER).then(|| delimiter.to_string()),
    };
    let others = [
        region.map(|region| format!("region {region}")),
        (*path_style != endpoint.takes_path()).then(|| {
            let place = if *path_style { "path" } else { "host name" };
            format!("bucket in the {place}")
        }),
        delimiter.map(|delimiter| format!("delimiter “{delimiter}”")),
        (!cross_delim).then(|| "? and [!a] don't match the delimiter".to_owned()),
    ];
    let others: Vec<String> = others.into_iter().flatten().collect();
    if said_endpoint.is_none() && others.is_empty() {
        return None;
    }
    let least = characters(fit, LEAST_FOR_ENDPOINT);
    let line = |kept: usize| {
        let more = others.len() - kept;
        let after = others[..kept].iter().cloned();
        let after = after.chain((more > 0).then(|| format!("and {more} more")));
        let with = |endpoint: Option<String>| {
            let all: Vec<String> = endpoint.into_iter().chain(after.clone()).collect();
            all.join(" · ")
        };
        let Some((at, endpoint)) = &said_endpoint else {
            return with(None);
        };
        let room = width.saturating_sub(fit.width(&with(Some(format!("{at} ")))));
        let endpoint = middle_cut(endpoint, fit, room.max(least));
        with(Some(format!("{at} {endpoint}")))
    };
    let fits = |words: &String| fit.width(words) <= width;
    let mut lines = (0..=others.len()).rev().map(line);
    Some(match lines.find(fits) {
        Some(words) => words,
        None => first_line(&line(0), fit, width),
    })
}

/// The name before a field.
pub const fn field_label(field: Field) -> &'static str {
    match field {
        Field::Endpoint => "Endpoint",
        Field::Region => "Region",
        Field::BucketIn => "Bucket in",
        Field::Delimiter => "Delimiter",
        Field::CrossDelim => "? and [!a]",
    }
}

/// The name of a field for a person who only hears it: its words follow, and
/// the delimiter isn't before them.
pub const fn field_name(field: Field) -> &'static str {
    match field {
        Field::Endpoint | Field::Region | Field::BucketIn | Field::Delimiter => field_label(field),
        Field::CrossDelim => "? and [!a] match the delimiter",
    }
}

/// What a field that takes text means while it is empty; nothing for a region
/// that isn't known yet.
pub fn field_empty(start: &Start, field: Field) -> String {
    match field {
        Field::Endpoint => "AWS, unless set elsewhere".to_owned(),
        Field::Region => start.region_when_empty().unwrap_or_default(),
        Field::Delimiter => PLAIN_DELIMITER_TEXT.to_owned(),
        Field::BucketIn | Field::CrossDelim => String::new(),
    }
}

const AUTO_PATH: &str = "auto (path)";
const AUTO_HOST: &str = "auto (host name)";
const PATH: &str = "path";
const HOST: &str = "host name";
const MATCH: &str = "match it";
const DONT_MATCH: &str = "don't match it";

/// Everything that [`field_words`] can say of a field, so that it can have room
/// for the longest and nothing moves.
pub const fn field_choices(field: Field) -> &'static [&'static str] {
    match field {
        Field::Endpoint | Field::Region | Field::Delimiter => &[],
        Field::BucketIn => &[AUTO_PATH, AUTO_HOST, PATH, HOST],
        Field::CrossDelim => &[MATCH, DONT_MATCH],
    }
}

/// The present choice of a field that has some.
pub fn field_words(start: &Start, field: Field) -> &'static str {
    match field {
        Field::Endpoint | Field::Region | Field::Delimiter => "",
        Field::CrossDelim => cross_delim_words(start.fields().cross_delim()),
        Field::BucketIn => addressing_words(start, start.fields().addressing()),
    }
}

fn cross_delim_words(cross_delim: bool) -> &'static str {
    if cross_delim { MATCH } else { DONT_MATCH }
}

fn addressing_words(start: &Start, addressing: Addressing) -> &'static str {
    match addressing {
        Addressing::Auto if start.fields().path_style_of(addressing) => AUTO_PATH,
        Addressing::Auto => AUTO_HOST,
        Addressing::Path => PATH,
        Addressing::Host => HOST,
    }
}

/// What Ctrl-L does with the list's pane, which a click on these words does too.
pub const fn pane_act_words(act: PaneAct) -> &'static str {
    match act {
        PaneAct::ListBuckets => "List buckets",
        PaneAct::ShowSearches => "Recent searches",
    }
}

/// The title of the list's pane, in `width`: how many names can't be opened goes
/// first where there is no room.
pub fn pane_title(start: &Start, fit: &dyn Fit, width: usize) -> String {
    const SEARCHES: &str = "Recent searches";
    const BUCKETS: &str = "Buckets";
    match start.pane() {
        Pane::None => String::new(),
        Pane::Reading => SEARCHES.to_owned(),
        Pane::Searches(rows) => format!("{SEARCHES} · {}", rows.len()),
        Pane::NotListed => BUCKETS.to_owned(),
        Pane::Buckets(listed) => {
            let buckets = listed.buckets();
            let first = if buckets.has_more() { "the first " } else { "" };
            let all = format!("{first}{}", buckets.names().len());
            let title = match listed.narrowed_by() {
                "" => format!("{BUCKETS} · {all}"),
                _ => format!("{BUCKETS} · {} of {all}", listed.rows()),
            };
            match buckets.unshown() {
                0 => title,
                unshown => {
                    let whole = format!("{title} · {unshown} can't be opened");
                    if fit.width(&whole) <= width {
                        whole
                    } else {
                        title
                    }
                }
            }
        }
    }
}

/// What the list's pane says while it has no row; `None` while it is being read
/// too.
pub fn no_rows(start: &Start) -> Option<String> {
    match start.pane() {
        Pane::Searches([]) => {
            Some("No searches yet: they show here once one has matched something".to_owned())
        }
        Pane::NotListed => Some("Ctrl-L lists the buckets of this account".to_owned()),
        Pane::Buckets(listed) if listed.rows() == 0 => Some(match listed.narrowed_by() {
            "" => match listed.buckets().unshown() {
                0 => "This account has no buckets. One of another account opens by its name",
                _ => "None of this account's buckets can be opened here",
            }
            .to_owned(),
            by => format!("None of these has “{by}” in its name. Enter opens what you type"),
        }),
        Pane::None | Pane::Reading | Pane::Searches(_) | Pane::Buckets(_) => None,
    }
}

/// How the last line of a list counts the rows below it.
pub fn rows_below(start: &Start, more: usize) -> String {
    match start.pane() {
        Pane::Buckets(_) => format!("… and {more} more"),
        Pane::None | Pane::Reading | Pane::Searches(_) | Pane::NotListed => {
            format!("… and {more} older")
        }
    }
}

/// The row at `index`, and what is said of it, which together and with a gap are
/// at most `width`: a search is cut first. An app whose two are in different fonts
/// measures them by `rows` and `fit`.
pub fn row_words(
    start: &Start,
    index: usize,
    now: ListedAt,
    rows: &dyn Fit,
    fit: &dyn Fit,
    width: usize,
) -> Option<(String, String)> {
    match start.pane() {
        Pane::Searches(saved) => Some(search_words(saved.get(index)?, now, rows, fit, width)),
        Pane::Buckets(listed) => {
            // As it is drawn, whether it is cut or not.
            let name = rows.symbols(listed.row(index)?).concat();
            Some((middle_cut(&name, rows, width), String::new()))
        }
        Pane::None | Pane::Reading | Pane::NotListed => None,
    }
}

/// [`row_words`] of a search.
fn search_words(
    row: &Saved,
    now: ListedAt,
    searches: &dyn Fit,
    fit: &dyn Fit,
    width: usize,
) -> (String, String) {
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
    (first_line(&row.text(), searches, left), words)
}

/// What the message lines say, at most two.
pub fn start_message(start: &Start, fit: &dyn Fit, width: usize) -> Vec<Said> {
    let cut = |words: &str| first_line(words, fit, width);
    match start.message() {
        Message::Nothing => Vec::new(),
        Message::TooLong => vec![Said::alert(cut(TOO_LONG))],
        Message::Connecting {
            tried,
            elapsed,
            helper,
            waits_for,
        } => {
            let waits = elapsed.as_secs() >= SECONDS_FROM;
            // The seconds are never what is cut.
            let time = if waits {
                format!(" {}s", elapsed.as_secs())
            } else {
                String::new()
            };
            let left = width.saturating_sub(fit.width(&format!("{HIDDEN}{time}")));
            let to = first_line(&tries(tried), fit, left);
            let mut said = vec![Said::plain(format!("{to}{HIDDEN}{time}"))];
            if waits && helper {
                let words = if start.has_terminal() {
                    "Waiting for the profile's credential_process, which may ask you for something"
                } else {
                    "Waiting for the profile's credential_process, which may open a window or a browser page"
                };
                said.push(Said::plain(cut(words)));
            } else if waits && let Some(reason) = waits_for.filter(|it| is_news(it)) {
                let (head, tail) = reason.words();
                let whole = in_whole(&head, tail.as_deref());
                let words = if fit.width(&whole) <= width {
                    whole
                } else {
                    head
                };
                said.push(Said::plain(cut(&words)));
            }
            said
        }
        Message::Refused(refused) => {
            let (first, second) = refusal_words(refused, start.sign_in_changes(), fit, width);
            // What credentials can't do is nothing that the person did wrong.
            let say = match refused.why {
                Refusal::UnsignedList | Refusal::MayNotList => Said::plain,
                _ => Said::alert,
            };
            match second {
                Some(second) => vec![say(cut(&first)), say(cut(&second))],
                None => in_two_lines(&first, fit, width)
                    .into_iter()
                    .map(say)
                    .collect(),
            }
        }
    }
}

/// What an attempt does.
fn tries(tried: &Tried) -> String {
    match tried {
        Tried::Bucket(bucket) => format!("Connecting to s3://{bucket}"),
        Tried::Buckets => "Listing the buckets".to_owned(),
    }
}

/// Whether `reason` says more than the seconds that are counted already.
fn is_news(reason: &Reason) -> bool {
    match reason {
        Reason::SignIn | Reason::Told { .. } | Reason::InLine => true,
        Reason::NoAnswer { lasted: _, trying } => trying.is_some(),
    }
}

/// The line of [`start_message`] that says what helps, while a refusal leads to
/// a control: a click on it goes there.
pub fn remedy_line(start: &Start) -> Option<usize> {
    let _leads = start.remedy()?;
    match start.message() {
        Message::Refused(refused) => Some(match &refused.why {
            Refusal::CredentialsFailed { detail: _, sso: _ } | Refusal::Rejected { detail: _ } => 0,
            Refusal::NothingNamed
            | Refusal::NoSuchBucket { bucket: _ }
            | Refusal::NotAllowed { uri: _, signed: _ }
            | Refusal::NoCredentials { profile: _ }
            | Refusal::HelperFailed(_)
            | Refusal::Expired
            | Refusal::Unreachable {
                endpoint: _,
                bucket_in_host: _,
                detail: _,
            }
            | Refusal::WrongRegion
            | Refusal::BadEndpoint(_)
            | Refusal::BadRegion { asked: _, why: _ }
            | Refusal::BadDelimiter
            | Refusal::BadName {
                bucket: _,
                detail: _,
            }
            | Refusal::NotInPath { bucket: _ }
            | Refusal::OtherEndpoint { was: _, now: _ }
            | Refusal::ListedElsewhere { was: _, now: _ }
            | Refusal::UnsignedList
            | Refusal::MayNotList
            | Refusal::Other { detail: _ } => 1,
        }),
        Message::Nothing | Message::TooLong | Message::Connecting { .. } => None,
    }
}

/// What to tell the person as the terminal is given back to them, with a bucket's
/// name as `fit` draws it.
pub fn lent_words(start: &Start, fit: &dyn Fit) -> String {
    let doing = match start.message() {
        Message::Connecting { tried, .. } => fit.symbols(&tries(tried)).concat(),
        Message::Nothing | Message::TooLong | Message::Refused(_) => "Connecting".to_owned(),
    };
    format!(
        "{doing}: running the profile's credential_process, \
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
pub(crate) fn refusal_line(refused: &Refused, may_choose: bool) -> String {
    /// No line is cut by it.
    struct Whole;
    impl Fit for Whole {
        fn width(&self, _: &str) -> usize {
            0
        }
        fn symbols(&self, text: &str) -> Vec<String> {
            vec![text.to_owned()]
        }
    }
    match refusal_words(refused, may_choose, &Whole, 0) {
        (first, None) => first,
        (first, Some(second)) => format!("{first}. {second}"),
    }
}

/// Why a bucket didn't open or none were listed, and what helps, which is no other sign-in unless
/// the person `may_choose`. A first line without a second may take both. What
/// must not be cut at a line's end is cut here to `width`.
fn refusal_words(
    refused: &Refused,
    may_choose: bool,
    fit: &dyn Fit,
    width: usize,
) -> (String, Option<String>) {
    let two = |first: String, second: String| (first, Some(second));
    let store = |endpoint: &Option<String>, aws: &str| match endpoint {
        Some(endpoint) => endpoint.clone(),
        None => aws.to_owned(),
    };
    // A public bucket opens without credentials, whatever is wrong with these. A
    // list needs some.
    let or_others = |words: &str| match (may_choose, &refused.tried) {
        (true, Tried::Bucket(_)) => format!("{words} · try “no credentials” {HOW_TO_CHOOSE}"),
        (true, Tried::Buckets) => format!("{words} · choose others {HOW_TO_CHOOSE}"),
        (false, _) => words.to_owned(),
    };
    // A region that nobody typed, where another could be what helps.
    let found = asked_in(refused);
    let with_region = |detail: &str| match found {
        Some(asked) => detail_and_region(detail, asked, fit, width),
        None => detail.to_owned(),
    };
    match &refused.why {
        Refusal::NothingNamed => (
            "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz".to_owned(),
            None,
        ),
        Refusal::NoSuchBucket { bucket } => two(
            format!("There is no bucket named “{bucket}”"),
            match found {
                Some(asked) => {
                    const DO: &str = "Correct the name · ";
                    let left = width.saturating_sub(fit.width(DO));
                    format!("{DO}{}", region_words(asked, fit, left))
                }
                None => "Correct the name, then press Enter".to_owned(),
            },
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
            match &refused.tried {
                Tried::Bucket(_) => format!(
                    "Choose a profile, or “no credentials” for a public bucket {HOW_TO_CHOOSE}"
                ),
                Tried::Buckets => format!("Choose others {HOW_TO_CHOOSE}, or type a bucket's name"),
            },
        ),
        Refusal::CredentialsFailed { detail, sso } => two(
            or_others("Your AWS credentials could not be loaded"),
            credentials_words(detail, sso, found, fit, width),
        ),
        Refusal::HelperFailed(failed) => (format!("Could not sign in: {failed}"), None),
        Refusal::Expired => two(
            "Your AWS credentials have expired".to_owned(),
            match (&refused.tried, may_choose) {
                (Tried::Bucket(_), true) => format!(
                    "Renew them, then press Enter, or choose “no credentials” {HOW_TO_CHOOSE}"
                ),
                (Tried::Bucket(_), false) => "Renew them, then press Enter".to_owned(),
                (Tried::Buckets, _) => {
                    format!("Renew them, then press Ctrl-L, or choose others {HOW_TO_CHOOSE}")
                }
            },
        ),
        Refusal::Rejected { detail } => two(
            or_others("S3 did not accept your credentials"),
            with_region(detail),
        ),
        Refusal::Unreachable {
            endpoint,
            bucket_in_host,
            detail,
        } => two(
            format!("Could not reach {}", store(endpoint, "S3")),
            if *bucket_in_host {
                let asks = format!(" · {IN_THE_PATH}");
                let left = width.saturating_sub(fit.width(&asks));
                format!("{}{asks}", first_line(detail, fit, left))
            } else {
                with_region(detail)
            },
        ),
        Refusal::WrongRegion => {
            let (what, whose, again) = match &refused.tried {
                Tried::Bucket(_) => ("bucket", "bucket's", "Enter"),
                Tried::Buckets => ("store", "store's", "Ctrl-L"),
            };
            two(
                format!("The {what} is in another region"),
                match found {
                    Some(asked) => {
                        let words = asked.asked_in().unwrap_or_default();
                        let whole = format!("s3glob {words}. Type the {whose} in Options (Tab)");
                        if fit.width(&whole) <= width {
                            whole
                        } else {
                            // What said it tells more than where the field is, which
                            // Tab leads to.
                            let to_do = format!(" · type the {whose} (Tab)");
                            let left = width.saturating_sub(fit.width(&to_do));
                            format!("{}{to_do}", capital(&region_words(asked, fit, left)))
                        }
                    }
                    None => format!("Type its region in Options (Tab), then press {again}"),
                },
            )
        }
        Refusal::BadEndpoint(BadEndpoint::Typed) => two(
            "The endpoint can't be used".to_owned(),
            "Type one like http://minio:9000, with no user name, password or query (Tab)"
                .to_owned(),
        ),
        Refusal::BadEndpoint(BadEndpoint::Set) => two(
            "The endpoint that is set can't be used".to_owned(),
            "Type another in Options (Tab), or correct AWS_ENDPOINT_URL or ~/.aws/config"
                .to_owned(),
        ),
        Refusal::BadEndpoint(BadEndpoint::Fips) => two(
            "FIPS endpoints are on, and so no other endpoint can be used".to_owned(),
            if may_choose {
                "Choose a profile without it, or type AWS in Options (Tab) to use AWS itself"
            } else {
                "Type AWS in Options (Tab) to use AWS itself"
            }
            .to_owned(),
        ),
        Refusal::BadRegion {
            asked: Asked { name, from },
            why: BadRegion::NotOne,
        } => two(
            {
                let words = |name: &str| format!("“{name}” is not a region");
                let left = width.saturating_sub(fit.width(&words("")));
                words(&middle_cut(name, fit, left))
            },
            bad_region_remedy(from, fit, width),
        ),
        Refusal::BadRegion {
            asked: Asked { name, from: _ },
            why: BadRegion::NoFips,
        } => two(
            format!("FIPS endpoints are on, and {name} has none"),
            if may_choose {
                "Choose a profile without it, or type another region in Options (Tab)"
            } else {
                "Type another region in Options (Tab)"
            }
            .to_owned(),
        ),
        Refusal::BadDelimiter => two(
            "The delimiter is one character".to_owned(),
            "Correct it in Options (Tab). Most buckets use /".to_owned(),
        ),
        Refusal::BadName { bucket, detail } => two(
            format!("“{bucket}” is not a bucket s3glob can open"),
            detail.clone(),
        ),
        Refusal::NotInPath { bucket } => {
            let words = |bucket: &str| format!("“{bucket}” can't go in the path at this endpoint");
            let room = width.saturating_sub(fit.width(&words("")));
            two(
                words(&middle_cut(bucket, fit, room)),
                "If the server wants it in its host name, set Bucket in to host name (Tab)"
                    .to_owned(),
            )
        }
        Refusal::OtherEndpoint { was, now } => {
            let was = was.endpoint();
            two(
                other_endpoint(
                    "That search was at",
                    was.unwrap_or("AWS"),
                    now.as_deref().unwrap_or("AWS"),
                    fit,
                    width,
                ),
                match was {
                    Some(_) => "To search there, press Tab to use that endpoint, then Enter",
                    None => "To search there, press Tab to use AWS, then Enter",
                }
                .to_owned(),
            )
        }
        Refusal::ListedElsewhere { was, now } => two(
            other_endpoint(
                "These buckets were listed at",
                was.as_deref().unwrap_or("AWS"),
                now.as_deref().unwrap_or("AWS"),
                fit,
                width,
            ),
            "To list again, press Ctrl-L. Or type the endpoint to use in Options (Tab)".to_owned(),
        ),
        Refusal::UnsignedList => two(
            "Listing buckets needs credentials".to_owned(),
            format!("Choose them {HOW_TO_CHOOSE}, or type a bucket's name"),
        ),
        Refusal::MayNotList => two(
            "These credentials may not list the buckets".to_owned(),
            "You may still open one: type its name, then press Enter".to_owned(),
        ),
        Refusal::Other { detail } => two(
            match &refused.tried {
                Tried::Bucket(bucket) => format!("Could not open s3://{bucket}"),
                Tried::Buckets => "Could not list the buckets".to_owned(),
            },
            with_region(detail),
        ),
    }
}

/// Both lines of `refused` in `width` columns, on a screen that may choose.
#[cfg(test)]
pub(crate) fn words_of(refused: &Refused, width: usize) -> Vec<String> {
    let fit = crate::app::testing::Chars(1);
    let (first, second) = refusal_words(refused, true, &fit, width);
    let lines = [Some(first), second].into_iter().flatten();
    lines.map(|line| first_line(&line, &fit, width)).collect()
}

/// How wide so many characters are.
pub(super) fn characters(fit: &dyn Fit, count: usize) -> usize {
    fit.width(&"0".repeat(count))
}

/// The region that was asked first, if nobody typed it and another could be what
/// helps against this refusal: the one decider.
fn asked_in(refused: &Refused) -> Option<&Asked> {
    let could_help = match &refused.why {
        Refusal::WrongRegion
        | Refusal::NoSuchBucket { bucket: _ }
        // STS that is asked in the wrong partition is among them.
        | Refusal::CredentialsFailed { detail: _, sso: _ }
        | Refusal::Rejected { detail: _ }
        // A store's own code for a region that it doesn't take.
        | Refusal::Other { detail: _ }
        | Refusal::Unreachable {
            endpoint: None,
            bucket_in_host: _,
            detail: _,
        } => true,
        // It has its own.
        Refusal::BadRegion { asked: _, why: _ }
        | Refusal::NothingNamed
        | Refusal::NotAllowed { uri: _, signed: _ }
        | Refusal::NoCredentials { profile: _ }
        | Refusal::HelperFailed(_)
        | Refusal::Expired
        | Refusal::Unreachable {
            endpoint: Some(_),
            bucket_in_host: _,
            detail: _,
        }
        | Refusal::BadEndpoint(_)
        | Refusal::BadDelimiter
        | Refusal::BadName {
            bucket: _,
            detail: _,
        }
        | Refusal::NotInPath { bucket: _ }
        | Refusal::OtherEndpoint { was: _, now: _ }
        | Refusal::ListedElsewhere { was: _, now: _ }
        | Refusal::UnsignedList
        | Refusal::MayNotList => false,
    };
    let asked = refused.asked.as_deref()?;
    (could_help && asked.asked_in().is_some()).then_some(asked)
}

/// [`Asked::asked_in`] in `width`: a profile's name is cut first, then what said
/// the region goes, and the region is cut last.
fn region_words(asked: &Asked, fit: &dyn Fit, width: usize) -> String {
    let Asked { name, from } = asked;
    let with = |from: RegionFrom| {
        let name = name.clone();
        Asked { name, from }.asked_in().unwrap_or_default()
    };
    let whole = match from {
        RegionFrom::Profile(profile) => {
            let around = fit.width(&with(RegionFrom::Profile(String::new())));
            let least = characters(fit, LEAST_FOR_PROFILE);
            let left = width.saturating_sub(around).max(least);
            with(RegionFrom::Profile(middle_cut(profile, fit, left)))
        }
        RegionFrom::Said
        | RegionFrom::Row
        | RegionFrom::Listed
        | RegionFrom::AwsRegion
        | RegionFrom::AwsDefaultRegion
        | RegionFrom::Plain => with(from.clone()),
    };
    if fit.width(&whole) <= width {
        return whole;
    }
    const ASKED_IN: &str = "asked in ";
    let left = width.saturating_sub(fit.width(ASKED_IN));
    format!("{ASKED_IN}{}", middle_cut(name, fit, left))
}

/// A `detail` and after it the region, which together are at most `width`. The
/// detail is cut first.
fn detail_and_region(detail: &str, asked: &Asked, fit: &dyn Fit, width: usize) -> String {
    const BETWEEN: &str = " · ";
    let between = fit.width(BETWEEN);
    let least = fit.width(detail).min(characters(fit, LEAST_FOR_DETAIL));
    let region = region_words(asked, fit, width.saturating_sub(least + between));
    let left = width.saturating_sub(fit.width(&region) + between);
    format!("{}{BETWEEN}{region}", first_line(detail, fit, left))
}

/// What helps where credentials can't be loaded: the login first and whole if
/// they come of one. The `detail` is cut for it, and then the region, if that was
/// `found`.
fn credentials_words(
    detail: &str,
    sso: &SsoLogin,
    found: Option<&Asked>,
    fit: &dyn Fit,
    width: usize,
) -> String {
    const LOGIN: &str = "aws sso login";
    const BETWEEN: &str = " · ";
    // STS can refuse as the region is another partition's, and its own words
    // say more after it.
    let region_first = |asked| {
        let asked = capital(&region_words(asked, fit, width));
        format!("{asked}{BETWEEN}{detail}")
    };
    let profile = match (sso, found) {
        (SsoLogin::Yes { profile }, _) => profile,
        (SsoLogin::No, Some(asked)) => return region_first(asked),
        (SsoLogin::No, None) => return detail.to_owned(),
        (SsoLogin::Unknown, Some(asked)) => {
            let words = region_first(asked);
            let whole = format!("{words}{BETWEEN}With SSO, run `{LOGIN}` first");
            return if fit.width(&whole) <= width {
                whole
            } else {
                words
            };
        }
        (SsoLogin::Unknown, None) => return format!("With SSO, run `{LOGIN}` first. {detail}"),
    };
    let named = profile.as_deref().map(|profile| {
        let profile = shell_word(profile);
        format!("Run `{LOGIN} --profile {profile}` first")
    });
    let login = named
        .filter(|words| fit.width(words) <= width)
        .unwrap_or_else(|| format!("Run `{LOGIN}` first"));
    let left = width.saturating_sub(fit.width(&login) + fit.width(BETWEEN));
    let least = fit.width(detail).min(characters(fit, LEAST_FOR_DETAIL));
    let after = match found {
        Some(asked) => {
            let region = format!("asked in {}", asked.name);
            if least + fit.width(BETWEEN) + fit.width(&region) <= left {
                Some(detail_and_region(detail, asked, fit, left))
            } else {
                (fit.width(&region) <= left).then(|| region_words(asked, fit, left))
            }
        }
        None => (least <= left).then(|| first_line(detail, fit, left)),
    };
    match after {
        Some(after) => format!("{login}{BETWEEN}{after}"),
        None => login,
    }
}

/// `word` as a shell takes it.
fn shell_word(word: &str) -> String {
    let plain = |c: char| c.is_alphanumeric() || "-_.@/+=:,".contains(c);
    if !word.is_empty() && word.chars().all(plain) {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

/// With a capital, as the first word of a line.
fn capital(words: &str) -> String {
    let mut chars = words.chars();
    let first = chars.next().map(|first| first.to_ascii_uppercase());
    first.into_iter().chain(chars).collect()
}

/// What to do about a region that can't be one, by what says it.
fn bad_region_remedy(from: &RegionFrom, fit: &dyn Fit, width: usize) -> String {
    const OR_TYPE: &str = "correct that, or type one in Options (Tab)";
    match from {
        RegionFrom::Said | RegionFrom::Plain => {
            "Correct it in Options (Tab): us-east-1, eu-west-2".to_owned()
        }
        RegionFrom::Row => {
            "The search that was picked says it: type one in Options (Tab)".to_owned()
        }
        RegionFrom::Listed => "The buckets were listed in it: type one in Options (Tab)".to_owned(),
        RegionFrom::AwsRegion => format!("{AWS_REGION} says it: {OR_TYPE}"),
        RegionFrom::AwsDefaultRegion => format!("{AWS_DEFAULT_REGION} says it: {OR_TYPE}"),
        RegionFrom::Profile(profile) => {
            let words = |profile: &str| format!("~/.aws says it for “{profile}”: {OR_TYPE}");
            let left = width.saturating_sub(fit.width(&words("")));
            words(&middle_cut(profile, fit, left))
        }
    }
}

/// Where a picked row was, after what it `was_at` begins with, and what is used
/// now. Each is cut in its middle, so that a host that only begins like another one
/// shows its end.
fn other_endpoint(was_at: &str, was: &str, now: &str, fit: &dyn Fit, width: usize) -> String {
    let words = |was: &str, now: &str| format!("{was_at} {was}, and s3glob now uses {now}");
    let room = width.saturating_sub(fit.width(&words("", "")));
    // A short one leaves the other what it doesn't need.
    let half = room / 2;
    let of_was = room.saturating_sub(fit.width(now)).max(half);
    let was = middle_cut(was, fit, of_was);
    let now = middle_cut(now, fit, room.saturating_sub(fit.width(&was)));
    words(&was, &now)
}

/// Whether Enter can open the same text once something outside s3glob has changed.
/// Else it is the text, or how s3glob was started, that is wrong, or the text isn't
/// what was tried.
fn again_can_help(refused: &Refused) -> bool {
    match &refused.tried {
        Tried::Bucket(_) => {}
        Tried::Buckets => return false,
    }
    match &refused.why {
        Refusal::NothingNamed
        | Refusal::NoSuchBucket { .. }
        | Refusal::BadName { .. }
        | Refusal::WrongRegion
        | Refusal::BadEndpoint(_)
        | Refusal::BadRegion { .. }
        | Refusal::BadDelimiter
        | Refusal::NotInPath { .. }
        | Refusal::OtherEndpoint { .. }
        | Refusal::ListedElsewhere { .. }
        | Refusal::UnsignedList
        | Refusal::MayNotList => false,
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

/// The keys that do something now.
/// `the_words_fit_80_columns_and_name_keys_that_act` checks that each does.
pub fn start_hints(start: &Start) -> Vec<Hint> {
    const OPEN: Hint = Hint::acts(&[K::Enter], "Enter: open what you type");
    const NEXT: Hint = Hint::acts(&[K::Tab], "Tab: next");
    const CHANGE: Hint = Hint::acts(&[K::Left, K::Right], "←→: change");
    // A window's list of choices has these keys before the core does.
    const LIST: Hint = Hint::acts(&[K::Down, K::Enter], "↓ or Enter: open the list");
    const BACK: Hint = Hint::acts(&[K::Esc], "Esc: back");
    const Q_QUITS: Hint = Hint::acts(&[K::Q], "q quit");
    const CTRL_C: Hint = Hint::acts(&[K::CtrlC], "Ctrl-C quit");
    let (focus, list) = (start.focus(), start.list_at());
    // Where `q` is typed.
    let is_text = match focus {
        StartFocus::Box => true,
        StartFocus::Field(field) => field.text_box().is_some(),
        StartFocus::Button | StartFocus::SignIn | StartFocus::Options | StartFocus::List => false,
    };
    let quits = if is_text { CTRL_C } else { Q_QUITS };
    if start.help().is_some() {
        return help::HINTS.to_vec();
    }
    let again = match start.message() {
        Message::Connecting { .. } => {
            return vec![Hint::acts(&[K::Esc], "Esc: stop"), quits];
        }
        Message::Nothing | Message::TooLong => false,
        Message::Refused(refused) => again_can_help(refused),
    };
    let (down, down_or_click, row_opens) = match start.pane() {
        Pane::Buckets(_) => (
            "↓: buckets",
            "↓: buckets · click: open one",
            "Enter or click: open this bucket",
        ),
        Pane::None | Pane::Reading | Pane::Searches(_) | Pane::NotListed => (
            "↓: recent",
            "↓: recent · click: open one",
            "Enter or click: open this search",
        ),
    };
    let recent = (list != ListAt::NoRows).then_some(Hint::acts(&[K::Down], down));
    let hints = match focus {
        StartFocus::Box => {
            let remedy = start.remedy_kind();
            let open = if again {
                Hint::acts(&[K::Enter], "Enter: try again")
            } else {
                OPEN
            };
            // With the other hints it has no room in 80 columns, nor in a window
            // beside a remedy's.
            let clicks = !start.has_terminal() && remedy.is_none();
            let recent = recent.map(|recent| match clicks {
                true => Hint::acts(&[K::Down], down_or_click),
                false => recent,
            });
            let tab = match remedy {
                None | Some(Remedy::SignIn) => "Tab: sign in",
                Some(Remedy::Endpoint) => "Tab: endpoint",
                Some(Remedy::Region) => "Tab: region",
                Some(Remedy::BucketIn) => "Tab: bucket in",
                Some(Remedy::Delimiter) => "Tab: delimiter",
                Some(Remedy::UsePlace(place)) => match place.endpoint() {
                    Some(_) => "Tab: use that endpoint",
                    None => "Tab: use AWS",
                },
            };
            vec![
                Some(open),
                recent,
                Some(Hint::acts(&[K::Tab], tab)),
                Some(quits),
            ]
        }
        StartFocus::Button => vec![Some(OPEN), recent, Some(BACK), Some(quits)],
        StartFocus::SignIn => {
            let change = start.sign_in_changes().then_some(CHANGE);
            if start.has_terminal() {
                vec![change, Some(OPEN), recent, Some(BACK), Some(quits)]
            } else {
                vec![change, Some(LIST), Some(BACK), Some(quits)]
            }
        }
        StartFocus::Options if start.shows_fields() => {
            let hide = Hint::acts(&[K::Left, K::Enter], "← or Enter: hide the options");
            vec![Some(hide), Some(NEXT), recent, Some(BACK), Some(quits)]
        }
        StartFocus::Options => {
            let show = Hint::acts(&[K::Right, K::Enter], "→ or Enter: show the options");
            vec![Some(show), recent, Some(BACK), Some(quits)]
        }
        StartFocus::Field(field) if field.text_box().is_some() => {
            vec![Some(NEXT), Some(OPEN), recent, Some(BACK), Some(quits)]
        }
        StartFocus::Field(_) if start.has_terminal() => {
            // `q` has no room in 80 columns.
            vec![Some(CHANGE), Some(NEXT), Some(OPEN), recent, Some(BACK)]
        }
        StartFocus::Field(_) => {
            let back = Hint::acts(&[K::Esc, K::Q], "Esc: back · q quit");
            vec![Some(CHANGE), Some(NEXT), Some(LIST), Some(back)]
        }
        StartFocus::List => {
            const MOVES: Hint = Hint::acts(&[K::Up, K::Down, K::J, K::K], "↑↓ j k: move");
            let row = match list {
                ListAt::OffScreen => {
                    vec![Hint::acts(&[K::Enter, K::E], "Enter e: show selected row")]
                }
                ListAt::NoRows | ListAt::FirstRow | ListAt::Below => vec![
                    Hint::acts(&[K::Enter], row_opens),
                    Hint::acts(&[K::E], "e: edit"),
                ],
            };
            let row = row.into_iter().map(Some);
            let after = [Some(BACK), Some(quits)];
            [Some(MOVES)].into_iter().chain(row).chain(after).collect()
        }
    };
    hints.into_iter().flatten().collect()
}
