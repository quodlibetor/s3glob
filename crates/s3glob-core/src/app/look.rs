//! What a file holds, without downloading it (ARCHITECTURE.md § TUI § Previewing
//! a file).
//!
//! A [`Look`] is one open preview. Its run's one task is [`fetch`], which reads the
//! first bytes of one object and says what they are: `kind` decides that, by the
//! bytes alone. A text is a [`Passage`], whose rows are
//! safe to draw whatever is in it. [`refusal`] turns S3's answer into a
//! [`LookRefusal`], and [`refusal_words`] words it; [`heading`] and [`hints`] word the rest.

#[cfg(any(test, feature = "test-support"))]
pub mod fake;
mod kind;
mod passage;
#[cfg(test)]
mod tests;

use std::pin::Pin;
use std::task::{Context, Poll};

use aws_sdk_s3::error::ProvideErrorMetadata as _;
use aws_sdk_s3::primitives::DateTime;
use humansize::{DECIMAL, SizeFormatter};
use tokio::sync::oneshot;

use self::kind::{Kind, kind, unpack};
use super::input::{Hint, KeyClass};
use super::status::SEPARATOR;
use crate::bucket::{Bucket, Start, StartError};
use crate::object::S3Object;
use crate::retry;
use crate::run_control::{ErrorPolicy, Lost, RunControl};
use crate::spawn::spawn_until_cancelled;

pub use self::kind::Format;
pub use self::passage::{Passage, Place, TAB, Wrapped};

/// The most bytes that are read of an object, that become text or are unpacked,
/// and that come out of a gzip.
pub(crate) const LOOK_BYTES: usize = 64_000;

/// The most characters that are kept of what S3 says of a refusal.
const SAID_CHARS: usize = 1000;

/// What a fetch comes to.
pub(crate) type Looked = Result<Found, LookRefusal>;

/// An open preview, of the file that it was opened on whatever the lists do.
pub struct Look {
    key: String,
    /// As the listing had it. A common prefix has none.
    listed: Option<S3Object>,
    state: LookState,
}

enum LookState {
    Fetching(Work),
    Found(Found),
    Refused(LookRefusal),
}

/// The work of a preview that has no answer yet. Dropping it cancels the run.
struct Work {
    run: RunControl,
    /// Its sender is dropped unused only by a task that panicked, or was cancelled.
    answer: oneshot::Receiver<Looked>,
}

impl Drop for Work {
    fn drop(&mut self) {
        self.run.cancel();
    }
}

impl Look {
    /// A preview of `listed`, whose work begins now, and that work's run. Must be
    /// called inside a tokio runtime.
    pub(crate) fn start(bucket: &Bucket, listed: &S3Object) -> (Self, RunControl) {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (tell, answer) = oneshot::channel();
        let work = {
            let (bucket, listed) = (bucket.clone(), listed.clone());
            async move {
                // An error is that the preview is closed.
                let _ = tell.send(fetch(&bucket, &listed).await);
            }
        };
        // The preview says what is lost: nobody reads this run's end.
        let _task = spawn_until_cancelled(run.root_token(), Lost::Query, work);
        run.seal();
        let look = Look {
            key: listed.key.clone(),
            listed: Some(listed.clone()),
            state: LookState::Fetching(Work {
                run: run.clone(),
                answer,
            }),
        };
        (look, run)
    }

    /// One of a common prefix, which only says so.
    pub(crate) fn of_prefix(prefix: &str) -> Self {
        Look {
            key: prefix.to_owned(),
            listed: None,
            state: LookState::Refused(LookRefusal::Prefix),
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn is_fetching(&self) -> bool {
        matches!(self.state, LookState::Fetching(_))
    }

    /// The text, once there is one.
    pub fn passage(&self) -> Option<&Passage> {
        match &self.state {
            LookState::Found(Found {
                got: Got::Text { passage, .. },
                ..
            }) => Some(passage),
            LookState::Found(_) | LookState::Fetching(_) | LookState::Refused(_) => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn got(&self) -> Option<&Got> {
        match &self.state {
            LookState::Found(found) => Some(&found.got),
            LookState::Fetching(_) | LookState::Refused(_) => None,
        }
    }

    pub fn refusal(&self) -> Option<&LookRefusal> {
        match &self.state {
            LookState::Refused(refusal) => Some(refusal),
            LookState::Fetching(_) | LookState::Found(_) => None,
        }
    }

    /// The answer, once it is there. Pending when none is waited for.
    pub(crate) fn poll_answer(&mut self, cx: &mut Context<'_>) -> Poll<Looked> {
        match &mut self.state {
            LookState::Fetching(work) => Pin::new(&mut work.answer)
                .poll(cx)
                .map(|looked| looked.unwrap_or(Err(LookRefusal::Lost))),
            LookState::Found(_) | LookState::Refused(_) => Poll::Pending,
        }
    }

    /// Rows V6 and V7. Nothing, if no answer is waited for.
    pub(crate) fn arrive(&mut self, looked: Looked) {
        if self.is_fetching() {
            self.state = match looked {
                Ok(found) => LookState::Found(found),
                Err(refusal) => LookState::Refused(refusal),
            };
        }
    }
}

/// What an open preview says of the file above what it holds. Of a common prefix,
/// nothing.
pub fn heading(look: &Look) -> Option<String> {
    let listed = look.listed.as_ref();
    let as_listed = listed.map(|listed| size_and_date(listed_size(listed), listed.last_modified));
    match &look.state {
        LookState::Fetching(_) => as_listed.map(|words| format!("{words}{SEPARATOR}reading")),
        LookState::Found(found) => Some(found_words(found)),
        LookState::Refused(_) => as_listed,
    }
}

/// The key hints while a preview is open.
pub(crate) fn hints(look: &Look) -> &'static [Hint] {
    use KeyClass as K;
    const SCROLL: Hint = Hint::acts(
        &[K::Up, K::Down, K::PageUp, K::PageDown],
        "↑↓ PgUp PgDn: scroll",
    );
    const BACK: Hint = Hint::acts(&[K::Esc], "Esc: back");
    if look.is_fetching() {
        const { &[Hint::acts(&[K::Esc], "Esc: stop")] }
    } else if look.passage().is_some() {
        const { &[SCROLL, BACK] }
    } else {
        const { &[BACK] }
    }
}

/// What was found, all of it from one answer: so of one version of the object.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    /// The whole object's.
    pub(crate) size: u64,
    pub(crate) modified: DateTime,
    /// It is another version than was listed.
    pub(crate) changed: bool,
    pub(crate) got: Got,
}

/// What the object is.
#[derive(Debug, Clone, PartialEq)]
pub enum Got {
    Empty,
    Text {
        passage: Passage,
        /// It is what a gzip holds.
        unpacked: bool,
        extent: Extent,
    },
    PictureNotShown(Format, NotShown),
    NotText(NotText),
}

/// How much of a text there is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Extent {
    Whole,
    Beginning,
    /// A gzip that is broken: what came out before that.
    Damaged,
}

/// Why an image isn't one here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotShown {
    /// The app shows none.
    NoImagesHere,
}

/// What an object is that is neither a text nor an image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotText {
    Binary,
    /// One with no text in it, as far as it was unpacked.
    Gzip,
    /// Its name.
    Other(&'static str),
}

/// Why nothing of an object can be shown. What S3 said is with the reasons that
/// come from it: it has not been made safe to draw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookRefusal {
    /// It is no object.
    Prefix,
    NotAllowed(String),
    Archived {
        restoring: bool,
        said: String,
    },
    /// It is encrypted with a key that only its owner has.
    CustomerKey(String),
    Gone(String),
    Failed(String),
    /// The task that read it panicked.
    Lost,
}

impl LookRefusal {
    /// What S3 said, or the network.
    pub fn said(&self) -> Option<&str> {
        match self {
            LookRefusal::NotAllowed(said)
            | LookRefusal::Archived { restoring: _, said }
            | LookRefusal::CustomerKey(said)
            | LookRefusal::Gone(said)
            | LookRefusal::Failed(said) => Some(said),
            LookRefusal::Prefix | LookRefusal::Lost => None,
        }
    }
}

/// Read the start of `listed`'s object, as it is now, and say what it is.
async fn fetch(bucket: &Bucket, listed: &S3Object) -> Looked {
    match bucket.read_start(&listed.key, LOOK_BYTES).await {
        Ok(start) => Ok(found(start, listed)),
        Err(e) if has_no_first_byte(&e) => Ok(Found {
            size: 0,
            modified: listed.last_modified,
            changed: listed.size != 0,
            got: Got::Empty,
        }),
        Err(e) => Err(refusal(&e, listed)),
    }
}

fn found(start: Start, listed: &S3Object) -> Found {
    let Start {
        bytes,
        size,
        more,
        modified,
        etag,
    } = start;
    Found {
        size: size.unwrap_or_else(|| listed_size(listed)),
        modified: modified.unwrap_or(listed.last_modified),
        changed: etag
            .zip(listed.etag.as_ref())
            .is_some_and(|(is, was)| is != *was),
        got: got(&bytes, more),
    }
}

/// `more` says that the object goes on after `bytes`.
fn got(bytes: &[u8], more: bool) -> Got {
    match kind(bytes) {
        Kind::Empty => Got::Empty,
        Kind::Image(format) => Got::PictureNotShown(format, NotShown::NoImagesHere),
        Kind::Gzip => unpacked(bytes, more),
        Kind::Other(name) => Got::NotText(NotText::Other(name)),
        Kind::Binary => Got::NotText(NotText::Binary),
        Kind::Text => Got::Text {
            passage: Passage::new(bytes, more),
            unpacked: false,
            extent: if more || bytes.len() > LOOK_BYTES {
                Extent::Beginning
            } else {
                Extent::Whole
            },
        },
    }
}

/// What the gzip holds that begins with `bytes`, when that is text. A gzip in a
/// gzip isn't opened.
fn unpacked(bytes: &[u8], more: bool) -> Got {
    let (out, extent) = unpack(bytes, more);
    let is_text = match (kind(&out), extent) {
        (Kind::Text, _) | (Kind::Empty, Extent::Whole) => true,
        (Kind::Empty, Extent::Beginning | Extent::Damaged)
        | (Kind::Image(_) | Kind::Gzip | Kind::Other(_) | Kind::Binary, _) => false,
    };
    if !is_text {
        return Got::NotText(NotText::Gzip);
    }
    Got::Text {
        passage: Passage::new(&out, extent != Extent::Whole),
        unpacked: true,
        extent,
    }
}

fn listed_size(listed: &S3Object) -> u64 {
    u64::try_from(listed.size).unwrap_or(0)
}

/// Whether the answer is that the object has no first byte: it is empty.
fn has_no_first_byte(e: &StartError) -> bool {
    let (code, status) = answer(e);
    code == Some("InvalidRange") || status == Some(416)
}

/// S3's code, if it gave one, and its answer's status.
fn answer(e: &StartError) -> (Option<&str>, Option<u16>) {
    match e {
        StartError::Refused(e) => {
            let e = e.sdk_error();
            let status = e.raw_response().map(|raw| raw.status().as_u16());
            (e.code(), status)
        }
        StartError::BrokeOff(_) => (None, None),
    }
}

/// Why `listed`'s object can't be read: the one decider.
fn refusal(e: &StartError, listed: &S3Object) -> LookRefusal {
    let (said, message) = match e {
        StartError::Refused(e) => (e.brief(), e.sdk_error().message()),
        StartError::BrokeOff(e) => {
            if let Some(silence) = retry::silence(&**e) {
                return LookRefusal::Failed(silence.to_string());
            }
            let mut innermost: &dyn std::error::Error = &**e;
            while let Some(source) = innermost.source() {
                innermost = source;
            }
            (innermost.to_string(), None)
        }
    };
    let said = cut(&said);
    // S3 has written it with and without the hyphen.
    let message = cut(message.unwrap_or_default());
    let message = message.to_lowercase().replace('-', " ");
    match answer(e) {
        (Some("InvalidObjectState"), _) => LookRefusal::Archived {
            restoring: listed
                .restore_status
                .as_ref()
                .is_some_and(|status| status.in_progress),
            said,
        },
        (Some("InvalidRequest"), _) if message.contains("server side encryption") => {
            LookRefusal::CustomerKey(said)
        }
        (Some("AccessDenied"), _) | (None, Some(403)) => LookRefusal::NotAllowed(said),
        (Some("NoSuchKey"), _) | (_, Some(404)) => LookRefusal::Gone(said),
        _ => LookRefusal::Failed(said),
    }
}

/// The first [`SAID_CHARS`] characters of what a server says, with a mark if that isn't all.
fn cut(said: &str) -> String {
    match said.char_indices().nth(SAID_CHARS) {
        Some((end, _)) => format!("{}…", &said[..end]),
        None => said.to_owned(),
    }
}

pub fn refusal_words(refusal: &LookRefusal) -> &'static str {
    match refusal {
        LookRefusal::Prefix => "a prefix, not a file · Esc, then Tab: list what is under it",
        LookRefusal::NotAllowed(_) => {
            "not allowed to read it: this sign-in may list the bucket, but may not get this file"
        }
        LookRefusal::Archived {
            restoring: false, ..
        } => "archived: it has to be restored before anything can read it",
        LookRefusal::Archived {
            restoring: true, ..
        } => "archived: it is being restored; try again later",
        LookRefusal::CustomerKey(_) => {
            "encrypted with a key that its owner sends along, which s3glob can't"
        }
        LookRefusal::Gone(_) => "gone: it has been deleted since it was listed",
        LookRefusal::Failed(_) => "couldn't read it",
        LookRefusal::Lost => "s3glob failed while reading it",
    }
}

/// What is said of a file above what it holds: its size, its date and what it is.
fn found_words(found: &Found) -> String {
    let Found {
        size,
        modified,
        changed,
        got,
    } = found;
    let mut parts = vec![size_and_date(*size, *modified)];
    match got {
        Got::Empty => parts.push("empty".to_owned()),
        Got::Text {
            passage,
            unpacked,
            extent,
        } => {
            if *unpacked {
                parts.push("gzip, unpacked".to_owned());
            }
            match extent {
                Extent::Whole if passage.is_empty() => parts.push("empty".to_owned()),
                Extent::Whole => {}
                Extent::Beginning => {
                    let most = SizeFormatter::new(LOOK_BYTES, DECIMAL);
                    parts.push(format!("only the first {most}"));
                }
                Extent::Damaged => parts.push("damaged: only what could be unpacked".to_owned()),
            }
        }
        Got::PictureNotShown(format, why) => {
            let why = match why {
                NotShown::NoImagesHere => "only the window shows images",
            };
            parts.push(format!("a {} image: {why}", format.name()));
        }
        Got::NotText(what) => parts.push(
            match what {
                NotText::Binary => "not text",
                NotText::Gzip => "gzip",
                NotText::Other(name) => name,
            }
            .to_owned(),
        ),
    }
    if *changed {
        parts.push("changed since it was listed".to_owned());
    }
    parts.join(SEPARATOR)
}

fn size_and_date(size: u64, modified: DateTime) -> String {
    format!("{}{SEPARATOR}{modified}", SizeFormatter::new(size, DECIMAL))
}
