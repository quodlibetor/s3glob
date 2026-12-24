//! What a file holds, without downloading it (ARCHITECTURE.md § TUI § Previewing
//! a file).
//!
//! [`fetch`] reads the first bytes of one object and says what they are:
//! `kind` decides that, by the bytes alone. A text is a [`Passage`], whose rows are
//! safe to draw whatever is in it. [`refusal`] turns S3's answer into a
//! [`LookRefusal`], and [`refusal_words`] words it; [`found_words`] words the rest.

#[cfg(any(test, feature = "test-support"))]
pub mod fake;
mod kind;
mod passage;
#[cfg(test)]
mod tests;

use aws_sdk_s3::error::ProvideErrorMetadata as _;
use aws_sdk_s3::primitives::DateTime;
use humansize::{DECIMAL, SizeFormatter};

use self::kind::{Kind, kind, unpack};
use super::status::SEPARATOR;
use crate::bucket::{Bucket, Start, StartError};
use crate::object::S3Object;
use crate::retry;

pub use self::kind::Format;
pub use self::passage::{Passage, Place, Wrapped};

/// The most bytes that are read of an object, that become text or are unpacked,
/// and that come out of a gzip.
pub(crate) const LOOK_BYTES: usize = 64_000;

/// The most characters that are kept of what S3 says of a refusal.
const SAID_CHARS: usize = 1000;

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

impl Found {
    pub fn got(&self) -> &Got {
        &self.got
    }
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
#[cfg_attr(not(test), expect(dead_code, reason = "no app shows it yet"))]
pub(crate) async fn fetch(bucket: &Bucket, listed: &S3Object) -> Result<Found, LookRefusal> {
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
#[cfg_attr(not(test), expect(dead_code, reason = "no app shows it yet"))]
pub(crate) fn found_words(found: &Found) -> String {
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
