//! What a file holds, without downloading it (ARCHITECTURE.md § TUI § Previewing
//! a file).
//!
//! A [`Look`] is one open preview. Its run's one task is [`fetch`], which reads the
//! first bytes of one object and says what they are: `kind` decides that, by the
//! bytes alone. A text is a [`Passage`], whose rows are
//! safe to draw whatever is in it. An image is a [`Picture`], which the app's own
//! [`Decode`] makes. [`refusal`] turns S3's answer into a
//! [`LookRefusal`], and [`refusal_words`] words it; [`heading`] and [`hints`] word the rest.

#[cfg(any(test, feature = "test-support"))]
pub mod fake;
mod kind;
mod passage;
#[cfg(test)]
mod tests;

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use aws_sdk_s3::error::ProvideErrorMetadata as _;
use aws_sdk_s3::primitives::DateTime;
use humansize::{DECIMAL, SizeFormatter};
use tokio::sync::{Semaphore, oneshot};

use self::kind::{Kind, kind, unpack};
use super::input::{Hint, KeyClass};
use super::status::SEPARATOR;
use crate::bucket::{Bucket, Start, StartError};
use crate::object::S3Object;
use crate::retry;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunToken};
use crate::spawn::{run_blocking, spawn_until_cancelled};

pub use self::kind::Format;
pub use self::passage::{Passage, Place, TAB, Wrapped};

/// The most bytes that are read of an object, that become text or are unpacked,
/// and that come out of a gzip.
pub(crate) const LOOK_BYTES: usize = 64_000;

/// The most bytes that are read of an image. A larger one is only described.
pub(crate) const PICTURE_BYTES: usize = 16_000_000;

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
    pub(crate) fn start(
        bucket: &Bucket,
        listed: &S3Object,
        images: Option<&Images>,
    ) -> (Self, RunControl) {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (tell, answer) = oneshot::channel();
        let work = {
            let (bucket, listed) = (bucket.clone(), listed.clone());
            let (images, token) = (images.cloned(), run.root_token().clone());
            async move {
                let looked = fetch(&bucket, &listed, images.as_ref(), &token).await;
                // An error is that the preview is closed.
                let _ = tell.send(looked);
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

    /// The image, once there is one.
    pub fn picture(&self) -> Option<&Arc<Picture>> {
        match &self.state {
            LookState::Found(Found {
                got: Got::Picture(_, picture),
                ..
            }) => Some(picture),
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
    Picture(Format, Arc<Picture>),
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
    /// Its file is: more than [`PICTURE_BYTES`].
    TooLarge,
    /// It says that it has this many.
    TooManyPixels { width: u32, height: u32 },
    /// Not all of it is there, or it is no image that can be decoded.
    Broken,
}

/// An image, as the app that decoded it draws it.
#[derive(PartialEq, Eq)]
pub struct Picture {
    pub width: u32,
    pub height: u32,
    /// Row by row, in the app's own order of colours.
    pub pixels: Vec<u8>,
}

impl fmt::Debug for Picture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Picture {
            width,
            height,
            pixels: _,
        } = self;
        write!(f, "Picture({width}x{height})")
    }
}

/// Makes a picture of an image's bytes, or says why it doesn't. The bytes are
/// whatever somebody put in the bucket: it must bound the time and the memory
/// that they cost. It may block, and may panic.
pub type Decode = Arc<dyn Fn(Format, &[u8]) -> Result<Picture, NotShown> + Send + Sync>;

/// What an app that shows images has for them. Its clones share the permit.
#[derive(Clone)]
pub(crate) struct Images {
    decode: Decode,
    /// Of the one decode at a time.
    permit: Arc<Semaphore>,
}

impl Images {
    pub(crate) fn new(decode: Decode) -> Self {
        Images {
            decode,
            permit: Arc::new(Semaphore::new(1)),
        }
    }

    /// Decode `bytes`, once no other decode runs.
    async fn picture(&self, format: Format, bytes: Vec<u8>, token: &RunToken) -> Got {
        // It is never closed, so there always is one.
        let permit = Arc::clone(&self.permit).acquire_owned().await.ok();
        let decode = Arc::clone(&self.decode);
        let work = move || {
            // For as long as it runs, though its preview be closed.
            let _permit = permit;
            decode(format, &bytes)
        };
        match run_blocking(token, Lost::Query, work).await {
            Ok(picture) => Got::Picture(format, Arc::new(picture)),
            Err(why) => Got::PictureNotShown(format, why),
        }
    }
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

/// Read the start of `listed`'s object, as it is now, and say what it is. An image
/// that an app shows is read again, whole: what is found is of one answer.
async fn fetch(
    bucket: &Bucket,
    listed: &S3Object,
    images: Option<&Images>,
    token: &RunToken,
) -> Looked {
    let Some(mut start) = read(bucket, listed, LOOK_BYTES).await? else {
        return Ok(empty(listed));
    };
    if images.is_some() && start.more && is_image(&start) && !is_too_large(&start) {
        match read(bucket, listed, PICTURE_BYTES).await? {
            Some(all) => start = all,
            None => return Ok(empty(listed)),
        }
    }
    let Start {
        bytes,
        size,
        more: _,
        modified,
        etag,
    } = &start;
    Ok(Found {
        size: size.unwrap_or_else(|| listed_size(listed)),
        modified: modified.unwrap_or(listed.last_modified),
        changed: (etag.as_ref())
            .zip(listed.etag.as_ref())
            .is_some_and(|(is, was)| is != was),
        got: match (kind(bytes), images) {
            // It says that it is, or as much as is read of one is here.
            (Kind::Image(format), Some(_)) if start.more => {
                Got::PictureNotShown(format, NotShown::TooLarge)
            }
            (Kind::Image(format), Some(images)) => images.picture(format, start.bytes, token).await,
            (kind, _) => got(kind, bytes, start.more),
        },
    })
}

/// The start of `listed`'s object. `None` is that it is empty.
async fn read(
    bucket: &Bucket,
    listed: &S3Object,
    most: usize,
) -> Result<Option<Start>, LookRefusal> {
    match bucket.read_start(&listed.key, most).await {
        Ok(start) => Ok(Some(start)),
        Err(e) if has_no_first_byte(&e) => Ok(None),
        Err(e) => Err(refusal(&e, listed)),
    }
}

fn empty(listed: &S3Object) -> Found {
    Found {
        size: 0,
        modified: listed.last_modified,
        changed: listed.size != 0,
        got: Got::Empty,
    }
}

fn is_image(start: &Start) -> bool {
    matches!(kind(&start.bytes), Kind::Image(_))
}

/// Whether the object says that it is more than is read of an image.
fn is_too_large(start: &Start) -> bool {
    start.size.is_some_and(|size| size > PICTURE_BYTES as u64)
}

/// What the `kind` that begins with `bytes` is, in an app that shows no images.
/// `more` says that the object goes on after them.
fn got(kind: Kind, bytes: &[u8], more: bool) -> Got {
    match kind {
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
        Got::Picture(format, _) => parts.push(format!("a {} image", format.name())),
        Got::PictureNotShown(format, why) => {
            let why = match why {
                NotShown::NoImagesHere => "only the window shows images".to_owned(),
                NotShown::TooLarge => {
                    format!("larger than {}", SizeFormatter::new(PICTURE_BYTES, DECIMAL))
                }
                NotShown::TooManyPixels { width, height } => {
                    format!("too large to decode: {width} × {height} pixels")
                }
                NotShown::Broken => "it can't be decoded".to_owned(),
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
