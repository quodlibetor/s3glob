//! What a file holds, without downloading it (ARCHITECTURE.md § TUI § Previewing
//! a file).
//!
//! A [`Look`] is one open preview. Its run's one task is `fetch`, which reads the
//! first bytes of one object and says what they are: `kind` decides that, by the
//! bytes alone. A text is a [`Passage`], whose rows are
//! safe to draw whatever is in it. An image is a [`Picture`], which the app's own
//! [`Decode`] makes. What is in an archive is [`Entries`], which `zip` and `tar` list.
//! [`refusal`] turns S3's answer into a
//! [`LookRefusal`], and [`refusal_words`] words it; [`heading`] and [`hints`] word the rest.
//!
//! [`offers`] says what can be done where a limit cut something off. Reading on is
//! [`Look::read_on`], and only of the version that shows.

mod entries;
#[cfg(any(test, feature = "test-support"))]
pub mod fake;
mod fetch;
mod kind;
mod passage;
mod tar;
#[cfg(test)]
mod tests;
mod zip;

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use aws_sdk_s3::error::ProvideErrorMetadata as _;
use aws_sdk_s3::primitives::DateTime;
use humansize::{DECIMAL, SizeFormatter};
use num_format::{Locale, ToFormattedString as _};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::Instant;

use self::fetch::{Source, Teller, Wanted, fetch, read_on};
use self::tar::TarKind;
use super::driver::DOUBLE_CLICK;
use super::input::{Hint, KeyClass};
use super::marks::Mark;
use super::status::SEPARATOR;
use crate::bucket::{Bucket, StartError};
use crate::object::S3Object;
use crate::retry;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunToken};
use crate::spawn::{run_blocking, spawn_until_cancelled};

pub use self::entries::{Entries, Row};
pub use self::kind::Format;
pub use self::passage::{Passage, Place, TAB, Wrapped};

/// The most bytes that are read of an object, that become text or are unpacked,
/// and that come out of a gzip.
pub(crate) const LOOK_BYTES: usize = 64_000;

/// The most bytes that are read of an image. A larger one is only described.
pub(crate) const PICTURE_BYTES: usize = 16_000_000;

/// The most bytes that are read of a tar, or of a zip's index.
pub(crate) const LIST_BYTES: u64 = 16_000_000;

/// The most bytes that are read of a zip's index when more of it was asked for.
const INDEX_BYTES: u64 = 250_000_000;

/// The most pixels of an image that are decoded, and the most bytes that they take then.
const PICTURE_PIXELS: u64 = 50_000_000;
const PICTURE_DECODED: u64 = 256_000_000;

/// The same three of an image that was asked for past those: the largest photograph that
/// a phone takes has 16,320 x 12,240 pixels.
const ASKED_BYTES: u64 = 256_000_000;
const ASKED_PIXELS: u64 = 200_000_000;
const ASKED_DECODED: u64 = 1_000_000_000;

/// For how long after the end of what was asked for nothing closes the preview: what is
/// pressed then may be meant to stop it, or be the first repeat of the Esc that did.
const STOPPED_GAP: Duration = Duration::from_millis(800);

/// The most entries that a list has.
const ENTRIES: usize = 1_000_000;

/// The most bytes that all names of a list have.
const NAMES_BYTES: usize = 100_000_000;

/// What a preview may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The bytes read of a zip's index, and of a tar that nobody asked for.
    list: u64,
    entries: usize,
    names: usize,
    /// The pixels of an image that is decoded, and the bytes they take.
    pub pixels: u64,
    pub decoded: u64,
}

impl Limits {
    /// Those of what nobody asked for by name.
    pub const fn unasked() -> Self {
        Limits {
            list: LIST_BYTES,
            entries: ENTRIES,
            names: NAMES_BYTES,
            pixels: PICTURE_PIXELS,
            decoded: PICTURE_DECODED,
        }
    }

    /// Those of what somebody did ask for.
    pub const fn asked() -> Self {
        Limits {
            list: INDEX_BYTES,
            entries: ENTRIES,
            names: NAMES_BYTES,
            pixels: ASKED_PIXELS,
            decoded: ASKED_DECODED,
        }
    }
}

/// The most characters that are kept of what S3 says of a refusal.
const SAID_CHARS: usize = 1000;

/// What the work of a preview says.
#[derive(Debug, PartialEq)]
pub(crate) enum Looked {
    First(First),
    More(More),
}

/// What an object is, which is said once.
#[derive(Debug, PartialEq)]
pub(crate) enum First {
    Found(Found),
    /// An archive whose list grows.
    GoesOn(Found, Growing),
    Refused(LookRefusal),
}

/// Where the rest of a list comes from.
#[derive(Debug)]
pub(crate) struct Growing(mpsc::Receiver<More>);

/// No two are the same.
impl PartialEq for Growing {
    fn eq(&self, _: &Self) -> bool {
        false
    }
}

/// What is said while a list is read, or what was asked for.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum More {
    /// `entries` come after those that show, and `read` bytes were read.
    Part {
        entries: Entries,
        read: u64,
    },
    Ended(Ended),
    /// What came of an image that was asked for.
    Picture(Result<Arc<Picture>, NotShown>),
    Refused(LookRefusal),
}

/// An open preview, of the file that it was opened on whatever the lists do.
pub struct Look {
    key: String,
    /// As the listing had it, and how it was found. A common prefix has none.
    listed: Option<Mark>,
    state: LookState,
    /// When it last came to its state: what is offered changes only then.
    since: Instant,
    /// Whether the last press on what reads on came [`DOUBLE_CLICK`] or more after that.
    /// One before may be the rest of another click.
    pressed_late: bool,
    /// When what was asked for last came to its end, whatever ended it.
    asked_ended: Option<Instant>,
    /// Whether text was typed while what was asked for was read: [`DownloadBy::Click`].
    typed_over: bool,
}

enum LookState {
    Fetching {
        run: Run,
        /// Its sender is dropped unused only by a task that panicked, or was cancelled.
        first: oneshot::Receiver<First>,
    },
    Reading(Reading),
    Found(Found),
    Refused(LookRefusal),
}

/// A list that grows, or what was asked for on its way.
struct Reading {
    /// Only so that it ends with this.
    _run: Run,
    /// Its sender says how it ended before it is dropped, as that of a `First`.
    more: mpsc::Receiver<More>,
    by: By,
    shown: Found,
    /// How many bytes were read. Of a list that was asked for the first are those that
    /// it shows already.
    read: u64,
}

/// Who began to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum By {
    /// The preview, as it opened.
    Itself,
    /// Somebody, past a limit.
    Asked,
}

/// The work of a preview that goes on. Dropping it cancels the run.
struct Run(RunControl);

impl Drop for Run {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl Look {
    /// A preview of `listed`, whose work begins now, and that work's run. Must be
    /// called inside a tokio runtime.
    pub(crate) fn start(
        bucket: &Bucket,
        listed: Mark,
        images: Option<&Images>,
    ) -> (Self, RunControl) {
        Self::start_in(bucket, listed, images, Limits::unasked())
    }

    fn start_in(
        bucket: &Bucket,
        listed: Mark,
        images: Option<&Images>,
        limits: Limits,
    ) -> (Self, RunControl) {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (tell, first) = oneshot::channel();
        let work = {
            let (bucket, listed) = (bucket.clone(), listed.object.clone());
            let (images, token) = (images.cloned(), run.root_token().clone());
            async move {
                let source = Source {
                    bucket: &bucket,
                    listed: &listed,
                    token: &token,
                    limits,
                };
                fetch(&source, images.as_ref(), Teller::new(tell)).await;
            }
        };
        // The preview says what is lost: nobody reads this run's end.
        let _task = spawn_until_cancelled(run.root_token(), Lost::Query, work);
        run.seal();
        let state = LookState::Fetching {
            run: Run(run.clone()),
            first,
        };
        (
            Look::new(listed.object.key.clone(), Some(listed), state),
            run,
        )
    }

    fn new(key: String, listed: Option<Mark>, state: LookState) -> Self {
        Look {
            key,
            listed,
            state,
            since: Instant::now(),
            pressed_late: false,
            asked_ended: None,
            typed_over: false,
        }
    }

    /// One of a common prefix, which only says so.
    pub(crate) fn of_prefix(prefix: &str) -> Self {
        let state = LookState::Refused(LookRefusal::Prefix);
        Look::new(prefix.to_owned(), None, state)
    }

    /// Row V22: read what is offered, whose work begins now, and give that work's run.
    /// `None` if nothing is offered. Must be called inside a tokio runtime.
    pub(crate) fn read_on(
        &mut self,
        bucket: &Bucket,
        images: Option<&Images>,
    ) -> Option<RunControl> {
        self.read_on_in(bucket, images, Limits::asked())
    }

    fn read_on_in(
        &mut self,
        bucket: &Bucket,
        images: Option<&Images>,
        limits: Limits,
    ) -> Option<RunControl> {
        offers(self).read_on?;
        let listed = self.listed.as_ref()?.object.clone();
        let LookState::Found(found) = &self.state else {
            return None;
        };
        let wanted = match &found.got {
            Got::Archive { of, entries, .. } => Wanted::List {
                of: *of,
                shown: entries.len(),
            },
            Got::PictureNotShown(format, _) => Wanted::Picture(*format, images?.clone()),
            Got::Empty
            | Got::Text { .. }
            | Got::Picture(..)
            | Got::NotListed(_)
            | Got::NotText(_) => return None,
        };
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (tell, more) = mpsc::channel(1);
        let work = {
            let (bucket, token) = (bucket.clone(), run.root_token().clone());
            let version = found.version.clone();
            async move {
                let source = Source {
                    bucket: &bucket,
                    listed: &listed,
                    token: &token,
                    limits,
                };
                read_on(&source, &version, wanted, Teller::asked(tell)).await;
            }
        };
        // As in `start`.
        let _task = spawn_until_cancelled(run.root_token(), Lost::Query, work);
        run.seal();
        let LookState::Found(mut shown) = self.take() else {
            return None;
        };
        shown.stuck = None;
        self.state = LookState::Reading(Reading {
            _run: Run(run.clone()),
            more,
            by: By::Asked,
            shown,
            read: 0,
        });
        self.changed(false);
        Some(run)
    }

    /// The state, for another to be put in its place.
    fn take(&mut self) -> LookState {
        std::mem::replace(&mut self.state, LookState::Refused(LookRefusal::Lost))
    }

    /// The state is another now, and what is offered with it. `was_asked` is what
    /// [`Self::is_asked`] said of the one before.
    fn changed(&mut self, was_asked: bool) {
        self.since = Instant::now();
        self.pressed_late = false;
        if was_asked {
            self.asked_ended = Some(self.since);
        }
    }

    /// Rows V8, V21 and V24: what Esc and a click on Close do. Whether they close the
    /// preview.
    pub(crate) fn close(&mut self) -> bool {
        if !self.is_asked() {
            return self.may_close();
        }
        self.state = match self.take() {
            LookState::Reading(reading) => LookState::Found(reading.shown.left(Ended::Stopped)),
            state => state,
        };
        self.changed(true);
        false
    }

    /// Whether Esc and a click on Close may be meant for the preview: not just after what
    /// was asked for has ended.
    fn may_close(&self) -> bool {
        (self.asked_ended).is_none_or(|ended| ended.elapsed() >= STOPPED_GAP)
    }

    /// What was asked for is being read: Esc stops it.
    pub fn is_asked(&self) -> bool {
        matches!(&self.state, LookState::Reading(reading) if reading.by == By::Asked)
    }

    /// Row V28: a character that is no command came, and goes nowhere.
    pub(super) fn type_over(&mut self) {
        self.typed_over = true;
    }

    /// The left button went down on what reads on.
    pub(crate) fn press(&mut self) {
        self.pressed_late = self.since.elapsed() >= DOUBLE_CLICK;
    }

    /// Whether a click on what reads on does so.
    pub(crate) fn pressed_late(&self) -> bool {
        self.pressed_late
    }

    /// The file, as it was listed when the preview opened.
    pub(crate) fn listed(&self) -> Option<&Mark> {
        self.listed.as_ref()
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    /// Nothing is known of it yet.
    pub fn is_fetching(&self) -> bool {
        matches!(self.state, LookState::Fetching { .. })
    }

    /// What was found, or as much of it as there is.
    fn found(&self) -> Option<&Found> {
        match &self.state {
            LookState::Found(found) => Some(found),
            LookState::Reading(reading) => Some(&reading.shown),
            LookState::Fetching { .. } | LookState::Refused(_) => None,
        }
    }

    /// The text, once there is one.
    pub fn passage(&self) -> Option<&Passage> {
        match &self.found()?.got {
            Got::Text { passage, .. } => Some(passage),
            _ => None,
        }
    }

    /// The image, once there is one.
    pub fn picture(&self) -> Option<&Arc<Picture>> {
        match &self.found()?.got {
            Got::Picture(_, picture) => Some(picture),
            _ => None,
        }
    }

    /// What is in an archive, as far as it was read.
    pub fn entries(&self) -> Option<&Entries> {
        match &self.found()?.got {
            Got::Archive { entries, .. } => Some(entries),
            _ => None,
        }
    }

    /// Whether what shows can be longer than the room: a text or a list.
    pub(crate) fn scrolls(&self) -> bool {
        self.passage().is_some() || self.entries().is_some()
    }

    #[cfg(test)]
    pub(crate) fn got(&self) -> Option<&Got> {
        self.found().map(|found| &found.got)
    }

    /// Why nothing of it shows.
    pub fn refusal(&self) -> Option<&LookRefusal> {
        match &self.state {
            LookState::Refused(refusal) => Some(refusal),
            LookState::Fetching { .. } | LookState::Reading(_) | LookState::Found(_) => None,
        }
    }

    /// What else is said, each on lines of its own: why it can't be shown, or why no more
    /// of it. A server's words are among them, so they have to be made safe to draw.
    pub fn trouble(&self) -> Trouble<'_> {
        let stuck = || self.found()?.stuck.as_ref();
        let Some(why) = self.refusal().or_else(stuck) else {
            return Trouble::default();
        };
        let broke_off = matches!(
            self.found().map(|found| &found.got),
            Some(Got::Archive {
                ended: Some(Ended::BrokeOff),
                ..
            })
        );
        let is_said = broke_off && matches!(why, LookRefusal::Failed(_));
        Trouble {
            // The heading of a list says as much.
            words: (!is_said).then(|| refusal_words(why)),
            said: why.said(),
        }
    }

    /// What its work says next. Pending when none is waited for.
    pub(crate) fn poll_answer(&mut self, cx: &mut Context<'_>) -> Poll<Looked> {
        match &mut self.state {
            LookState::Fetching { run: _, first } => Pin::new(first)
                .poll(cx)
                .map(|first| Looked::First(first.unwrap_or(First::Refused(LookRefusal::Lost)))),
            LookState::Reading(reading) => reading
                .more
                .poll_recv(cx)
                .map(|more| Looked::More(more.unwrap_or(More::Refused(LookRefusal::Lost)))),
            LookState::Found(_) | LookState::Refused(_) => Poll::Pending,
        }
    }

    /// Rows V6 to V7 and V18 to V20. Nothing, if no such answer is waited for.
    pub(crate) fn arrive(&mut self, looked: Looked) {
        let was_asked = self.is_asked();
        self.state = match (self.take(), looked) {
            (LookState::Fetching { run, first: _ }, Looked::First(first)) => match first {
                First::Found(found) => LookState::Found(found),
                First::GoesOn(shown, Growing(more)) => LookState::Reading(Reading {
                    _run: run,
                    more,
                    by: By::Itself,
                    read: shown.read(),
                    shown,
                }),
                First::Refused(refusal) => LookState::Refused(refusal),
            },
            (LookState::Reading(mut reading), Looked::More(more)) => match more {
                More::Part { entries, read } => {
                    reading.shown.grow(entries, read);
                    reading.read = read;
                    self.state = LookState::Reading(reading);
                    return;
                }
                More::Ended(how) => {
                    let mut shown = reading.shown;
                    if let Got::Archive { ended, .. } = &mut shown.got {
                        *ended = Some(how);
                    }
                    shown.asked = was_asked;
                    LookState::Found(shown)
                }
                More::Picture(made) => {
                    let mut shown = reading.shown;
                    if let Got::PictureNotShown(format, _) = shown.got {
                        shown.got = Got::of_picture(format, made);
                    }
                    shown.asked = was_asked;
                    LookState::Found(shown)
                }
                More::Refused(refusal) => {
                    let mut shown = reading.shown.left(Ended::BrokeOff);
                    shown.stuck = Some(refusal);
                    LookState::Found(shown)
                }
            },
            (
                state @ (LookState::Fetching { .. }
                | LookState::Reading(_)
                | LookState::Found(_)
                | LookState::Refused(_)),
                Looked::First(_) | Looked::More(_),
            ) => {
                self.state = state;
                return;
            }
        };
        self.changed(was_asked);
    }
}

/// What a preview can do beside showing what it does.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Offers {
    pub read_on: Option<ReadOn>,
    /// To open the sheet for the file.
    pub download: Option<DownloadBy>,
}

/// What opens the sheet for the file of a preview.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadBy {
    KeyOrClick,
    /// Text was typed while what was asked for was read, and went nowhere: a `d` may be the
    /// rest of it, however late it comes.
    Click,
}

/// What reading on would show, and how many bytes it would read for that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOn {
    ListAll(u64),
    /// Of a list that would still not be whole.
    ListMore(u64),
    ViewAnyway(u64),
}

impl fmt::Display for ReadOn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (what, size) = match self {
            ReadOn::ListAll(size) => ("List all", size),
            ReadOn::ListMore(size) => ("List more", size),
            ReadOn::ViewAnyway(size) => ("View anyway", size),
        };
        write!(f, "{what} ({})", SizeFormatter::new(*size, DECIMAL))
    }
}

/// What `look` offers now: the one decider, for the keys, the clicks and what is drawn.
pub fn offers(look: &Look) -> Offers {
    let LookState::Found(found) = &look.state else {
        return Offers::default();
    };
    let Found {
        version,
        changed: _,
        asked,
        got,
        stuck,
    } = found;
    let read_on = match got {
        Got::Archive {
            of,
            ended: Some(ended @ (Ended::AtBytes | Ended::Stopped | Ended::BrokeOff)),
            ..
        } => match of {
            // No limit of bytes stops it then.
            ArchiveOf::Tar | ArchiveOf::TarGz => Some(ReadOn::ListAll(version.size)),
            ArchiveOf::Zip { .. } if *asked && *ended == Ended::AtBytes => None,
            ArchiveOf::Zip { index, says: _ } if *index > INDEX_BYTES => {
                Some(ReadOn::ListMore(INDEX_BYTES))
            }
            ArchiveOf::Zip { index, says: _ } => Some(ReadOn::ListAll(*index)),
        },
        Got::PictureNotShown(_, why) if !asked && version.size <= ASKED_BYTES => {
            let is_within = match why {
                NotShown::TooLarge => true,
                NotShown::TooManyPixels {
                    width,
                    height,
                    decoded,
                } => {
                    u64::from(*width) * u64::from(*height) <= ASKED_PIXELS
                        && *decoded <= ASKED_DECODED
                }
                NotShown::NoImagesHere | NotShown::Broken => false,
            };
            is_within.then_some(ReadOn::ViewAnyway(version.size))
        }
        _ => None,
    };
    Offers {
        // Another object has taken its place: what was offered isn't there.
        read_on: read_on.filter(|_| *stuck != Some(LookRefusal::Replaced)),
        download: Some(if look.typed_over {
            DownloadBy::Click
        } else {
            DownloadBy::KeyOrClick
        }),
    }
}

/// Why there is not more to see: an app says each on lines of its own.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Trouble<'a> {
    pub words: Option<&'static str>,
    /// By the server.
    pub said: Option<&'a str>,
}

/// What an open preview says of the file above what it holds. Of a common prefix,
/// nothing.
pub fn heading(look: &Look) -> Option<String> {
    let listed = look.listed.as_ref().map(Mark::object);
    let as_listed = listed.map(|listed| size_and_date(listed_size(listed), listed.last_modified));
    match &look.state {
        LookState::Fetching { .. } => as_listed.map(|words| format!("{words}{SEPARATOR}reading")),
        LookState::Reading(reading) => Some(reading_words(reading)),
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
    const STOP: Hint = Hint::acts(&[K::Esc], "Esc: stop");
    match (look.scrolls(), look.is_fetching() || look.is_asked()) {
        (true, true) => const { &[SCROLL, STOP] },
        (true, false) => const { &[SCROLL, BACK] },
        (false, true) => const { &[STOP] },
        (false, false) => const { &[BACK] },
    }
}

/// Which version of the object an answer is of, as far as it says. Answers that are
/// put together have equal ones.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Version {
    pub(crate) etag: Option<String>,
    /// The whole object's.
    pub(crate) size: u64,
    pub(crate) modified: DateTime,
}

/// What was found, all of it of one version of the object.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub(crate) version: Version,
    /// It is another version than was listed.
    pub(crate) changed: bool,
    /// What was asked for has come to its own end.
    pub(crate) asked: bool,
    pub(crate) got: Got,
    /// Why what shows could not go on.
    pub(crate) stuck: Option<LookRefusal>,
}

impl Found {
    /// Put `more` behind the entries, the last of which are from the first `bytes`.
    fn grow(&mut self, more: Entries, bytes: u64) {
        if let Got::Archive {
            of: _,
            entries,
            read,
            ended,
        } = &mut self.got
        {
            if !more.is_empty() {
                *ended = None;
            }
            // Else what was said of where the list ended is still so.
            if ended.is_none() {
                entries.append(more);
                *read = bytes;
            }
        }
    }

    /// It, as it is left in the middle: a list that has grown ends there, as `how`.
    fn left(mut self, how: Ended) -> Self {
        if let Got::Archive { ended, .. } = &mut self.got {
            ended.get_or_insert(how);
        }
        self
    }

    /// The bytes that a list is from.
    fn read(&self) -> u64 {
        match self.got {
            Got::Archive { read, .. } => read,
            _ => 0,
        }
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
    Picture(Format, Arc<Picture>),
    PictureNotShown(Format, NotShown),
    Archive {
        of: ArchiveOf,
        entries: Entries,
        /// How many bytes they are from.
        read: u64,
        /// `None` while it goes on.
        ended: Option<Ended>,
    },
    /// An archive that can't be listed.
    NotListed(ArchiveKind),
    NotText(NotText),
}

impl Got {
    fn of_picture(format: Format, made: Result<Arc<Picture>, NotShown>) -> Self {
        match made {
            Ok(picture) => Got::Picture(format, picture),
            Err(why) => Got::PictureNotShown(format, why),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveKind {
    Zip,
    Tar,
    TarGz,
}

impl ArchiveKind {
    fn name(self) -> &'static str {
        match self {
            ArchiveKind::Zip => "zip",
            ArchiveKind::Tar => "tar",
            ArchiveKind::TarGz => "tar.gz",
        }
    }
}

/// What is known of an archive beside its entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveOf {
    Zip {
        /// How long its index is, as measured.
        index: u64,
        /// How many entries that says it has.
        says: u64,
    },
    Tar,
    TarGz,
}

impl ArchiveOf {
    fn kind(self) -> ArchiveKind {
        match self {
            ArchiveOf::Zip { .. } => ArchiveKind::Zip,
            ArchiveOf::Tar => ArchiveKind::Tar,
            ArchiveOf::TarGz => ArchiveKind::TarGz,
        }
    }
}

impl From<TarKind> for ArchiveOf {
    fn from(kind: TarKind) -> Self {
        match kind {
            TarKind::Tar => ArchiveOf::Tar,
            TarKind::TarGz => ArchiveOf::TarGz,
        }
    }
}

/// How a list came to its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// It has all.
    All,
    /// At the most bytes that are read.
    AtBytes,
    /// At the most entries, or names, that a list has.
    AtEntries,
    /// Somebody stopped it.
    Stopped,
    /// No more could be read.
    BrokeOff,
    /// The file ended before the archive did.
    CutShort,
    /// The rest is broken.
    Damaged,
    /// At a sparse file that `tar_core` can't follow.
    CantFollow,
    /// Something follows its end mark.
    MoreAfterEnd,
    /// Its index says that it has another number of entries.
    Miscounted { says: u64 },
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
    /// It says that it has this many, or takes this many bytes once it is decoded.
    TooManyPixels {
        width: u32,
        height: u32,
        decoded: u64,
    },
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
/// that they cost, by the limits. It may block, and may panic.
pub type Decode = Arc<dyn Fn(Format, &[u8], &Limits) -> Result<Picture, NotShown> + Send + Sync>;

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
    async fn picture(
        &self,
        format: Format,
        bytes: Vec<u8>,
        limits: Limits,
        token: &RunToken,
    ) -> Result<Arc<Picture>, NotShown> {
        // It is never closed, so there always is one.
        let permit = Arc::clone(&self.permit).acquire_owned().await.ok();
        let decode = Arc::clone(&self.decode);
        let work = move || {
            // For as long as it runs, though its preview be closed.
            let _permit = permit;
            decode(format, &bytes, &limits)
        };
        run_blocking(token, Lost::Query, work).await.map(Arc::new)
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
    /// An answer is of another version of the object than the one before.
    Replaced,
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
            LookRefusal::Prefix | LookRefusal::Replaced | LookRefusal::Lost => None,
        }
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
        (Some("PreconditionFailed"), _) | (_, Some(412)) => LookRefusal::Replaced,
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
        LookRefusal::Replaced => "replaced while it was being read · Esc, then p: look again",
        LookRefusal::Lost => "s3glob failed while reading it",
    }
}

/// What is said of a file above what it holds: its size, its date and what it is.
fn found_words(found: &Found) -> String {
    let Found {
        version,
        changed,
        asked: _,
        got,
        stuck: _,
    } = found;
    let mut parts = vec![size_and_date(version.size, version.modified)];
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
                NotShown::TooManyPixels {
                    width,
                    height,
                    decoded: _,
                } => {
                    format!("too large to decode: {width} × {height} pixels")
                }
                NotShown::Broken => "it can't be decoded".to_owned(),
            };
            parts.push(format!("a {} image: {why}", format.name()));
        }
        Got::Archive {
            of,
            entries,
            read,
            ended,
        } => {
            parts.push(of.kind().name().to_owned());
            // While it goes on, `reading_words` says how far it is.
            parts.extend(ended.map(|ended| list_words(*of, entries, *read, ended)));
        }
        Got::NotListed(kind) => parts.push(format!("{}: its index can't be read", kind.name())),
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

/// How much of an archive its list has.
fn list_words(of: ArchiveOf, entries: &Entries, read: u64, ended: Ended) -> String {
    let files = entries.files();
    let first = match files {
        0 if entries.is_empty() => "no file".to_owned(),
        0 => "only folders".to_owned(),
        1 => "the first file".to_owned(),
        files => format!("the first {}", files_words(files)),
    };
    let them = if files == 1 { "it" } else { "them" };
    let first_of = || match of {
        ArchiveOf::Zip { index: _, says } => {
            format!("{first} of {}", says.to_formatted_string(&Locale::en))
        }
        ArchiveOf::Tar | ArchiveOf::TarGz => {
            format!(
                "{first}, from the first {}",
                SizeFormatter::new(read, DECIMAL)
            )
        }
    };
    let all = files_words(files);
    match ended {
        Ended::All => all,
        Ended::AtBytes => first_of(),
        Ended::AtEntries => format!("{first}: s3glob lists no more"),
        Ended::Stopped => format!("{}: stopped", first_of()),
        Ended::BrokeOff => format!("{}: couldn't read on", first_of()),
        Ended::CutShort => format!("{all}{SEPARATOR}it has no end mark: it may be cut short"),
        Ended::Damaged if entries.is_empty() => "damaged: nothing in it can be read".to_owned(),
        Ended::Damaged => format!("{first}{SEPARATOR}damaged after {them}"),
        Ended::CantFollow if entries.is_empty() => "s3glob can't read what is in it".to_owned(),
        Ended::CantFollow => format!("{first}{SEPARATOR}s3glob can't read on after {them}"),
        Ended::MoreAfterEnd => {
            format!("{all}{SEPARATOR}more follows its end mark, which tar doesn't read either")
        }
        Ended::Miscounted { says } => {
            let says = says.to_formatted_string(&Locale::en);
            format!("{all}{SEPARATOR}its index says {says}")
        }
    }
}

fn files_words(files: usize) -> String {
    match files {
        1 => "1 file".to_owned(),
        files => format!("{} files", files.to_formatted_string(&Locale::en)),
    }
}

/// What is said while a list grows, or what was asked for is read.
fn reading_words(reading: &Reading) -> String {
    let Reading {
        _run: _,
        more: _,
        by,
        shown,
        read,
    } = reading;
    let all = match (&shown.got, by) {
        (
            Got::Archive {
                of: ArchiveOf::Zip { index, says: _ },
                ..
            },
            _,
        ) => (*index).min(INDEX_BYTES),
        (_, By::Itself) => shown.version.size.min(LIST_BYTES),
        (_, By::Asked) => shown.version.size,
    };
    let size = |bytes| SizeFormatter::new(bytes, DECIMAL);
    let mut parts = vec![
        found_words(shown),
        format!("reading: {} of {}", size(*read), size(all.max(*read))),
    ];
    // Until there are more of them, what is said of the list has their number.
    if let Got::Archive {
        entries,
        ended: None,
        ..
    } = &shown.got
    {
        parts.push(files_words(entries.files()));
    }
    parts.join(SEPARATOR)
}

fn size_and_date(size: u64, modified: DateTime) -> String {
    format!("{}{SEPARATOR}{modified}", SizeFormatter::new(size, DECIMAL))
}
