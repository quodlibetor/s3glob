//! A preview's one task: what is read of an object, and which requests follow the
//! first.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_s3::primitives::DateTime;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

use super::kind::{Kind, kind, unpack};
use super::tar::{Lister, TarKind, Unpacking};
use super::zip::{self, Ask, Listed, Parts, Step};
use super::{
    ArchiveKind, ArchiveOf, Ended, Entries, Extent, First, Format, Found, Got, Growing, Images,
    LOOK_BYTES, Limits, LookRefusal, More, NotShown, NotText, PICTURE_BYTES, Passage, Picture,
    Version, has_no_first_byte, listed_size, refusal,
};
use crate::bucket::{Bucket, Part, Start};
use crate::object::S3Object;
use crate::run_control::{Lost, RunToken};
use crate::spawn::run_blocking;

/// The most bytes that are read of a zip's end: an index of about a thousand files is in
/// them, behind the longest comment.
const TAIL_BYTES: u64 = 128_000;

/// How many bytes of a tar are read before the task gives way. A gzip can make a
/// thousand times as many of them.
const PIECE: usize = 1024;

/// The least time between two reports of how far a list is.
const LIST_GAP: Duration = Duration::from_millis(100);

/// What is read, and how much of it may be.
pub(super) struct Source<'a> {
    pub(super) bucket: &'a Bucket,
    pub(super) listed: &'a S3Object,
    pub(super) token: &'a RunToken,
    pub(super) limits: Limits,
}

/// Tells the preview what comes of it. An error of a channel is always that the preview
/// is closed, and then this task is being cancelled.
pub(super) struct Teller {
    /// Until the first thing is said.
    first: Option<oneshot::Sender<First>>,
    more: Option<mpsc::Sender<More>>,
    last: Instant,
}

impl Teller {
    pub(super) fn new(first: oneshot::Sender<First>) -> Self {
        Teller {
            first: Some(first),
            more: None,
            last: Instant::now(),
        }
    }

    /// One for what was asked for, of which the first thing is known.
    pub(super) fn asked(more: mpsc::Sender<More>) -> Self {
        Teller {
            first: None,
            more: Some(more),
            last: Instant::now(),
        }
    }

    /// Say how many bytes of what was asked for were read, if nothing was said for a
    /// while, and return whether it was.
    async fn has_read(&mut self, read: u64) -> bool {
        if self.last.elapsed() < LIST_GAP {
            return false;
        }
        let entries = Entries::default();
        self.say(More::Part { entries, read }).await;
        self.last = Instant::now();
        true
    }

    /// Say how far a list is, if nothing was said for a while, and return whether it was.
    /// `shown` is the archive with an empty list, and `take` gives what is new.
    async fn goes_on(&mut self, shown: &Found, read: u64, take: impl FnOnce() -> Entries) -> bool {
        if self.last.elapsed() < LIST_GAP {
            return false;
        }
        if let Some(first) = self.first.take() {
            let (tell, more) = mpsc::channel(1);
            let mut shown = shown.clone();
            shown.grow(take(), read);
            let _ = first.send(First::GoesOn(shown, Growing(more)));
            self.more = Some(tell);
        } else {
            let entries = take();
            self.say(More::Part { entries, read }).await;
        }
        self.last = Instant::now();
        true
    }

    async fn say(&self, more: More) {
        if let Some(tell) = &self.more {
            let _ = tell.send(more).await;
        }
    }

    async fn end(mut self, looked: Result<Found, LookRefusal>) {
        if let Some(first) = self.first.take() {
            let _ = first.send(match looked {
                Ok(found) => First::Found(found),
                Err(refusal) => First::Refused(refusal),
            });
            return;
        }
        match looked {
            Ok(Found {
                got:
                    Got::Archive {
                        of: _,
                        entries,
                        read,
                        ended,
                    },
                version: _,
                changed: _,
                asked: _,
                stuck,
            }) => {
                self.say(More::Part { entries, read }).await;
                let ended = More::Ended(ended.unwrap_or(Ended::BrokeOff));
                self.say(stuck.map_or(ended, More::Refused)).await;
            }
            // Only a list goes on.
            Ok(_) => self.say(More::Refused(LookRefusal::Lost)).await,
            Err(refusal) => self.say(More::Refused(refusal)).await,
        }
    }
}

/// Read the start of the object, as it is now, and say what it is. An image that an app
/// shows, and a tar, are read again from there: what is found is of one answer. What
/// more is read of a zip is of the same version.
pub(super) async fn fetch(source: &Source<'_>, images: Option<&Images>, mut teller: Teller) {
    let looked = source.look(images, &mut teller).await;
    teller.end(looked).await;
}

/// What somebody asked for past the limits.
pub(super) enum Wanted {
    /// The list of an archive, after its first `shown` entries.
    List {
        of: ArchiveOf,
        shown: usize,
    },
    Picture(Format, Images),
}

/// Read what was asked for of `version`, and nothing of another.
pub(super) async fn read_on(
    source: &Source<'_>,
    version: &Version,
    wanted: Wanted,
    mut teller: Teller,
) {
    let found = match wanted {
        Wanted::List { of, shown } => {
            let tar = match of {
                ArchiveOf::Tar => TarKind::Tar,
                ArchiveOf::TarGz => TarKind::TarGz,
                ArchiveOf::Zip { index, says: _ } => {
                    let ask = Ask::Index(index);
                    let found = source.zip(version, vec![], ask, shown, &mut teller).await;
                    return teller.end(found).await;
                }
            };
            source.more_of_tar(version, tar, shown, &mut teller).await
        }
        Wanted::Picture(format, images) => {
            let picture = source.picture(version, format, &images, &mut teller).await;
            let more = picture.map_or_else(More::Refused, More::Picture);
            return teller.say(more).await;
        }
    };
    teller.end(found).await;
}

/// What kind of tar `bytes` begin, if they do.
fn tar_kind(bytes: &[u8], more: bool) -> Option<TarKind> {
    match kind(bytes) {
        Kind::Tar => Some(TarKind::Tar),
        Kind::Gzip if kind(&unpack(bytes, more).0) == Kind::Tar => Some(TarKind::TarGz),
        _ => None,
    }
}

impl Source<'_> {
    async fn look(
        &self,
        images: Option<&Images>,
        teller: &mut Teller,
    ) -> Result<Found, LookRefusal> {
        let Some(start) = self.start(LOOK_BYTES).await? else {
            return Ok(empty(self.listed));
        };
        if start.more {
            match kind(&start.bytes) {
                Kind::Zip => {
                    let version = self.version(start.size, start.modified, start.etag);
                    return self.zip(&version, start.bytes, Ask::Place, 0, teller).await;
                }
                Kind::Image(_) if images.is_some() && !is_too_large(&start) => {
                    return match self.start(PICTURE_BYTES).await? {
                        Some(all) => self.settle(all, images).await,
                        None => Ok(empty(self.listed)),
                    };
                }
                _ if tar_kind(&start.bytes, true).is_some() => {
                    return self.tar(images, teller).await;
                }
                _ => {}
            }
        }
        self.settle(start, images).await
    }

    /// The start of the object. `None` is that it is empty.
    async fn start(&self, most: usize) -> Result<Option<Start>, LookRefusal> {
        match self.bucket.read_start(&self.listed.key, most).await {
            Ok(start) => Ok(Some(start)),
            Err(e) if has_no_first_byte(&e) => Ok(None),
            Err(e) => Err(refusal(&e, self.listed)),
        }
    }

    fn version(
        &self,
        size: Option<u64>,
        modified: Option<DateTime>,
        etag: Option<String>,
    ) -> Version {
        Version {
            etag,
            size: size.unwrap_or_else(|| listed_size(self.listed)),
            modified: modified.unwrap_or(self.listed.last_modified),
        }
    }

    fn version_of(&self, part: &Part) -> Version {
        self.version(part.size, part.modified, part.etag.clone())
    }

    fn found(&self, version: Version, got: Got) -> Found {
        Found {
            changed: (version.etag.as_ref())
                .zip(self.listed.etag.as_ref())
                .is_some_and(|(is, was)| is != was),
            version,
            asked: false,
            got,
            stuck: None,
        }
    }

    /// What the object is, by this answer alone.
    async fn settle(&self, start: Start, images: Option<&Images>) -> Result<Found, LookRefusal> {
        let Start {
            bytes,
            size,
            more,
            modified,
            etag,
        } = start;
        let version = self.version(size, modified, etag);
        let got = match kind(&bytes) {
            Kind::Empty => Got::Empty,
            Kind::Image(format) => match images {
                None => Got::PictureNotShown(format, NotShown::NoImagesHere),
                // It says that it is, or as much as is read of one is here.
                Some(_) if more => Got::PictureNotShown(format, NotShown::TooLarge),
                Some(images) => {
                    let made = images.picture(format, bytes, self.limits, self.token);
                    Got::of_picture(format, made.await)
                }
            },
            // Another request would be of it: it has just taken another object's place.
            Kind::Zip if more => return Err(LookRefusal::Replaced),
            Kind::Zip => {
                let mut parts = Parts::new(bytes.len() as u64);
                parts.add(0, bytes);
                self.list_zip(parts, Ask::No, 0).await?.got()
            }
            Kind::Tar if more => return Err(LookRefusal::Replaced),
            Kind::Tar => list_tar(TarKind::Tar, &bytes, &self.limits).await,
            Kind::Gzip => match unpacked(&bytes, more) {
                Some(got) => got,
                None if more => return Err(LookRefusal::Replaced),
                None => list_tar(TarKind::TarGz, &bytes, &self.limits).await,
            },
            Kind::Other(name) => Got::NotText(NotText::Other(name)),
            Kind::Binary => Got::NotText(NotText::Binary),
            Kind::Text => Got::Text {
                passage: Passage::new(&bytes, more),
                unpacked: false,
                extent: if more || bytes.len() > LOOK_BYTES {
                    Extent::Beginning
                } else {
                    Extent::Whole
                },
            },
        };
        Ok(self.found(version, got))
    }

    /// Ask for a part of the object, which must be of `version`, if one is known. `None`
    /// is that there is nothing at its place.
    async fn part(
        &self,
        range: Range<u64>,
        version: Option<&Version>,
    ) -> Result<Option<Part>, LookRefusal> {
        let from = range.start;
        let etag = version.and_then(|version| version.etag.as_deref());
        let part = match self.bucket.read_part(&self.listed.key, range, etag).await {
            Ok(part) => part,
            Err(e) if has_no_first_byte(&e) => return Ok(None),
            Err(e) => return Err(refusal(&e, self.listed)),
        };
        // Before any of its body is read: a server can ignore what it was asked.
        if version.is_some_and(|version| *version != self.version_of(&part)) {
            return Err(LookRefusal::Replaced);
        }
        if part.from != Some(from) {
            let said = "the server sends no part of a file";
            return Err(LookRefusal::Failed(said.to_owned()));
        }
        Ok(Some(part))
    }

    /// Read a tar again from its start, and list it as it comes. All that is found is of
    /// this answer.
    async fn tar(
        &self,
        images: Option<&Images>,
        teller: &mut Teller,
    ) -> Result<Found, LookRefusal> {
        let Some(mut part) = self.part(0..self.limits.list, None).await? else {
            return Ok(empty(self.listed));
        };
        part.fill(LOOK_BYTES)
            .await
            .map_err(|e| refusal(&e, self.listed))?;
        let begins = &part.held()[..part.held().len().min(LOOK_BYTES)];
        let Some(tar) = tar_kind(begins, true) else {
            let start = part.into_start(LOOK_BYTES);
            if start.more && images.is_some() && is_image(&start) {
                return Err(LookRefusal::Replaced);
            }
            return self.settle(start, images).await;
        };
        let whole = part.size;
        self.list(part, tar, 0, self.limits.list, whole, teller)
            .await
    }

    /// Read a tar of `version` again from its start, and list what comes after its first
    /// `shown` entries.
    async fn more_of_tar(
        &self,
        version: &Version,
        tar: TarKind,
        shown: usize,
        teller: &mut Teller,
    ) -> Result<Found, LookRefusal> {
        let size = version.size;
        let Some(part) = self.part(0..size, Some(version)).await? else {
            return Err(LookRefusal::Replaced);
        };
        self.list(part, tar, shown, size, Some(size), teller).await
    }

    /// List the tar that `part` begins as it comes, but for its first `skip` entries.
    /// Read at most `most` bytes of it. It has `whole` in all, if that is known.
    async fn list(
        &self,
        mut part: Part,
        tar: TarKind,
        skip: usize,
        most: u64,
        whole: Option<u64>,
        teller: &mut Teller,
    ) -> Result<Found, LookRefusal> {
        let mut unpacking = Unpacking::new(tar, Lister::new(&self.limits, skip));
        let mut shown = self.found(self.version_of(&part), list_of(tar));
        let mut read = 0;
        let mut stuck = None;
        let mut is_told = true;
        let cut = 'read: loop {
            let next = if is_told {
                part.next().await
            } else if let Ok(next) = timeout_at(teller.last + LIST_GAP, part.next()).await {
                next
            } else {
                // The rest is slow to come.
                is_told = teller.goes_on(&shown, read, || unpacking.take()).await;
                continue;
            };
            let bytes = match next {
                Some(Ok(bytes)) => bytes,
                Some(Err(e)) => {
                    stuck = Some(refusal(&e, self.listed));
                    break Ended::BrokeOff;
                }
                None => break Ended::CutShort,
            };
            for piece in bytes.chunks(PIECE) {
                let left = usize::try_from(most - read).unwrap_or(usize::MAX);
                let piece = &piece[..piece.len().min(left)];
                unpacking.push(piece);
                read += piece.len() as u64;
                if unpacking.has_ended() {
                    break 'read Ended::CutShort;
                }
                if read == most {
                    break 'read if whole == Some(read) {
                        Ended::CutShort
                    } else {
                        Ended::AtBytes
                    };
                }
                is_told = teller.goes_on(&shown, read, || unpacking.take()).await;
                tokio::task::yield_now().await;
            }
        };
        let ended = unpacking.end(cut);
        if ended != Ended::BrokeOff && unpacking.found().seen() < skip {
            return Err(LookRefusal::Replaced);
        }
        shown.grow(unpacking.take(), read);
        shown = shown.left(ended);
        shown.stuck = stuck.filter(|_| ended == Ended::BrokeOff);
        Ok(shown)
    }

    /// Read a zip's end, then its index, and list it, but for its first `skip` entries.
    /// `first` are its first bytes, if they are here.
    async fn zip(
        &self,
        version: &Version,
        first: Vec<u8>,
        ask: Ask,
        skip: usize,
        teller: &mut Teller,
    ) -> Result<Found, LookRefusal> {
        let size = version.size;
        let mut parts = Parts::new(size);
        parts.add(0, first);
        let tail = size.saturating_sub(TAIL_BYTES)..size;
        parts.add(tail.start, self.bytes(tail, version, None).await?);
        // One that nobody asked for says what it is only once it is listed.
        let teller = Some(teller).filter(|teller| teller.first.is_none());
        let got = match self.list_zip(parts, ask, skip).await? {
            Zipped::Got(got) => got,
            Zipped::Ask(mut parts, index) => {
                let end = index.start.saturating_add(self.limits.list);
                let index = index.start..index.end.min(end);
                let from = index.start;
                parts.add(from, self.bytes(index, version, teller).await?);
                self.list_zip(parts, Ask::No, skip).await?.got()
            }
        };
        Ok(self.found(version.clone(), got))
    }

    /// Read an image of `version`, and decode it.
    async fn picture(
        &self,
        version: &Version,
        format: Format,
        images: &Images,
        teller: &mut Teller,
    ) -> Result<Result<Arc<Picture>, NotShown>, LookRefusal> {
        let bytes = self.bytes(0..version.size, version, Some(teller)).await?;
        if kind(&bytes) != Kind::Image(format) {
            return Err(LookRefusal::Replaced);
        }
        Ok(images.picture(format, bytes, self.limits, self.token).await)
    }

    /// The bytes `range` of `version` of the object. `teller` says how far they are, if
    /// they were asked for.
    async fn bytes(
        &self,
        range: Range<u64>,
        version: &Version,
        mut teller: Option<&mut Teller>,
    ) -> Result<Vec<u8>, LookRefusal> {
        let length = range.end - range.start;
        let Some(mut part) = self.part(range, Some(version)).await? else {
            return Err(LookRefusal::Replaced);
        };
        let mut bytes = Vec::new();
        let mut is_told = true;
        while (bytes.len() as u64) < length {
            let read = bytes.len() as u64;
            let next = match &mut teller {
                Some(teller) if !is_told => {
                    let Ok(next) = timeout_at(teller.last + LIST_GAP, part.next()).await else {
                        // The rest is slow to come.
                        is_told = teller.has_read(read).await;
                        continue;
                    };
                    next
                }
                Some(_) | None => part.next().await,
            };
            let Some(some) = next else {
                break;
            };
            bytes.extend_from_slice(&some.map_err(|e| refusal(&e, self.listed))?);
            if let Some(teller) = &mut teller {
                is_told = teller.has_read(length.min(bytes.len() as u64)).await;
            }
        }
        bytes.truncate(usize::try_from(length).unwrap_or(usize::MAX));
        Ok(bytes)
    }

    /// List the zip that `parts` are of, but for its first `skip` entries, which it has
    /// unless it is another one.
    async fn list_zip(&self, parts: Parts, ask: Ask, skip: usize) -> Result<Zipped, LookRefusal> {
        let limits = self.limits;
        let work = move || {
            let step = zip::list(&parts, &limits, skip, ask);
            (parts, step)
        };
        let (parts, step) = run_blocking(self.token, Lost::Query, work).await;
        Ok(Zipped::Got(match step {
            Step::Ask(range) => return Ok(Zipped::Ask(parts, range)),
            Step::NotListed if skip > 0 => return Err(LookRefusal::Replaced),
            Step::NotListed => Got::NotListed(ArchiveKind::Zip),
            Step::Listed(Listed { found, .. }) if found.seen() < skip => {
                return Err(LookRefusal::Replaced);
            }
            Step::Listed(Listed {
                index,
                says,
                mut found,
                ended,
            }) => Got::Archive {
                of: ArchiveOf::Zip { index, says },
                entries: found.take(),
                read: index,
                ended: Some(ended),
            },
        }))
    }
}

/// What became of the parts of a zip.
enum Zipped {
    /// These bytes of it are needed too.
    Ask(Parts, Range<u64>),
    Got(Got),
}

impl Zipped {
    /// Where no more can be asked for.
    fn got(self) -> Got {
        match self {
            Zipped::Got(got) => got,
            Zipped::Ask(..) => Got::NotListed(ArchiveKind::Zip),
        }
    }
}

/// An archive of which nothing has been listed yet.
fn list_of(tar: TarKind) -> Got {
    Got::Archive {
        of: tar.into(),
        entries: Entries::default(),
        read: 0,
        ended: None,
    }
}

/// What is in the tar that is `bytes`.
async fn list_tar(tar: TarKind, bytes: &[u8], limits: &Limits) -> Got {
    let mut unpacking = Unpacking::new(tar, Lister::new(limits, 0));
    for piece in bytes.chunks(PIECE) {
        unpacking.push(piece);
        tokio::task::yield_now().await;
    }
    let ended = unpacking.end(Ended::CutShort);
    Got::Archive {
        of: tar.into(),
        entries: unpacking.take(),
        read: bytes.len() as u64,
        ended: Some(ended),
    }
}

fn empty(listed: &S3Object) -> Found {
    Found {
        version: Version {
            etag: None,
            size: 0,
            modified: listed.last_modified,
        },
        changed: listed.size != 0,
        asked: false,
        got: Got::Empty,
        stuck: None,
    }
}

fn is_image(start: &Start) -> bool {
    matches!(kind(&start.bytes), Kind::Image(_))
}

/// Whether the object says that it is more than is read of an image.
fn is_too_large(start: &Start) -> bool {
    start.size.is_some_and(|size| size > PICTURE_BYTES as u64)
}

/// What the gzip holds that begins with `bytes`, when that is text. `None` is that it is
/// a tar. A gzip in a gzip isn't opened. `more` says that the object goes on after them.
fn unpacked(bytes: &[u8], more: bool) -> Option<Got> {
    let (out, extent) = unpack(bytes, more);
    let is_text = match (kind(&out), extent) {
        (Kind::Tar, _) => return None,
        (Kind::Text, _) | (Kind::Empty, Extent::Whole) => true,
        (Kind::Empty, Extent::Beginning | Extent::Damaged)
        | (Kind::Image(_) | Kind::Gzip | Kind::Zip | Kind::Other(_) | Kind::Binary, _) => false,
    };
    if !is_text {
        return Some(Got::NotText(NotText::Gzip));
    }
    Some(Got::Text {
        passage: Passage::new(&out, extent != Extent::Whole),
        unpacked: true,
        extent,
    })
}
