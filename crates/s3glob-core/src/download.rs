//! The downloader: which file a key is written to, the pools that fetch
//! and write objects, and the count of what they did.
//!
//! [`begin`] starts the pools on a run and returns its two ends: a
//! [`DownloadQueue`] that takes objects, and the [`Downloads`] that report
//! what happened to them. A [`Tally`] counts those reports and tells the
//! run of each failure.

use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result};
use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::primitives::ByteStreamError;
use scopeguard::ScopeGuard;
use tempfile::TempPath;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::bucket::Bucket;
use crate::glob_matcher::LiteralLead;
use crate::object::S3Object;
use crate::open_files;
use crate::path_mode::PathMode;
use crate::retry::{self, RetryError};
use crate::run_control::{FailureKind, Lost, ReportOutcome, RunControl, RunEnd, RunToken};
use crate::spawn::{clean_up_blocking, run_blocking, spawn_until_cancelled};

#[cfg(any(test, feature = "test-support"))]
pub mod fake;

/// What every download of a run shares.
#[derive(Debug)]
pub struct Settings {
    /// Taken off the front of each key to make its local path.
    pub strip: String,
    pub flatten: bool,
    /// The destination directory.
    pub base: PathBuf,
    pub max_parallelism: usize,
}

/// Start the download pools on `run`'s root token and seal the run.
///
/// The pools must be the run's last spawn from outside its own tasks:
/// see [`RunControl::seal`].
pub fn begin(bucket: Bucket, run: &RunControl, settings: Settings) -> (DownloadQueue, Downloads) {
    let Settings {
        strip,
        flatten,
        base,
        max_parallelism,
    } = settings;
    let (notifier, notifications) = tokio::sync::mpsc::unbounded_channel();
    let downloader = Arc::new(Downloader {
        bucket,
        strip,
        flatten,
        base,
        notifier,
        token: run.root_token().clone(),
    });
    let pool = |limit: usize| {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let permits = Arc::new(tokio::sync::Semaphore::new(max_parallelism.min(limit)));
        start_pool(Arc::clone(&downloader), permits, rx, run.root_token());
        tx
    };
    let queue = DownloadQueue {
        two_hundred_kb: pool(500),
        one_mb: pool(50),
        ten_mb: pool(10),
        more: pool(5),
    };
    run.seal();
    (queue, Downloads { notifications })
}

/// Takes the objects to download. Dropping it says there are no more; the
/// run is not over while it is held.
///
/// The general idea is that we want to saturate pretty fast internet,
/// while still prioritizing completing downloads over starting a lot of
/// concurrent downloads.
///
/// So, we have different numbers of parallel downloads allowed simultaneously
/// (e.g. 500 parallel for objects that are less than 200kb, but 5 for objects
/// that are over 10mb).
///
/// These numbers are loosely based on my experience, I haven't done a ton of
/// benchmarking.
pub struct DownloadQueue {
    two_hundred_kb: UnboundedSender<S3Object>,
    one_mb: UnboundedSender<S3Object>,
    ten_mb: UnboundedSender<S3Object>,
    more: UnboundedSender<S3Object>,
}

impl DownloadQueue {
    /// Queue `object` for download. Answers `RunStopped` once the pools'
    /// task has stopped taking work after its token fired; a call made just
    /// after the token fires, before that task has stopped, can still
    /// answer `Yes`.
    pub fn push(&self, object: S3Object) -> Queued {
        let size = object.size;
        let tx = if size < 200_000 {
            &self.two_hundred_kb
        } else if size < 1_000_000 {
            &self.one_mb
        } else if size < 10_000_000 {
            &self.ten_mb
        } else {
            &self.more
        };
        // The pool's receiver is dropped when its token fired, or when its
        // dispatcher panicked (the helper drops the panicked future, and
        // the loss is recorded as `Lost::PendingDownloads`).
        match tx.send(object) {
            Ok(()) => Queued::Yes,
            Err(_) => Queued::RunStopped,
        }
    }
}

/// Whether [`DownloadQueue::push`] took the object.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Queued {
    Yes,
    /// The run stopped; nothing more will be downloaded.
    RunStopped,
}

fn start_pool(
    downloader: Arc<Downloader>,
    permits: Arc<tokio::sync::Semaphore>,
    rx: UnboundedReceiver<S3Object>,
    token: &RunToken,
) {
    let inner = token.clone();
    let mut pending = Pending {
        rx,
        downloader: Arc::clone(&downloader),
    };
    spawn_until_cancelled(token, Lost::PendingDownloads, async move {
        loop {
            // First the permit, so that what waits for one is still pending.
            let permit = permits.clone().acquire_owned().await;
            let Some(object) = pending.rx.recv().await else {
                break;
            };
            let lost = Lost::Download(downloader.bucket.uri(&object.key));
            let downloader = Arc::clone(&downloader);
            spawn_until_cancelled(&inner, lost, async move {
                downloader.download_object(object).await;
                drop(permit);
            });
        }
    });
}

/// The objects of a pool that are not yet being downloaded. A run that ends for
/// want of an answer names them.
struct Pending {
    rx: UnboundedReceiver<S3Object>,
    downloader: Arc<Downloader>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        let Downloader { bucket, token, .. } = &*self.downloader;
        if token.got_no_answer() {
            self.rx.close();
            while let Ok(object) = self.rx.try_recv() {
                token.left(&Lost::Download(bucket.uri(&object.key)));
            }
        }
    }
}

/// What a run's downloads report, as it happens.
pub struct Downloads {
    notifications: UnboundedReceiver<Notification>,
}

impl Downloads {
    /// The next notification, or `None` once the queue is dropped and every
    /// download has ended. A panicked download sends none, and its loss may
    /// be recorded only after this returns `None`: see
    /// [`RunControl::drained`].
    pub async fn recv(&mut self) -> Option<Notification> {
        self.notifications.recv().await
    }

    /// Count in `tally` what has arrived on `run`, without waiting. The
    /// run's end once it is over; every notification has then been counted.
    pub fn drain(&mut self, tally: &mut Tally, run: &RunControl) -> Option<RunEnd> {
        self.drain_asking(tally, run, || run.is_over())
    }

    /// As [`Self::drain`], with the question whether the run is over as a
    /// parameter, so a test can end the run as it is asked.
    fn drain_asking(
        &mut self,
        tally: &mut Tally,
        run: &RunControl,
        is_over: impl FnOnce() -> bool,
    ) -> Option<RunEnd> {
        // Asked first: the tasks of a run that is over have sent all they
        // ever will. Asked last, the answer could turn true after the
        // channel was found empty, with a notification sent in between.
        let over = is_over();
        while let Ok(notification) = self.notifications.try_recv() {
            // A stop fires the run's root, whose tasks then end: the drain
            // that finds them gone gives the end.
            let _ = tally.record(&notification, run);
        }
        over.then(|| run.end())
    }
}

#[derive(Debug)]
pub enum Notification {
    ObjectDownloaded {
        object: S3Object,
        local_path: PathBuf,
    },
    BytesDownloaded(usize),
    Failed(anyhow::Error),
}

/// What a run's downloads have done so far.
#[derive(Debug, Default)]
pub struct Tally {
    /// Files completed.
    pub files: usize,
    /// The listed size of the completed files.
    pub bytes: u64,
    /// Bytes written, those of unfinished and failed files included.
    pub received: usize,
    /// Downloads that failed, but for those that got no answer for too long.
    pub failed: usize,
    /// Why the first failure failed, as [`cause_first`] words it, or what one was
    /// doing that got no answer for too long.
    pub first_error: Option<String>,
}

impl Tally {
    /// Count `notification`, and report a failed download to `run`, whose
    /// answer says whether the downloads go on. Record each notification
    /// once.
    pub fn record(&mut self, notification: &Notification, run: &RunControl) -> ReportOutcome {
        match notification {
            Notification::ObjectDownloaded {
                object,
                local_path: _,
            } => {
                self.files += 1;
                let size = u64::try_from(object.size).unwrap_or(0);
                self.bytes = self.bytes.saturating_add(size);
                ReportOutcome::Continue
            }
            Notification::BytesDownloaded(bytes) => {
                self.received += bytes;
                ReportOutcome::Continue
            }
            // The run's end says it once for all, and what is missing.
            Notification::Failed(error) if no_answer(error) => {
                self.first_error = Some(error.to_string());
                run.no_answer()
            }
            Notification::Failed(error) => {
                self.failed += 1;
                self.first_error.get_or_insert_with(|| cause_first(error));
                run.report(FailureKind::Download)
            }
        }
    }
}

/// Whether a download failed because S3 gave no sign for too long.
pub fn no_answer(error: &anyhow::Error) -> bool {
    (error.downcast_ref::<RetryError<GetObjectError>>()).is_some_and(|it| it.no_answer().is_some())
}

/// Why a file failed, in one line for a place that cuts its end: the root
/// cause, then what was being done, from the inside out. Words said already
/// are left out.
fn cause_first(error: &anyhow::Error) -> String {
    let mut said: Vec<String> = Vec::new();
    for error in error.chain().rev() {
        let words = match error.downcast_ref::<RetryError<GetObjectError>>() {
            Some(refused) => refused.brief(),
            None => error.to_string(),
        };
        if !said.contains(&words) {
            said.push(words);
        }
    }
    said.join(", ")
}

/// Fetches and writes one run's objects. The run's [`Downloads`] ends when
/// the last holder of `notifier` is gone, so only the run's own tasks may
/// keep one of these.
struct Downloader {
    bucket: Bucket,
    strip: String,
    flatten: bool,
    base: PathBuf,
    notifier: UnboundedSender<Notification>,
    /// The token the run's downloads are spawned on.
    token: RunToken,
}

impl Downloader {
    /// Make a filesystem call of `key`'s download on the blocking pool: a
    /// disk that stops answering must not hold an async worker. Two kinds
    /// of call reach the pool another way: `tokio::fs::File` sends the
    /// writes there, and a dropped temporary file is removed through
    /// [`clean_up_blocking`].
    async fn on_disk<T: Send + 'static>(
        &self,
        key: &str,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let lost = Lost::Download(self.bucket.uri(key));
        run_blocking(&self.token, lost, call).await
    }

    /// [`temporary_file`] in `dir`, once there is room for another open file:
    /// other programs have theirs, and the system has a limit for all.
    async fn temporary_file(
        &self,
        key: &str,
        dir: PathBuf,
    ) -> Result<ScopeGuard<OpenTemporary, impl FnOnce(OpenTemporary) + use<>>> {
        let began = tokio::time::Instant::now();
        loop {
            let (dir, token) = (dir.clone(), self.token.clone());
            let made = self.on_disk(key, move || temporary_file(&dir, token)).await;
            match made {
                Err(e)
                    if (e.downcast_ref()).is_some_and(open_files::none_left)
                        && began.elapsed() < WAIT_FOR_ROOM => {}
                made => return made,
            }
            tokio::time::sleep(ROOM_LOOKED_FOR_EVERY).await;
        }
    }

    async fn download_object(&self, object: S3Object) {
        let notification = match self.try_download_object(&object.key).await {
            Ok(local_path) => Notification::ObjectDownloaded { object, local_path },
            Err(e) => {
                let uri = self.bucket.uri(&object.key);
                let e = e.context(format!("downloading {uri}"));
                if no_answer(&e) {
                    self.token.unanswered(&Lost::Download(uri));
                }
                Notification::Failed(e)
            }
        };
        // The receiver is gone only when the run already stopped (e.g.
        // --fail-fast), so there is nobody left to tell.
        let _ = self.notifier.send(notification);
    }

    async fn try_download_object(&self, key: &str) -> Result<PathBuf> {
        // Decided before anything is created or requested.
        let path = local_path(&self.base, key, &self.strip, self.flatten)?;
        let dir = path.parent().unwrap().to_owned();
        let made = dir.clone();
        self.on_disk(key, move || {
            #[cfg(any(test, feature = "test-support"))]
            fake::at_disk(fake::Disk::MakeDir, &made);
            std::fs::create_dir_all(&made)
                .with_context(|| format!("creating directory {}", made.display()))
        })
        .await?;
        // Only the request is retried: a failure while streaming the body
        // fails this download. The slot is held until the body is read, so
        // downloads count against the throttling-adjusted limit.
        let (mut response, slot) = self.bucket.get_object(key).await?;
        let mut temporary = self.temporary_file(key, dir).await?;
        let (file, temp_path) = &mut *temporary;
        while let Some(bytes) = response.body.try_next().await.map_err(body_error)? {
            slot.heard();
            file.write_all(&bytes)
                .await
                .with_context(|| format!("writing to file {}", temp_path.display()))?;
            let _ = self
                .notifier
                .send(Notification::BytesDownloaded(bytes.len()));
        }
        file.flush()
            .await
            .with_context(|| format!("flushing file {}", temp_path.display()))?;
        let (file, temp_path) = ScopeGuard::into_inner(temporary);
        // A cancel once this has started still leaves the whole file under
        // its name, uncounted.
        self.on_disk(key, move || {
            #[cfg(any(test, feature = "test-support"))]
            fake::at_disk(fake::Disk::Persist, &temp_path);
            // Closed first, which can block too.
            drop(file);
            temp_path.persist(&path).map_err(|e| {
                let context = format!("renaming file {} -> {}", e.path.display(), path.display());
                anyhow::Error::new(e.error).context(context)
            })?;
            Ok(path)
        })
        .await
    }
}

/// Why an object's body ended early.
fn body_error(err: ByteStreamError) -> anyhow::Error {
    match retry::silence(&err) {
        Some(silence) => anyhow::Error::msg(silence),
        None => err.into(),
    }
}

/// How long a download that has begun waits while no more files may be open,
/// before it fails.
const WAIT_FOR_ROOM: Duration = Duration::from_secs(30);
const ROOM_LOOKED_FOR_EVERY: Duration = Duration::from_millis(100);

/// A temporary file and the path that removes it.
type OpenTemporary = (tokio::fs::File, TempPath);

/// A new file in `dir`. Dropping the guard closes and removes it on the
/// blocking pool, counted in `token`'s run. A write still in flight can
/// hold the file open a little longer.
///
/// This call blocks. The name is random, so another download into `dir`,
/// in this process or another, has its own file.
fn temporary_file(
    dir: &Path,
    token: RunToken,
) -> Result<ScopeGuard<OpenTemporary, impl FnOnce(OpenTemporary) + use<>>> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".s3glob-tmp-");
    // As `File::create`, whose mode is 0o666 less the umask: the finished file
    // keeps it, and `tempfile`'s default is `0o600`. `tempfile`'s own errors
    // hide the system's code for them, which `open_files::none_left` reads.
    #[cfg(unix)]
    let file = builder.make_in(dir, |path| {
        let mut options = std::fs::File::options();
        options.read(true).write(true).create_new(true).open(path)
    });
    #[cfg(not(unix))]
    let file = builder.tempfile_in(dir);
    let file = file.with_context(|| format!("creating a temporary file in {}", dir.display()))?;
    let (file, temp_path) = file.into_parts();
    #[cfg(any(test, feature = "test-support"))]
    fake::at_disk(fake::Disk::Create, &temp_path);
    let temporary = (tokio::fs::File::from_std(file), temp_path);
    Ok(scopeguard::guard(temporary, move |(file, temp_path)| {
        clean_up_blocking(&token, move || {
            #[cfg(any(test, feature = "test-support"))]
            fake::at_disk(fake::Disk::Remove, &temp_path);
            drop(file);
            drop(temp_path);
        });
    }))
}

/// Why a key has no local path inside the destination directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyRefusal {
    /// A `..` component, which could climb out of the destination.
    ParentDir,
    /// The path starts at the filesystem's root, so joining it would
    /// replace the destination.
    Absolute,
    /// The path starts with a Windows drive or UNC share, so joining it
    /// would replace the destination.
    DriveOrShare,
    /// Nothing is left to name a file, so the path is the destination
    /// itself, whose temporary file would be created beside it.
    NoFileName,
    /// The key does not start with the prefix to strip.
    OutsidePrefix,
}

impl fmt::Display for KeyRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ParentDir => "refused: its local path contains `..`",
            Self::Absolute => "refused: its local path is absolute",
            Self::DriveOrShare => "refused: its local path starts with a drive or network share",
            Self::NoFileName => "refused: its local path has no file name",
            Self::OutsidePrefix => "refused: it does not start with the prefix to strip",
        })
    }
}

impl std::error::Error for KeyRefusal {}

/// The path under `base` that `key` is downloaded to, or why it has none. It
/// has the platform's separators, so it is fit to be shown.
///
/// Keys are untrusted: whoever can write to the bucket chooses them. The
/// check reads the path's components after stripping and flattening,
/// because stripping can expose a leading `/` (`a//etc/x` without `a/`).
/// It looks only at the names, so it does not notice a symlink already
/// inside `base`.
pub fn local_path(
    base: &Path,
    key: &str,
    prefix_to_strip: &str,
    flatten: bool,
) -> Result<PathBuf, KeyRefusal> {
    let mut suffix = key
        .strip_prefix(prefix_to_strip)
        .ok_or(KeyRefusal::OutsidePrefix)?
        .to_string();
    if flatten {
        suffix = suffix.replace(std::path::is_separator, "-");
    }
    let mut names_a_file = false;
    for component in Path::new(&suffix).components() {
        match component {
            Component::Normal(_) => names_a_file = true,
            Component::CurDir => {}
            Component::ParentDir => return Err(KeyRefusal::ParentDir),
            Component::RootDir => return Err(KeyRefusal::Absolute),
            Component::Prefix(_) => return Err(KeyRefusal::DriveOrShare),
        }
    }
    if !names_a_file {
        return Err(KeyRefusal::NoFileName);
    }
    // Windows reads a `/` as its own separator, and leaves it in the text. After
    // `\\?\` it is no separator.
    let base = match base.to_str() {
        Some(text) if cfg!(windows) && !text.starts_with(r"\\?\") => {
            PathBuf::from(text.replace('/', std::path::MAIN_SEPARATOR_STR))
        }
        _ => base.to_owned(),
    };
    Ok(base.join(suffix.replace('/', std::path::MAIN_SEPARATOR_STR)))
}

/// The common directory of the keys added so far: the longest string
/// ending in `/` that every one starts with, empty when there is none.
#[derive(Debug, Default)]
pub struct CommonDir {
    /// `None` until a key is added.
    dir: Option<String>,
}

impl CommonDir {
    pub fn add(&mut self, key: &str) {
        let dir = self.dir.get_or_insert_with(|| key.to_owned());
        let shared = dir
            .bytes()
            .zip(key.bytes())
            .take_while(|(a, b)| a == b)
            .count();
        // `shared` may fall inside a character. The end of a `/` never does.
        let end = dir.as_bytes()[..shared]
            .iter()
            .rposition(|b| *b == b'/')
            .map_or(0, |slash| slash + 1);
        dir.truncate(end);
    }

    pub fn as_str(&self) -> &str {
        self.dir.as_deref().unwrap_or_default()
    }
}

/// What `path_mode` strips from each key a pattern matched, given the
/// pattern's literal lead. Only [`PathMode::Shortest`] reads `common`,
/// which must then hold every key to be downloaded.
pub fn prefix_to_strip(lead: &LiteralLead, path_mode: PathMode, common: &CommonDir) -> String {
    match path_mode {
        PathMode::Abs | PathMode::Absolute => String::new(),
        PathMode::FromFirstGlob | PathMode::G => {
            // Whole directories only: the path component the first glob is
            // in is kept in full, so `foo*` saves `foobar` under that name.
            match lead.as_str().rsplit_once('/') {
                Some((directories, _)) => format!("{directories}/"),
                None => String::new(),
            }
        }
        PathMode::S | PathMode::Shortest => common.as_str().to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;
    use futures::FutureExt as _;
    use proptest::prelude::*;

    use super::fake::{Disk, DiskFault, FakeS3, names, object};
    use super::*;
    use crate::glob_matcher::{DEFAULT_MAX_PREFIXES, GlobOptions};
    use crate::run_control::{ErrorPolicy, StopCause};

    fn sized(key: &str, size: i64) -> S3Object {
        S3Object {
            size,
            ..object(key)
        }
    }

    #[test]
    fn a_failure_is_worded_from_its_cause_and_says_nothing_twice() {
        let error = anyhow::anyhow!("denied")
            .context("denied")
            .context("creating directory out")
            .context("downloading s3://b/k");
        check!(cause_first(&error) == "denied, creating directory out, downloading s3://b/k");
    }

    /// Queue `panics` and wait until its first chunk is written.
    async fn hold_one(queue: &DownloadQueue, downloads: &mut Downloads) {
        check!(queue.push(object("panics")) == Queued::Yes);
        check!(let Some(Notification::BytesDownloaded(4)) = downloads.recv().await);
    }

    #[tokio::test]
    async fn fail_fast_leaves_no_temporary_file() {
        let s3 = FakeS3::default();
        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::FailFast);
        let (queue, mut downloads) = s3.begin(&run, dir.path());
        hold_one(&queue, &mut downloads).await;
        // The file that must go is there to begin with.
        check!(names(dir.path()).len() == 1);

        check!(queue.push(object("missing")) == Queued::Yes);
        let failed = downloads.recv().await.unwrap();
        check!(let Notification::Failed(_) = &failed);
        check!(Tally::default().record(&failed, &run) == ReportOutcome::Stopped);
        run.drained().await;
        check!(names(dir.path()) == Vec::<String>::new());
    }

    /// Files that S3 never answers for end the run, which names the first of
    /// them, those not begun included.
    #[tokio::test(start_paused = true)]
    async fn a_download_with_no_answer_names_what_is_missing() {
        crate::stderr_capture::sink_to_buffer();
        let s3 = FakeS3 {
            max_retries: 10,
            ..FakeS3::default()
        };
        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = s3.begin(&run, dir.path());
        check!(queue.push(object("whole-1")) == Queued::Yes);
        // Many more than run at once, the last in order first.
        for i in (0..40).rev() {
            check!(queue.push(object(&format!("silent-{i:02}"))) == Queued::Yes);
        }
        drop(queue);
        let mut tally = Tally::default();
        while let Some(notification) = downloads.recv().await {
            let _ = tally.record(&notification, &run);
        }
        run.drained().await;
        check!(tally.files == 1);
        let end = run.end();
        check!(end.cause() == StopCause::NoAnswer);
        let (named, more) = end.unfinished().named();
        let first: Vec<String> = (0..10)
            .map(|i| format!("s3://bucket/silent-{i:02}"))
            .collect();
        check!(named.collect::<Vec<_>>() == first);
        check!(more == 30);
    }

    /// A search that gave up a part of what it asked leaves the downloads of the
    /// rest be, and the run still isn't complete.
    #[tokio::test]
    async fn a_stage_that_was_given_up_stops_no_download() {
        let s3 = FakeS3::default();
        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let stage = run.listing_token().stage();
        stage.unanswered(
            tokio::time::Instant::now(),
            &Lost::Subtree("s3://bucket/c/".to_owned()),
        );
        check!(stage.token().is_cancelled() && !run.listing_token().is_cancelled());
        let (queue, mut downloads) = s3.begin(&run, dir.path());
        check!(queue.push(object("whole-1")) == Queued::Yes);
        drop(queue);
        let mut tally = Tally::default();
        while let Some(notification) = downloads.recv().await {
            let _ = tally.record(&notification, &run);
        }
        run.drained().await;
        check!(tally.files == 1);
        let end = run.end();
        check!(end.cause() == StopCause::NoAnswer);
        check!(end.unfinished().named().0.collect::<Vec<_>>() == ["s3://bucket/c/"]);
    }

    /// No answer ends a run that would go on after any other failure, and is no
    /// failure of the one file that met it.
    #[test]
    fn no_answer_ends_a_run_that_keeps_going() {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let stopped = RetryError::<GetObjectError>::unanswered();
        let failed = Notification::Failed(anyhow::Error::new(stopped).context("s3://bkt/a"));
        let mut tally = Tally::default();
        check!(tally.record(&failed, &run) == ReportOutcome::Stopped);
        check!(tally.failed == 0);
        check!(run.end().cause() == StopCause::NoAnswer);
    }

    /// A download into a process that has as many files open as it may. It is
    /// a child, since the limit is for every test of a process.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn no_room_of_a_child() {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

        if std::env::var_os("TEST_NO_ROOM").is_none() {
            return;
        }
        let dir = assert_fs::TempDir::new().unwrap();
        let few = Rlimit {
            current: Some(64),
            maximum: getrlimit(Resource::Nofile).maximum,
        };
        setrlimit(Resource::Nofile, few).unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = FakeS3::default().begin(&run, dir.path());
        for is_released in [true, false] {
            let mut others = Vec::new();
            let full = loop {
                match std::fs::File::open(dir.path()) {
                    Ok(file) => others.push(file),
                    Err(e) => break e,
                }
            };
            check!(open_files::none_left(&full));
            let began = tokio::time::Instant::now();
            check!(queue.push(object("whole")) == Queued::Yes);
            if is_released {
                tokio::time::sleep(Duration::from_secs(5)).await;
                others.clear();
            }
            let saved = loop {
                match downloads.recv().await.unwrap() {
                    Notification::BytesDownloaded(_) => {}
                    Notification::ObjectDownloaded { .. } => break None,
                    Notification::Failed(e) => break Some(format!("{e:#}")),
                }
            };
            match saved {
                None => {
                    check!(is_released);
                }
                Some(error) => {
                    check!(
                        !is_released && error.contains("Too many open files"),
                        "{error}"
                    );
                    check!(began.elapsed() >= WAIT_FOR_ROOM);
                }
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_download_waits_for_room_for_its_file() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "download::tests::no_room_of_a_child"])
            .env("TEST_NO_ROOM", "yes")
            .output()
            .unwrap();
        check!(output.status.success(), "{output:?}");
    }

    /// The cancel comes while the file is being created, on the blocking
    /// pool: the run is over only once that has ended and the file is gone.
    #[tokio::test]
    async fn a_cancel_while_the_temporary_file_is_created_leaves_none() {
        let dir = assert_fs::TempDir::new().unwrap();
        let mut creating = DiskFault::hold(Disk::Create, dir.path());
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = FakeS3::default().begin(&run, dir.path());
        check!(queue.push(object("whole")) == Queued::Yes);
        creating.reached().await;
        check!(names(dir.path()).len() == 1);

        run.cancel();
        // Every task has been dropped.
        check!(let None = downloads.recv().await);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        check!(let None = run.drained().now_or_never());
        check!(names(dir.path()).len() == 1);
        check!(creating.is_held());
        creating.release();
        run.drained().await;
        check!(names(dir.path()) == Vec::<String>::new());
    }

    /// A panic in each filesystem call is that download's loss, once, and
    /// the others go on.
    #[tokio::test]
    async fn a_panic_in_a_filesystem_call_is_the_downloads_loss() {
        for call in [Disk::MakeDir, Disk::Create, Disk::Persist] {
            let dir = assert_fs::TempDir::new().unwrap();
            let _fault = DiskFault::panic(call, &dir.path().join("a"));
            let run = RunControl::new(ErrorPolicy::KeepGoing);
            let (queue, mut downloads) = FakeS3::default().begin(&run, dir.path());
            check!(queue.push(object("a/whole")) == Queued::Yes);
            check!(queue.push(object("b/whole")) == Queued::Yes);
            drop(queue);
            let mut tally = Tally::default();
            while let Some(n) = downloads.recv().await {
                check!(tally.record(&n, &run) == ReportOutcome::Continue);
            }
            run.drained().await;
            let lost = [Lost::Download("s3://bucket/a/whole".to_owned())];
            check!(
                run.end().into_parts() == (StopCause::None, lost.to_vec()),
                "{call:?}"
            );
            check!((tally.files, tally.failed) == (1, 0), "{call:?}");
            check!(names(&dir.path().join("b")) == ["whole"]);
            if call != Disk::MakeDir {
                check!(
                    names(&dir.path().join("a")) == Vec::<String>::new(),
                    "{call:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_panicked_download_leaves_no_temporary_file() {
        let s3 = FakeS3::default();
        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = s3.begin(&run, dir.path());
        hold_one(&queue, &mut downloads).await;
        check!(names(dir.path()).len() == 1);

        s3.release.notify_one();
        drop(queue);
        check!(let None = downloads.recv().await);
        run.drained().await;
        check!(run.end().into_parts().1 == [Lost::Download("s3://bucket/panics".to_owned())]);
        check!(names(dir.path()) == Vec::<String>::new());
    }

    /// The held file ends exactly when `drain` asks whether the run is
    /// over. The workers finish it while this thread waits inside `drain`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_counts_everything_before_it_gives_the_end() {
        let s3 = FakeS3::default();
        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = s3.begin(&run, dir.path());
        check!(queue.push(sized("held", 8)) == Queued::Yes);
        let first = downloads.recv().await.unwrap();
        let mut tally = Tally::default();
        let _ = tally.record(&first, &run);
        check!(queue.push(sized("whole", 5)) == Queued::Yes);
        check!(queue.push(object("missing")) == Queued::Yes);
        drop(queue);
        check!(let None = downloads.drain(&mut tally, &run));
        check!(tally.files < 2);

        let end = downloads.drain_asking(&mut tally, &run, || {
            s3.release.notify_one();
            while !run.is_over() {
                std::thread::yield_now();
            }
            true
        });
        check!(end.unwrap().into_parts() == (StopCause::None, Vec::new()));
        check!((tally.files, tally.bytes, tally.received) == (2, 13, 13));
        check!(tally.failed == 1);
        let error = tally.first_error.unwrap_or_default();
        check!(error == "NoSuchKey, downloading s3://bucket/missing");
        check!(let None = downloads.recv().await);
    }

    /// Two processes downloading into one directory are two runs that
    /// share nothing.
    #[tokio::test]
    async fn two_runs_into_one_directory_use_their_own_temporary_files() {
        let s3 = FakeS3::default();
        let dir = assert_fs::TempDir::new().unwrap();
        let runs = [(); 2].map(|()| RunControl::new(ErrorPolicy::KeepGoing));
        let mut live = Vec::new();
        for run in &runs {
            let (queue, mut downloads) = s3.begin(run, dir.path());
            hold_one(&queue, &mut downloads).await;
            live.push((queue, downloads));
        }
        let temporary = names(dir.path());
        check!(temporary.len() == 2, "{temporary:?}");
        check!(temporary.iter().all(|n| n.starts_with(".s3glob-tmp-")));
    }

    /// A temporary file's own default is `0o600`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_finished_file_is_counted_and_has_the_mode_of_any_new_file() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = assert_fs::TempDir::new().unwrap();
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, mut downloads) = FakeS3::default().begin(&run, dir.path());
        check!(queue.push(object("whole")) == Queued::Yes);
        drop(queue);
        let mut tally = Tally::default();
        while let Some(n) = downloads.recv().await {
            check!(tally.record(&n, &run) == ReportOutcome::Continue);
        }
        check!((tally.files, tally.received) == (1, 5));
        let file = dir.path().join("whole");
        check!(std::fs::read(&file).unwrap() == b"whole");

        let created = dir.path().join("created");
        std::fs::File::create(&created).unwrap();
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode();
        check!(mode(&file) == mode(&created));
    }

    /// The longest string ending in `/` that every key starts with, or
    /// the empty string.
    fn common_dir_from_scratch(keys: &[String]) -> &str {
        let Some(first) = keys.first() else {
            return "";
        };
        first
            .match_indices('/')
            .map(|(at, slash)| &first[..at + slash.len()])
            .rfind(|dir| keys.iter().all(|key| key.starts_with(dir)))
            .unwrap_or("")
    }

    proptest! {
        #![proptest_config(crate::proptest_support::config(256))]

        /// Keys branch off one stem at any character of it, so they often
        /// share a directory, may be prefixes of each other, and may
        /// differ inside a multi-byte character (`é` and `è` share their
        /// first byte).
        #[test]
        fn prop_the_common_directory_matches_a_from_scratch_one(
            stem in "[a/éè日]{0,8}",
            branches in prop::collection::vec((0..=8_usize, "[a/éè日]{0,4}"), 1..6),
        ) {
            let keys: Vec<String> = branches
                .iter()
                .map(|(shared, rest)| stem.chars().take(*shared).chain(rest.chars()).collect())
                .collect();
            let mut common = CommonDir::default();
            prop_assert_eq!(common.as_str(), common_dir_from_scratch(&[]));
            for (i, key) in keys.iter().enumerate() {
                common.add(key);
                prop_assert_eq!(common.as_str(), common_dir_from_scratch(&keys[..=i]));
            }
        }
    }

    /// Once the run's root has fired, the pools refuse work instead of
    /// panicking on their closed queue.
    #[tokio::test]
    async fn stopped_pools_refuse_work() {
        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (queue, _downloads) = FakeS3::default().begin(&run, Path::new("unused"));
        run.cancel();
        // Let the pools' tasks see the cancel and drop their queues.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        check!(queue.push(object("whole")) == Queued::RunStopped);
    }

    /// [`prefix_to_strip`] of a pattern's text, read by the real parser.
    fn strip(pattern: &str, mode: PathMode, common: &CommonDir) -> String {
        let options = GlobOptions {
            delimiter: '/',
            cross_delim: true,
            max_prefixes: DEFAULT_MAX_PREFIXES,
            min_prefixes: 0,
            max_parallelism: 1,
        };
        let matcher = options.matcher(pattern).unwrap();
        prefix_to_strip(matcher.literal_lead(), mode, common)
    }

    macro_rules! assert_prefix_to_strip {
        ($pattern:expr, $path_mode:expr, $expected:expr) => {
            let actual = strip($pattern, $path_mode, &CommonDir::default());
            assert2::check!(
                actual == $expected,
                "input: {} path_mode: {:?}",
                $pattern,
                $path_mode,
            );
        };
    }

    /// Where each key goes under `dest`, or why it is refused, with the
    /// prefix each path mode strips. For `shortest` the key is the only
    /// match, so everything up to its last `/` is stripped.
    #[test]
    fn local_path_stays_inside_the_destination() {
        use KeyRefusal::*;
        use PathMode::{Absolute as Abs, FromFirstGlob as Glob, Shortest};

        type Case = (
            PathMode,
            bool,
            &'static str,
            &'static str,
            Result<&'static str, KeyRefusal>,
        );
        let cases: &[Case] = &[
            // Written where the key says.
            (Glob, false, "a/**", "a/b/c", Ok("dest/b/c")),
            (Glob, false, "a/**", "a/b//c", Ok("dest/b//c")),
            (Glob, false, "a/**", "a/b/./c", Ok("dest/b/./c")),
            (Glob, false, "a/**", "a/b..c/...", Ok("dest/b..c/...")),
            (Abs, false, "a/**", "a//b", Ok("dest/a//b")),
            (Shortest, false, "a/**", "a/../b", Ok("dest/b")),
            (Shortest, false, "a/**", "a//b", Ok("dest/b")),
            // `..`, at every position.
            (Glob, false, "a/**", "a/../b", Err(ParentDir)),
            (Glob, false, "a/**", "a/b/../c", Err(ParentDir)),
            (Glob, false, "a/**", "a/b/..", Err(ParentDir)),
            (Abs, false, "**", "../b", Err(ParentDir)),
            (Abs, false, "a/**", "a/../../b", Err(ParentDir)),
            (Shortest, false, "a/**", "a/..", Err(ParentDir)),
            (Glob, true, "a/**", "a/..", Err(ParentDir)),
            // Absolute, from the key itself or from stripping.
            (Glob, false, "a/**", "a//b/c", Err(Absolute)),
            (Glob, false, "**", "/b/c", Err(Absolute)),
            (Abs, false, "**", "/b/c", Err(Absolute)),
            // Flattened to one name, so no `..` and no root is left.
            (Glob, true, "a/**", "a/b/c", Ok("dest/b-c")),
            (Glob, true, "a/**", "a/../b", Ok("dest/..-b")),
            (Glob, true, "a/**", "a//b/c", Ok("dest/-b-c")),
            (Abs, true, "a/**", "a/../b", Ok("dest/a-..-b")),
            (Shortest, true, "a/**", "a/b", Ok("dest/b")),
            // The destination itself.
            (Glob, false, "a/**", "a/", Err(NoFileName)),
            (Glob, false, "a/**", "a/.", Err(NoFileName)),
            (Shortest, false, "a/**", "a/b/", Err(NoFileName)),
        ];
        // Flattening replaces every separator of the platform's, `\` only on
        // Windows.
        #[cfg(unix)]
        let platform: &[Case] = &[(Glob, true, "a/**", r"a/b\c", Ok(r"dest/b\c"))];
        #[cfg(windows)]
        let platform: &[Case] = &[
            (Glob, false, "a/**", "a/C:/b", Err(DriveOrShare)),
            (Glob, false, "a/**", "a/C:b", Err(DriveOrShare)),
            (Glob, false, "a/**", r"a/\\host\share\b", Err(DriveOrShare)),
            (Glob, false, "a/**", r"a/b\..\c", Err(ParentDir)),
            (Glob, true, "a/**", r"a/b\c/d", Ok("dest/b-c-d")),
            (Glob, true, "a/**", r"a/b\..\c", Ok("dest/b-..-c")),
            (Glob, true, "a/**", "a/C:/b", Err(DriveOrShare)),
        ];
        for (mode, flatten, pattern, key, expected) in cases.iter().chain(platform) {
            let mut common = CommonDir::default();
            common.add(key);
            let prefix = strip(pattern, *mode, &common);
            let actual = local_path(Path::new("dest"), key, &prefix, *flatten);
            // As strings: `Path` equality ignores `//`, `/./` and, on
            // Windows, which separator it is.
            let actual = actual.map(|path| path.to_str().unwrap().to_owned());
            let expected = expected.map(|path| path.replace('/', std::path::MAIN_SEPARATOR_STR));
            assert2::check!(
                actual == expected,
                "{pattern} over {key:?}, {mode:?}, flatten: {flatten}"
            );
        }
        assert2::check!(local_path(Path::new("dest"), "b/c", "a/", false) == Err(OutsidePrefix));
        #[cfg(windows)]
        for (base, path) in [
            ("C:/to/x", r"C:\to\x\b\c"),
            ("../x/", r"..\x\b\c"),
            ("//server/share/x", r"\\server\share\x\b\c"),
            (r"\\?\C:\to", r"\\?\C:\to\b\c"),
        ] {
            let actual = local_path(Path::new(base), "b/c", "", false).unwrap();
            assert2::check!(actual.to_str() == Some(path));
        }
    }

    #[test]
    fn test_prefix_to_strip() {
        // Test absolute path mode
        assert_prefix_to_strip!("prefix/path/to/*.txt", PathMode::Absolute, "");
        assert_prefix_to_strip!("bucket/deep/path/*.txt", PathMode::Abs, "");

        // Test from-first-glob path mode
        assert_prefix_to_strip!(
            "prefix/path/to/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_prefix_to_strip!(
            "prefix/path/*/more/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/"
        );
        assert_prefix_to_strip!("prefix/*.txt", PathMode::FromFirstGlob, "prefix/");
        assert_prefix_to_strip!("*.txt", PathMode::FromFirstGlob, "");
        assert_prefix_to_strip!("prefix/a.txt", PathMode::FromFirstGlob, "prefix/");
        // Test with different glob characters
        assert_prefix_to_strip!(
            "prefix/path/to/[abc]/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_prefix_to_strip!(
            "prefix/path/to/?/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_prefix_to_strip!(
            "prefix/path/{a,b}/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/"
        );

        // ARCHITECTURE.md § Downloads: a part that can be only one text is
        // literal, however it is written.
        for (pattern, stripped) in [
            ("logs/weird/*", "logs/weird/"),
            ("logs/we[*]rd/*", "logs/we*rd/"),
            ("logs/[2]024/*", "logs/2024/"),
            ("logs/{a}/x*", "logs/a/"),
            ("logs/{a,a}/x*", "logs/a/"),
            ("logs[/]a/x*", "logs/a/"),
            ("logs/{a,b}/x*", "logs/"),
            // The brace is a glob, though both its texts start with `a/`.
            ("logs/{a/b,a/c}", "logs/"),
            ("logs/[!a]/x*", "logs/"),
            ("logs/**", "logs/"),
            ("logs/", "logs/"),
            // With no `/` before the first glob there is nothing to strip.
            ("foo*", ""),
            ("a.txt", ""),
            ("a[*]b.txt", ""),
        ] {
            assert_prefix_to_strip!(pattern, PathMode::FromFirstGlob, stripped);
            assert_prefix_to_strip!(pattern, PathMode::Absolute, "");
            assert_prefix_to_strip!(pattern, PathMode::Shortest, "");
        }
    }
}
