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

use anyhow::{Context as _, Result};
use tempfile::TempPath;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use super::PathMode;
use super::S3Object;
use crate::bucket::Bucket;
use crate::glob_matcher::GLOB_CHARS;
use crate::run_control::{FailureKind, Lost, ReportOutcome, RunControl, RunToken};
use crate::spawn::spawn_until_cancelled;

/// What every download of a run shares.
#[derive(Debug)]
pub(crate) struct Settings {
    /// Taken off the front of each key to make its local path.
    pub(crate) strip: String,
    pub(crate) flatten: bool,
    /// The destination directory.
    pub(crate) base: PathBuf,
    pub(crate) max_parallelism: usize,
}

/// Start the download pools on `run`'s root token and seal the run.
///
/// The pools must be the run's last spawn from outside its own tasks:
/// see [`RunControl::seal`].
pub(crate) fn begin(
    bucket: Bucket,
    run: &RunControl,
    settings: Settings,
) -> (DownloadQueue, Downloads) {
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
pub(crate) struct DownloadQueue {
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
    pub(crate) fn push(&self, object: S3Object) -> Queued {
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
pub(crate) enum Queued {
    Yes,
    /// The run stopped; nothing more will be downloaded.
    RunStopped,
}

fn start_pool(
    downloader: Arc<Downloader>,
    permits: Arc<tokio::sync::Semaphore>,
    mut rx: UnboundedReceiver<S3Object>,
    token: &RunToken,
) {
    let inner = token.clone();
    spawn_until_cancelled(token, Lost::PendingDownloads, async move {
        while let Some(object) = rx.recv().await {
            let permit = permits.clone().acquire_owned().await;
            let lost = Lost::Download(downloader.bucket.uri(&object.key));
            let downloader = Arc::clone(&downloader);
            spawn_until_cancelled(&inner, lost, async move {
                downloader.download_object(object).await;
                drop(permit);
            });
        }
    });
}

/// What a run's downloads report, as it happens.
pub(crate) struct Downloads {
    notifications: UnboundedReceiver<Notification>,
}

impl Downloads {
    /// The next notification, or `None` once the queue is dropped and every
    /// download has ended. A panicked download sends none, and its loss may
    /// be recorded only after this returns `None`: see
    /// [`RunControl::drained`].
    pub(crate) async fn recv(&mut self) -> Option<Notification> {
        self.notifications.recv().await
    }
}

#[derive(Debug)]
pub(crate) enum Notification {
    ObjectDownloaded {
        object: S3Object,
        local_path: PathBuf,
    },
    BytesDownloaded(usize),
    Failed(anyhow::Error),
}

/// What a run's downloads have done so far.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    /// Files completed.
    pub(crate) files: usize,
    /// Bytes written, those of unfinished and failed files included.
    pub(crate) received: usize,
}

impl Tally {
    /// Count `notification`, and report a failed download to `run`, whose
    /// answer says whether the downloads go on. Record each notification
    /// once.
    pub(crate) fn record(
        &mut self,
        notification: &Notification,
        run: &RunControl,
    ) -> ReportOutcome {
        match notification {
            Notification::ObjectDownloaded {
                object: _,
                local_path: _,
            } => {
                self.files += 1;
                ReportOutcome::Continue
            }
            Notification::BytesDownloaded(bytes) => {
                self.received += bytes;
                ReportOutcome::Continue
            }
            Notification::Failed(_) => run.report(FailureKind::Download),
        }
    }
}

/// Fetches and writes one run's objects. The run's [`Downloads`] ends when
/// the last holder of `notifier` is gone, so only the run's own tasks may
/// keep one of these.
#[derive(Debug)]
struct Downloader {
    bucket: Bucket,
    strip: String,
    flatten: bool,
    base: PathBuf,
    notifier: UnboundedSender<Notification>,
}

impl Downloader {
    async fn download_object(&self, object: S3Object) {
        let notification = match self.try_download_object(&object.key).await {
            Ok(local_path) => Notification::ObjectDownloaded { object, local_path },
            Err(e) => Notification::Failed(
                e.context(format!("downloading {}", self.bucket.uri(&object.key))),
            ),
        };
        // The receiver is gone only when the run already stopped (e.g.
        // --fail-fast), so there is nobody left to tell.
        let _ = self.notifier.send(notification);
    }

    async fn try_download_object(&self, key: &str) -> Result<PathBuf> {
        // Decided before anything is created or requested.
        let path = local_path(&self.base, key, &self.strip, self.flatten)?;
        let dir = path.parent().unwrap();
        std::fs::create_dir_all(dir)
            .with_context(|| format!("creating directory {}", dir.display()))?;
        // Only the request is retried: a failure while streaming the body
        // fails this download. The slot is held until the body is read, so
        // downloads count against the throttling-adjusted limit.
        let (mut response, _slot) = self.bucket.get_object(key).await?;
        let (file, temp_path) = temporary_file(dir)?;
        // Declared after `temp_path`, so an early end closes this handle
        // before it removes the file. A write still in flight can hold the
        // file open a little longer.
        let mut file = tokio::fs::File::from_std(file);
        while let Some(bytes) = response.body.try_next().await? {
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
        drop(file);
        temp_path.persist(&path).map_err(|e| {
            let context = format!("renaming file {} -> {}", e.path.display(), path.display());
            anyhow::Error::new(e.error).context(context)
        })?;
        Ok(path)
    }
}

/// A new file in `dir`, removed when its [`TempPath`] is dropped.
///
/// Synchronous, so a task dropped at an `.await` can't have created the
/// file without owning its `TempPath`. The name is random, so another
/// download into `dir`, in this process or another, has its own file.
fn temporary_file(dir: &Path) -> Result<(std::fs::File, TempPath)> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".s3glob-tmp-");
    // The mode `File::create` asks for, less the umask: the finished file
    // keeps it, and `tempfile`'s default is `0o600`.
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    let file = builder
        .tempfile_in(dir)
        .with_context(|| format!("creating a temporary file in {}", dir.display()))?;
    Ok(file.into_parts())
}

/// Why a key has no local path inside the destination directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyRefusal {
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

/// The path under `base` that `key` is downloaded to, or why it has none.
///
/// Keys are untrusted: whoever can write to the bucket chooses them. The
/// check reads the path's components after stripping and flattening,
/// because stripping can expose a leading `/` (`a//etc/x` without `a/`).
/// It looks only at the names, so it does not notice a symlink already
/// inside `base`.
pub(crate) fn local_path(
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
        suffix = suffix.replace(std::path::MAIN_SEPARATOR_STR, "-");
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
    Ok(base.join(suffix))
}

/// The common directory of the keys added so far: the longest string
/// ending in `/` that every one starts with, empty when there is none.
#[derive(Debug, Default)]
pub(crate) struct CommonDir {
    /// `None` until a key is added.
    dir: Option<String>,
}

impl CommonDir {
    pub(crate) fn add(&mut self, key: &str) {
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

    pub(crate) fn as_str(&self) -> &str {
        self.dir.as_deref().unwrap_or_default()
    }
}

/// What `path_mode` strips from each key `raw_pattern` matched. Only
/// [`PathMode::Shortest`] reads `common`, which must then hold every key
/// to be downloaded.
pub(crate) fn prefix_to_strip(
    raw_pattern: &str,
    path_mode: PathMode,
    common: &CommonDir,
) -> String {
    match path_mode {
        PathMode::Abs | PathMode::Absolute => String::new(),
        PathMode::FromFirstGlob | PathMode::G => {
            let up_to_glob: String = raw_pattern
                .chars()
                .take_while(|c| !GLOB_CHARS.contains(c))
                .collect();
            // find the last slash in the prefix and only include that
            match up_to_glob.rfind('/') {
                Some(slash_idx) => up_to_glob[..slash_idx + 1].to_string(),
                None => up_to_glob,
            }
        }
        PathMode::S | PathMode::Shortest => common.as_str().to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use assert2::check;
    use aws_sdk_s3::primitives::DateTime;
    use aws_smithy_runtime_api::client::http::{
        HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
    };
    use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
    use aws_smithy_types::body::SdkBody;
    use bytes::Bytes;
    use futures::stream::{self, StreamExt as _};
    use http_body_util::StreamBody;
    use hyper::body::Frame;
    use proptest::prelude::*;

    use super::*;
    use crate::run_control::ErrorPolicy;

    /// An S3 whose `GetObject` answers by the key's file name:
    ///
    /// - `whole`: the body `whole`;
    /// - `panics`: one chunk, then a panic while the body is read, once
    ///   `release` is notified. Until then the download is in flight, with
    ///   a chunk written;
    /// - any other: `404 NoSuchKey`.
    #[derive(Clone, Debug, Default)]
    struct FakeS3 {
        release: Arc<tokio::sync::Notify>,
    }

    impl HttpConnector for FakeS3 {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let path = request.uri().split('?').next().unwrap();
            let (status, body) = match path.rsplit('/').next().unwrap() {
                "whole" => (200, SdkBody::from("whole")),
                "panics" => {
                    let release = Arc::clone(&self.release);
                    let chunk = stream::once(async { Bytes::from_static(b"part") });
                    let panic = stream::once(async move {
                        release.notified().await;
                        panic!("a body panicked, as the test asked")
                    });
                    let frames = chunk
                        .chain(panic)
                        .map(|b| Ok::<_, Infallible>(Frame::data(b)));
                    let body = StreamBody::new(frames);
                    (200, SdkBody::from_body_1_x(body))
                }
                _ => (404, SdkBody::from("<Error><Code>NoSuchKey</Code></Error>")),
            };
            HttpConnectorFuture::ready(Ok(HttpResponse::new(status.try_into().unwrap(), body)))
        }
    }

    impl HttpClient for FakeS3 {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    impl FakeS3 {
        fn bucket(&self) -> Bucket {
            let config = aws_sdk_s3::config::Builder::new()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .allow_no_auth()
                .http_client(self.clone())
                .build();
            Bucket::new(
                aws_sdk_s3::Client::from_conf(config),
                crate::retry::Retrier::new(8, 0, std::time::Duration::from_millis(1)),
                "bucket".to_owned(),
                None,
            )
        }

        /// Downloads of whole keys into `base`, on `run`.
        fn begin(&self, run: &RunControl, base: &Path) -> (DownloadQueue, Downloads) {
            let settings = Settings {
                strip: String::new(),
                flatten: false,
                base: base.to_owned(),
                max_parallelism: 8,
            };
            begin(self.bucket(), run, settings)
        }
    }

    fn object(key: &str) -> S3Object {
        S3Object {
            key: key.to_owned(),
            size: 0,
            last_modified: DateTime::from_millis(0),
            etag: None,
            storage_class: None,
            checksum_algorithms: None,
            restore_status: None,
        }
    }

    /// The names in `dir`, sorted.
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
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

    macro_rules! assert_prefix_to_strip {
        ($pattern:expr, $path_mode:expr, $expected:expr) => {
            let actual = prefix_to_strip($pattern, $path_mode, &CommonDir::default());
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
            // The destination itself.
            (Glob, false, "a/**", "a/", Err(NoFileName)),
            (Glob, false, "a/**", "a/.", Err(NoFileName)),
            (Shortest, false, "a/**", "a/b/", Err(NoFileName)),
        ];
        // Flattening replaces the platform's separator, `/` only on Unix.
        #[cfg(unix)]
        let platform: &[Case] = &[
            (Glob, true, "a/**", "a/../b", Ok("dest/..-b")),
            (Glob, true, "a/**", "a//b/c", Ok("dest/-b-c")),
            (Abs, true, "a/**", "a/../b", Ok("dest/a-..-b")),
            (Shortest, true, "a/**", "a/b", Ok("dest/b")),
        ];
        #[cfg(windows)]
        let platform: &[Case] = &[
            (Glob, false, "a/**", "a/C:/b", Err(DriveOrShare)),
            (Glob, false, "a/**", "a/C:b", Err(DriveOrShare)),
            (Glob, false, "a/**", r"a/\\host\share\b", Err(DriveOrShare)),
            (Glob, false, "a/**", r"a/b\..\c", Err(ParentDir)),
            (Glob, true, "a/**", "a/../b", Err(ParentDir)),
        ];
        for (mode, flatten, pattern, key, expected) in cases.iter().chain(platform) {
            let mut common = CommonDir::default();
            common.add(key);
            let prefix = prefix_to_strip(pattern, *mode, &common);
            let actual = local_path(Path::new("dest"), key, &prefix, *flatten);
            // As strings: `Path` equality ignores `//` and `/./`. Windows
            // joins with a backslash.
            let actual = actual.map(|p| p.to_str().unwrap().replace('\\', "/"));
            assert2::check!(
                actual.as_deref() == expected.as_ref().copied(),
                "{pattern} over {key:?}, {mode:?}, flatten: {flatten}"
            );
        }
        assert2::check!(local_path(Path::new("dest"), "b/c", "a/", false) == Err(OutsidePrefix));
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
    }
}
