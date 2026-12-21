use crate::glob_matcher::GLOB_CHARS;

use super::PathMode;
use super::S3Object;
use super::add_atomic;
use crate::bucket::Bucket;
use crate::run_control::{Lost, RunToken};
use anyhow::{Context as _, Result};
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;

use crate::spawn::spawn_until_cancelled;

/// A collection of pools for downloading objects
///
/// The general idea is that we want to saturate pretty fast internet,
/// while still prioritizing completing downloads over starting a lot of
/// concurrent downloads.
///
/// So, we have different numbers of parallel downloads allowed simultaneously
/// (e.g. 500 parallel for objects that are less than 200kb, but 4 for objects
/// that are over 10mb).
///
/// These numbers are loosely based on my experience, I haven't done a ton of
/// benchmarking.
pub(crate) struct DlPools {
    pub(crate) two_hundred_kb: UnboundedSender<(Downloader, S3Object)>,
    pub(crate) one_mb: UnboundedSender<(Downloader, S3Object)>,
    pub(crate) ten_mb: UnboundedSender<(Downloader, S3Object)>,
    pub(crate) more: UnboundedSender<(Downloader, S3Object)>,
}

impl DlPools {
    /// Create a new set of downloader pools, whose downloads are dropped
    /// when `token` fires.
    pub(crate) fn new(max_parallelism: usize, token: &RunToken) -> DlPools {
        let (two_hundred_kb, rx) = tokio::sync::mpsc::unbounded_channel();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(max_parallelism.min(500)));
        start_threadpool(semaphore, rx, token);
        let (one_mb, rx) = tokio::sync::mpsc::unbounded_channel();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(max_parallelism.min(50)));
        start_threadpool(semaphore, rx, token);

        let (ten_mb, rx) = tokio::sync::mpsc::unbounded_channel();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(max_parallelism.min(10)));
        start_threadpool(semaphore, rx, token);

        let (more, rx) = tokio::sync::mpsc::unbounded_channel();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(max_parallelism.min(5)));
        start_threadpool(semaphore, rx, token);

        Self {
            two_hundred_kb,
            one_mb,
            ten_mb,
            more,
        }
    }

    /// Queue `object` for download. Answers `RunStopped` once the pools'
    /// task has stopped taking work after its token fired; a call made just
    /// after the token fires, before that task has stopped, can still
    /// answer `Yes`.
    pub(crate) fn download_object(&self, dl: Downloader, object: S3Object) -> Queued {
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
        match tx.send((dl, object)) {
            Ok(()) => Queued::Yes,
            Err(_) => Queued::RunStopped,
        }
    }
}

/// Whether [`DlPools::download_object`] took the object.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Queued {
    Yes,
    /// The run stopped; nothing more will be downloaded.
    RunStopped,
}

pub(crate) fn start_threadpool(
    semaphore: Arc<tokio::sync::Semaphore>,
    mut rx: UnboundedReceiver<(Downloader, S3Object)>,
    token: &RunToken,
) {
    let inner = token.clone();
    spawn_until_cancelled(token, Lost::PendingDownloads, async move {
        while let Some((dl, obj)) = rx.recv().await {
            let permit = semaphore.clone().acquire_owned().await;
            let lost = Lost::Download(dl.bucket.uri(&obj.key));
            spawn_until_cancelled(&inner, lost, async move {
                dl.download_object(obj).await;
                drop(permit);
            });
        }
    });
}

#[derive(Debug)]
pub(crate) struct Downloader {
    pub(crate) bucket: Bucket,
    pub(crate) prefix_to_strip: String,
    pub(crate) flatten: bool,
    pub(crate) base_path: PathBuf,
    pub(crate) obj_counter: Arc<AtomicUsize>,
    pub(crate) obj_id: usize,
    pub(crate) notifier: UnboundedSender<Notification>,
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

impl Downloader {
    pub(crate) fn new(
        bucket: Bucket,
        prefix_to_strip: String,
        flatten: bool,
        base_path: PathBuf,
        notifier: UnboundedSender<Notification>,
    ) -> Self {
        Self {
            bucket,
            obj_counter: Arc::new(AtomicUsize::new(0)),
            obj_id: 0,
            notifier,
            base_path,
            flatten,
            prefix_to_strip,
        }
    }

    /// Create a downloader that can safely download another object
    pub(crate) fn fresh(&self) -> Self {
        let obj_id = add_atomic(&self.obj_counter, 1);
        Self {
            bucket: self.bucket.clone(),
            obj_counter: Arc::clone(&self.obj_counter),
            obj_id,
            notifier: self.notifier.clone(),
            prefix_to_strip: self.prefix_to_strip.clone(),
            flatten: self.flatten,
            base_path: self.base_path.clone(),
        }
    }

    pub(crate) async fn download_object(self, obj: S3Object) {
        let notifier = self.notifier.clone();
        let key = obj.key.clone();
        let bucket = self.bucket.clone();
        let notification = match self.try_download_object(obj).await {
            Ok((object, local_path)) => Notification::ObjectDownloaded { object, local_path },
            Err(e) => Notification::Failed(e.context(format!("downloading {}", bucket.uri(&key)))),
        };
        // The receiver is gone only when the run already stopped (e.g.
        // --fail-fast), so there is nobody left to tell.
        let _ = notifier.send(notification);
    }

    async fn try_download_object(self, obj: S3Object) -> Result<(S3Object, PathBuf)> {
        // Decided before anything is created or requested.
        let path = local_path(
            &self.base_path,
            &obj.key,
            &self.prefix_to_strip,
            self.flatten,
        )?;
        let dir = path.parent().unwrap();
        std::fs::create_dir_all(dir)
            .with_context(|| format!("creating directory {}", dir.display()))?;
        // Only the request is retried: a failure while streaming the body
        // fails this download. The slot is held until the body is read, so
        // downloads count against the throttling-adjusted limit.
        let (mut response, _slot) = self.bucket.get_object(&obj.key).await?;
        let temp_path = path.with_extension(format!(".s3glob-tmp-{}", self.obj_id));
        let mut file = tokio::fs::File::create(&temp_path)
            .await
            .with_context(|| format!("creating file {}", temp_path.display()))?;
        let written = async {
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
            std::fs::rename(&temp_path, &path).with_context(|| {
                format!(
                    "renaming file {} -> {}",
                    temp_path.display(),
                    path.display()
                )
            })
        }
        .await;
        if written.is_err() {
            let _ = tokio::fs::remove_file(&temp_path).await;
        }
        written?;
        Ok((obj, path))
    }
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

pub(crate) fn extract_prefix_to_strip(
    raw_pattern: &str,
    path_mode: PathMode,
    keys: &[S3Object],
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
        PathMode::S | PathMode::Shortest => {
            let Some(prefix) = keys.first() else {
                return String::new();
            };
            let mut prefix = prefix.key.to_string();
            for key_obj in &keys[1..] {
                prefix = prefix
                    .chars()
                    .zip(key_obj.key.chars())
                    .take_while(|(a, b)| a == b)
                    .map(|(a, _)| a)
                    .collect();
            }
            // get the prefix up to and including the last slash
            let suffix = prefix.chars().rev().take_while(|c| *c != '/').count();
            prefix.truncate(prefix.len() - suffix);
            prefix
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DlPools, Downloader, Queued};
    use crate::run_control::{ErrorPolicy, RunControl};

    /// Once the run's root has fired, the pools refuse work instead of
    /// panicking on their closed queue.
    #[tokio::test]
    async fn stopped_pools_refuse_work() {
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let pools = DlPools::new(1, control.root_token());
        let client = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::config::Builder::new()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .build(),
        );
        let bucket = crate::bucket::Bucket::new(
            client,
            crate::retry::Retrier::new(1, 0, std::time::Duration::from_millis(1)),
            "bucket".to_string(),
            None,
        );
        let (notifier, _notifications) = tokio::sync::mpsc::unbounded_channel();
        let dl = Downloader::new(bucket, String::new(), false, "unused".into(), notifier);
        control.cancel();
        // Let the pools' tasks see the cancel and drop their queues.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let object = crate::S3Object {
            key: "k".to_string(),
            size: 0,
            last_modified: aws_sdk_s3::primitives::DateTime::from_millis(0),
            etag: None,
            storage_class: None,
            checksum_algorithms: None,
            restore_status: None,
        };
        assert2::check!(pools.download_object(dl.fresh(), object) == Queued::RunStopped);
    }

    use aws_sdk_s3::primitives::DateTime;

    use super::*;

    macro_rules! assert_extract_prefix_to_strip {
        ($pattern:expr, $path_mode:expr, $expected:expr) => {
            let actual = extract_prefix_to_strip($pattern, $path_mode, &[]);
            assert2::check!(
                actual == $expected,
                "input: {} path_mode: {:?}",
                $pattern,
                $path_mode,
            );
        };
        ($pattern:expr, $path_mode:expr, $expected:expr, $keys:expr) => {
            let keys: &[S3Object] = $keys;
            let actual = extract_prefix_to_strip($pattern, $path_mode, keys);
            assert2::check!(
                actual == $expected,
                "input: {} path_mode: {:?} keys: {:?}",
                $pattern,
                $path_mode,
                keys,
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
            let object = S3Object {
                key: key.to_string(),
                size: 0,
                last_modified: DateTime::from_millis(0),
                etag: None,
                storage_class: None,
                checksum_algorithms: None,
                restore_status: None,
            };
            let prefix = extract_prefix_to_strip(pattern, *mode, &[object]);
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
    fn test_extract_prefix_to_strip() {
        // Test absolute path mode
        assert_extract_prefix_to_strip!("prefix/path/to/*.txt", PathMode::Absolute, "");
        assert_extract_prefix_to_strip!("bucket/deep/path/*.txt", PathMode::Abs, "");

        // Test from-first-glob path mode
        assert_extract_prefix_to_strip!(
            "prefix/path/to/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_extract_prefix_to_strip!(
            "prefix/path/*/more/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/"
        );
        assert_extract_prefix_to_strip!("prefix/*.txt", PathMode::FromFirstGlob, "prefix/");
        assert_extract_prefix_to_strip!("*.txt", PathMode::FromFirstGlob, "");
        assert_extract_prefix_to_strip!("prefix/a.txt", PathMode::FromFirstGlob, "prefix/");
        // Test with different glob characters
        assert_extract_prefix_to_strip!(
            "prefix/path/to/[abc]/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_extract_prefix_to_strip!(
            "prefix/path/to/?/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/to/"
        );
        assert_extract_prefix_to_strip!(
            "prefix/path/{a,b}/*.txt",
            PathMode::FromFirstGlob,
            "prefix/path/"
        );
    }

    #[test]
    fn test_extract_prefix_to_strip_shortest() {
        // Helper function to create S3Objects for testing
        fn make_objects(keys: &[&str]) -> Vec<S3Object> {
            keys.iter()
                .map(|&key| S3Object {
                    key: key.to_string(),
                    size: 0,
                    last_modified: DateTime::from_millis(0),
                    etag: None,
                    storage_class: None,
                    checksum_algorithms: None,
                    restore_status: None,
                })
                .collect()
        }

        // Different prefixes entirely - no common prefix
        assert_extract_prefix_to_strip!(
            "different/*/file*.txt",
            PathMode::Shortest,
            "",
            &make_objects(&["different/path/file1.txt", "alternate/path/file2.txt",])
        );

        // Partial prefix overlap
        assert_extract_prefix_to_strip!(
            "shared-prefix/*/data/*.txt",
            PathMode::Shortest,
            "",
            &make_objects(&[
                "shared-prefix/abc/data/file1.txt",
                "shared-prefix-extra/xyz/data/file2.txt",
            ])
        );

        // One path is a prefix of another
        assert_extract_prefix_to_strip!(
            "deep/nested/*/file*.txt",
            PathMode::Shortest,
            "deep/nested/path/",
            &make_objects(&[
                "deep/nested/path/file1.txt",
                "deep/nested/path/more/file2.txt",
            ])
        );

        // Empty prefix case - files in root
        assert_extract_prefix_to_strip!(
            "*.txt",
            PathMode::Shortest,
            "",
            &make_objects(&["file1.txt", "file2.txt",])
        );

        // Original test cases
        assert_extract_prefix_to_strip!(
            "prefix/2024-*/file*.txt",
            PathMode::Shortest,
            "prefix/",
            &make_objects(&[
                "prefix/2024-01/file1.txt",
                "prefix/2024-01/file2.txt",
                "prefix/2024-02/file2.txt",
            ])
        );

        assert_extract_prefix_to_strip!(
            "prefix/nested/*/file*.txt",
            PathMode::Shortest,
            "prefix/nested/",
            &make_objects(&["prefix/nested/a/file1.txt", "prefix/nested/b/file2.txt",])
        );

        assert_extract_prefix_to_strip!(
            "prefix/*/nested/*.txt",
            PathMode::Shortest,
            "prefix/a/nested/",
            &make_objects(&["prefix/a/nested/file1.txt", "prefix/a/nested/file2.txt",])
        );

        // Edge case: empty keys list
        assert_extract_prefix_to_strip!("any/pattern/*.txt", PathMode::Shortest, "", &[]);

        // Edge case: single key
        assert_extract_prefix_to_strip!(
            "single/path/*.txt",
            PathMode::Shortest,
            "single/path/",
            &make_objects(&["single/path/file.txt"])
        );
    }
}
