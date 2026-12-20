use crate::glob_matcher::GLOB_CHARS;

use super::PathMode;
use super::S3Object;
use super::add_atomic;
use crate::bucket::Bucket;
use crate::run_control::{Lost, RunToken};
use anyhow::{Context as _, Result};
use std::path::PathBuf;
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
        let mut key_suffix = obj
            .key
            .strip_prefix(&self.prefix_to_strip)
            .expect("all found objects will include the prefix")
            .to_string();
        if self.flatten {
            key_suffix = key_suffix.replace(std::path::MAIN_SEPARATOR_STR, "-");
        }
        let path = self.base_path.join(key_suffix);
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
