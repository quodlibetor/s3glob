//! An in-memory S3 under the real client, for tests that download.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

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
use parking_lot::{Condvar, Mutex};

use super::{DownloadQueue, Downloads, Settings, begin};
use crate::app::look::fake::Objects;
use crate::bucket::Bucket;
use crate::object::S3Object;
use crate::run_control::RunControl;

/// An S3 whose `GetObject` answers for the [`Objects`] it has, and else by the key's
/// file name:
///
/// - `whole`, and any name that starts with `whole-`: the body `whole`;
/// - `held`, and any name that starts with `held-`: the chunk `part`, then
///   the chunk `done` once `release` is notified;
/// - `panics`: one chunk, then a panic while the body is read, once
///   `release` is notified. Until then the download is in flight, with a
///   chunk written;
/// - `silent`, and any name that starts with `silent-`: no answer;
/// - any other: `404 NoSuchKey`.
#[derive(Clone, Debug, Default)]
pub struct FakeS3 {
    pub max_retries: u32,
    pub release: Arc<tokio::sync::Notify>,
    pub objects: Objects,
    /// What its requests go through, if they share it with others.
    pub retrier: Option<crate::retry::Retrier>,
}

impl HttpConnector for FakeS3 {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        if let Some(answer) = self.objects.answer(&request) {
            return HttpConnectorFuture::ready(Ok(answer));
        }
        let path = request.uri().split('?').next().unwrap();
        let name = path.rsplit('/').next().unwrap();
        if name.starts_with("silent") {
            return HttpConnectorFuture::new(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Err(crate::retry::silent_connection())
            });
        }
        let (status, body) = match name.split('-').next().unwrap() {
            "whole" => (200, SdkBody::from("whole")),
            "held" => (200, self.held_body(|| Bytes::from_static(b"done"))),
            "panics" => (
                200,
                self.held_body(|| panic!("a body panicked, as the test asked")),
            ),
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
    /// The chunk `part`, then `last`'s once `release` is notified.
    fn held_body(&self, last: fn() -> Bytes) -> SdkBody {
        let release = Arc::clone(&self.release);
        let chunk = stream::once(async { Bytes::from_static(b"part") });
        let end = stream::once(async move {
            release.notified().await;
            last()
        });
        let frames = chunk
            .chain(end)
            .map(|b| Ok::<_, Infallible>(Frame::data(b)));
        SdkBody::from_body_1_x(StreamBody::new(frames))
    }

    pub fn bucket(&self) -> Bucket {
        let config =
            aws_sdk_s3::config::Builder::new()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .allow_no_auth()
                .http_client(self.clone())
                // A held body is stalled on purpose, and a paused clock makes
                // any wait look long.
                .stalled_stream_protection(
                    aws_sdk_s3::config::StalledStreamProtectionConfig::disabled(),
                )
                .build();
        Bucket::new(
            aws_sdk_s3::Client::from_conf(config),
            self.retrier.clone().unwrap_or_else(|| {
                crate::retry::Retrier::new(8, self.max_retries, Duration::from_millis(1))
            }),
            "bucket".to_owned(),
            None,
        )
    }

    /// Downloads of whole keys into `base`, on `run`.
    pub fn begin(&self, run: &RunControl, base: &Path) -> (DownloadQueue, Downloads) {
        let settings = Settings {
            strip: String::new(),
            flatten: false,
            base: base.to_owned(),
            max_parallelism: 8,
        };
        begin(self.bucket(), run, settings)
    }
}

/// A filesystem call of a download that a [`DiskFault`] can strike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disk {
    /// Before the file's directory is made.
    MakeDir,
    /// The temporary file has just been created.
    Create,
    /// Before the finished file is closed and renamed.
    Persist,
    /// Before a dropped temporary file is closed and removed.
    Remove,
}

/// A disk that hangs, or a panic, at one call of the downloads into one
/// directory, until this is dropped.
pub struct DiskFault {
    gate: Arc<Gate>,
    reached: tokio::sync::oneshot::Receiver<()>,
}

struct Gate {
    call: Disk,
    dir: PathBuf,
    panics: bool,
    reached: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    open: Mutex<bool>,
    opened: Condvar,
}

/// The faults in place, found by directory: each test has its own.
static FAULTS: Mutex<Vec<Arc<Gate>>> = Mutex::new(Vec::new());

/// How long a held call blocks if nothing releases it, so that a test whose
/// only worker it blocks fails and does not hang.
const HELD_AT_MOST: Duration = Duration::from_secs(10);

/// Strike the call `call` makes on `path`, if a [`DiskFault`] says so.
pub(crate) fn at_disk(call: Disk, path: &Path) {
    let dir = if call == Disk::MakeDir {
        path
    } else {
        path.parent().unwrap()
    };
    let gate = FAULTS
        .lock()
        .iter()
        .find(|gate| gate.call == call && gate.dir == dir)
        .cloned();
    let Some(gate) = gate else {
        return;
    };
    if gate.panics {
        panic!("a filesystem call panicked, as the test asked");
    }
    if let Some(reached) = gate.reached.lock().take() {
        let _ = reached.send(());
    }
    let mut open = gate.open.lock();
    gate.opened
        .wait_while_for(&mut open, |open| !*open, HELD_AT_MOST);
    *open = true;
}

impl DiskFault {
    /// Hold each `call` in `dir` until [`Self::release`].
    pub fn hold(call: Disk, dir: &Path) -> Self {
        Self::new(call, dir, false)
    }

    pub fn panic(call: Disk, dir: &Path) -> Self {
        Self::new(call, dir, true)
    }

    fn new(call: Disk, dir: &Path, panics: bool) -> Self {
        let (tx, reached) = tokio::sync::oneshot::channel();
        let gate = Arc::new(Gate {
            call,
            dir: dir.to_owned(),
            panics,
            reached: Mutex::new(Some(tx)),
            open: Mutex::new(false),
            opened: Condvar::new(),
        });
        FAULTS.lock().push(Arc::clone(&gate));
        DiskFault { gate, reached }
    }

    /// Completes once a call is being held.
    pub async fn reached(&mut self) {
        (&mut self.reached).await.unwrap();
    }

    /// Whether calls still hang: nothing has released them, and none has
    /// waited its longest.
    pub fn is_held(&self) -> bool {
        !*self.gate.open.lock()
    }

    pub fn release(&self) {
        *self.gate.open.lock() = true;
        self.gate.opened.notify_all();
    }
}

impl Drop for DiskFault {
    fn drop(&mut self) {
        self.release();
        FAULTS.lock().retain(|gate| !Arc::ptr_eq(gate, &self.gate));
    }
}

pub fn object(key: &str) -> S3Object {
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
pub fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}
