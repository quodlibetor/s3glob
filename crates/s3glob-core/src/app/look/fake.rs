//! Objects that [`FakeS3`](crate::download::fake::FakeS3) answers a part of, as S3
//! does or as it shouldn't.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use futures::stream::{self, StreamExt as _};
use http_body_util::StreamBody;
use hyper::body::Frame;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// What a body of no end sends at once.
const CHUNK: usize = 1000;

/// What a GET of a key gets.
#[derive(Debug, Clone)]
pub enum Reply {
    /// The object, as S3 answers: the range that was asked for, or a 416 if it has no
    /// first byte.
    Object { bytes: Vec<u8>, etag: &'static str },
    /// All of it, whatever the range, with its size or without.
    IgnoresRange { bytes: Vec<u8>, says_size: bool },
    /// `x` without an end, and with this `Content-Range`.
    Endless { range: Option<&'static str> },
    /// The range that was asked for, and no word of how long the object is.
    UnknownSize { bytes: Vec<u8> },
    /// As `Object`, once [`Objects::release`] is notified.
    Held { bytes: Vec<u8> },
    /// Says that it is longer than what comes: in its `Content-Length`, which the SDK
    /// checks, or only in its `Content-Range`.
    BreaksOff { bytes: Vec<u8>, by_range: bool },
    /// Each of these to one GET, and the last to all that follow.
    InTurn(Vec<Reply>),
    /// Panics while the body is read.
    Panics,
    Refuses {
        status: u16,
        /// S3's code and message; without them the body is empty.
        says: Option<(&'static str, &'static str)>,
    },
}

/// A GET that came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Get {
    pub key: String,
    pub range: Option<String>,
    /// It asked for the whole object's checksum.
    pub checksum: bool,
}

/// Shared by its clones.
#[derive(Debug, Clone, Default)]
pub struct Objects {
    replies: Arc<Mutex<BTreeMap<String, Reply>>>,
    gets: Arc<Mutex<Vec<Get>>>,
    /// The bytes that an endless body has sent.
    sent: Arc<AtomicUsize>,
    pub release: Arc<Notify>,
}

/// The date of every object here.
const MODIFIED: &str = "Fri, 02 Jan 2026 03:04:06 GMT";

/// A CRC of no object here.
const WRONG_CHECKSUM: &str = "AAAAAA==";

impl Objects {
    /// Answer a GET of `key` so from now on.
    pub fn put(&self, key: &str, reply: Reply) {
        self.replies.lock().insert(key.to_owned(), reply);
    }

    /// An object that S3 answers for.
    pub fn put_bytes(&self, key: &str, bytes: impl Into<Vec<u8>>) {
        let bytes = bytes.into();
        self.put(key, Reply::Object { bytes, etag: "e1" });
    }

    /// Every GET so far, of these keys and of others.
    pub fn gets(&self) -> Vec<Get> {
        self.gets.lock().clone()
    }

    pub fn sent(&self) -> usize {
        self.sent.load(Ordering::SeqCst)
    }

    /// The answer to a GET of `bucket/key`, if the key is here.
    pub(crate) fn answer(&self, request: &HttpRequest) -> Option<HttpResponse> {
        let path = request.uri().split('?').next()?;
        let key = path.split_once("//")?.1.split_once('/')?.1;
        let header = |name| request.headers().get(name).map(str::to_owned);
        self.gets.lock().push(Get {
            key: key.to_owned(),
            range: header("range"),
            checksum: header("x-amz-checksum-mode").is_some(),
        });
        let mut replies = self.replies.lock();
        // With the bucket in the host or in the path.
        let key = if replies.contains_key(key) {
            key
        } else {
            key.split_once('/')?.1
        };
        let reply = match replies.get_mut(key)? {
            Reply::InTurn(turns) if turns.len() > 1 => turns.remove(0),
            Reply::InTurn(turns) => turns.first()?.clone(),
            reply => reply.clone(),
        };
        let most = header("range")
            .and_then(|range| range.strip_prefix("bytes=0-")?.parse::<usize>().ok())
            .map_or(usize::MAX, |last| last + 1);
        Some(match &reply {
            Reply::InTurn(_) => panic!("a turn is an answer"),
            Reply::Object { bytes, etag } => part(bytes, etag, most, None),
            Reply::Held { bytes } => part(bytes, "e1", most, Some(Arc::clone(&self.release))),
            Reply::IgnoresRange { bytes, says_size } => {
                let mut response = response(200, SdkBody::from(bytes.clone()));
                if *says_size {
                    let size = bytes.len().to_string();
                    response.headers_mut().insert("content-length", size);
                }
                response
            }
            Reply::UnknownSize { bytes } => {
                let mut response = response(206, SdkBody::from(bytes.clone()));
                let range = format!("bytes 0-{}/*", bytes.len() - 1);
                response.headers_mut().insert("content-range", range);
                response
            }
            Reply::Endless { range } => {
                let sent = Arc::clone(&self.sent);
                let chunks = stream::repeat_with(move || {
                    sent.fetch_add(CHUNK, Ordering::SeqCst);
                    Bytes::from(vec![b'x'; CHUNK])
                });
                let mut response = response(200, body(chunks));
                if let Some(range) = *range {
                    response.headers_mut().insert("content-range", range);
                }
                response
            }
            Reply::BreaksOff { bytes, by_range } => {
                let mut response = response(206, SdkBody::from(bytes.clone()));
                let size = bytes.len() + 1;
                let (name, says) = if *by_range {
                    ("content-range", format!("bytes 0-{}/{size}", size - 1))
                } else {
                    ("content-length", size.to_string())
                };
                response.headers_mut().insert(name, says);
                response
            }
            Reply::Panics => {
                let chunk = || panic!("a body panicked, as the test asked");
                response(200, body(stream::repeat_with(chunk).take(1)))
            }
            Reply::Refuses { status, says } => {
                let words = says.map_or_else(String::new, |(code, message)| {
                    format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>")
                });
                response(*status, SdkBody::from(words))
            }
        })
    }
}

/// The first `most` of `bytes`, once `release` is notified, with the checksum of
/// the whole, as S3 may send it.
fn part(bytes: &[u8], etag: &str, most: usize, release: Option<Arc<Notify>>) -> HttpResponse {
    if bytes.is_empty() {
        let words = "<Error><Code>InvalidRange</Code><Message>The requested range is not \
             satisfiable</Message></Error>";
        return response(416, SdkBody::from(words));
    }
    let part = Bytes::copy_from_slice(&bytes[..bytes.len().min(most)]);
    let (last, size) = (part.len() - 1, bytes.len());
    let body = match release {
        None => SdkBody::from(part.to_vec()),
        Some(release) => body(stream::once(async move {
            release.notified().await;
            part
        })),
    };
    let mut response = response(206, body);
    let headers = response.headers_mut();
    headers.insert("content-range", format!("bytes 0-{last}/{size}"));
    headers.insert("content-length", (last + 1).to_string());
    headers.insert("etag", format!("\"{etag}\""));
    headers.insert("x-amz-checksum-crc32", WRONG_CHECKSUM);
    response
}

fn body(chunks: impl futures::Stream<Item = Bytes> + Send + 'static) -> SdkBody {
    let frames = chunks.map(|b| Ok::<_, Infallible>(Frame::data(b)));
    SdkBody::from_body_1_x(StreamBody::new(SyncStream(frames.boxed().into())))
}

/// The SDK wants a body that threads share. Only one ever polls it.
struct SyncStream<T>(Mutex<futures::stream::BoxStream<'static, T>>);

impl<T> futures::Stream for SyncStream<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        self.0.get_mut().poll_next_unpin(cx)
    }
}

fn response(status: u16, body: SdkBody) -> HttpResponse {
    let status = status.try_into().expect("a status that a test names");
    let mut response = HttpResponse::new(status, body);
    response.headers_mut().insert("last-modified", MODIFIED);
    response
}
