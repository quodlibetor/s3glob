//! Objects that [`FakeS3`](crate::download::fake::FakeS3) answers a part of, as S3
//! does or as it shouldn't.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::ops::Range;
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

/// What the body of an object sends at once.
const PIECE: usize = 10_000;

/// What a GET of a key gets.
#[derive(Debug, Clone)]
pub enum Reply {
    /// The object, as S3 answers: the range that was asked for, a 416 if it has none of
    /// it, or a 412 if another version was asked for. An empty `etag` is none.
    Object { bytes: Vec<u8>, etag: &'static str },
    /// As `Object`, whatever version was asked for.
    IgnoresMatch { bytes: Vec<u8>, etag: &'static str },
    /// As `Object`, but a body ends or waits, by `then`, before the byte `at` of the
    /// object.
    StopsAt {
        bytes: Vec<u8>,
        etag: &'static str,
        at: usize,
        then: Then,
    },
    /// All of it, whatever the range, with its size or without.
    IgnoresRange { bytes: Vec<u8>, says_size: bool },
    /// `begins`, then `x` without an end, and with this `Content-Range`.
    Endless {
        begins: Vec<u8>,
        range: Option<&'static str>,
    },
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

/// What a body does that doesn't go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Then {
    Breaks,
    /// Until [`Objects::release`] is notified.
    Waits,
}

/// A GET that came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Get {
    pub key: String,
    pub range: Option<String>,
    /// The ETag that it asked for, unquoted.
    pub etag: Option<String>,
    /// It asked for the whole object's checksum.
    pub checksum: bool,
}

/// Shared by its clones.
#[derive(Debug, Clone, Default)]
pub struct Objects {
    replies: Arc<Mutex<BTreeMap<String, Reply>>>,
    gets: Arc<Mutex<Vec<Get>>>,
    /// The bytes that endless bodies and those of objects have sent.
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
        let etag = header("if-match").map(|etag| etag.trim_matches('"').to_owned());
        self.gets.lock().push(Get {
            key: key.to_owned(),
            range: header("range"),
            etag: etag.clone(),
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
        let range = header("range").map_or(0..usize::MAX, |range| {
            let (from, last) = range["bytes=".len()..].split_once('-').unwrap();
            let last = last.parse().unwrap_or(usize::MAX - 1);
            from.parse().unwrap()..last.saturating_add(1)
        });
        let is_other = |is: &str| etag.as_deref().is_some_and(|etag| etag != is);
        let part = |bytes: &[u8], etag, stops| self.part(bytes, etag, range, stops);
        Some(match &reply {
            Reply::InTurn(_) => panic!("a turn is an answer"),
            Reply::Object { etag, .. } | Reply::StopsAt { etag, .. } if is_other(etag) => {
                let words = "<Error><Code>PreconditionFailed</Code></Error>";
                response(412, SdkBody::from(words))
            }
            Reply::Object { bytes, etag } | Reply::IgnoresMatch { bytes, etag } => {
                part(bytes, etag, None)
            }
            Reply::StopsAt {
                bytes,
                etag,
                at,
                then,
            } => part(bytes, etag, Some((*at, *then))),
            Reply::Held { bytes } => part(bytes, "e1", Some((0, Then::Waits))),
            Reply::IgnoresRange { bytes, says_size } => {
                let all = self.pieces(Bytes::from(bytes.clone()));
                let mut response = response(200, body(all));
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
            Reply::Endless { begins, range } => {
                let sent = Arc::clone(&self.sent);
                let rest = stream::repeat_with(move || {
                    sent.fetch_add(CHUNK, Ordering::SeqCst);
                    Bytes::from(vec![b'x'; CHUNK])
                });
                let chunks = self.pieces(Bytes::from(begins.clone())).chain(rest);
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

    /// `bytes` in pieces, each counted as it is sent.
    fn pieces(&self, bytes: Bytes) -> impl futures::Stream<Item = Bytes> + Send + use<> {
        let sent = Arc::clone(&self.sent);
        stream::iter((0..bytes.len()).step_by(PIECE)).map(move |at| {
            let piece = bytes.slice(at..bytes.len().min(at + PIECE));
            sent.fetch_add(piece.len(), Ordering::SeqCst);
            piece
        })
    }

    /// The `range` of `bytes`, as far as `stops` lets it come, with the checksum of the
    /// whole, as S3 may send it.
    fn part(
        &self,
        bytes: &[u8],
        etag: &str,
        range: Range<usize>,
        stops: Option<(usize, Then)>,
    ) -> HttpResponse {
        let (from, size) = (range.start, bytes.len());
        let end = range.end.min(size);
        if from >= end {
            let words = "<Error><Code>InvalidRange</Code><Message>The requested range is not \
                 satisfiable</Message></Error>";
            return response(416, SdkBody::from(words));
        }
        let part = Bytes::copy_from_slice(&bytes[from..end]);
        let stop = stops.map_or(part.len(), |(at, _)| {
            at.saturating_sub(from).min(part.len())
        });
        let rest = part.slice(stop..);
        let release = Arc::clone(&self.release);
        let waits = stops.is_some_and(|(_, then)| then == Then::Waits) && !rest.is_empty();
        let after = self.pieces(if waits { rest } else { Bytes::new() });
        let chunks = self.pieces(part.slice(..stop)).chain(
            stream::once(async move {
                if waits {
                    release.notified().await;
                }
                after
            })
            .flatten(),
        );
        let mut response = response(206, body(chunks));
        let headers = response.headers_mut();
        headers.insert("content-range", format!("bytes {from}-{}/{size}", end - 1));
        headers.insert("content-length", (end - from).to_string());
        if !etag.is_empty() {
            headers.insert("etag", format!("\"{etag}\""));
        }
        headers.insert("x-amz-checksum-crc32", WRONG_CHECKSUM);
        response
    }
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

/// A tar of `files` files of 1,000 bytes, `f/0` and so on, with its end mark.
pub fn tar_of(files: usize) -> Vec<u8> {
    let mut tar = Vec::new();
    for i in 0..files {
        tar.extend(tar_header(format!("f/{i}").as_bytes(), 1000, b'0'));
        tar.resize(tar.len() + 1024, b'x');
    }
    tar.resize(tar.len() + 1024, 0);
    tar
}

/// A tar of 200 files, 308.22 kB, of which only the first `at` bytes come, `then`.
pub fn cut_tar(at: usize, then: Then) -> Reply {
    Reply::StopsAt {
        bytes: tar_of(200),
        etag: "e1",
        at,
        then,
    }
}

/// A tar's header for a file or, by `kind`, for what else it may be.
pub fn tar_header(name: &[u8], size: u64, kind: u8) -> [u8; 512] {
    let mut header = [0; 512];
    let name = &name[..name.len().min(100)];
    header[..name.len()].copy_from_slice(name);
    for (at, field) in [(100, "0000644"), (108, "0000000"), (116, "0000000")] {
        header[at..at + 7].copy_from_slice(field.as_bytes());
    }
    if size < 1 << 33 {
        header[124..135].copy_from_slice(format!("{size:011o}").as_bytes());
    } else {
        header[124] = 0x80;
        header[128..136].copy_from_slice(&size.to_be_bytes());
    }
    // 2021-05-07T22:56:00Z.
    header[136..147].copy_from_slice(b"14045342600");
    header[156] = kind;
    header[257..265].copy_from_slice(b"ustar\x0000");
    seal(&mut header);
    header
}

/// Write the checksum of a tar's header.
pub fn seal(header: &mut [u8; 512]) {
    header[148..156].fill(b' ');
    let sum: u32 = header.iter().map(|&byte| u32::from(byte)).sum();
    header[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
}
