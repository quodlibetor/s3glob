//! `s3glob daemon`: a session served over a Unix socket, for test harnesses.
//!
//! ARCHITECTURE.md § *Daemon* is the design: the socket rules, the wire
//! protocol, the connection lifecycle (its state table is the spec for
//! [`drive`]), backpressure and shutdown. One `Cache<Bucket>` is shared by
//! every connection; each connection has its own `Session`. Nothing here
//! spawns: the accept loop and every connection run in the caller's task.

mod framer;
pub(crate) mod wire;

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{
    FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use futures_util::FutureExt as _;
use futures_util::future::LocalBoxFuture;
use futures_util::stream::{FuturesUnordered, Stream, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_util::codec::FramedRead;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::cache::Cache;
use crate::glob_matcher::GlobOptions;
use crate::listing::PageSource;
use crate::run_control::ErrorPolicy;
use crate::session::{QueryCanceller, QueryHandle, Session, SessionOptions, Supersession};
use framer::{Frame, LineFramer, MAX_REQUEST_LINE};
use wire::{CancelCause, CancelOutcome, ErrorCode, Reply, Request, RequestError, RequestId};

/// Replies a connection's writer channel holds before a send waits.
pub(crate) const WRITER_CAPACITY: usize = 64;
/// How long a waiting send goes with no line written before the
/// connection's queries are cancelled, and again before it is closed.
pub(crate) const SLOW_READER_GRACE: Duration = Duration::from_secs(10);
/// How long shutdown waits for connections to close.
pub(crate) const SHUTDOWN_BOUND: Duration = Duration::from_secs(5);

/// Whether a peer is served: only the daemon's own user is. The one
/// decider; the accept loop calls it with the uid it read at start.
pub(crate) fn peer_is_owner(peer_uid: u32, daemon_euid: u32) -> bool {
    peer_uid == daemon_euid
}

/// What every connection's session and queries are configured with.
#[derive(Clone, Debug)]
pub(crate) struct ConnectionConfig {
    pub glob_options: GlobOptions,
    pub error_policy: ErrorPolicy,
}

/// `s3glob daemon`: take the socket, serve until SIGINT or SIGTERM.
pub(crate) async fn run<S: PageSource>(
    socket: &Path,
    cache: Arc<Cache<S>>,
    config: ConnectionConfig,
) -> Result<()> {
    let euid = rustix::process::geteuid().as_raw();
    // Handlers go in before the socket can be reached, so a SIGTERM sent
    // as soon as the socket appears takes the clean path.
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .context("installing the SIGINT handler")?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing the SIGTERM handler")?;
    let (lock, listener, bound) = take_socket(socket, euid)?;
    info!(socket = %socket.display(), "daemon listening");
    let signals = futures_util::stream::poll_fn(move |cx| {
        if interrupt.poll_recv(cx).is_ready() || terminate.poll_recv(cx).is_ready() {
            std::task::Poll::Ready(Some(()))
        } else {
            std::task::Poll::Pending
        }
    });
    let end = serve(listener, cache, config, euid, signals, || {
        unlink_if_ours(socket, bound);
    })
    .await;
    drop(lock);
    match end {
        ServerEnd::Clean => Ok(()),
        ServerEnd::BoundExpired { open } => bail!(
            "{open} connection(s) still open after {}s; exiting anyway",
            SHUTDOWN_BOUND.as_secs()
        ),
        ServerEnd::SecondSignal { open } => {
            bail!("a second signal during shutdown; {open} connection(s) still open")
        }
    }
}

// ---------------------------------------------------------------------
// The socket
// ---------------------------------------------------------------------

/// Take the socket path: lock it, probe what is there, bind. Every step
/// runs under the lock, which the returned file holds.
fn take_socket(socket: &Path, euid: u32) -> Result<(File, UnixListener, BoundSocket)> {
    let lock = lock_socket_path(socket, euid)?;
    probe(socket)?;
    let (listener, bound) = bind(socket)?;
    Ok((lock, listener, bound))
}

/// `<path>.lock`, opened (created `0600` if missing) without following a
/// symlink, owned by `euid`, and locked exclusively without waiting. Held
/// for the daemon's life; the file is never removed.
fn lock_socket_path(socket: &Path, euid: u32) -> Result<File> {
    let lock_path = with_suffix(socket, ".lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed())
        .open(&lock_path)
        .with_context(|| format!("opening the lock file {}", lock_path.display()))?;
    let owner = file
        .metadata()
        .with_context(|| format!("reading the lock file {}", lock_path.display()))?
        .uid();
    if owner != euid {
        bail!(
            "the lock file {} is owned by uid {owner}, not this user (uid {euid})",
            lock_path.display()
        );
    }
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => bail!(
            "another daemon holds {}; it serves {}",
            lock_path.display(),
            socket.display()
        ),
        Err(std::fs::TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("locking {}", lock_path.display()))
        }
    }
}

/// Under the lock: a live socket at `socket` is refused, a stale one is
/// removed, and anything else is refused and left alone.
fn probe(socket: &Path) -> Result<()> {
    let meta = match std::fs::symlink_metadata(socket) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("checking {}", socket.display())),
    };
    if !meta.file_type().is_socket() {
        bail!(
            "{} exists and is not a socket; not touching it",
            socket.display()
        );
    }
    match std::os::unix::net::UnixStream::connect(socket) {
        Ok(_) => bail!(
            "a daemon is already listening on {} without holding its lock",
            socket.display()
        ),
        Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
            std::fs::remove_file(socket)
                .with_context(|| format!("removing the stale socket {}", socket.display()))?;
            Ok(())
        }
        Err(e) => Err(e).with_context(|| format!("probing {}", socket.display())),
    }
}

/// The bound socket's identity, so the exit unlink removes only it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BoundSocket {
    dev: u64,
    ino: u64,
}

/// Under the lock: bind `<path>.<pid>.tmp`, make it `0600`, rename it
/// onto `socket`, so the final path never has a looser mode.
fn bind(socket: &Path) -> Result<(UnixListener, BoundSocket)> {
    let temp = with_suffix(socket, &format!(".{}.tmp", std::process::id()));
    match std::fs::remove_file(&temp) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("removing {}", temp.display())),
    }
    let listener =
        UnixListener::bind(&temp).with_context(|| format!("binding {}", temp.display()))?;
    std::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("setting the mode of {}", temp.display()))?;
    std::fs::rename(&temp, socket)
        .with_context(|| format!("renaming {} to {}", temp.display(), socket.display()))?;
    let meta = std::fs::symlink_metadata(socket)
        .with_context(|| format!("reading {}", socket.display()))?;
    Ok((
        listener,
        BoundSocket {
            dev: meta.dev(),
            ino: meta.ino(),
        },
    ))
}

/// At exit, under the lock: remove `socket` only if it is still the one
/// this daemon bound.
fn unlink_if_ours(socket: &Path, bound: BoundSocket) {
    let Ok(meta) = std::fs::symlink_metadata(socket) else {
        return;
    };
    if (BoundSocket {
        dev: meta.dev(),
        ino: meta.ino(),
    }) != bound
    {
        warn!(socket = %socket.display(), "the socket path names another file now; leaving it");
        return;
    }
    if let Err(e) = std::fs::remove_file(socket) {
        warn!(socket = %socket.display(), "removing the socket: {e}");
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

// ---------------------------------------------------------------------
// Accepting and shutting down
// ---------------------------------------------------------------------

/// How the server loop ended.
#[derive(Debug, PartialEq, Eq)]
enum ServerEnd {
    /// Every connection closed within the bound.
    Clean,
    BoundExpired {
        open: usize,
    },
    SecondSignal {
        open: usize,
    },
}

/// Accept until the first `signals` item; then stop accepting, call
/// `stop_accepting` (the unlink), send the shutdown notice, and wait for
/// the connections, bounded by [`SHUTDOWN_BOUND`] and a second signal.
async fn serve<S: PageSource>(
    listener: UnixListener,
    cache: Arc<Cache<S>>,
    config: ConnectionConfig,
    euid: u32,
    signals: impl Stream<Item = ()>,
    stop_accepting: impl FnOnce(),
) -> ServerEnd {
    let notice = CancellationToken::new();
    let mut connections: FuturesUnordered<LocalBoxFuture<'static, ()>> = FuturesUnordered::new();
    let mut signals = std::pin::pin!(signals);
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    if admit(&stream, euid) {
                        connections.push(
                            serve_connection(stream, Arc::clone(&cache), config.clone(), notice.clone())
                                .boxed_local(),
                        );
                    }
                }
                Err(e) => warn!("accepting a connection failed: {e}"),
            },
            Some(()) = connections.next(), if !connections.is_empty() => {}
            _ = signals.next() => break,
        }
    }
    drop(listener);
    stop_accepting();
    notice.cancel();
    let bound = tokio::time::sleep(SHUTDOWN_BOUND);
    let mut bound = std::pin::pin!(bound);
    loop {
        tokio::select! {
            biased;
            _ = signals.next() => return ServerEnd::SecondSignal { open: connections.len() },
            () = &mut bound => return ServerEnd::BoundExpired { open: connections.len() },
            next = connections.next() => if next.is_none() {
                return ServerEnd::Clean;
            },
        }
    }
}

/// The accept rows: a peer whose credentials say it is the daemon's own
/// user is served; any other, or one whose credentials can't be read, is
/// closed with no reply.
fn admit(stream: &UnixStream, euid: u32) -> bool {
    match stream.peer_cred() {
        Ok(cred) if peer_is_owner(cred.uid(), euid) => true,
        Ok(cred) => {
            warn!(
                peer_uid = cred.uid(),
                "refusing a connection from another user"
            );
            false
        }
        Err(e) => {
            warn!("refusing a connection whose credentials can't be read: {e}");
            false
        }
    }
}

// ---------------------------------------------------------------------
// One connection
// ---------------------------------------------------------------------

/// One connection's whole life: its driver and its writer, joined. Returns
/// once both have, which is after every query of the connection finished.
async fn serve_connection<S: PageSource, IO: AsyncRead + AsyncWrite>(
    io: IO,
    cache: Arc<Cache<S>>,
    config: ConnectionConfig,
    notice: CancellationToken,
) {
    let ConnectionConfig {
        glob_options,
        error_policy,
    } = config;
    let session = Session::new(
        Arc::clone(&cache),
        SessionOptions {
            supersession: Supersession::CancelPrevious,
            error_policy,
        },
    );
    let (read, write) = tokio::io::split(io);
    let (tx, rx) = mpsc::channel(WRITER_CAPACITY);
    let (progress_tx, progress) = watch::channel(Instant::now());
    let close = CancellationToken::new();
    let connection = Connection {
        tx,
        progress,
        live: VecDeque::new(),
        notice,
        noticed: false,
        close: close.clone(),
    };
    let reader = FramedRead::new(read, LineFramer::new(MAX_REQUEST_LINE));
    tokio::join!(
        drive(connection, reader, &session, &cache, &glob_options),
        write_replies(write, rx, progress_tx, close),
    );
}

/// Writes each reply as one line, records when it finished each (its
/// progress), and closes the write half once the channel is drained and
/// closed. A failed write ends it, which the driver sees as the writer
/// gone. `close` ends it at once: the connection is `Closing`.
async fn write_replies<W: AsyncWrite>(
    write: W,
    mut rx: mpsc::Receiver<Reply>,
    progress: watch::Sender<Instant>,
    close: CancellationToken,
) {
    let mut write = std::pin::pin!(write);
    loop {
        let reply = tokio::select! {
            biased;
            () = close.cancelled() => return,
            reply = rx.recv() => match reply {
                Some(reply) => reply,
                None => break,
            },
        };
        let mut line = serde_json::to_vec(&reply)
            .expect("a Reply holds only strings, numbers, bools and nulls under string keys");
        line.push(b'\n');
        let wrote = tokio::select! {
            biased;
            () = close.cancelled() => return,
            wrote = async {
                write.write_all(&line).await?;
                write.flush().await
            } => wrote,
        };
        if wrote.is_err() {
            return;
        }
        progress.send_replace(Instant::now());
    }
    tokio::select! {
        () = close.cancelled() => {}
        _ = write.shutdown() => {}
    }
}

/// One live query of a connection.
struct Live {
    handle: QueryHandle,
    canceller: QueryCanceller,
    id: RequestId,
    /// The cause of the first cancel the connection made on it.
    cause: Option<CancelCause>,
}

/// What woke a waiting send, other than capacity.
enum Woke {
    Notice,
    Progress,
    Deadline,
}

/// Whether a send reached the writer's channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
enum Sent {
    Sent,
    /// The writer has ended (a write failed), or the second no-progress
    /// deadline passed: the connection goes to `Closing`.
    WriterGone,
}

/// The connection's sending side and live queries. The only holder of the
/// writer channel's `Sender`, and the only writer of a cancel cause.
struct Connection {
    tx: mpsc::Sender<Reply>,
    /// When the writer last finished a line.
    progress: watch::Receiver<Instant>,
    /// Oldest first: one while streaming, two while superseding.
    live: VecDeque<Live>,
    notice: CancellationToken,
    /// The shutdown notice has been acted on (here or by the driver).
    noticed: bool,
    /// Ends the writer at once, for `Closing`.
    close: CancellationToken,
}

impl Connection {
    /// Cancel every live query, and record `cause` on each that has no
    /// cause yet: the first cancel's cause wins.
    fn cancel_live(&mut self, cause: CancelCause) {
        for live in &mut self.live {
            live.canceller.cancel();
            if live.cause.is_none() {
                live.cause = Some(cause);
            }
        }
    }

    /// Queue `reply` for the writer. While the channel is full it waits,
    /// and applies the slow-reader rule and the shutdown notice itself
    /// (ARCHITECTURE.md § *Daemon › Backpressure*).
    async fn send(&mut self, reply: Reply) -> Sent {
        let reply = match self.tx.try_send(reply) {
            Ok(()) => return Sent::Sent,
            Err(mpsc::error::TrySendError::Closed(_)) => return Sent::WriterGone,
            Err(mpsc::error::TrySendError::Full(reply)) => reply,
        };
        // The deadline counts only time spent waiting: from the later of
        // the writer's last progress and when this wait (or, after the
        // first expiry, that expiry) began.
        let mut grace_from = Instant::now();
        let mut expired_once = false;
        loop {
            let deadline = self.progress.borrow_and_update().max(grace_from) + SLOW_READER_GRACE;
            let woke = tokio::select! {
                biased;
                permit = self.tx.reserve() => match permit {
                    Ok(permit) => {
                        permit.send(reply);
                        return Sent::Sent;
                    }
                    Err(_) => return Sent::WriterGone,
                },
                () = self.notice.cancelled(), if !self.noticed => Woke::Notice,
                changed = self.progress.changed() => match changed {
                    Ok(()) => Woke::Progress,
                    Err(_) => return Sent::WriterGone,
                },
                () = tokio::time::sleep_until(deadline), if !self.noticed => Woke::Deadline,
            };
            match woke {
                Woke::Notice => {
                    self.noticed = true;
                    self.cancel_live(CancelCause::Shutdown);
                }
                // The deadline is recomputed from the new progress.
                Woke::Progress => {}
                Woke::Deadline if expired_once => return Sent::WriterGone,
                Woke::Deadline => {
                    expired_once = true;
                    grace_from = Instant::now();
                    self.cancel_live(CancelCause::SlowReader);
                }
            }
        }
    }

    /// Finish the oldest live query and send its status.
    async fn finish_oldest(&mut self) -> Sent {
        let Some(Live {
            handle,
            canceller: _,
            id,
            cause,
        }) = self.live.pop_front()
        else {
            return Sent::Sent;
        };
        let status = handle.finish().await;
        self.send(Reply::status(&id, status, cause)).await
    }
}

/// The connection's states (ARCHITECTURE.md § *Daemon › The connection
/// lifecycle*). The queries each holds are `Connection::live`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Idle,
    Streaming,
    Superseding,
    ShuttingDown,
    Closing,
    Closed,
}

/// What `Idle` waits for.
enum IdleInput {
    Line(Frame),
    ReadEnd,
    Notice,
    WriterGone,
}

/// What `Streaming` waits for.
enum StreamingInput {
    Line(Frame),
    ReadEnd,
    Event(Reply),
    QueryEnded,
    Notice,
    WriterGone,
}

/// What `Superseding` waits for: the old query only; requests wait.
enum SupersedingInput {
    Event(Reply),
    QueryEnded,
    Notice,
    WriterGone,
}

/// What `ShuttingDown` waits for: the oldest query; requests and the
/// notice are not read.
enum ShuttingDownInput {
    Event(Reply),
    QueryEnded,
    NoQueryLeft,
    WriterGone,
}

fn read_input(frame: Option<io::Result<Frame>>) -> Result<Frame, ()> {
    match frame {
        Some(Ok(frame)) => Ok(frame),
        // EOF or a read error: the client is gone.
        Some(Err(_)) | None => Err(()),
    }
}

/// The connection's driver: one loop, one `match` over (state, input).
async fn drive<S: PageSource, R: AsyncRead>(
    mut conn: Connection,
    reader: FramedRead<R, LineFramer>,
    session: &Session<Cache<S>>,
    cache: &Cache<S>,
    glob_options: &GlobOptions,
) {
    let mut reader = std::pin::pin!(reader);
    let mut state = State::Idle;
    loop {
        state = match state {
            State::Idle => {
                let input = tokio::select! {
                    biased;
                    () = conn.notice.cancelled() => IdleInput::Notice,
                    () = conn.tx.closed() => IdleInput::WriterGone,
                    frame = reader.next() => match read_input(frame) {
                        Ok(frame) => IdleInput::Line(frame),
                        Err(()) => IdleInput::ReadEnd,
                    },
                };
                match input {
                    IdleInput::Line(frame) => {
                        on_line(
                            &mut conn,
                            frame,
                            Reading::Idle,
                            session,
                            cache,
                            glob_options,
                        )
                        .await
                    }
                    IdleInput::ReadEnd => {
                        conn.close.cancel();
                        State::Closed
                    }
                    IdleInput::Notice => {
                        conn.noticed = true;
                        conn.cancel_live(CancelCause::Shutdown);
                        State::ShuttingDown
                    }
                    IdleInput::WriterGone => State::Closing,
                }
            }
            State::Streaming => {
                // Requests before events: a cancel is acted on at once
                // even while a cache hit floods the query's events.
                let input = tokio::select! {
                    biased;
                    () = conn.notice.cancelled() => StreamingInput::Notice,
                    () = conn.tx.closed() => StreamingInput::WriterGone,
                    frame = reader.next() => match read_input(frame) {
                        Ok(frame) => StreamingInput::Line(frame),
                        Err(()) => StreamingInput::ReadEnd,
                    },
                    event = next_event(&mut conn.live) => match event {
                        Some(event) => StreamingInput::Event(event),
                        None => StreamingInput::QueryEnded,
                    },
                };
                match input {
                    StreamingInput::Line(frame) => {
                        on_line(
                            &mut conn,
                            frame,
                            Reading::Streaming,
                            session,
                            cache,
                            glob_options,
                        )
                        .await
                    }
                    StreamingInput::ReadEnd => State::Closing,
                    StreamingInput::Event(event) => {
                        let sent = conn.send(event).await;
                        after_send(&conn, sent, State::Streaming)
                    }
                    StreamingInput::QueryEnded => {
                        let sent = conn.finish_oldest().await;
                        after_send(&conn, sent, State::Idle)
                    }
                    StreamingInput::Notice => {
                        conn.noticed = true;
                        conn.cancel_live(CancelCause::Shutdown);
                        State::ShuttingDown
                    }
                    StreamingInput::WriterGone => State::Closing,
                }
            }
            State::Superseding => {
                let input = tokio::select! {
                    biased;
                    () = conn.notice.cancelled() => SupersedingInput::Notice,
                    () = conn.tx.closed() => SupersedingInput::WriterGone,
                    event = next_event(&mut conn.live) => match event {
                        Some(event) => SupersedingInput::Event(event),
                        None => SupersedingInput::QueryEnded,
                    },
                };
                match input {
                    SupersedingInput::Event(event) => {
                        let sent = conn.send(event).await;
                        after_send(&conn, sent, State::Superseding)
                    }
                    SupersedingInput::QueryEnded => {
                        let sent = conn.finish_oldest().await;
                        after_send(&conn, sent, State::Streaming)
                    }
                    SupersedingInput::Notice => {
                        conn.noticed = true;
                        conn.cancel_live(CancelCause::Shutdown);
                        State::ShuttingDown
                    }
                    SupersedingInput::WriterGone => State::Closing,
                }
            }
            State::ShuttingDown => {
                let input = if conn.live.is_empty() {
                    ShuttingDownInput::NoQueryLeft
                } else {
                    tokio::select! {
                        biased;
                        () = conn.tx.closed() => ShuttingDownInput::WriterGone,
                        event = next_event(&mut conn.live) => match event {
                            Some(event) => ShuttingDownInput::Event(event),
                            None => ShuttingDownInput::QueryEnded,
                        },
                    }
                };
                match input {
                    ShuttingDownInput::Event(event) => match conn.send(event).await {
                        Sent::Sent => State::ShuttingDown,
                        Sent::WriterGone => State::Closing,
                    },
                    ShuttingDownInput::QueryEnded => match conn.finish_oldest().await {
                        Sent::Sent => State::ShuttingDown,
                        Sent::WriterGone => State::Closing,
                    },
                    ShuttingDownInput::NoQueryLeft => {
                        // Dropping the connection drops the channel's only
                        // `Sender`: the writer drains, then closes the
                        // write half.
                        let _ = conn.send(Reply::shutdown()).await;
                        return;
                    }
                    ShuttingDownInput::WriterGone => State::Closing,
                }
            }
            State::Closing => {
                conn.close.cancel();
                for live in &conn.live {
                    live.canceller.cancel();
                }
                while let Some(live) = conn.live.pop_front() {
                    let _ = live.handle.finish().await;
                }
                State::Closed
            }
            State::Closed => return,
        };
    }
}

/// The oldest live query's next event, as its reply; `None` once it sends
/// nothing more. Pending forever if there is no live query, which no
/// state that selects on it allows.
async fn next_event(live: &mut VecDeque<Live>) -> Option<Reply> {
    match live.front_mut() {
        Some(live) => {
            let event = live.handle.next().await?;
            Some(Reply::event(&live.id, event))
        }
        None => std::future::pending().await,
    }
}

/// The state after a send made in `Idle`, `Streaming` or `Superseding`:
/// `Closing` if the writer is gone, `ShuttingDown` if the send saw the
/// notice, else `next`.
fn after_send(conn: &Connection, sent: Sent, next: State) -> State {
    match sent {
        Sent::WriterGone => State::Closing,
        Sent::Sent if conn.noticed => State::ShuttingDown,
        Sent::Sent => next,
    }
}

/// The states that read requests.
#[derive(Debug, Clone, Copy)]
enum Reading {
    Idle,
    Streaming,
}

impl Reading {
    fn state(self) -> State {
        match self {
            Self::Idle => State::Idle,
            Self::Streaming => State::Streaming,
        }
    }
}

/// A request line in `Idle` or `Streaming`.
async fn on_line<S: PageSource>(
    conn: &mut Connection,
    frame: Frame,
    reading: Reading,
    session: &Session<Cache<S>>,
    cache: &Cache<S>,
    glob_options: &GlobOptions,
) -> State {
    let request = match frame {
        Frame::Line(line) => wire::parse_request(&line),
        Frame::TooLong => Err(RequestError {
            id: None,
            code: ErrorCode::RequestTooLong,
            message: format!("a request line is at most {MAX_REQUEST_LINE} bytes"),
        }),
    };
    let (sent, next) = match request {
        Err(error) => (conn.send(Reply::error(error)).await, reading.state()),
        Ok(Request::Query { id, glob }) => {
            let next = match reading {
                Reading::Streaming => {
                    // Before `query_glob`, whose `CancelPrevious` cancel
                    // then finds the old query already cancelled.
                    conn.cancel_live(CancelCause::Superseded);
                    State::Superseding
                }
                Reading::Idle => State::Streaming,
            };
            let handle = session.query_glob(&glob, glob_options);
            conn.live.push_back(Live {
                canceller: handle.canceller(),
                handle,
                id,
                cause: None,
            });
            (Sent::Sent, next)
        }
        Ok(Request::Cancel { id, query }) => {
            let target = conn.live.front().is_some_and(|live| live.id == query);
            let outcome = if target {
                conn.cancel_live(CancelCause::Client);
                CancelOutcome::Accepted
            } else {
                CancelOutcome::NotRunning
            };
            (
                conn.send(Reply::cancel(&id, outcome)).await,
                reading.state(),
            )
        }
        Ok(Request::Stats { id }) => (
            conn.send(Reply::stats(&id, &cache.stats())).await,
            reading.state(),
        ),
    };
    after_send(conn, sent, next)
}

#[cfg(test)]
mod tests;
