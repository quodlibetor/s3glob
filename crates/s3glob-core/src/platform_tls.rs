use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_runtime_api::http::Response as SmithyResponse;
use aws_smithy_types::body::SdkBody;
use hyper::Uri;
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{
    Connected, Connection, HttpConnector as HyperHttpConnector,
};
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use rustls_platform_verifier::BuilderVerifierExt as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tower::Service as _;

use crate::open_files;

type TlsConnector = HttpsConnector<HyperHttpConnector>;
type HyperClient = Client<AtMost<ConnectWithin<TlsConnector>>, SdkBody>;

/// Builds a [`SharedHttpClient`] that verifies TLS certificates using the
/// platform's native trust store (macOS Keychain, Windows Cert Store, etc.)
/// via `rustls-platform-verifier`.
///
/// It honours both of the SDK's [`HttpConnectorSettings`], as the SDK's own
/// client does: the connect timeout, and the read timeout, which is for all of
/// a request up to the head of its answer. The body has no limit here: the
/// SDK's stalled stream protection watches it, whatever the client.
///
/// It speaks HTTP/1.1 only, so that the read timeout is the server's alone. An
/// h2 connection carries all requests, and one past the server's limit of
/// streams waits in the client for another's body to end, which would count.
pub(crate) fn build() -> SharedHttpClient {
    // One for each request there can be, so that no request is without.
    build_with(open_files::requests_at_once(
        usize::MAX,
        open_files::Client::Ours,
    ))
}

/// [`build`], with at most `most` connections to one server.
fn build_with(most: usize) -> SharedHttpClient {
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("TLS protocol versions should be valid")
        .with_platform_verifier()
        .expect("platform TLS verifier should initialize")
        .with_no_client_auth();
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls_config)
        .https_or_http()
        .enable_http1()
        .build();
    SharedHttpClient::new(PlatformTlsClient {
        connector,
        most,
        clients: Mutex::default(),
    })
}

/// What took longer than its limit. The words are those of the SDK's own
/// client, by which `retry::silence` knows either's.
#[derive(Debug)]
enum TimedOut {
    /// Opening a connection, TCP and TLS handshake included.
    Connect(Duration),
    /// A request, up to the head of its answer.
    Read(Duration),
}

impl fmt::Display for TimedOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (what, limit) = match self {
            TimedOut::Connect(limit) => ("connect", limit),
            TimedOut::Read(limit) => ("read", limit),
        };
        write!(f, "HTTP {what} timeout occurred after {limit:?}")
    }
}

impl Error for TimedOut {}

/// Opens connections with `inner`, and fails with [`TimedOut::Connect`] when
/// one takes longer than `limit`. What is sent over an open connection is not
/// timed.
#[derive(Clone)]
struct ConnectWithin<C> {
    inner: C,
    limit: Option<Duration>,
}

impl<C, Destination> tower::Service<Destination> for ConnectWithin<C>
where
    C: tower::Service<Destination, Error = BoxError>,
    C::Future: Send + 'static,
{
    type Response = C::Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<C::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, to: Destination) -> Self::Future {
        let connecting = self.inner.call(to);
        let limit = self.limit;
        Box::pin(async move {
            match limit {
                Some(limit) => tokio::time::timeout(limit, connecting)
                    .await
                    .map_err(|_| TimedOut::Connect(limit))?,
                None => connecting.await,
            }
        })
    }
}

/// Opens connections with `inner`, and keeps at most `most` to one server at
/// once, idle ones included. hyper opens one for each request that finds none
/// idle, and keeps it when one that is returned serves the request first.
///
/// Another waits its turn before its [`ConnectWithin`] begins, or takes a
/// connection that is returned meanwhile. For each server on its own: an idle
/// connection to one is of no use to a request to another.
#[derive(Clone)]
struct AtMost<C> {
    inner: C,
    most: usize,
    servers: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
}

impl<C> tower::Service<Uri> for AtMost<C>
where
    C: tower::Service<Uri, Error = BoxError> + Clone + Send + 'static,
    C::Response: Send,
    C::Future: Send,
{
    type Response = Counted<C::Response>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        // `inner` is asked once it is its turn.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, to: Uri) -> Self::Future {
        let server = to.authority().map(ToString::to_string).unwrap_or_default();
        let turns =
            Arc::clone((self.servers.lock().entry(server)).or_insert_with(|| {
                Arc::new(Semaphore::new(self.most.min(Semaphore::MAX_PERMITS)))
            }));
        let mut inner = self.inner.clone();
        Box::pin(async move {
            let turn = turns.acquire_owned().await?;
            std::future::poll_fn(|cx| inner.poll_ready(cx)).await?;
            Ok(Counted {
                io: inner.call(to).await?,
                _turn: turn,
            })
        })
    }
}

/// A connection of [`AtMost`]'s, which ends its turn once it is closed.
struct Counted<T> {
    // Dropped in this order.
    io: T,
    _turn: OwnedSemaphorePermit,
}

impl<T: Connection> Connection for Counted<T> {
    fn connected(&self) -> Connected {
        self.io.connected()
    }
}

impl<T: Read + Unpin> Read for Counted<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: Write + Unpin> Write for Counted<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }
}

/// The SDK's name for an error of the hyper client.
fn connector_error(err: hyper_util::client::legacy::Error) -> ConnectorError {
    let mut cause: Option<&(dyn Error + 'static)> = Some(&err);
    while let Some(e) = cause {
        if e.is::<TimedOut>() {
            return ConnectorError::timeout(err.into());
        }
        cause = e.source();
    }
    ConnectorError::io(err.into())
}

#[derive(Clone)]
struct PlatformTlsConnector {
    client: HyperClient,
    read_limit: Option<Duration>,
}

impl fmt::Debug for PlatformTlsConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlatformTlsConnector").finish()
    }
}

impl HttpConnector for PlatformTlsConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let request = match request.try_into_http1x() {
            Ok(r) => r,
            Err(e) => return HttpConnectorFuture::ready(Err(ConnectorError::user(e.into()))),
        };
        let mut client = self.client.clone();
        let read_limit = self.read_limit;
        HttpConnectorFuture::new(async move {
            let answering = client.call(request);
            let answer = match read_limit {
                Some(limit) => tokio::time::timeout(limit, answering)
                    .await
                    .map_err(|_| ConnectorError::timeout(TimedOut::Read(limit).into()))?,
                None => answering.await,
            };
            let response = answer.map_err(connector_error)?.map(SdkBody::from_body_1_x);
            SmithyResponse::try_from(response).map_err(|e| ConnectorError::other(e.into(), None))
        })
    }
}

struct PlatformTlsClient {
    connector: TlsConnector,
    /// Of each of `clients`, the connections to one server.
    most: usize,
    /// The client for each connect timeout asked for so far. The SDK asks for
    /// a connector on every request, and a client holds the pool of open
    /// connections, so a new one each time would never reuse a connection.
    clients: Mutex<HashMap<Option<Duration>, HyperClient>>,
}

impl fmt::Debug for PlatformTlsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlatformTlsClient").finish_non_exhaustive()
    }
}

impl HttpClient for PlatformTlsClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        _components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        let limit = settings.connect_timeout();
        let client = self
            .clients
            .lock()
            .entry(limit)
            .or_insert_with(|| {
                Client::builder(TokioExecutor::new()).build(AtMost {
                    inner: ConnectWithin {
                        inner: self.connector.clone(),
                        limit,
                    },
                    most: self.most,
                    servers: Arc::default(),
                })
            })
            .clone();
        SharedHttpConnector::new(PlatformTlsConnector {
            client,
            read_limit: settings.read_timeout(),
        })
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::error::SdkError;
    use aws_sdk_s3::operation::head_bucket::HeadBucketError;
    use aws_smithy_types::retry::RetryConfig;
    use aws_smithy_types::timeout::TimeoutConfig;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::Instant;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(3);
    /// Far past every limit here, for a request that is never given up.
    const FOREVER: Duration = Duration::from_secs(600);

    /// One HeadBucket through the S3 client, with `limit` as its connect
    /// timeout, and how long it took.
    async fn head_bucket(
        http: &SharedHttpClient,
        endpoint: String,
        limit: Duration,
    ) -> (Result<(), SdkError<HeadBucketError>>, Duration) {
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .allow_no_auth()
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .timeout_config(TimeoutConfig::builder().connect_timeout(limit).build())
            .endpoint_url(endpoint)
            .http_client(http.clone())
            .build();
        let client = aws_sdk_s3::Client::from_conf(config);
        let start = Instant::now();
        let answer = tokio::time::timeout(FOREVER, client.head_bucket().bucket("bucket").send())
            .await
            .expect("the request was never given up");
        (answer.map(|_| ()), start.elapsed())
    }

    fn assert_given_up_at(
        limit: Duration,
        (answer, took): (Result<(), SdkError<HeadBucketError>>, Duration),
    ) {
        let err = answer.expect_err("nothing answered");
        assert!(
            matches!(&err, SdkError::DispatchFailure(d) if d.is_timeout()),
            "{err:?}"
        );
        assert!(
            limit <= took && took < limit * 2,
            "{took:?} for a limit of {limit:?}"
        );
    }

    /// Reads up to and including the blank line that ends a request.
    async fn read_request(conn: &mut TcpStream) {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(conn.read_u8().await.unwrap());
        }
    }

    #[tokio::test]
    async fn a_silent_tls_handshake_is_given_up_at_each_clients_limit() {
        let http = build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());

        for limit in [LIMIT, LIMIT * 5] {
            let silent = async {
                let (mut conn, _) = listener.accept().await.unwrap();
                // The client's first TLS message: TCP is done, and only the
                // handshake is left to wait for.
                conn.read_u8().await.unwrap();
                tokio::time::pause();
                conn
            };
            let (result, _conn) = tokio::join!(head_bucket(&http, endpoint.clone(), limit), silent);
            tokio::time::resume();
            assert_given_up_at(limit, result);
        }
    }

    /// Only Linux drops the connections that don't fit in a listener's queue;
    /// elsewhere they may be refused.
    #[cfg(target_os = "linux")]
    #[tokio::test(start_paused = true)]
    async fn a_tcp_connection_that_never_opens_is_given_up() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(0).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut queued = Vec::new();
        let full = loop {
            match std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(100)) {
                Ok(conn) => queued.push(conn),
                Err(e) => break e,
            }
            assert!(queued.len() < 10, "the queue never fills");
        };
        assert_eq!(full.kind(), std::io::ErrorKind::TimedOut);

        let result = head_bucket(&build(), format!("https://{addr}"), LIMIT).await;
        assert_given_up_at(LIMIT, result);
    }

    #[tokio::test]
    async fn more_requests_than_connections_take_turns() {
        const MOST: usize = 2;
        let http = build_with(MOST);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let open = std::cell::Cell::new(0);
        let answer = async |mut conn: TcpStream| {
            open.set(open.get() + 1);
            assert!(open.get() <= MOST);
            while conn.readable().await.is_ok() && conn.peek(&mut [0]).await.unwrap() > 0 {
                read_request(&mut conn).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
                conn.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await
                    .unwrap();
            }
            open.set(open.get() - 1);
        };
        let serve = async {
            let mut conns = futures::stream::FuturesUnordered::new();
            loop {
                tokio::select! {
                    conn = listener.accept() => conns.push(answer(conn.unwrap().0)),
                    Some(()) = futures::StreamExt::next(&mut conns) => {}
                }
            }
        };
        let requests = futures::future::join_all(
            (0..MOST * 5).map(|_| head_bucket(&http, endpoint.clone(), LIMIT)),
        );
        let answers = tokio::select! {
            answers = requests => answers,
            () = serve => unreachable!("it serves for ever"),
        };
        for (answer, _) in answers {
            answer.unwrap();
        }
    }

    #[tokio::test]
    async fn no_h2_is_offered() {
        let http = build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let hello = async {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut acceptor = rustls::server::Acceptor::default();
            loop {
                let sent = [conn.read_u8().await.unwrap()];
                acceptor.read_tls(&mut &sent[..]).unwrap();
                if let Some(accepted) = acceptor.accept().unwrap() {
                    break accepted;
                }
            }
        };
        let hello = tokio::select! {
            hello = hello => hello,
            answer = head_bucket(&http, endpoint, LIMIT) => panic!("{answer:?}"),
        };
        let hello = hello.client_hello();
        let mut offered = hello.alpn().into_iter().flatten();
        assert!(offered.all(|protocol| protocol != b"h2"));
    }

    #[tokio::test]
    async fn an_open_connection_is_reused_and_the_connect_limit_is_not_its_answers() {
        let http = build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());

        let requests = async {
            for _ in 0..2 {
                let (answer, took) = head_bucket(&http, endpoint.clone(), LIMIT).await;
                answer.unwrap();
                assert!(took > LIMIT, "the answer was not slow: {took:?}");
            }
        };
        let slow = async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            // From here a second connection is refused.
            drop(listener);
            for _ in 0..2 {
                read_request(&mut conn).await;
                tokio::time::pause();
                tokio::time::advance(LIMIT * 5).await;
                tokio::time::resume();
                conn.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await
                    .unwrap();
            }
        };
        tokio::time::timeout(FOREVER, async { tokio::join!(requests, slow) })
            .await
            .expect("both requests on one connection");
    }
}
