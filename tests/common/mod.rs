//! A fault-injecting HTTP proxy for exercising s3glob's error handling.
//!
//! The proxy forwards requests to an S3-compatible backend (versitygw in these
//! tests) unchanged, except for requests matched by a [`Fault`], which get a
//! `503 SlowDown` response instead. The `Host` header is forwarded as-is so
//! SigV4 signatures computed against the proxy's address still validate.
//!
//! A [`KeyAlias`] makes a stored key look like one the backend can't hold.

#![allow(dead_code)] // each test crate uses a different subset

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;

pub mod listing_cases;

/// Fail the requests a [`FaultTarget`] matches.
#[derive(Clone, Debug)]
pub struct Fault {
    pub target: FaultTarget,
    /// How many matching requests to fail before letting them through.
    /// `None` fails every matching request.
    pub times: Option<usize>,
    /// Sent as `x-amz-retry-after` (milliseconds) when set.
    pub retry_after_ms: Option<u64>,
}

/// Which requests a [`Fault`] fails.
#[derive(Clone, Debug)]
pub enum FaultTarget {
    /// ListObjectsV2 requests whose `prefix` parameter starts with this.
    ListPrefix(String),
    /// GetObject requests for exactly this key (path-style addressing).
    GetKey(String),
    /// ListObjectsV2 requests whose `prefix` starts with this and that
    /// carry a `continuation-token`: the pages after a listing's first.
    ListToken(String),
}

impl Fault {
    /// Fail every listing under `prefix`.
    pub fn always(prefix: &str) -> Self {
        Self {
            target: FaultTarget::ListPrefix(prefix.to_owned()),
            times: None,
            retry_after_ms: None,
        }
    }

    /// Fail the first `times` listings under `prefix`.
    pub fn times(prefix: &str, times: usize) -> Self {
        Self {
            target: FaultTarget::ListPrefix(prefix.to_owned()),
            times: Some(times),
            retry_after_ms: None,
        }
    }

    /// Fail the first `times` listings under `prefix` that carry a
    /// continuation token.
    pub fn token_times(prefix: &str, times: usize) -> Self {
        Self {
            target: FaultTarget::ListToken(prefix.to_owned()),
            times: Some(times),
            retry_after_ms: None,
        }
    }

    /// Fail every download of `key`.
    pub fn get_always(key: &str) -> Self {
        Self {
            target: FaultTarget::GetKey(key.to_owned()),
            times: None,
            retry_after_ms: None,
        }
    }
}

/// Present the backend's object `stored` as the key `shown`: listings name
/// it so, and the proxy answers GetObject for `shown` itself, with
/// [`KeyAlias::BODY`]. versitygw refuses a key containing `..` and lists
/// `a//b` as `a/b`, where S3 keeps both.
///
/// Both keys must need no escaping in a URL path or in XML.
#[derive(Clone, Debug)]
pub struct KeyAlias {
    pub stored: String,
    pub shown: String,
}

impl KeyAlias {
    pub const BODY: &str = "aliased";
}

/// One ListObjectsV2 request the proxy saw, in arrival order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListRequest {
    pub prefix: String,
    pub delimiter: Option<String>,
    pub token: bool,
    pub start_after: Option<String>,
    /// Whether a fault failed it.
    pub failed: bool,
}

#[derive(Default)]
struct State {
    faults: Vec<Fault>,
    /// Number of requests failed by each fault, by index.
    injected: Vec<usize>,
    listings: Vec<ListRequest>,
    aliases: Vec<KeyAlias>,
    /// The aliased keys downloaded, in arrival order.
    alias_gets: Vec<String>,
}

pub struct FaultProxy {
    pub port: u16,
    state: Arc<Mutex<State>>,
}

impl FaultProxy {
    pub async fn start(backend_port: u16, faults: Vec<Fault>) -> Self {
        Self::start_with_aliases(backend_port, faults, Vec::new()).await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "test infrastructure that lives for the whole test, not part of any s3glob run"
    )]
    pub async fn start_with_aliases(
        backend_port: u16,
        faults: Vec<Fault>,
        aliases: Vec<KeyAlias>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State {
            injected: vec![0; faults.len()],
            faults,
            listings: Vec::new(),
            aliases,
            alias_gets: Vec::new(),
        }));
        let client: Client<HttpConnector, Incoming> =
            Client::builder(TokioExecutor::new()).build_http();
        let backend: SocketAddr = ([127, 0, 0, 1], backend_port).into();

        let accept_state = state.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let state = accept_state.clone();
                let client = client.clone();
                tokio::spawn(async move {
                    let service =
                        service_fn(move |req| handle(req, state.clone(), client.clone(), backend));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self { port, state }
    }

    /// How many requests each fault (in construction order) has failed.
    pub fn injected(&self) -> Vec<usize> {
        self.state.lock().unwrap().injected.clone()
    }

    /// The `shown` key of every GetObject for an aliased key, in order.
    pub fn alias_gets(&self) -> Vec<String> {
        self.state.lock().unwrap().alias_gets.clone()
    }

    /// Every listing request seen so far, failed or forwarded, in order.
    pub fn listings(&self) -> Vec<ListRequest> {
        self.state.lock().unwrap().listings.clone()
    }
}

async fn handle(
    mut req: Request<Incoming>,
    state: Arc<Mutex<State>>,
    client: Client<HttpConnector, Incoming>,
    backend: SocketAddr,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if let Some(fault) = take_fault(&req, &state) {
        let mut resp = Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("content-type", "application/xml");
        if let Some(ms) = fault.retry_after_ms {
            resp = resp.header("x-amz-retry-after", ms.to_string());
        }
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <Error><Code>SlowDown</Code>\
            <Message>Please reduce your request rate.</Message>\
            <RequestId>fault-proxy</RequestId></Error>";
        return Ok(resp.body(Full::new(Bytes::from(body))).unwrap());
    }

    if let Some(key) = get_key(&req) {
        let mut state = state.lock().unwrap();
        if state.aliases.iter().any(|a| a.shown == key) {
            state.alias_gets.push(key.to_owned());
            return Ok(Response::new(Full::new(Bytes::from(KeyAlias::BODY))));
        }
    }

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());
    let is_listing = is_listing(&req);
    *req.uri_mut() = format!("http://{backend}{path_and_query}").parse().unwrap();
    match client.request(req).await {
        Ok(resp) => {
            let (mut parts, body) = resp.into_parts();
            let mut body = body
                .collect()
                .await
                .map(|b| b.to_bytes())
                .unwrap_or_default();
            let aliases = state.lock().unwrap().aliases.clone();
            if is_listing && !aliases.is_empty() {
                let mut xml = String::from_utf8(body.to_vec()).expect("a listing is UTF-8");
                for KeyAlias { stored, shown } in &aliases {
                    xml = xml.replace(
                        &format!("<Key>{stored}</Key>"),
                        &format!("<Key>{shown}</Key>"),
                    );
                }
                // hyper sets the new length.
                parts.headers.remove("content-length");
                body = Bytes::from(xml);
            }
            Ok(Response::from_parts(parts, Full::new(body)))
        }
        Err(e) => Ok(Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Full::new(Bytes::from(e.to_string())))
            .unwrap()),
    }
}

fn is_listing(req: &Request<Incoming>) -> bool {
    req.uri().query().is_some_and(|q| {
        url::form_urlencoded::parse(q.as_bytes()).any(|(name, _)| name == "list-type")
    })
}

/// The key a GetObject asks for. Path style: `/{bucket}/{key}`. A
/// GetObject has no `list-type`.
fn get_key(req: &Request<Incoming>) -> Option<&str> {
    if req.method() != hyper::Method::GET || is_listing(req) {
        return None;
    }
    let (_bucket, key) = req.uri().path().trim_start_matches('/').split_once('/')?;
    Some(key)
}

fn take_fault(req: &Request<Incoming>, state: &Mutex<State>) -> Option<Fault> {
    let query: Vec<(String, String)> = req
        .uri()
        .query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let param = |name: &str| {
        query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    // A listing of the whole bucket sends no `prefix`.
    let list_prefix = is_listing(req).then(|| param("prefix").unwrap_or(""));
    let has_token = param("continuation-token").is_some();
    let get_key = get_key(req);
    let mut state = state.lock().unwrap();
    let State {
        faults,
        injected,
        listings,
        aliases: _,
        alias_gets: _,
    } = &mut *state;
    let mut taken = None;
    for (fault, count) in faults.iter().zip(injected.iter_mut()) {
        let hit = match &fault.target {
            FaultTarget::ListPrefix(p) => list_prefix.is_some_and(|lp| lp.starts_with(p.as_str())),
            FaultTarget::GetKey(k) => get_key == Some(k.as_str()),
            FaultTarget::ListToken(p) => {
                has_token && list_prefix.is_some_and(|lp| lp.starts_with(p.as_str()))
            }
        };
        if hit && fault.times.is_none_or(|t| *count < t) {
            *count += 1;
            taken = Some(fault.clone());
            break;
        }
    }
    if let Some(prefix) = list_prefix {
        listings.push(ListRequest {
            prefix: prefix.to_owned(),
            delimiter: param("delimiter").map(str::to_owned),
            token: has_token,
            start_after: param("start-after").map(str::to_owned),
            failed: taken.is_some(),
        });
    }
    taken
}
