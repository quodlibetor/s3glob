//! The daemon's wire protocol: what a request line may be, and the only
//! type that reaches the socket ([`Reply`]).
//!
//! ARCHITECTURE.md § *Daemon › The protocol* is the design. Every wire
//! type is built from a session or cache type by a function that
//! destructures its source without `..` and matches without `_`, so a new
//! field or variant is a compile error here until someone decides whether
//! it crosses.

use serde::{Deserialize, Serialize};

use crate::cache::{CacheStats, PassThroughReason, Question, Recording, ServeMode};
use crate::glob_matcher::{PrefixLimit, PrefixResult};
use crate::run_control::Lost;
use crate::session::{
    CoverageEntry, CoverageReport, EntryReason, Failure, ListedAt, QueryEvent, TerminalStatus,
};
use s3glob::object::{S3Object, fmt_rfc3339};

/// The longest id a request may carry, in bytes.
const MAX_ID_LEN: usize = 128;

/// A request id, chosen by the client: 1 to [`MAX_ID_LEN`] bytes. Echoed
/// on every reply that answers the request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub(crate) struct RequestId(String);

impl RequestId {
    fn new(id: &str) -> Option<Self> {
        (1..=MAX_ID_LEN)
            .contains(&id.len())
            .then(|| Self(id.to_owned()))
    }

    #[cfg(test)]
    pub(crate) fn of(id: &str) -> Self {
        Self(id.to_owned())
    }
}

/// One request line, parsed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Request {
    Query { id: RequestId, glob: String },
    Cancel { id: RequestId, query: RequestId },
    Stats { id: RequestId },
}

/// The request's shape on the wire, before its ids are checked.
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum RawRequest {
    Query { id: String, glob: String },
    Cancel { id: String, query: String },
    Stats { id: String },
}

/// The ops a request may name; any other is `unknown_op`.
const OPS: [&str; 3] = ["query", "cancel", "stats"];

/// Why a line is not a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ErrorCode {
    /// Not UTF-8, or not JSON.
    InvalidJson,
    /// A JSON object whose `op` names no request.
    UnknownOp,
    /// Anything else that is not a request.
    InvalidRequest,
    /// Longer than the framer's maximum; decided by `LineFramer`.
    RequestTooLong,
}

/// A line that is not a request, as the `error` reply tells it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RequestError {
    /// The line's `id`, when it is a JSON object with a valid one.
    pub id: Option<RequestId>,
    pub code: ErrorCode,
    pub message: String,
}

/// What a request line is: a request, or which error. The one decider for
/// every line but an over-long one, which the framer reports.
pub(crate) fn parse_request(line: &[u8]) -> Result<Request, RequestError> {
    let error = |id, code, message: String| RequestError { id, code, message };
    let text = std::str::from_utf8(line)
        .map_err(|e| error(None, ErrorCode::InvalidJson, format!("not UTF-8: {e}")))?;
    let value: serde_json::Value = serde_json::from_str(text)
        .map_err(|e| error(None, ErrorCode::InvalidJson, format!("not JSON: {e}")))?;
    let Some(object) = value.as_object() else {
        return Err(error(
            None,
            ErrorCode::InvalidRequest,
            "a request is a JSON object".to_owned(),
        ));
    };
    let id = object
        .get("id")
        .and_then(serde_json::Value::as_str)
        .and_then(RequestId::new);
    match object.get("op").and_then(serde_json::Value::as_str) {
        None => {
            return Err(error(
                id,
                ErrorCode::InvalidRequest,
                "a request needs a string `op`".to_owned(),
            ));
        }
        Some(op) if !OPS.contains(&op) => {
            return Err(error(
                id,
                ErrorCode::UnknownOp,
                format!("unknown op {op:?}; the ops are {}", OPS.join(", ")),
            ));
        }
        Some(_) => {}
    }
    let raw: RawRequest = serde_json::from_value(value)
        .map_err(|e| error(id.clone(), ErrorCode::InvalidRequest, e.to_string()))?;
    let checked = |field: &str, value: &str| {
        RequestId::new(value).ok_or_else(|| {
            error(
                id.clone(),
                ErrorCode::InvalidRequest,
                format!("`{field}` must be 1 to {MAX_ID_LEN} bytes"),
            )
        })
    };
    Ok(match raw {
        RawRequest::Query { id, glob } => Request::Query {
            id: checked("id", &id)?,
            glob,
        },
        RawRequest::Cancel { id, query } => Request::Cancel {
            id: checked("id", &id)?,
            query: checked("query", &query)?,
        },
        RawRequest::Stats { id } => Request::Stats {
            id: checked("id", &id)?,
        },
    })
}

/// One line the daemon writes. The writer accepts nothing else.
#[derive(Debug, Serialize)]
pub(crate) struct Reply {
    /// The request this answers, or the query an event belongs to; `None`
    /// where no id applies.
    id: Option<RequestId>,
    #[serde(flatten)]
    body: Body,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Body {
    Matches { matches: Vec<Match> },
    ListingFailed { message: String },
    LimitReached { limit: Limit },
    Status(Status),
    Cancel { outcome: CancelOutcome },
    Stats { stats: Stats },
    Error { code: ErrorCode, message: String },
    Shutdown,
}

/// What a `cancel` request found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CancelOutcome {
    /// The target was the connection's live query; it was cancelled.
    Accepted,
    /// No live query of the connection has that id.
    NotRunning,
}

/// Who cancelled a query. The connection records the first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CancelCause {
    Client,
    Superseded,
    SlowReader,
    Shutdown,
}

impl Reply {
    /// A query's event.
    pub(crate) fn event(id: &RequestId, event: QueryEvent) -> Self {
        let body = match event {
            QueryEvent::Matches(matches) => Body::Matches {
                matches: matches.into_iter().map(Match::from).collect(),
            },
            QueryEvent::ListingFailed { message } => Body::ListingFailed { message },
            QueryEvent::LimitReached(limit) => Body::LimitReached {
                limit: Limit::from(&limit),
            },
        };
        Self {
            id: Some(id.clone()),
            body,
        }
    }

    /// A query's terminal status. `cause` is read only for `Cancelled`.
    pub(crate) fn status(
        id: &RequestId,
        status: TerminalStatus,
        cause: Option<CancelCause>,
    ) -> Self {
        let status = match status {
            TerminalStatus::Completed { report } => Status::Completed {
                served: Served::from(&report),
            },
            TerminalStatus::Cancelled { report } => Status::Cancelled {
                cause,
                served: Served::from(&report),
            },
            TerminalStatus::Failed(Failure::InvalidGlob { message }) => {
                Status::Failed(WireFailure::InvalidGlob { message })
            }
            TerminalStatus::Failed(Failure::Incomplete {
                messages,
                lost,
                unfinished,
                limit,
                report,
            }) => Status::Failed(WireFailure::Incomplete {
                messages: messages
                    .into_iter()
                    .chain(unfinished.map(|parts| parts.to_string()))
                    .collect(),
                lost: lost.iter().map(WireLost::from).collect(),
                limit: limit.as_ref().map(Limit::from),
                served: Served::from(&report),
            }),
        };
        Self {
            id: Some(id.clone()),
            body: Body::Status(status),
        }
    }

    pub(crate) fn cancel(id: &RequestId, outcome: CancelOutcome) -> Self {
        Self {
            id: Some(id.clone()),
            body: Body::Cancel { outcome },
        }
    }

    pub(crate) fn stats(id: &RequestId, stats: &CacheStats) -> Self {
        Self {
            id: Some(id.clone()),
            body: Body::Stats {
                stats: Stats::from(stats),
            },
        }
    }

    pub(crate) fn error(error: RequestError) -> Self {
        let RequestError { id, code, message } = error;
        Self {
            id,
            body: Body::Error { code, message },
        }
    }

    pub(crate) fn shutdown() -> Self {
        Self {
            id: None,
            body: Body::Shutdown,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Match {
    Object {
        key: String,
        size: i64,
        last_modified: String,
        etag: Option<String>,
        storage_class: Option<String>,
    },
    Prefix {
        prefix: String,
    },
}

impl From<PrefixResult> for Match {
    fn from(result: PrefixResult) -> Self {
        match result {
            PrefixResult::Object(S3Object {
                key,
                size,
                last_modified,
                etag,
                storage_class,
                // Not on the wire: nothing reads them yet, and a field
                // crosses on purpose, never by default.
                checksum_algorithms: _,
                restore_status: _,
            }) => Self::Object {
                key,
                size,
                last_modified: fmt_rfc3339(&last_modified),
                etag,
                storage_class,
            },
            PrefixResult::Prefix(prefix) => Self::Prefix { prefix },
        }
    }
}

#[derive(Debug, Serialize)]
struct Limit {
    max_prefixes: usize,
    glob: String,
    message: String,
    remedy: &'static str,
}

impl From<&PrefixLimit> for Limit {
    fn from(limit: &PrefixLimit) -> Self {
        Self {
            max_prefixes: limit.limit().get(),
            glob: limit.glob().to_owned(),
            message: limit.to_string(),
            remedy: "restart the daemon with a higher --max-prefixes",
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Status {
    Completed {
        served: Served,
    },
    Cancelled {
        /// `None` is unreachable: the session cancels a daemon query only
        /// through the connection's calls. Written as `null` rather than a
        /// guessed cause.
        cause: Option<CancelCause>,
        served: Served,
    },
    Failed(WireFailure),
}

#[derive(Debug, Serialize)]
#[serde(tag = "failure", rename_all = "snake_case")]
enum WireFailure {
    InvalidGlob {
        message: String,
    },
    Incomplete {
        messages: Vec<String>,
        lost: Vec<WireLost>,
        limit: Option<Limit>,
        served: Served,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "lost", rename_all = "snake_case")]
enum WireLost {
    Subtree { uri: String, message: String },
    Candidate { uri: String, message: String },
    Download { uri: String, message: String },
    PendingDownloads { message: String },
    Query { message: String },
}

impl From<&Lost> for WireLost {
    fn from(lost: &Lost) -> Self {
        let message = lost.to_string();
        match lost {
            Lost::Subtree(uri) => Self::Subtree {
                uri: uri.clone(),
                message,
            },
            Lost::Candidate(uri) => Self::Candidate {
                uri: uri.clone(),
                message,
            },
            Lost::Download(uri) => Self::Download {
                uri: uri.clone(),
                message,
            },
            Lost::PendingDownloads => Self::PendingDownloads { message },
            Lost::Query => Self::Query { message },
        }
    }
}

/// What a query was served from, and how old it is.
#[derive(Debug, Serialize)]
struct Served {
    oldest_listed_at: Option<String>,
    questions: Vec<ServedQuestion>,
}

impl From<&CoverageReport> for Served {
    fn from(report: &CoverageReport) -> Self {
        Self {
            oldest_listed_at: report.oldest_listed_at().map(ListedAt::rfc3339),
            questions: report
                .entries()
                .into_iter()
                .map(ServedQuestion::from)
                .collect(),
        }
    }
}

#[derive(Debug, Serialize)]
struct ServedQuestion {
    #[serde(flatten)]
    question: WireQuestion,
    mode: WireMode,
    recording: WireRecording,
    listed_at: Option<String>,
}

impl From<CoverageEntry> for ServedQuestion {
    fn from(entry: CoverageEntry) -> Self {
        let CoverageEntry {
            question,
            mode,
            reason,
            listed_at,
        } = entry;
        Self {
            question: WireQuestion::from(question),
            mode: match mode {
                ServeMode::Hit => WireMode::Hit,
                ServeMode::Resume => WireMode::Resume,
                ServeMode::Miss => WireMode::Miss,
            },
            recording: WireRecording::from(reason),
            listed_at: listed_at.map(ListedAt::rfc3339),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(tag = "question", rename_all = "snake_case")]
enum WireQuestion {
    Listing {
        prefix: String,
        delimiter: Option<String>,
    },
    FirstPage {
        prefix: String,
        max_keys: i32,
    },
    AnyKeyUnder {
        prefix: String,
    },
    Head {
        key: String,
    },
}

impl From<Question> for WireQuestion {
    fn from(question: Question) -> Self {
        match question {
            Question::Listing { prefix, delimiter } => Self::Listing { prefix, delimiter },
            Question::FirstPage { prefix, max_keys } => Self::FirstPage { prefix, max_keys },
            Question::AnyKeyUnder { prefix } => Self::AnyKeyUnder { prefix },
            Question::Head { key } => Self::Head { key },
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum WireMode {
    Hit,
    Resume,
    Miss,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum WireRecording {
    Recorded,
    NoPage,
    NotNewer,
    OrderViolation,
    StaleLease,
    LeaseHeld,
    DirectoryBucket,
    NotApplicable,
    NotCached,
}

impl From<EntryReason> for WireRecording {
    fn from(reason: EntryReason) -> Self {
        match reason {
            EntryReason::Cache(recording) => match recording {
                Recording::Recorded => Self::Recorded,
                Recording::NoPage => Self::NoPage,
                Recording::NotNewer => Self::NotNewer,
                Recording::OrderViolation => Self::OrderViolation,
                Recording::StaleLease => Self::StaleLease,
                Recording::LeaseHeld => Self::LeaseHeld,
                Recording::DirectoryBucket => Self::DirectoryBucket,
                Recording::NotApplicable => Self::NotApplicable,
            },
            EntryReason::NotCached(_) => Self::NotCached,
        }
    }
}

#[derive(Debug, Serialize)]
struct Stats {
    mode: CacheMode,
    pass_through_reason: Option<WirePassThrough>,
    listings: ListingCounts,
    heads: usize,
    pages: usize,
    objects: usize,
    prefixes: usize,
    /// `CacheStats::stored_bytes`: a lower bound on the heap the cache holds.
    bytes: usize,
    oldest_listed_at: Option<String>,
    newest_listed_at: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum CacheMode {
    Caching,
    PassThrough,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum WirePassThrough {
    DirectoryBucket,
    OrderViolation,
}

#[derive(Debug, Serialize)]
struct ListingCounts {
    open: usize,
    stopped: usize,
    exhausted: usize,
}

impl From<&CacheStats> for Stats {
    fn from(stats: &CacheStats) -> Self {
        let CacheStats {
            pass_through,
            open,
            stopped,
            exhausted,
            heads,
            pages,
            objects,
            prefixes,
            stored_bytes,
            oldest,
            newest,
        } = *stats;
        let reason = pass_through.map(|why| match why {
            PassThroughReason::DirectoryBucket => WirePassThrough::DirectoryBucket,
            PassThroughReason::OrderViolation => WirePassThrough::OrderViolation,
        });
        Self {
            mode: match reason {
                None => CacheMode::Caching,
                Some(_) => CacheMode::PassThrough,
            },
            pass_through_reason: reason,
            listings: ListingCounts {
                open,
                stopped,
                exhausted,
            },
            heads,
            pages,
            objects,
            prefixes,
            bytes: stored_bytes,
            oldest_listed_at: oldest.map(ListedAt::rfc3339),
            newest_listed_at: newest.map(ListedAt::rfc3339),
        }
    }
}

#[cfg(test)]
mod tests;
