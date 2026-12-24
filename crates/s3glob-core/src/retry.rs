//! Retrying S3 requests, and backing off when S3 asks us to slow down.
//!
//! Every S3 call goes through a [`Retrier`] (normally via
//! [`crate::bucket::Bucket`], which is the only owner of the S3 client).
//! It follows the AWS SDKs' retry rules (error classification and
//! full-jitter exponential backoff, see
//! <https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html>)
//! with two additions:
//!
//! - Concurrency adapts to throttling. All requests share one limit that
//!   starts at `--max-parallelism`, or at what the open files allow. When S3 throttles a request the limit
//!   drops to half the number of requests then in flight, and it grows by
//!   one after a full limit's worth of successes (AIMD, as in TCP
//!   congestion control).
//! - A server-requested delay (`x-amz-retry-after`) is waited out in full,
//!   up to [`MAX_SERVER_DELAY`]. The SDKs clamp it to their own backoff
//!   window; S3 knows better than we do when it will have capacity again.
//!
//! A server that takes a request and never begins to answer has retries of its
//! own, [`SILENT_RETRIES`], since each takes as long as a request may. It lowers
//! the limit as throttling does if the answers that do come are late too: then
//! the server queues what it has no time for.
//!
//! The [`Retrier`] also judges when a server that gives no sign of life is given
//! up. What a sign is, and what follows, is in ARCHITECTURE.md § *How long a
//! request may take*.
//!
//! The SDK's own retries are disabled (see `build_s3_client`) so that
//! throttling is visible here rather than absorbed inside the SDK.

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_runtime::retries::classifiers::{THROTTLING_ERRORS, TRANSIENT_ERRORS};
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tracing::debug;

use crate::credential_process::HelperRuns;
use crate::progress;
use crate::waits::{Request, Trying, Waits, Why};

/// Backoff bases from the AWS retry spec.
const THROTTLING_BASE: Duration = Duration::from_millis(1000);
const TRANSIENT_BASE: Duration = Duration::from_millis(50);

/// Longest server-requested wait that is honoured as-is. Longer requests
/// are most likely a misbehaving proxy, and would look like a hang.
pub(crate) const MAX_SERVER_DELAY: Duration = Duration::from_secs(5 * 60);

/// How often a request whose answer never began is sent again, at most.
const SILENT_RETRIES: u32 = 3;

/// The answers of a server that queues more than it has time for take longer
/// than this. One request that takes a minute among quick ones says nothing
/// about how many run at once.
const OVERLOADED_WAIT: Duration = Duration::from_secs(10);

/// How much each answer counts in the running mean of their waits.
const NEWEST_WAIT_COUNTS: f64 = 1.0 / 8.0;

/// How long the server may give no sign of life to a request that wants an answer,
/// before the request is given up and its run ends.
const QUIET_LIMIT: Duration = Duration::from_secs(210);

/// How long a request itself must have wanted an answer before it is given up for a
/// silence that its run met before it ([`in_run`]): just under one silent
/// attempt. A lost connection takes less.
const OWN_WAIT: Duration = Duration::from_secs(55);

/// [`QUIET_LIMIT`] of a server that has too much to do ([`OVERLOADED_WAIT`]). It
/// can work for minutes on requests that were given up long ago.
const QUIET_LIMIT_IF_OVERLOADED: Duration = Duration::from_secs(420);

/// Minimum gap between notices that silent requests are sent again, but for
/// one that says that fewer run at once. Those that fail together do so once a
/// minute.
const SILENCE_NOTICE_INTERVAL: Duration = Duration::from_secs(60);

/// Minimum gap between notices that a request waits because S3 said so, so
/// hundreds of concurrent ones print one line rather than hundreds.
const NOTICE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Throttling { retry_after: Option<Duration> },
    Transient,
    Fatal,
}

fn classify<E: ProvideErrorMetadata>(err: &SdkError<E, HttpResponse>) -> Class {
    match err {
        SdkError::ConstructionFailure(_) => Class::Fatal,
        SdkError::TimeoutError(_) | SdkError::ResponseError(_) => Class::Transient,
        SdkError::DispatchFailure(d) if d.is_io() || d.is_timeout() => Class::Transient,
        SdkError::DispatchFailure(_) => Class::Fatal,
        SdkError::ServiceError(_) => {
            let raw = err.raw_response();
            let status = raw.map(|r| r.status().as_u16());
            let code = err.code();
            // S3 uses 503 as its slow-down signal whatever the code (`SlowDown`,
            // `ServiceUnavailable`, or none at all on a HEAD, whose response
            // has no body), so every 503 is throttling rather than AWS's
            // generic "transient 5xx".
            if code.is_some_and(|c| THROTTLING_ERRORS.contains(&c)) || status == Some(503) {
                let retry_after = raw
                    .and_then(|r| r.headers().get("x-amz-retry-after"))
                    .and_then(|v| v.parse::<u64>().ok())
                    .map(Duration::from_millis);
                Class::Throttling { retry_after }
            } else if code.is_some_and(|c| TRANSIENT_ERRORS.contains(&c))
                || matches!(status, Some(500 | 502 | 504))
            {
                Class::Transient
            } else {
                Class::Fatal
            }
        }
        _ => Class::Fatal,
    }
}

/// Whether the server began to answer a request.
fn answered<T, E>(result: &Result<T, SdkError<E, HttpResponse>>) -> bool {
    match result {
        Ok(_) | Err(SdkError::ServiceError(_) | SdkError::ResponseError(_)) => true,
        Err(_) => false,
    }
}

/// Full-jitter exponential backoff: `random(0, 1) * min(cap, base * 2^retry)`.
fn backoff(base: Duration, retry: u32, cap: Duration) -> Duration {
    let ceiling = base
        .checked_mul(2u32.saturating_pow(retry))
        .unwrap_or(cap)
        .min(cap);
    ceiling.mul_f64(fastrand::f64())
}

/// A server that took a request and then said nothing more.
#[derive(Debug)]
pub(crate) enum Silence {
    /// Its answer never began, in this time.
    Whole { limit: String },
    /// It stopped in the middle of its answer.
    CutShort,
}

impl fmt::Display for Silence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Silence::Whole { limit } => write!(f, "the server did not answer within {limit}"),
            Silence::CutShort => f.write_str("the server stopped in the middle of its answer"),
        }
    }
}

/// The silence that ended a request, or the reading of a body; `None` for any
/// other error.
///
/// The SDK's types for these are private, and its words are about timeouts and
/// throughput, so this reads the words. Give it no error that S3 answered
/// with: that can quote anything.
pub(crate) fn silence(err: &(dyn std::error::Error + 'static)) -> Option<Silence> {
    let mut cause = Some(err);
    while let Some(err) = cause {
        let said = err.to_string();
        if let Some(limit) = said.strip_prefix("HTTP read timeout occurred after ") {
            return Some(Silence::Whole {
                limit: limit.to_owned(),
            });
        }
        if said.starts_with("minimum throughput was specified at ") {
            return Some(Silence::CutShort);
        }
        cause = err.source();
    }
    None
}

/// [`silence`] of a request, if it was S3's: a `ServiceError` is its answer,
/// and a dispatch that failed otherwise than by its own timeout can hold the
/// silence of a server that was asked for credentials.
fn request_silence<E: std::error::Error + 'static>(
    err: &SdkError<E, HttpResponse>,
) -> Option<Silence> {
    match err {
        SdkError::ServiceError(_) => None,
        SdkError::DispatchFailure(failed) if !failed.is_timeout() => None,
        unanswered => silence(unanswered),
    }
}

/// What a person is told when [`QUIET_LIMIT`] is over. It says what is known: the
/// server can be dead, or slow with just these.
pub const NO_ANSWER: &str = "no answer for 3.5 min";
const _: () = assert!(QUIET_LIMIT.as_secs() == 210 && QUIET_LIMIT_IF_OVERLOADED.as_secs() >= 210);

/// An S3 request that failed for good.
#[derive(Debug)]
pub struct RetryError<E> {
    retries: u32,
    /// Set when the error was retryable and retries ran out.
    exhausted: Option<Class>,
    /// Since when the server gave no sign, if that was too long, whatever this
    /// request met with.
    no_answer: Option<Instant>,
    source: Box<SdkError<E, HttpResponse>>,
}

impl<E> RetryError<E> {
    /// The underlying SDK error. It is deliberately not exposed through
    /// `Error::source` (see below), so inspect it here.
    pub(crate) fn sdk_error(&self) -> &SdkError<E, HttpResponse> {
        &self.source
    }

    /// Of a request that [`QUIET_LIMIT`] was over for.
    #[cfg(test)]
    pub(crate) fn unanswered() -> Self {
        RetryError {
            retries: 0,
            exhausted: None,
            no_answer: Some(Instant::now()),
            source: Box::new(SdkError::dispatch_failure(
                aws_smithy_runtime_api::client::result::ConnectorError::other(
                    NO_ANSWER.into(),
                    None,
                ),
            )),
        }
    }

    /// Since when the server gave this request no sign, if that was longer than
    /// [`QUIET_LIMIT`].
    pub(crate) fn no_answer(&self) -> Option<Instant> {
        self.no_answer
    }

    /// Whether S3 answered, and asking again wouldn't change what it said.
    pub(crate) fn was_refused(&self) -> bool {
        self.exhausted.is_none() && matches!(*self.source, SdkError::ServiceError(_))
    }

    fn after_retries(&self) -> String {
        match self.exhausted {
            Some(Class::Throttling { .. }) => {
                format!(" (still throttled after {} retries)", self.retries)
            }
            Some(_) if self.retries > 0 => {
                format!(" (still failing after {} retries)", self.retries)
            }
            Some(_) | None => String::new(),
        }
    }
}

impl<E: ProvideErrorMetadata + std::error::Error + 'static> RetryError<E> {
    /// Only the cause, where `Display` has all there is to know: S3's code and
    /// message, the status of an answer with no code, or the innermost error of
    /// a request that got no answer to read. [`silence`] has its own words in both.
    pub(crate) fn brief(&self) -> String {
        if self.no_answer.is_some() {
            return NO_ANSWER.to_owned();
        }
        if let Some(silence) = request_silence(&self.source) {
            return format!("{silence}{}", self.after_retries());
        }
        let refusal = match &*self.source {
            SdkError::ServiceError(refused) => match self.source.code() {
                Some(code) => Some(code.to_owned()),
                None => Some(format!("HTTP {}", refused.raw().status())),
            },
            _ => None,
        };
        let cause = match (refusal, self.source.message()) {
            (Some(refusal), Some(message)) => format!("{refusal}: {message}"),
            (Some(refusal), None) => refusal,
            (None, _) => {
                let mut innermost: &dyn std::error::Error = &*self.source;
                while let Some(source) = innermost.source() {
                    innermost = source;
                }
                innermost.to_string()
            }
        };
        format!("{cause}{}", self.after_retries())
    }
}

impl<E: std::error::Error + 'static> fmt::Display for RetryError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.no_answer.is_some() {
            return f.write_str(NO_ANSWER);
        }
        match request_silence(&self.source) {
            Some(silence) => write!(f, "{silence}")?,
            None => write!(f, "{}", DisplayErrorContext(&*self.source))?,
        }
        f.write_str(&self.after_retries())
    }
}

// The source chain is already in Display via DisplayErrorContext, so
// `source()` is left as None to keep `{:#}` from repeating it.
impl<E: std::error::Error + 'static> std::error::Error for RetryError<E> {}

/// One slot of the shared concurrency limit, returned when dropped.
pub(crate) struct Slot {
    retrier: Retrier,
    permit: Option<OwnedSemaphorePermit>,
    /// Of the run that reads the body.
    waits: Option<Waits>,
}

impl Slot {
    /// A piece of the body arrived.
    pub(crate) fn heard(&self) {
        let now = Instant::now();
        self.retrier.inner.state.lock().unwrap().life.sign(now);
        if let Some(waits) = &self.waits {
            waits.heard();
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            self.retrier.release(permit);
        }
    }
}

#[derive(Clone)]
pub struct Retrier {
    inner: Arc<Inner>,
    /// Of the connection whose requests go through this handle.
    helper: HelperRuns,
}

struct Inner {
    max_retries: u32,
    max_backoff: Duration,
    /// How long after its first attempt began, with a slot held, a request that
    /// gets no good answer may still be sent again; `None` for as long as there
    /// are retries. Throttling is an answer. Loading the credentials is part of
    /// an attempt, so it counts.
    patience: Option<Duration>,
    /// The concurrency limit never grows past this (`--max-parallelism`, or what
    /// `open_files::requests_at_once` allows).
    ceiling: usize,
    permits: Arc<Semaphore>,
    state: Mutex<State>,
}

struct State {
    limit: usize,
    /// Slots currently held.
    in_flight: usize,
    /// Permits to discard as they are returned, after a decrease that
    /// found them checked out.
    excess: usize,
    /// Bumped on every decrease. A throttle or a silence only lowers the limit
    /// if its request was issued under the current generation, so a burst of
    /// requests that fail together lowers the limit once, not once each.
    generation: u64,
    successes_since_increase: usize,
    last_notice: Option<Instant>,
    last_silence_notice: Option<Instant>,
    /// The running mean of the seconds to the head of an answer.
    wait: f64,
    throttled_requests: usize,
    throttled_responses: usize,
    lowest_limit: usize,
    life: Life,
}

impl State {
    /// Whether the answers have lately been late, as of a server that queues
    /// more than it has time for.
    fn is_overloaded(&self) -> bool {
        self.wait > OVERLOADED_WAIT.as_secs_f64()
    }
}

/// What is known of the server's life, for all requests together.
struct Life {
    /// Its last sign: the beginning of an answer, or a piece of a body.
    heard: Option<Instant>,
    /// When the first attempt was sent that has had no answer since that sign.
    /// The time in which nothing was asked, or S3 said to wait, is not in it.
    unanswered: Option<Instant>,
}

/// What one request keeps of the server's life.
struct Wait {
    /// When it began to want an answer, or its run did ([`in_run`]). It is
    /// not given up for a silence that is older.
    wanted: Instant,
    /// When it began itself.
    began: Instant,
    /// The last sign that a retry was charged for, or when it was first sent.
    charged: Option<Instant>,
}

/// What an attempt that got no answer costs its request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unanswered {
    /// A retry.
    Counts,
    /// Nothing: the server was quiet for everyone since the last one it paid for.
    IsFree,
    /// All that it has: the server was quiet for too long, since then.
    NoAnswer(Instant),
}

tokio::task_local! {
    static IN_RUN: InRun;
}

/// What a run gives its requests.
#[derive(Clone, Default)]
struct InRun {
    waiting_since: Option<Instant>,
    /// `None` outside any run.
    waits: Option<Waits>,
}

/// `task`, whose requests are put down in `waits`, and count as wanting an answer
/// `waiting_since` then: their run was waiting already. Any sign of life makes that
/// void, as for all requests.
pub(crate) fn in_run<F: Future>(
    waiting_since: Option<Instant>,
    waits: Waits,
    task: F,
) -> impl Future<Output = F::Output> {
    let run = InRun {
        waiting_since,
        waits: Some(waits),
    };
    IN_RUN.scope(run, task)
}

impl Life {
    fn sign(&mut self, now: Instant) {
        self.heard = Some(now);
        self.unanswered = None;
    }

    /// The one judge of a silence, at the end of an attempt that was sent at
    /// `sent` and got no answer.
    fn judge(&mut self, wait: &mut Wait, sent: Instant, limit: Duration) -> Unanswered {
        let Some(heard) = self.heard else {
            return Unanswered::Counts;
        };
        let unanswered = *self.unanswered.get_or_insert(sent.max(heard));
        let since = unanswered.max(wait.wanted);
        if since.elapsed() >= limit && wait.began.elapsed() >= OWN_WAIT {
            return Unanswered::NoAnswer(since);
        }
        if heard > wait.charged.unwrap_or(sent) {
            wait.charged = Some(heard);
            return Unanswered::Counts;
        }
        wait.charged.get_or_insert(sent);
        // Of a silence that is older than the request nobody knows whether it
        // will end.
        match heard.elapsed() < limit {
            true => Unanswered::IsFree,
            false => Unanswered::Counts,
        }
    }
}

/// What a decrease of the limit found in flight, and the new limit.
#[derive(Debug, Clone, Copy)]
struct Lowered {
    in_flight: usize,
    to: usize,
}

/// Whether nothing was said for `gap` since `last`, which is then now.
fn is_due(last: &mut Option<Instant>, gap: Duration) -> bool {
    let now = Instant::now();
    let due = last.is_none_or(|t| now.duration_since(t) >= gap);
    if due {
        *last = Some(now);
    }
    due
}

impl fmt::Debug for Retrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retrier")
            .field("max_retries", &self.inner.max_retries)
            .field("max_backoff", &self.inner.max_backoff)
            .field("patience", &self.inner.patience)
            .field("ceiling", &self.inner.ceiling)
            .finish_non_exhaustive()
    }
}

impl Retrier {
    pub(crate) fn new(max_parallelism: usize, max_retries: u32, max_backoff: Duration) -> Self {
        Self::with_patience(max_parallelism, max_retries, max_backoff, None)
    }

    fn with_patience(
        max_parallelism: usize,
        max_retries: u32,
        max_backoff: Duration,
        patience: Option<Duration>,
    ) -> Self {
        let ceiling = max_parallelism.max(1);
        Self {
            inner: Arc::new(Inner {
                max_retries,
                max_backoff,
                patience,
                ceiling,
                permits: Arc::new(Semaphore::new(ceiling)),
                state: Mutex::new(State {
                    limit: ceiling,
                    in_flight: 0,
                    excess: 0,
                    generation: 0,
                    successes_since_increase: 0,
                    last_notice: None,
                    last_silence_notice: None,
                    wait: 0.0,
                    throttled_requests: 0,
                    throttled_responses: 0,
                    lowest_limit: ceiling,
                    life: Life {
                        heard: None,
                        unanswered: None,
                    },
                }),
            }),
            helper: HelperRuns::default(),
        }
    }

    /// The same for the requests of a connection that has this helper.
    pub(crate) fn of_connection(&self, helper: HelperRuns) -> Self {
        let inner = self.inner.clone();
        Retrier { inner, helper }
    }

    /// One of its own with these settings, but at most `most` retries, and none
    /// that begins later than `patience` after a request's first attempt began.
    pub(crate) fn with_retries_at_most(&self, most: u32, patience: Duration) -> Self {
        let Inner {
            max_retries,
            max_backoff,
            patience: _,
            ceiling,
            permits: _,
            state: _,
        } = &*self.inner;
        let retries = most.min(*max_retries);
        Retrier::with_patience(*ceiling, retries, *max_backoff, Some(patience))
            .of_connection(self.helper.clone())
    }

    /// Run `op` (one S3 request) until it succeeds, fails with an error
    /// that is not worth retrying, or runs out of retries.
    ///
    /// `op` is called once per attempt; each attempt holds one slot of the
    /// shared concurrency limit, which is released while backing off.
    pub(crate) async fn send<T, E, F, Fut>(&self, op: F) -> Result<T, RetryError<E>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SdkError<E, HttpResponse>>>,
        E: ProvideErrorMetadata + std::error::Error + 'static,
    {
        self.send_holding(op).await.map(|(v, _slot)| v)
    }

    /// Like [`Self::send`], but the successful attempt's slot is handed to
    /// the caller, for responses whose body is still to be streamed: the
    /// slot should count against the limit until the body is read.
    pub(crate) async fn send_holding<T, E, F, Fut>(
        &self,
        mut op: F,
    ) -> Result<(T, Slot), RetryError<E>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SdkError<E, HttpResponse>>>,
        E: ProvideErrorMetadata + std::error::Error + 'static,
    {
        let mut retries = 0;
        // Those after an attempt that was the server's failure.
        let mut free = 0;
        let mut silences = 0;
        let mut throttled = false;
        let mut began = None;
        let now = Instant::now();
        let InRun {
            waiting_since,
            waits,
        } = IN_RUN.try_with(InRun::clone).unwrap_or_default();
        let mut request = Request::new(waits, &self.helper);
        let mut wait = Wait {
            wanted: waiting_since.unwrap_or(now),
            began: now,
            charged: None,
        };
        loop {
            // Read before waiting for a slot: a decrease that lands while
            // this request is queued must not count as "before" it.
            let generation = self.inner.state.lock().unwrap().generation;
            let mut slot = self.acquire(&mut request).await;
            request.asked();
            // Silence takes a minute to show, by when those that were queued at
            // the last decrease are all that is sent: each that is silent too
            // says that the server still has too much to do.
            let sent_under = self.inner.state.lock().unwrap().generation;
            let began = *began.get_or_insert_with(Instant::now);
            let sent = Instant::now();
            let result = op().await;
            let is_answered = answered(&result);
            if is_answered {
                self.on_answer(sent.elapsed());
            }
            let err = match result {
                Ok(v) => {
                    self.on_success();
                    slot.waits = request.answered();
                    return Ok((v, slot));
                }
                Err(err) => err,
            };
            drop(slot);
            let class = classify(&err);
            let delay = match class {
                Class::Fatal => {
                    if is_answered {
                        request.answered();
                    }
                    return Err(RetryError {
                        retries,
                        exhausted: None,
                        no_answer: None,
                        source: Box::new(err),
                    });
                }
                Class::Throttling { retry_after } => {
                    let first = !throttled;
                    throttled = true;
                    let notice = self.on_throttle(generation, first, err.code(), retry_after);
                    if let Some(notice) = notice {
                        progress::get().error(notice);
                    }
                    retry_after
                        .map(|d| d.min(MAX_SERVER_DELAY))
                        .unwrap_or_else(|| {
                            backoff(THROTTLING_BASE, retries, self.inner.max_backoff)
                        })
                }
                Class::Transient => backoff(TRANSIENT_BASE, retries, self.inner.max_backoff),
            };
            let unanswered = match class {
                Class::Transient if !is_answered => {
                    let mut state = self.inner.state.lock().unwrap();
                    let limit = match state.is_overloaded() {
                        true => QUIET_LIMIT_IF_OVERLOADED,
                        false => QUIET_LIMIT,
                    };
                    state.life.judge(&mut wait, sent, limit)
                }
                Class::Transient | Class::Throttling { retry_after: _ } | Class::Fatal => {
                    Unanswered::Counts
                }
            };
            let left = self.inner.max_retries.saturating_sub(retries - free);
            let (is_free, left) = match unanswered {
                Unanswered::Counts => (false, left),
                Unanswered::IsFree => (self.inner.max_retries > 0, left),
                Unanswered::NoAnswer(since) => {
                    return Err(RetryError {
                        retries,
                        exhausted: Some(class),
                        no_answer: Some(since),
                        source: Box::new(err),
                    });
                }
            };
            let silence = request_silence(&err).filter(|it| matches!(it, Silence::Whole { .. }));
            let lowered = silence.as_ref().and_then(|_| self.on_silence(sent_under));
            let left = match silence {
                _ if is_free => left.max(1),
                Some(_) => left.min(SILENT_RETRIES.saturating_sub(silences)),
                None => left,
            };
            let out_of_patience = class == Class::Transient
                && (self.inner.patience).is_some_and(|patience| began.elapsed() >= patience);
            if left == 0 || out_of_patience {
                if is_answered {
                    request.answered();
                }
                return Err(RetryError {
                    retries,
                    exhausted: Some(class),
                    no_answer: None,
                    source: Box::new(err),
                });
            }
            let mut trying = Trying { count: None };
            if let Some(silence) = silence {
                silences += u32::from(!is_free);
                trying.count = (!is_free).then(|| (silences, silences + left - 1));
                if lowered.is_some() || self.silence_notice_is_due() {
                    let fewer = match lowered {
                        Some(Lowered { in_flight: _, to }) => {
                            format!(", with at most {to} requests at once")
                        }
                        None => String::new(),
                    };
                    progress::get().error(format_args!("{silence}; {trying}{fewer}"));
                }
            }
            retries += 1;
            free += u32::from(is_free);
            debug!(?class, retries, is_free, ?delay, code = ?err.code(), "retrying S3 request");
            let until = Instant::now() + delay;
            match class {
                Class::Throttling { retry_after: _ } => request.told(Why::SlowDown, until),
                Class::Transient | Class::Fatal if is_answered => request.told(Why::Error, until),
                Class::Transient | Class::Fatal => request.unanswered(trying),
            }
            tokio::time::sleep_until(until).await;
        }
    }

    /// A one-line summary of throttling during this run, if there was any.
    pub fn summary(&self) -> Option<String> {
        let state = self.inner.state.lock().unwrap();
        let plural = |n: usize, what: &str| format!("{n} {what}{}", if n == 1 { "" } else { "s" });
        (state.throttled_requests > 0).then(|| {
            format!(
                "S3 throttled {} ({} in all); parallelism went as low as {} \
                 (it may be {})",
                plural(state.throttled_requests, "request"),
                plural(state.throttled_responses, "throttled response"),
                state.lowest_limit,
                self.inner.ceiling,
            )
        })
    }

    async fn acquire(&self, request: &mut Request) -> Slot {
        let permits = &self.inner.permits;
        // It finds one only if nobody is in line before it.
        let permit = match Arc::clone(permits).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                request.in_line();
                (Arc::clone(permits).acquire_owned().await)
                    .expect("retry semaphore is never closed")
            }
        };
        self.inner.state.lock().unwrap().in_flight += 1;
        Slot {
            retrier: self.clone(),
            permit: Some(permit),
            waits: None,
        }
    }

    fn release(&self, permit: OwnedSemaphorePermit) {
        let mut state = self.inner.state.lock().unwrap();
        state.in_flight -= 1;
        if state.excess > 0 {
            state.excess -= 1;
            permit.forget();
        }
    }

    fn on_success(&self) {
        let mut state = self.inner.state.lock().unwrap();
        if state.limit >= self.inner.ceiling {
            return;
        }
        state.successes_since_increase += 1;
        if state.successes_since_increase >= state.limit {
            state.successes_since_increase = 0;
            state.limit += 1;
            if state.excess > 0 {
                state.excess -= 1;
            } else {
                self.inner.permits.add_permits(1);
            }
        }
    }

    /// Whether no silence was said for [`SILENCE_NOTICE_INTERVAL`]. If so, the
    /// caller says this one now, after the lock is released.
    fn silence_notice_is_due(&self) -> bool {
        let mut state = self.inner.state.lock().unwrap();
        is_due(&mut state.last_silence_notice, SILENCE_NOTICE_INTERVAL)
    }

    /// Halve the limit, unless that was done since `generation`, that of a
    /// request that failed because too much ran at once.
    fn lower(&self, state: &mut State, generation: u64) -> Option<Lowered> {
        if generation != state.generation || state.limit <= 1 {
            return None;
        }
        // Halve what was actually in flight (including this request,
        // whose slot is already released), not the nominal limit:
        // halving an unused limit would slow nothing down.
        let in_flight = state.in_flight + 1;
        let to = (state.limit.min(in_flight) / 2).max(1);
        let reduce = state.limit - to;
        // Permits sitting idle in the semaphore go now; the rest are
        // discarded as in-flight requests return them.
        let forgotten = self.inner.permits.forget_permits(reduce);
        state.excess += reduce - forgotten;
        state.limit = to;
        state.lowest_limit = state.lowest_limit.min(to);
        state.generation += 1;
        state.successes_since_increase = 0;
        Some(Lowered { in_flight, to })
    }

    /// Lower the limit for a request whose answer never began, if the server
    /// has too much to do.
    fn on_silence(&self, generation: u64) -> Option<Lowered> {
        let mut state = self.inner.state.lock().unwrap();
        // Its own slot is released, so none in flight is a lone request.
        if state.in_flight == 0 || !state.is_overloaded() {
            return None;
        }
        let lowered = self.lower(&mut state, generation)?;
        state.last_silence_notice = Some(Instant::now());
        Some(lowered)
    }

    /// An answer began, `wait` after its request was sent.
    fn on_answer(&self, wait: Duration) {
        let mut state = self.inner.state.lock().unwrap();
        state.life.sign(Instant::now());
        state.wait += (wait.as_secs_f64() - state.wait) * NEWEST_WAIT_COUNTS;
    }

    /// Record a throttled response and maybe lower the limit. Returns the
    /// notice to print, which the caller prints after the lock is released
    /// so a slow stderr can't stall every other request.
    fn on_throttle(
        &self,
        generation: u64,
        first_for_request: bool,
        code: Option<&str>,
        retry_after: Option<Duration>,
    ) -> Option<String> {
        let mut state = self.inner.state.lock().unwrap();
        state.throttled_responses += 1;
        if first_for_request {
            state.throttled_requests += 1;
        }
        let code = code.unwrap_or("HTTP 503");
        let waiting = match retry_after {
            Some(d) if d > MAX_SERVER_DELAY => format!(
                "; S3 asked for a {d:?} wait before retrying, waiting the {MAX_SERVER_DELAY:?} maximum"
            ),
            Some(d) => format!("; S3 asked for a {d:?} wait before retrying"),
            None => String::new(),
        };
        if let Some(Lowered { in_flight, to: new }) = self.lower(&mut state, generation) {
            state.last_notice = Some(Instant::now());
            Some(format!(
                "S3 is throttling requests ({code}): {in_flight} were in flight, \
                 reducing parallelism to {new}{waiting}"
            ))
        } else if retry_after.is_some() && is_due(&mut state.last_notice, NOTICE_INTERVAL) {
            Some(format!("S3 is throttling requests ({code}){waiting}"))
        } else {
            None
        }
    }
}

/// S3's answer with this status, its code and the wait it asks for, in ms.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn service_error_of<E>(
    generic: fn(aws_sdk_s3::error::ErrorMetadata) -> E,
    status: u16,
    code: Option<&str>,
    retry_after: Option<&str>,
) -> SdkError<E, HttpResponse> {
    let mut meta = aws_sdk_s3::error::ErrorMetadata::builder();
    if let Some(code) = code {
        meta = meta.code(code);
    }
    let status = status.try_into().expect("a test's status is one");
    let mut raw = HttpResponse::new(status, aws_smithy_types::body::SdkBody::empty());
    if let Some(ms) = retry_after {
        raw.headers_mut().insert("x-amz-retry-after", ms.to_owned());
    }
    SdkError::service_error(generic(meta.build()), raw)
}

/// [`service_error_of`] a listing.
#[cfg(test)]
pub(crate) fn service_error(
    status: u16,
    code: Option<&str>,
    retry_after: Option<&str>,
) -> SdkError<aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error, HttpResponse> {
    let generic = aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error::generic;
    service_error_of(generic, status, code, retry_after)
}

/// An attempt that a server takes and never answers.
#[cfg(any(test, feature = "test-support"))]
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own error, as `send` takes it"
)]
pub(crate) async fn silent_attempt<T, E>() -> Result<T, SdkError<E, HttpResponse>> {
    tokio::time::sleep(Duration::from_secs(60)).await;
    Err(SdkError::dispatch_failure(silent_connection()))
}

/// An attempt whose connection is lost at once.
#[cfg(any(test, feature = "test-support"))]
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own error, as `send` takes it"
)]
pub(crate) async fn reset_attempt<T, E>() -> Result<T, SdkError<E, HttpResponse>> {
    Err(SdkError::dispatch_failure(
        aws_smithy_runtime_api::client::result::ConnectorError::io("reset".into()),
    ))
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn silent_connection() -> aws_smithy_runtime_api::client::result::ConnectorError {
    aws_smithy_runtime_api::client::result::ConnectorError::timeout(
        "HTTP read timeout occurred after 60s".into(),
    )
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use assert2::check;
    use aws_sdk_s3::error::ErrorMetadata;
    use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
    use aws_smithy_runtime_api::client::result::ConnectorError;
    use aws_smithy_runtime_api::http::StatusCode;
    use aws_smithy_types::body::SdkBody;
    use rstest::rstest;

    use super::*;

    #[test]
    fn classifies_like_the_aws_retry_spec() {
        check!(
            classify(&service_error(503, Some("SlowDown"), None))
                == Class::Throttling { retry_after: None }
        );
        check!(
            classify(&service_error(503, Some("SlowDown"), Some("5000")))
                == Class::Throttling {
                    retry_after: Some(Duration::from_secs(5))
                }
        );
        // A throttled HEAD has no body, so no code.
        check!(
            classify(&service_error(503, None, None)) == Class::Throttling { retry_after: None }
        );
        // Any 503 is S3 asking us to slow down.
        check!(
            classify(&service_error(503, Some("ServiceUnavailable"), None))
                == Class::Throttling { retry_after: None }
        );
        check!(classify(&service_error(500, Some("InternalError"), None)) == Class::Transient);
        // 5xx are retried whatever the code, as the SDK does.
        check!(classify(&service_error(500, Some("SomethingNew"), None)) == Class::Transient);
        check!(classify(&service_error(502, None, None)) == Class::Transient);
        check!(classify(&service_error(400, Some("RequestTimeout"), None)) == Class::Transient);
        check!(classify(&service_error(403, Some("AccessDenied"), None)) == Class::Fatal);
        check!(classify(&service_error(404, Some("NoSuchBucket"), None)) == Class::Fatal);
    }

    /// S3's own answer if there is one, else the innermost error.
    #[test]
    fn brief_is_the_cause_alone() {
        let brief = |source, exhausted| {
            let error = RetryError {
                retries: 3,
                exhausted,
                no_answer: None,
                source: Box::new(source),
            };
            check!(error.to_string().contains(&error.after_retries()));
            error.brief()
        };
        let denied = service_error(403, Some("AccessDenied"), None);
        check!(brief(denied, None) == "AccessDenied");
        let slow = service_error(503, Some("SlowDown"), None);
        let throttled = Some(Class::Throttling { retry_after: None });
        check!(brief(slow, throttled) == "SlowDown (still throttled after 3 retries)");
        // A proxy's answer, or a HEAD's, may have no code.
        for (status, want) in [(403, "HTTP 403"), (502, "HTTP 502"), (503, "HTTP 503")] {
            check!(brief(service_error(status, None, None), None) == want);
        }
        let meta = ErrorMetadata::builder()
            .code("AccessDenied")
            .message("Not yours")
            .build();
        let raw = HttpResponse::new(StatusCode::try_from(403).unwrap(), SdkBody::empty());
        let worded = SdkError::service_error(ListObjectsV2Error::generic(meta), raw);
        check!(brief(worded, None) == "AccessDenied: Not yours");
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        let why = refused.to_string();
        let timeout = SdkError::timeout_error(Box::new(refused));
        check!(brief(timeout, None) == why);
    }

    #[test]
    fn backoff_is_capped_and_jittered() {
        let cap = Duration::from_secs(20);
        for retry in 0..40 {
            let d = backoff(THROTTLING_BASE, retry, cap);
            check!(d <= cap);
            check!(d <= THROTTLING_BASE * 2u32.saturating_pow(retry));
        }
    }

    fn limit(r: &Retrier) -> usize {
        r.inner.state.lock().unwrap().limit
    }

    fn generation(r: &Retrier) -> u64 {
        r.inner.state.lock().unwrap().generation
    }

    #[tokio::test]
    async fn throttle_halves_in_flight_once_per_generation() {
        let r = Retrier::new(100, 3, Duration::from_secs(1));
        let mut slots = Vec::new();
        for _ in 0..8 {
            slots.push(r.acquire(&mut Request::new(None, &r.helper)).await);
        }
        let gen0 = generation(&r);
        // Two of the eight in-flight requests come back throttled; each
        // releases its slot before reporting, as `send_holding` does.
        slots.pop();
        r.on_throttle(gen0, true, Some("SlowDown"), None);
        slots.pop();
        r.on_throttle(gen0, true, Some("SlowDown"), None);
        // Half of the eight in flight, not half of the nominal 100.
        check!(limit(&r) == 4);
        // Idle permits went immediately; the rest go as slots come back.
        check!(r.inner.permits.available_permits() == 0);
        drop(slots);
        check!(r.inner.permits.available_permits() == 4);
        // A request issued after the decrease lowers it again.
        let slot = r.acquire(&mut Request::new(None, &r.helper)).await;
        let gen1 = generation(&r);
        drop(slot);
        r.on_throttle(gen1, true, Some("SlowDown"), None);
        check!(limit(&r) == 1);
        check!(r.inner.permits.available_permits() == 1);
    }

    #[tokio::test]
    async fn successes_grow_limit_back_to_ceiling() {
        let r = Retrier::new(4, 3, Duration::from_secs(1));
        r.on_throttle(generation(&r), true, Some("SlowDown"), None);
        check!(limit(&r) == 1);
        r.on_success();
        check!(limit(&r) == 2);
        for _ in 0..2 {
            r.on_success();
        }
        check!(limit(&r) == 3);
        for _ in 0..100 {
            r.on_success();
        }
        check!(limit(&r) == 4);
        check!(r.inner.permits.available_permits() == 4);
    }

    #[tokio::test]
    async fn held_slot_counts_until_dropped() {
        let r = Retrier::new(1, 0, Duration::from_millis(1));
        let (_, slot) = r
            .send_holding(|| async { Ok::<_, SdkError<ListObjectsV2Error, HttpResponse>>(()) })
            .await
            .unwrap();
        check!(r.inner.permits.available_permits() == 0);
        drop(slot);
        check!(r.inner.permits.available_permits() == 1);
    }

    #[tokio::test(start_paused = true)]
    async fn send_retries_throttles_and_honors_retry_after() {
        let r = Retrier::new(4, 3, Duration::from_millis(1));
        let mut attempts = 0;
        let start = tokio::time::Instant::now();
        let result = r
            .send(|| {
                attempts += 1;
                let attempt = attempts;
                async move {
                    if attempt == 1 {
                        Err(service_error(503, Some("SlowDown"), Some("5000")))
                    } else {
                        Ok(attempt)
                    }
                }
            })
            .await;
        check!(result.ok() == Some(2));
        // The server's 5s is honored even though --max-backoff is 1ms.
        check!(start.elapsed() >= Duration::from_secs(5));
    }

    /// Under the TUI a throttle notice must not draw over the screen: it
    /// goes through `Progress::print` into the capture.
    #[tokio::test(start_paused = true)]
    async fn a_throttle_during_a_capture_writes_nothing_to_the_sink() {
        crate::stderr_capture::sink_to_buffer();
        crate::progress::init_hidden();
        crate::stderr_capture::begin();
        let r = Retrier::new(4, 3, Duration::from_millis(1));
        let mut attempts = 0;
        let result = r
            .send(|| {
                attempts += 1;
                let attempt = attempts;
                async move {
                    if attempt == 1 {
                        Err(service_error(503, Some("SlowDown"), None))
                    } else {
                        Ok(attempt)
                    }
                }
            })
            .await;
        check!(result.ok() == Some(2));
        check!(crate::stderr_capture::sink_contents() == "");
        crate::stderr_capture::end();
        check!(
            crate::stderr_capture::sink_contents().contains("S3 is throttling requests (SlowDown)")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn send_gives_up_after_max_retries() {
        let r = Retrier::new(4, 2, Duration::from_millis(10));
        let mut attempts = 0;
        let result: Result<(), _> = r
            .send(|| {
                attempts += 1;
                async { Err(service_error(503, Some("SlowDown"), None)) }
            })
            .await;
        check!(attempts == 3);
        let err = result.unwrap_err();
        check!(err.to_string().contains("still throttled after 2 retries"));
    }

    /// What fails at once is tried again as often as may be; what took its time
    /// to fail is not. Being told to slow down is an answer.
    #[tokio::test(start_paused = true)]
    async fn patience_ends_the_retries_of_what_is_slow_to_fail() {
        let patience = Duration::from_secs(30);
        let r = Retrier::new(4, 9, Duration::from_millis(1)).with_retries_at_most(3, patience);
        for (code, takes, tries) in [
            ("InternalError", Duration::ZERO, 4),
            ("InternalError", patience, 1),
            ("SlowDown", patience, 4),
        ] {
            let mut attempts = 0;
            let result: Result<(), _> = r
                .send(|| {
                    attempts += 1;
                    async move {
                        tokio::time::sleep(takes).await;
                        Err(service_error(500, Some(code), None))
                    }
                })
                .await;
            check!(result.is_err());
            check!(attempts == tries, "{code} {takes:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn patience_begins_with_a_slot() {
        let patience = Duration::from_secs(30);
        let r = Retrier::new(1, 9, Duration::from_millis(1)).with_retries_at_most(3, patience);
        let slot = r.acquire(&mut Request::new(None, &r.helper)).await;
        let mut attempts = 0;
        let queued = r.send(|| {
            attempts += 1;
            let first = attempts == 1;
            async move {
                match first {
                    true => Err(service_error(500, None, None)),
                    false => Ok(()),
                }
            }
        });
        let others = async {
            tokio::time::sleep(patience * 2).await;
            drop(slot);
        };
        let (result, ()) = tokio::join!(queued, others);
        check!(result.is_ok(), "{result:?}");
    }

    type Failure = SdkError<ListObjectsV2Error, HttpResponse>;

    /// How a request fails, as either client says it.
    #[derive(Clone, Copy)]
    enum Fails {
        Silent,
        CutShort,
        NotConnected,
        ServerError,
    }

    impl Fails {
        fn error(self) -> Failure {
            let timeout = |what| {
                let words = format!("HTTP {what} timeout occurred after 60s");
                SdkError::dispatch_failure(ConnectorError::timeout(words.into()))
            };
            match self {
                Fails::Silent => timeout("read"),
                Fails::CutShort => {
                    let words = "minimum throughput was specified at 1 B/s, \
                                 but throughput of 0 B/s was observed";
                    let ok = StatusCode::try_from(200).unwrap();
                    SdkError::response_error(words, HttpResponse::new(ok, SdkBody::empty()))
                }
                Fails::NotConnected => timeout("connect"),
                Fails::ServerError => service_error(500, None, None),
            }
        }
    }

    use Fails::{CutShort, NotConnected, ServerError, Silent};

    #[rstest]
    #[case::silent(10, &[Silent], 4, &["1 of 3", "2 of 3", "3 of 3"])]
    #[case::fewer_are_allowed(2, &[Silent], 3, &["1 of 2", "2 of 2"])]
    #[case::none_is_allowed(0, &[Silent], 1, &[])]
    #[case::fewer_are_left(4, &[NotConnected, NotConnected, Silent], 5, &["1 of 2", "2 of 2"])]
    #[case::cut_short(5, &[CutShort], 6, &[])]
    #[case::not_connected(5, &[NotConnected], 6, &[])]
    #[case::a_server_error(5, &[ServerError], 6, &[])]
    #[tokio::test(start_paused = true)]
    async fn only_silence_has_retries_of_its_own_and_says_so(
        #[case] max_retries: u32,
        // The last again and again.
        #[case] fails: &[Fails],
        #[case] attempts: usize,
        #[case] says: &[&str],
    ) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(4, max_retries, Duration::from_millis(1));
        let mut sent = 0;
        let result: Result<(), _> = r
            .send(|| {
                let fails = fails[sent.min(fails.len() - 1)];
                sent += 1;
                async move {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Err(fails.error())
                }
            })
            .await;
        check!(result.is_err());
        check!(sent == attempts);
        let line = |n| format!("the server did not answer within 60s; trying again ({n})\n");
        let lines: String = says.iter().map(line).collect();
        check!(crate::stderr_capture::sink_contents() == lines);
    }

    #[tokio::test(start_paused = true)]
    async fn many_silent_requests_say_so_once() {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_millis(1));
        let sent = Cell::new(0);
        let one = async |i| {
            tokio::time::sleep(Duration::from_millis(500) * i).await;
            r.send(|| async {
                sent.set(sent.get() + 1);
                let is_silent = sent.get() <= 100;
                tokio::time::sleep(Duration::from_secs(60)).await;
                match is_silent {
                    true => Err(Silent.error()),
                    false => Ok(()),
                }
            })
            .await
        };
        let all = futures::future::join_all((0..100).map(one)).await;
        check!(all.iter().all(Result::is_ok));
        check!(crate::stderr_capture::sink_contents().lines().count() == 1);
    }

    /// Those that fail together lower it once.
    #[rstest]
    #[case::a_server_that_queues(40, 4, ", with at most 4 requests at once")]
    #[case::a_quick_one(1, 8, "")]
    #[tokio::test(start_paused = true)]
    async fn silence_halves_what_runs_at_once_if_answers_are_late_too(
        #[case] answered_after: u64,
        #[case] at_once: usize,
        #[case] fewer: &str,
    ) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_millis(1));
        for _ in 0..8 {
            let answer = r.send(|| async {
                tokio::time::sleep(Duration::from_secs(answered_after)).await;
                Ok::<_, Failure>(())
            });
            check!(answer.await.is_ok());
        }
        let (sent, running, most) = (Cell::new(0), Cell::new(0), Cell::new(0));
        let one = || {
            r.send(|| async {
                sent.set(sent.get() + 1);
                let is_first = sent.get() <= 8;
                running.set(running.get() + 1);
                if !is_first {
                    most.set(most.get().max(running.get()));
                }
                tokio::time::sleep(Duration::from_secs(if is_first { 60 } else { 1 })).await;
                running.set(running.get() - 1);
                match is_first {
                    true => Err(Silent.error()),
                    false => Ok(()),
                }
            })
        };
        let all = futures::future::join_all((0..8).map(|_| one())).await;
        check!(all.iter().all(Result::is_ok));
        check!(most.get() == at_once);
        let said = format!("the server did not answer within 60s; trying again{fewer}\n");
        check!(crate::stderr_capture::sink_contents() == said);
        // S3 throttled nothing.
        check!(r.summary() == None);
    }

    /// What a download of `requests` files, 500 at once, meets with from a server
    /// that answers in a second, but fails each attempt that ends within `down`,
    /// in turn as `fails` says. The first that got no answer for too long ends it,
    /// as it ends a run.
    async fn while_down(
        r: &Retrier,
        requests: usize,
        down: std::ops::Range<Duration>,
        fails: &[Fails],
    ) -> (usize, Vec<RetryError<ListObjectsV2Error>>) {
        use futures::StreamExt as _;
        let began = Instant::now();
        let failed = Cell::new(0);
        let attempt = || async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if !down.contains(&began.elapsed()) {
                return Ok(());
            }
            let fails = fails[failed.replace(failed.get() + 1) % fails.len()];
            let rest = match fails {
                Silent => 59,
                CutShort | NotConnected | ServerError => 2,
            };
            tokio::time::sleep(Duration::from_secs(rest)).await;
            Err(fails.error())
        };
        let mut all = futures::stream::iter(0..requests)
            .map(|_| r.send(attempt))
            .buffer_unordered(500);
        let (mut saved, mut errors) = (0, Vec::new());
        while let Some(result) = all.next().await {
            match result {
                Ok(()) => saved += 1,
                Err(e) => {
                    let is_end = e.no_answer().is_some();
                    errors.push(e);
                    if is_end {
                        break;
                    }
                }
            }
        }
        (saved, errors)
    }

    #[rstest]
    #[case::silent(&[Silent])]
    #[case::unreachable(&[NotConnected])]
    #[case::both(&[Silent, NotConnected])]
    #[tokio::test(start_paused = true)]
    async fn a_server_that_dies_halfway_ends_all_at_once(#[case] fails: &[Fails]) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(10_000, 10, Duration::from_secs(20));
        let began = Instant::now();
        let died = Duration::from_millis(5500);
        let (saved, errors) = while_down(&r, 5000, died..Duration::MAX, fails).await;
        check!(saved == 2500);
        check!(errors.len() == 1);
        check!(errors[0].no_answer().is_some());
        let last_answer = Duration::from_secs(5);
        let took = began.elapsed() - last_answer;
        check!(took >= QUIET_LIMIT);
        check!(took < Duration::from_secs(300));

        // What is asked next has its own retries, and then its own error.
        let next = r
            .send(|| async { Err::<(), _>(NotConnected.error()) })
            .await;
        let next = next.unwrap_err();
        check!(next.no_answer().is_none());
        check!(next.retries == 10);
        check!(r.send(|| async { Ok::<_, Failure>(()) }).await.is_ok());
    }

    #[rstest]
    #[case::silent(&[Silent])]
    #[case::unreachable(&[NotConnected])]
    #[case::both(&[Silent, NotConnected])]
    #[tokio::test(start_paused = true)]
    async fn two_minutes_without_a_network_lose_nothing(#[case] fails: &[Fails]) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(10_000, 10, Duration::from_secs(20));
        let down = Duration::from_millis(5500)..Duration::from_millis(125_500);
        let (saved, errors) = while_down(&r, 5000, down, fails).await;
        check!(saved == 5000);
        check!(errors.is_empty());
    }

    /// While others are answered, or a body still comes, a request that isn't
    /// answered has only its own retries, and nothing else ends with it.
    #[rstest]
    #[case::others_are_answered(true)]
    #[case::a_body_still_comes(false)]
    #[tokio::test(start_paused = true)]
    async fn a_sign_of_life_keeps_a_server_alive(#[case] by_answers: bool) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        let answer = || async { Ok::<_, Failure>(()) };
        let (_, slot) = r.send_holding(answer).await.unwrap();
        let signs = async {
            loop {
                tokio::time::sleep(Duration::from_secs(50)).await;
                match by_answers {
                    true => r.send(answer).await.unwrap(),
                    false => slot.heard(),
                }
            }
        };
        let silent = r.send(|| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Err::<(), _>(Silent.error())
        });
        let failed = tokio::select! {
            failed = silent => failed.unwrap_err(),
            () = signs => unreachable!(),
        };
        check!(failed.no_answer().is_none());
        check!(failed.retries == SILENT_RETRIES);
    }

    /// A server that is late with everything can first work off what was given up:
    /// here it says nothing for five minutes.
    #[rstest]
    #[case::overloaded(40, true)]
    #[case::quick(1, false)]
    #[tokio::test(start_paused = true)]
    async fn an_overloaded_server_has_longer(#[case] answered_after: u64, #[case] is_saved: bool) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        for _ in 0..8 {
            let answer = r.send(|| async {
                tokio::time::sleep(Duration::from_secs(answered_after)).await;
                Ok::<_, Failure>(())
            });
            check!(answer.await.is_ok());
        }
        let quiet = Instant::now();
        let one = || {
            r.send(|| async {
                if quiet.elapsed() > Duration::from_secs(300) {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
                Err(Silent.error())
            })
        };
        let (a, b) = tokio::join!(one(), one());
        check!([a.is_ok(), b.is_ok()] == [is_saved; 2]);
    }

    /// The time in which nobody asked says nothing of the server.
    #[tokio::test(start_paused = true)]
    async fn the_time_before_a_request_is_no_silence() {
        let r = Retrier::new(100, 2, Duration::from_secs(20));
        check!(r.send(|| async { Ok::<_, Failure>(()) }).await.is_ok());
        tokio::time::sleep(QUIET_LIMIT * 2).await;
        let failed = r
            .send(|| async { Err::<(), _>(NotConnected.error()) })
            .await;
        let failed = failed.unwrap_err();
        check!(failed.no_answer().is_none());
        check!(failed.retries == 2);
    }

    /// Those that waited for a slot when the limit fell are sent under the new
    /// one, so their silence lowers it again.
    #[tokio::test(start_paused = true)]
    async fn silence_lowers_again_for_what_was_queued() {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(8, 10, Duration::from_millis(1));
        for _ in 0..8 {
            let answer = r.send(|| async {
                tokio::time::sleep(Duration::from_secs(40)).await;
                Ok::<_, Failure>(())
            });
            check!(answer.await.is_ok());
        }
        let one = |_| {
            r.send(|| async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Err::<(), _>(Silent.error())
            })
        };
        let all = futures::future::join_all((0..16).map(one));
        check!(
            tokio::time::timeout(Duration::from_secs(130), all)
                .await
                .is_err()
        );
        check!(r.inner.state.lock().unwrap().lowest_limit == 2);
    }

    /// S3 said to wait for longer than a silence may last, and the first
    /// connection after that is lost.
    #[tokio::test(start_paused = true)]
    async fn waiting_as_s3_asked_is_no_silence() {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        let one = |_| {
            let sent = Cell::new(0);
            let r = &r;
            async move {
                r.send(|| {
                    sent.set(sent.get() + 1);
                    std::future::ready(match sent.get() {
                        1 => Err(service_error(503, Some("SlowDown"), Some("240000"))),
                        2 => Err(NotConnected.error()),
                        _ => Ok(()),
                    })
                })
                .await
            }
        };
        let all = futures::future::join_all((0..50).map(one)).await;
        check!(all.iter().filter(|it| it.is_err()).count() == 0);
    }

    /// A silence is not that of what begins after it, though it ends the rest:
    /// neither once all that waited is cancelled, nor while it still waits.
    #[rstest]
    #[case::cancelled(215, 216)]
    #[case::still_waiting(300, 230)]
    #[tokio::test(start_paused = true)]
    async fn what_begins_after_a_silence_starts_anew(#[case] cancelled: u64, #[case] begins: u64) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        check!(r.send(|| async { Ok::<_, Failure>(()) }).await.is_ok());
        let old = async {
            let all = futures::future::join_all(
                (0..2).map(|_| r.send(silent_attempt::<(), ListObjectsV2Error>)),
            );
            tokio::time::timeout(Duration::from_secs(cancelled), all).await
        };
        let new = async {
            tokio::time::sleep(Duration::from_secs(begins)).await;
            let sent = Cell::new(0);
            r.send(|| {
                sent.set(sent.get() + 1);
                let first = sent.get() == 1;
                async move {
                    // Still on its way when the old ones are given up.
                    tokio::time::sleep(Duration::from_secs(15)).await;
                    match first {
                        true => Err(NotConnected.error()),
                        false => Ok(()),
                    }
                }
            })
            .await
        };
        let (_, new) = tokio::join!(old, new);
        check!(new.is_ok());
    }

    /// A request that takes over a time without a sign isn't given up for a lost
    /// connection alone. Nor is one whose time an answer made void, when another
    /// run then met silence.
    #[rstest]
    #[case::no_sign_since(false)]
    #[case::another_silence_since(true)]
    #[tokio::test(start_paused = true)]
    async fn a_lost_connection_is_no_silence_taken_over(#[case] is_answered: bool) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        let answer = || r.send(|| async { Ok::<_, Failure>(()) });
        check!(answer().await.is_ok());
        let silent = || r.send(silent_attempt::<(), ListObjectsV2Error>);
        let since = silent().await.unwrap_err().no_answer();
        check!(since.is_some());
        if is_answered {
            check!(answer().await.is_ok());
            let again = silent().await.unwrap_err().no_answer();
            check!(again > since);
        }
        let sent = Cell::new(0);
        let next = r.send(|| {
            sent.set(sent.get() + 1);
            let is_first = sent.get() == 1;
            async move {
                match is_first {
                    true => reset_attempt::<(), ListObjectsV2Error>().await,
                    false => Ok(()),
                }
            }
        });
        check!(in_run(since, Waits::default(), next).await.is_ok());
        check!(sent.get() == 2);
    }

    /// One request that can't be served gives up as it would alone, whatever
    /// else the server does.
    #[rstest]
    #[case(100)]
    #[case(5000)]
    #[tokio::test(start_paused = true)]
    async fn a_body_that_comes_gives_no_endless_retries(#[case] piece_every_ms: u64) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        let (_, slot) = r
            .send_holding(|| async { Ok::<_, Failure>(()) })
            .await
            .unwrap();
        let body = async {
            loop {
                tokio::time::sleep(Duration::from_millis(piece_every_ms)).await;
                slot.heard();
            }
        };
        let sent = Cell::new(0);
        let bad = r.send(|| {
            sent.set(sent.get() + 1);
            async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Err::<(), _>(NotConnected.error())
            }
        });
        let failed = tokio::select! {
            failed = bad => failed.unwrap_err(),
            () = body => unreachable!(),
        };
        check!(failed.no_answer().is_none());
        // Ten are charged, and some of the first fall between two pieces.
        let sent = sent.get();
        check!(sent < 40);
    }

    /// The server is dead before the first request of a download, and answered a
    /// search before that.
    #[rstest]
    #[case::silent(5, Silent)]
    #[case::unreachable(5, NotConnected)]
    #[case::silent_long_after(3600, Silent)]
    #[tokio::test(start_paused = true)]
    async fn a_server_that_died_before_the_download_ends_it(
        #[case] idle: u64,
        #[case] fails: Fails,
    ) {
        crate::stderr_capture::sink_to_buffer();
        let r = Retrier::new(100, 10, Duration::from_secs(20));
        check!(r.send(|| async { Ok::<_, Failure>(()) }).await.is_ok());
        tokio::time::sleep(Duration::from_secs(idle)).await;
        let began = Instant::now();
        let (saved, errors) = while_down(&r, 5000, Duration::ZERO..Duration::MAX, &[fails]).await;
        check!(saved == 0);
        check!(errors.len() == 1);
        check!(errors[0].no_answer().is_some());
        check!(began.elapsed() < Duration::from_secs(300));
    }

    #[tokio::test]
    async fn final_throttle_still_lowers_limit_and_counts() {
        // With no retries at all, throttling must still slow the run down
        // and show up in the summary.
        let r = Retrier::new(4, 0, Duration::from_millis(10));
        let result: Result<(), _> = r
            .send(|| async { Err(service_error(503, Some("SlowDown"), None)) })
            .await;
        check!(
            result
                .unwrap_err()
                .to_string()
                .contains("still throttled after 0 retries")
        );
        check!(limit(&r) == 1);
        check!(r.summary().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn server_delay_is_capped() {
        let r = Retrier::new(4, 1, Duration::from_millis(1));
        let mut attempts = 0;
        let start = tokio::time::Instant::now();
        let result = r
            .send(|| {
                attempts += 1;
                let attempt = attempts;
                async move {
                    if attempt == 1 {
                        Err(service_error(503, Some("SlowDown"), Some("86400000")))
                    } else {
                        Ok(())
                    }
                }
            })
            .await;
        check!(result.is_ok());
        check!(start.elapsed() >= MAX_SERVER_DELAY);
        check!(start.elapsed() < MAX_SERVER_DELAY + Duration::from_secs(1));
    }

    #[tokio::test]
    async fn summary_counts_requests_not_responses() {
        let r = Retrier::new(4, 3, Duration::from_millis(1));
        let mut attempts = 0;
        let result = r
            .send(|| {
                attempts += 1;
                let attempt = attempts;
                async move {
                    if attempt <= 3 {
                        Err(service_error(503, Some("SlowDown"), None))
                    } else {
                        Ok(())
                    }
                }
            })
            .await;
        check!(result.is_ok());
        let summary = r.summary().unwrap();
        check!(summary.contains("S3 throttled 1 request (3 throttled responses in all)"));
    }

    #[tokio::test]
    async fn send_does_not_retry_fatal_errors() {
        let r = Retrier::new(4, 5, Duration::from_millis(10));
        let mut attempts = 0;
        let result: Result<(), _> = r
            .send(|| {
                attempts += 1;
                async { Err(service_error(403, Some("AccessDenied"), None)) }
            })
            .await;
        check!(attempts == 1);
        check!(!result.unwrap_err().to_string().contains("after"));
    }
}
