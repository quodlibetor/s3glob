//! What the GUI prototype sees of the session: one bucket, one `Session`,
//! and a query as a stream of plain rows. Prototype only.

use std::sync::Arc;

use anyhow::Result;
use clap::Parser as _;

use crate::bucket::Bucket;
use crate::cache::Cache;
use crate::glob_matcher::PrefixResult;
use crate::session::{
    QueryEvent, QueryHandle, Session, SessionOptions, Supersession, TerminalStatus, WallClock,
};

pub struct Row {
    pub key: String,
    /// `None` for a common prefix.
    pub size: Option<u64>,
    pub date: String,
}

pub enum Event {
    Rows(Vec<Row>),
    Note(String),
}

pub struct Core {
    // The queries' tasks run here; the GUI's executor polls only the handle.
    runtime: tokio::runtime::Runtime,
    session: Session<Cache<Bucket>>,
    opts: crate::Opts,
}

impl Core {
    /// Connect as `s3glob tui <bucket>` does, with the environment's AWS
    /// settings (`AWS_ENDPOINT_URL` for a fake).
    pub fn connect(bucket: &str) -> Result<Self> {
        let opts = crate::Opts::try_parse_from(["s3glob", "tui", bucket])?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("s3glob-tokio")
            .enable_all()
            .build()?;
        let retrier = crate::new_retrier(&opts)?;
        let source =
            runtime.block_on(crate::connect_bucket(&opts, &bucket.to_owned(), &retrier))?;
        let cache = Arc::new(Cache::new(source, Arc::new(WallClock)));
        let session = Session::new(
            cache,
            SessionOptions {
                supersession: Supersession::CancelPrevious,
                error_policy: opts.error_policy(),
            },
        );
        Ok(Self {
            runtime,
            session,
            opts,
        })
    }

    /// Start `glob`, superseding the previous query. Callable from any
    /// thread; enters the runtime itself.
    pub fn query(&self, glob: &str) -> Query {
        let _guard = self.runtime.enter();
        Query(self.session.query_glob(glob, &self.opts.glob_options()))
    }
}

pub struct Query(QueryHandle);

impl Query {
    /// Awaits only a tokio channel, so any executor can poll it.
    pub async fn next(&mut self) -> Option<Event> {
        Some(match self.0.next().await? {
            QueryEvent::Matches(batch) => Event::Rows(batch.into_iter().map(row).collect()),
            QueryEvent::ListingFailed { message } => Event::Note(message),
            QueryEvent::LimitReached(_) => Event::Note("stopped at the prefix limit".to_owned()),
        })
    }

    pub async fn finish(self) -> String {
        match self.0.finish().await {
            TerminalStatus::Completed { .. } => "complete".to_owned(),
            TerminalStatus::Cancelled { .. } => "cancelled".to_owned(),
            TerminalStatus::Failed(why) => format!("failed: {why:?}"),
        }
    }
}

fn row(found: PrefixResult) -> Row {
    match found {
        PrefixResult::Object(o) => Row {
            size: u64::try_from(o.size).ok(),
            date: o
                .last_modified
                .fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)
                .unwrap_or_default(),
            key: o.key,
        },
        PrefixResult::Prefix(key) => Row {
            key,
            size: None,
            date: String::new(),
        },
    }
}
