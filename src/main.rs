use std::io::{self, IsTerminal as _, Write as _};
use std::num::{NonZeroU16, NonZeroUsize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use aws_config::meta::region::RegionProviderChain;
use aws_sdk_s3::primitives::DateTime;
use aws_sdk_s3::{Client, config::BehaviorVersion, config::Region};
use clap::{ArgAction, Parser, Subcommand, ValueEnum};
use glob_matcher::{
    GlobOptions, ListResult, ListingError, MatchSender, PrefixLimit, PrefixResult, S3Engine,
};
use humansize::{DECIMAL, FormatSizeOptions, SizeFormatter};
use messaging::{MESSAGE_LEVEL, MessageLevel};
use num_format::{Locale, ToFormattedString};
use run_control::{ErrorPolicy, FailureKind, Lost, ReportOutcome, RunControl, RunEnd, StopCause};
use serde::Serialize;
use tokio::runtime::Runtime;
use tracing::debug;

mod bucket;
mod cache;
#[cfg(unix)]
mod daemon;
mod download;
mod glob_matcher;
mod listing;
mod messaging;
mod platform_tls;
mod progress;
#[cfg(test)]
mod proptest_support;
mod retry;
mod run_control;
mod session;
mod spawn;
mod stderr_capture;
mod tui;

#[derive(Debug, Subcommand)]
enum Command {
    /// List objects matching the pattern
    #[clap(name = "ls")]
    List {
        /// Glob pattern to match objects against
        ///
        /// The pattern can either be an s3 uri or a <bucket>/<glob> without the
        /// s3://
        ///
        /// Example:
        ///     s3://my-bucket/my_prefix/2024-12-*/something_else/*
        ///     my-bucket/my_prefix/2024-12-*/something_else/*
        #[clap(verbatim_doc_comment)]
        pattern: String,

        /// Format string for output
        ///
        /// This is a string that will be formatted for each object.
        ///
        /// The format string can use the following variables:
        ///
        /// - `{kind}`: the kind of the result.
        ///   Either "OBJ" (if it is an object) or "PRE" (if it is a prefix)
        /// - `{key}`: the key of the object
        /// - `{bucket}`: the bucket name
        /// - `{uri}`: the s3 uri of the object, e.g. s3://my-bucket/my-object.txt
        /// - `{size_bytes}`: the size of the object in bytes, with no suffix
        /// - `{size_human}`: the size of the object in a decimal format (e.g. 1.23MB)
        /// - `{last_modified}`: the last modified date of the object, RFC3339 format
        /// - `{etag}`: the object ETag
        /// - `{storage_class}`: STANDARD, GLACIER, etc.
        /// - `{restore_in_progress}`: "true"/"false" if the object is a Glacier
        ///   restore in progress, empty otherwise
        /// - `{restore_expiry}`: RFC3339 expiry of an active restore, empty otherwise
        /// - `{checksums}`: comma-separated list of additional-checksum algorithms
        ///
        /// For example, the default format looks as though you ran s3glob like this:
        ///
        ///     s3glob ls -f "{last_modified} {size_human} {key}" "my-bucket/*"
        ///
        /// Mutually exclusive with `--output json` and `--output ndjson`.
        #[clap(short, long, verbatim_doc_comment)]
        format: Option<String>,

        /// Stream keys as they are found, rather than sorting and printing at the end
        #[clap(long)]
        stream: bool,

        /// Output format: text|json|ndjson
        ///
        /// - `text` (default): one match per line, optionally formatted by --format
        /// - `json`: a single sorted JSON array of records (buffered until end)
        /// - `ndjson`: one JSON record per line, streamed in arrival order
        ///
        /// JSON records carry the full object metadata: type ("object" or "prefix"),
        /// bucket, key, uri, size, last_modified, etag, storage_class,
        /// checksum_algorithms, and restore_status.
        #[clap(short, long, verbatim_doc_comment, default_value = "text")]
        output: OutputFormat,
    },

    /// Download objects matching the pattern
    #[clap(name = "dl")]
    Download {
        /// Glob pattern to match objects against
        ///
        /// The pattern can either be an s3 uri or a <bucket>/<glob> without the
        /// s3://
        ///
        /// Example:
        ///     s3://my-bucket/my_prefix/2024-12-*/something_else/*
        ///     my-bucket/my_prefix/2024-12-*/something_else/*
        #[clap(verbatim_doc_comment)]
        pattern: String,

        /// The destination directory to download the objects to
        ///
        /// The full key name will be reproduced in the directory, so multiple
        /// folders may be created.
        dest: String,

        /// Control how S3 object keys are mapped to local file paths
        ///
        /// - absolute | abs: the full key path will be reproduced in the
        ///   destination
        /// - from-first-glob | g: the key path relative to the first path part
        ///   containing a glob in the pattern will be reproduced in the
        ///   destination: `logs/2024-*/a*` saves `2024-01/abc`, and `foo*`
        ///   saves `foobar` under its full name. One character in brackets
        ///   (`[*]`) is not a glob
        /// - shortest | s: the shortest path that can be made without conflicts.
        ///   This strips the longest common directory prefix from the key path.
        #[clap(short, long, verbatim_doc_comment, default_value = "from-first-glob")]
        path_mode: PathMode,

        /// Flatten the downloaded files into a single directory
        ///
        /// This will replace all slashes in the key path with dashes in the
        /// downloaded file.
        #[clap(long)]
        flatten: bool,

        /// Output format: text|json|ndjson
        ///
        /// - `text` (default): one local file path per line on stdout, summary on stderr
        /// - `json`: single buffered `{ "downloads": [...], "summary": {...} }` object
        /// - `ndjson`: streams `{ "event": "downloaded", ... }` per file then a final
        ///   `{ "event": "summary", ... }` record (summary moves to stdout)
        #[clap(short, long, verbatim_doc_comment, default_value = "text")]
        output: OutputFormat,
    },

    /// Learn how to tune s3glob's parallelism for better performance
    ///
    /// You only need to read this doc if you feel like s3glob is running
    /// slower than you hope, or if you're getting a slowdown error.
    ///
    /// If you want to limit parallel API calls, you can use the
    /// --max-parallelism flag. s3glob also lowers its parallelism by
    /// itself when S3 throttles it, and retries the throttled requests.
    ///
    /// You probably want the maximum parallelism possible. Because of the
    /// APIs provided by AWS, s3glob can only meaningfully issue parallel
    /// requests for distinct prefixes. Prefixes come from two places:
    /// explicit glob components (`*`, `{a,b,c}`, `[abc]`) before a
    /// delimiter, and automatic expansion at `**`.
    ///
    /// At a `**` component s3glob runs a bounded breadth-first
    /// expansion: it walks one directory level at a time with `LIST`
    /// calls until it has enough sub-prefixes to scan in parallel.
    /// This typically helps for buckets with broad subtrees under
    /// `**`. If your bucket shape makes the expansion
    /// counter-productive (e.g. each level has only one sub-directory
    /// so the expansion just costs extra LISTs) pass
    /// `--no-recursive-auto-parallel` to skip the expansion and list
    /// the `**` parent directly.
    ///
    /// So if you have a keyspace (using {..-..} to represent a range) that
    /// looks like:
    ///
    ///    s3://bucket/{a-z}/{0-999}/OBJECT_ID.txt
    ///
    /// and you want to find all the text files where OBJECT_ID is 5, you have
    /// several options for patterns:
    ///
    ///    1: s3glob ls bucket/**/5.txt    -- relies on `**` auto-expansion
    ///    2: s3glob ls bucket/*/**/5.txt  -- parallelism >= 26
    ///    3: s3glob ls bucket/*/*/5.txt   -- parallelism 26,000
    ///
    /// Which one is best depends on exactly what you're searching for.
    ///
    /// If you have suggestions for improving s3glob's parallelism,
    /// please feel free to open an issue at https://github.com/quodlibetor/s3glob/issues
    #[clap(verbatim_doc_comment)]
    Parallelism {
        #[clap(short, hide = true)]
        region: bool,

        #[clap(short, hide = true)]
        delimiter: bool,

        #[clap(short, hide = true)]
        verbose: bool,

        #[clap(short, hide = true)]
        no_sign_requests: bool,
    },

    /// Serve glob queries over a Unix socket, from one shared cache
    ///
    /// For test harnesses: a client sends one JSON request per line
    /// (`query`, `cancel`, `stats`) and reads one JSON reply per line.
    /// Only the daemon's own user may connect. SIGINT or SIGTERM shuts it
    /// down. The protocol is described in ARCHITECTURE.md, § Daemon.
    #[cfg(unix)]
    Daemon {
        /// Path of the Unix socket to listen on
        #[clap(long)]
        socket: PathBuf,

        /// The bucket every query lists
        #[clap(long)]
        bucket: String,
    },

    /// Explore a bucket interactively: type a glob, see what matches
    Tui {
        /// Bucket, or bucket and glob, to start from
        ///
        /// Takes the forms `ls` and `dl` take. A glob is put in the
        /// pattern box and runs at once; a bare bucket opens with an
        /// empty box.
        ///
        /// Example:
        ///     s3://my-bucket/my_prefix/2024-12-*/
        ///     my-bucket/my_prefix/2024-12-*/
        ///     my-bucket
        #[clap(verbatim_doc_comment)]
        pattern: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[clap(rename_all = "lowercase")]
enum OutputFormat {
    Text,
    Json,
    Ndjson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathMode {
    Abs,
    Absolute,
    G,
    FromFirstGlob,
    S,
    Shortest,
}

impl ValueEnum for PathMode {
    fn value_variants<'a>() -> &'a [Self] {
        &[
            PathMode::Absolute,
            PathMode::Abs,
            PathMode::FromFirstGlob,
            PathMode::G,
            PathMode::S,
            PathMode::Shortest,
        ]
    }

    fn from_str(s: &str, _ignore_case: bool) -> Result<Self, String> {
        match s {
            "absolute" | "abs" => Ok(PathMode::Absolute),
            "from-first-glob" | "g" => Ok(PathMode::FromFirstGlob),
            "shortest" | "s" => Ok(PathMode::Shortest),
            _ => Err(format!("invalid path type: {}", s)),
        }
    }

    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        match self {
            PathMode::Abs => Some(clap::builder::PossibleValue::new("abs")),
            PathMode::Absolute => Some(clap::builder::PossibleValue::new("absolute")),
            PathMode::FromFirstGlob => Some(clap::builder::PossibleValue::new("from-first-glob")),
            PathMode::G => Some(clap::builder::PossibleValue::new("g")),
            PathMode::Shortest => Some(clap::builder::PossibleValue::new("shortest")),
            PathMode::S => Some(clap::builder::PossibleValue::new("s")),
        }
    }
}

#[derive(Debug, Parser)]
#[command(version, author, about, max_term_width = 80)]
/// A fast aws s3 ls and downloader that supports glob patterns
///
/// Object discovery is done based on a unixy glob pattern,
/// See the README for more details:
/// https://github.com/quodlibetor/s3glob/blob/main/README.md
///
/// TLS certificates are verified using your OS's trust settings. To use the AWS
/// SDK's built-in verifier instead, set the S3GLOB_PLATFORM_TLS env var
/// to `false`.
struct Opts {
    #[clap(subcommand)]
    command: Command,

    /// A region to begin bucket region auto-discovery in
    ///
    /// You should be able to ignore this option if you are using AWS S3.
    #[clap(short, long, default_value = "us-east-1", global = true)]
    region: String,

    /// S3 delimiter to use when listing objects
    ///
    /// This will be used to create a filtered list of prefixes at the first "directory"
    /// that includes a glob character.
    ///
    /// Example:
    ///     my_prefix/2024-12-*/something_else/*
    ///
    /// will first find all the prefixes that match this pattern, with no
    /// slashes between the dash and the slash:
    ///
    ///     my_prefix/2024-12-*/
    ///
    /// and then will list all the objects in these prefixes, filtering them
    /// with the remainder of the pattern.
    ///
    /// Any one character works. One that is glob syntax (`*`, `?`, `[` or `{`)
    /// keeps its glob meaning in the pattern; write it in brackets to mean the
    /// delimiter: with `--delimiter '*'`, `logs[*]a*` is what `logs/a*` is with
    /// the default.
    #[clap(short, long, default_value = "/", global = true)]
    delimiter: char,

    /// How verbose to be, specify multiple times to increase verbosity
    ///
    /// - `-v` will show debug logs from s3glob
    /// - `-vv` will show trace logs from s3glob
    /// - `-vvv` will show trace logs from s3glob and debug logs from all
    ///   dependencies
    ///
    /// If you want more control you can set the S3GLOB_LOG env var
    /// using rust-tracing's EnvFilter syntax.
    #[clap(short, long, global = true, action = ArgAction::Count, verbatim_doc_comment)]
    verbose: u8,

    /// Be more quiet, specify multiple times to increase quietness
    ///
    /// - `-q` will not show progress messages, only errors
    /// - `-qq` will not even show error messages
    ///
    /// This overrides the --verbose flag if both are set.
    #[clap(short, long, global = true, action = ArgAction::Count, verbatim_doc_comment)]
    quiet: u8,

    /// Do not provide your credentials when issuing requests
    ///
    /// This is useful for downloading objects from a bucket that is not
    /// associated with your AWS account, such as a public bucket.
    #[clap(long, global = true, alias = "no-sign-requests")]
    no_sign_request: bool,

    /// Maximum number of parallel requests to make
    ///
    /// When S3 throttles requests (a SlowDown error) s3glob halves its
    /// parallelism and then slowly raises it again, never above this
    /// value. Lower it if you want to start out gentler on a bucket that
    /// you know is busy.
    #[clap(short = 'M', long, global = true, default_value = "10000")]
    max_parallelism: usize,

    /// How many times to retry a failed S3 request before giving up
    ///
    /// Throttling (SlowDown) and transient errors (timeouts, 500s) are
    /// retried with exponential backoff. Other errors, like access denied,
    /// are not retried.
    #[clap(long, global = true, default_value = "10")]
    max_retries: u32,

    /// Longest time, in seconds, to back off between retries
    ///
    /// If S3 says how long to wait (the `x-amz-retry-after` header)
    /// s3glob waits exactly that long, even if it is longer than this.
    #[clap(long, global = true, default_value = "20", value_name = "SECONDS")]
    max_backoff: f64,

    /// Disable automatic parallelization of `**` (recursive) listings
    ///
    /// At a `**` glob component s3glob expands the frontier one
    /// directory level at a time to discover sub-prefixes it can list
    /// in parallel. This flag skips that expansion and lists the `**`
    /// parent serially.
    ///
    /// Use this if the expansion is firing too many `LIST` calls for
    /// your bucket's shape, or if you want predictable serial listing.
    #[clap(long, global = true, action = ArgAction::SetTrue)]
    no_recursive_auto_parallel: bool,

    /// Target prefix count for `**` BFS expansion (escape hatch)
    ///
    /// The expansion loop at `**` runs while the discovered prefix
    /// set is smaller than this. Lower to reduce expansion API
    /// calls, raise to fan out more aggressively, `0` to skip the
    /// loop entirely (`--no-recursive-auto-parallel` is the
    /// supported way to do that).
    #[clap(long, global = true, default_value = "25", hide = true)]
    min_prefixes: usize,

    /// Keys per listing page, 1 to 1000 (testing only)
    ///
    /// Sent as `max-keys` on every listing request that sets none.
    /// Unset, S3's default of 1000 applies. Lets a test make several
    /// pages from a few keys.
    #[clap(long, global = true, hide = true, value_parser = parse_page_size)]
    page_size: Option<NonZeroU16>,

    /// Most prefixes one step of pattern discovery may expand to
    ///
    /// A pattern like `*/x/*` makes s3glob list every prefix that `*`
    /// matches. If one step of the pattern expands to more than N
    /// prefixes, s3glob stops, prints the matches it has found, and exits
    /// non-zero because the listing may be incomplete. Raise this to let it
    /// go further, at the cost of one or more requests for each prefix it
    /// goes on to search.
    #[clap(
        long,
        global = true,
        value_name = "N",
        default_value = "100000",
        verbatim_doc_comment
    )]
    max_prefixes: NonZeroUsize,

    /// Use path-style S3 addressing
    ///
    /// By default s3glob uses the standard virtualhost-style addressing,
    /// where the bucket name is prepended to the endpoint hostname
    /// (e.g. http://bucket.host/key).
    ///
    /// Use this flag when connecting to S3-compatible servers accessed by
    /// hostname (e.g. MinIO at http://my.local.server:9000) that do not
    /// support virtualhost-style addressing.
    #[clap(long, global = true)]
    force_path_style: bool,

    /// Allow `?` and `[!...]` to match the delimiter (default: true)
    ///
    /// When true (the default), `?` matches any single character including
    /// the delimiter, and a negated character class like `[!abc]` matches
    /// any single character not in the set, including the delimiter. This
    /// preserves the historical behavior of s3glob.
    ///
    /// Pass `--no-cross-delim` to make these patterns single-segment:
    /// `?` becomes "any single non-delimiter character" and `[!abc]`
    /// becomes "any single character not in the set and not the
    /// delimiter". `*` is always single-segment regardless of this flag.
    ///
    /// A future major release will flip the default to `false`.
    #[clap(
        long,
        global = true,
        default_value_t = true,
        env = "S3GLOB_CROSS_DELIM",
        action = ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        overrides_with = "no_cross_delim",
        verbatim_doc_comment,
    )]
    cross_delim: bool,

    /// Negated form of `--cross-delim`; setting this is equivalent to
    /// `--cross-delim=false`. Hidden because `--cross-delim` already
    /// documents both directions.
    #[clap(
        long = "no-cross-delim",
        global = true,
        action = ArgAction::SetTrue,
        hide = true,
        overrides_with = "cross_delim",
    )]
    no_cross_delim: bool,

    /// Stop at the first S3 error instead of finishing the run
    ///
    /// By default when a request to S3 fails s3glob prints the error,
    /// keeps listing (or downloading) everything else, and exits non-zero
    /// at the end because the results are incomplete.
    ///
    /// With `--fail-fast` s3glob stops at the first error. Matches found
    /// before the error are still printed.
    ///
    /// `--no-fail-fast` restores the default.
    #[clap(
        long,
        global = true,
        action = ArgAction::SetTrue,
        overrides_with = "no_fail_fast",
        verbatim_doc_comment,
    )]
    fail_fast: bool,

    /// Negated form of `--fail-fast`. Hidden because `--fail-fast` already
    /// documents both directions.
    #[clap(
        long = "no-fail-fast",
        global = true,
        action = ArgAction::SetTrue,
        hide = true,
        overrides_with = "fail_fast",
    )]
    no_fail_fast: bool,
}

impl Opts {
    /// Resolve the effective `cross_delim` value.
    ///
    /// `--no-cross-delim` and `--cross-delim` use clap's `overrides_with`
    /// so the last one wins on the command line; this combiner produces
    /// the final boolean by treating `--no-cross-delim` as the canonical
    /// "off" signal.
    fn cross_delim(&self) -> bool {
        if self.no_cross_delim {
            false
        } else {
            self.cross_delim
        }
    }

    /// The matcher settings the flags give, for every glob this run
    /// parses: the one place flags become matcher settings.
    fn glob_options(&self) -> GlobOptions {
        GlobOptions {
            delimiter: self.delimiter,
            cross_delim: self.cross_delim(),
            max_prefixes: self.max_prefixes,
            // `--no-recursive-auto-parallel` is the supported way to skip
            // the `**` expansion loop.
            min_prefixes: if self.no_recursive_auto_parallel {
                0
            } else {
                self.min_prefixes
            },
            max_parallelism: self.max_parallelism,
        }
    }

    /// Resolve the effective error policy from `--fail-fast` and
    /// `--no-fail-fast`; see [`Self::cross_delim`].
    fn error_policy(&self) -> ErrorPolicy {
        if self.fail_fast && !self.no_fail_fast {
            ErrorPolicy::FailFast
        } else {
            ErrorPolicy::KeepGoing
        }
    }
}

/// Errors that made this run's results incomplete.
///
/// Each error is printed when it is recorded, so a long run shows problems
/// as they happen rather than only at exit.
///
/// Whether to stop is the run's `RunControl`'s decision, not this one's.
struct Failures {
    /// Failed requests, listing and download alike.
    count: usize,
    /// The discovery limit the run stopped at. Discovery stops at the
    /// first, so a run has at most one.
    limit: Option<PrefixLimit>,
}

impl Failures {
    fn new() -> Self {
        Self {
            count: 0,
            limit: None,
        }
    }

    /// Print and record a listing error.
    fn record(&mut self, err: &ListingError) {
        match err {
            ListingError::Request(err) => self.record_request(err),
            ListingError::PrefixLimit(limit) => {
                progress::get().error(format_args!(
                    "ERROR: {limit}. Raise --max-prefixes or narrow the pattern."
                ));
                self.limit = Some(limit.clone());
            }
        }
    }

    /// Print and count a failed request.
    fn record_request(&mut self, err: &anyhow::Error) {
        self.count += 1;
        progress::get().error(format_args!("ERROR: {err:#}"));
    }

    /// `Err` if anything failed, naming what (`subject`: "listing" or
    /// "download") is or may be incomplete, saying so when fail-fast is
    /// what stopped the run, and naming what each panicked task lost.
    ///
    /// `reader_gone` is true when stdout was closed early (e.g. `| head`):
    /// the reader chose to stop, so a missing tail of output is not an
    /// error. The errors themselves were already printed. A loss is named
    /// even then: a panic is a defect, not the reader's choice.
    ///
    /// The one wording map for an incomplete run: ARCHITECTURE.md
    /// § *Discovery limits* has its table.
    fn finish(self, end: RunEnd, subject: &str, reader_gone: bool) -> Result<()> {
        let (cause, lost) = end.into_parts();
        let fail_fast = match cause {
            StopCause::FailFast(FailureKind::Listing | FailureKind::Download) => true,
            StopCause::None | StopCause::Cancelled => false,
        };
        let requests =
            |n: usize| format!("{n} {} failed", if n == 1 { "request" } else { "requests" });
        let limit = |l: &PrefixLimit| {
            format!(
                "discovery stopped at the --max-prefixes limit ({})",
                l.limit()
            )
        };
        const FAIL_FAST: &str = ", stopped early because of --fail-fast";
        let failed = match (self.count, &self.limit, fail_fast) {
            (0, None, _) => None,
            (n, None, false) => Some(requests(n)),
            (n, None, true) => Some(format!("{}{FAIL_FAST}", requests(n))),
            (0, Some(l), _) => Some(limit(l)),
            (n, Some(l), false) => Some(format!("{} and {}", requests(n), limit(l))),
            // `dl` only: the limit stops the listing, the downloads go on,
            // and one of them failed. For `ls` a limit and a failed listing
            // request can't both arrive under fail-fast.
            (n, Some(l), true) => Some(format!("{} and {}{FAIL_FAST}", requests(n), limit(l))),
        };
        let (what, verb) = match (reader_gone, failed, panicked(&lost)) {
            // A loss always lost something.
            (_, None, Some(panicked)) => (panicked, "is"),
            (_, Some(failed), Some(panicked)) => (format!("{failed}; {panicked}"), "is"),
            // The reader chose to stop: a missing tail is not an error.
            (true, _, None) | (false, None, None) => return Ok(()),
            // A failed request lost what it was fetching; a stop at the
            // limit alone may have lost nothing, but can't vouch for
            // completeness.
            (false, Some(failed), None) => (failed, if self.count == 0 { "may be" } else { "is" }),
        };
        bail!("{what}: {subject} {verb} incomplete")
    }
}

/// `P panicked, losing L`: `P` is "a task" or "K tasks", and `L` names
/// each loss in the order recorded. `None` when nothing was lost.
fn panicked(lost: &[Lost]) -> Option<String> {
    let names: Vec<String> = lost.iter().map(Lost::to_string).collect();
    let (last, rest) = names.split_last()?;
    let tasks = match rest.len() {
        0 => "a task".to_owned(),
        n => format!("{} tasks", n + 1),
    };
    let listed = if rest.is_empty() {
        last.clone()
    } else {
        format!("{} and {last}", rest.join(", "))
    };
    Some(format!("{tasks} panicked, losing {listed}"))
}

/// Read `stream` to its end, wait until no task of `run` is left, and
/// then read how it ended. A panicked task's sender closes its stream
/// before the task records its loss (the unwind drops it first), so the
/// stream's end alone does not mean every loss is recorded; the run's
/// drain does. `run` must be sealed, or this never returns.
async fn run_end_after(stream: impl std::future::Future<Output = ()>, run: &RunControl) -> RunEnd {
    stream.await;
    run.drained().await;
    run.end()
}

/// Set when any thread panics. A panicked listing or download task takes
/// its results with it, so the run must not report success.
static PANICKED: AtomicBool = AtomicBool::new(false);

fn main() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICKED.store(true, Ordering::Relaxed);
        // Formatted before the capture's lock is taken, so a panic in a
        // `Display` can't happen while it is held.
        let thread = std::thread::current();
        let message = format!("thread '{}' {info}", thread.name().unwrap_or("<unnamed>"));
        if !stderr_capture::hold_panic(&message) {
            default_hook(info);
        }
    }));
    let opts = Opts::parse();
    setup_logging(log_directive(opts.verbose, opts.quiet));
    let level = if opts.quiet >= 2 {
        MessageLevel::VeryQuiet
    } else if opts.quiet == 1 {
        MessageLevel::Quiet
    } else {
        MessageLevel::Normal
    };
    let _ = MESSAGE_LEVEL.set(level);
    if matches!(opts.command, Command::Tui { .. }) {
        // The TUI owns the terminal: no bar may draw on stderr.
        progress::init_hidden();
    } else {
        progress::init(level);
    }
    debug!(?opts, "parsed options");

    let rt = Runtime::new().expect("tokio runtime should create successfully");
    rt.block_on(async {
        let mut retrier = None;
        let result = run(opts, &mut retrier).await;
        // Shown even with -q: throttling explains a slow or failed run.
        if let Some(summary) = retrier.as_ref().and_then(retry::Retrier::summary) {
            progress::get().error(summary);
        }
        if let Err(err) = result {
            // TODO: Separate user error from internal error?
            message_err!("Error: {}", err);
            let mut err = err.source();
            let mut count = 0;
            let mut prev_msg = String::new();
            while let Some(e) = err {
                if e.to_string() != prev_msg {
                    message_err!("  : {}", e);
                    prev_msg = e.to_string();
                }
                err = e.source();
                count += 1;
                if count > 10 {
                    break;
                }
            }
            std::process::exit(1);
        }
        if PANICKED.load(Ordering::Relaxed) {
            message_err!("Error: an internal task panicked, results are incomplete");
            std::process::exit(1);
        }
    });
    // without this, tokio takes a long time to exit
    rt.shutdown_timeout(Duration::from_millis(1));
}

/// `--page-size`: 1 to [`bucket::S3_MAX_KEYS`].
fn parse_page_size(arg: &str) -> Result<NonZeroU16, String> {
    let n: NonZeroU16 = arg
        .parse()
        .map_err(|e| format!("{arg:?} is not a page size: {e}"))?;
    if i32::from(n.get()) > bucket::S3_MAX_KEYS {
        return Err(format!(
            "{n} is more than S3's maximum of {}",
            bucket::S3_MAX_KEYS
        ));
    }
    Ok(n)
}

fn new_retrier(opts: &Opts) -> Result<retry::Retrier> {
    let max_backoff = Duration::try_from_secs_f64(opts.max_backoff)
        .map_err(|e| anyhow!("invalid --max-backoff {}: {e}", opts.max_backoff))?;
    Ok(retry::Retrier::new(
        opts.max_parallelism,
        opts.max_retries,
        max_backoff,
    ))
}

/// The bucket every request goes through, after checking it exists.
async fn connect_bucket(
    opts: &Opts,
    bucket: &String,
    retrier: &retry::Retrier,
) -> Result<bucket::Bucket> {
    let (client, endpoint) = create_s3_client(opts, bucket, retrier).await?;
    Ok(
        bucket::Bucket::new(client, retrier.clone(), bucket.clone(), endpoint)
            .with_page_size(opts.page_size),
    )
}

/// `s3glob daemon`.
#[cfg(unix)]
async fn run_daemon(
    opts: &Opts,
    socket: &std::path::Path,
    bucket: &String,
    retrier: &mut Option<retry::Retrier>,
) -> Result<()> {
    let retrier = retrier.insert(new_retrier(opts)?);
    let s3_bucket = connect_bucket(opts, bucket, retrier).await?;
    let clock: std::sync::Arc<dyn session::Clock> = std::sync::Arc::new(session::WallClock);
    let cache = std::sync::Arc::new(cache::Cache::new(s3_bucket, clock));
    daemon::run(
        socket,
        cache,
        daemon::ConnectionConfig {
            glob_options: opts.glob_options(),
            error_policy: opts.error_policy(),
        },
    )
    .await
}

const BAD_PATTERN: &str =
    "pattern must have a <bucket>/<pattern> format, with an optional s3:// prefix";

/// A bucket and glob argument, as `ls`, `dl` and `tui` take it.
#[derive(Debug, PartialEq, Eq)]
struct PatternArg {
    bucket: String,
    /// `None` when the argument named only the bucket, with no `/` after
    /// it; `bucket/` has the empty glob. `ls` and `dl` need a glob, and
    /// `tui` opens with an empty pattern box.
    glob: Option<String>,
}

/// Split `[s3://]<bucket>[/<glob>]`; the one place that does, so the three
/// commands agree on every form. An empty bucket is an error.
fn split_pattern(arg: &str) -> Result<PatternArg> {
    let rest = arg.strip_prefix("s3://").unwrap_or(arg);
    let (bucket, glob) = match rest.split_once('/') {
        Some((bucket, glob)) => (bucket, Some(glob)),
        None => (rest, None),
    };
    if bucket.is_empty() {
        bail!(BAD_PATTERN);
    }
    Ok(PatternArg {
        bucket: bucket.to_owned(),
        glob: glob.map(str::to_owned),
    })
}

/// The bucket and glob `ls` and `dl` list, which refuse a bare bucket.
fn split_for_listing(arg: &str) -> Result<(String, String)> {
    let PatternArg { bucket, glob } = split_pattern(arg)?;
    match glob {
        Some(glob) => Ok((bucket, glob)),
        None => bail!(BAD_PATTERN),
    }
}

/// `s3glob tui`. The bucket is connected before the TUI opens, so a missing
/// bucket or bad credentials are reported on the normal screen.
async fn run_tui(opts: &Opts, pattern: &str, retrier: &mut Option<retry::Retrier>) -> Result<()> {
    let PatternArg { bucket, glob } = split_pattern(pattern)?;
    let glob = glob.unwrap_or_default();
    let retrier = retrier.insert(new_retrier(opts)?);
    let s3_bucket = connect_bucket(opts, &bucket, retrier).await?;
    let clock: std::sync::Arc<dyn session::Clock> = std::sync::Arc::new(session::WallClock);
    let cache = std::sync::Arc::new(cache::Cache::new(
        s3_bucket.clone(),
        std::sync::Arc::clone(&clock),
    ));
    tui::run(
        cache,
        tui::Config {
            bucket,
            objects: s3_bucket,
            max_parallelism: opts.max_parallelism,
            glob,
            glob_options: opts.glob_options(),
            error_policy: opts.error_policy(),
            clipboard: tui::ClipboardEnv::read(),
        },
        clock,
    )
    .await
}

/// `retrier` is filled in once options are validated, so `main` can report
/// throttling even when the run fails.
async fn run(opts: Opts, retrier: &mut Option<retry::Retrier>) -> Result<()> {
    let start = Instant::now();
    if let Command::List {
        format: Some(_),
        output,
        ..
    } = &opts.command
        && !matches!(output, OutputFormat::Text)
    {
        bail!("--format cannot be combined with --output json or --output ndjson");
    }
    let pat = match &opts.command {
        Command::List { pattern, .. } | Command::Download { pattern, .. } => pattern,
        Command::Parallelism { .. } => {
            progressln!("This is just for documentation, run instead: s3glob help parallelism");
            return Ok(());
        }
        #[cfg(unix)]
        Command::Daemon { socket, bucket } => {
            return run_daemon(&opts, socket, bucket, retrier).await;
        }
        Command::Tui { pattern } => return run_tui(&opts, pattern, retrier).await,
    };
    let (bucket, raw_pattern) = split_for_listing(pat)?;

    let retrier = retrier.insert(new_retrier(&opts)?);
    let s3_bucket = connect_bucket(&opts, &bucket, retrier).await?;
    let engine = S3Engine::new(listing::Direct::new(s3_bucket.clone()));
    let matcher = opts.glob_options().matcher(&raw_pattern)?;
    let run = RunControl::new(opts.error_policy());
    let (sender, mut rx) = MatchSender::channel(&run);
    let ListResult { status, totals } = matcher.get_objects(engine, sender).await?;
    let mut failures = Failures::new();

    match opts.command {
        Command::List {
            format,
            stream,
            output,
            ..
        } => {
            // `get_objects` was `main`'s last spawn outside a task.
            run.seal();
            let user_format = if let Some(user_fmt) = format {
                Some(compile_format(&user_fmt)?)
            } else {
                None
            };
            let stream_mode = match output {
                OutputFormat::Text => stream,
                OutputFormat::Ndjson => true,
                OutputFormat::Json => {
                    if stream {
                        progressln!(
                            "note: --stream ignored with --output json (records are buffered)"
                        );
                    }
                    false
                }
            };
            let mut matching_objects: Vec<PrefixResult> = Vec::new();
            // The matcher surfaces both real objects and logical prefixes
            // (directories) as matches; count them separately so the
            // summary doesn't report directories as "objects".
            let mut object_count = 0;
            let mut prefix_count = 0;
            let decimal = decimal_format();
            let matches_progress = if !matcher.is_complete() {
                Some(progress::get().spinner(progress::matches_spinner_style()))
            } else {
                None
            };
            let mut stdout = io::stdout().lock();
            let mut reader_gone = false;
            'recv: while let Some(results) = rx.recv().await {
                let results = match results {
                    Ok(results) => results,
                    Err(err) => {
                        failures.record(&err);
                        continue;
                    }
                };
                for result in &results {
                    match result {
                        PrefixResult::Object(_) => object_count += 1,
                        PrefixResult::Prefix(_) => prefix_count += 1,
                    }
                }
                if stream_mode {
                    for result in &results {
                        let written = match output {
                            OutputFormat::Text => write_prefix_result(
                                &mut stdout,
                                &bucket,
                                &user_format,
                                decimal,
                                result,
                            ),
                            OutputFormat::Ndjson => write_json_line(
                                &mut stdout,
                                &JsonLsRecord::from_result(&bucket, result),
                            ),
                            OutputFormat::Json => unreachable!(),
                        };
                        if !keep_writing(written)? {
                            // Nobody reads the rest: stop listing it.
                            run.cancel();
                            reader_gone = true;
                            break 'recv;
                        }
                    }
                } else {
                    matching_objects.extend(results);
                }
                if let Some(matches_progress) = &matches_progress {
                    let total_objects = status.total_objects.load(Ordering::Relaxed);
                    matches_progress.set_message(format!(
                        "{:>4}/{:<10}",
                        (object_count + prefix_count).to_formatted_string(&Locale::en),
                        total_objects.to_formatted_string(&Locale::en),
                    ));
                    matches_progress.set_prefix(format!(
                        "{:>4}/{:<4}",
                        status.seen_prefixes.load(Ordering::Relaxed),
                        totals.total_prefixes,
                    ));
                }
            }
            // Done receiving. If we broke out early on a closed pipe, the
            // run is already cancelled: read on to the stream's end, then
            // wait for the run's tasks, so every loss is recorded.
            let run_end = run_end_after(async { while rx.recv().await.is_some() {} }, &run).await;
            drop(rx);
            if let Some(matches_progress) = &matches_progress {
                matches_progress.finish_and_clear();
            }
            if !stream_mode {
                let mut objects = matching_objects;
                objects.sort_by_key(|r| r.key().to_owned());
                match output {
                    OutputFormat::Text => {
                        for obj in &objects {
                            if !keep_writing(write_prefix_result(
                                &mut stdout,
                                &bucket,
                                &user_format,
                                decimal,
                                obj,
                            ))? {
                                reader_gone = true;
                                break;
                            }
                        }
                    }
                    OutputFormat::Json => {
                        let records: Vec<JsonLsRecord> = objects
                            .iter()
                            .map(|r| JsonLsRecord::from_result(&bucket, r))
                            .collect();
                        reader_gone = !keep_writing(write_json_line(&mut stdout, &records))?;
                    }
                    OutputFormat::Ndjson => unreachable!(),
                }
            }
            let elapsed = Duration::from_millis(start.elapsed().as_millis() as u64);
            let matched = object_count + prefix_count;
            let candidates = totals
                .max_candidate_prefixes
                .max(status.total_objects.load(Ordering::Relaxed))
                .max(matched);
            if candidates > matched {
                progressln!(
                    "Matched {} objects and {} prefixes out of {} candidates in {:?}",
                    object_count,
                    prefix_count,
                    candidates,
                    elapsed,
                );
            } else {
                progressln!(
                    "Matched {} objects and {} prefixes in {:?}",
                    object_count,
                    prefix_count,
                    elapsed,
                );
            }
            failures.finish(run_end, "listing", reader_gone)?;
        }
        Command::Download {
            dest,
            path_mode,
            flatten,
            output,
            ..
        } => {
            let mut total_matches = 0;
            let shortest = matches!(path_mode, PathMode::Shortest | PathMode::S);
            let mut common = download::CommonDir::default();
            let base = PathBuf::from(dest);
            let begin = |strip| {
                let settings = download::Settings {
                    strip,
                    flatten,
                    base: base.clone(),
                    max_parallelism: opts.max_parallelism,
                };
                download::begin(s3_bucket.clone(), &run, settings)
            };
            // Downloads start while the listing runs, except under
            // `shortest`: what it strips is known only once every key is.
            let started = (!shortest).then(|| {
                begin(download::prefix_to_strip(
                    matcher.literal_lead(),
                    path_mode,
                    &common,
                ))
            });
            let matches_progress = if !matcher.is_complete() {
                Some(progress::get().spinner(progress::matches_spinner_style()))
            } else {
                None
            };
            let mut objects_to_download = Vec::new();
            while let Some(result) = rx.recv().await {
                let result = match result {
                    Ok(result) => result,
                    Err(err) => {
                        // A listing stop ends this stream; what was
                        // already found is still downloaded.
                        failures.record(&err);
                        continue;
                    }
                };
                total_matches += result
                    .iter()
                    .filter(|r| matches!(r, PrefixResult::Object(_)))
                    .count();
                for obj in result {
                    match obj {
                        PrefixResult::Object(obj) => match &started {
                            None => {
                                common.add(&obj.key);
                                objects_to_download.push(obj);
                            }
                            Some((queue, _)) => match queue.push(obj) {
                                download::Queued::Yes => {}
                                // Reached when a dispatcher panicked and
                                // dropped its receiver (its loss is
                                // recorded); dl's root fires only from
                                // the notification loop, after queuing.
                                download::Queued::RunStopped => break,
                            },
                        },
                        PrefixResult::Prefix(prefix) => {
                            debug!("Skipping prefix: {}", prefix);
                        }
                    }
                }
                if let Some(matches_progress) = &matches_progress {
                    let total_objects = status.total_objects.load(Ordering::Relaxed);
                    matches_progress.set_message(format!(
                        "{:>4}/{:<10}",
                        total_matches.to_formatted_string(&Locale::en),
                        total_objects.to_formatted_string(&Locale::en),
                    ));
                    matches_progress.set_prefix(format!(
                        "{:>4}/{:<4}",
                        status.seen_prefixes.load(Ordering::Relaxed),
                        totals.total_prefixes,
                    ));
                }
            }
            drop(rx);
            if let Some(matches_progress) = matches_progress {
                matches_progress.finish_and_clear();
            }
            let (queue, mut downloads) = match started {
                Some(started) => started,
                None => {
                    let strip =
                        download::prefix_to_strip(matcher.literal_lead(), path_mode, &common);
                    progressln!("Stripping longest common prefix from keys: {}", strip);
                    begin(strip)
                }
            };
            for obj in objects_to_download {
                match queue.push(obj) {
                    download::Queued::Yes => {}
                    download::Queued::RunStopped => break,
                }
            }
            // Tells the downloads that no more objects are coming.
            drop(queue);
            let start_time = Instant::now();
            let mut tally = download::Tally::default();
            let mut speed = 0.0;
            let mut records: Vec<DownloadedRecord> = Vec::with_capacity(total_matches);
            let downloads_progress = progress::get().spinner(progress::downloads_count_style());
            downloads_progress.set_length(total_matches as u64);
            let bytes_progress = progress::get().bar(progress::downloads_bytes_style());
            let mut ndjson_stdout =
                matches!(output, OutputFormat::Ndjson).then(|| io::stdout().lock());
            let mut reader_gone = false;
            while let Some(n) = downloads.recv().await {
                // A stop fires the root, dropping the downloads still in
                // flight; what finished is reported below.
                let outcome = tally.record(&n, &run);
                match n {
                    download::Notification::ObjectDownloaded { object, local_path } => {
                        downloads_progress.set_position(tally.files as u64);
                        let record = DownloadedRecord { object, local_path };
                        if let Some(out) = &mut ndjson_stdout {
                            let event = JsonDlEvent::Downloaded {
                                record: JsonDlObject::new(&bucket, &record),
                            };
                            if !keep_writing(write_json_line(out, &event))? {
                                // Deliberately no `run.cancel()`: dl's output
                                // is the downloaded files, so a closed stdout
                                // stops the printing, not the downloads.
                                ndjson_stdout = None;
                                reader_gone = true;
                            }
                        }
                        records.push(record);
                    }
                    download::Notification::BytesDownloaded(_) => {
                        bytes_progress.set_position(tally.received as u64);
                    }
                    download::Notification::Failed(err) => failures.record_request(&err),
                }
                match outcome {
                    ReportOutcome::Continue => {}
                    ReportOutcome::Stopped | ReportOutcome::AlreadyStopped => break,
                }
                let elapsed = start_time.elapsed().as_secs_f64();
                speed = tally.received as f64 / elapsed;
            }
            // After a download stop, read on to the end, then wait for the
            // run's tasks, so every loss is recorded.
            let run_end =
                run_end_after(async { while downloads.recv().await.is_some() {} }, &run).await;
            downloads_progress.finish_and_clear();
            bytes_progress.finish_and_clear();
            if records.is_empty() {
                failures.finish(run_end, "download", reader_gone)?;
                bail!("No objects found matching the pattern.");
            }
            let dl_ms = start_time.elapsed().as_millis() as u64;
            let summary = JsonDlSummary {
                bytes: tally.received,
                discovery_ms: start_time.duration_since(start).as_millis() as u64,
                download_ms: dl_ms,
                bytes_per_sec: speed.round() as u64,
            };
            match output {
                OutputFormat::Text => {
                    let mut files: Vec<String> = records
                        .iter()
                        .map(|r| r.local_path.display().to_string())
                        .collect();
                    files.sort_unstable();
                    let mut stdout = io::stdout().lock();
                    for path in &files {
                        if !keep_writing(writeln!(stdout, "{}", path))? {
                            reader_gone = true;
                            break;
                        }
                    }
                    progressln!(
                        "discovered {} objects in {:?} | downloaded {} in {:?} ({}/s)",
                        tally.files,
                        Duration::from_millis(summary.discovery_ms),
                        SizeFormatter::new(tally.received as u64, decimal_format()),
                        Duration::from_millis(dl_ms),
                        SizeFormatter::new(speed.round() as u64, decimal_format()),
                    );
                }
                OutputFormat::Ndjson => {
                    if let Some(mut out) = ndjson_stdout {
                        let event = JsonDlEvent::Summary { record: &summary };
                        reader_gone = !keep_writing(write_json_line(&mut out, &event))?;
                    }
                }
                OutputFormat::Json => {
                    records.sort_by(|a, b| a.object.key.cmp(&b.object.key));
                    let downloads: Vec<JsonDlObject<'_>> = records
                        .iter()
                        .map(|r| JsonDlObject::new(&bucket, r))
                        .collect();
                    let wrapper = JsonDlWrapper {
                        downloads,
                        summary: &summary,
                    };
                    let mut stdout = io::stdout().lock();
                    reader_gone = !keep_writing(write_json_line(&mut stdout, &wrapper))?;
                }
            }
            failures.finish(run_end, "download", reader_gone)?;
        }
        Command::Parallelism { .. } => {
            progressln!("This is just for documentation, run instead: s3glob help parallelism");
        }
        #[cfg(unix)]
        Command::Daemon { .. } => {
            // `run` returned from its first match: a daemon lists no pattern.
        }
        Command::Tui { .. } => {
            // `run` returned from its first match: the TUI takes no pattern.
        }
    }

    Ok(())
}

fn write_prefix_result(
    stdout: &mut io::StdoutLock<'_>,
    bucket: &str,
    user_format: &Option<Vec<FormatToken>>,
    decimal: FormatSizeOptions,
    result: &PrefixResult,
) -> io::Result<()> {
    if let Some(user_fmt) = user_format {
        writeln!(stdout, "{}", format_user(bucket, result, user_fmt))
    } else {
        match match_columns(result, decimal) {
            MatchColumns {
                date: Some(date),
                size,
                key,
            } => writeln!(stdout, "{date:>10}   {size:>7}   {key}"),
            MatchColumns {
                date: None,
                size,
                key,
            } => writeln!(stdout, "{size}     {key}"),
        }
    }
}

/// How a match is shown as text: its date, size and key. A common prefix
/// has no date, and `PRE` for its size. `ls`'s text output and the TUI's
/// results both read their columns here.
pub(crate) struct MatchColumns<'a> {
    pub date: Option<String>,
    pub size: String,
    pub key: &'a str,
}

pub(crate) fn match_columns(result: &PrefixResult, sizes: FormatSizeOptions) -> MatchColumns<'_> {
    match result {
        PrefixResult::Object(obj) => object_columns(obj, sizes),
        PrefixResult::Prefix(prefix) => MatchColumns {
            date: None,
            size: "PRE".to_owned(),
            key: prefix,
        },
    }
}

/// [`match_columns`] of an object.
pub(crate) fn object_columns(object: &S3Object, sizes: FormatSizeOptions) -> MatchColumns<'_> {
    MatchColumns {
        date: Some(object.last_modified.to_string()),
        size: SizeFormatter::new(object.size as u64, sizes).to_string(),
        key: &object.key,
    }
}

fn s3_uri(bucket: &str, key: &str) -> String {
    format!("s3://{bucket}/{key}")
}

fn fmt_rfc3339(d: &DateTime) -> String {
    d.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)
        .unwrap_or_default()
}

fn write_json_line<W: io::Write, T: Serialize>(w: &mut W, value: &T) -> io::Result<()> {
    serde_json::to_writer(&mut *w, value).map_err(io::Error::other)?;
    w.write_all(b"\n")
}

/// Per-object fields shared by ls and dl JSON outputs.
#[derive(Serialize)]
struct ObjectMetadata<'a> {
    key: &'a str,
    uri: String,
    size: i64,
    last_modified: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage_class: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checksum_algorithms: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    restore_status: Option<&'a RestoreStatus>,
}

impl<'a> ObjectMetadata<'a> {
    fn new(bucket: &str, obj: &'a S3Object) -> Self {
        Self {
            key: &obj.key,
            uri: s3_uri(bucket, &obj.key),
            size: obj.size,
            last_modified: fmt_rfc3339(&obj.last_modified),
            etag: obj.etag.as_deref(),
            storage_class: obj.storage_class.as_deref(),
            checksum_algorithms: obj.checksum_algorithms.as_deref(),
            restore_status: obj.restore_status.as_ref(),
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum JsonLsRecord<'a> {
    Object {
        bucket: &'a str,
        #[serde(flatten)]
        meta: ObjectMetadata<'a>,
    },
    Prefix {
        bucket: &'a str,
        key: &'a str,
        uri: String,
    },
}

impl<'a> JsonLsRecord<'a> {
    fn from_result(bucket: &'a str, result: &'a PrefixResult) -> Self {
        match result {
            PrefixResult::Object(obj) => JsonLsRecord::Object {
                bucket,
                meta: ObjectMetadata::new(bucket, obj),
            },
            PrefixResult::Prefix(prefix) => JsonLsRecord::Prefix {
                bucket,
                key: prefix,
                uri: s3_uri(bucket, prefix),
            },
        }
    }
}

#[derive(Debug)]
struct DownloadedRecord {
    object: S3Object,
    local_path: PathBuf,
}

#[derive(Serialize)]
struct JsonDlObject<'a> {
    bucket: &'a str,
    #[serde(flatten)]
    meta: ObjectMetadata<'a>,
    local_path: String,
}

impl<'a> JsonDlObject<'a> {
    fn new(bucket: &'a str, rec: &'a DownloadedRecord) -> Self {
        Self {
            bucket,
            meta: ObjectMetadata::new(bucket, &rec.object),
            local_path: rec.local_path.display().to_string(),
        }
    }
}

#[derive(Serialize)]
struct JsonDlSummary {
    bytes: usize,
    discovery_ms: u64,
    download_ms: u64,
    bytes_per_sec: u64,
}

#[derive(Serialize)]
struct JsonDlWrapper<'a> {
    downloads: Vec<JsonDlObject<'a>>,
    summary: &'a JsonDlSummary,
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "lowercase")]
enum JsonDlEvent<'a> {
    Downloaded {
        #[serde(flatten)]
        record: JsonDlObject<'a>,
    },
    Summary {
        #[serde(flatten)]
        record: &'a JsonDlSummary,
    },
}

/// Classify the result of a write to stdout.
///
/// Returns `Ok(true)` to keep writing, `Ok(false)` when the reader has gone
/// away, and `Err` for an unknown write error.
fn keep_writing(result: io::Result<()>) -> Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[derive(Debug, Clone, PartialEq)]
struct S3Object {
    key: String,
    size: i64,
    last_modified: DateTime,
    etag: Option<String>,
    storage_class: Option<String>,
    checksum_algorithms: Option<Vec<String>>,
    restore_status: Option<RestoreStatus>,
}

impl S3Object {
    /// The bytes of the strings this object owns on the heap.
    fn heap_bytes(&self) -> usize {
        let Self {
            key,
            size: _,
            last_modified: _,
            etag,
            storage_class,
            checksum_algorithms,
            restore_status,
        } = self;
        let restore = restore_status.as_ref().map_or(0, |status| {
            let RestoreStatus {
                in_progress: _,
                expiry,
            } = status;
            std::mem::size_of::<RestoreStatus>() + expiry.as_ref().map_or(0, String::len)
        });
        key.len()
            + etag.as_ref().map_or(0, String::len)
            + storage_class.as_ref().map_or(0, String::len)
            + checksum_algorithms
                .as_ref()
                .map_or(0, |algos| algos.iter().map(String::len).sum())
            + restore
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
struct RestoreStatus {
    in_progress: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    expiry: Option<String>,
}

/// Whether to verify TLS with the OS verifier instead of the AWS SDK's
/// default webpki client. On unless `S3GLOB_PLATFORM_TLS` is set to
/// `0`, `false`, `no` or `off`.
fn platform_tls_enabled() -> bool {
    !std::env::var("S3GLOB_PLATFORM_TLS").is_ok_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        )
    })
}

/// Create a new S3 client with region auto-detection
///
/// Also returns the bucket identity's endpoint label (see
/// [`s3_endpoint_url`]).
async fn create_s3_client(
    opts: &Opts,
    bucket: &String,
    retrier: &retry::Retrier,
) -> Result<(Client, Option<String>)> {
    let region = RegionProviderChain::first_try(Region::new(opts.region.clone()));
    let mut config = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if opts.no_sign_request {
        config = config.no_credentials();
    }
    if platform_tls_enabled() {
        config = config.http_client(platform_tls::build());
    }
    let config = config.load().await;
    let (client, endpoint) = build_s3_client(&config, opts.force_path_style);

    let res = retrier
        .send(|| client.head_bucket().bucket(bucket).send())
        .await;

    let bucket_region = match res {
        Ok(_) => return Ok((client, endpoint)),
        Err(err) => err
            .sdk_error()
            .raw_response()
            .and_then(|res| res.headers().get("x-amz-bucket-region"))
            .map(str::to_owned)
            .ok_or_else(|| anyhow!(err).context("failed to extract bucket region"))?,
    };

    let region = Region::new(bucket_region);

    let mut config = aws_config::defaults(BehaviorVersion::latest()).region(region);
    if opts.no_sign_request {
        config = config.no_credentials();
    }
    if platform_tls_enabled() {
        config = config.http_client(platform_tls::build());
    }
    let config = config.load().await;
    Ok(build_s3_client(&config, opts.force_path_style))
}

/// The client, and the bucket identity's endpoint label.
fn build_s3_client(
    config: &aws_config::SdkConfig,
    force_path_style: bool,
) -> (Client, Option<String>) {
    let endpoint = s3_endpoint_url(config);
    let client = Client::from_conf(
        aws_sdk_s3::config::Builder::from(config)
            .force_path_style(force_path_style)
            // Every call retries through `retry::Retrier`, which also adapts
            // parallelism to throttling; SDK retries would hide throttling
            // from it.
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build(),
    );
    (client, endpoint)
}

/// A best-effort label for the endpoint the S3 client uses, for the
/// bucket's identity; `None` means AWS's own.
///
/// The client resolves its endpoint itself; this repeats the precedence the
/// SDK's S3 config builder applies to `config` when this was written (an
/// endpoint set in code, then the S3-specific setting, `AWS_ENDPOINT_URL_S3`
/// or the profile's `s3` section, then the general `AWS_ENDPOINT_URL` /
/// `endpoint_url`). If the SDK grows another source, the label can differ
/// from what the client uses.
fn s3_endpoint_url(config: &aws_config::SdkConfig) -> Option<String> {
    let general = config.endpoint_url().map(str::to_owned);
    if config.get_origin("endpoint_url").is_client_config() {
        return general;
    }
    #[expect(
        clippy::expect_used,
        reason = "the builder fails only on a missing field, and every field is set here"
    )]
    let key = aws_types::service_config::ServiceConfigKey::builder()
        .service_id("S3")
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .expect("every field of the key is set above");
    config
        .service_config()
        .and_then(|conf| conf.load_config(key))
        .or(general)
}

/// The size format of `ls`'s text output and the TUI's results.
pub(crate) fn decimal_format() -> FormatSizeOptions {
    FormatSizeOptions::from(DECIMAL)
        .decimal_places(1)
        .space_after_value(false)
}

#[derive(Debug)]
enum FormatToken {
    Literal(String),
    Variable(fn(&str, &PrefixResult) -> String),
}

fn compile_format(format: &str) -> Result<Vec<FormatToken>> {
    let mut char_iter = format.chars();
    let mut tokens = Vec::new();
    let mut current_literal = String::new();
    while let Some(char) = char_iter.next() {
        if char == '{' {
            if !current_literal.is_empty() {
                tokens.push(FormatToken::Literal(current_literal.clone()));
                current_literal.clear();
            }
            let mut var = String::new();
            for c in char_iter.by_ref() {
                if c == '}' {
                    break;
                }
                var.push(c);
            }
            match var.as_str() {
                "kind" => tokens.push(FormatToken::Variable(|_, obj| obj.kind())),
                "bucket" => tokens.push(FormatToken::Variable(|bucket, _| bucket.to_owned())),
                "key" => tokens.push(FormatToken::Variable(|_, obj| obj.key())),
                "uri" => tokens.push(FormatToken::Variable(|bucket, obj| {
                    format!("s3://{}/{}", bucket, obj.key())
                })),
                "size_bytes" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj.size.to_string(),
                    PrefixResult::Prefix(_) => "-1".to_owned(),
                })),
                "size_human" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => {
                        SizeFormatter::new(obj.size as u64, decimal_format()).to_string()
                    }
                    PrefixResult::Prefix(_) => "-1".to_owned(),
                })),
                "last_modified" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj.last_modified.to_string(),
                    PrefixResult::Prefix(_) => "-1".to_owned(),
                })),
                "etag" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj.etag.clone().unwrap_or_default(),
                    PrefixResult::Prefix(_) => String::new(),
                })),
                "storage_class" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj.storage_class.clone().unwrap_or_default(),
                    PrefixResult::Prefix(_) => String::new(),
                })),
                "restore_in_progress" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => match &obj.restore_status {
                        Some(rs) => rs.in_progress.to_string(),
                        None => String::new(),
                    },
                    PrefixResult::Prefix(_) => String::new(),
                })),
                "restore_expiry" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj
                        .restore_status
                        .as_ref()
                        .and_then(|rs| rs.expiry.clone())
                        .unwrap_or_default(),
                    PrefixResult::Prefix(_) => String::new(),
                })),
                "checksums" => tokens.push(FormatToken::Variable(|_, obj| match obj {
                    PrefixResult::Object(obj) => obj
                        .checksum_algorithms
                        .as_ref()
                        .map(|v| v.join(","))
                        .unwrap_or_default(),
                    PrefixResult::Prefix(_) => String::new(),
                })),
                _ => {
                    return Err(anyhow::anyhow!(
                        "unknown variable (see --help for options): {}",
                        var
                    ));
                }
            }
        } else {
            current_literal.push(char);
        }
    }
    if !current_literal.is_empty() {
        tokens.push(FormatToken::Literal(current_literal.clone()));
    }
    Ok(tokens)
}

fn format_user(bucket: &str, obj: &PrefixResult, tokens: &[FormatToken]) -> String {
    let mut result = String::new();
    for token in tokens {
        match token {
            FormatToken::Literal(lit) => result.push_str(lit),
            FormatToken::Variable(var) => result.push_str(&var(bucket, obj)),
        }
    }
    result
}

fn add_atomic(atomic: &AtomicUsize, value: usize) -> usize {
    atomic.fetch_add(value, Ordering::Relaxed);
    atomic.load(Ordering::Relaxed)
}

fn log_directive(loglevel: u8, quiet: u8) -> Option<&'static str> {
    if quiet >= 2 {
        return Some("s3glob=error");
    }
    match loglevel {
        0 => None,
        1 => Some("s3glob=debug"),
        2 => Some("s3glob=trace"),
        _ => Some("trace"),
    }
}

pub(crate) fn setup_logging(directive: Option<&str>) {
    let mut env_filter = tracing_subscriber::EnvFilter::new("s3glob=warn");
    let env_var = std::env::var("S3GLOB_LOG")
        .or_else(|_| std::env::var("RUST_LOG"))
        .ok();
    if let Some(directive) = directive.or(env_var.as_deref()) {
        for d in directive.split(',') {
            match d.parse() {
                Ok(d) => env_filter = env_filter.add_directive(d),
                Err(e) => stderr_capture::write_line(format_args!(
                    "ERROR: failed to parse logging directive '{d}': {e:#}"
                )),
            }
        }
    }

    let use_ansi = std::io::stderr().is_terminal()
        || std::env::var("CLICOLOR").is_ok_and(|v| ["1", "true"].contains(&v.as_str()))
        || std::env::var("CLICOLOR_FORCE").is_ok_and(|v| ["1", "true"].contains(&v.as_str()));

    // Unit tests call this once per test, and `cargo test` runs them all in
    // one process, so every call after the first finds a subscriber already
    // installed. Keep the first one instead of panicking.
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_file(true)
        .with_line_number(true)
        .with_ansi(use_ansi)
        .with_env_filter(env_filter)
        .with_writer(stderr_capture::Writer)
        .try_init();
}

#[cfg(test)]
mod tests {
    #![allow(clippy::comparison_to_empty)]
    use aws_sdk_s3::types::Object;
    use rstest::rstest;

    use super::*;

    /// Every form of the argument: what `tui` opens with (the split), and
    /// what `ls` and `dl` do with it, which is to refuse a bare bucket with
    /// `BAD_PATTERN`.
    #[rstest]
    #[case("bkt/a/*", Some(("bkt", Some("a/*"))))]
    #[case("s3://bkt/a/*", Some(("bkt", Some("a/*"))))]
    #[case("bkt/", Some(("bkt", Some(""))))]
    #[case("s3://bkt/", Some(("bkt", Some(""))))]
    #[case("bkt", Some(("bkt", None)))]
    #[case("s3://bkt", Some(("bkt", None)))]
    #[case("", None)]
    #[case("s3://", None)]
    #[case("/a", None)]
    #[case("s3:///a", None)]
    fn split_pattern_forms(#[case] arg: &str, #[case] want: Option<(&str, Option<&str>)>) {
        let got = split_pattern(arg);
        let listing = split_for_listing(arg);
        match &want {
            Some((bucket, Some(glob))) => {
                assert_eq!(listing.unwrap(), (bucket.to_string(), glob.to_string()));
            }
            Some((_, None)) | None => {
                assert_eq!(listing.unwrap_err().to_string(), BAD_PATTERN);
            }
        }
        match want {
            None => assert_eq!(got.unwrap_err().to_string(), BAD_PATTERN),
            Some((bucket, glob)) => assert_eq!(
                got.unwrap(),
                PatternArg {
                    bucket: bucket.to_owned(),
                    glob: glob.map(str::to_owned),
                }
            ),
        }
    }

    #[rstest]
    #[case("Size: {size_bytes}, Name: {key}", "Size: 1234, Name: test/file.txt")]
    #[case("s: {size_human}\t{key}", "s: 1.2kB\ttest/file.txt")]
    #[case("uri: {uri}", "uri: s3://bkt/test/file.txt")]
    #[case("{kind} {key}", "OBJ test/file.txt")]
    #[trace]
    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: rstest's #[trace] prints each case's arguments"
    )]
    fn test_compile_format(#[case] format: &str, #[case] expected: &str) {
        let fmt = compile_format(format).unwrap();

        let object = Object::builder().key("test/file.txt").size(1234).build();

        let result = format_user(
            "bkt",
            &PrefixResult::Object(bucket::s3_object_for_test(object)),
            &fmt,
        );
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case("{kind} {bucket}/{key}", "PRE bkt/test/")]
    #[case("{kind} {uri}", "PRE s3://bkt/test/")]
    #[trace]
    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: rstest's #[trace] prints each case's arguments"
    )]
    fn test_compile_prefix_format(#[case] format: &str, #[case] expected: &str) {
        let fmt = compile_format(format).unwrap();
        let prefix = "test/";
        let result = format_user("bkt", &PrefixResult::Prefix(prefix.to_owned()), &fmt);
        assert_eq!(result, expected);
    }

    #[test]
    fn test_format_invalid_variable() {
        assert!(compile_format("{invalid_var}").is_err());
    }

    #[rstest]
    #[case("{etag}", "abc123")]
    #[case("{storage_class}", "STANDARD")]
    #[case("{checksums}", "SHA256")]
    #[case("{etag} {storage_class}", "abc123 STANDARD")]
    #[trace]
    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: rstest's #[trace] prints each case's arguments"
    )]
    fn test_compile_format_new_vars(#[case] format: &str, #[case] expected: &str) {
        use aws_sdk_s3::types::{ChecksumAlgorithm, ObjectStorageClass};
        let fmt = compile_format(format).unwrap();
        let object = Object::builder()
            .key("test/file.txt")
            .size(1234)
            .e_tag("\"abc123\"")
            .storage_class(ObjectStorageClass::Standard)
            .checksum_algorithm(ChecksumAlgorithm::Sha256)
            .build();
        let result = format_user(
            "bkt",
            &PrefixResult::Object(bucket::s3_object_for_test(object)),
            &fmt,
        );
        assert_eq!(result, expected);
    }

    #[test]
    fn test_compile_format_new_vars_missing_render_empty() {
        let fmt = compile_format(
            "[{etag}|{storage_class}|{restore_in_progress}|{restore_expiry}|{checksums}]",
        )
        .unwrap();
        let object = Object::builder().key("test/file.txt").size(1234).build();
        let result = format_user(
            "bkt",
            &PrefixResult::Object(bucket::s3_object_for_test(object)),
            &fmt,
        );
        assert_eq!(result, "[||||]");
    }

    #[test]
    fn test_json_ls_record_object_omits_missing_fields() {
        let object = Object::builder().key("a/b.txt").size(42).build();
        let result = PrefixResult::Object(bucket::s3_object_for_test(object));
        let record = JsonLsRecord::from_result("bkt", &result);
        let v = serde_json::to_value(&record).unwrap();
        assert_eq!(v["type"], "object");
        assert_eq!(v["bucket"], "bkt");
        assert_eq!(v["key"], "a/b.txt");
        assert_eq!(v["uri"], "s3://bkt/a/b.txt");
        assert_eq!(v["size"], 42);
        // Optional fields not populated by Object::builder() must be omitted.
        assert!(v.get("etag").is_none());
        assert!(v.get("storage_class").is_none());
        assert!(v.get("checksum_algorithms").is_none());
        assert!(v.get("restore_status").is_none());
    }

    #[test]
    fn test_json_ls_record_object_includes_optional_fields() {
        use aws_sdk_s3::types::{ChecksumAlgorithm, ObjectStorageClass};
        let object = Object::builder()
            .key("a/b.txt")
            .size(42)
            .e_tag("\"deadbeef\"")
            .storage_class(ObjectStorageClass::IntelligentTiering)
            .checksum_algorithm(ChecksumAlgorithm::Sha256)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .build();
        let result = PrefixResult::Object(bucket::s3_object_for_test(object));
        let record = JsonLsRecord::from_result("bkt", &result);
        let v = serde_json::to_value(&record).unwrap();
        assert_eq!(v["etag"], "deadbeef");
        assert_eq!(v["storage_class"], "INTELLIGENT_TIERING");
        let algos = v["checksum_algorithms"].as_array().unwrap();
        assert_eq!(algos.len(), 2);
    }

    /// A run that ended with no stop cause, or with a fail-fast listing
    /// stop when `fail_fast`,
    /// and whose tasks lost `lost`.
    fn run_end(fail_fast: bool, lost: &[Lost]) -> RunEnd {
        let policy = if fail_fast {
            ErrorPolicy::FailFast
        } else {
            ErrorPolicy::KeepGoing
        };
        let run = RunControl::new(policy);
        if fail_fast {
            assert_eq!(run.report(FailureKind::Listing), ReportOutcome::Stopped);
        }
        for l in lost {
            #[expect(
                clippy::disallowed_methods,
                reason = "records a panic as the spawn helper would"
            )]
            run.listing_token().record_panic(l.clone());
        }
        run.end()
    }

    /// The loss rows of the wording map (ARCHITECTURE.md § Discovery
    /// limits), each with the reader gone and not: a loss is named either
    /// way.
    #[rstest]
    #[case::alone(
        0,
        false,
        false,
        "a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    #[case::requests(
        2,
        false,
        false,
        "2 requests failed; a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    #[case::requests_fail_fast(
        2,
        false,
        true,
        "2 requests failed, stopped early because of --fail-fast; a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    #[case::limit(
        0,
        true,
        false,
        "discovery stopped at the --max-prefixes limit (100000); a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    #[case::requests_limit(
        2,
        true,
        false,
        "2 requests failed and discovery stopped at the --max-prefixes limit (100000); a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    #[case::requests_limit_fail_fast(
        2,
        true,
        true,
        "2 requests failed and discovery stopped at the --max-prefixes limit (100000), stopped early because of --fail-fast; a task panicked, losing everything under s3://b/x/: listing is incomplete"
    )]
    fn a_loss_is_worded_and_fails_even_with_the_reader_gone(
        #[case] count: usize,
        #[case] limit: bool,
        #[case] fail_fast: bool,
        #[case] want: &str,
    ) {
        for reader_gone in [false, true] {
            let failures = Failures {
                count,
                limit: limit.then(|| {
                    glob_matcher::PrefixLimit::at(
                        NonZeroUsize::new(100_000).unwrap(),
                        "x/*",
                        100_001,
                    )
                }),
            };
            let end = run_end(fail_fast, &[Lost::Subtree("s3://b/x/".to_owned())]);
            let got = failures.finish(end, "listing", reader_gone);
            assert_eq!(
                got.map_err(|e| e.to_string()),
                Err(want.to_owned()),
                "reader_gone={reader_gone}"
            );
        }
    }

    /// Several losses are counted and listed in the order recorded.
    #[test]
    fn several_losses_are_listed_in_order() {
        let end = run_end(
            false,
            &[
                Lost::Subtree("s3://b/x/".to_owned()),
                Lost::Download("s3://b/k".to_owned()),
                Lost::PendingDownloads,
            ],
        );
        let got = Failures::new().finish(end, "download", false);
        assert_eq!(
            got.map_err(|e| e.to_string()),
            Err("3 tasks panicked, losing everything under s3://b/x/, the download of s3://b/k and every download not yet started: download is incomplete".to_owned())
        );
    }

    /// The CLI reads a run's losses only once the run has drained. The
    /// panicking task's unwind drops its sender, closing the stream,
    /// before the task records its loss; here the unwind then blocks until
    /// the reader has seen the stream end, so a reader that stopped at the
    /// stream's end would find no loss.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cli_reads_a_loss_recorded_after_its_stream_ended() {
        /// Dropped during the unwind, after the sender: tells the test the
        /// stream has closed, then blocks until let through.
        struct Unwinding {
            closed: std::sync::Arc<tokio::sync::Notify>,
            through: std::sync::Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
        }
        impl Drop for Unwinding {
            fn drop(&mut self) {
                self.closed.notify_one();
                let (open, opened) = &*self.through;
                let mut open = open.lock();
                while !*open {
                    opened.wait(&mut open);
                }
            }
        }

        let run = RunControl::new(ErrorPolicy::KeepGoing);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let closed = std::sync::Arc::new(tokio::sync::Notify::new());
        let through =
            std::sync::Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
        let unwinding = Unwinding {
            closed: closed.clone(),
            through: through.clone(),
        };
        let _task = spawn::spawn_until_cancelled(
            run.listing_token(),
            Lost::Subtree("s3://b/x/".to_owned()),
            async move {
                // Declared first, so dropped last: the sender goes first.
                let _unwinding = unwinding;
                let _tx = tx;
                if std::hint::black_box(true) {
                    panic!("a defect");
                }
            },
        );
        run.seal();
        // In order: the reader is polled before the opener on every wake,
        // so it has seen the stream end before the unwind is let through.
        let (end, ()) = futures::join!(
            run_end_after(async { while rx.recv().await.is_some() {} }, &run,),
            async {
                closed.notified().await;
                let (open, opened) = &*through;
                *open.lock() = true;
                opened.notify_all();
            },
        );
        let (_, lost) = end.into_parts();
        assert_eq!(lost, vec![Lost::Subtree("s3://b/x/".to_owned())]);
    }

    #[test]
    fn test_json_ls_record_prefix_shape() {
        let result = PrefixResult::Prefix("dir/".to_owned());
        let record = JsonLsRecord::from_result("bkt", &result);
        let v = serde_json::to_value(&record).unwrap();
        assert_eq!(v["type"], "prefix");
        assert_eq!(v["bucket"], "bkt");
        assert_eq!(v["key"], "dir/");
        assert_eq!(v["uri"], "s3://bkt/dir/");
        assert!(v.get("size").is_none());
        assert!(v.get("last_modified").is_none());
    }

    #[rstest]
    #[case("1", Some(1))]
    #[case("1000", Some(1000))]
    #[case("0", None)]
    #[case("1001", None)]
    #[case("two", None)]
    fn page_size_is_one_to_s3s_maximum(#[case] arg: &str, #[case] want: Option<u16>) {
        assert_eq!(parse_page_size(arg).ok().map(NonZeroU16::get), want);
    }
}
