//! The global options: what every command takes, and what an app that starts
//! without a command line fills in itself.

use std::num::{NonZeroU16, NonZeroUsize};

use anyhow::{Result, bail};
use clap::builder::BoolishValueParser;
use clap::{ArgAction, Args, Parser};

use crate::bucket;
use crate::glob_matcher::GlobOptions;
use crate::messaging::MessageLevel;
use crate::run_control::ErrorPolicy;
use crate::settings::{Endpoint, PLAIN_DELIMITER, RegionSaid, Settings};

#[derive(Debug, Clone, Args)]
pub struct GlobalOpts {
    /// The region to ask S3 in first
    ///
    /// Without it, the first of these that has one: AWS_REGION,
    /// AWS_DEFAULT_REGION, the region of the profile in use (or of its
    /// source_profile), us-east-1.
    ///
    /// On AWS a bucket in another region is then found by itself, but only from
    /// a region of the same partition: China's buckets need one of China's, and
    /// GovCloud's one of GovCloud's. An S3-compatible store may insist on a name
    /// of its own.
    #[clap(short, long, global = true)]
    pub(crate) region: Option<String>,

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
    #[clap(short, long, default_value_t = PLAIN_DELIMITER, global = true)]
    pub(crate) delimiter: char,

    /// How verbose to be, specify multiple times to increase verbosity
    ///
    /// - `-v` will show debug logs from s3glob
    /// - `-vv` will show trace logs from s3glob
    /// - `-vvv` will show trace logs from s3glob and from all dependencies.
    ///   Those can show a password that is part of the endpoint's address
    ///
    /// If you want more control you can set the S3GLOB_LOG env var, or else
    /// RUST_LOG, using rust-tracing's EnvFilter syntax. A level alone, like
    /// `trace`, is for s3glob and all dependencies.
    #[clap(short, long, global = true, action = ArgAction::Count, verbatim_doc_comment)]
    pub(crate) verbose: u8,

    /// Be more quiet, specify multiple times to increase quietness
    ///
    /// - `-q` will not show progress messages, only errors
    /// - `-qq` will not even show error messages
    ///
    /// This overrides the --verbose flag if both are set.
    #[clap(short, long, global = true, action = ArgAction::Count, verbatim_doc_comment)]
    pub(crate) quiet: u8,

    /// Do not provide your credentials when issuing requests
    ///
    /// This is useful for downloading objects from a bucket that is not
    /// associated with your AWS account, such as a public bucket.
    #[clap(long, global = true, alias = "no-sign-requests")]
    pub(crate) no_sign_request: bool,

    /// Maximum number of parallel requests to make
    ///
    /// When S3 throttles requests (a SlowDown error) s3glob halves its
    /// parallelism and then slowly raises it again, never above this
    /// value. Lower it if you want to start out gentler on a bucket that
    /// you know is busy. Fewer run at once where the system allows few open
    /// files (`ulimit -n`).
    #[clap(short = 'M', long, global = true, default_value = "10000")]
    pub max_parallelism: usize,

    /// How many times to retry a failed S3 request before giving up
    ///
    /// Throttling (SlowDown) and transient errors (timeouts, 500s) are
    /// retried with exponential backoff. Other errors, like access denied,
    /// are not retried. A request that the server never begins to answer is
    /// given up on after 60 seconds, and retried at most 3 times.
    #[clap(long, global = true, default_value = "10")]
    pub(crate) max_retries: u32,

    /// Longest time, in seconds, to back off between retries
    ///
    /// If S3 says how long to wait (the `x-amz-retry-after` header)
    /// s3glob waits exactly that long, even if it is longer than this.
    #[clap(long, global = true, default_value = "20", value_name = "SECONDS")]
    pub(crate) max_backoff: f64,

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
    pub(crate) no_recursive_auto_parallel: bool,

    /// Target prefix count for `**` BFS expansion (escape hatch)
    ///
    /// The expansion loop at `**` runs while the discovered prefix
    /// set is smaller than this. Lower to reduce expansion API
    /// calls, raise to fan out more aggressively, `0` to skip the
    /// loop entirely (`--no-recursive-auto-parallel` is the
    /// supported way to do that).
    #[clap(long, global = true, default_value = "25", hide = true)]
    pub(crate) min_prefixes: usize,

    /// Keys per listing page, 1 to 1000 (testing only)
    ///
    /// Sent as `max-keys` on every listing request that sets none.
    /// Unset, S3's default of 1000 applies. Lets a test make several
    /// pages from a few keys.
    #[clap(long, global = true, hide = true, value_parser = parse_page_size)]
    pub(crate) page_size: Option<NonZeroU16>,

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
    pub(crate) max_prefixes: NonZeroUsize,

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
    pub(crate) force_path_style: bool,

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
    /// A future major release will flip the default to `false`. Set
    /// `S3GLOB_CROSS_DELIM` to `true` or `false` to choose your own; either
    /// flag wins over it.
    #[clap(
        long,
        global = true,
        action = ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        overrides_with = "no_cross_delim",
        verbatim_doc_comment,
    )]
    pub(crate) cross_delim: Option<bool>,

    /// What the variable says. An option of its own, since clap takes a
    /// variable's value for a typed flag, and refuses it beside another flag
    /// that overrides it. The value's name is what an error about it shows.
    #[clap(
        long = "cross-delim-default",
        value_name = "S3GLOB_CROSS_DELIM",
        env = "S3GLOB_CROSS_DELIM",
        global = true,
        default_value_t = true,
        action = ArgAction::Set,
        hide = true,
    )]
    pub(crate) cross_delim_default: bool,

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
    pub(crate) no_cross_delim: bool,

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
    pub(crate) fail_fast: bool,

    /// Negated form of `--fail-fast`. Hidden because `--fail-fast` already
    /// documents both directions.
    #[clap(
        long = "no-fail-fast",
        global = true,
        action = ArgAction::SetTrue,
        hide = true,
        overrides_with = "fail_fast",
    )]
    pub(crate) no_fail_fast: bool,

    /// Neither show nor record the queries of earlier runs
    ///
    /// Only the apps, `tui` and `gui`, use this. They append each query that
    /// matched something to `s3glob/queries.jsonl` in the directory your
    /// system keeps state in (`~/.local/state` on Linux), and show the ones
    /// for the same bucket in the history. The glob is stored as it was run,
    /// and one picked from a result holds that result's key. No other key, no
    /// size and no listing is stored.
    ///
    /// `S3GLOB_HISTORY=false` in the environment does the same.
    #[clap(
        long,
        global = true,
        action = ArgAction::SetTrue,
        overrides_with = "history",
    )]
    pub(crate) no_history: bool,

    /// Negated form of `--no-history`, which wins over the variable too.
    /// Hidden because `--no-history` documents the pair.
    #[clap(
        long,
        global = true,
        hide = true,
        action = ArgAction::Set,
        num_args = 0..=1,
        // Or `--history` would take the bucket after it for its value.
        require_equals = true,
        default_missing_value = "true",
        value_parser = BoolishValueParser::new(),
        overrides_with = "no_history",
    )]
    pub(crate) history: Option<bool>,

    /// What the variable says; an option of its own for the reason
    /// [`Self::cross_delim_default`] is.
    #[clap(
        long = "history-default",
        value_name = "S3GLOB_HISTORY",
        env = "S3GLOB_HISTORY",
        global = true,
        default_value_t = true,
        action = ArgAction::Set,
        value_parser = BoolishValueParser::new(),
        hide = true,
    )]
    pub(crate) history_default: bool,
}

impl GlobalOpts {
    /// Resolve the effective `cross_delim` value.
    ///
    /// `--no-cross-delim` and `--cross-delim` use clap's `overrides_with`
    /// so the last one wins on the command line, and at most one of them is
    /// set here. With neither, the variable or the default decides.
    pub(crate) fn cross_delim(&self) -> bool {
        if self.no_cross_delim {
            false
        } else {
            self.cross_delim.unwrap_or(self.cross_delim_default)
        }
    }

    /// These options with `settings` over the flags and variables: the one way
    /// that a screen's fields reach what lists. The endpoint has no flag, so
    /// `connect` takes it beside these.
    pub(crate) fn with(self, settings: &Settings) -> Self {
        let Settings {
            endpoint: _,
            path_style,
            region,
            delimiter,
            cross_delim,
        } = settings;
        GlobalOpts {
            force_path_style: *path_style,
            region: region.said().map(str::to_owned),
            delimiter: *delimiter,
            cross_delim: Some(*cross_delim),
            // It would win over the other.
            no_cross_delim: false,
            ..self
        }
    }

    /// What a run with these options lists with, at `endpoint`: what
    /// [`Self::with`] was given, or else the flags and variables.
    pub(crate) fn settings(&self, endpoint: Endpoint) -> Settings {
        Settings {
            endpoint,
            path_style: self.force_path_style,
            region: RegionSaid::of(self.region.as_deref().unwrap_or_default()),
            delimiter: self.delimiter,
            cross_delim: self.cross_delim(),
        }
    }

    /// The matcher settings the flags give, for every glob this run
    /// parses: the one place flags become matcher settings.
    pub fn glob_options(&self) -> GlobOptions {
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

    /// Whether the apps keep a query log; see [`Self::cross_delim`].
    pub(crate) fn history(&self) -> bool {
        if self.no_history {
            false
        } else {
            self.history.unwrap_or(self.history_default)
        }
    }

    /// Resolve the effective error policy from `--fail-fast` and
    /// `--no-fail-fast`; see [`Self::cross_delim`].
    pub fn error_policy(&self) -> ErrorPolicy {
        if self.fail_fast && !self.no_fail_fast {
            ErrorPolicy::FailFast
        } else {
            ErrorPolicy::KeepGoing
        }
    }

    /// The log filter that `-v` and `-q` ask for, if they do.
    pub fn log_directive(&self) -> Option<&'static str> {
        match (self.quiet, self.verbose) {
            (2.., _) => Some("s3glob=error"),
            (1, _) | (0, 0) => None,
            (0, 1) => Some("s3glob=debug"),
            (0, 2) => Some("s3glob=trace"),
            (0, _) => Some("trace"),
        }
    }

    pub fn message_level(&self) -> MessageLevel {
        match self.quiet {
            0 => MessageLevel::Normal,
            1 => MessageLevel::Quiet,
            _ => MessageLevel::VeryQuiet,
        }
    }
}

/// The command line of `s3glob-gui`. It is here so that `s3glob gui`, which
/// hands its own arguments to that program, can test that they are accepted.
///
/// An option given twice is no error, since `s3glob` takes a global option both
/// before `gui` and after it. The last one counts, but `-v` and `-q` add up.
#[derive(Debug, Parser)]
#[command(
    name = "s3glob-gui",
    version,
    author,
    about = "Explore a bucket in a window: type a glob, see what matches, download it",
    long_about = "Explore a bucket in a window: type a glob, see what matches, download it\n\n\
                  `s3glob gui` starts this program, with the same arguments.",
    max_term_width = 80,
    args_override_self = true
)]
pub struct GuiOpts {
    /// Bucket, or bucket and glob, to start from
    ///
    /// A glob is put in the pattern box and runs at once; a bare bucket opens
    /// with an empty box. Without one, type it or pick an earlier search.
    ///
    /// Example:
    ///     s3://my-bucket/my_prefix/2024-12-*/
    ///     my-bucket/my_prefix/2024-12-*/
    ///     my-bucket
    #[clap(verbatim_doc_comment)]
    pub pattern: Option<String>,

    #[clap(flatten)]
    pub global: GlobalOpts,

    /// `s3glob gui` started the program. It is an argument, so that nothing
    /// that the app starts inherits it.
    #[arg(long = STARTED_BY_S3GLOB, hide = true)]
    pub started_by_s3glob: bool,
}

/// The long name of the flag behind [`GuiOpts::started_by_s3glob`].
pub const STARTED_BY_S3GLOB: &str = "started-by-s3glob";

/// Why an argument is no bucket and glob.
pub const BAD_PATTERN: &str =
    "pattern must have a <bucket>/<pattern> format, with an optional s3:// prefix";

/// A bucket and glob argument, as every command that lists takes it.
#[derive(Debug, PartialEq, Eq)]
pub struct PatternArg {
    pub bucket: String,
    /// `None` when the argument named only the bucket, with no `/` after
    /// it; `bucket/` has the empty glob. `ls` and `dl` need a glob, and an
    /// app opens with an empty pattern box.
    pub glob: Option<String>,
}

/// Split `[s3://]<bucket>[/<glob>]`; the one place that does, so the
/// commands agree on every form. An empty bucket is an error.
pub fn split_pattern(arg: &str) -> Result<PatternArg> {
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

/// The text of a glob in a bucket, with no `s3://` where it can do without: the
/// inverse of [`split_pattern`].
pub(crate) fn pattern_text(bucket: &str, glob: &str) -> String {
    let text = format!("{bucket}/{glob}");
    // The scheme that `split_pattern` takes off would else be the bucket's.
    if text.starts_with("s3://") {
        format!("s3://{text}")
    } else {
        text
    }
}

/// `--page-size`: 1 to [`bucket::S3_MAX_KEYS`].
fn parse_page_size(arg: &str) -> std::result::Result<NonZeroU16, String> {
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

#[cfg(test)]
mod tests {
    use clap::Parser;
    use proptest::prelude::*;
    use rstest::rstest;

    use super::*;

    #[derive(Parser)]
    struct Command {
        #[clap(flatten)]
        global: GlobalOpts,
        bucket: Option<String>,
    }

    #[rstest]
    #[case(&[], None)]
    #[case(&["-v"], Some("s3glob=debug"))]
    #[case(&["-vv"], Some("s3glob=trace"))]
    #[case(&["-vvv"], Some("trace"))]
    #[case(&["-q"], None)]
    #[case(&["-q", "-vvv"], None)]
    #[case(&["-qq", "-vvv"], Some("s3glob=error"))]
    fn quiet_wins_over_verbose(#[case] flags: &[&str], #[case] asked: Option<&str>) {
        let command = Command::parse_from([&["s3glob"], flags].concat());
        assert_eq!(command.global.log_directive(), asked);
    }

    proptest! {
        #![proptest_config(crate::proptest_support::config(256))]

        /// What a search is written as opens that search, whatever its bucket and
        /// its glob look like.
        #[test]
        fn prop_a_pattern_text_splits_back(
            bucket in "(s3:)?[a-s3:.]{1,3}|s3:",
            glob in "/{0,2}(s3://)?[/a*é]{0,3}",
        ) {
            let split = split_pattern(&pattern_text(&bucket, &glob)).unwrap();
            prop_assert_eq!(split, PatternArg { bucket, glob: Some(glob) });
        }
    }

    /// A flag wins over the variable, the later flag over the earlier one, and
    /// none takes the bucket for its value. A test can't change its own
    /// environment, so this one runs itself once for each value.
    #[test]
    fn the_later_history_flag_wins_and_any_wins_over_the_variable() {
        const NAME: &str =
            "options::tests::the_later_history_flag_wins_and_any_wins_over_the_variable";
        const VARIABLE: &str = "S3GLOB_HISTORY";
        const INNER: &str = "S3GLOB_TEST_INNER";
        if std::env::var_os(INNER).is_none() {
            for value in [None, Some("true"), Some("false"), Some("off"), Some("nope")] {
                let mut inner = std::process::Command::new(std::env::current_exe().unwrap());
                inner.args(["--exact", NAME, "--nocapture"]);
                inner.env(INNER, "1").env_remove(VARIABLE);
                if let Some(value) = value {
                    inner.env(VARIABLE, value);
                }
                let output = inner.output().unwrap();
                let said = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success() && said.contains("1 passed"),
                    "{value:?}: {said}{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }

        let variable = std::env::var(VARIABLE).ok();
        let parse =
            |flags: &[&str]| Command::try_parse_from([&["s3glob"], flags, &["bucket"]].concat());
        if variable.as_deref() == Some("nope") {
            let error = parse(&[]).err().unwrap().to_string();
            assert!(error.contains(VARIABLE), "{error}");
            return;
        }
        let default = matches!(variable.as_deref(), None | Some("true"));
        for (flags, want) in [
            (&[][..], default),
            (&["--history"], true),
            (&["--history=off"], false),
            (&["--no-history"], false),
            (&["--history", "--no-history"], false),
            (&["--no-history", "--history"], true),
        ] {
            let command = parse(flags).unwrap_or_else(|e| panic!("{flags:?}: {e}"));
            assert_eq!(command.global.history(), want, "{flags:?}");
            assert_eq!(command.bucket.as_deref(), Some("bucket"), "{flags:?}");
        }
    }

    /// In every combination of the flags. The variable is an option of its own.
    #[test]
    fn with_puts_every_setting_over_the_flags() {
        let crosses = [
            &[][..],
            &["--cross-delim"],
            &["--cross-delim=false"],
            &["--no-cross-delim"],
            &["--cross-delim-default=false"],
            &["--cross-delim-default=false", "--cross-delim"],
        ];
        for bits in 0..8 {
            for cross in crosses {
                let mut args = vec!["s3glob"];
                let flags = ["--force-path-style", "--region=flag", "--delimiter=:"];
                let given = flags.into_iter().enumerate();
                args.extend(
                    given
                        .filter(|(i, _)| bits & (1 << i) != 0)
                        .map(|(_, it)| it),
                );
                args.extend(cross);
                let flags = Command::parse_from(&args).global;
                for (path_style, cross_delim) in
                    [(true, true), (true, false), (false, true), (false, false)]
                {
                    let region = match cross_delim {
                        true => RegionSaid::Said("typed".to_owned()),
                        // The field was emptied.
                        false => RegionSaid::AsFound,
                    };
                    let settings = Settings {
                        endpoint: Endpoint::Aws,
                        path_style,
                        region,
                        delimiter: '|',
                        cross_delim,
                    };
                    let with = flags.clone().with(&settings);
                    assert_eq!(with.settings(Endpoint::Aws), settings, "{args:?}");
                    let lists = with.glob_options();
                    assert_eq!(lists.delimiter, '|', "{args:?}");
                    assert_eq!(lists.cross_delim, cross_delim, "{args:?}");
                    assert_eq!(with.force_path_style, path_style, "{args:?}");
                    assert_eq!(with.region.is_some(), cross_delim, "{args:?}");
                }
            }
        }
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
