//! The tracing subscriber: which log lines are written, and how.

use std::io::IsTerminal as _;

use tracing::Metadata;
use tracing_subscriber::filter::{EnvFilter, LevelFilter, filter_fn};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::stderr_capture;

pub fn setup_logging(directive: Option<&str>) {
    let env_var = std::env::var("S3GLOB_LOG")
        .or_else(|_| std::env::var("RUST_LOG"))
        .ok();
    let env_filter = filter(directive.or(env_var.as_deref()));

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
        .finish()
        .with(filter_fn(|event| !quotes_a_helper(event)))
        .try_init();
}

/// The filter that `directives` ask for. A level alone, as in `trace`, is for
/// every crate, but s3glob's warnings stay unless a directive names s3glob.
fn filter(directives: Option<&str>) -> EnvFilter {
    let directives = directives.into_iter().flat_map(|all| all.split(','));
    // An empty one would parse, as a level.
    let directives = directives.filter(|d| !d.trim().is_empty());
    let alone = directives.clone().rev().find_map(|d| d.parse().ok());
    // By name, since that wins over any level alone.
    let own = alone.map_or(LevelFilter::WARN, |level| LevelFilter::WARN.max(level));
    let mut filter = EnvFilter::new(format!("s3glob={own}"));
    for d in directives {
        match d.parse() {
            Ok(d) => filter = filter.add_directive(d),
            Err(e) => stderr_capture::write_line(format_args!(
                "ERROR: failed to parse logging directive '{d}': {e:#}"
            )),
        }
    }
    filter
}

/// Whether the line may hold what a `credential_process` printed, which can be
/// a secret, and so is never logged, whatever the filter asks for. The SDK logs
/// a failed provider's error whole; s3glob's own error says what failed.
fn quotes_a_helper(line: &Metadata<'_>) -> bool {
    line.is_event()
        && line.target().starts_with("aws_config")
        && line.fields().field("error").is_some()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use tracing::Level;

    use super::*;

    /// The most detailed level that is logged of s3glob's lines and of another
    /// crate's.
    #[rstest]
    #[case::nothing_is_asked(None, Some(Level::WARN), None)]
    #[case::all(Some("trace"), Some(Level::TRACE), Some(Level::TRACE))]
    #[case::no_less_than_the_warnings(Some("error"), Some(Level::WARN), Some(Level::ERROR))]
    #[case::none_of_the_others(Some("off"), Some(Level::WARN), None)]
    #[case::s3glob_by_name(Some("s3glob=error,trace"), Some(Level::ERROR), Some(Level::TRACE))]
    #[case::s3glob_by_name_last(Some("trace,s3glob=error"), Some(Level::ERROR), Some(Level::TRACE))]
    #[case::another_by_name(Some("aws_config=debug"), Some(Level::WARN), Some(Level::DEBUG))]
    #[case::an_empty_part(Some("trace,"), Some(Level::TRACE), Some(Level::TRACE))]
    #[case::only_empty_parts(Some(" ,"), Some(Level::WARN), None)]
    #[case::the_last_of_two(Some("trace,info"), Some(Level::INFO), Some(Level::INFO))]
    fn a_level_alone_is_for_s3glob_too(
        #[case] asked: Option<&str>,
        #[case] s3glob: Option<Level>,
        #[case] others: Option<Level>,
    ) {
        stderr_capture::sink_to_buffer();
        let logged = tracing_subscriber::registry().with(filter(asked));
        assert_eq!(stderr_capture::sink_contents(), "");
        tracing::subscriber::with_default(logged, || {
            macro_rules! most {
                ($target:literal) => {
                    [
                        (Level::TRACE, tracing::enabled!(target: $target, Level::TRACE)),
                        (Level::DEBUG, tracing::enabled!(target: $target, Level::DEBUG)),
                        (Level::INFO, tracing::enabled!(target: $target, Level::INFO)),
                        (Level::WARN, tracing::enabled!(target: $target, Level::WARN)),
                        (Level::ERROR, tracing::enabled!(target: $target, Level::ERROR)),
                    ]
                    .into_iter()
                    .find_map(|(level, enabled)| enabled.then_some(level))
                };
            }
            assert_eq!(most!("s3glob::engine"), s3glob);
            assert_eq!(most!("aws_config::profile"), others);
        });
    }
}
