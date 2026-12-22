//! The tracing subscriber: which log lines are written, and how.

use std::io::IsTerminal as _;

use crate::stderr_capture;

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
