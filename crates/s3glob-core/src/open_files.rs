//! How many files and connections this process may have open, and so how many
//! requests may run at once. ARCHITECTURE.md § *Downloads* has the rule.

use std::io;

/// Enough for the default `--max-parallelism`, each with a file and a
/// connection. Not the hard limit, which can be a thousand million: a program
/// that s3glob starts inherits this, and some close every number up to it.
#[cfg(unix)]
const WANTED: u64 = 32_768;

/// `OPEN_MAX` of macOS: what it always allows below its hard limit. It can
/// refuse more, though that limit says "unlimited".
#[cfg(unix)]
const SURE: u64 = 10_240;

/// For all that is no request: the streams, the log of queries, the runtime,
/// a window's toolkit, a program that is started, the credentials' servers.
const OTHERS: u64 = 64;

/// Whose HTTP client the requests go through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Client {
    /// `platform_tls`'s, which has at most one connection for each request
    /// that may run, idle ones included.
    Ours,
    /// The SDK's own, which has no bound: it opens one for each request that
    /// finds none idle, and keeps those that then weren't needed.
    Sdks,
}

/// Ask the system for as many open files as a run can use. For the start of a
/// program. Where it can't be had, less runs at once.
pub fn raise_limit() {
    #[cfg(unix)]
    {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

        let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
        for wanted in raises(current, maximum) {
            let limit = Rlimit {
                current: Some(wanted),
                maximum,
            };
            match setrlimit(Resource::Nofile, limit) {
                Ok(()) => return,
                Err(e) => tracing::debug!("the system refuses {wanted} open files: {e}"),
            }
        }
    }
}

/// The limits to ask for, best first; `None` is unlimited.
#[cfg(unix)]
fn raises(current: Option<u64>, maximum: Option<u64>) -> impl Iterator<Item = u64> {
    [WANTED, SURE]
        .into_iter()
        .map(move |wanted| maximum.map_or(wanted, |most| most.min(wanted)))
        .filter(move |wanted| current.is_some_and(|now| now < *wanted))
}

/// The one decider of how many requests may run at once: `asked`, or as many as
/// the open files allow if that is less.
pub(crate) fn requests_at_once(asked: usize, client: Client) -> usize {
    let allowed = most_requests(client);
    if allowed < asked {
        tracing::debug!(asked, allowed, "the open files bound the requests");
    }
    asked.min(allowed)
}

/// How many requests the open files allow at once.
pub(crate) fn most_requests(client: Client) -> usize {
    #[cfg(unix)]
    let limit = {
        let limit = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        Some(limit.current.unwrap_or(SURE))
    };
    // Windows has no limit that a run comes near.
    #[cfg(not(unix))]
    let limit = None;
    limit.map_or(usize::MAX, |limit| within(limit, client))
}

/// Each request may have a file that it writes beside its connections.
fn within(limit: u64, client: Client) -> usize {
    let connections = match client {
        Client::Ours => 1,
        Client::Sdks => 4,
    };
    let requests = limit.saturating_sub(OTHERS) / (1 + connections);
    usize::try_from(requests).unwrap_or(usize::MAX).max(1)
}

/// Whether `error` says that no more files may be open, in this process or in
/// the whole system.
pub(crate) fn none_left(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
    }
    #[cfg(not(unix))]
    {
        let _ = error;
        false
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[cfg(unix)]
    #[rstest]
    #[case::linux(Some(1024), Some(524_288), &[32_768, 10_240])]
    #[case::macos(Some(256), None, &[32_768, 10_240])]
    #[case::a_low_hard_limit(Some(256), Some(1024), &[1024, 1024])]
    #[case::at_the_hard_limit(Some(1024), Some(1024), &[])]
    #[case::high_already(Some(524_288), Some(524_288), &[])]
    #[case::unlimited(None, None, &[])]
    fn a_limit_is_only_raised(
        #[case] current: Option<u64>,
        #[case] maximum: Option<u64>,
        #[case] asks: &[u64],
    ) {
        assert_eq!(raises(current, maximum).collect::<Vec<_>>(), asks);
    }

    #[rstest]
    #[case(256, Client::Ours, 96)]
    #[case(1024, Client::Ours, 480)]
    #[case(1024, Client::Sdks, 192)]
    #[case(20, Client::Ours, 1)]
    #[case(32_768, Client::Ours, 16_352)]
    fn what_runs_fits_the_limit(
        #[case] limit: u64,
        #[case] client: Client,
        #[case] requests: usize,
    ) {
        assert_eq!(within(limit, client), requests);
    }
}
