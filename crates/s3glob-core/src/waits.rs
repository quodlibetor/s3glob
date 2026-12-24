//! What a run waits for, for an app to say (ARCHITECTURE.md § *What a run waits
//! for* has the tables).
//!
//! [`Waits`] is one run's record, which `retry::Retrier` writes. [`Waits::reason`]
//! is the one decider of what is said, and [`Reason::words`] has the words.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::credential_process::{HelperRuns, LastRun};

/// How long a run gets nowhere before an app says why. Most answers take less
/// than a second, and a lost connection is made again in less.
const SAID_FROM: Duration = Duration::from_secs(5);

/// One run's record of its requests.
#[derive(Clone, Debug, Default)]
pub(crate) struct Waits(Arc<Mutex<Record>>);

#[derive(Debug, Default)]
struct Record {
    /// When S3 last gave the run something: an answer that ended a request, or a
    /// piece of a body.
    moved: Option<Instant>,
    /// Those that want an answer, the told ones too.
    asked: Group,
    in_line: Group,
    told: BTreeMap<u64, Told>,
    /// Until when S3 last had a request wait that is told no more.
    said: Option<Instant>,
    trying: Option<(Instant, Trying)>,
    /// Of the connection that the run's requests go through.
    helper: HelperRuns,
    next: u64,
}

impl Record {
    fn no_longer_told(&mut self, id: u64) {
        if let Some(told) = self.told.remove(&id) {
            // A request can be dropped while it is to wait.
            self.said = self.said.max(Some(told.until.min(Instant::now())));
        }
    }
}

/// Requests that wait for the same.
#[derive(Debug, Default)]
struct Group {
    requests: usize,
    /// When their number last left 0.
    since: Option<Instant>,
}

impl Group {
    fn enter(&mut self) {
        if self.requests == 0 {
            self.since = Some(Instant::now());
        }
        self.requests += 1;
    }

    fn leave(&mut self) {
        self.requests -= 1;
        if self.requests == 0 {
            self.since = None;
        }
    }

    /// Since when it got nowhere; `None` if there is no request in it.
    fn stuck_since(&self, moved: Option<Instant>) -> Option<Instant> {
        self.since.max(self.since.and(moved))
    }
}

/// What S3 said to a request that is sent again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    SlowDown,
    /// An error of its own, or an answer that broke off.
    Error,
}

#[derive(Debug, Clone, Copy)]
struct Told {
    why: Why,
    /// When the request is sent again.
    until: Instant,
}

/// That a request is sent again which got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trying {
    /// Which retry it is, and of how many; `None` of a free one.
    pub(crate) count: Option<(u32, u32)>,
}

impl fmt::Display for Trying {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.count {
            Some((nth, of)) => write!(f, "trying again ({nth} of {of})"),
            None => f.write_str("trying again"),
        }
    }
}

/// Why a run gets nowhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// The profile's `credential_process` runs, and S3 isn't asked before it ends.
    SignIn,
    Told {
        why: Why,
        /// `None` once that time is over.
        again_in: Option<Duration>,
    },
    NoAnswer {
        lasted: Duration,
        /// Once an attempt got none.
        trying: Option<Trying>,
    },
    /// Other requests have every slot.
    InLine,
}

impl Reason {
    /// What is waited for, and what comes next, if that is known. Where a line
    /// has no room for both, the second goes.
    pub(crate) fn words(&self) -> (String, Option<String>) {
        match self {
            Reason::SignIn => ("waiting for the sign-in program".to_owned(), None),
            Reason::InLine => ("waiting for a free request slot".to_owned(), None),
            Reason::NoAnswer { lasted, trying } => (
                format!("no answer for {}s", lasted.as_secs()),
                trying.map(|trying| trying.to_string()),
            ),
            Reason::Told { why, again_in } => {
                let said = match why {
                    Why::SlowDown => "S3 asks to slow down",
                    Why::Error => "S3 had an error",
                };
                let again = Trying { count: None };
                let again = match again_in {
                    Some(left) => format!("{again} in {}s", left.as_secs_f64().ceil()),
                    None => again.to_string(),
                };
                (said.to_owned(), Some(again))
            }
        }
    }
}

impl Waits {
    /// Why the run gets nowhere, if it has for [`SAID_FROM`]. The first that holds
    /// is said.
    pub(crate) fn reason(&self) -> Option<Reason> {
        let now = Instant::now();
        let is_long = |since: Instant| now.duration_since(since) >= SAID_FROM;
        let record = self.0.lock();
        let Some(asked) = record.asked.stuck_since(record.moved) else {
            let in_line = record.in_line.stuck_since(record.moved);
            return in_line.is_some_and(is_long).then_some(Reason::InLine);
        };
        if !is_long(asked) {
            return None;
        }
        let helper_ended = match record.helper.last() {
            LastRun::Runs => return Some(Reason::SignIn),
            LastRun::None => None,
            LastRun::Ended(at) => Some(at),
        };
        // One that was sent again since, and has no answer, is a silence.
        let told = record.told.values().filter(|told| !is_long(told.until));
        let told = told.min_by_key(|told| (told.until <= now, told.until));
        if let Some(Told { why, until }) = told {
            let left = until.duration_since(now);
            return Some(Reason::Told {
                why: *why,
                again_in: (!left.is_zero()).then_some(left),
            });
        }
        let waited = record.told.values().map(|told| told.until);
        let quiet = waited.chain(record.said).chain(helper_ended);
        let quiet = quiet.fold(asked, Instant::max);
        is_long(quiet).then(|| Reason::NoAnswer {
            lasted: now.duration_since(quiet),
            trying: (record.trying)
                .filter(|(at, _)| *at > quiet)
                .map(|(_, trying)| trying),
        })
    }

    /// Whether the connection's helper ran, and does no more.
    pub(crate) fn helper_has_ended(&self) -> bool {
        matches!(self.0.lock().helper.last(), LastRun::Ended(_))
    }

    /// A piece of a body came.
    pub(crate) fn heard(&self) {
        self.0.lock().moved = Some(Instant::now());
    }
}

/// Where a request is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Nowhere,
    InLine,
    Asked,
}

/// A request's place in its run's record, which it leaves when it is dropped.
/// Outside any run, there is no record.
pub(crate) struct Request {
    waits: Option<Waits>,
    id: u64,
    place: Place,
}

impl Request {
    /// `helper` is of the connection that it goes through.
    pub(crate) fn new(waits: Option<Waits>, helper: &HelperRuns) -> Self {
        let id = waits.as_ref().map_or(0, |waits| {
            let mut record = waits.0.lock();
            record.helper = helper.clone();
            record.next += 1;
            record.next
        });
        Request {
            waits,
            id,
            place: Place::Nowhere,
        }
    }

    /// It wants a slot, and none is free.
    pub(crate) fn in_line(&mut self) {
        self.go(Place::InLine);
    }

    /// It has a slot, and is sent.
    pub(crate) fn asked(&mut self) {
        self.go(Place::Asked);
    }

    /// S3 answered, but not with what was asked for, and it is sent again `until`
    /// then.
    pub(crate) fn told(&mut self, why: Why, until: Instant) {
        self.record(|record, id| {
            record.told.insert(id, Told { why, until });
        });
    }

    /// It got no answer, and is sent again.
    pub(crate) fn unanswered(&mut self, trying: Trying) {
        self.record(|record, id| {
            record.no_longer_told(id);
            record.trying = Some((Instant::now(), trying));
        });
    }

    /// S3 answered, and it isn't sent again.
    pub(crate) fn answered(mut self) -> Option<Waits> {
        self.go(Place::Nowhere);
        if let Some(waits) = &self.waits {
            waits.heard();
        }
        self.waits.clone()
    }

    fn record(&self, change: impl FnOnce(&mut Record, u64)) {
        if let Some(waits) = &self.waits {
            change(&mut waits.0.lock(), self.id);
        }
    }

    fn go(&mut self, to: Place) {
        let from = std::mem::replace(&mut self.place, to);
        if from == to {
            return;
        }
        self.record(|record, id| {
            match from {
                Place::Nowhere => {}
                Place::InLine => record.in_line.leave(),
                Place::Asked => {
                    record.no_longer_told(id);
                    record.asked.leave();
                }
            }
            match to {
                Place::Nowhere => {}
                Place::InLine => record.in_line.enter(),
                Place::Asked => record.asked.enter(),
            }
        });
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        self.go(Place::Nowhere);
    }
}

#[cfg(test)]
mod tests;
