//! The TUI's downloads: what each one takes, how far it is, and how it
//! ended (ARCHITECTURE.md § TUI § Downloading § A download's lifecycle).
//!
//! A [`Download`] is a run of [`crate::download`]. Only the driver changes
//! one. [`DownloadOutcome::of`] is the one decider for how it ended, and
//! [`SetOf`] says which part of the matches it covers. [`of_entry`] is the
//! one summary of a history entry's downloads.

use std::path::{Path, PathBuf};

use super::driver::{Matched, Outcome, RowsState};
use super::sheet::{PlannedSet, Request};
use crate::bucket::Bucket;
use crate::download::{self, DownloadQueue, Downloads, Tally};
use crate::glob_matcher::PrefixResult;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunEnd, StopCause};

/// What a download covers: which part of its query's matches, or the
/// marked files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOf {
    /// Every match of a listing that completed.
    Whole,
    /// The matches there were while the listing was still running.
    SoFar,
    /// The matches of a listing that failed in part, or stopped at the
    /// prefix limit.
    Incomplete,
    /// The matches of a listing cancelled or replaced before it ended.
    ListingStopped,
    /// The one selected row.
    Row,
    /// The marked files, whatever searches they are from.
    Marked,
}

/// What a download is of, and so the history entry that shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadOf {
    /// The matches of a glob.
    Glob(String),
    /// The marked files.
    Marked,
}

impl SetOf {
    /// What all the rows on screen are.
    pub(super) fn of_rows(state: RowsState) -> Self {
        match state {
            RowsState::Live => SetOf::SoFar,
            RowsState::Complete => SetOf::Whole,
            RowsState::Incomplete => SetOf::Incomplete,
            RowsState::Cancelled => SetOf::ListingStopped,
        }
    }

    /// What a growing set is once its query has ended.
    pub(super) fn of_outcome(outcome: &Outcome) -> Self {
        match outcome {
            Outcome::Complete => SetOf::Whole,
            Outcome::Incomplete {
                messages: _,
                lost: _,
            } => SetOf::Incomplete,
            Outcome::Cancelled => SetOf::ListingStopped,
            // Unreachable: a growing download has matches, and a glob that
            // doesn't parse has none.
            Outcome::ParseError { message: _ } => SetOf::ListingStopped,
        }
    }
}

/// How a download ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DownloadOutcome {
    Saved,
    SomeFailed,
    /// `--fail-fast` stopped it at its first failure.
    StoppedAtFailure,
    Cancelled,
}

impl DownloadOutcome {
    /// The cause of a stop comes first: it is why files are missing. A lost
    /// task is worded beside every outcome.
    pub(super) fn of(end: &RunEnd, tally: &Tally) -> Self {
        match end.cause() {
            StopCause::Cancelled => DownloadOutcome::Cancelled,
            StopCause::FailFast(_) => DownloadOutcome::StoppedAtFailure,
            StopCause::None if tally.failed == 0 && end.lost().is_empty() => DownloadOutcome::Saved,
            StopCause::None => DownloadOutcome::SomeFailed,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DownloadEnd {
    pub(crate) outcome: DownloadOutcome,
    pub(crate) set: SetOf,
    pub(crate) lost: Vec<Lost>,
}

/// Where a live download's objects come from.
enum Feed {
    /// The current query's later matches join.
    Growing(DownloadQueue),
    /// Everything it will take is queued.
    Fixed(SetOf),
}

enum State {
    Live {
        run: RunControl,
        downloads: Downloads,
        feed: Feed,
    },
    Ended(DownloadEnd),
}

/// One download.
pub struct Download {
    of: DownloadOf,
    to: PathBuf,
    /// What it takes, the prefixes it leaves out included.
    total: Matched,
    tally: Tally,
    state: State,
}

impl Download {
    /// Start what `request` says, on a run of its own.
    pub(super) fn start(
        bucket: Bucket,
        policy: ErrorPolicy,
        max_parallelism: usize,
        request: Request,
    ) -> Self {
        let Request {
            of,
            objects,
            strip,
            to,
            flatten,
            total,
            set,
            // The driver keeps them for the next sheet.
            settings: _,
        } = request;
        let run = RunControl::new(policy);
        let settings = download::Settings {
            strip,
            flatten,
            base: to.clone(),
            max_parallelism,
        };
        let (queue, downloads) = download::begin(bucket, &run, settings);
        for object in objects {
            // `RunStopped` needs pools that panicked at once; the run's end
            // says what they lost.
            let _ = queue.push(object);
        }
        let feed = match set {
            PlannedSet::Growing => Feed::Growing(queue),
            // Dropping the queue says that there are no more.
            PlannedSet::Fixed(set) => Feed::Fixed(set),
        };
        Download {
            of,
            to,
            total,
            tally: Tally::default(),
            state: State::Live {
                run,
                downloads,
                feed,
            },
        }
    }

    pub(crate) fn of(&self) -> &DownloadOf {
        &self.of
    }

    pub(crate) fn is_live(&self) -> bool {
        match &self.state {
            State::Live { .. } => true,
            State::Ended(_) => false,
        }
    }

    /// Take the current query's `batch`, if later matches join.
    pub(super) fn grow(&mut self, batch: &[PrefixResult]) {
        let State::Live {
            run: _,
            downloads: _,
            feed: Feed::Growing(queue),
        } = &self.state
        else {
            return;
        };
        for item in batch {
            match item {
                // `RunStopped` when the run has stopped and isn't yet read
                // as ended: its end says why the count is short.
                PrefixResult::Object(object) => {
                    let _ = queue.push(object.clone());
                }
                PrefixResult::Prefix(_) => {}
            }
        }
        self.total.add(batch);
    }

    /// Later matches no longer join, and what it took was `set`. Nothing
    /// for a set that is fixed already.
    pub(super) fn fix(&mut self, set: SetOf) {
        match &mut self.state {
            State::Live {
                run: _,
                downloads: _,
                feed: feed @ Feed::Growing(_),
            } => *feed = Feed::Fixed(set),
            State::Live {
                run: _,
                downloads: _,
                feed: Feed::Fixed(_),
            }
            | State::Ended(_) => {}
        }
    }

    /// Stop a live download. The files it has finished stay.
    pub(super) fn cancel(&mut self) {
        if let Some(run) = self.live_run() {
            run.cancel();
        }
        self.fix(SetOf::SoFar);
    }

    /// Count what has arrived, and end the download once its run is over.
    pub(super) fn drain(&mut self) {
        let State::Live {
            run,
            downloads,
            feed,
        } = &mut self.state
        else {
            return;
        };
        let Some(end) = downloads.drain(&mut self.tally, run) else {
            return;
        };
        let set = match feed {
            // Its run ended while the listing went on.
            Feed::Growing(_) => SetOf::SoFar,
            Feed::Fixed(set) => *set,
        };
        let outcome = DownloadOutcome::of(&end, &self.tally);
        let (_, lost) = end.into_parts();
        self.state = State::Ended(DownloadEnd { outcome, set, lost });
    }

    pub(super) fn live_run(&self) -> Option<&RunControl> {
        match &self.state {
            State::Live {
                run,
                downloads: _,
                feed: _,
            } => Some(run),
            State::Ended(_) => None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn failed(&self) -> usize {
        self.tally.failed
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn state_name(&self) -> &'static str {
        match &self.state {
            State::Live {
                feed: Feed::Growing(_),
                ..
            } => "Growing",
            State::Live {
                feed: Feed::Fixed(_),
                ..
            } => "Fixed",
            State::Ended(_) => "Ended",
        }
    }
}

/// What a history entry shows of its downloads.
#[derive(Debug, Clone, PartialEq)]
pub enum EntryDownload {
    /// Every live one, summed.
    Live {
        files: usize,
        /// Bytes written, those of unfinished files included.
        received: u64,
        total: Matched,
        /// Later matches still join one of them.
        growing: bool,
        /// Where they go, if they all go to one directory.
        to: Option<PathBuf>,
    },
    /// The newest, when none is live.
    Ended {
        files: usize,
        /// The listed size of the finished files.
        bytes: u64,
        failed: usize,
        first_error: Option<String>,
        total: Matched,
        end: DownloadEnd,
        to: PathBuf,
    },
}

/// The one summary of the downloads on an entry: those of `downloads`, in
/// start order, that are `of` what it stands for.
pub fn of_entry(downloads: &[Download], of: &DownloadOf) -> Option<EntryDownload> {
    let mut live: Option<EntryDownload> = None;
    let mut ended = None;
    for download in downloads.iter().filter(|d| d.of == *of) {
        let Download {
            of: _,
            to,
            total,
            tally,
            state,
        } = download;
        match state {
            State::Live {
                run: _,
                downloads: _,
                feed,
            } => {
                let one_grows = matches!(feed, Feed::Growing(_));
                let received = u64::try_from(tally.received).unwrap_or(u64::MAX);
                live = Some(match live.take() {
                    Some(EntryDownload::Live {
                        files,
                        received: sum,
                        total: all,
                        growing,
                        to: same,
                    }) => EntryDownload::Live {
                        files: files + tally.files,
                        received: sum.saturating_add(received),
                        total: all.plus(*total),
                        growing: growing || one_grows,
                        to: same.filter(|same| same == to),
                    },
                    Some(EntryDownload::Ended { .. }) | None => EntryDownload::Live {
                        files: tally.files,
                        received,
                        total: *total,
                        growing: one_grows,
                        to: Some(to.clone()),
                    },
                });
            }
            State::Ended(end) => ended = Some((to, total, tally, end)),
        }
    }
    live.or_else(|| {
        ended.map(|(to, total, tally, end)| EntryDownload::Ended {
            files: tally.files,
            bytes: tally.bytes,
            failed: tally.failed,
            first_error: tally.first_error.clone(),
            total: *total,
            end: end.clone(),
            to: Path::to_owned(to),
        })
    })
}
