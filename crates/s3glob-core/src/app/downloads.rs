//! The app's downloads: what each one takes, how far it is, and how it
//! ended (ARCHITECTURE.md § TUI § Downloading § A download's lifecycle).
//!
//! A [`Download`] is a run of [`crate::download`]. Only the driver changes
//! one. [`DownloadOutcome::of`] is the one decider for how it ended, and
//! [`SetOf`] says which part of the matches it covers. [`of_entry`] is the
//! one summary of a history entry's downloads, and [`news`] of all of them.

use std::path::PathBuf;

use super::driver::{Matched, Outcome, RowsState};
use super::sheet::{PlannedSet, Request};
use crate::bucket::Bucket;
use crate::download::{self, DownloadQueue, Downloads, Tally};
use crate::glob_matcher::PrefixResult;
use crate::run_control::{ErrorPolicy, Lost, RunControl, RunEnd, StopCause};
use crate::waits::Reason;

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
    /// One file: the selected row, or the one that was previewed.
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
                unfinished: _,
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
    /// S3 gave no sign of life for too long.
    NoAnswer,
    Cancelled,
}

impl DownloadOutcome {
    /// The cause of a stop comes first: it is why files are missing. A lost
    /// task is worded beside every outcome.
    pub(super) fn of(end: &RunEnd, tally: &Tally) -> Self {
        match end.cause() {
            StopCause::Cancelled => DownloadOutcome::Cancelled,
            StopCause::FailFast(_) => DownloadOutcome::StoppedAtFailure,
            StopCause::NoAnswer => DownloadOutcome::NoAnswer,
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

impl DownloadEnd {
    /// Whether a file it was to save is missing, other than by a cancel.
    pub(crate) fn failed(&self) -> bool {
        let DownloadEnd {
            outcome,
            set: _,
            lost,
        } = self;
        match outcome {
            DownloadOutcome::SomeFailed
            | DownloadOutcome::StoppedAtFailure
            | DownloadOutcome::NoAnswer => true,
            DownloadOutcome::Saved | DownloadOutcome::Cancelled => !lost.is_empty(),
        }
    }

    /// Both ends in one: the worse outcome, of the set that promises less.
    fn with(self, other: Self) -> Self {
        let DownloadEnd {
            outcome,
            set,
            mut lost,
        } = self;
        lost.extend(other.lost);
        DownloadEnd {
            outcome: std::cmp::max_by_key(outcome, other.outcome, |outcome| match outcome {
                DownloadOutcome::Saved => 0,
                DownloadOutcome::Cancelled => 1,
                DownloadOutcome::SomeFailed => 2,
                DownloadOutcome::StoppedAtFailure => 3,
                DownloadOutcome::NoAnswer => 4,
            }),
            set: std::cmp::min_by_key(set, other.set, |set| match set {
                SetOf::Incomplete => 0,
                SetOf::ListingStopped => 1,
                SetOf::SoFar => 2,
                SetOf::Row => 3,
                SetOf::Marked => 4,
                SetOf::Whole => 5,
            }),
            lost,
        }
    }
}

/// What the person has heard of a download's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Heard {
    Untold,
    /// The status line says it, and does until they leave the entry.
    Shown,
    Told,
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
        /// Why it gets nowhere, as of the last input.
        waits_for: Option<Reason>,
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
    /// `Untold` while it is live.
    heard: Heard,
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
                waits_for: None,
            },
            heard: Heard::Untold,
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
            waits_for: _,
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
                waits_for: _,
            } => *feed = Feed::Fixed(set),
            State::Live {
                run: _,
                downloads: _,
                feed: Feed::Fixed(_),
                waits_for: _,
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
            waits_for: _,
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

    /// Take from the run's record what it waits for.
    pub(super) fn ask_waits(&mut self) {
        match &mut self.state {
            State::Live {
                run,
                downloads: _,
                feed: _,
                waits_for,
            } => *waits_for = run.waits_for(),
            State::Ended(_) => {}
        }
    }

    pub(super) fn live_run(&self) -> Option<&RunControl> {
        match &self.state {
            State::Live {
                run,
                downloads: _,
                feed: _,
                waits_for: _,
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

/// What a history entry shows of its downloads, one or several summed.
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
        /// Why the oldest gets nowhere, if none of them does.
        waits_for: Option<Reason>,
    },
    /// Those that ended and are not told, summed, or the newest.
    Ended {
        files: usize,
        /// The listed size of the finished files.
        bytes: u64,
        failed: usize,
        first_error: Option<String>,
        total: Matched,
        end: DownloadEnd,
        /// Where they went, if they all went to one directory.
        to: Option<PathBuf>,
    },
}

impl EntryDownload {
    fn one(download: &Download) -> Self {
        let Download {
            of: _,
            to,
            total,
            tally,
            state,
            heard: _,
        } = download;
        match state {
            State::Live {
                run: _,
                downloads: _,
                feed,
                waits_for,
            } => EntryDownload::Live {
                files: tally.files,
                received: u64::try_from(tally.received).unwrap_or(u64::MAX),
                total: *total,
                growing: matches!(feed, Feed::Growing(_)),
                to: Some(to.clone()),
                waits_for: waits_for.clone(),
            },
            State::Ended(end) => EntryDownload::Ended {
                files: tally.files,
                bytes: tally.bytes,
                failed: tally.failed,
                first_error: tally.first_error.clone(),
                total: *total,
                end: end.clone(),
                to: Some(to.clone()),
            },
        }
    }

    /// Both in one. A live one hides one that ended.
    fn with(self, other: Self) -> Self {
        let same = |a: Option<PathBuf>, b: Option<PathBuf>| if a == b { a } else { None };
        match (self, other) {
            (
                EntryDownload::Live {
                    files,
                    received,
                    total,
                    growing,
                    to,
                    waits_for,
                },
                EntryDownload::Live {
                    files: more_files,
                    received: more_received,
                    total: more_total,
                    growing: other_grows,
                    to: other_to,
                    waits_for: other_waits,
                },
            ) => EntryDownload::Live {
                files: files + more_files,
                received: received.saturating_add(more_received),
                total: total.plus(more_total),
                growing: growing || other_grows,
                to: same(to, other_to),
                waits_for: other_waits.and(waits_for),
            },
            (
                EntryDownload::Ended {
                    files,
                    bytes,
                    failed,
                    first_error,
                    total,
                    end,
                    to,
                },
                EntryDownload::Ended {
                    files: more_files,
                    bytes: more_bytes,
                    failed: more_failed,
                    first_error: other_error,
                    total: more_total,
                    end: other_end,
                    to: other_to,
                },
            ) => EntryDownload::Ended {
                files: files + more_files,
                bytes: bytes.saturating_add(more_bytes),
                failed: failed + more_failed,
                first_error: first_error.or(other_error),
                total: total.plus(more_total),
                end: end.with(other_end),
                to: same(to, other_to),
            },
            (live @ EntryDownload::Live { .. }, EntryDownload::Ended { .. })
            | (EntryDownload::Ended { .. }, live @ EntryDownload::Live { .. }) => live,
        }
    }
}

/// The one summary of the downloads on an entry: those of `downloads`, in
/// start order, that are `of` what it stands for. The live ones; else those
/// that ended and are not told; else the newest.
pub fn of_entry(downloads: &[Download], of: &DownloadOf) -> Option<EntryDownload> {
    let of_it = |download: &&Download| download.of == *of;
    let sum = |shown: fn(&Download) -> bool| {
        let shown = downloads
            .iter()
            .filter(of_it)
            .filter(|download| shown(download));
        shown.map(EntryDownload::one).reduce(EntryDownload::with)
    };
    sum(Download::is_live)
        .or_else(|| sum(|download| download.heard != Heard::Told))
        .or_else(|| downloads.iter().rfind(of_it).map(EntryDownload::one))
}

/// Rows D16 and D17, the one decider for what the person has heard of: `at` is
/// the entry that they are at, and `followed` the one that the status line is
/// about, which is `at` or none.
pub(super) fn hear(
    downloads: &mut [Download],
    at: Option<&DownloadOf>,
    followed: Option<&DownloadOf>,
) {
    let hidden = downloads
        .iter()
        .any(|download| download.is_live() && Some(&download.of) == at);
    for download in downloads.iter_mut().filter(|download| !download.is_live()) {
        let of = Some(&download.of);
        let reads_on = of == at && !hidden;
        download.heard = match download.heard {
            Heard::Untold if reads_on && of == followed => Heard::Shown,
            Heard::Shown if !reads_on => Heard::Told,
            heard @ (Heard::Untold | Heard::Shown | Heard::Told) => heard,
        };
    }
}

/// What there is to say of the downloads to a person who looks elsewhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum News {
    /// Every live one, summed.
    Live {
        files: usize,
        total: Matched,
        /// Later matches still join one of them.
        growing: bool,
    },
    /// All of those that ended and are not told, each file saved.
    Saved { files: usize },
    /// Those, when a file of theirs isn't there.
    NotSaved { missing: usize, total: Matched },
}

/// The one decider for the news of `downloads`, a failure first. One that the
/// person cancelled is none.
pub(crate) fn news(downloads: &[Download]) -> Option<News> {
    let mut live = None;
    let mut ended = None;
    for download in downloads {
        let Download {
            of: _,
            to: _,
            total,
            tally,
            state,
            heard,
        } = download;
        match state {
            State::Live {
                run: _,
                downloads: _,
                feed,
                waits_for: _,
            } => {
                let (files, all, growing) = live.unwrap_or_default();
                let one_grows = matches!(feed, Feed::Growing(_));
                live = Some((files + tally.files, total.plus(all), growing || one_grows));
            }
            State::Ended(end)
                if *heard != Heard::Told
                    && (end.failed() || end.outcome == DownloadOutcome::Saved) =>
            {
                let (files, all, failed) = ended.unwrap_or_default();
                ended = Some((files + tally.files, total.plus(all), failed || end.failed()));
            }
            State::Ended(_) => {}
        }
    }
    match (ended, live) {
        (Some((files, total, true)), _) => Some(News::NotSaved {
            missing: total.objects.saturating_sub(files),
            total,
        }),
        (_, Some((files, total, growing))) => Some(News::Live {
            files,
            total,
            growing,
        }),
        (Some((files, _, false)), None) => Some(News::Saved { files }),
        (None, None) => None,
    }
}
