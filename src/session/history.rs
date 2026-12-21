//! The session's record of the globs it has run (ARCHITECTURE.md § TUI §
//! History).
//!
//! An entry is a glob; each query of it is a run, and the entry shows its
//! latest run. The only mutators are [`History::begin`], which starts a
//! run, [`History::keep`], which marks an entry so that it never folds, and
//! the [`Recorder`] `begin` returns, whose every write is dropped when the
//! entry's latest run is another or the entry is gone. Every run's end
//! folds away the empty entries a later run has settled past
//! ([`History::fold`]). [`HistoryEntry`] is the boundary type every surface
//! reads: plain values, no shared handle.

use std::cmp::Reverse;
use std::sync::Arc;

use parking_lot::Mutex;

use super::{CoverageReport, ListedAt, RunOutcome};

/// An entry's identity: stable across its runs, never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct EntryId(u64);

/// One run of an entry. Ids rise in the order runs start, so the newest
/// run has the largest id; that is the history's order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RunId(u64);

/// The state of an entry's latest run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunState {
    Listing,
    Complete,
    /// The run stopped partway; re-issuing it resumes from the cache.
    Incomplete(Partial),
}

/// Why a run stopped partway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Partial {
    Cancelled,
    Failed,
}

impl RunState {
    /// The one decider for whether a run is incomplete, and the only
    /// producer of an ended run's state.
    pub(super) fn of(outcome: &RunOutcome) -> Self {
        match outcome {
            RunOutcome::Completed => RunState::Complete,
            RunOutcome::Cancelled => RunState::Incomplete(Partial::Cancelled),
            RunOutcome::Incomplete {
                messages: _,
                lost: _,
            } => RunState::Incomplete(Partial::Failed),
        }
    }
}

/// Task 007's per-entry annotation. Its meaning is not decided yet, so it
/// has no variants and every entry's is `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Annotation {}

/// One entry as of a [`super::Session::history`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HistoryEntry {
    id: EntryId,
    glob: String,
    state: RunState,
    matches: usize,
    listed_at: Option<ListedAt>,
    annotation: Option<Annotation>,
}

impl HistoryEntry {
    pub(crate) fn id(&self) -> EntryId {
        self.id
    }

    /// The glob as given to `query_glob`.
    pub(crate) fn glob(&self) -> &str {
        &self.glob
    }

    pub(crate) fn state(&self) -> RunState {
        self.state
    }

    /// The matches the latest run's `next()` returned.
    pub(crate) fn matches(&self) -> usize {
        self.matches
    }

    /// The oldest listing the latest run read, set when it ended; `None`
    /// while it lists, or if it read nothing.
    pub(crate) fn listed_at(&self) -> Option<ListedAt> {
        self.listed_at
    }

    pub(crate) fn annotation(&self) -> Option<Annotation> {
        self.annotation
    }

    /// An entry built without a session, for wording tests: the only
    /// constructor outside `History`.
    #[cfg(test)]
    pub(crate) fn for_test(
        glob: &str,
        state: RunState,
        matches: usize,
        listed_at: Option<ListedAt>,
    ) -> Self {
        HistoryEntry {
            id: EntryId(u64::MAX),
            glob: glob.to_owned(),
            state,
            matches,
            listed_at,
            annotation: None,
        }
    }
}

/// The stored form of an entry: its latest run's id beside what is shown.
struct Entry {
    shown: HistoryEntry,
    run: RunId,
    /// Some run of this entry has added a match. Every re-run resets
    /// `matches` to 0 (`begin`), so this is what keeps an entry that has shown results from
    /// counting as empty when its re-run is cancelled.
    ever_matched: bool,
    /// Asked to be kept ([`History::keep`]), whatever its runs do.
    kept: bool,
}

impl Entry {
    /// The latest run has ended.
    fn settled(&self) -> bool {
        self.shown.state != RunState::Listing
    }

    /// Settled with nothing to show for it: typing noise the fold removes.
    fn empty(&self) -> bool {
        !self.kept
            && self.shown.matches == 0
            && match self.shown.state {
                RunState::Listing => false,
                RunState::Complete => true,
                RunState::Incomplete(Partial::Cancelled) => !self.ever_matched,
                // An error the user may want to re-issue with `r`.
                RunState::Incomplete(Partial::Failed) => false,
            }
    }
}

/// Every glob the session has run, less the empty ones folded away. Not
/// bounded by size, like the cache it describes.
#[derive(Default)]
pub(crate) struct History {
    /// Private, so `fold`'s `retain` is the one removal.
    entries: Vec<Entry>,
    next_entry: u64,
    next_run: u64,
    /// Turns off the `RunId` check, for the oracle's negative control.
    #[cfg(test)]
    skip_run_check: bool,
    /// Turns off `fold`, for the oracle's negative control.
    #[cfg(test)]
    skip_fold: bool,
}

impl History {
    /// Start a run of `glob`: a new entry, or the existing one with its run
    /// replaced, either way the newest. Called under the session's
    /// `queries` lock; the lock order is `queries`, then `history`.
    pub(super) fn begin(
        history: &Arc<Mutex<History>>,
        glob: &str,
        report: &CoverageReport,
    ) -> Recorder {
        let mut h = history.lock();
        let run = RunId(h.next_run);
        h.next_run += 1;
        let id = match h.entries.iter_mut().find(|e| e.shown.glob == glob) {
            Some(entry) => {
                entry.run = run;
                entry.shown.state = RunState::Listing;
                entry.shown.matches = 0;
                entry.shown.listed_at = None;
                entry.shown.id
            }
            None => {
                let id = EntryId(h.next_entry);
                h.next_entry += 1;
                h.entries.push(Entry {
                    shown: HistoryEntry {
                        id,
                        glob: glob.to_owned(),
                        state: RunState::Listing,
                        matches: 0,
                        listed_at: None,
                        annotation: None,
                    },
                    run,
                    ever_matched: false,
                    kept: false,
                });
                id
            }
        };
        Recorder {
            history: Arc::clone(history),
            entry: id,
            run,
            report: report.clone(),
            ended: false,
        }
    }

    /// Mark the entry of `glob` as kept, for good, and return its id;
    /// `None` when there is no such entry. It settles nothing, and marking
    /// an entry can't make another removable, so it doesn't fold.
    pub(super) fn keep(&mut self, glob: &str) -> Option<EntryId> {
        let entry = self.entries.iter_mut().find(|e| e.shown.glob == glob)?;
        entry.kept = true;
        Some(entry.shown.id)
    }

    /// The entries, newest run first.
    pub(super) fn snapshot(&self) -> Vec<HistoryEntry> {
        let mut entries: Vec<&Entry> = self.entries.iter().collect();
        entries.sort_by_key(|e| Reverse(e.run));
        entries.into_iter().map(|e| e.shown.clone()).collect()
    }

    #[cfg(test)]
    pub(super) fn skip_run_check(&mut self) {
        self.skip_run_check = true;
    }

    #[cfg(test)]
    pub(super) fn skip_fold(&mut self) {
        self.skip_fold = true;
    }

    /// The entry `run` may write: its entry, when `run` is still the
    /// entry's latest. The one `RunId` check every recorder write goes
    /// through. An entry `fold` removed is not found, so its older runs'
    /// writes are dropped too.
    fn latest(&mut self, entry: EntryId, run: RunId) -> Option<&mut Entry> {
        #[cfg(test)]
        let skip = self.skip_run_check;
        #[cfg(not(test))]
        let skip = false;
        self.entries
            .iter_mut()
            .find(|e| e.shown.id == entry)
            .filter(|e| skip || e.run == run)
    }

    /// Remove every empty entry whose run is older than the newest settled
    /// run (invariant F, ARCHITECTURE.md § TUI § History, *Folding empty
    /// entries*). The one decider and the only removal; idempotent.
    ///
    /// Measured against the newest settled run of any entry, the entry that
    /// just ended included, not against the run that just ended: an older
    /// empty run can end after a newer one settled, and must then remove
    /// itself.
    fn fold(&mut self) {
        #[cfg(test)]
        if self.skip_fold {
            return;
        }
        let Some(newest_settled) = self
            .entries
            .iter()
            .filter(|e| e.settled())
            .map(|e| e.run)
            .max()
        else {
            return;
        };
        self.entries
            .retain(|e| !(e.empty() && e.run < newest_settled));
    }
}

/// One run's writes to its entry. Dropped before [`Recorder::end`], it
/// records the run as cancelled: dropping a query's handle cancels it.
pub(super) struct Recorder {
    history: Arc<Mutex<History>>,
    entry: EntryId,
    run: RunId,
    /// The run's report, read once, when the run ends.
    report: CoverageReport,
    ended: bool,
}

impl Recorder {
    /// The run's `next()` returned `n` matches.
    pub(super) fn add(&self, n: usize) {
        if let Some(entry) = self.history.lock().latest(self.entry, self.run) {
            entry.shown.matches += n;
            entry.ever_matched |= n > 0;
        }
    }

    /// The run ended with `outcome`.
    pub(super) fn end(mut self, outcome: &RunOutcome) {
        self.record_end(RunState::of(outcome));
        self.ended = true;
    }

    /// Write the run's end, then fold under the same lock, so no
    /// `history()` snapshot sees an entry the fold should have removed.
    /// The fold runs even when the write is dropped: it is idempotent.
    fn record_end(&self, state: RunState) {
        let listed_at = self.report.oldest_listed_at();
        let mut history = self.history.lock();
        if let Some(entry) = history.latest(self.entry, self.run) {
            entry.shown.state = state;
            entry.shown.listed_at = listed_at;
        }
        history.fold();
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        if !self.ended {
            self.record_end(RunState::of(&RunOutcome::Cancelled));
        }
    }
}
