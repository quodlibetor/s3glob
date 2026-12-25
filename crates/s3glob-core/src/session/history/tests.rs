//! The history across runs, on [`History`] alone: rows H12 to H14 of
//! ARCHITECTURE.md § TUI § History.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

use proptest::prelude::*;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::*;

/// The globs a case runs, and the ones the past queries have.
const GLOBS: usize = 4;

/// What a step does. A run is named by its place among the runs still open,
/// so every step of a shrunk case still means something.
#[derive(Debug, Clone)]
enum Do {
    Begin(usize),
    Add(prop::sample::Index, usize),
    End(prop::sample::Index, EndAs),
    Keep(usize),
    /// Once: what the log held at the start.
    Adopt,
}

#[derive(Debug, Clone, Copy)]
enum EndAs {
    Completed,
    Cancelled,
    Failed,
    Dropped,
}

fn a_step() -> impl Strategy<Value = Do> {
    let end = prop_oneof![
        Just(EndAs::Completed),
        Just(EndAs::Cancelled),
        Just(EndAs::Failed),
        Just(EndAs::Dropped),
    ];
    prop_oneof![
        4 => (0..GLOBS).prop_map(Do::Begin),
        4 => (any::<prop::sample::Index>(), 0..3usize).prop_map(|(run, n)| Do::Add(run, n)),
        3 => (any::<prop::sample::Index>(), end).prop_map(|(run, end)| Do::End(run, end)),
        1 => (0..GLOBS).prop_map(Do::Keep),
        1 => Just(Do::Adopt),
    ]
}

/// It reads what the case last set.
struct StepClock(AtomicU64);

impl Clock for StepClock {
    fn now(&self) -> ListedAt {
        at(self.0.load(Ordering::SeqCst))
    }
}

fn at(secs: u64) -> ListedAt {
    ListedAt(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
}

/// A query, as far as a line and an entry both tell it.
type Told = (String, usize, Ended, RanAt);

fn told(past: &Past) -> Told {
    let Past {
        glob,
        matches,
        ended,
        ran_at,
    } = past;
    (glob.clone(), *matches, *ended, *ran_at)
}

/// The history a case should show and log, from what the case did.
#[derive(Default)]
struct Model {
    /// By glob.
    entries: BTreeMap<String, ModelEntry>,
    logged: Vec<Told>,
    /// Every glob whose entry a run of this app added a match to.
    matched: BTreeSet<String>,
    next: usize,
}

struct ModelEntry {
    place: Place,
    /// An earlier app's has its `Told`.
    state: RunState,
    matches: usize,
    ever_matched: bool,
    kept: bool,
}

/// Where an entry is: below is first. Of the past ones a later line is
/// higher, and all of them are below what has run here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    Past(Reverse<usize>),
    Run(usize),
}

const CANCELLED: Ended = Ended::Incomplete(Partial::Cancelled);

impl Model {
    fn begin(&mut self, glob: &str, now: RanAt) -> usize {
        let run = self.next;
        self.next += 1;
        let old = self.entries.remove(glob);
        if let Some(old) = &old
            && old.state == RunState::Listing
            && old.matches > 0
        {
            self.logged
                .push((glob.to_owned(), old.matches, CANCELLED, now));
        }
        let entry = ModelEntry {
            place: Place::Run(run),
            state: RunState::Listing,
            matches: 0,
            ever_matched: old.as_ref().is_some_and(|e| e.ever_matched),
            kept: old.is_some_and(|e| e.kept),
        };
        self.entries.insert(glob.to_owned(), entry);
        run
    }

    fn latest(&mut self, glob: &str, run: usize) -> Option<&mut ModelEntry> {
        self.entries
            .get_mut(glob)
            .filter(|e| e.place == Place::Run(run))
    }

    fn add(&mut self, glob: &str, run: usize, n: usize) {
        if let Some(entry) = self.latest(glob, run)
            && n > 0
        {
            entry.matches += n;
            entry.ever_matched = true;
            self.matched.insert(glob.to_owned());
        }
    }

    fn end(&mut self, glob: &str, run: usize, end: EndAs, now: RanAt) {
        let (state, ended) = match end {
            EndAs::Completed => (RunState::Complete, Ended::Complete),
            EndAs::Cancelled | EndAs::Dropped => {
                (RunState::Incomplete(Partial::Cancelled), CANCELLED)
            }
            EndAs::Failed => (
                RunState::Incomplete(Partial::Failed),
                Ended::Incomplete(Partial::Failed),
            ),
        };
        if let Some(entry) = self.latest(glob, run) {
            entry.state = state;
            let matches = entry.matches;
            if matches > 0 {
                self.logged.push((glob.to_owned(), matches, ended, now));
            }
        }
        let over = |e: &ModelEntry| {
            matches!(e.state, RunState::Complete | RunState::Incomplete(_)).then_some(e.place)
        };
        let newest = self.entries.values().filter_map(over).max();
        self.entries.retain(|_, e| {
            let nothing = match e.state {
                RunState::Complete => true,
                RunState::Incomplete(Partial::Cancelled) => !e.ever_matched,
                RunState::Incomplete(Partial::Failed)
                | RunState::Listing
                | RunState::Past { .. } => false,
            };
            e.kept || e.matches > 0 || !nothing || Some(e.place) >= newest
        });
    }

    fn adopt(&mut self, past: &[Past]) {
        for (i, past) in past.iter().enumerate() {
            let (glob, matches, ended, ran_at) = told(past);
            let entry = self.entries.entry(glob).or_insert(ModelEntry {
                place: Place::Past(Reverse(i)),
                state: RunState::Past { ended, ran_at },
                matches,
                ever_matched: true,
                kept: false,
            });
            entry.ever_matched = true;
        }
    }

    fn close(&mut self, now: RanAt) {
        let mut listing: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, e)| e.state == RunState::Listing && e.matches > 0)
            .collect();
        listing.sort_by_key(|(_, e)| e.place);
        for (glob, entry) in listing {
            self.logged
                .push((glob.clone(), entry.matches, CANCELLED, now));
        }
    }

    fn shown(&self) -> Vec<(String, RunState, usize)> {
        let mut entries: Vec<_> = self.entries.iter().collect();
        entries.sort_by_key(|(_, e)| Reverse(e.place));
        entries
            .into_iter()
            .map(|(glob, e)| (glob.clone(), e.state, e.matches))
            .collect()
    }
}

fn shown(history: &History) -> Vec<(String, RunState, usize)> {
    history
        .snapshot()
        .iter()
        .map(|e| (e.glob.clone(), e.state, e.matches))
        .collect()
}

fn glob(i: usize) -> String {
    format!("g{i}/*")
}

/// The last line of each glob, the newest first.
fn newest(lines: &[Past]) -> Vec<Past> {
    let mut seen = BTreeSet::new();
    let last = lines.iter().rev().filter(|line| seen.insert(&line.glob));
    last.cloned().collect()
}

fn drain(queue: &mut UnboundedReceiver<Past>, into: &mut Vec<Past>) {
    while let Ok(past) = queue.try_recv() {
        into.push(past);
    }
}

fn a_restart(before: &[usize], steps: &[Do]) -> Result<(), TestCaseError> {
    let clock = Arc::new(StepClock(AtomicU64::new(100)));
    let past: Vec<Past> = before
        .iter()
        .enumerate()
        .map(|(i, g)| Past {
            // One is of a glob that is never run here.
            glob: glob(*g),
            matches: i + 1,
            ended: if i % 2 == 0 {
                Ended::Complete
            } else {
                CANCELLED
            },
            ran_at: RanAt::from_clock(at(i as u64)),
        })
        .collect();
    let past = newest(&past);
    let history = Arc::new(Mutex::new(History::default()));
    let (queue, mut queued) = unbounded_channel();
    history.lock().log_to(Log {
        queue,
        clock: Arc::clone(&clock) as Arc<dyn Clock>,
    });
    let mut model = Model::default();
    let mut lines = Vec::new();
    let mut open: Vec<(String, usize, Recorder)> = Vec::new();
    let mut adopted = false;
    for (i, step) in steps.iter().enumerate() {
        clock.0.store(200 + i as u64, Ordering::SeqCst);
        let now = RanAt::from_clock(clock.now());
        match step {
            Do::Begin(g) => {
                let glob = glob(*g);
                let recorder = History::begin(&history, &glob, &CoverageReport::default());
                let run = model.begin(&glob, now);
                open.push((glob, run, recorder));
            }
            Do::Add(run, n) if !open.is_empty() => {
                let (glob, run, recorder) = run.get(&open);
                recorder.add(*n);
                model.add(glob, *run, *n);
            }
            Do::End(run, end) if !open.is_empty() => {
                let (glob, run, recorder) = open.remove(run.index(open.len()));
                match end {
                    EndAs::Completed => recorder.end(&RunOutcome::Completed),
                    EndAs::Cancelled => recorder.end(&RunOutcome::Cancelled),
                    EndAs::Failed => recorder.end(&RunOutcome::Incomplete {
                        messages: Vec::new(),
                        lost: Vec::new(),
                        unfinished: None,
                    }),
                    EndAs::Dropped => drop(recorder),
                }
                model.end(&glob, run, *end, now);
            }
            Do::Keep(g) => {
                history.lock().keep(&glob(*g));
                if let Some(entry) = model.entries.get_mut(&glob(*g)) {
                    entry.kept = true;
                }
            }
            Do::Adopt if !adopted => {
                adopted = true;
                history.lock().adopt(past.clone());
                model.adopt(&past);
            }
            Do::Add(..) | Do::End(..) | Do::Adopt => {}
        }
        drain(&mut queued, &mut lines);
        prop_assert_eq!(shown(&history.lock()), model.shown(), "step {}", i);
        let sent: Vec<Told> = lines.iter().map(told).collect();
        prop_assert_eq!(&sent, &model.logged, "step {}", i);
    }

    let before_close = shown(&history.lock());
    history.lock().close();
    model.close(RanAt::from_clock(clock.now()));
    history.lock().close();
    prop_assert_eq!(shown(&history.lock()), before_close);
    // What ends after the close says nothing more.
    drop(open);
    drain(&mut queued, &mut lines);
    prop_assert!(queued.is_closed());
    let sent: Vec<Told> = lines.iter().map(told).collect();
    prop_assert_eq!(&sent, &model.logged);
    let logged: BTreeSet<String> = lines.iter().map(|line| line.glob.clone()).collect();
    prop_assert_eq!(logged, model.matched);

    let mut next = History::default();
    let left = newest(&lines);
    next.adopt(left.clone());
    let want: Vec<_> = left
        .into_iter()
        .map(|p| {
            let (ended, ran_at) = (p.ended, p.ran_at);
            (p.glob, RunState::Past { ended, ran_at }, p.matches)
        })
        .collect();
    prop_assert_eq!(shown(&next), want);
    let ids: BTreeSet<EntryId> = next.snapshot().iter().map(HistoryEntry::id).collect();
    prop_assert_eq!(ids.len(), next.entries.len());
    Ok(())
}

proptest! {
    #![proptest_config(crate::proptest_support::config(512))]

    /// After every step the history shows and logs what a model of it does,
    /// and the next app shows what was logged. Each glob that matched
    /// something here is in the log once the history is closed, and no other.
    #[test]
    fn prop_a_restart_shows_what_was_logged(
        before in prop::collection::vec(0..=GLOBS, 0..6),
        steps in prop::collection::vec(a_step(), 1..40),
    ) {
        a_restart(&before, &steps)?;
    }
}
