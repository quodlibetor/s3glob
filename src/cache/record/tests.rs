//! `record_event_table`: one case per row of ARCHITECTURE.md's event
//! table, driving `apply` directly.

use std::time::{Duration, SystemTime};

use assert2::check;

use super::*;

fn at(secs: u64) -> ListedAt {
    ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
}

fn object(key: &str) -> Entry {
    Entry::Object(S3Object {
        key: key.to_owned(),
        size: 0,
        last_modified: aws_sdk_s3::primitives::DateTime::from_secs(0),
        etag: None,
        storage_class: None,
        checksum_algorithms: None,
        restore_status: None,
    })
}

fn recursive() -> RecordKey {
    RecordKey::new("a/", None)
}

/// The record a case starts from, keyed `a/` (or `a/` with `/`).
#[derive(Debug, Clone, Copy)]
enum Init {
    Absent,
    Open,
    OpenStartAfter,
    Stopped,
}

const START_GENERATION: u64 = 7;

fn records_with(key: &RecordKey, init: Init) -> Arc<Mutex<Records>> {
    let mut records = Records::new(None);
    let state = match init {
        Init::Absent => None,
        Init::Open => Some(RecordState::Open(Resume::Token("t1".to_owned()))),
        Init::OpenStartAfter => Some(RecordState::Open(Resume::StartAfter)),
        Init::Stopped => Some(RecordState::Stopped),
    };
    if let Some(state) = state {
        records.listings.insert(
            key.clone(),
            ListingRecord {
                pages: vec![StoredPage {
                    entries: vec![object("a/1"), object("a/2")].into(),
                    listed_at: at(1),
                    full: true,
                }],
                state,
                generation: START_GENERATION,
            },
        );
        records.next_generation = START_GENERATION;
    }
    Arc::new(Mutex::new(records))
}

/// A lease as `plan` would have built it, already holding the key.
fn lease(home: &Arc<Mutex<Records>>, key: &RecordKey, kind: LeaseKind, seen: bool) -> Lease {
    let mut records = home.lock();
    let generation = records.listings.get(key).map(|r| r.generation);
    records.held.insert(key.clone());
    Lease {
        key: key.clone(),
        kind,
        seen,
        generation,
        home: Arc::downgrade(home),
        armed: true,
    }
}

#[derive(Debug, Clone, Copy)]
enum Ev {
    /// A page holding `a/3`, with this end.
    More,
    Done,
    Stuck,
    /// A truncated page holding only `a/1`: it reaches no further than `f`.
    ShortMore,
    /// A page whose entry does not come after `f`.
    OutOfOrder,
    Failed,
}

fn event(ev: Ev) -> ListingEvent {
    let page = |end, key: &str| {
        ListingEvent::Page(NewPage {
            end,
            entries: vec![object(key)],
            listed_at: at(5),
            full: true,
        })
    };
    match ev {
        Ev::More => page(PageEnd::More("t2".to_owned()), "a/3"),
        Ev::Done => page(PageEnd::Done, "a/3"),
        Ev::Stuck => page(PageEnd::Stuck, "a/3"),
        Ev::ShortMore => page(PageEnd::More("t2".to_owned()), "a/1"),
        Ev::OutOfOrder => page(PageEnd::More("t2".to_owned()), "a/0"),
        Ev::Failed => ListingEvent::Failed,
    }
}

/// The record after the event: state, how many pages, and its last entry.
#[derive(Debug, PartialEq)]
enum After {
    Absent,
    Record {
        state: RecordState,
        pages: usize,
        last: &'static str,
        replaced: bool,
    },
}

fn open(token: &str) -> RecordState {
    RecordState::Open(Resume::Token(token.to_owned()))
}

struct Row {
    row: &'static str,
    key: RecordKey,
    kind: LeaseKind,
    seen: bool,
    init: Init,
    ev: Ev,
    after: After,
    reason: Option<Recording>,
    lease_back: bool,
}

fn record(state: RecordState, pages: usize, last: &'static str, replaced: bool) -> After {
    After::Record {
        state,
        pages,
        last,
        replaced,
    }
}

fn rows() -> Vec<Row> {
    use LeaseKind::{Fresh, Resumed, Single};
    use Recording::{NoPage, NotNewer, OrderViolation, Recorded};
    let r = recursive;
    let row = |row, kind, seen, init, ev, after, reason, lease_back| Row {
        row,
        key: r(),
        kind,
        seen,
        init,
        ev,
        after,
        reason: Some(reason),
        lease_back,
    };
    let unchanged_open = || record(open("t1"), 1, "a/2", false);
    let unchanged_stopped = || record(RecordState::Stopped, 1, "a/2", false);
    vec![
        row(
            "1",
            Fresh,
            false,
            Init::Absent,
            Ev::More,
            record(open("t2"), 1, "a/3", true),
            Recorded,
            true,
        ),
        row(
            "2",
            Fresh,
            false,
            Init::Absent,
            Ev::Done,
            record(RecordState::Exhausted, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "3",
            Fresh,
            false,
            Init::Absent,
            Ev::Stuck,
            record(RecordState::Stopped, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "4",
            Fresh,
            false,
            Init::Absent,
            Ev::Failed,
            After::Absent,
            NoPage,
            false,
        ),
        row(
            "5",
            Fresh,
            false,
            Init::Stopped,
            Ev::More,
            record(open("t2"), 1, "a/3", true),
            Recorded,
            true,
        ),
        row(
            "6",
            Fresh,
            false,
            Init::Stopped,
            Ev::Done,
            record(RecordState::Exhausted, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "7",
            Fresh,
            false,
            Init::Stopped,
            Ev::Stuck,
            record(RecordState::Stopped, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "8",
            Fresh,
            false,
            Init::Stopped,
            Ev::Failed,
            unchanged_stopped(),
            NoPage,
            false,
        ),
        row(
            "9",
            Fresh,
            true,
            Init::Open,
            Ev::More,
            record(open("t2"), 2, "a/3", false),
            Recorded,
            true,
        ),
        row(
            "10",
            Fresh,
            true,
            Init::Open,
            Ev::Done,
            record(RecordState::Exhausted, 2, "a/3", false),
            Recorded,
            false,
        ),
        row(
            "11",
            Fresh,
            true,
            Init::Open,
            Ev::Stuck,
            record(RecordState::Stopped, 2, "a/3", false),
            Recorded,
            false,
        ),
        row(
            "12",
            Resumed(Via::Token),
            true,
            Init::Open,
            Ev::Failed,
            unchanged_open(),
            Recorded,
            false,
        ),
        // Row 12a has no case: `apply` consumes the lease on `Stuck` and
        // hands none back, so no event can follow it (see row 11's
        // `lease_back: false`).
        row(
            "13",
            Resumed(Via::Token),
            false,
            Init::Open,
            Ev::More,
            record(open("t2"), 2, "a/3", false),
            Recorded,
            true,
        ),
        row(
            "14",
            Resumed(Via::StartAfter),
            false,
            Init::OpenStartAfter,
            Ev::Done,
            record(RecordState::Exhausted, 2, "a/3", false),
            Recorded,
            false,
        ),
        row(
            "15",
            Resumed(Via::Token),
            false,
            Init::Open,
            Ev::Stuck,
            record(RecordState::Stopped, 2, "a/3", false),
            Recorded,
            false,
        ),
        row(
            "16 (recursive)",
            Resumed(Via::Token),
            false,
            Init::Open,
            Ev::Failed,
            record(RecordState::Open(Resume::StartAfter), 1, "a/2", false),
            NoPage,
            false,
        ),
        Row {
            key: RecordKey::new("a/", Some("/")),
            ..row(
                "16 (delimited)",
                Resumed(Via::Token),
                false,
                Init::Open,
                Ev::Failed,
                unchanged_stopped(),
                NoPage,
                false,
            )
        },
        row(
            "17",
            Resumed(Via::StartAfter),
            false,
            Init::OpenStartAfter,
            Ev::Failed,
            record(RecordState::Open(Resume::StartAfter), 1, "a/2", false),
            NoPage,
            false,
        ),
        row(
            "18",
            Single,
            false,
            Init::Absent,
            Ev::Done,
            record(RecordState::Exhausted, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "19",
            Single,
            false,
            Init::Absent,
            Ev::More,
            record(RecordState::Stopped, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "20",
            Single,
            false,
            Init::Stopped,
            Ev::Done,
            record(RecordState::Exhausted, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "21",
            Single,
            false,
            Init::Stopped,
            Ev::More,
            record(RecordState::Stopped, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "22",
            Single,
            false,
            Init::Stopped,
            Ev::ShortMore,
            unchanged_stopped(),
            NotNewer,
            false,
        ),
        row(
            "23",
            Single,
            false,
            Init::Open,
            Ev::Done,
            record(RecordState::Exhausted, 1, "a/3", true),
            Recorded,
            false,
        ),
        row(
            "24",
            Single,
            false,
            Init::Open,
            Ev::More,
            unchanged_open(),
            NotNewer,
            false,
        ),
        row(
            "25",
            Single,
            false,
            Init::Stopped,
            Ev::Failed,
            unchanged_stopped(),
            NoPage,
            false,
        ),
        row(
            "26",
            Resumed(Via::Token),
            false,
            Init::Open,
            Ev::OutOfOrder,
            After::Absent,
            OrderViolation,
            false,
        ),
    ]
}

fn after(records: &Records, key: &RecordKey) -> After {
    match records.listings.get(key) {
        None => After::Absent,
        Some(r) => After::Record {
            state: r.state.clone(),
            pages: r.pages.len(),
            last: match r.last() {
                Some("a/1") => "a/1",
                Some("a/2") => "a/2",
                Some("a/3") => "a/3",
                other => panic!("unexpected last entry {other:?}"),
            },
            replaced: r.generation != START_GENERATION,
        },
    }
}

#[test]
fn record_event_table() {
    let rows = rows();
    assert!(!rows.is_empty());
    // Every row is checked, and every mismatch reported at once, so one
    // run attributes several broken rows.
    let mut wrong = Vec::new();
    for case in rows {
        let Row {
            row,
            key,
            kind,
            seen,
            init,
            ev,
            after: want,
            reason,
            lease_back,
        } = case;
        let home = records_with(&key, init);
        let lease = lease(&home, &key, kind, seen);
        let applied = apply(
            &mut home.lock(),
            Event::Listing {
                lease,
                event: event(ev),
            },
        );
        let violated = reason == Some(Recording::OrderViolation);
        let (got, held, pass_through) = {
            let records = home.lock();
            (
                after(&records, &key),
                records.held.contains(&key),
                records.pass_through().is_some(),
            )
        };
        let mut mismatch = |what: &str, ok: bool| {
            if !ok {
                wrong.push(format!("row {row}: {what}"));
            }
        };
        mismatch(&format!("record {got:?}, want {want:?}"), got == want);
        mismatch(
            &format!("reason {:?}, want {reason:?}", applied.reason),
            applied.reason == reason,
        );
        mismatch("lease handed back", applied.lease.is_some() == lease_back);
        mismatch("key still held", held == lease_back);
        mismatch("order violation", applied.violation.is_some() == violated);
        mismatch("pass-through", pass_through == violated);
        // A lease handed back keeps the lineage writing under its own
        // generation, and releases its key when dropped.
        if let Some(lease) = applied.lease {
            let generation = home.lock().listings.get(&key).map(|r| r.generation);
            mismatch("lease generation", lease.generation == generation);
            drop(lease);
            mismatch("released on drop", !home.lock().held.contains(&key));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Row 27: a lease whose generation differs from the record's can't be
/// built, because leases are exclusive; `apply` refuses one in a debug
/// build.
#[test]
#[should_panic(expected = "row 27")]
fn record_event_table_row_27_stale_lease_is_refused() {
    let key = recursive();
    let home = records_with(&key, Init::Open);
    let mut lease = lease(&home, &key, LeaseKind::Resumed(Via::Token), false);
    lease.generation = Some(START_GENERATION + 1);
    let _ = apply(
        &mut home.lock(),
        Event::Listing {
            lease,
            event: event(Ev::More),
        },
    );
}

/// Row 29: once the cache passes through, a lease taken before the switch
/// writes nothing, keeps its entry's reason, and keeps listing.
#[test]
fn record_event_table_row_29_pass_through_writes_nothing() {
    let key = recursive();
    let home = records_with(&key, Init::Absent);
    let lease = lease(&home, &key, LeaseKind::Fresh, false);
    home.lock().mode = Mode::PassThrough(PassThroughReason::OrderViolation);
    let applied = apply(
        &mut home.lock(),
        Event::Listing {
            lease,
            event: event(Ev::More),
        },
    );
    check!(applied.reason == None);
    check!(applied.lease.is_some());
    check!(home.lock().listings.is_empty());
    // A head answered after the switch takes the switch's reason.
    let head = apply(
        &mut home.lock(),
        Event::Head {
            key: "a/1".to_owned(),
            event: HeadEvent::Answered(None),
            listed_at: at(5),
        },
    );
    check!(head.reason == Some(Recording::OrderViolation));
    check!(home.lock().heads.is_empty());
}

/// Rows 30 and 31: the head with the later request wins; a failed head
/// changes nothing.
#[test]
fn record_event_table_rows_30_31_heads() {
    let home = Arc::new(Mutex::new(Records::new(None)));
    let head = |found: bool, listed_at, event: Option<HeadEvent>| {
        let event = event.unwrap_or(HeadEvent::Answered(found.then(|| match object("a/1") {
            Entry::Object(o) => o,
            Entry::Prefix(_) => unreachable!(),
        })));
        apply(
            &mut home.lock(),
            Event::Head {
                key: "a/1".to_owned(),
                event,
                listed_at,
            },
        )
        .reason
    };
    let found =
        |home: &Arc<Mutex<Records>>| home.lock().heads.get("a/1").map(|h| h.found.is_some());

    check!(head(true, at(5), None) == Some(Recording::Recorded));
    check!(found(&home) == Some(true));
    // Row 30: an older request's answer is kept out.
    check!(head(false, at(3), None) == Some(Recording::Recorded));
    check!(found(&home) == Some(true));
    // ...and a newer one replaces it.
    check!(head(false, at(7), None) == Some(Recording::Recorded));
    check!(found(&home) == Some(false));
    // Row 31.
    check!(head(true, at(9), Some(HeadEvent::Failed)) == Some(Recording::NoPage));
    check!(found(&home) == Some(false));
}
