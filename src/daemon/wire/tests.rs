//! Golden JSON for every reply shape, and the request table.

use std::num::NonZeroUsize;
use std::time::{Duration, SystemTime};

use assert2::check;
use aws_sdk_s3::primitives::DateTime;
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::cache::{PassThroughReason, Question, Recording, ServeMode};
use crate::run_control::Unfinished;
use crate::session::{CoverageReport, ListedAt};

fn golden(reply: &Reply) -> Value {
    serde_json::to_value(reply).unwrap()
}

fn id() -> RequestId {
    RequestId::of("q1")
}

fn at(secs: u64, nanos: u32) -> ListedAt {
    ListedAt::from_clock(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos))
}

fn limit() -> PrefixLimit {
    PrefixLimit::at(NonZeroUsize::new(3).unwrap(), "a/*", 4)
}

const LIMIT_JSON: &str = r#"{"max_prefixes":3,"glob":"a/*","message":"discovery stopped: \"a/*\" expanded to more than 3 prefixes to search; the listing may be missing matches","remedy":"restart the daemon with a higher --max-prefixes"}"#;

/// A report with one question of each kind, every mode and a sample of
/// recordings; the remaining recordings are in `every_recording_crosses`.
fn report() -> CoverageReport {
    let report = CoverageReport::default();
    let listing = report.begin(
        Question::Listing {
            prefix: "a/".into(),
            delimiter: Some("/".into()),
        },
        ServeMode::Hit,
        Recording::NotApplicable,
    );
    report.observe(listing, at(1_700_000_000, 0));
    let first = report.begin(
        Question::FirstPage {
            prefix: "b/".into(),
            max_keys: 1,
        },
        ServeMode::Resume,
        Recording::NoPage,
    );
    report.observe(first, at(1_700_000_001, 500_000_000));
    report.begin(
        Question::AnyKeyUnder {
            prefix: "c/".into(),
        },
        ServeMode::Miss,
        Recording::Recorded,
    );
    report.begin(
        Question::Head { key: "d".into() },
        ServeMode::Miss,
        Recording::LeaseHeld,
    );
    report
}

fn served_json() -> Value {
    json!({
        "oldest_listed_at": "2023-11-14T22:13:20Z",
        "questions": [
            {"question": "listing", "prefix": "a/", "delimiter": "/", "mode": "hit",
             "recording": "not_applicable", "listed_at": "2023-11-14T22:13:20Z"},
            {"question": "first_page", "prefix": "b/", "max_keys": 1, "mode": "resume",
             "recording": "no_page", "listed_at": "2023-11-14T22:13:21.5Z"},
            {"question": "any_key_under", "prefix": "c/", "mode": "miss",
             "recording": "recorded", "listed_at": null},
            {"question": "head", "key": "d", "mode": "miss",
             "recording": "lease_held", "listed_at": null},
        ]
    })
}

#[test]
fn matches_carry_objects_and_prefixes() {
    let object = S3Object {
        key: "a/1".into(),
        size: 7,
        last_modified: DateTime::from_secs(1_700_000_000),
        etag: Some("\"e\"".into()),
        storage_class: None,
        checksum_algorithms: Some(vec!["CRC32".into()]),
        restore_status: None,
    };
    let reply = Reply::event(
        &id(),
        QueryEvent::Matches(vec![
            PrefixResult::Object(object),
            PrefixResult::Prefix("a/d/".into()),
        ]),
    );
    check!(
        golden(&reply)
            == json!({"id": "q1", "kind": "matches", "matches": [
                {"type": "object", "key": "a/1", "size": 7,
                 "last_modified": "2023-11-14T22:13:20Z", "etag": "\"e\"", "storage_class": null},
                {"type": "prefix", "prefix": "a/d/"},
            ]})
    );
}

#[test]
fn listing_failed_and_limit_reached() {
    let failed = Reply::event(
        &id(),
        QueryEvent::ListingFailed {
            message: "boom".into(),
        },
    );
    check!(golden(&failed) == json!({"id": "q1", "kind": "listing_failed", "message": "boom"}));
    let limited = Reply::event(&id(), QueryEvent::LimitReached(limit()));
    let want: Value = serde_json::from_str(LIMIT_JSON).unwrap();
    check!(golden(&limited) == json!({"id": "q1", "kind": "limit_reached", "limit": want}));
}

#[test]
fn completed_status_carries_what_it_was_served_from() {
    let reply = Reply::status(&id(), TerminalStatus::Completed { report: report() }, None);
    check!(
        golden(&reply)
            == json!({"id": "q1", "kind": "status", "status": "completed", "served": served_json()})
    );
}

#[rstest]
#[case(Some(CancelCause::Client), json!("client"))]
#[case(Some(CancelCause::Superseded), json!("superseded"))]
#[case(Some(CancelCause::SlowReader), json!("slow_reader"))]
#[case(Some(CancelCause::Shutdown), json!("shutdown"))]
#[case(None, Value::Null)]
fn cancelled_status_names_its_cause(#[case] cause: Option<CancelCause>, #[case] want: Value) {
    let reply = Reply::status(
        &id(),
        TerminalStatus::Cancelled {
            report: CoverageReport::default(),
        },
        cause,
    );
    check!(
        golden(&reply)
            == json!({"id": "q1", "kind": "status", "status": "cancelled", "cause": want,
                      "served": {"oldest_listed_at": null, "questions": []}})
    );
}

#[test]
fn a_cause_is_not_reported_for_a_completed_query() {
    let reply = Reply::status(
        &id(),
        TerminalStatus::Completed {
            report: CoverageReport::default(),
        },
        Some(CancelCause::Client),
    );
    check!(golden(&reply).get("cause").is_none());
}

#[test]
fn invalid_glob_status_has_no_served() {
    let reply = Reply::status(
        &id(),
        TerminalStatus::Failed(Failure::InvalidGlob {
            message: "bad".into(),
        }),
        None,
    );
    check!(
        golden(&reply)
            == json!({"id": "q1", "kind": "status", "status": "failed",
                      "failure": "invalid_glob", "message": "bad"})
    );
}

#[test]
fn incomplete_status_lists_every_loss_kind() {
    let reply = Reply::status(
        &id(),
        TerminalStatus::Failed(Failure::Incomplete {
            messages: vec!["m".into()],
            lost: vec![
                Lost::Subtree("s3://b/a/".into()),
                Lost::Candidate("s3://b/c".into()),
                Lost::Download("s3://b/d".into()),
                Lost::PendingDownloads,
                Lost::Query,
            ],
            unfinished: Some(Unfinished::sample(&["s3://b/e/", "s3://b/f/"])),
            limit: Some(limit()),
            report: report(),
        }),
        Some(CancelCause::Client),
    );
    let limit: Value = serde_json::from_str(LIMIT_JSON).unwrap();
    check!(
        golden(&reply)
            == json!({"id": "q1", "kind": "status", "status": "failed", "failure": "incomplete",
                "messages": ["m", "no answer for 3.5 min, listing s3://b/e/ and 1 more"],
                "lost": [
                    {"lost": "subtree", "uri": "s3://b/a/", "message": "everything under s3://b/a/"},
                    {"lost": "candidate", "uri": "s3://b/c", "message": "s3://b/c as a key or a directory"},
                    {"lost": "download", "uri": "s3://b/d", "message": "the download of s3://b/d"},
                    {"lost": "pending_downloads", "message": "every download not yet started"},
                    {"lost": "query", "message": "the rest of the query"},
                ],
                "limit": limit,
                "served": served_json()})
    );
    let no_limit = Reply::status(
        &id(),
        TerminalStatus::Failed(Failure::Incomplete {
            messages: vec![],
            lost: vec![],
            unfinished: None,
            limit: None,
            report: CoverageReport::default(),
        }),
        None,
    );
    check!(golden(&no_limit)["limit"] == Value::Null);
}

#[test]
fn every_recording_crosses() {
    let all = [
        (Recording::Recorded, "recorded"),
        (Recording::NoPage, "no_page"),
        (Recording::NotNewer, "not_newer"),
        (Recording::OrderViolation, "order_violation"),
        (Recording::StaleLease, "stale_lease"),
        (Recording::LeaseHeld, "lease_held"),
        (Recording::DirectoryBucket, "directory_bucket"),
        (Recording::NotApplicable, "not_applicable"),
    ];
    for (recording, want) in all {
        check!(
            serde_json::to_value(WireRecording::from(EntryReason::Cache(recording))).unwrap()
                == json!(want)
        );
    }
}

#[test]
fn cancel_stats_error_and_shutdown_replies() {
    check!(
        golden(&Reply::cancel(&id(), CancelOutcome::Accepted))
            == json!({"id": "q1", "kind": "cancel", "outcome": "accepted"})
    );
    check!(
        golden(&Reply::cancel(&id(), CancelOutcome::NotRunning))
            == json!({"id": "q1", "kind": "cancel", "outcome": "not_running"})
    );
    let stats = CacheStats {
        pass_through: None,
        open: 1,
        stopped: 2,
        exhausted: 3,
        heads: 4,
        pages: 5,
        objects: 6,
        prefixes: 7,
        stored_bytes: 8,
        oldest: Some(at(1_700_000_000, 0)),
        newest: Some(at(1_700_000_002, 0)),
    };
    check!(
        golden(&Reply::stats(&id(), &stats))
            == json!({"id": "q1", "kind": "stats", "stats": {
                "mode": "caching", "pass_through_reason": null,
                "listings": {"open": 1, "stopped": 2, "exhausted": 3},
                "heads": 4, "pages": 5, "objects": 6, "prefixes": 7, "bytes": 8,
                "oldest_listed_at": "2023-11-14T22:13:20Z",
                "newest_listed_at": "2023-11-14T22:13:22Z"}})
    );
    for (reason, want) in [
        (PassThroughReason::DirectoryBucket, "directory_bucket"),
        (PassThroughReason::OrderViolation, "order_violation"),
    ] {
        let stats = CacheStats {
            pass_through: Some(reason),
            open: 0,
            stopped: 0,
            exhausted: 0,
            heads: 0,
            pages: 0,
            objects: 0,
            prefixes: 0,
            stored_bytes: 0,
            oldest: None,
            newest: None,
        };
        let got = golden(&Reply::stats(&id(), &stats));
        check!(got["stats"]["mode"] == "pass_through");
        check!(got["stats"]["pass_through_reason"] == want);
        check!(got["stats"]["oldest_listed_at"] == Value::Null);
    }
    check!(
        golden(&Reply::error(RequestError {
            id: None,
            code: ErrorCode::RequestTooLong,
            message: "long".into(),
        })) == json!({"id": null, "kind": "error", "code": "request_too_long", "message": "long"})
    );
    check!(golden(&Reply::shutdown()) == json!({"id": null, "kind": "shutdown"}));
}

/// The request table: each line, the request or the error code and the
/// id it echoes.
#[rstest]
#[case(br#"{"op":"query","id":"a","glob":"x/*"}"#, Ok(Request::Query { id: RequestId::of("a"), glob: "x/*".into() }))]
#[case(br#"{"op":"cancel","id":"b","query":"a"}"#, Ok(Request::Cancel { id: RequestId::of("b"), query: RequestId::of("a") }))]
#[case(br#"{"op":"stats","id":"c"}"#, Ok(Request::Stats { id: RequestId::of("c") }))]
#[case(b"\xff{}", Err((None, ErrorCode::InvalidJson)))]
#[case(b"{nope", Err((None, ErrorCode::InvalidJson)))]
#[case(br#"{"op":"history","id":"h"}"#, Err((Some("h"), ErrorCode::UnknownOp)))]
#[case(br#"[1]"#, Err((None, ErrorCode::InvalidRequest)))]
#[case(br#"{"id":"n"}"#, Err((Some("n"), ErrorCode::InvalidRequest)))]
#[case(br#"{"op":7,"id":"n"}"#, Err((Some("n"), ErrorCode::InvalidRequest)))]
#[case(br#"{"op":"query","id":"m"}"#, Err((Some("m"), ErrorCode::InvalidRequest)))]
#[case(br#"{"op":"stats","id":"e","extra":1}"#, Err((Some("e"), ErrorCode::InvalidRequest)))]
#[case(br#"{"op":"stats","id":5}"#, Err((None, ErrorCode::InvalidRequest)))]
#[case(br#"{"op":"stats","id":""}"#, Err((None, ErrorCode::InvalidRequest)))]
#[case(br#"{"op":"cancel","id":"k","query":""}"#, Err((Some("k"), ErrorCode::InvalidRequest)))]
fn request_table(#[case] line: &[u8], #[case] want: Result<Request, (Option<&str>, ErrorCode)>) {
    let got = parse_request(line).map_err(|e| (e.id.map(|id| id.0), e.code));
    let want = want.map_err(|(id, code)| (id.map(str::to_owned), code));
    check!(got == want);
}

#[test]
fn an_id_is_one_to_128_bytes() {
    let longest = "x".repeat(128);
    let line = format!(r#"{{"op":"stats","id":"{longest}"}}"#);
    check!(
        parse_request(line.as_bytes())
            == Ok(Request::Stats {
                id: RequestId::of(&longest)
            })
    );
    let over = "x".repeat(129);
    let line = format!(r#"{{"op":"stats","id":"{over}"}}"#);
    let err = parse_request(line.as_bytes()).unwrap_err();
    check!(err.code == ErrorCode::InvalidRequest);
    check!(err.id == None);
}
