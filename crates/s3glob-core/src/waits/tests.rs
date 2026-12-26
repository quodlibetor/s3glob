use std::cell::{Cell, RefCell};
use std::future::pending;

use assert2::check;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
use tokio::time::{advance, sleep};

use super::*;
use crate::retry::{Retrier, in_run, service_error, silent_attempt};

type Attempt = Result<(), SdkError<ListObjectsV2Error, aws_sdk_s3::config::http::HttpResponse>>;

const fn secs(secs: u64) -> Duration {
    Duration::from_secs(secs)
}

fn retrier(max_parallelism: usize) -> Retrier {
    crate::stderr_capture::sink_to_buffer();
    Retrier::new(max_parallelism, 10, secs(20))
}

/// What is said, as one text; empty for nothing.
fn said(waits: &Waits) -> String {
    let words = waits.reason().map(|reason| reason.words());
    match words {
        None => String::new(),
        Some((head, None)) => head,
        Some((head, Some(tail))) => format!("{head}, {tail}"),
    }
}

/// What is said at each of these seconds while `requests` go on.
async fn said_at(waits: &Waits, requests: impl Future, at: &[u64]) -> Vec<String> {
    let all = RefCell::new(Vec::new());
    let began = Instant::now();
    let look = async {
        for at in at {
            tokio::time::sleep_until(began + secs(*at)).await;
            all.borrow_mut().push(said(waits));
        }
    };
    tokio::select! {
        biased;
        () = look => {}
        _ = async { requests.await; pending::<()>().await } => {}
    }
    all.into_inner()
}

fn answers(waits: &Waits, retrier: &Retrier, after: Duration) -> impl Future<Output = ()> + use<> {
    let retrier = retrier.clone();
    in_run(None, waits.clone(), async move {
        let answer = || async move {
            sleep(after).await;
            Attempt::Ok(())
        };
        check!(retrier.send(answer).await.is_ok());
    })
}

#[tokio::test(start_paused = true)]
async fn a_reason_comes_after_five_seconds_and_goes_with_an_answer() {
    let (waits, retrier) = (Waits::default(), retrier(2));
    let both = async {
        tokio::join!(
            answers(&waits, &retrier, secs(30)),
            answers(&waits, &retrier, secs(12)),
        );
    };
    let said = said_at(&waits, both, &[4, 5, 11, 13, 16, 18, 31, 60]).await;
    let want = [
        "",
        "no answer for 5s",
        "no answer for 11s",
        // The other request's answer.
        "",
        "",
        "no answer for 6s",
        "",
        "",
    ];
    check!(said == want);
}

/// A piece of a body is what the run waits for, too.
#[tokio::test(start_paused = true)]
async fn a_body_that_comes_leaves_nothing_to_say() {
    let (waits, retrier) = (Waits::default(), retrier(2));
    let body = in_run(None, waits.clone(), async {
        let answer = || async { Attempt::Ok(()) };
        let (_, slot) = retrier.send_holding(answer).await.unwrap();
        loop {
            sleep(secs(3)).await;
            slot.heard();
        }
    });
    let silent = in_run(
        None,
        waits.clone(),
        retrier.send(silent_attempt::<(), ListObjectsV2Error>),
    );
    let both = async { tokio::join!(body, silent) };
    check!(said_at(&waits, both, &[7, 20, 59]).await == ["", "", ""]);
}

#[tokio::test(start_paused = true)]
async fn the_words_count_up_through_a_silence() {
    let (waits, retrier) = (Waits::default(), retrier(2));
    // With no sign of life ever, each attempt costs a retry.
    let silent = in_run(None, waits.clone(), async {
        let _ = retrier.send(silent_attempt::<(), ListObjectsV2Error>).await;
    });
    let said = said_at(&waits, silent, &[59, 75, 135, 200, 400]).await;
    let want = [
        "no answer for 59s",
        "no answer for 75s, trying again (1 of 3)",
        "no answer for 135s, trying again (2 of 3)",
        "no answer for 200s, trying again (3 of 3)",
        // Given up.
        "",
    ];
    check!(said == want);

    // While S3 was heard of lately, one is free.
    let (waits, retrier) = (Waits::default(), self::retrier(2));
    answers(&waits, &retrier, Duration::ZERO).await;
    let silent = in_run(None, waits.clone(), async {
        let _ = retrier.send(silent_attempt::<(), ListObjectsV2Error>).await;
    });
    let said = said_at(&waits, silent, &[75]).await;
    check!(said == ["no answer for 75s, trying again"]);

    // An answer to another request begins the time anew, and no attempt has
    // failed since.
    let (waits, retrier) = (Waits::default(), self::retrier(2));
    let silent = in_run(None, waits.clone(), async {
        let _ = retrier.send(silent_attempt::<(), ListObjectsV2Error>).await;
    });
    let both = async { tokio::join!(silent, answers(&waits, &retrier, secs(62))) };
    let said = said_at(&waits, both, &[61, 70]).await;
    check!(
        said == [
            "no answer for 61s, trying again (1 of 3)",
            "no answer for 8s"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn no_answer_counts_from_what_was_asked() {
    // Not from an earlier request's time, nor from the run's idle time.
    let (waits, retrier) = (Waits::default(), retrier(1));
    answers(&waits, &retrier, Duration::ZERO).await;
    advance(secs(100)).await;
    let slow = answers(&waits, &retrier, secs(30));
    check!(said_at(&waits, slow, &[4, 7]).await == ["", "no answer for 7s"]);

    // Nor from the time before S3 last said something, or while it said to wait.
    let (waits, retrier) = (Waits::default(), self::retrier(1));
    let attempts = Cell::new(0);
    let throttled_once = in_run(None, waits.clone(), async {
        let attempt = || {
            attempts.set(attempts.get() + 1);
            let first = attempts.get() == 1;
            async move {
                if first {
                    sleep(secs(20)).await;
                    return Attempt::Err(service_error(503, Some("SlowDown"), Some("7000")));
                }
                silent_attempt().await
            }
        };
        let _ = retrier.send(attempt).await;
    });
    let said = said_at(&waits, throttled_once, &[30, 32, 90]).await;
    let want = [
        "S3 asks to slow down, trying again",
        "no answer for 5s",
        "no answer for 63s, trying again",
    ];
    check!(said == want);

    // Nor from its time in line, when it is sent the first time ...
    let (waits, other) = (Waits::default(), Waits::default());
    let retrier = self::retrier(1);
    let holds = answers(&other, &retrier, secs(20));
    let both = async { tokio::join!(holds, answers(&waits, &retrier, secs(30))) };
    let said = said_at(&waits, both, &[4, 19, 22, 26]).await;
    let slot = "waiting for a free request slot";
    check!(said == ["", slot, "", "no answer for 6s"]);

    // ... or again: it isn't told any more, and S3 isn't asked.
    let (waits, other) = (Waits::default(), Waits::default());
    let retrier = self::retrier(1);
    let attempts = Cell::new(0);
    let told = in_run(None, waits.clone(), async {
        let attempt = || {
            attempts.set(attempts.get() + 1);
            let first = attempts.get() == 1;
            async move {
                if first {
                    return Attempt::Err(service_error(503, Some("SlowDown"), Some("7000")));
                }
                sleep(secs(30)).await;
                Ok(())
            }
        };
        check!(retrier.send(attempt).await.is_ok());
    });
    let holds = async {
        sleep(secs(1)).await;
        answers(&other, &retrier, secs(40)).await;
    };
    let both = async { tokio::join!(told, holds) };
    let said = said_at(&waits, both, &[6, 11, 13, 40, 44, 47, 72]).await;
    let want = [
        "S3 asks to slow down, trying again in 1s",
        "",
        slot,
        slot,
        "",
        "no answer for 6s",
        "",
    ];
    check!(said == want);
    check!(attempts.get() == 2);
}

/// S3's own errors are said, and end like answers when they aren't sent again.
#[tokio::test(start_paused = true)]
async fn an_error_that_is_not_sent_again_moves_the_run() {
    let waits = Waits::default();
    let retrier = retrier(2).with_retries_at_most(10, secs(8));
    let fails = in_run(None, waits.clone(), async {
        let attempt = || async {
            sleep(secs(7)).await;
            Attempt::Err(service_error(500, None, None))
        };
        check!(retrier.send(attempt).await.is_err());
    });
    // Answered at 14 s, past the patience.
    let slow = answers(&waits, &Retrier::new(2, 10, secs(20)), secs(60));
    let both = async { tokio::join!(fails, slow) };
    let said = said_at(&waits, both, &[6, 8, 15, 20]).await;
    let want = [
        "no answer for 6s",
        "S3 had an error, trying again",
        "",
        "no answer for 5s",
    ];
    check!(said == want);
}

#[tokio::test(start_paused = true)]
async fn a_running_helper_is_what_is_waited_for() {
    let (waits, runs) = (Waits::default(), HelperRuns::default());
    let mut request = Request::new(Some(waits.clone()), &runs);
    request.asked();
    let helper = runs.begin();
    advance(secs(4)).await;
    check!(said(&waits) == "");
    advance(secs(60)).await;
    check!(said(&waits) == "waiting for the sign-in program");
    drop(helper);
    check!(said(&waits) == "");
    advance(secs(6)).await;
    check!(said(&waits) == "no answer for 6s");
}

/// The time that a request was told to wait is over when it is dropped.
#[tokio::test(start_paused = true)]
async fn a_dropped_request_hides_no_silence() {
    let (waits, runs) = (Waits::default(), HelperRuns::default());
    let mut silent = Request::new(Some(waits.clone()), &runs);
    silent.asked();
    let mut told = Request::new(Some(waits.clone()), &runs);
    told.asked();
    told.told(Why::SlowDown, Instant::now() + secs(300));
    advance(secs(10)).await;
    drop(told);
    advance(secs(6)).await;
    check!(said(&waits) == "no answer for 6s");
}

/// Two buckets, opened one after the other through one limit.
#[tokio::test(start_paused = true)]
async fn a_helper_is_named_only_for_its_own_connection() {
    let shared = retrier(2);
    let silent = |runs: &HelperRuns| {
        let (waits, few) = (Waits::default(), secs(30));
        let retrier = shared.of_connection(runs.clone());
        // The start screen's go through one of these.
        let retrier = retrier.with_retries_at_most(3, few);
        let asks = in_run(None, waits.clone(), async move {
            let _ = retrier.send(silent_attempt::<(), ListObjectsV2Error>).await;
        });
        (waits, asks)
    };
    let (first, second) = (HelperRuns::default(), HelperRuns::default());
    let helper = first.begin();
    let ((left, asks), (opened, asks_too)) = (silent(&first), silent(&second));
    let both = async { tokio::join!(asks, asks_too) };
    let look = async {
        sleep(secs(6)).await;
        check!(said(&left) == "waiting for the sign-in program");
        check!(said(&opened) == "no answer for 6s");
        drop(helper);
        sleep(secs(6)).await;
        check!(said(&left) == "no answer for 6s");
        check!(said(&opened) == "no answer for 12s");
    };
    tokio::select! {
        _ = both => panic!("they are silent for a minute"),
        () = look => {}
    }
}

/// Which is said of two that hold: what each request says alone, and together.
#[tokio::test(start_paused = true)]
async fn which_reason_is_said() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum One {
        Helper,
        Told,
        Asked,
        InLine,
    }
    // Each comes before those after it.
    let order = [
        (One::Helper, "waiting for the sign-in program"),
        (One::Told, "S3 asks to slow down, trying again in 4s"),
        (One::Asked, "no answer for 6s"),
        (One::InLine, "waiting for a free request slot"),
    ];
    for (at, (first, words)) in order.iter().enumerate() {
        for (second, _) in &order[at..] {
            let (waits, runs) = (Waits::default(), HelperRuns::default());
            let mut helper = None;
            let mut requests = Vec::new();
            for one in [second, first] {
                let mut request = Request::new(Some(waits.clone()), &runs);
                match one {
                    One::InLine => request.in_line(),
                    One::Asked => request.asked(),
                    One::Told => {
                        request.asked();
                        request.told(Why::SlowDown, Instant::now() + secs(10));
                    }
                    One::Helper => {
                        request.asked();
                        helper.get_or_insert_with(|| runs.begin());
                    }
                }
                requests.push(request);
            }
            advance(secs(6)).await;
            check!(said(&waits) == *words, "{first:?} {second:?}");
            drop(helper);
            advance(secs(60)).await;
        }
    }
    // Of several told, the one that is sent again soonest, and not one whose
    // time is over.
    let (waits, runs) = (Waits::default(), HelperRuns::default());
    let mut requests = Vec::new();
    for (why, until) in [(Why::Error, 1), (Why::SlowDown, 300), (Why::Error, 100)] {
        let mut request = Request::new(Some(waits.clone()), &runs);
        request.asked();
        request.told(why, Instant::now() + secs(until));
        requests.push(request);
    }
    advance(secs(5)).await;
    check!(said(&waits) == "S3 had an error, trying again in 95s");
    requests.truncate(1);
    check!(said(&waits) == "S3 had an error, trying again");
}

/// Requests that are dropped, as their run or its stage is cancelled, or given up.
#[tokio::test(start_paused = true)]
async fn a_dropped_request_leaves_nothing() {
    let (waits, retrier) = (Waits::default(), retrier(1));
    let silent = || {
        in_run(
            None,
            waits.clone(),
            retrier.send(silent_attempt::<(), ListObjectsV2Error>),
        )
    };
    let other = self::retrier(1);
    let throttled = in_run(
        None,
        waits.clone(),
        other.send(|| async { Attempt::Err(service_error(503, Some("SlowDown"), Some("90000"))) }),
    );
    {
        // One is asked, one in line, and one told.
        let mut all = Box::pin(async { tokio::join!(silent(), silent(), throttled) });
        tokio::select! {
            _ = &mut all => unreachable!(),
            () = sleep(secs(10)) => {}
        }
        let record = waits.0.lock();
        check!((record.asked.requests, record.in_line.requests) == (2, 1));
        check!(record.told.len() == 1);
    }
    let record = waits.0.lock();
    check!((record.asked.requests, record.in_line.requests) == (0, 0));
    check!(record.told.is_empty());
    drop(record);
    check!(said(&waits) == "");
}
