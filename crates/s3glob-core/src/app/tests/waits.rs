//! What the status line says of a search and of downloads that get nowhere. The
//! record that it is from has its own tests, in `waits`.

use super::*;
use crate::cache::Cache;
use crate::listing::silent::SilentAbout;
use crate::retry::Retrier;

const SLOT: &str = "waiting for a free request slot";

/// One over `source`, whose downloads go through `retrier`.
fn sharing<S: PageSource>(source: S, retrier: &Retrier) -> Harness<S> {
    let mut fixture = Fixture::over(|clock| Cache::new(source, clock));
    fixture.s3.retrier = Some(retrier.clone());
    let config = config(
        &fixture.cache,
        &fixture.s3,
        "bkt",
        "",
        glob_options(10_000),
        ErrorPolicy::KeepGoing,
        None,
    );
    Harness::on(fixture, config)
}

impl<S: PageSource> Harness<S> {
    fn left(&self) -> String {
        let line = status::line(self.app(), self.fixture.clock.now());
        status::words(&line, &Chars(1), 118).left.words
    }
}

/// A search that takes another's place says nothing of its wait, and counts its
/// own from its own beginning.
#[tokio::test(start_paused = true)]
async fn a_search_shows_no_other_searchs_wait() {
    crate::stderr_capture::sink_to_buffer();
    let source = SilentAbout::new(&["a/", "b/"]).await;
    let mut h = Harness::in_bucket(
        "fake-bucket",
        source,
        "",
        glob_options(10_000),
        ErrorPolicy::KeepGoing,
    );
    h.issue("a/**").await;
    h.for_secs(20).await;
    assert_eq!(h.left(), "listing · no answer for 20s · 0 matches");
    h.issue("b/**").await;
    assert_eq!(h.left(), "listing · 0 matches");
    h.for_secs(4).await;
    assert_eq!(h.left(), "listing · 0 matches");
    h.for_secs(3).await;
    assert_eq!(h.left(), "listing · no answer for 7s · 0 matches");
    h.issue("c/**").await;
    h.run_to_end().await;
    assert_eq!(h.left(), "1 match · 0 B");
    // The end of one names what is missing.
    h.issue("a/**").await;
    h.run_to_end().await;
    assert_eq!(h.left(), "0 matches · incomplete · no answer for a/");
}

#[tokio::test(start_paused = true)]
async fn a_search_behind_a_download_says_that_it_waits() {
    crate::stderr_capture::sink_to_buffer();
    let dir = TempDir::new().unwrap();
    let retrier = Retrier::new(1, 10, Duration::from_secs(20));
    let source = SilentAbout::through(retrier.clone(), &["d/held-1", "e/k"], &[]).await;
    let mut h = sharing(source, &retrier);
    h.listed("d/*", dir.path()).await;
    h.open_sheet().await;
    h.start().await;
    h.until_received(4).await;
    h.issue("e/*").await;
    h.for_secs(4).await;
    assert_eq!(h.left(), "listing · 0 matches");
    h.for_secs(2).await;
    assert_eq!(h.left(), format!("listing · {SLOT} · 0 matches"));
    h.fixture().s3.release.notify_one();
    h.run_to_end().await;
    assert_eq!(h.left(), "1 match · 0 B");
}

/// The line sums an entry's downloads, so one that isn't stuck takes the words
/// away.
#[tokio::test(start_paused = true)]
async fn an_entrys_downloads_wait_only_if_each_does() {
    crate::stderr_capture::sink_to_buffer();
    let dir = TempDir::new().unwrap();
    let mut h = Harness::sheet_on(&["d/held-1", "d/silent-1"], "d/*", dir.path()).await;
    h.start().await;
    h.for_secs(6).await;
    // Its first file has come so far, and the other wants an answer.
    assert!(h.left().contains("no answer for 6s"), "{}", h.left());
    // A second one of the same entry.
    h.open_sheet().await;
    h.start().await;
    h.for_secs(3).await;
    assert!(!h.left().contains("no answer"), "{}", h.left());
    h.for_secs(4).await;
    // The older one's.
    assert!(h.left().contains("no answer for 13s"), "{}", h.left());
}
