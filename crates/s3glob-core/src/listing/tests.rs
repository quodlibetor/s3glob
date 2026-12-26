//! How [`Pages`] classifies the end of each page: More, Done or Stuck.
//! The cache's event table relies on this classification.

use std::collections::VecDeque;

use assert2::check;
use parking_lot::Mutex;

use super::*;

/// A page source that answers each list request with the next scripted
/// page and records the requests.
struct Scripted {
    pages: Mutex<VecDeque<RawPage>>,
    sent: Mutex<Vec<PageRequest>>,
    identity: BucketIdentity,
}

impl Scripted {
    fn new(pages: Vec<RawPage>) -> Arc<Self> {
        Arc::new(Self {
            pages: Mutex::new(pages.into()),
            sent: Mutex::default(),
            identity: BucketIdentity {
                name: "bucket".to_owned(),
                region: None,
                endpoint: None,
            },
        })
    }
}

impl PageSource for Scripted {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        self.sent.lock().push(request.clone());
        self.pages
            .lock()
            .pop_front()
            .ok_or_else(|| PageError::Fake("no more scripted pages".to_owned()))
    }

    async fn head_object(&self, _key: &str) -> Result<Option<S3Object>, PageError> {
        Err(PageError::Fake("not scripted".to_owned()))
    }

    fn page_size(&self) -> usize {
        1
    }

    fn identity(&self) -> &BucketIdentity {
        &self.identity
    }
}

fn raw(is_truncated: bool, next_token: Option<&str>) -> RawPage {
    RawPage {
        objects: Vec::new(),
        common_prefixes: Vec::new(),
        key_count: 0,
        is_truncated,
        next_token: next_token.map(str::to_owned),
    }
}

/// Each page's end, then what the listing returned after the last page:
/// `Ok(())` if it ended, the error if it returned one.
async fn ends(pages: Vec<RawPage>) -> (Vec<PageEnd>, Vec<PageRequest>, Result<(), String>) {
    let source = Scripted::new(pages);
    let mut listing = Pages::new(Arc::clone(&source), "p/", None, None);
    let mut ends = Vec::new();
    let after = loop {
        match listing.next().await {
            None => break Ok(()),
            Some(Ok(ListedPage { page: _, end })) => ends.push(end),
            Some(Err(e)) => break Err(e.to_string()),
        }
    };
    check!(!listing.has_more());
    let sent = source.sent.lock().clone();
    (ends, sent, after)
}

#[tokio::test]
async fn a_new_token_is_more_and_the_next_request_sends_it() {
    let (ends, sent, after) = ends(vec![raw(true, Some("t1")), raw(false, None)]).await;
    check!(ends == [PageEnd::More("t1".to_owned()), PageEnd::Done]);
    check!(sent[1].position == Some(Position::Token("t1".to_owned())));
    check!(after == Ok(()));
}

#[tokio::test]
async fn a_page_not_truncated_with_no_token_is_done() {
    let (ends, sent, after) = ends(vec![raw(false, None)]).await;
    check!(ends == [PageEnd::Done]);
    check!(sent.len() == 1);
    check!(after == Ok(()));
}

/// The source sent back the token it was given: following it would loop,
/// so the listing returns an error after the page instead of requesting
/// again.
#[tokio::test]
async fn a_repeated_token_is_stuck() {
    let (ends, sent, after) = ends(vec![raw(true, Some("t1")), raw(true, Some("t1"))]).await;
    check!(ends == [PageEnd::More("t1".to_owned()), PageEnd::Stuck]);
    check!(sent.len() == 2);
    check!(after.is_err_and(|e| e.contains("no new continuation token")));
}

/// Truncated but no token (or an empty one): there is more, but no way to
/// ask for it.
#[tokio::test]
async fn a_truncated_page_with_no_token_is_stuck() {
    for token in [None, Some("")] {
        let (ends, sent, after) = ends(vec![raw(true, token)]).await;
        check!(ends == [PageEnd::Stuck], "{token:?}");
        check!(sent.len() == 1);
        check!(after.is_err_and(|e| e.contains("no new continuation token")));
    }
}
