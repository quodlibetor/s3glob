//! A [`PageSource`] over the fake whose chosen page requests wait for a
//! release, for tests that hold a query mid-listing.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio_util::sync::CancellationToken;

use super::fake::FakeKeyspace;
use super::{BucketIdentity, PageError, PageRequest, PageSource, RawPage};
use crate::object::S3Object;

/// A request's prefix, delimiter and `max_keys`.
type RequestShape = (String, Option<String>, Option<i32>);

/// A fake whose page requests that `park` picks (given the request and
/// how many requests with its prefix and delimiter came before) wait until `release`
/// fires; a cancel drops a parked request at once. `reached` counts the
/// requests that parked.
pub(crate) struct Parked {
    fake: FakeKeyspace,
    /// Requests so far, by (prefix, delimiter).
    calls: parking_lot::Mutex<HashMap<RequestShape, usize>>,
    park: fn(&PageRequest, usize) -> bool,
    reached: Arc<AtomicUsize>,
    release: CancellationToken,
}

impl Parked {
    pub(crate) fn new(
        fake: &FakeKeyspace,
        park: fn(&PageRequest, usize) -> bool,
    ) -> (Self, Arc<AtomicUsize>, CancellationToken) {
        let reached = Arc::new(AtomicUsize::new(0));
        let release = CancellationToken::new();
        let parked = Self {
            fake: fake.clone(),
            calls: parking_lot::Mutex::default(),
            park,
            reached: Arc::clone(&reached),
            release: release.clone(),
        };
        (parked, reached, release)
    }
}

impl PageSource for Parked {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        let n = {
            let mut calls = self.calls.lock();
            let n = calls
                .entry((
                    request.prefix.clone(),
                    request.delimiter.clone(),
                    request.max_keys,
                ))
                .or_default();
            *n += 1;
            *n - 1
        };
        if (self.park)(request, n) && !self.release.is_cancelled() {
            self.reached.fetch_add(1, Ordering::SeqCst);
            self.release.cancelled().await;
        }
        self.fake.list_page(request).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        self.fake.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.fake.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.fake.identity()
    }
}
