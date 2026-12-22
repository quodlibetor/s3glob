//! An in-memory [`PageSource`] with AWS's documented ListObjectsV2
//! semantics, for tests.
//!
//! - Entries are in UTF-8 byte order (`str`'s `Ord`).
//! - With a delimiter, a key that has the delimiter after the prefix rolls
//!   up into one common prefix: the key up to and including its first
//!   delimiter after the prefix. A common prefix is one entry, both in the
//!   order and toward `max-keys`.
//! - A page holds `min(max_keys, page_size)` entries; `max_keys: None` asks
//!   for `page_size`.
//! - A continuation token resumes right after the last entry of the page
//!   that returned it, over the keyspace as it is when the token is used.
//! - `StartAfter` lists the keys after it. Combined with a delimiter it is
//!   refused: AWS doesn't document how the two combine.
//!
//! Faults are per page. A fault's address is (prefix, delimiter,
//! `max_keys`, lineage, page), and it fails one request with that address.
//! In the token lineage the request with no position is page 0, and each
//! token carries the number of the page it fetches, so page `N` means the
//! same page however a token listing was resumed. A `StartAfter` request
//! is page 0 of the `StartAfter` lineage, and its tokens carry that
//! lineage, so a fault aimed at a request with no `StartAfter` never fires
//! inside one. [`FakeKeyspace::fail_page`] and
//! [`FakeKeyspace::fail_start_after`] inject them.
//!
//! The grouping here is written independently of any cache code, so an
//! oracle over the fake never compares the cache against itself.

use std::collections::BTreeSet;
use std::sync::Arc;

use aws_sdk_s3::primitives::DateTime;
use parking_lot::{Mutex, MutexGuard};

use super::{BucketIdentity, PageError, PageRequest, PageSource, Position, RawPage};
use crate::object::S3Object;

const TOKEN_PREFIX: &str = "fake-token";

/// A handle to one fake bucket: clones share its keys, faults and request
/// log, so a test keeps a handle to the fake it gave away.
#[derive(Clone)]
pub(crate) struct FakeKeyspace {
    identity: BucketIdentity,
    page_size: usize,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    keys: BTreeSet<String>,
    faults: Vec<Fault>,
    requests: Vec<FakeRequest>,
}

/// A request the fake received, in arrival order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FakeRequest {
    List(PageRequest),
    Head(String),
}

/// Which run of page numbers a listing request belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lineage {
    /// Started with no position; resumed only by tokens.
    Token,
    /// Started with `StartAfter`; its tokens continue it.
    StartAfter,
}

impl Lineage {
    fn tag(self) -> &'static str {
        match self {
            Self::Token => "t",
            Self::StartAfter => "sa",
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "t" => Some(Self::Token),
            "sa" => Some(Self::StartAfter),
            _ => None,
        }
    }
}

/// One request to fail, once.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Fault {
    Page {
        prefix: String,
        delimiter: Option<String>,
        max_keys: Option<i32>,
        lineage: Lineage,
        page: usize,
    },
    Head {
        key: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Entry {
    Object(String),
    CommonPrefix(String),
}

impl Entry {
    fn name(&self) -> &str {
        match self {
            Self::Object(name) | Self::CommonPrefix(name) => name,
        }
    }
}

impl FakeKeyspace {
    pub(crate) fn new<I>(keys: I, page_size: usize) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        assert!(page_size > 0, "a page holds at least one entry");
        Self {
            identity: BucketIdentity {
                name: "fake-bucket".to_owned(),
                region: None,
                endpoint: None,
            },
            page_size,
            state: Arc::new(Mutex::new(State {
                keys: keys.into_iter().map(Into::into).collect(),
                ..State::default()
            })),
        }
    }

    /// Fail the next request for page `page` (0-based) of the token
    /// lineage of the listing of `prefix` with `delimiter`, made with
    /// `max_keys` (`None` for a full page). A single-page request is page 0
    /// of its own `max_keys`.
    pub(crate) fn fail_page(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: Option<i32>,
        page: usize,
    ) {
        self.push_page_fault(prefix, delimiter, max_keys, Lineage::Token, page);
    }

    /// Fail the next request for page `page` of a `StartAfter` lineage of
    /// the listing of `prefix`: page 0 is the `StartAfter` request itself,
    /// and later pages are the tokens that continue it.
    pub(crate) fn fail_start_after(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: Option<i32>,
        page: usize,
    ) {
        self.push_page_fault(prefix, delimiter, max_keys, Lineage::StartAfter, page);
    }

    fn push_page_fault(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: Option<i32>,
        lineage: Lineage,
        page: usize,
    ) {
        self.lock().faults.push(Fault::Page {
            prefix: prefix.to_owned(),
            delimiter: delimiter.map(str::to_owned),
            max_keys,
            lineage,
            page,
        });
    }

    /// Fail the next HeadObject for `key`.
    pub(crate) fn fail_head(&self, key: &str) {
        self.lock().faults.push(Fault::Head {
            key: key.to_owned(),
        });
    }

    /// Remove every fault that has not fired yet, and say how many there
    /// were.
    pub(crate) fn clear_faults(&self) -> usize {
        std::mem::take(&mut self.lock().faults).len()
    }

    /// How many injected faults have not fired yet.
    pub(crate) fn pending_faults(&self) -> usize {
        self.lock().faults.len()
    }

    /// Add `key` to the bucket. Later requests, including ones resumed by
    /// a token, see it.
    pub(crate) fn insert(&self, key: &str) {
        self.lock().keys.insert(key.to_owned());
    }

    /// Remove `key` from the bucket.
    pub(crate) fn remove(&self, key: &str) {
        self.lock().keys.remove(key);
    }

    /// The bucket's keys, in order.
    pub(crate) fn keys(&self) -> Vec<String> {
        self.lock().keys.iter().cloned().collect()
    }

    /// Every request received so far, including failed ones.
    pub(crate) fn requests(&self) -> Vec<FakeRequest> {
        self.lock().requests.clone()
    }

    /// Fail this request the next time it is made: the page of its listing
    /// it asks for, or the head of its key.
    pub(crate) fn fail_request(&self, request: &FakeRequest) -> Result<(), PageError> {
        match request {
            FakeRequest::List(PageRequest {
                prefix,
                delimiter,
                max_keys,
                position,
            }) => {
                let (lineage, page) = match position {
                    None => (Lineage::Token, 0),
                    Some(Position::StartAfter(_)) => (Lineage::StartAfter, 0),
                    Some(Position::Token(token)) => {
                        let (lineage, page, _) = parse_token(token)?;
                        (lineage, page)
                    }
                };
                self.push_page_fault(prefix, delimiter.as_deref(), *max_keys, lineage, page);
            }
            FakeRequest::Head(key) => self.fail_head(key),
        }
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock()
    }

    fn page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        let PageRequest {
            prefix,
            delimiter,
            max_keys,
            position,
        } = request;
        let mut state = self.lock();
        state.requests.push(FakeRequest::List(request.clone()));

        let delimiter = match delimiter.as_deref() {
            Some("") => return Err(fake_error("the fake refuses an empty delimiter")),
            d => d,
        };
        let limit = match max_keys {
            None => self.page_size,
            Some(n) if *n > 0 => self
                .page_size
                .min(usize::try_from(*n).unwrap_or(usize::MAX)),
            Some(n) => return Err(fake_error(&format!("the fake refuses max_keys {n}"))),
        };
        let (lineage, page_number, after) = match position {
            None => (Lineage::Token, 0, None),
            Some(Position::Token(token)) => {
                let (lineage, page, after) = parse_token(token)?;
                (lineage, page, Some(after))
            }
            Some(Position::StartAfter(_)) if delimiter.is_some() => {
                return Err(fake_error(
                    "the fake refuses StartAfter with a delimiter: AWS doesn't document how they combine",
                ));
            }
            Some(Position::StartAfter(_)) => (Lineage::StartAfter, 0, None),
        };

        let fault = Fault::Page {
            prefix: prefix.clone(),
            delimiter: delimiter.map(str::to_owned),
            max_keys: *max_keys,
            lineage,
            page: page_number,
        };
        if let Some(i) = state.faults.iter().position(|f| *f == fault) {
            state.faults.remove(i);
            return Err(fake_error(&format!(
                "injected fault: page {page_number} ({lineage:?} lineage) of {prefix:?} with delimiter {delimiter:?}"
            )));
        }

        let start_after = match position {
            Some(Position::StartAfter(key)) => Some(key.as_str()),
            Some(Position::Token(_)) | None => None,
        };
        let keys = state
            .keys
            .iter()
            .filter(|k| k.starts_with(prefix.as_str()))
            .filter(|k| start_after.is_none_or(|s| k.as_str() > s));
        let mut remaining = group(keys, prefix, delimiter)
            .into_iter()
            .filter(|e| after.as_deref().is_none_or(|a| e.name() > a));
        let entries: Vec<Entry> = remaining.by_ref().take(limit).collect();
        let is_truncated = remaining.next().is_some();
        let next_token = match entries.last() {
            Some(last) if is_truncated => Some(token(lineage, page_number + 1, last.name())),
            Some(_) | None => None,
        };

        let mut objects = Vec::new();
        let mut common_prefixes = Vec::new();
        for entry in entries {
            match entry {
                Entry::Object(key) => objects.push(fake_object(key)),
                Entry::CommonPrefix(p) => common_prefixes.push(p),
            }
        }
        Ok(RawPage {
            key_count: objects.len() + common_prefixes.len(),
            objects,
            common_prefixes,
            is_truncated,
            next_token,
        })
    }

    fn head(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        let mut state = self.lock();
        state.requests.push(FakeRequest::Head(key.to_owned()));
        let fault = Fault::Head {
            key: key.to_owned(),
        };
        if let Some(i) = state.faults.iter().position(|f| *f == fault) {
            state.faults.remove(i);
            return Err(fake_error(&format!("injected fault: head of {key:?}")));
        }
        Ok(state
            .keys
            .contains(key)
            .then(|| fake_object(key.to_owned())))
    }
}

impl PageSource for FakeKeyspace {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        self.page(request)
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        self.head(key)
    }

    fn page_size(&self) -> usize {
        self.page_size
    }

    fn identity(&self) -> &BucketIdentity {
        &self.identity
    }
}

/// One level of `keys` (all under `prefix`, in order) as S3 lists it.
fn group<'a>(
    keys: impl Iterator<Item = &'a String>,
    prefix: &str,
    delimiter: Option<&str>,
) -> Vec<Entry> {
    let mut entries: Vec<Entry> = keys
        .map(|key| {
            let rest = &key[prefix.len()..];
            match delimiter.and_then(|d| rest.find(d).map(|i| i + d.len())) {
                Some(end) => Entry::CommonPrefix(key[..prefix.len() + end].to_owned()),
                None => Entry::Object(key.clone()),
            }
        })
        .collect();
    // Keys sharing a common prefix are adjacent, so this leaves each once.
    entries.dedup();
    entries
}

fn token(lineage: Lineage, page: usize, after: &str) -> String {
    format!("{TOKEN_PREFIX}:{}:{page}:{after}", lineage.tag())
}

fn parse_token(token: &str) -> Result<(Lineage, usize, String), PageError> {
    let invalid = || fake_error(&format!("invalid continuation token {token:?}"));
    let rest = token
        .strip_prefix(TOKEN_PREFIX)
        .and_then(|r| r.strip_prefix(':'))
        .ok_or_else(invalid)?;
    let (lineage, rest) = rest.split_once(':').ok_or_else(invalid)?;
    let lineage = Lineage::from_tag(lineage).ok_or_else(invalid)?;
    let (page, after) = rest.split_once(':').ok_or_else(invalid)?;
    let page = page.parse().map_err(|_| invalid())?;
    Ok((lineage, page, after.to_owned()))
}

fn fake_error(message: &str) -> PageError {
    PageError::Fake(message.to_owned())
}

fn fake_object(key: String) -> S3Object {
    S3Object {
        key,
        size: 0,
        last_modified: DateTime::from_secs(0),
        etag: None,
        storage_class: None,
        checksum_algorithms: None,
        restore_status: None,
    }
}

// Shared with the integration suite, which runs the same cases against
// versitygw.
#[cfg(test)]
#[path = "../../tests/common/listing_cases.rs"]
mod listing_cases;

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;
    use crate::listing::{ListedPage, ListingError, PageEnd, Pages};

    fn keys(page: &RawPage) -> Vec<&str> {
        page.objects.iter().map(|o| o.key.as_str()).collect()
    }

    /// Each known-answer case, listed twice: through `Pages` with the
    /// fake's page size set to the case's `max_keys`, and with explicit
    /// `max_keys` requests to a fake whose pages are larger.
    #[tokio::test]
    async fn fake_lists_known_answer_cases() {
        assert!(!listing_cases::CASES.is_empty());
        for case in listing_cases::CASES {
            let max_keys = usize::try_from(case.max_keys).unwrap();
            let start = case.start_after.map(|k| Position::StartAfter(k.to_owned()));

            let fake = Arc::new(FakeKeyspace::new(case.keys.iter().copied(), max_keys));
            let mut pages = Pages::new(fake, case.prefix, case.delimiter, start.clone());
            let mut by_page_size = Vec::new();
            // Bounded, so a token that doesn't advance fails the count
            // instead of listing forever.
            while by_page_size.len() <= case.pages.len()
                && let Some(page) = pages.next().await
            {
                let ListedPage { page, end } =
                    page.unwrap_or_else(|e| panic!("{}: {e:#}", case.name));
                check!(
                    matches!(end, PageEnd::More(_)) == page.is_truncated,
                    "{}",
                    case.name
                );
                by_page_size.push(page);
            }
            check_case(case, "page size", &by_page_size);

            let fake = FakeKeyspace::new(case.keys.iter().copied(), 1000);
            let mut by_max_keys = Vec::new();
            let mut position = start;
            while by_max_keys.len() <= case.pages.len() {
                let page = fake
                    .page(&PageRequest {
                        prefix: case.prefix.to_owned(),
                        delimiter: case.delimiter.map(str::to_owned),
                        max_keys: Some(case.max_keys),
                        position,
                    })
                    .unwrap_or_else(|e| panic!("{}: {e:#}", case.name));
                position = page.next_token.clone().map(Position::Token);
                by_max_keys.push(page);
                if position.is_none() {
                    break;
                }
            }
            check_case(case, "max_keys", &by_max_keys);
        }
    }

    fn check_case(case: &listing_cases::ListingCase, mode: &str, got: &[RawPage]) {
        let name = case.name;
        check!(got.len() == case.pages.len(), "{name} by {mode}");
        for (i, (got, want)) in got.iter().zip(case.pages).enumerate() {
            let last = i + 1 == case.pages.len();
            check!(keys(got) == want.objects, "{name} by {mode}, page {i}");
            check!(
                got.common_prefixes == want.common_prefixes,
                "{name} by {mode}, page {i}"
            );
            check!(got.is_truncated == !last, "{name} by {mode}, page {i}");
            check!(
                got.next_token.is_some() == !last,
                "{name} by {mode}, page {i}"
            );
            check!(
                got.key_count == want.objects.len() + want.common_prefixes.len(),
                "{name} by {mode}, page {i}"
            );
        }
    }

    /// A fault fails its page once, and a resume from the previous page's
    /// token reaches the same page.
    #[tokio::test]
    async fn fault_fails_one_request_for_its_page() {
        let fake = Arc::new(FakeKeyspace::new(["a/1", "a/2", "a/3", "b/1"], 1));
        fake.fail_page("a/", None, None, 1);

        let mut pages = Pages::new(Arc::clone(&fake), "a/", None, None);
        let first = pages.next().await.unwrap().unwrap();
        check!(keys(&first.page) == ["a/1"]);
        let failed = pages.next().await.unwrap();
        check!(matches!(failed, Err(ListingError::Failed { .. })));
        check!(pages.next().await.is_none());

        // The fault fired once: the same page now succeeds, resumed from
        // the token the first page returned.
        let PageEnd::More(token) = first.end else {
            panic!("first page should continue, got {:?}", first.end);
        };
        let mut resumed = Pages::new(Arc::clone(&fake), "a/", None, Some(Position::Token(token)));
        let second = resumed.next().await.unwrap().unwrap();
        check!(keys(&second.page) == ["a/2"]);

        fake.fail_head("a/1");
        check!(fake.head("a/1").is_err());
        check!(fake.head("a/1").unwrap().is_some());
        check!(fake.head("a/9").unwrap().is_none());
    }

    #[tokio::test]
    async fn fake_refuses_start_after_with_a_delimiter() {
        let fake = FakeKeyspace::new(["a/1", "a/2"], 10);
        let request = PageRequest {
            prefix: String::new(),
            delimiter: Some("/".to_owned()),
            max_keys: None,
            position: Some(Position::StartAfter("a/".to_owned())),
        };
        let Err(PageError::Fake(message)) = fake.page(&request) else {
            panic!("expected the fake to refuse the request");
        };
        check!(message.contains("StartAfter with a delimiter"));
    }

    fn request(max_keys: Option<i32>, position: Option<Position>) -> PageRequest {
        PageRequest {
            prefix: "a/".to_owned(),
            delimiter: None,
            max_keys,
            position,
        }
    }

    /// An existence check (`max_keys` 1), a probe (`max_keys` n) and a
    /// listing's first page (unset) are three fault addresses: a fault on
    /// one leaves the others alone.
    #[test]
    fn max_keys_is_part_of_the_fault_address() {
        let fake = FakeKeyspace::new(["a/1", "a/2", "a/3"], 2);
        let kinds = [Some(1), Some(1000), None];
        for target in kinds {
            fake.fail_page("a/", None, target, 0);
            for other in kinds.into_iter().filter(|k| *k != target) {
                check!(
                    fake.page(&request(other, None)).is_ok(),
                    "{target:?} vs {other:?}"
                );
            }
            check!(fake.page(&request(target, None)).is_err(), "{target:?}");
            check!(fake.clear_faults() == 0);
        }
    }

    /// A fault on page `N` of the token lineage never fires inside a
    /// `StartAfter` lineage, at its first page or at a later one, and a
    /// `StartAfter` fault fires only in its own lineage.
    #[test]
    fn a_start_after_lineage_has_its_own_fault_addresses() {
        let fake = FakeKeyspace::new(["a/1", "a/2", "a/3", "a/4"], 1);
        let start_after = || request(None, Some(Position::StartAfter("a/1".to_owned())));

        fake.fail_page("a/", None, None, 0);
        fake.fail_page("a/", None, None, 1);
        let first = fake.page(&start_after()).unwrap();
        check!(keys(&first) == ["a/2"]);
        let token = first.next_token.clone().unwrap();
        let second = fake
            .page(&request(None, Some(Position::Token(token))))
            .unwrap();
        check!(keys(&second) == ["a/3"]);
        check!(
            fake.clear_faults() == 2,
            "the token-lineage faults never fired"
        );

        fake.fail_start_after("a/", None, None, 0);
        fake.fail_start_after("a/", None, None, 1);
        let token_first = fake.page(&request(None, None)).unwrap();
        let token = token_first.next_token.clone().unwrap();
        check!(
            fake.page(&request(None, Some(Position::Token(token))))
                .is_ok()
        );
        check!(
            fake.clear_faults() == 2,
            "the StartAfter faults fired outside their lineage"
        );

        fake.fail_start_after("a/", None, None, 1);
        let first = fake.page(&start_after()).unwrap();
        let token = first.next_token.clone().unwrap();
        check!(
            fake.page(&request(None, Some(Position::Token(token))))
                .is_err()
        );

        // `fail_request` maps a request back to its own address.
        let again = start_after();
        fake.fail_request(&FakeRequest::List(again.clone()))
            .unwrap();
        check!(fake.page(&request(None, None)).is_ok());
        check!(fake.page(&again).is_err());
    }
}
