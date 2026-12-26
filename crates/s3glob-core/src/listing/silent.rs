//! A [`PageSource`] over the fake that asks through a real `Retrier`, for tests of
//! an S3 that gives some requests no answer, or asks them to slow down.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use aws_sdk_s3::error::{ErrorMetadata, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
use parking_lot::Mutex;

use super::fake::FakeKeyspace;
use super::{BucketIdentity, PageError, PageRequest, PageSource, RawPage};
use crate::object::S3Object;
use crate::retry::{Retrier, RetryError, reset_attempt, service_error_of, silent_attempt};

/// What comes of an attempt that isn't answered as it should be.
#[derive(Debug, Clone, Copy)]
pub enum Fails {
    /// Its connection is lost.
    Reset,
    /// Nothing comes for a minute.
    Silent,
    /// S3 asks it to slow down, and to wait so long.
    SlowDown(Duration),
}

/// An S3 that is silent about some prefixes and keys and answers the rest.
pub struct SilentAbout {
    fake: FakeKeyspace,
    about: Vec<String>,
    /// What comes of the first attempts for a prefix or a key.
    first: Mutex<BTreeMap<String, VecDeque<Fails>>>,
    retrier: Retrier,
}

impl SilentAbout {
    /// It has answered something.
    pub async fn new(about: &[&str]) -> Self {
        Self::with_keys(&["a/d/k", "b/d/k", "c/d/k"], about).await
    }

    /// `about` are prefixes, and keys after "HEAD ".
    pub async fn with_keys(keys: &[&str], about: &[&str]) -> Self {
        let retrier = Retrier::new(100, 10, Duration::from_secs(20));
        Self::through(retrier, keys, about).await
    }

    pub async fn through(retrier: Retrier, keys: &[&str], about: &[&str]) -> Self {
        let keys: Vec<String> = keys.iter().map(|it| (*it).to_owned()).collect();
        let source = SilentAbout {
            fake: FakeKeyspace::new(keys, 1),
            about: about.iter().map(|it| (*it).to_owned()).collect(),
            first: Mutex::default(),
            retrier,
        };
        let first = source.answer("a first request", HeadObjectError::generic);
        first.await.expect("nothing is silent about it");
        source
    }

    /// This comes of the first attempts for `what`, one after the other.
    pub fn fails_first(self, what: &str, fails: &[Fails]) -> Self {
        let fails = fails.iter().copied().collect();
        self.first.lock().insert(what.to_owned(), fails);
        self
    }

    /// A listing's request for `prefix`, without a page.
    #[cfg(test)]
    pub(crate) async fn ask(&self, prefix: &str) -> Result<(), RetryError<ListObjectsV2Error>> {
        self.answer(prefix, ListObjectsV2Error::generic).await
    }

    async fn answer<E>(
        &self,
        what: &str,
        generic: fn(ErrorMetadata) -> E,
    ) -> Result<(), RetryError<E>>
    where
        E: ProvideErrorMetadata + std::error::Error + 'static,
    {
        let is_silent = self.about.iter().any(|it| it == what);
        let attempt = || async {
            let fails = (self.first.lock().get_mut(what)).and_then(VecDeque::pop_front);
            match fails.or(is_silent.then_some(Fails::Silent)) {
                None => Ok(()),
                Some(Fails::Reset) => reset_attempt().await,
                Some(Fails::Silent) => silent_attempt().await,
                Some(Fails::SlowDown(wait)) => {
                    let wait = wait.as_millis().to_string();
                    let slow_down: SdkError<E, _> =
                        service_error_of(generic, 503, Some("SlowDown"), Some(&wait));
                    Err(slow_down)
                }
            }
        };
        self.retrier.send(attempt).await
    }
}

impl PageSource for SilentAbout {
    async fn list_page(&self, request: &PageRequest) -> Result<RawPage, PageError> {
        let answer = self.answer(&request.prefix, ListObjectsV2Error::generic);
        answer.await.map_err(PageError::List)?;
        self.fake.list_page(request).await
    }

    async fn head_object(&self, key: &str) -> Result<Option<S3Object>, PageError> {
        let what = format!("HEAD {key}");
        let answer = self.answer(&what, HeadObjectError::generic);
        answer.await.map_err(PageError::Head)?;
        self.fake.head_object(key).await
    }

    fn page_size(&self) -> usize {
        self.fake.page_size()
    }

    fn identity(&self) -> &BucketIdentity {
        self.fake.identity()
    }
}
