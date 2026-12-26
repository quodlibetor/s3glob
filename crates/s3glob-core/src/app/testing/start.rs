//! A start screen under test: the log and the profiles are given as they would
//! be read, and each attempt to connect ends as the test says.

use std::collections::BTreeSet;
use std::path::PathBuf;

use clap::Parser as _;
use futures_util::future::BoxFuture;
use tokio::sync::{mpsc, oneshot};

use super::super::line_edit::Keymap;
use super::super::start::{HelperGate, Input, Kept, Sources, Start, StartConfig, StartViewport};
#[cfg(test)]
use crate::connect::Access;
use crate::connect::{
    Asked, BadEndpoint, BadRegion, Buckets, Connected, Profiles, Refusal, Refused, RegionFrom,
    SsoLogin, Tried, Variables, Wanted, WantedBuckets, new_retrier,
};
use crate::credential_process::HelperFailed;
use crate::download::fake::FakeS3;
use crate::listing::BucketIdentity;
use crate::options::{GlobalOpts, GuiOpts};
use crate::query_log::{self, Place};
use crate::settings::Endpoint;

/// An hour after the last search of [`LOG`].
pub const START_NOW: u64 = 1_798_131_732;

/// The log of a person who has been using s3glob, the newest line last.
pub const LOG: &str = r#"
{"at":"2026-12-22T17:02:12Z","bucket":"scratch","endpoint":"http://minio:9000","glob":"tmp/*","matches":3,"end":"complete","sign_in":"usual"}
{"at":"2026-12-23T17:02:12Z","bucket":"team-data","glob":"exports/**","matches":87,"end":"failed","sign_in":{"profile":"work"}}
{"at":"2026-12-24T12:02:12Z","bucket":"logs","glob":"2025-12-*/api/**/error-*.json.gz","matches":1204,"end":"complete","sign_in":"usual"}
{"at":"2026-12-24T15:02:12Z","bucket":"noaa-goes16","glob":"ABI-L1b-RadC/2026/001/*/OR_ABI-L1b-RadC-M6C01_G16*.nc","matches":24,"end":"complete","sign_in":"none"}
{"at":"2026-12-24T16:02:12Z","bucket":"logs","glob":"2026-*/*.gz","matches":42,"end":"complete"}
"#;

/// What holds the other end of a [`Start`].
pub struct StartProbe {
    attempts: mpsc::UnboundedReceiver<Attempted>,
    lists: mpsc::UnboundedReceiver<AskedForBuckets>,
    saved: Option<oneshot::Sender<Vec<query_log::Saved>>>,
    profiles: Option<oneshot::Sender<Profiles>>,
}

/// An attempt for the account's buckets that the screen has begun.
pub struct AskedForBuckets {
    pub(crate) wanted: WantedBuckets,
    gate: HelperGate,
    answer: oneshot::Sender<Result<Buckets, Refused>>,
}

/// An attempt to open a bucket that the screen has begun.
pub struct Attempted {
    pub(crate) wanted: Wanted,
    /// What it does until it is answered.
    asks: Option<oneshot::Sender<BoxFuture<'static, ()>>>,
    gate: HelperGate,
    answer: oneshot::Sender<Result<Connected, Refused>>,
}

/// A screen of an app that has these keys, which keeps a history or doesn't.
/// Must be called inside a tokio runtime.
pub fn start(
    history: bool,
    unsigned_only: bool,
    keymap: Keymap,
    viewport: StartViewport,
) -> (Start, StartProbe) {
    let unsigned = unsigned_only.then_some("--no-sign-request");
    let flags: Vec<&str> = unsigned.into_iter().collect();
    start_with_flags(&flags, history, keymap, viewport)
}

/// As [`start`], of an app that was started with these flags.
pub fn start_with_flags(
    flags: &[&str],
    history: bool,
    keymap: Keymap,
    viewport: StartViewport,
) -> (Start, StartProbe) {
    over(kept_of(flags, keymap), history, viewport)
}

/// As [`start`], of an app whose environment says these regions.
#[cfg(test)]
pub(crate) fn start_under(
    variables: Variables,
    keymap: Keymap,
    viewport: StartViewport,
) -> (Start, StartProbe) {
    over_these(variables, kept_of(&[], keymap), true, viewport)
}

fn kept_of(flags: &[&str], keymap: Keymap) -> Kept {
    let opts = GuiOpts::parse_from(["s3glob-gui"].iter().chain(flags)).global;
    Kept::of(StartConfig {
        retrier: new_retrier(&opts).unwrap(),
        opts,
        log: None,
        keymap,
        first: None,
    })
}

/// The screen after an open bucket, `Start::again`, whose readings the test
/// answers too.
pub fn start_again(
    kept: Kept,
    text: String,
    history: bool,
    viewport: StartViewport,
) -> (Start, StartProbe) {
    let (start, probe) = over(kept, history, viewport);
    (start.with_text(text), probe)
}

fn over(kept: Kept, history: bool, viewport: StartViewport) -> (Start, StartProbe) {
    over_these(Variables::default(), kept, history, viewport)
}

fn over_these(
    variables: Variables,
    kept: Kept,
    history: bool,
    viewport: StartViewport,
) -> (Start, StartProbe) {
    let (log, saved) = oneshot::channel();
    let (names, profiles) = oneshot::channel();
    let (begun, attempts) = mpsc::unbounded_channel();
    let (listing, lists) = mpsc::unbounded_channel();
    let sources = Sources {
        saved: history.then_some(saved),
        profiles,
        variables,
        usual_profile: None,
        connect: Box::new(move |wanted, gate| {
            let (answer, answered) = oneshot::channel();
            let (asks, asked) = oneshot::channel::<BoxFuture<'static, ()>>();
            let _ = begun.send(Attempted {
                wanted,
                asks: Some(asks),
                gate,
                answer,
            });
            let asks = async {
                if let Ok(asks) = asked.await {
                    asks.await;
                }
                std::future::pending::<()>().await
            };
            // A test that drops the answer has the attempt panic.
            Box::pin(async move {
                tokio::select! {
                    answered = answered => answered.unwrap(),
                    () = asks => unreachable!(),
                }
            })
        }),
        buckets: Box::new(move |wanted, gate| {
            let (answer, answered) = oneshot::channel();
            let _ = listing.send(AskedForBuckets {
                wanted,
                gate,
                answer,
            });
            Box::pin(async move { answered.await.unwrap() })
        }),
    };
    let probe = StartProbe {
        attempts,
        lists,
        saved: history.then_some(log),
        profiles: Some(names),
    };
    (Start::over(sources, kept, viewport), probe)
}

/// One that opens `argument`, with no history.
pub fn start_given(argument: &str, keymap: Keymap, viewport: StartViewport) -> (Start, StartProbe) {
    let (mut start, probe) = start(false, false, keymap, viewport);
    start.open_first(argument.to_owned());
    (start, probe)
}

impl StartProbe {
    /// The log and `~/.aws` are read: the screen has this log's searches, and
    /// these profiles.
    pub async fn read(&mut self, start: &mut Start, log: &str, profiles: &[&str]) {
        let profiles: Vec<_> = profiles.iter().map(|name| (*name, None)).collect();
        self.read_all(start, log, Profiles::for_test("default", &profiles))
            .await;
    }

    /// As [`Self::read`], with profiles that say more.
    pub async fn read_all(&mut self, start: &mut Start, log: &str, profiles: Profiles) {
        self.read_log(start, log).await;
        self.read_profiles(start, profiles).await;
    }

    /// The first half of [`Self::read_all`].
    pub(crate) async fn read_log(&mut self, start: &mut Start, log: &str) {
        if let Some(saved) = self.saved.take() {
            let _ = saved.send(query_log::saved_in(log));
            let read = start.next_input().await;
            assert!(matches!(read, Input::Saved(_)));
            start.apply(read);
        }
    }

    /// The other.
    pub(crate) async fn read_profiles(&mut self, start: &mut Start, profiles: Profiles) {
        let _ = self.profiles.take().unwrap().send(profiles);
        let read = start.next_input().await;
        assert!(matches!(read, Input::Profiles(_)));
        start.apply(read);
    }

    /// The attempt that the last input began, if it did.
    pub fn attempted(&mut self) -> Option<Attempted> {
        self.attempts.try_recv().ok()
    }

    /// The same for the account's buckets.
    pub fn asked_for_buckets(&mut self) -> Option<AskedForBuckets> {
        self.lists.try_recv().ok()
    }
}

impl AskedForBuckets {
    /// The store has these buckets.
    pub fn answer(self, names: &[&str]) {
        let names = names.iter().map(|name| (*name).to_owned()).collect();
        self.answer_with(names, false);
    }

    /// As [`Self::answer`], of a store that may have `more`.
    pub fn answer_with(self, names: BTreeSet<String>, more: bool) {
        let WantedBuckets {
            access: _,
            settings,
            ran_in,
        } = &self.wanted;
        let asked = Asked::of(&settings.region, ran_in.as_ref(), super::plain_region());
        let origin = match &settings.endpoint {
            Endpoint::Typed(url) => url.origin(),
            Endpoint::AsSet | Endpoint::Aws => None,
        };
        let buckets = Buckets::of(self.wanted, asked, origin, names, more);
        let _ = self.answer.send(Ok(buckets));
    }

    /// It ends with the refusal at `index` of [`refusals_to_list`].
    pub fn refuse(self, index: usize) {
        let refusal = refusals_to_list().into_iter().nth(index).unwrap();
        let _ = self
            .answer
            .send(Err(Refused::before(Tried::Buckets, refusal)));
    }

    /// It panics.
    #[cfg(test)]
    pub(crate) fn fail(self) {
        drop(self.answer);
    }

    /// Whether nobody waits for it any more.
    #[cfg(test)]
    pub(crate) fn is_over(&self) -> bool {
        self.answer.is_closed()
    }

    /// As [`Attempted::at_helper`].
    pub fn at_helper(self) -> WithHelper {
        let answer = self.answer;
        WithHelper::of(self.gate, Tried::Buckets, move |refused| {
            let _ = answer.send(Err(refused));
        })
    }
}

impl Attempted {
    /// What it connects with, for an app's tests to look in.
    pub fn wanted(&self) -> String {
        let Wanted {
            arg: _,
            access,
            settings,
            was_at,
            ran_in,
        } = &self.wanted;
        format!("{access:?} {settings:?} {was_at:?} {ran_in:?}")
    }

    /// Have it do this.
    pub fn asks(&mut self, work: impl Future<Output = ()> + Send + 'static) {
        let _ = self.asks.take().unwrap().send(Box::pin(work));
    }

    /// The bucket answers.
    pub fn answer(self, opts: GlobalOpts) {
        self.answer_with_log(opts, None);
    }

    /// As [`Self::answer`], for an app whose query log this is.
    pub fn answer_with_log(self, opts: GlobalOpts, log: Option<PathBuf>) {
        let Attempted {
            wanted,
            asks: _,
            gate: _,
            answer,
        } = self;
        let Wanted {
            arg,
            access,
            settings,
            was_at: _,
            ran_in,
        } = wanted;
        let opts = opts.with(&settings);
        let bucket = FakeS3::default().bucket();
        let found = super::plain_region();
        let asked = Asked::of(&settings.region, ran_in.as_ref(), found);
        let endpoint = settings.endpoint;
        let connected = Connected::new(bucket, arg, access, endpoint, asked, opts, log);
        let _ = answer.send(Ok(connected));
    }

    /// It ends with the refusal at `index` of [`refusals_to_open`].
    pub fn refuse(self, index: usize) {
        let refusal = refusals_to_open().into_iter().nth(index).unwrap();
        let tried = Tried::Bucket(self.wanted.arg.bucket);
        let _ = self.answer.send(Err(Refused::before(tried, refusal)));
    }

    /// It panics.
    #[cfg(test)]
    pub(crate) fn fail(self) {
        drop(self.answer);
    }

    /// Whether nobody waits for it any more.
    #[cfg(test)]
    pub(crate) fn is_over(&self) -> bool {
        self.answer.is_closed()
    }

    /// It comes to a `credential_process`, and this is the answer of the app
    /// once it may run.
    pub fn at_helper(self) -> WithHelper {
        let answer = self.answer;
        let tried = Tried::Bucket(self.wanted.arg.bucket);
        WithHelper::of(self.gate, tried, move |refused| {
            let _ = answer.send(Err(refused));
        })
    }
}

/// An attempt that has a `credential_process` to run.
pub struct WithHelper {
    open: oneshot::Receiver<()>,
    tried: Tried,
    refuse: Box<dyn FnOnce(Refused) + Send>,
}

impl WithHelper {
    fn of(gate: HelperGate, tried: Tried, refuse: impl FnOnce(Refused) + Send + 'static) -> Self {
        let HelperGate { reached, open } = gate;
        reached.send(()).unwrap();
        WithHelper {
            open,
            tried,
            refuse: Box::new(refuse),
        }
    }

    /// Whether it may run now, which is asked until it may.
    pub fn runs(&mut self) -> bool {
        self.open.try_recv().is_ok()
    }

    /// As [`Attempted::refuse`].
    pub fn refuse(self, index: usize) {
        let refusal = refusals_to_open().into_iter().nth(index).unwrap();
        (self.refuse)(Refused::before(self.tried, refusal));
    }

    /// The program is given up, and goes on.
    pub fn give_up(self) {
        let refusal = Refusal::HelperFailed(HelperFailed::sample("it gave no credentials", true));
        (self.refuse)(Refused::before(self.tried, refusal));
    }
}

/// The refusal that leads to the region's field, for [`Attempted::refuse`].
pub fn wrong_region() -> usize {
    let refusals = refusals_to_open();
    let mut refusals = refusals.iter();
    let index = refusals.position(|refusal| *refusal == Refusal::WrongRegion);
    index.expect("it is one of them")
}

/// The refusal of a row's store that is another than now, as [`wrong_region`].
pub fn other_endpoint() -> usize {
    let refusals = refusals_to_open();
    let mut refusals = refusals.iter();
    let index = refusals.position(|refusal| matches!(refusal, Refusal::OtherEndpoint { .. }));
    index.expect("it is one of them")
}

/// One of every refusal, with texts of ordinary lengths: a new one fails to
/// compile in [`index_of`].
pub(crate) fn refusals_to_open() -> Vec<Refusal> {
    let minio = || Some("http://minio.internal.example:9000".to_owned());
    let bucket = || "noaa-goes16".to_owned();
    let place = |endpoint| {
        let identity = BucketIdentity {
            name: bucket(),
            region: None,
            endpoint,
        };
        Place::of(&identity).unwrap()
    };
    let detail = || {
        "InvalidAccessKeyId: The AWS Access Key Id you provided does not exist in our records."
            .to_owned()
    };
    let failed = |sso| Refusal::CredentialsFailed {
        detail: detail(),
        sso,
    };
    let asked = |name: &str| Asked {
        name: name.to_owned(),
        from: RegionFrom::Said,
    };
    let not_allowed = |signed| Refusal::NotAllowed {
        uri: "s3://noaa-goes16/ABI-L1b-RadC/2026/001/".to_owned(),
        signed,
    };
    let all = vec![
        Refusal::NoCredentials { profile: None },
        Refusal::NothingNamed,
        Refusal::NoSuchBucket { bucket: bucket() },
        not_allowed(true),
        not_allowed(false),
        // What the person named has the name of a key in it.
        Refusal::NotAllowed {
            uri: "s3://noaa-goes16/Tables/".to_owned(),
            signed: true,
        },
        Refusal::NotAllowed {
            uri: "s3://Tabs/logs/".to_owned(),
            signed: false,
        },
        Refusal::NoCredentials {
            profile: Some("work".to_owned()),
        },
        failed(SsoLogin::Unknown),
        failed(SsoLogin::No),
        failed(SsoLogin::Yes {
            profile: Some("work".to_owned()),
        }),
        Refusal::HelperFailed(HelperFailed::sample(
            "credential_process failed with exit status: 127: its program was not found; \
             give the full path in your AWS config",
            false,
        )),
        Refusal::Expired,
        Refusal::Rejected { detail: detail() },
        Refusal::Unreachable {
            endpoint: None,
            bucket_in_host: false,
            detail: "failed to lookup address information: Name or service not known".to_owned(),
        },
        Refusal::Unreachable {
            endpoint: minio(),
            bucket_in_host: true,
            detail: "Connection refused (os error 111) (still failing after 3 retries)".to_owned(),
        },
        Refusal::WrongRegion,
        Refusal::BadEndpoint(BadEndpoint::Typed),
        Refusal::BadEndpoint(BadEndpoint::Set),
        Refusal::BadEndpoint(BadEndpoint::Fips),
        Refusal::BadRegion {
            asked: asked("us east"),
            why: BadRegion::NotOne,
        },
        Refusal::BadRegion {
            asked: asked("cn-north-1"),
            why: BadRegion::NoFips,
        },
        Refusal::BadDelimiter,
        Refusal::BadName {
            bucket: "arn:aws:s3:::my-bucket".to_owned(),
            detail: "Invalid ARN: Unrecognized format: arn:aws:s3:::my-bucket (type: my-bucket)"
                .to_owned(),
        },
        Refusal::NotInPath {
            bucket: "evil--use1-az4--x-s3".to_owned(),
        },
        Refusal::NotInPath {
            bucket: format!("{}--op-s3", "a".repeat(56)),
        },
        Refusal::OtherEndpoint {
            was: place(minio()),
            now: None,
        },
        Refusal::OtherEndpoint {
            was: place(None),
            now: minio(),
        },
        Refusal::ListedElsewhere {
            was: minio(),
            now: Some("http://minio.elsewhere.example:9000".to_owned()),
        },
        Refusal::ListedElsewhere {
            was: None,
            now: minio(),
        },
        Refusal::Other { detail: detail() },
    ];
    let kinds: std::collections::BTreeSet<usize> = all.iter().map(index_of).collect();
    assert!(kinds.into_iter().eq(0..18));
    all
}

/// One of every refusal to list the account's buckets, for
/// [`AskedForBuckets::refuse`].
pub(crate) fn refusals_to_list() -> Vec<Refusal> {
    let can_be = |refusal: &Refusal| match refusal {
        Refusal::NoCredentials { .. }
        | Refusal::CredentialsFailed { .. }
        | Refusal::HelperFailed(_)
        | Refusal::Expired
        | Refusal::Rejected { .. }
        | Refusal::Unreachable {
            bucket_in_host: false,
            ..
        }
        | Refusal::WrongRegion
        | Refusal::BadEndpoint(_)
        | Refusal::BadRegion { .. }
        | Refusal::BadDelimiter
        | Refusal::UnsignedList
        | Refusal::MayNotList
        | Refusal::Other { .. } => true,
        Refusal::NothingNamed
        | Refusal::NoSuchBucket { .. }
        | Refusal::NotAllowed { .. }
        | Refusal::Unreachable {
            bucket_in_host: true,
            ..
        }
        | Refusal::BadName { .. }
        | Refusal::ListedElsewhere { .. }
        | Refusal::NotInPath { .. }
        | Refusal::OtherEndpoint { .. } => false,
    };
    let mut all = vec![Refusal::MayNotList, Refusal::UnsignedList];
    all.extend(refusals_to_open().into_iter().filter(can_be));
    all
}

/// How many refusals [`Attempted::refuse`] can give.
pub fn count_of_refusals() -> usize {
    refusals_to_open().len()
}

/// Fails to compile when `Refusal` gains a variant; add it to
/// [`refusals_to_open`] or [`refusals_to_list`] too.
fn index_of(refusal: &Refusal) -> usize {
    match refusal {
        Refusal::NothingNamed => 0,
        Refusal::NoSuchBucket { bucket: _ } => 1,
        Refusal::NotAllowed { uri: _, signed: _ } => 2,
        Refusal::NoCredentials { profile: _ } => 3,
        Refusal::CredentialsFailed { detail: _, sso: _ } => 4,
        Refusal::HelperFailed(_) => 5,
        Refusal::Expired => 6,
        Refusal::Rejected { detail: _ } => 7,
        Refusal::Unreachable {
            endpoint: _,
            bucket_in_host: _,
            detail: _,
        } => 8,
        Refusal::WrongRegion => 9,
        Refusal::BadEndpoint(BadEndpoint::Typed | BadEndpoint::Set | BadEndpoint::Fips) => 10,
        Refusal::BadRegion {
            asked: _,
            why: BadRegion::NotOne | BadRegion::NoFips,
        } => 14,
        Refusal::BadDelimiter => 15,
        Refusal::NotInPath { bucket: _ } => 16,
        Refusal::BadName {
            bucket: _,
            detail: _,
        } => 11,
        Refusal::OtherEndpoint { was: _, now: _ } => 12,
        Refusal::Other { detail: _ } => 13,
        Refusal::ListedElsewhere { was: _, now: _ } => 17,
        // Of `refusals_to_list` alone.
        Refusal::UnsignedList => 18,
        Refusal::MayNotList => 19,
    }
}

/// What the present choice of `start` is, for a test of the core.
#[cfg(test)]
pub(crate) fn access(start: &Start) -> Access {
    start.access().clone()
}
