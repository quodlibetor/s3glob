//! What s3glob adds to the SDK's `credential_process`, by which a profile
//! names a helper program that prints credentials: its errors say what went
//! wrong and nothing that the helper printed ([`Unquoted`]), and one run at a
//! time serves a whole connection ([`OneRun`]). The SDK starts the helper and
//! reads its output. ARCHITECTURE.md § *Credentials* has the rules.

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use aws_config::SdkConfig;
use aws_config::profile::{Profile, ProfileSet};
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{
    ProvideCredentials, Result as ProviderResult, SharedCredentialsProvider, future,
};
use aws_sdk_s3::config::IdentityCache;
use aws_types::os_shim_internal::Env;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};
use tracing::debug;

use crate::connect::Access;
use crate::run_control::{ErrorPolicy, Lost, RunControl};
use crate::spawn::spawn_until_cancelled;

/// How long a run may take. The helper may ask for a code or open a browser,
/// and the SDK's own limit, about six seconds here, is too short for a person.
const HELPER_LIMIT: Duration = Duration::from_secs(60);

/// How long after a renewal has failed it is run once more.
const AGAIN_AFTER: Duration = Duration::from_secs(1);

/// How long a failure answers. The identity cache lets the requests that
/// waited for a run ask one by one after it, and each would start another.
const FAILURE_ANSWERS_FOR: Duration = Duration::from_secs(1);

/// How long credentials that nobody has taken are kept: as long as the identity
/// cache keeps those that name no expiry.
const UNTAKEN_KEPT_FOR: Duration = Duration::from_secs(15 * 60);

/// What a connection's helper does, for each run of the connection: its identity
/// cache lets one request ask for credentials, and the others wait for that one,
/// whatever run they are of.
#[derive(Debug, Clone, Default)]
pub(crate) struct HelperRuns(Arc<Mutex<LastRun>>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum LastRun {
    #[default]
    None,
    Runs,
    Ended(Instant),
}

impl HelperRuns {
    pub(crate) fn last(&self) -> LastRun {
        *self.0.lock()
    }

    pub(crate) fn begin(&self) -> HelperRunning {
        *self.0.lock() = LastRun::Runs;
        HelperRunning(self.clone())
    }
}

/// While this is there, the helper runs.
pub(crate) struct HelperRunning(HelperRuns);

impl Drop for HelperRunning {
    fn drop(&mut self) {
        *self.0.0.lock() = LastRun::Ended(Instant::now());
    }
}

/// Whether credentials come from a program that s3glob starts.
#[derive(Debug, Clone)]
pub(crate) enum Helper {
    Yes(HelperRuns),
    No,
}

/// Why the profile's `credential_process` gave no credentials, in words that
/// quote nothing it printed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HelperFailed {
    words: String,
    still_runs: bool,
}

impl HelperFailed {
    /// Whether it was given up: nothing stops its process then.
    pub(crate) fn still_runs(&self) -> bool {
        self.still_runs
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn sample(words: &str, still_runs: bool) -> Self {
        HelperFailed {
            words: words.to_owned(),
            still_runs,
        }
    }
}

impl fmt::Display for HelperFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.words)
    }
}

impl Error for HelperFailed {}

/// `config`, with credentials that quote no helper, and run it once at a time.
/// One without any, as under `--no-sign-request`, is returned as it is.
/// `profiles` are those of `access`.
pub(crate) fn guard(
    config: SdkConfig,
    access: &Access,
    profiles: Option<&ProfileSet>,
) -> (SdkConfig, Helper) {
    let asks_profile = match access {
        Access::Usual => !has_keys(&Env::real()),
        Access::Profile(_) => true,
        Access::Unsigned => false,
    };
    let helper = if asks_profile && profiles.is_some_and(names_a_helper) {
        Helper::Yes(HelperRuns::default())
    } else {
        Helper::No
    };
    (guard_for(config, &helper), helper)
}

/// Whether the environment has the keys that the SDK's chain takes before any
/// profile's.
fn has_keys(env: &Env) -> bool {
    let set = |name| env.get(name).is_ok_and(|value| !value.trim().is_empty());
    set("AWS_ACCESS_KEY_ID") && (set("AWS_SECRET_ACCESS_KEY") || set("SECRET_ACCESS_KEY"))
}

/// The profile that `AWS_PROFILE` names, if the chain comes to it.
pub(crate) fn usual_profile(env: &Env) -> Option<String> {
    let name = env.get("AWS_PROFILE").ok()?;
    (!name.is_empty() && !has_keys(env)).then_some(name)
}

fn guard_for(config: SdkConfig, helper: &Helper) -> SdkConfig {
    let Some(inner) = config.credentials_provider() else {
        return config;
    };
    let unquoted = Unquoted(inner);
    let builder = config.into_builder();
    // Only with a helper: the SDK's limit is what ends the wait for a machine
    // role's address where nothing answers there.
    let Helper::Yes(runs) = helper else {
        return builder
            .credentials_provider(SharedCredentialsProvider::new(unquoted))
            .build();
    };
    debug!(limit = ?HELPER_LIMIT, "the profile has a credential_process");
    // Past two runs and the pause between them: the limit is each run's.
    let past_ours = HELPER_LIMIT * 4;
    let guard = OneRun::new(unquoted, runs.clone());
    builder
        .credentials_provider(SharedCredentialsProvider::new(guard))
        .identity_cache(IdentityCache::lazy().load_timeout(past_ours).build())
        .build()
}

/// Whether the selected profile, or one that it takes its credentials from,
/// has a `credential_process`.
fn names_a_helper(profiles: &ProfileSet) -> bool {
    credential_profiles(profiles).any(|profile| profile.get("credential_process").is_some())
}

/// The selected profile and those that it takes its credentials from, each
/// once, as far as they are there.
pub(crate) fn credential_profiles(profiles: &ProfileSet) -> impl Iterator<Item = &Profile> {
    let mut seen = HashSet::new();
    let first = profiles.get_profile(profiles.selected_profile());
    let chain = std::iter::successors(first, |profile| {
        profiles.get_profile(profile.get("source_profile")?)
    });
    chain.take_while(move |profile| seen.insert(profile.name()))
}

/// The SDK's chain, with the errors of a helper in words that quote nothing.
#[derive(Clone, Debug)]
struct Unquoted(SharedCredentialsProvider);

impl Unquoted {
    async fn credentials(&self) -> ProviderResult {
        self.0
            .provide_credentials()
            .await
            .map_err(|err| match helper_failure(&err) {
                Some(words) => CredentialsError::provider_error(HelperFailed {
                    words,
                    still_runs: false,
                }),
                None => err,
            })
    }
}

impl ProvideCredentials for Unquoted {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.credentials())
    }
}

/// How a run ended.
#[derive(Clone, Debug)]
struct Answer {
    at: Instant,
    credentials: Result<Credentials, Failure>,
}

/// One failure, for all that it answers.
#[derive(Clone, Debug)]
struct Failure(Arc<CredentialsError>);

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Error for Failure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

/// `None` until the run ends. Closed with no answer if its task panicked.
type Run = watch::Receiver<Option<Answer>>;

/// At most one run at a time, whoever asks and whoever stops waiting.
#[derive(Debug)]
struct OneRun {
    inner: Unquoted,
    runs: HelperRuns,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// In flight, ended with credentials that nobody has taken, or failed.
    latest: Option<Run>,
    /// Whether the connection has had credentials, so that a run is a renewal.
    renews: bool,
}

impl OneRun {
    fn new(inner: Unquoted, runs: HelperRuns) -> Self {
        OneRun {
            inner,
            runs,
            state: Mutex::default(),
        }
    }

    /// The run that answers who asks now, started if there is none.
    fn join(&self) -> Run {
        let mut state = self.state.lock();
        if let Some(run) = &state.latest {
            // Before the answer is read, or one given in between is missed.
            let closed = run.has_changed().is_err();
            let (answers, succeeded) = match &*run.borrow() {
                None => (!closed, false),
                Some(Answer {
                    at,
                    credentials: Err(_),
                }) => (at.elapsed() < FAILURE_ANSWERS_FOR, false),
                Some(Answer {
                    at,
                    credentials: Ok(kept),
                }) => {
                    let expired = kept.expiry().is_some_and(|at| at <= SystemTime::now());
                    (!expired && at.elapsed() < UNTAKEN_KEPT_FOR, true)
                }
            };
            if answers {
                return run.clone();
            }
            state.renews |= succeeded;
        }
        let (tell, run) = watch::channel(None);
        let (inner, runs, renews) = (self.inner.clone(), self.runs.clone(), state.renews);
        let work = async move {
            let credentials = run_helper(&inner, &runs, renews).await;
            let at = Instant::now();
            // An error is that the connection is gone.
            let _ = tell.send(Some(Answer { at, credentials }));
        };
        // A run of its own, for nobody to drain or cancel: a query that ends
        // doesn't end it, and one that quits doesn't wait for it.
        let control = RunControl::new(ErrorPolicy::KeepGoing);
        let _task = spawn_until_cancelled(control.root_token(), Lost::Query, work);
        state.latest = Some(run.clone());
        run
    }

    async fn credentials(&self) -> ProviderResult {
        let mut run = self.join();
        let answer = match run.wait_for(Option::is_some).await {
            Ok(answer) => answer.clone(),
            Err(_closed) => None,
        };
        let Some(Answer { at: _, credentials }) = answer else {
            let words = "s3glob failed while it waited for credential_process";
            return Err(CredentialsError::provider_error(words));
        };
        match credentials {
            Ok(credentials) => {
                let mut state = self.state.lock();
                state.renews = true;
                // The identity cache has them now, and asks again only for others.
                if state.latest.as_ref().is_some_and(|l| l.same_channel(&run)) {
                    state.latest = None;
                }
                Ok(credentials)
            }
            Err(failure) => Err(CredentialsError::provider_error(failure)),
        }
    }
}

impl ProvideCredentials for OneRun {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.credentials())
    }
}

/// Run the helper, and once more if a renewal fails.
async fn run_helper(
    inner: &Unquoted,
    runs: &HelperRuns,
    renews: bool,
) -> Result<Credentials, Failure> {
    let _running = runs.begin();
    let mut answer = timeout(HELPER_LIMIT, inner.credentials()).await;
    // Not one that is given up: its process is still there.
    if renews && matches!(answer, Ok(Err(_))) {
        debug!("credentials were not renewed: running credential_process once more");
        sleep(AGAIN_AFTER).await;
        answer = timeout(HELPER_LIMIT, inner.credentials()).await;
    }
    let given_up = |_| {
        Err(CredentialsError::provider_error(HelperFailed {
            words: format!(
                "the profile's credential_process, and any role it is for, gave no credentials \
                 within {HELPER_LIMIT:?}"
            ),
            still_runs: true,
        }))
    };
    answer
        .unwrap_or_else(given_up)
        .map_err(|err| Failure(Arc::new(err)))
}

/// The words for a failure of the helper, or `None` for any other: a machine
/// role's too begins "Error retrieving credentials".
///
/// The SDK's own quote the helper's stderr whole and parts of its stdout, and
/// either can hold a secret. They are only a string, so this reads it, and
/// passes on nothing but the exit status and the name of a missing field.
fn helper_failure(err: &CredentialsError) -> Option<String> {
    let mut cause: &dyn Error = err;
    while let Some(source) = cause.source() {
        cause = source;
    }
    let said = cause.to_string();
    let said = said.strip_prefix("Error retrieving credentials")?;
    let said = said
        .strip_prefix(": external process")
        .or_else(|| said.strip_prefix(" from external process"))?;
    let ended = said
        .strip_prefix(" exited with code ")
        .and_then(|rest| rest.split_once(". Stderr: "));
    if let Some((status, _)) = ended {
        // What `sh` exits with when it can't start the program.
        let why = if status.ends_with(": 127") {
            "its program was not found; give the full path in your AWS config"
        } else if status.ends_with(": 126") {
            "its program can't be run"
        } else {
            "what it said can hold a secret, so run it yourself to see that"
        };
        return Some(format!("credential_process failed with {status}: {why}"));
    }
    let missing = said
        .split_once("could not parse response: Expected field `")
        .and_then(|(_, rest)| rest.split_once('`'));
    Some(match missing {
        Some((field, _)) => {
            format!("credential_process printed credentials with no {field}")
        }
        None if said.contains("could not") => {
            "credential_process did not print credentials in the JSON form that AWS defines"
                .to_owned()
        }
        None => "credential_process could not be run".to_owned(),
    })
}

#[cfg(all(test, unix))]
mod tests {
    use std::path::Path;

    use assert_fs::TempDir;
    use assert2::check;
    use aws_config::profile::ProfileFileCredentialsProvider;
    use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
    use aws_sdk_s3::Client;
    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::config::{BehaviorVersion, Region};
    use aws_sdk_s3::error::DisplayErrorContext;
    use aws_smithy_types::DateTime;
    use aws_smithy_types::date_time::Format;
    use aws_types::os_shim_internal::Fs;
    use futures::future::join_all;
    use rstest::rstest;

    use super::*;

    fn files(config: &str) -> EnvConfigFiles {
        EnvConfigFiles::builder()
            .with_contents(EnvConfigFileKind::Config, config)
            .build()
    }

    /// The config of a profile that has `script` as its helper, which first
    /// writes a line to `runs`. The tests' own environment has no part in it.
    async fn config(runs: &Path, script: &str) -> SdkConfig {
        let command = format!("echo ran >> {}; {script}", runs.display());
        let files = files(&format!("[profile p]\ncredential_process = {command}\n"));
        let provider = ProfileFileCredentialsProvider::builder()
            .profile_files(files.clone())
            .profile_name("p")
            .build();
        aws_config::defaults(BehaviorVersion::latest())
            .profile_files(files)
            .profile_name("p")
            .region(Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:9")
            .credentials_provider(provider)
            .retry_config(RetryConfig::disabled())
            .load()
            .await
    }

    async fn client(runs: &Path, script: &str) -> Client {
        let helper = Helper::Yes(HelperRuns::default());
        Client::new(&guard_for(config(runs, script).await, &helper))
    }

    async fn one_run(runs: &Path, script: &str) -> OneRun {
        let config = config(runs, script).await;
        let inner = Unquoted(config.credentials_provider().unwrap());
        OneRun::new(inner, HelperRuns::default())
    }

    async fn error(client: &Client) -> String {
        let err = client.head_bucket().bucket("b").send().await.unwrap_err();
        DisplayErrorContext(err).to_string()
    }

    fn count(runs: &Path) -> usize {
        std::fs::read_to_string(runs).map_or(0, |runs| runs.lines().count())
    }

    /// Shell that prints credentials which expire so many seconds from now.
    /// Within ten seconds of it, the identity cache asks for new ones at each
    /// request.
    fn prints(expire: i64) -> String {
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let expiry = i64::try_from(now.unwrap().as_secs()).unwrap() + expire;
        let expiry = DateTime::from_secs(expiry).fmt(Format::DateTime).unwrap();
        format!(
            r#"echo '{{"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "s", "Expiration": "{expiry}"}}'"#
        )
    }

    /// The clock is paused, so it goes on to the next timer as soon as all
    /// there is to wait for is the helper.
    #[tokio::test(start_paused = true)]
    async fn a_helper_that_never_ends_is_given_up_by_name() {
        let home = TempDir::new().unwrap();
        let client = client(&home.path().join("runs"), "exec sleep 5").await;
        let before = Instant::now();
        // One who goes away has used some of the run's time.
        let gone = timeout(HELPER_LIMIT / 2, error(&client)).await;
        check!(gone.is_err());
        let said = error(&client).await;
        check!(said.contains("credential_process, and any role it is for, gave no credentials"));
        check!(before.elapsed() == HELPER_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_that_is_given_up_is_not_run_again() {
        let home = TempDir::new().unwrap();
        let guard = one_run(&home.path().join("runs"), "exec sleep 5").await;
        guard.state.lock().renews = true;
        let before = Instant::now();
        check!(guard.credentials().await.is_err());
        check!(before.elapsed() == HELPER_LIMIT);
    }

    #[tokio::test]
    async fn a_first_run_that_fails_counts_at_once_for_a_second() {
        let home = TempDir::new().unwrap();
        let runs = home.path().join("runs");
        let client = client(&runs, "exit 3").await;
        for said in join_all((0..20).map(|_| error(&client))).await {
            check!(said.contains("credential_process failed with exit status: 3"));
        }
        check!(count(&runs) == 1);
        // Only for the jump: a paused clock would pass the helper's limit too.
        tokio::time::pause();
        tokio::time::advance(FAILURE_ANSWERS_FOR).await;
        tokio::time::resume();
        error(&client).await;
        check!(count(&runs) == 2);
    }

    /// Requests with credentials fail to connect: no bucket is there.
    #[rstest]
    #[case::once(3, 0)]
    #[case::each_time(9, 20)]
    #[tokio::test]
    async fn a_renewal_that_fails_is_run_once_more(#[case] works: usize, #[case] lost: usize) {
        let home = TempDir::new().unwrap();
        let runs = home.path().join("runs");
        let (file, short, long) = (runs.display(), prints(4), prints(3600));
        let script = home.path().join("helper");
        let text = format!(
            "n=$(wc -l < {file})\n[ $n = 1 ] && {short} && exit\n[ $n -lt {works} ] && exit 3\n{long}\n"
        );
        std::fs::write(&script, text).unwrap();
        let client = client(&runs, &format!("sh {}", script.display())).await;
        check!(!error(&client).await.contains("credential_process"));
        check!(count(&runs) == 1);
        let said = join_all((0..20).map(|_| error(&client))).await;
        let refused = said.iter().filter(|s| s.contains("exit status: 3")).count();
        check!(refused == lost);
        check!(count(&runs) == 3);
    }

    #[tokio::test]
    async fn a_run_outlives_who_asked_and_answers_the_next() {
        let home = TempDir::new().unwrap();
        let (runs, go) = (home.path().join("runs"), home.path().join("go"));
        let held = format!(
            "until [ -e {} ]; do sleep 0.01; done; {}",
            go.display(),
            prints(3600)
        );
        let guard = one_run(&runs, &held).await;
        for _ in 0..5 {
            let asked = timeout(Duration::from_millis(20), guard.credentials());
            check!(asked.await.is_err());
        }
        check!(guard.runs.last() == LastRun::Runs);
        std::fs::write(&go, "").unwrap();
        let mut run = guard.join();
        run.wait_for(Option::is_some).await.unwrap();
        check!(matches!(guard.runs.last(), LastRun::Ended(_)));
        // It ended with nobody there, and is given out once.
        check!(guard.credentials().await.is_ok());
        check!(count(&runs) == 1);
        check!(guard.credentials().await.is_ok());
        check!(count(&runs) == 2);
    }

    #[tokio::test]
    async fn an_answer_that_expired_untaken_is_not_given() {
        let home = TempDir::new().unwrap();
        let runs = home.path().join("runs");
        let guard = one_run(&runs, &prints(-3600)).await;
        guard.join().wait_for(Option::is_some).await.unwrap();
        check!(guard.credentials().await.is_ok());
        check!(count(&runs) == 2);
    }

    #[tokio::test]
    async fn an_untaken_answer_is_not_kept_for_long() {
        let home = TempDir::new().unwrap();
        let runs = home.path().join("runs");
        let no_expiry = r#"echo '{"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "s"}'"#;
        let guard = one_run(&runs, no_expiry).await;
        guard.join().wait_for(Option::is_some).await.unwrap();
        for (later, ran) in [(UNTAKEN_KEPT_FOR / 2, 1), (UNTAKEN_KEPT_FOR / 2, 2)] {
            tokio::time::pause();
            tokio::time::advance(later).await;
            // Or the clock would go on to the limit while the helper runs.
            tokio::time::resume();
            guard.join().wait_for(Option::is_some).await.unwrap();
            check!(count(&runs) == ran);
        }
    }

    /// As when a program quits.
    #[test]
    fn the_runtimes_end_does_not_wait_for_a_run() {
        let home = TempDir::new().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let guard = one_run(&home.path().join("runs"), "exec sleep 5").await;
            let asked = timeout(Duration::from_millis(20), guard.credentials());
            check!(asked.await.is_err());
        });
        let before = std::time::Instant::now();
        drop(runtime);
        check!(before.elapsed() < Duration::from_secs(3));
    }

    /// `AWS_PROFILE` is named only where the chain comes to it.
    #[test]
    fn the_usual_profile_is_the_one_that_is_used() {
        let named = |vars: &[(&str, &str)]| usual_profile(&Env::from_slice(vars));
        let profile = ("AWS_PROFILE", "work");
        let keys = [("AWS_ACCESS_KEY_ID", "k"), ("AWS_SECRET_ACCESS_KEY", "s")];
        assert_eq!(named(&[profile]).as_deref(), Some("work"));
        assert_eq!(named(&[profile, keys[0]]).as_deref(), Some("work"));
        assert_eq!(named(&[profile, keys[0], keys[1]]), None);
        assert_eq!(named(&[("AWS_PROFILE", "")]), None);
        assert_eq!(named(&[]), None);
    }

    #[tokio::test]
    async fn a_helper_is_found_where_the_credentials_come_from() {
        let config = "[profile own]\ncredential_process = x\n\
            [profile role]\nrole_arn = r\nsource_profile = own\n\
            [profile loop]\nsource_profile = loop2\n\
            [profile loop2]\nsource_profile = loop\n\
            [profile keys]\naws_access_key_id = a\n";
        for (name, has) in [
            ("own", true),
            ("role", true),
            ("loop", false),
            ("keys", false),
            ("no-such", false),
        ] {
            let profiles = aws_config::profile::load(
                &Fs::real(),
                &Env::real(),
                &files(config),
                Some(name.into()),
            )
            .await
            .unwrap();
            check!(names_a_helper(&profiles) == has, "{name}");
        }
    }
}
