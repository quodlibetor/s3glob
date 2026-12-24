//! The query log: the file that the apps append the queries they run to, and
//! read when they start (ARCHITECTURE.md § TUI § History § *History across
//! runs*).
//!
//! [`LogLine`] is what a line holds, and [`Place`] whose it is. [`last_lines`]
//! is the one decider for what the log says: [`newest`] of one place, and
//! [`saved`] of all, for the start screen. [`Files`] makes every call on the
//! files, and only the task that [`start`] spawns uses it, on the blocking
//! pool: a disk that doesn't answer holds up nothing else.
//!
//! Several apps share the files. An append takes no lock, and is one write in
//! append mode, which the system places whole at the end. A lock is only for
//! the rotation.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::{DirBuilder, File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aws_types::os_shim_internal::Env;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::{mpsc, oneshot};
use tracing::debug;
use url::Url;

use crate::connect::{Access, Asked};
use crate::credential_process;
use crate::listing::BucketIdentity;
use crate::options::{GlobalOpts, PatternArg, pattern_text, split_pattern};
use crate::run_control::{ErrorPolicy, Lost, RunControl};
use crate::session::Clock;
use crate::session::history::{Ended, Log, Partial, Past, RanAt};
use crate::settings::{Settings, named};
use crate::spawn::{run_blocking, spawn_until_cancelled};

/// A log larger than this is rotated when an app starts.
const LOG_LIMIT: u64 = 1 << 20;

/// The most that is read of each file. Only a rotation that keeps failing, or
/// a file that isn't ours, is larger.
const READ_LIMIT: u64 = 8 << 20;

/// The most past queries an app shows: it copies its whole history after
/// every input.
const PAST_SHOWN: usize = 1000;

/// The longest search, in bytes, that the start screen shows. A key ends at
/// 1,024, and a glob that was picked from one has three for each character that
/// it escapes, which leaves a bucket's name and the choices of a typed glob as
/// much again. Each frame measures what it cuts, so a longer one, which only a
/// damaged or a hostile log has, would hold up the screen.
const SAVED_LIMIT: usize = 4096;

/// Whose queries an app shows: the bucket's name, and its endpoint's scheme,
/// host and port, `None` for AWS's own. An endpoint can hold a password, in
/// its user information, path or query string, so the only one ever written
/// comes from [`Place::of`]. One read back is only compared with that, and
/// shown on the start screen if it is what [`Place::of`] would give.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct Place {
    bucket: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
}

impl Place {
    /// `None` when the endpoint names no host.
    pub(crate) fn of(identity: &BucketIdentity) -> Option<Self> {
        let BucketIdentity {
            name,
            region: _,
            endpoint,
        } = identity;
        let endpoint = match endpoint {
            None => None,
            Some(endpoint) => {
                let origin = Url::parse(endpoint).ok()?.origin();
                Some(origin.is_tuple().then(|| origin.ascii_serialization())?)
            }
        };
        Some(Place {
            bucket: name.clone(),
            endpoint,
        })
    }

    pub(crate) fn bucket(&self) -> &str {
        &self.bucket
    }

    /// `None` is AWS's own.
    pub(crate) fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref()
    }
}

/// One line. A field's meaning never changes: a new meaning gets a new name.
#[derive(Serialize, Deserialize)]
struct LogLine {
    /// Only for the words' age: which line is newer is its place in the log.
    #[serde(with = "rfc3339")]
    at: RanAt,
    #[serde(flatten)]
    place: Place,
    glob: String,
    matches: usize,
    end: End,
    /// `None` when the line doesn't say: an older s3glob wrote it, or a later
    /// one a value that this one doesn't know. It doesn't mean the usual
    /// credentials. Every line written says.
    #[serde(default, deserialize_with = "if_known")]
    sign_in: Option<SignIn>,
    #[serde(flatten)]
    asked: SavedSettings,
}

/// What a line says of the settings that its search ran with, all but the
/// endpoint, which its [`Place`] has. Each is `None` when the line doesn't say,
/// as `sign_in` is. Every line written says all of them, the plain ones too, so
/// that it keeps its meaning if a default changes.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct SavedSettings {
    /// The one that was asked first, whatever it came from, and not where S3
    /// said the bucket is.
    #[serde(default, deserialize_with = "region_if_known")]
    pub(crate) region: Option<String>,
    #[serde(default, deserialize_with = "if_known")]
    pub(crate) path_style: Option<bool>,
    #[serde(default, deserialize_with = "if_known")]
    pub(crate) delimiter: Option<char>,
    #[serde(default, deserialize_with = "if_known")]
    pub(crate) cross_delim: Option<bool>,
}

impl SavedSettings {
    fn of(settings: &Settings, asked: &Asked) -> Self {
        let Settings {
            // It can hold a password.
            endpoint: _,
            path_style,
            // It may be as found, which is no name.
            region: _,
            delimiter,
            cross_delim,
        } = settings;
        SavedSettings {
            region: Some(asked.name.clone()),
            path_style: Some(*path_style),
            delimiter: Some(*delimiter),
            cross_delim: Some(*cross_delim),
        }
    }
}

/// What was chosen to sign the requests with, not what that came to: no
/// credential is written, and of `~/.aws` at most a profile's name.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(Debug))]
enum SignIn {
    /// The SDK's own chain, with no profile chosen for it: `AWS_PROFILE` names
    /// none, or keys in the environment come before it.
    #[serde(rename = "usual")]
    Usual,
    /// No credentials.
    #[serde(rename = "none")]
    Unsigned,
    /// The profile of `~/.aws` with this name.
    #[serde(rename = "profile")]
    Profile(String),
}

impl SignIn {
    /// What the line of a search that signs as `access` says, in the
    /// environment `env`. Under the usual credentials, the profile that
    /// `AWS_PROFILE` chose is named: a row picked later then uses it, whatever
    /// that app's environment has.
    fn of(access: Access, env: &Env) -> Self {
        match access {
            Access::Usual => {
                credential_process::usual_profile(env).map_or(SignIn::Usual, SignIn::Profile)
            }
            Access::Profile(name) => SignIn::Profile(name),
            Access::Unsigned => SignIn::Unsigned,
        }
    }

    fn into_access(self) -> Access {
        match self {
            SignIn::Usual => Access::Usual,
            SignIn::Profile(name) => Access::Profile(name),
            SignIn::Unsigned => Access::Unsigned,
        }
    }
}

/// `None` for a value that this s3glob doesn't know, so that its line still
/// shows.
fn if_known<'de, T: DeserializeOwned, D: Deserializer<'de>>(
    from: D,
) -> Result<Option<T>, D::Error> {
    let said = serde_json::Value::deserialize(from)?;
    Ok(T::deserialize(said).ok())
}

/// The longest region, in bytes: it is one label of a host's name. A longer one,
/// which only a damaged or a hostile log has, would be measured in each frame.
const REGION_LIMIT: usize = 63;

fn region_if_known<'de, D: Deserializer<'de>>(from: D) -> Result<Option<String>, D::Error> {
    let region: Option<String> = if_known(from)?;
    Ok(region.filter(|region| named(region).is_some() && region.len() <= REGION_LIMIT))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum End {
    Complete,
    Cancelled,
    Failed,
}

mod rfc3339 {
    use serde::{Deserialize as _, Deserializer, Serializer, de};

    use super::RanAt;

    pub(super) fn serialize<S: Serializer>(at: &RanAt, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(&at.rfc3339())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<RanAt, D::Error> {
        let text = String::deserialize(from)?;
        RanAt::parse(&text).ok_or_else(|| de::Error::custom("not a time"))
    }
}

impl LogLine {
    fn new(place: &Place, sign_in: SignIn, asked: SavedSettings, past: Past) -> Self {
        let Past {
            glob,
            matches,
            ended,
            ran_at,
        } = past;
        LogLine {
            at: ran_at,
            place: place.clone(),
            glob,
            matches,
            end: match ended {
                Ended::Complete => End::Complete,
                Ended::Incomplete(Partial::Cancelled) => End::Cancelled,
                Ended::Incomplete(Partial::Failed) => End::Failed,
            },
            sign_in: Some(sign_in),
            asked,
        }
    }

    /// `None` for a line that is torn, another program's or a later version's.
    fn read(line: &[u8]) -> Option<Self> {
        let line: LogLine = serde_json::from_slice(line).ok()?;
        (!line.glob.is_empty()).then_some(line)
    }

    /// Whether it is of a search that can be opened by its text. A damaged
    /// line's could name another bucket than its own, and an endpoint that
    /// [`Place::of`] never gives could hold a password.
    fn reads_back(&self) -> bool {
        let Place { bucket, endpoint } = &self.place;
        if bucket.len() + self.glob.len() > SAVED_LIMIT {
            return false;
        }
        let of_itself = Place::of(&BucketIdentity {
            name: bucket.clone(),
            region: None,
            endpoint: endpoint.clone(),
        });
        let text = pattern_text(bucket, &self.glob);
        of_itself.as_ref() == Some(&self.place)
            && split_pattern(&text).is_ok_and(|named| {
                let PatternArg { bucket, glob } = named;
                bucket == self.place.bucket && glob.as_ref() == Some(&self.glob)
            })
    }

    fn into_saved(self) -> Saved {
        Saved {
            place: self.place.clone(),
            access: self.sign_in.clone().map(SignIn::into_access),
            settings: self.asked.clone(),
            past: self.into_past(),
        }
    }

    fn into_past(self) -> Past {
        let LogLine {
            at,
            place: _,
            glob,
            matches,
            end,
            sign_in: _,
            asked: _,
        } = self;
        Past {
            glob,
            matches,
            ended: match end {
                End::Complete => Ended::Complete,
                End::Cancelled => Ended::Incomplete(Partial::Cancelled),
                End::Failed => Ended::Incomplete(Partial::Failed),
            },
            ran_at: at,
        }
    }
}

/// What the log says of `place`: the last line of each glob, the newest
/// first, and at most `most` of them.
fn newest(place: &Place, old: &[u8], current: &[u8], most: usize) -> Vec<Past> {
    last_lines(old, current, |line| line.place == *place)
        .take(most)
        .map(LogLine::into_past)
        .collect()
}

/// A search that an earlier app ran, in any bucket.
#[derive(Clone)]
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(crate) struct Saved {
    pub(crate) place: Place,
    /// `None` when its line doesn't say.
    pub(crate) access: Option<Access>,
    pub(crate) settings: SavedSettings,
    pub(crate) past: Past,
}

impl Saved {
    /// The text that names it, as a person would type it.
    pub(crate) fn text(&self) -> String {
        pattern_text(&self.place.bucket, &self.past.glob)
    }
}

/// What the log says of every place: the last line of each search, the newest
/// first, and at most `most` of them.
fn saved(old: &[u8], current: &[u8], most: usize) -> Vec<Saved> {
    last_lines(old, current, LogLine::reads_back)
        .take(most)
        .map(LogLine::into_saved)
        .collect()
}

/// As [`saved`], of a log's text.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn saved_in(log: &str) -> Vec<Saved> {
    saved(b"", log.as_bytes(), PAST_SHOWN)
}

/// The last line of each glob of a place, of those that `shown` keeps, the
/// newest first. The others go before anything is counted, or they would hide
/// these or use up the caller's limit.
fn last_lines<'a>(
    old: &'a [u8],
    current: &'a [u8],
    shown: impl Fn(&LogLine) -> bool + 'a,
) -> impl Iterator<Item = LogLine> + 'a {
    let lines = [old, current]
        .into_iter()
        .flat_map(|file| file.split(|&b| b == b'\n'));
    let mut seen = HashSet::new();
    lines
        .rev()
        .filter_map(LogLine::read)
        .filter(move |line| shown(line))
        .filter(move |line| seen.insert((line.place.clone(), line.glob.clone())))
}

/// The person's own log, or `None` when it is turned off or the system names
/// no place for it. No test may call it (`clippy.toml`).
pub fn path(opts: &GlobalOpts) -> Option<PathBuf> {
    if !opts.history() {
        return None;
    }
    let state = state_dir(std::env::consts::OS, |name| std::env::var_os(name))?;
    Some(log_in(&state))
}

/// The directory the system keeps an app's state in: the first of these that
/// is set and absolute. `os` is as [`std::env::consts::OS`] has it.
///
/// Not `std::env::home_dir`: it falls back to the password file, so a test
/// that cleared its environment would find the person's own log.
fn state_dir(os: &str, env: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let absolute = |name| env(name).map(PathBuf::from).filter(|dir| dir.is_absolute());
    match os {
        "windows" => absolute("LOCALAPPDATA"),
        _ => absolute("XDG_STATE_HOME").or_else(|| {
            let home = absolute("HOME")?;
            Some(match os {
                "macos" => home.join("Library/Application Support"),
                _ => home.join(".local/state"),
            })
        }),
    }
}

/// The log in the system's directory.
fn log_in(state: &Path) -> PathBuf {
    state.join("s3glob").join("queries.jsonl")
}

/// The log's files, and how much of them there may be.
#[derive(Clone)]
struct Files {
    log: PathBuf,
    /// What the log was before its last rotation.
    old: PathBuf,
    /// Held while the log is rotated.
    lock: PathBuf,
    /// [`LOG_LIMIT`], [`READ_LIMIT`] and [`PAST_SHOWN`], but in a test.
    limit: u64,
    read_limit: u64,
    shown: usize,
}

/// A call on a file that failed.
struct Failure {
    file: PathBuf,
    error: io::Error,
}

impl Failure {
    fn tell(&self) {
        let Failure { file, error } = self;
        debug!("the query log {} can't be used: {error}", file.display());
    }
}

impl Files {
    fn new(log: PathBuf) -> Self {
        Files {
            old: log.with_file_name("queries.old.jsonl"),
            lock: log.with_file_name("queries.lock"),
            log,
            limit: LOG_LIMIT,
            read_limit: READ_LIMIT,
            shown: PAST_SHOWN,
        }
    }

    /// What the files say of `place`, and each that couldn't be read.
    fn read(&self, place: &Place) -> (Vec<Past>, Vec<Failure>) {
        self.read_with(place, || {})
    }

    /// As [`Self::read`], doing `between` once the first file is read. The
    /// log comes first: a rotation in between then gives the same lines
    /// twice, where the other order would miss them all.
    fn read_with(&self, place: &Place, between: impl FnOnce()) -> (Vec<Past>, Vec<Failure>) {
        let (old, current, failed) = self.texts(between);
        (newest(place, &old, &current, self.shown), failed)
    }

    /// What the files say of every place, and each that couldn't be read.
    fn saved(&self) -> (Vec<Saved>, Vec<Failure>) {
        let (old, current, failed) = self.texts(|| {});
        (saved(&old, &current, self.shown), failed)
    }

    /// The old file and the log, doing `between` once the first is read.
    fn texts(&self, between: impl FnOnce()) -> (Vec<u8>, Vec<u8>, Vec<Failure>) {
        let mut failed = Vec::new();
        let mut read = |file: &Path| {
            read_end(file, self.read_limit).unwrap_or_else(|error| {
                failed.push(Failure {
                    file: file.to_owned(),
                    error,
                });
                Vec::new()
            })
        };
        let current = read(&self.log);
        between();
        let old = read(&self.old);
        (old, current, failed)
    }

    /// Put the log in the old file's place, if it is too big. With the lock
    /// taken it is left for a later start.
    fn rotate(&self) -> Result<(), Failure> {
        self.rotate_with(self.is_big(), File::try_lock)
    }

    /// As [`Self::rotate`], for a log that was found `big`, taking the lock
    /// with `try_lock`.
    fn rotate_with(
        &self,
        big: bool,
        try_lock: impl FnOnce(&File) -> Result<(), TryLockError>,
    ) -> Result<(), Failure> {
        if !big {
            return Ok(());
        }
        let lock = create(OpenOptions::new().write(true), &self.lock)?;
        match try_lock(&lock) {
            Ok(()) => {}
            // Another app is rotating it.
            Err(TryLockError::WouldBlock) => return Ok(()),
            Err(TryLockError::Error(error)) => return Err(failure(&self.lock)(error)),
        }
        // Another app may have rotated it since. A second rename would put
        // the new, small log over the full one.
        if !self.is_big() {
            return Ok(());
        }
        std::fs::rename(&self.log, &self.old).map_err(failure(&self.log))
    }

    fn is_big(&self) -> bool {
        std::fs::metadata(&self.log).is_ok_and(|log| log.is_file() && log.len() > self.limit)
    }

    /// Add `line` in one write. It starts with a newline, so that a line cut
    /// short by a full disk spoils only itself.
    fn append(&self, line: &LogLine) -> Result<(), Failure> {
        let failed = failure(&self.log);
        let mut text = vec![b'\n'];
        if let Err(e) = serde_json::to_writer(&mut text, line) {
            return Err(failed(e.into()));
        }
        let mut log = create(OpenOptions::new().append(true), &self.log)?;
        // Not `write_all`: the rest, in a second write, could land after
        // another app's line.
        match log.write(&text) {
            Ok(n) if n == text.len() => Ok(()),
            Ok(_) => Err(failed(io::ErrorKind::WriteZero.into())),
            Err(e) => Err(failed(e)),
        }
    }
}

fn failure(file: &Path) -> impl Fn(io::Error) -> Failure {
    let file = file.to_owned();
    move |error| Failure {
        file: file.clone(),
        error,
    }
}

/// The last `most` bytes of `file`, from the start of a line. One that isn't
/// there is empty.
fn read_end(file: &Path, most: u64) -> io::Result<Vec<u8>> {
    let mut file = match File::open(file) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        file => file?,
    };
    let about = file.metadata()?;
    // Only a regular file has a size, and can be read from the middle.
    let skipped = if about.is_file() {
        about.len().saturating_sub(most)
    } else {
        0
    };
    if skipped > 0 {
        file.seek(SeekFrom::Start(skipped))?;
    }
    let mut text = Vec::new();
    file.take(most).read_to_end(&mut text)?;
    if skipped > 0 {
        let line = text.iter().position(|&b| b == b'\n');
        text.drain(..line.unwrap_or(text.len()));
    }
    Ok(text)
}

/// Open `file`, making it and its directories if they aren't there, for the
/// user alone: a glob can hold a key's text.
fn create(options: &mut OpenOptions, file: &Path) -> Result<File, Failure> {
    options.create(true);
    let mut dirs = DirBuilder::new();
    dirs.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
        options.mode(0o600);
        dirs.mode(0o700);
    }
    match options.open(file) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if let Some(dir) = file.parent() {
                dirs.create(dir).map_err(failure(dir))?;
            }
            options.open(file)
        }
        opened => opened,
    }
    .map_err(failure(file))
}

/// Read the searches of every place from the log at `path`, in a task of `run`.
/// It writes nothing. Must be called inside a tokio runtime.
pub(crate) fn read_saved(path: PathBuf, run: &RunControl) -> oneshot::Receiver<Vec<Saved>> {
    let (read, saved) = oneshot::channel();
    let token = run.root_token().clone();
    let files = Files::new(path);
    let work = async move {
        let (saved, failed) = run_blocking(&token, Lost::Query, move || files.saved()).await;
        failed.iter().for_each(Failure::tell);
        // The app may have ended.
        let _ = read.send(saved);
    };
    let _task = spawn_until_cancelled(run.root_token(), Lost::Query, work);
    saved
}

/// The task that reads the log, then writes to it.
pub(crate) struct QueryLog {
    /// What the log held for the app's place. It never comes from a disk that
    /// doesn't answer.
    pub(crate) past: oneshot::Receiver<Vec<Past>>,
    /// Drained once the [`Log`] is gone and all that it was sent is written.
    pub(crate) run: RunControl,
}

/// Start the task on the log at `path`, for the queries of `place`, whose
/// requests are signed with `access` and which run with `settings`, in a bucket
/// that was `asked` for first in that region. Must be called inside a tokio
/// runtime.
pub(crate) fn start(
    path: PathBuf,
    place: Place,
    access: Access,
    settings: &Settings,
    asked: &Asked,
    clock: Arc<dyn Clock>,
) -> (Log, QueryLog) {
    let (queue, queued) = mpsc::unbounded_channel();
    let (read, past) = oneshot::channel();
    let run = RunControl::new(ErrorPolicy::KeepGoing);
    let line = {
        let sign_in = SignIn::of(access, &Env::real());
        let (place, asked) = (place.clone(), SavedSettings::of(settings, asked));
        move |past| LogLine::new(&place, sign_in.clone(), asked.clone(), past)
    };
    let work = keep(Files::new(path), place, line, run.clone(), read, queued);
    // Nothing reads this run's losses: the panic itself is reported.
    let _task = spawn_until_cancelled(run.root_token(), Lost::Query, work);
    run.seal();
    (Log { queue, clock }, QueryLog { past, run })
}

/// Read the log, rotate it, then append the `line` of what is queued until the
/// queue's sender is gone, one call at a time.
async fn keep(
    files: Files,
    place: Place,
    line: impl Fn(Past) -> LogLine,
    run: RunControl,
    read: oneshot::Sender<Vec<Past>>,
    mut queued: mpsc::UnboundedReceiver<Past>,
) {
    let mut said = false;
    // A warning would greet each quit on a home that can't be written to.
    let mut say = |failure: Failure| {
        if !said {
            said = true;
            failure.tell();
        }
    };
    let (past, failed) = {
        let files = files.clone();
        run_blocking(run.root_token(), Lost::Query, move || files.read(&place)).await
    };
    failed.into_iter().for_each(&mut say);
    // The app may have ended.
    let _ = read.send(past);
    let rotated = {
        let files = files.clone();
        run_blocking(run.root_token(), Lost::Query, move || files.rotate()).await
    };
    rotated.unwrap_or_else(&mut say);
    while let Some(past) = queued.recv().await {
        let line = line(past);
        let files = files.clone();
        let added = run_blocking(run.root_token(), Lost::Query, move || files.append(&line)).await;
        added.unwrap_or_else(&mut say);
    }
}

#[cfg(test)]
mod tests;
