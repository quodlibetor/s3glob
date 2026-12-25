//! The query log on real files, each test in a directory of its own.

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};

use assert_fs::TempDir;
use assert2::check;
use proptest::prelude::*;

use super::*;
use crate::connect::RegionFrom;
use crate::session::ListedAt;
use crate::settings::{Endpoint, RegionSaid, TypedUrl};

fn ran_at(secs: u64) -> RanAt {
    RanAt::from_clock(ListedAt::from_clock(
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
    ))
}

fn place_of(bucket: &str, endpoint: Option<&str>) -> Option<Place> {
    Place::of(&BucketIdentity {
        name: bucket.to_owned(),
        region: Some("us-east-1".to_owned()),
        endpoint: endpoint.map(str::to_owned),
    })
}

fn place(bucket: &str) -> Place {
    place_of(bucket, None).unwrap()
}

fn past(glob: &str, matches: usize) -> Past {
    Past {
        glob: glob.to_owned(),
        matches,
        ended: Ended::Complete,
        ran_at: ran_at(matches as u64),
    }
}

fn asked(name: &str) -> Asked {
    Asked {
        name: name.to_owned(),
        from: RegionFrom::Plain,
    }
}

fn plain() -> SavedSettings {
    SavedSettings::of(&Settings::plain(), &asked("us-east-1"))
}

/// Rotated above `limit`.
fn files(dir: &TempDir, limit: u64) -> Files {
    Files {
        limit,
        ..Files::new(log_in(dir.path()))
    }
}

fn append(files: &Files, place: &Place, past: Past) {
    let added = files.append(&LogLine::new(place, SignIn::Usual, plain(), past));
    check!(added.map_err(|f| f.error.to_string()) == Ok(()));
}

fn rotate(files: &Files) {
    check!(files.rotate().map_err(|f| f.error.to_string()) == Ok(()));
}

fn shown(files: &Files, place: &Place) -> Vec<Past> {
    let (past, failed) = files.read(place);
    check!(failed.is_empty());
    past
}

/// The endpoint has a user name, a password, a path and a query string.
#[test]
fn a_line_holds_only_its_fields() {
    let secret = "http://user:pw@MinIO:9000/token?key=secret#part";
    let minio = place_of("logs", Some(secret)).unwrap();
    let run = Past {
        ran_at: ran_at(1_798_128_132),
        ..past("2026-*/*.gz", 42)
    };
    // The region is the one that was asked, and not that none was said.
    let settings = Settings {
        endpoint: Endpoint::Typed(TypedUrl::of(secret)),
        path_style: true,
        region: RegionSaid::AsFound,
        delimiter: '|',
        cross_delim: false,
    };
    let saved = SavedSettings::of(&settings, &asked("garage"));
    let line = LogLine::new(&minio, SignIn::Usual, saved, run.clone());
    let text = serde_json::to_string(&line).unwrap();
    check!(
        text == r#"{"at":"2026-12-24T16:02:12Z","bucket":"logs","endpoint":"http://minio:9000","glob":"2026-*/*.gz","matches":42,"end":"complete","sign_in":"usual","region":"garage","path_style":true,"delimiter":"|","cross_delim":false}"#
    );
    let work = SignIn::Profile("work".to_owned());
    for (ended, sign_in, says) in [
        (
            Ended::Complete,
            SignIn::of(Access::Usual, &Env::from_slice(&[])),
            r#""complete","sign_in":"usual""#,
        ),
        (
            Ended::Incomplete(Partial::Cancelled),
            SignIn::of(Access::Unsigned, &Env::from_slice(&[])),
            r#""cancelled","sign_in":"none""#,
        ),
        (
            Ended::Incomplete(Partial::Failed),
            work,
            r#""failed","sign_in":{"profile":"work"}"#,
        ),
    ] {
        let run = Past {
            ended,
            ..run.clone()
        };
        let line = LogLine::new(&place("logs"), sign_in.clone(), plain(), run.clone());
        let text = serde_json::to_string(&line).unwrap();
        check!(
            text == format!(
                r#"{{"at":"2026-12-24T16:02:12Z","bucket":"logs","glob":"2026-*/*.gz","matches":42,"end":{says},"region":"us-east-1","path_style":false,"delimiter":"/","cross_delim":true}}"#
            )
        );
        check!(newest(&place("logs"), b"", text.as_bytes(), 1) == [run]);
        check!(LogLine::read(text.as_bytes()).unwrap().sign_in == Some(sign_in));
    }
    for no_host in ["minio:9000", "not a url", ""] {
        check!(place_of("logs", Some(no_host)) == None, "{no_host:?}");
    }
}

#[test]
fn a_line_names_the_profile_that_was_chosen() {
    let profile = ("AWS_PROFILE", "work");
    let keys = [("AWS_ACCESS_KEY_ID", "k"), ("AWS_SECRET_ACCESS_KEY", "s")];
    let bare: &[(&str, &str)] = &[];
    let named: &[(&str, &str)] = &[profile];
    let keyed: &[(&str, &str)] = &[profile, keys[0], keys[1]];
    let profile_of = |name: &str| SignIn::Profile(name.to_owned());
    let picked = || Access::Profile("home".to_owned());
    for (vars, usual) in [
        (bare, SignIn::Usual),
        (named, profile_of("work")),
        (keyed, SignIn::Usual),
    ] {
        let says = |access| SignIn::of(access, &Env::from_slice(vars));
        check!(says(Access::Usual) == usual, "{vars:?}");
        check!(says(Access::Unsigned) == SignIn::Unsigned, "{vars:?}");
        check!(says(picked()) == profile_of("home"), "{vars:?}");
    }
}

/// Several versions of s3glob can share a log. The history shows every line,
/// whatever it says of the sign-in and the settings, or if it doesn't.
#[test]
fn a_line_of_either_age_reads() {
    const OLD: &str = r#"{"at":"2026-12-24T16:02:12Z","bucket":"logs","endpoint":"http://minio:9000","glob":"a/*","matches":42,"end":"failed"}"#;
    let minio = place_of("logs", Some("http://minio:9000")).unwrap();
    let run = Past {
        ended: Ended::Incomplete(Partial::Failed),
        ran_at: ran_at(1_798_128_132),
        ..past("a/*", 42)
    };
    let shows = |line: &str| {
        check!(
            newest(&minio, b"", line.as_bytes(), 1) == std::slice::from_ref(&run),
            "{line}"
        );
        LogLine::read(line.as_bytes()).unwrap()
    };
    let old = shows(OLD);
    check!(old.sign_in == None && old.asked == SavedSettings::default());
    for unknown in [
        r#""keychain""#,
        r#""Usual""#,
        r#"{"sso":"work"}"#,
        r#"{"profile":"work","role":"admin"}"#,
        r#"{"profile":7}"#,
        r#"["none"]"#,
        "null",
    ] {
        let line = OLD.replace('}', &format!(r#","sign_in":{unknown}}}"#));
        check!(shows(&line).sign_in == None, "{line}");
    }
    // One that isn't known is as if the line didn't say it, and it alone.
    let new = LogLine::new(&minio, SignIn::Usual, plain(), run.clone());
    let new = serde_json::to_string(&new).unwrap();
    let long = format!(r#""{}""#, "a".repeat(64));
    for (field, plainly, unknown, left) in [
        (
            "region",
            r#""us-east-1""#,
            &["7", "null", r#"["a"]"#, r#"" ""#, &long][..],
            SavedSettings {
                region: None,
                ..plain()
            },
        ),
        (
            "path_style",
            "false",
            &[r#""auto""#, "0", "null"],
            SavedSettings {
                path_style: None,
                ..plain()
            },
        ),
        (
            "delimiter",
            r#""/""#,
            &[r#""::""#, r#""""#, "47", "null"],
            SavedSettings {
                delimiter: None,
                ..plain()
            },
        ),
        (
            "cross_delim",
            "true",
            &[r#""only ?""#, "{}", "null"],
            SavedSettings {
                cross_delim: None,
                ..plain()
            },
        ),
    ] {
        for unknown in unknown {
            let from = format!(r#""{field}":{plainly}"#);
            check!(new.contains(&from), "{new}");
            let line = new.replace(&from, &format!(r#""{field}":{unknown}"#));
            check!(shows(&line).asked == left, "{line}");
        }
    }

    /// `LogLine` as it was before it had `sign_in` and the settings.
    #[derive(Serialize, Deserialize)]
    struct Older {
        #[serde(with = "rfc3339")]
        at: RanAt,
        #[serde(flatten)]
        place: Place,
        glob: String,
        matches: usize,
        end: End,
    }
    for sign_in in [
        SignIn::Usual,
        SignIn::Unsigned,
        SignIn::Profile("work".to_owned()),
    ] {
        let new =
            serde_json::to_string(&LogLine::new(&minio, sign_in, plain(), run.clone())).unwrap();
        let read: Older = serde_json::from_str(&new).unwrap();
        check!(serde_json::to_string(&read).unwrap() == OLD, "{new}");
    }
}

#[test]
fn the_log_is_where_the_system_keeps_state() {
    // Absolute where the test runs.
    let root = if cfg!(windows) { r"C:\" } else { "/" };
    let dir = |name: &str| Path::new(root).join(name);
    let all = ["XDG_STATE_HOME", "HOME", "LOCALAPPDATA"];
    let set = |names: &[&str]| -> Vec<(String, OsString)> {
        let var = |name: &&str| ((*name).to_owned(), dir(name).into_os_string());
        names.iter().map(var).collect()
    };
    let relative = |name: &str| (name.to_owned(), OsString::from("relative"));
    let mut bad_xdg = set(&["HOME"]);
    bad_xdg.push(relative("XDG_STATE_HOME"));
    let mac = dir("HOME").join("Library/Application Support");
    let unix = dir("HOME").join(".local/state");
    let xdg = dir("XDG_STATE_HOME");
    for (os, env, want) in [
        ("linux", set(&all), Some(xdg.clone())),
        ("linux", set(&["HOME"]), Some(unix.clone())),
        ("linux", bad_xdg.clone(), Some(unix.clone())),
        ("linux", vec![relative("HOME")], None),
        ("linux", set(&["LOCALAPPDATA"]), None),
        ("freebsd", set(&["HOME"]), Some(unix)),
        ("macos", set(&all), Some(xdg)),
        ("macos", set(&["HOME"]), Some(mac.clone())),
        ("macos", bad_xdg, Some(mac)),
        ("windows", set(&all), Some(dir("LOCALAPPDATA"))),
        ("windows", set(&["XDG_STATE_HOME", "HOME"]), None),
        ("windows", vec![relative("LOCALAPPDATA")], None),
    ] {
        let var = |name: &str| env.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone());
        check!(state_dir(os, var) == want, "{os} {env:?}");
    }
}

/// What the files must not make of a line.
const UNREADABLE: [&str; 6] = [
    "not json",
    "{}",
    r#"{"at":"2026-12-24T16:02:12Z","bucket":"b0","glob":"","matches":1,"end":"complete"}"#,
    r#"{"at":"2026-12-24T16:02:12Z","bucket":"b0","glob":"g0","matches":1,"end":"melted"}"#,
    r#"{"at":"yesterday","bucket":"b0","glob":"g0","matches":1,"end":"complete"}"#,
    r#"{"at":"2026-12-24T16:02:12Z","bucket":"b0","glob":"g0","matches":-1,"end":"complete"}"#,
];

#[derive(Debug, Clone)]
enum Do {
    /// By a place and a glob.
    Append(usize, usize),
    /// A line that a full disk cut short.
    Torn(usize, prop::sample::Index),
    /// A line that isn't ours, or is of a later version.
    Unreadable(usize),
    Rotate,
    /// Another app rotates between the two files.
    ReadAcrossARotation,
}

fn a_step() -> impl Strategy<Value = Do> {
    prop_oneof![
        8 => (0..2usize, 0..4usize).prop_map(|(place, glob)| Do::Append(place, glob)),
        2 => (0..4usize, any::<prop::sample::Index>()).prop_map(|(g, at)| Do::Torn(g, at)),
        1 => (0..UNREADABLE.len()).prop_map(Do::Unreadable),
        1 => Just(Do::Rotate),
        1 => Just(Do::ReadAcrossARotation),
    ]
}

/// The good lines of each file, as they were written, and the log's size.
#[derive(Default)]
struct Written {
    old: Vec<(usize, Past)>,
    current: Vec<(usize, Past)>,
    size: u64,
}

impl Written {
    /// The last line of each glob of a place, the newest first.
    fn newest(&self, place: usize, most: usize) -> Vec<Past> {
        let mut newest: Vec<Past> = Vec::new();
        for (_, past) in self
            .old
            .iter()
            .chain(&self.current)
            .filter(|(of, _)| *of == place)
        {
            newest.retain(|p| p.glob != past.glob);
            newest.insert(0, past.clone());
        }
        newest.truncate(most);
        newest
    }

    /// The last line of each glob of each place, the newest first.
    fn saved(&self, places: &[Place], most: usize) -> Vec<Saved> {
        let mut saved: Vec<Saved> = Vec::new();
        for (place, past) in self.old.iter().chain(&self.current) {
            let line = Saved {
                place: places[*place].clone(),
                access: Some(Access::Usual),
                settings: plain(),
                past: past.clone(),
            };
            saved.retain(|s| s.text() != line.text());
            saved.insert(0, line);
        }
        saved.truncate(most);
        saved
    }

    fn rotate(&mut self, limit: u64) {
        if self.size > limit {
            self.old = std::mem::take(&mut self.current);
            self.size = 0;
        }
    }
}

const LIMIT: u64 = 700;
const SHOWN: usize = 3;

fn what_is_written_is_read(steps: &[Do]) -> Result<(), TestCaseError> {
    let dir = TempDir::new().unwrap();
    let files = Files {
        shown: SHOWN,
        ..files(&dir, LIMIT)
    };
    let places = ["b0", "b1"].map(place);
    let raw = |text: &[u8]| {
        let mut log = create(OpenOptions::new().append(true), &files.log)
            .map_err(|f| f.error)
            .unwrap();
        log.write_all(text).unwrap();
    };
    let mut written = Written::default();
    for (i, step) in steps.iter().enumerate() {
        match step {
            Do::Append(p, g) => {
                let past = past(&format!("g{g}"), i + 1);
                append(&files, &places[*p], past.clone());
                written.current.push((*p, past));
            }
            Do::Torn(g, at) => {
                let line = LogLine::new(
                    &places[0],
                    SignIn::Usual,
                    plain(),
                    past(&format!("g{g}"), i + 1),
                );
                let line = serde_json::to_vec(&line).unwrap();
                raw(b"\n");
                raw(&line[..at.index(line.len())]);
            }
            Do::Unreadable(which) => raw(format!("\n{}", UNREADABLE[*which]).as_bytes()),
            Do::Rotate => {
                rotate(&files);
                written.rotate(LIMIT);
            }
            Do::ReadAcrossARotation => {
                if written.size > LIMIT {
                    // The old file it would have read is gone.
                    written.old.clear();
                }
                for (p, place) in places.iter().enumerate() {
                    let rotates = p == 0;
                    let (got, _) = files.read_with(place, || {
                        if rotates {
                            rotate(&files);
                        }
                    });
                    prop_assert_eq!(got, written.newest(p, SHOWN), "step {}", i);
                }
                written.rotate(LIMIT);
            }
        }
        written.size = std::fs::metadata(&files.log).map_or(0, |log| log.len());
        for (p, place) in places.iter().enumerate() {
            prop_assert_eq!(shown(&files, place), written.newest(p, SHOWN), "step {}", i);
        }
        let (saved, _) = files.saved();
        prop_assert_eq!(saved, written.saved(&places, SHOWN), "step {}", i);
    }
    Ok(())
}

proptest! {
    #![proptest_config(crate::proptest_support::config(128))]

    /// Whatever the files went through, an app is shown the last line of each
    /// query of its place that both files still hold, the newest first.
    #[test]
    fn prop_the_log_is_the_newest_line_of_each_query(
        steps in prop::collection::vec(a_step(), 1..24),
    ) {
        what_is_written_is_read(&steps)?;
    }
}

proptest! {
    #![proptest_config(crate::proptest_support::config(256))]

    /// Whatever a damaged or a hostile log has, a search on the start screen
    /// opens its own bucket and glob, and its endpoint holds no password.
    #[test]
    fn prop_a_saved_search_reads_back(
        lines in prop::collection::vec((
            "(s3://)?[a/:]{0,4}", "[a/*{ ]{1,4}",
            prop::option::of("https?://(u:pw@)?[ab](:9)?(/|/x|[?]k=pw)?|ftp://a|a:9|"),
        ), 1..8),
    ) {
        let mut log = Vec::new();
        for (bucket, glob, endpoint) in &lines {
            let place = Place { bucket: bucket.clone(), endpoint: endpoint.clone() };
            let line = LogLine::new(&place, SignIn::Unsigned, plain(), past(glob, 1));
            log.push(b'\n');
            serde_json::to_writer(&mut log, &line).unwrap();
        }
        for row in saved(b"", &log, usize::MAX) {
            let PatternArg { bucket, glob } = split_pattern(&row.text()).unwrap();
            prop_assert_eq!(&bucket, &row.place.bucket);
            prop_assert_eq!(glob.as_ref(), Some(&row.past.glob));
            let endpoint = row.place.endpoint().unwrap_or_default();
            prop_assert!(!endpoint.contains("pw"), "{}", endpoint);
        }
        // An ordinary line is never one of the skipped.
        let good = |(bucket, _, endpoint): &&(String, String, Option<String>)| {
            bucket.chars().all(|c| c == 'a') && !bucket.is_empty() && endpoint.is_none()
        };
        let shown = saved(b"", &log, usize::MAX);
        for (bucket, glob, _) in lines.iter().filter(good) {
            prop_assert!(shown.iter().any(|s| s.place.bucket == *bucket && s.past.glob == *glob));
        }
    }
}

/// The longest glob that a key gives is shown, and one beyond any use isn't.
#[test]
fn a_search_too_long_to_have_been_typed_is_skipped() {
    let shown = |bucket: usize, glob: usize| {
        let line = LogLine::new(
            &place(&"b".repeat(bucket)),
            SignIn::Unsigned,
            plain(),
            past(&"g".repeat(glob), 1),
        );
        saved(b"", &serde_json::to_vec(&line).unwrap(), usize::MAX).len()
    };
    check!(shown(63, 3 * 1024) == 1);
    check!(shown(63, SAVED_LIMIT - 63) == 1);
    check!(shown(63, SAVED_LIMIT - 62) == 0);
    check!(shown(20_000, 1) == 0);
}

/// The searches of every place are read in a task of the run, by its path.
#[tokio::test]
async fn the_searches_of_every_place_are_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("queries.jsonl");
    let files = Files::new(path.clone());
    for (bucket, glob) in [("b0", "a"), ("b1", "a"), ("b0", "b")] {
        append(&files, &place(bucket), past(glob, 1));
    }
    let run = RunControl::new(ErrorPolicy::KeepGoing);
    let saved = read_saved(path, &run).await.unwrap();
    let texts: Vec<String> = saved.iter().map(Saved::text).collect();
    check!(texts == ["b0/b", "b1/a", "b0/a"]);
    // It writes nothing: a later version's log is left as it is.
    let made = crate::download::fake::names(dir.path());
    check!(made == ["queries.jsonl"]);
    let none = read_saved(dir.path().join("none/queries.jsonl"), &run);
    check!(none.await.unwrap().is_empty());
}

/// From the middle of a line, that line is left out.
#[test]
fn a_big_file_is_read_from_a_line_near_its_end() {
    let dir = TempDir::new().unwrap();
    let mut files = files(&dir, u64::MAX);
    let here = place("b");
    for i in 1..=9 {
        append(&files, &here, past(&format!("g{i}"), i));
    }
    let size = std::fs::metadata(&files.log).unwrap().len();
    check!(size % 9 == 0);
    files.read_limit = size / 9 * 2 + 5;
    check!(shown(&files, &here) == [past("g9", 9), past("g8", 8)]);
}

/// Threads append while one rotates, once.
#[test]
fn appends_and_a_rotation_lose_nothing() {
    const THREADS: usize = 8;
    const LINES: usize = 100;
    let dir = TempDir::new().unwrap();
    let files = files(&dir, 20_000);
    let here = place("b");
    std::thread::scope(|scope| {
        for t in 0..THREADS {
            let (files, here) = (&files, &here);
            scope.spawn(move || {
                for i in 0..LINES {
                    append(files, here, past(&format!("{t}/{i}"), i));
                }
            });
        }
        scope.spawn(|| {
            // All the lines together are over the limit, so this ends.
            while !files.old.exists() {
                rotate(&files);
            }
        });
    });
    let files = Files {
        shown: usize::MAX,
        ..files
    };
    let got: BTreeSet<String> = shown(&files, &here).into_iter().map(|p| p.glob).collect();
    let want: BTreeSet<String> = (0..THREADS)
        .flat_map(|t| (0..LINES).map(move |i| format!("{t}/{i}")))
        .collect();
    check!(want.difference(&got).collect::<Vec<_>>() == Vec::<&String>::new());
}

/// Two apps found the log too big. The first rotates it and appends before the
/// second tries, which must not put that line over the full log. A lock that
/// is taken is no failure, and one that the file system doesn't have is.
#[test]
fn a_log_is_rotated_once() {
    let dir = TempDir::new().unwrap();
    // One line is smaller, and two are larger.
    let files = files(&dir, 250);
    let here = place("b");
    let fill = |globs: [&str; 2]| globs.map(|glob| append(&files, &here, past(glob, 1)));
    let globs = || -> Vec<String> { shown(&files, &here).into_iter().map(|p| p.glob).collect() };
    fill(["a", "b"]);
    let lock = create(OpenOptions::new().write(true), &files.lock)
        .map_err(|f| f.error)
        .unwrap();
    lock.lock().unwrap();
    rotate(&files);
    check!(!files.old.exists(), "another app holds the lock");
    drop(lock);

    let rotated = files.rotate_with(true, |_| {
        Err(TryLockError::Error(io::ErrorKind::Unsupported.into()))
    });
    let failed = rotated.map_err(|f| (f.file, f.error.kind()));
    check!(failed == Err((files.lock.clone(), io::ErrorKind::Unsupported)));
    check!(!files.old.exists(), "it has no lock");

    // The second app's first look at the size is the one it had at its start.
    let second = files.clone();
    let rotated = second.rotate_with(true, |lock| {
        rotate(&files);
        append(&files, &here, past("c", 1));
        lock.try_lock()
    });
    check!(rotated.map_err(|f| f.error.to_string()) == Ok(()));
    check!(files.old.exists());
    check!(globs() == ["c", "b", "a"]);
}

#[cfg(unix)]
#[test]
fn what_it_makes_is_for_the_user_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = TempDir::new().unwrap();
    let files = Files {
        limit: 0,
        ..Files::new(log_in(&dir.path().join("state")))
    };
    append(&files, &place("b"), past("g", 1));
    rotate(&files);
    append(&files, &place("b"), past("g", 1));
    let mode = |file: &Path| std::fs::metadata(file).unwrap().permissions().mode() & 0o777;
    for made in [&files.log, &files.old, &files.lock] {
        check!(mode(made) == 0o600, "{}", made.display());
    }
    for made in ["state", "state/s3glob"] {
        check!(mode(&dir.path().join(made)) == 0o700, "{made}");
    }
}
