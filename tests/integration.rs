use std::borrow::Cow;
use std::env;
use std::io::{BufRead, BufReader};

use assert_cmd::Command;
use assert_fs::TempDir;
use assert_fs::prelude::*;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::ByteStream;
use futures::{FutureExt, future::BoxFuture};
use predicates::prelude::*;
use predicates::str::contains;
use regex::RegexBuilder;
use rstest::rstest;
use testcontainers::core::logs::LogFrame;
use testcontainers::core::logs::consumer::LogConsumer;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const ACCESS_KEY: &str = "test-access-key";
const SECRET_KEY: &str = "test-secret-key";

mod common;
use common::{Fault, FaultProxy, KeyAlias};

#[cfg(unix)]
#[path = "integration/daemon.rs"]
mod daemon;

#[rstest]
#[case("prefix/2024-*/file*.txt", &[
    "prefix/2024-01/file1.txt",
    "prefix/2024-02/file2.txt",
    "prefix/2024-03/file4.txt",
])]
#[case("prefix/2024-*/nested/file*.txt", &[
    "prefix/2024-03/nested/file3.txt",
])]
#[case("prefix/2024-*/*", &[
    "prefix/2024-01/file1.txt",
    "prefix/2024-02/file2.txt",
    "prefix/2024-03/nested/",
    "prefix/2024-03/file4.txt",
])]
#[case("prefix/2024-*/**", &[
    "prefix/2024-01/file1.txt",
    "prefix/2024-02/file2.txt",
    "prefix/2024-03/nested/file3.txt",
    "prefix/2024-03/file4.txt",
])]
#[case("prefix/2024-{01,03}/*", &[
    "prefix/2024-01/file1.txt",
    "prefix/2024-03/nested/",
    "prefix/2024-03/file4.txt",
])]
#[trace]
#[tokio::test]
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: rstest's #[trace] prints each case's arguments"
)]
async fn test_s3glob_pattern_matching(
    #[values("ls", "dl")] command: &str,
    #[case] glob: &str,
    #[case] expected: &[&str],
) -> anyhow::Result<()> {
    // Start the S3 server container and configure S3 client
    let (_node, port, client) = s3_server_and_client().await;

    // Create test bucket and upload test objects
    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    let test_objects = vec![
        "prefix/2024-01/file1.txt",
        "prefix/2024-02/file2.txt",
        "prefix/2024-03/nested/file3.txt",
        "prefix/2024-03/file4.txt",
        "other/2024-01/file5.txt",
    ];
    for key in &test_objects {
        create_object(&client, bucket, key).await?;
    }

    let uri = format!("s3://{}/{}", bucket, glob);

    if command == "ls" {
        let mut cmd = run_s3glob(port, &[command, uri.as_str()])?;
        let mut res = cmd.assert().success();
        for object in &test_objects {
            if expected.contains(object) {
                res = res.stdout(contains(*object));
            } else {
                res = res.stdout(contains(*object).not());
            }
        }
    } else {
        let tempdir = TempDir::new()?;
        let mut cmd = run_s3glob(
            port,
            &[
                command,
                "-pabs",
                uri.as_str(),
                tempdir.path().to_str().unwrap(),
            ],
        )?;
        let _ = cmd.assert().success();
        for object in &test_objects {
            if expected.contains(object) {
                tempdir.child(object).assert(predicate::path::exists());
            } else {
                tempdir.child(object).assert(predicate::path::missing());
            }
        }
    };

    Ok(())
}

/// Every file the default path mode writes under the destination, by its
/// path there.
#[rstest]
#[case("prefix/2024-01/file1.txt", &["file1.txt"])]
#[case("prefix/2024-01/file*.txt", &["file1.txt", "file2.txt"])]
#[case("prefix/2024-*/file1.txt", &["2024-01/file1.txt"])]
#[case("prefix/2024-*/nested/*3*", &["2024-02/nested/file3.txt"])]
#[case("prefix/2024-0{1,3}/*", &["2024-01/file1.txt", "2024-01/file2.txt", "2024-03/file5.txt"])]
// A one-character class is that character, not the first glob.
#[case("logs/we[*]rd/*", &["x"])]
#[case("logs/[w]eird/*", &["x"])]
#[case("logs/we*rd/*", &["we*rd/x", "weird/x"])]
// With no directory before the first glob, the full name.
#[case("top*", &["topfile.txt"])]
#[case("topfile.txt", &["topfile.txt"])]
#[tokio::test]
async fn test_download_prefix_from_first_glob(
    #[case] glob: &str,
    #[case] expected: &[&str],
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    for key in [
        "prefix/2024-01/file1.txt",
        "prefix/2024-01/file2.txt",
        "prefix/2024-02/nested/file3.txt",
        "prefix/2024-02/nested/file4.txt",
        "prefix/2024-03/file5.txt",
        "logs/we*rd/x",
        "logs/weird/x",
        "topfile.txt",
    ] {
        create_object(&client, bucket, key).await?;
    }

    let tempdir = TempDir::new()?;

    let mut cmd = run_s3glob(
        port,
        &[
            "dl",
            "-p",
            "from-first-glob",
            format!("s3://{}/{}", bucket, glob).as_str(),
            tempdir.path().to_str().unwrap(),
        ],
    )?;

    let _ = cmd.assert().success();

    assert_eq!(files_under(tempdir.path())?, expected);
    Ok(())
}

/// Every file under `dir`, relative to it, sorted.
fn files_under(dir: &std::path::Path) -> anyhow::Result<Vec<String>> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_owned()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(next)? {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                found.push(path.strip_prefix(dir)?.display().to_string());
            }
        }
    }
    found.sort();
    Ok(found)
}

#[rstest]
#[case("{key}", "test/file.txt")]
#[case("{size_bytes}", "1234")]
#[case("{size_human}", "1.2kB")]
#[case("{key} ({size_human})", "test/file.txt (1.2kB)")]
#[case(
    "Size: {size_bytes} bytes, Name: {key}",
    "Size: 1234 bytes, Name: test/file.txt"
)]
#[case(
    "File: {key}\nSize: {size_human}\nModified: {last_modified}",
    "File: test/file.txt\nSize: 1.2kB\nModified: "
)]
#[tokio::test]
async fn test_format_patterns(
    #[case] format: &str,
    #[case] expected: &'static str,
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "format-test";
    client.create_bucket().bucket(bucket).send().await?;

    let key = "test/file.txt";
    create_object_with_size(&client, bucket, key, 1234).await?;

    let pattern = format!("s3://{}/*/file.txt", bucket);

    let mut cmd = run_s3glob(port, &["ls", "--format", format, pattern.as_str()])?;
    cmd.assert().success().stdout(contains(expected));
    Ok(())
}

#[rstest]
#[case("prefix/2024/file1.txt", &["prefix/2024/file1.txt"])]
#[case("prefix/2024/file*.txt", &[
    "prefix/2024/file1.txt",
    "prefix/2024/file2.txt",
])]
#[tokio::test]
async fn test_patterns_in_file_not_path_component(
    #[values("ls", "dl")] command: &str,
    #[case] glob: &str,
    #[case] expected: &[&str],
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    let test_objects = vec![
        "prefix/2024/file1.txt",
        "prefix/2024/file2.txt",
        "prefix/2024/other.txt",
        "other/path/file.txt",
    ];
    for key in &test_objects {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/{}", bucket, glob);

    if command == "ls" {
        let mut cmd = run_s3glob(port, &[command, needle.as_str()])?;
        let mut res = cmd.assert().success();
        for object in &test_objects {
            if expected.contains(object) {
                res = res.stdout(contains(*object));
            } else {
                res = res.stdout(contains(*object).not());
            }
        }
    } else {
        let tempdir = TempDir::new()?;
        let out_path = tempdir.path().to_str().unwrap();
        let mut cmd = run_s3glob(port, &[command, "-pabs", needle.as_str(), out_path])?;
        let _ = cmd.assert().success();
        for object in &test_objects {
            if expected.contains(object) {
                tempdir.child(object).assert(predicate::path::exists());
            } else {
                tempdir.child(object).assert(predicate::path::missing());
            }
        }
    }

    Ok(())
}

#[rstest]
#[case("prefix/", &["prefix/2024-01-01/$", "prefix/2024-01-02/$", "prefix/2024-01-03/$"])]
#[case("prefix/*", &["prefix/2024-01-01/$", "prefix/2024-01-02/$", "prefix/2024-01-03/$"])]
#[case("prefix/*03", &["prefix/2024-01-03/$"])]
#[case("prefix/*03*", &["prefix/2024-01-03/$"])]
#[case("prefix/2024*03", &["prefix/2024-01-03/$"])]
#[case("prefix/2024*03*", &["prefix/2024-01-03/$"])]
#[case("prefix/2024*/", &["prefix/2024-01-01/1.txt$", "prefix/2024-01-02/2.txt$", "prefix/2024-01-03/3.txt$"])]
#[case("prefix/2024*/*", &["prefix/2024-01-01/1.txt$", "prefix/2024-01-02/2.txt$", "prefix/2024-01-03/3.txt$"])]
#[trace]
#[tokio::test]
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: rstest's #[trace] prints each case's arguments"
)]
async fn test_glob_prefixes(#[case] glob: &str, #[case] expected: &[&str]) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    let test_objects = &[
        "prefix/2024-01-01/1.txt",
        "prefix/2024-01-02/2.txt",
        "prefix/2024-01-03/3.txt",
    ];
    for key in test_objects {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/{}", bucket, glob);

    let mut cmd = run_s3glob(port, &["ls", needle.as_str()])?;
    let res = cmd.assert().success();
    let output = std::str::from_utf8(&res.get_output().stdout).unwrap();
    // let is_expected = RegexSet::new(expected).unwrap();
    let expected_regexes = expected
        .iter()
        .map(|s| RegexBuilder::new(s).multi_line(true).build().unwrap())
        .collect::<Vec<_>>();
    for re in expected_regexes {
        assert!(
            re.is_match(output),
            "expected regex {:?} to match output {:?}",
            re,
            output
        );
    }

    Ok(())
}

#[rstest]
// TODO: negative case test
// #[case("SARS-CoV-1/*/*RUN0/*CLONE997", &["Error: Could not continue search in prefixes:$"])]
#[case("SARS-CoV-1/*/*/*RUN0/*CLONE997", &["SARS-CoV-1/spike/PROJ14583/RUN0/CLONE997/$"])]
#[trace]
#[tokio::test]
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: rstest's #[trace] prints each case's arguments"
)]
async fn test_glob_prefixes_specific(
    #[case] glob: &str,
    #[case] expected: &[&str],
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    let test_objects = &[
        "SARS-CoV-1/spike/PROJ14583/RUN0/CLONE997/results97/frame97.xtc",
        "SARS-CoV-1/spike/PROJ14216/RUN4/CLONE4/results7/frame7.xtc",
        "SARS-CoV-1/nsp9/PROJ13850/RUN0/CLONE133/results99/frame99.xtc",
    ];
    for key in test_objects {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/{}", bucket, glob);

    let mut cmd = run_s3glob(port, &["ls", needle.as_str()])?;
    let res = cmd.assert().success();
    let output = std::str::from_utf8(&res.get_output().stdout).unwrap();
    // let is_expected = RegexSet::new(expected).unwrap();
    let expected_regexes = expected
        .iter()
        .map(|s| RegexBuilder::new(s).multi_line(true).build().unwrap())
        .collect::<Vec<_>>();
    for re in expected_regexes {
        assert!(
            re.is_match(output),
            "expected regex {:?} to match output {:?}",
            re,
            output
        );
    }

    Ok(())
}

/// Invariants for canonical `PrefixResult` output.
#[rstest]
// `*` alone must not surface a blank `PRE` line for the empty initial
// prefix: a whole-component `*` matches at least one character.
#[case::no_empty_pre_line(
    &["root.txt", "dir/file.txt"],
    "*",
    &[r"(?m)^PRE\s+dir/$", r"(?m) root\.txt$"],
    &[r"(?m)^PRE\s*$"],
)]
// Intermediate prefixes that can't satisfy the pattern's trailing
// `[delim]?$` end-anchor must be filtered out — `a/bbb/` cannot match
// `*/?` because `?` is a single character.
#[case::trailing_anchor_filters_intermediate_prefix(
    &["a/b/x.txt", "a/bbb/y.txt"],
    "*/?",
    &[r"(?m)^PRE\s+a/b/$"],
    &[r"a/bbb/"],
)]
// When a candidate prefix resolves to a directory rather than a key,
// `get_exact` must emit it with the trailing delimiter (`a/`, not `a`).
#[case::prefix_canonicalized_with_trailing_delim(
    &["a/x"],
    "{a}",
    &[r"(?m)^PRE\s+a/$"],
    &[r"(?m)^PRE\s+a$"],
)]
// A candidate validated only by `check_prefixes` (S3 list with
// `max_keys=1`) returns true for any string that is a prefix of some
// key. `ab` against bucket `[abc]` is such a "phantom" — neither a key
// nor a directory — and must be dropped, not emitted as `Prefix(ab)`.
#[case::phantom_prefix_dropped(
    &["abc"],
    "{ab}",
    &[],
    &[r"(?m)^PRE"],
)]
// A `*` that is a whole path component never matches an empty one, so
// `foo/*` lists what is inside `foo/` and not `foo/` itself.
#[case::star_component_skips_the_parent_prefix(
    &["foo/a", "foo/b", "foo/c"],
    "foo/*",
    &[r"(?m) foo/a$", r"(?m) foo/b$", r"(?m) foo/c$"],
    &[r"(?m)^PRE"],
)]
// In the Choice handler's filter+append branch, an empty alternative
// must not short-circuit the non-empty alternatives. Pattern `*{,/y}`
// against `[a/y]` must surface `Object("a/y")` via the `/y` alt.
#[case::choice_handler_recovers_content_alt(
    &["a/y"],
    "*{,/y}",
    &[r"(?m) a/y$"],
    &[],
)]
#[trace]
#[tokio::test]
#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: rstest's #[trace] prints each case's arguments"
)]
async fn test_canonical_prefix_output(
    #[case] source_files: &[&str],
    #[case] glob: &str,
    #[case] must_match: &[&str],
    #[case] must_not_match: &[&str],
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;
    for key in source_files {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/{}", bucket, glob);
    let mut cmd = run_s3glob(port, &["ls", needle.as_str()])?;
    let res = cmd.assert().success();
    let output = std::str::from_utf8(&res.get_output().stdout).unwrap();

    for re in must_match {
        let re = RegexBuilder::new(re).multi_line(true).build().unwrap();
        assert!(
            re.is_match(output),
            "expected regex {:?} to match output {:?}",
            re,
            output
        );
    }
    for re in must_not_match {
        let re = RegexBuilder::new(re).multi_line(true).build().unwrap();
        assert!(
            !re.is_match(output),
            "expected regex {:?} NOT to match output {:?}",
            re,
            output
        );
    }

    Ok(())
}

/// `ls` prints each match once when a discovered prefix is itself a key
/// (`a`) or a directory (`b/`) that matches.
#[tokio::test]
async fn test_ls_prints_each_match_once() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;
    // versitygw stores keys as files, so `a` and `a/x` can't both exist.
    for key in ["a", "ab", "b/x"] {
        create_object(&client, bucket, key).await?;
    }

    let pattern = format!("s3://{bucket}/{{a,b}}*");
    let stdout = run_and_capture_stdout(run_s3glob(
        port,
        &["ls", "--output", "ndjson", pattern.as_str()],
    )?)?;
    let mut records: Vec<(String, String)> = parse_records(&stdout, "ndjson")?
        .iter()
        .map(|r| (r["type"].to_string(), r["key"].to_string()))
        .collect();
    records.sort();
    assert_eq!(
        records,
        [
            (r#""object""#, r#""a""#),
            (r#""object""#, r#""ab""#),
            (r#""prefix""#, r#""b/""#),
        ]
        .map(|(t, k)| (t.to_owned(), k.to_owned())),
    );
    Ok(())
}

/// The `ls` summary must count objects and logical prefixes
/// (directories) separately. A pattern ending in `/*` matches the
/// directories inside the ones it descends into as well as their keys, so
/// the summary must not lump the directories in with "objects" — that was
/// the bug behind a run reporting thousands of "matched objects" when
/// only a handful of real objects existed.
#[tokio::test]
async fn test_summary_counts_objects_and_prefixes_separately() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    // Pattern `p/*/RUN0/*CLONE997/*` against these keys matches three
    // entities: the two nested `results/` directories and the one object
    // sitting directly in a CLONE997 dir. The `*CLONE997/` directories
    // themselves don't match: the last `*` is a whole component, which
    // never matches an empty one. That's 1 object + 2 prefixes.
    let test_objects = &[
        "p/a/RUN0/xCLONE997/results/frame.xtc",
        "p/b/RUN0/yCLONE997/results/frame.xtc",
        "p/c/RUN0/zCLONE997/direct.txt",
    ];
    for key in test_objects {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/p/*/RUN0/*CLONE997/*", bucket);
    let mut cmd = run_s3glob(port, &["ls", needle.as_str()])?;
    let res = cmd.assert().success();
    let stderr = std::str::from_utf8(&res.get_output().stderr).unwrap();

    assert!(
        stderr.contains("Discovered matches:     3"),
        "expected 'Discovered matches: 3' in stderr, got:\n{stderr}",
    );
    assert!(
        stderr.contains("Matched 1 objects and 2 prefixes"),
        "expected 'Matched 1 objects and 2 prefixes' in stderr, got:\n{stderr}",
    );

    Ok(())
}

/// When the search fans out wider than the final match set, the
/// summary reports the peak as "out of N candidates" so the user can
/// see how much keyspace was traversed.
#[tokio::test]
async fn test_summary_reports_candidate_count() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    // Listing `data/` for the `*` fans out to five sub-directories;
    // the trailing `/keep` literal then narrows that to the two that
    // actually contain a `keep` key. Peak candidates = 5, matched = 2.
    let test_objects = &[
        "data/a/keep",
        "data/b/keep",
        "data/c/nope",
        "data/d/nope",
        "data/e/nope",
    ];
    for key in test_objects {
        create_object(&client, bucket, key).await?;
    }

    let needle = format!("s3://{}/data/*/keep", bucket);
    let mut cmd = run_s3glob(port, &["ls", needle.as_str()])?;
    let res = cmd.assert().success();
    let stderr = std::str::from_utf8(&res.get_output().stderr).unwrap();

    assert!(
        stderr.contains("Matched 2 objects and 0 prefixes out of 5 candidates"),
        "expected candidate count in stderr summary, got:\n{stderr}",
    );

    Ok(())
}

#[rstest]
#[case( // 1 Keep different subdirs
    &[
        "prefix/2024-01/file1.txt",
        "prefix/2024-01/file2.txt",
        "prefix/2024-02/file2.txt",
    ],
    &[
        "2024-01/file1.txt",
        "2024-01/file2.txt",
        "2024-02/file2.txt",
    ]
)]
#[case( // 2 Slightly deeper nesting
    &[
        "prefix/nested/a/file1.txt",
        "prefix/nested/b/file2.txt",
    ],
    &[
        "a/file1.txt",
        "b/file2.txt",
    ]
)]
#[case( // 3 Strip nested prefix
    &[
        "prefix/a/nested/file1.txt",
        "prefix/a/nested/file2.txt",
    ],
    &[
        "file1.txt",
        "file2.txt",
    ]
)]
#[case( // 4 Empty prefix case - when files are in root of bucket
    &[
        "file1.txt",
        "file2.txt",
    ],
    &[
        "file1.txt",
        "file2.txt",
    ]
)]
#[case( // 5 Different prefixes entirely - shortest should find no common prefix
    &[
        "different/path/file1.txt",
        "alternate/path/file2.txt",
    ],
    &[
        "different/path/file1.txt",
        "alternate/path/file2.txt",
    ]
)]
#[case( // 6 Partial prefix overlap - shortest should break on path boundaries
    &[
        "shared-prefix/abc/data/file1.txt",
        "shared-prefix-extra/xyz/data/file2.txt",
    ],
    &[
        "shared-prefix/abc/data/file1.txt",
        "shared-prefix-extra/xyz/data/file2.txt",
    ]
)]
#[case( // 7 One path is a prefix of another - shortest should preserve uniqueness

    &[
        "deep/nested/path/file1.txt",
        "deep/nested/path/more/file2.txt",
    ],
    &[
        "file1.txt",
        "more/file2.txt",
    ]
)]
#[tokio::test]
async fn test_download_prefix_shortest(
    #[case] source_files: &[&str],
    #[case] expected_paths: &[&str],
) -> anyhow::Result<()> {
    let glob = "**";
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    for key in source_files {
        create_object(&client, bucket, key).await?;
    }

    let tempdir = TempDir::new()?;

    let mut cmd = run_s3glob(
        port,
        &[
            "dl",
            "-p",
            "shortest",
            format!("s3://{}/{}", bucket, glob).as_str(),
            tempdir.path().to_str().unwrap(),
        ],
    )?;

    let _ = cmd.assert().success();

    for path in expected_paths {
        tempdir.child(path).assert(predicate::path::exists());
    }

    Ok(())
}

#[tokio::test]
async fn test_download_flatten() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "test-bucket";
    client.create_bucket().bucket(bucket).send().await?;

    // Create some nested test files
    let source_files = [
        "prefix/nested/deep/file1.txt",
        "prefix/other/path/file2.txt",
        "prefix/file3.txt",
    ];
    for key in &source_files {
        create_object(&client, bucket, key).await?;
    }

    let tempdir = TempDir::new()?;

    // Run s3glob with flatten flag
    let mut cmd = run_s3glob(
        port,
        &[
            "dl",
            "--flatten",
            format!("s3://{}/prefix/**/*.txt", bucket).as_str(),
            tempdir.path().to_str().unwrap(),
        ],
    )?;

    let _ = cmd.assert().success();

    // Expected flattened filenames
    let expected_files = ["nested-deep-file1.txt", "other-path-file2.txt", "file3.txt"];

    // Verify that files exist with flattened names
    for expected in &expected_files {
        tempdir.child(expected).assert(predicate::path::exists());
    }

    // Verify original paths don't exist
    for source in &source_files {
        tempdir.child(source).assert(predicate::path::missing());
    }

    Ok(())
}

//
// Helpers
//

#[expect(
    clippy::disallowed_macros,
    reason = "untriaged: prints the S3 container's log and startup diagnostics"
)]
async fn s3_server_and_client() -> (ContainerAsync<GenericImage>, u16, Client) {
    // Docker Desktop on macOS occasionally fails to set up the
    // 127.0.0.1:<port> forward for a particular container — the server
    // process inside logs its ready banner (which is what testcontainers
    // waits on) but the host-side proxy never starts accepting connections.
    // This happens more often after lots of container churn (later tests in
    // a long run). Detect that case by polling list_buckets, and on timeout,
    // or if the container reports no host port, drop the container and retry
    // with a fresh one rather than failing the test. Use several short
    // attempts rather than one long one, because the pathology is a stuck
    // container — fresher attempts have a higher chance of getting a working
    // port forward.
    const ATTEMPTS: u32 = 5;
    const PER_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

    let mut last_err: Option<String> = None;
    for attempt in 1..=ATTEMPTS {
        // versitygw's posix backend serves every directory under its root as a
        // bucket, so give it a fresh empty one.
        let node = GenericImage::new("versity/versitygw", "v1.8.0")
            .with_exposed_port(7070.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Admin/S3 service listening on"))
            .with_entrypoint("sh")
            .with_env_var("ROOT_ACCESS_KEY", ACCESS_KEY)
            .with_env_var("ROOT_SECRET_KEY", SECRET_KEY)
            .with_cmd([
                "-c",
                "mkdir -p /tmp/vgw && exec versitygw --port :7070 posix /tmp/vgw",
            ])
            .with_log_consumer(LogPrinter::new())
            .start()
            .await
            .unwrap_or_else(|e| panic!("can't start versitygw (attempt {attempt}): {e}"));
        let port = match node.get_host_port_ipv4(7070).await {
            Ok(port) => port,
            Err(e) => {
                eprintln!(
                    "versitygw attempt {attempt} has no host port: {e} — restarting container"
                );
                last_err = Some(e.to_string());
                drop(node);
                continue;
            }
        };
        let client = build_s3_client(port);

        match try_wait_for_s3_ready(&client, PER_ATTEMPT_TIMEOUT).await {
            Ok(()) => return (node, port, client),
            Err(e) => {
                eprintln!(
                    "versitygw attempt {attempt} on port {port} did not become reachable: {e} — restarting container"
                );
                last_err = Some(e);
                drop(node);
            }
        }
    }
    panic!(
        "versitygw container never became reachable after {ATTEMPTS} attempts (last error: {})",
        last_err.unwrap_or_default()
    );
}

fn build_s3_client(port: u16) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(format!("http://127.0.0.1:{}", port))
        .credentials_provider(Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test"))
        .build();
    Client::from_conf(config)
}

/// Poll until the server answers, or `timeout` passes.
///
/// Every error except a parsed S3 service error is retried until the
/// timeout. A service error means the server is up and misbehaving, which
/// no restart fixes, so it panics at once instead of looking like a slow
/// port forward.
async fn try_wait_for_s3_ready(
    client: &Client,
    timeout: std::time::Duration,
) -> Result<(), String> {
    let start = std::time::Instant::now();
    let mut delay = std::time::Duration::from_millis(25);
    loop {
        match client.list_buckets().send().await {
            Ok(_) => return Ok(()),
            Err(SdkError::ServiceError(e)) => {
                panic!(
                    "versitygw is reachable but list_buckets failed: {:?}",
                    e.err()
                )
            }
            Err(e) => {
                if start.elapsed() >= timeout {
                    return Err(format!("timed out after {timeout:?}: {e}"));
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(std::time::Duration::from_millis(500));
            }
        }
    }
}

async fn create_object(client: &Client, bucket: &str, key: &str) -> anyhow::Result<()> {
    create_object_with_size(client, bucket, key, 1).await?;
    Ok(())
}

async fn create_object_with_size(
    client: &Client,
    bucket: &str,
    key: &str,
    size: usize,
) -> anyhow::Result<()> {
    let body = vec![b'a'; size];
    client
        .put_object()
        .bucket(bucket)
        .key(key.to_string())
        .body(ByteStream::from(body))
        .send()
        .await?;

    Ok(())
}

async fn create_object_with_checksum(
    client: &Client,
    bucket: &str,
    key: &str,
    size: usize,
    algorithm: aws_sdk_s3::types::ChecksumAlgorithm,
) -> anyhow::Result<()> {
    let body = vec![b'a'; size];
    client
        .put_object()
        .bucket(bucket)
        .key(key.to_string())
        .checksum_algorithm(algorithm)
        .body(ByteStream::from(body))
        .send()
        .await?;
    Ok(())
}

fn sha256() -> aws_sdk_s3::types::ChecksumAlgorithm {
    aws_sdk_s3::types::ChecksumAlgorithm::Sha256
}

fn snapshot_by_key(
    listed: &aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output,
) -> std::collections::HashMap<String, aws_sdk_s3::types::Object> {
    listed
        .contents()
        .iter()
        .filter_map(|o| o.key().map(|k| (k.to_string(), o.clone())))
        .collect()
}

fn run_and_capture_stdout(mut cmd: Command) -> anyhow::Result<String> {
    let output = cmd.output()?;
    if !output.status.success() {
        anyhow::bail!(
            "s3glob failed with {}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
        );
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn parse_records(stdout: &str, mode: &str) -> anyhow::Result<Vec<serde_json::Value>> {
    if mode == "json" {
        serde_json::from_str(stdout.trim())
            .map_err(|e| anyhow::anyhow!("not valid JSON array: {e}\n{stdout}"))
    } else {
        stdout
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                serde_json::from_str::<serde_json::Value>(l)
                    .map_err(|e| anyhow::anyhow!("invalid NDJSON line {l:?}: {e}"))
            })
            .collect()
    }
}

/// Returns `(downloads, summary)`. For ndjson, also asserts there is exactly
/// one summary record and it is the last one (the contract: per-pool arrival
/// order is undefined, but exactly one summary closes the stream).
fn parse_dl_records(
    stdout: &str,
    mode: &str,
) -> anyhow::Result<(Vec<serde_json::Value>, serde_json::Value)> {
    if mode == "json" {
        let v: serde_json::Value = serde_json::from_str(stdout.trim())
            .map_err(|e| anyhow::anyhow!("not valid JSON: {e}\n{stdout}"))?;
        let downloads = v["downloads"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected downloads array, got {v}"))?
            .clone();
        Ok((downloads, v["summary"].clone()))
    } else {
        let parsed = parse_records(stdout, mode)?;
        let summary_count = parsed.iter().filter(|v| v["event"] == "summary").count();
        assert_eq!(
            summary_count, 1,
            "expected exactly one summary record, got {summary_count}: {parsed:#?}"
        );
        let last = parsed
            .last()
            .filter(|v| v["event"] == "summary")
            .ok_or_else(|| anyhow::anyhow!("expected summary as last record: {parsed:?}"))?
            .clone();
        let downloads = parsed
            .into_iter()
            .filter(|v| v["event"] == "downloaded")
            .collect();
        Ok((downloads, last))
    }
}

fn assert_object_metadata_matches(
    record: &serde_json::Value,
    bucket: &str,
    server: &aws_sdk_s3::types::Object,
) -> anyhow::Result<()> {
    let key = record["key"].as_str().unwrap();
    assert_eq!(record["bucket"], bucket);
    assert_eq!(record["uri"], format!("s3://{bucket}/{key}"));
    assert_eq!(record["size"].as_i64().unwrap(), server.size().unwrap());
    assert_eq!(
        record["last_modified"],
        server
            .last_modified()
            .unwrap()
            .fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)?
    );
    // S3 returns ETag wrapped in HTTP entity-tag quotes; s3glob strips them.
    assert_eq!(record["etag"], server.e_tag().unwrap().trim_matches('"'));
    assert_eq!(
        record["storage_class"],
        server.storage_class().unwrap().as_str()
    );
    let server_checksums: Vec<&str> = server
        .checksum_algorithm()
        .iter()
        .map(|a| a.as_str())
        .collect();
    if server_checksums.is_empty() {
        // If the server doesn't surface checksum_algorithm, s3glob must omit the
        // field rather than emitting an empty list.
        assert!(
            record.get("checksum_algorithms").is_none(),
            "server returned no checksum_algorithm but s3glob emitted: {}",
            record["checksum_algorithms"]
        );
    } else {
        let emitted: Vec<&str> = record["checksum_algorithms"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("checksum_algorithms missing or not array"))?
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(emitted, server_checksums);
    }
    // restore_status only populated for in-progress Glacier restores; the test
    // server doesn't simulate Glacier so it must be omitted.
    assert!(
        record.get("restore_status").is_none(),
        "unexpected restore_status: {}",
        record["restore_status"]
    );
    Ok(())
}

/// An s3glob command against the test server on `port`. Nothing runs
/// until the test runs it; assert_cmd prints stdout and stderr when an
/// assertion fails.
fn run_s3glob(port: u16, args: &[&str]) -> anyhow::Result<Command> {
    s3glob_with_endpoint(&format!("http://127.0.0.1:{port}"), args)
}

/// Verifies that `--force-path-style` switches the SDK from virtual-hosted
/// style (`http://{bucket}.localhost:{port}`) to path style
/// (`http://localhost:{port}/{bucket}`).
///
/// The negative case asserts on the endpoint the SDK logs rather than on the
/// exit status: whether `{bucket}.localhost` resolves depends on the host's
/// resolver, and what the server does with a virtual-hosted request it can't
/// route depends on the server.
#[tokio::test]
async fn test_force_path_style() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "path-style-test";
    client.create_bucket().bucket(bucket).send().await?;
    create_object(&client, bucket, "test/object.txt").await?;

    let pattern = format!("s3://{}/test/*", bucket);
    let localhost_endpoint = format!("http://localhost:{}", port);
    let path_style_url = format!("url: \"http://localhost:{port}/{bucket}\"");
    let vhost_url = format!("url: \"http://{bucket}.localhost:{port}\"");
    // The SDK logs each resolved endpoint at debug level.
    let endpoint_log = "s3glob=trace,aws_smithy_runtime::client::orchestrator::endpoints=debug";

    let mut cmd =
        s3glob_with_endpoint(&localhost_endpoint, &["ls", "--force-path-style", &pattern])?;
    cmd.env("S3GLOB_LOG", endpoint_log)
        .assert()
        .success()
        .stdout(contains("test/object.txt"))
        .stderr(contains(path_style_url.as_str()))
        .stderr(contains(vhost_url.as_str()).not());

    let mut cmd = s3glob_with_endpoint(&localhost_endpoint, &["ls", &pattern])?;
    cmd.env("S3GLOB_LOG", endpoint_log)
        .assert()
        .stderr(contains(vhost_url.as_str()))
        .stderr(contains(path_style_url.as_str()).not());

    Ok(())
}

fn s3glob_with_endpoint(endpoint: &str, args: &[&str]) -> anyhow::Result<Command> {
    // Not `cargo_bin_cmd!`: it fixes the path at compile time, but CI runs these
    // tests from a nextest archive, which is unpacked somewhere else.
    let mut command = Command::new(assert_cmd::cargo::cargo_bin("s3glob"));
    let log_directive = env::var("S3GLOB_LOG").unwrap_or_else(|_| "s3glob=trace".to_string());
    command
        .env("AWS_ENDPOINT_URL", endpoint)
        .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
        .env("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
        .env("S3GLOB_LOG", log_directive)
        .args(args);
    Ok(command)
}

#[tokio::test]
async fn test_platform_tls_opt_out() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "platform-tls-test";
    client.create_bucket().bucket(bucket).send().await?;
    create_object(&client, bucket, "hello/world.txt").await?;

    // Platform TLS is the default, so every other test covers it. This one
    // checks that opting out falls back to the SDK's client and still lists.
    let mut cmd = run_s3glob(port, &["ls", &format!("s3://{}/hello/*", bucket)])?;
    cmd.env("S3GLOB_PLATFORM_TLS", "false");
    cmd.assert().success().stdout(contains("hello/world.txt"));

    Ok(())
}

/// A consumer that logs the output of container with the [`log`] crate.
///
/// By default, both standard out and standard error will both be emitted at INFO level.
#[derive(Debug)]
pub struct LogPrinter {
    prefix: Option<String>,
}

impl LogPrinter {
    /// Creates a new instance of the logging consumer.
    pub fn new() -> Self {
        Self { prefix: None }
    }

    /// Sets a prefix to be added to each log message (space will be added between prefix and message).
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    fn format_message<'a>(&self, message: &'a str) -> Cow<'a, str> {
        let message = message.trim_end_matches(['\n', '\r']);

        if let Some(prefix) = &self.prefix {
            Cow::Owned(format!("{} {}", prefix, message))
        } else {
            Cow::Borrowed(message)
        }
    }
}

impl Default for LogPrinter {
    fn default() -> Self {
        Self::new()
    }
}

impl LogConsumer for LogPrinter {
    #[expect(
        clippy::disallowed_macros,
        reason = "untriaged: prints the S3 container's log and startup diagnostics"
    )]
    fn accept<'a>(&'a self, record: &'a LogFrame) -> BoxFuture<'a, ()> {
        async move {
            match record {
                LogFrame::StdOut(bytes) => {
                    println!(
                        "versitygw> {}",
                        self.format_message(&String::from_utf8_lossy(bytes))
                    );
                }
                LogFrame::StdErr(bytes) => {
                    eprintln!(
                        "versitygw> {}",
                        self.format_message(&String::from_utf8_lossy(bytes))
                    );
                }
            }
        }
        .boxed()
    }
}

/// Verify both `--output json` and `--output ndjson` end-to-end against
/// versitygw: the right number of records appear, each metadata field matches
/// what `ListObjectsV2` actually returns, and json mode is sorted by key.
#[rstest]
#[case::json("json", true)]
#[case::ndjson("ndjson", false)]
#[tokio::test]
async fn test_ls_output_json_round_trip(
    #[case] mode: &str,
    #[case] expect_sorted: bool,
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = format!("ls-rt-{mode}");
    client.create_bucket().bucket(&bucket).send().await?;
    // Created out of lexicographic order, with a nested key so the server surfaces
    // a CommonPrefix (`prefix/sub/`) and we exercise the prefix branch too.
    create_object_with_checksum(&client, &bucket, "prefix/c.txt", 33, sha256()).await?;
    create_object_with_checksum(&client, &bucket, "prefix/a.txt", 11, sha256()).await?;
    create_object_with_checksum(&client, &bucket, "prefix/b.txt", 22, sha256()).await?;
    create_object_with_checksum(&client, &bucket, "prefix/sub/x.txt", 7, sha256()).await?;

    let server_by_key = snapshot_by_key(
        &client
            .list_objects_v2()
            .bucket(&bucket)
            .prefix("prefix/")
            .delimiter("/")
            .send()
            .await?,
    );

    // Uploaded with SHA256 so assert_object_metadata_matches compares a
    // non-empty checksum_algorithms list, not just its absence.
    assert!(
        server_by_key
            .values()
            .all(|o| !o.checksum_algorithm().is_empty()),
        "server did not report checksum_algorithm: {server_by_key:#?}"
    );

    let pattern = format!("s3://{bucket}/prefix/*");
    let stdout = run_and_capture_stdout(run_s3glob(
        port,
        &["ls", "--output", mode, pattern.as_str()],
    )?)?;
    let records = parse_records(&stdout, mode)?;

    let objects: Vec<&serde_json::Value> =
        records.iter().filter(|r| r["type"] == "object").collect();
    let prefixes: Vec<&serde_json::Value> =
        records.iter().filter(|r| r["type"] == "prefix").collect();
    assert_eq!(objects.len(), server_by_key.len(), "objects: {records:#?}");
    assert!(
        prefixes.iter().any(|p| p["key"] == "prefix/sub/"),
        "expected prefix/sub/ to appear as a prefix record: {records:#?}"
    );
    for prefix in &prefixes {
        let key = prefix["key"].as_str().unwrap();
        assert_eq!(prefix["bucket"], bucket);
        assert_eq!(prefix["uri"], format!("s3://{bucket}/{key}"));
        // Prefix records carry no object-only metadata.
        for absent in [
            "size",
            "last_modified",
            "etag",
            "storage_class",
            "checksum_algorithms",
            "restore_status",
        ] {
            assert!(prefix.get(absent).is_none(), "{absent} on prefix {prefix}");
        }
    }

    if expect_sorted {
        let keys: Vec<&str> = objects.iter().map(|r| r["key"].as_str().unwrap()).collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted, "json output must be sorted by key");
    }

    for record in &objects {
        let key = record["key"].as_str().unwrap();
        let server = server_by_key
            .get(key)
            .ok_or_else(|| anyhow::anyhow!("emitted key {key:?} not in server snapshot"))?;
        assert_object_metadata_matches(record, &bucket, server)?;
    }
    Ok(())
}

#[tokio::test]
async fn test_ls_output_format_conflicts_with_json() -> anyhow::Result<()> {
    let (_node, port, _client) = s3_server_and_client().await;
    let mut cmd = run_s3glob(
        port,
        &[
            "ls",
            "--output",
            "json",
            "--format",
            "{key}",
            "s3://anything/foo/*",
        ],
    )?;
    cmd.assert()
        .failure()
        .stderr(contains("--format").and(contains("--output")));
    Ok(())
}

#[tokio::test]
async fn test_ls_format_with_explicit_text_output_is_allowed() -> anyhow::Result<()> {
    // --format is rejected only against json/ndjson; explicit `--output text`
    // must still permit --format. (clap's conflicts_with would over-reject here.)
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "format-text-test";
    client.create_bucket().bucket(bucket).send().await?;
    create_object(&client, bucket, "prefix/file.txt").await?;

    // Distinctive prefix on the format so a regression that silently drops
    // --format (and falls back to default text formatting) would fail the
    // assertion — the default format does not emit "FMT:".
    let pattern = format!("s3://{}/prefix/*", bucket);
    let mut cmd = run_s3glob(
        port,
        &[
            "ls",
            "--output",
            "text",
            "--format",
            "FMT:{key}",
            pattern.as_str(),
        ],
    )?;
    cmd.assert()
        .success()
        .stdout(contains("FMT:prefix/file.txt"));
    Ok(())
}

/// Object sizes chosen to land in three different download pools
/// (`DownloadQueue::push`): the 50-byte object goes to the 200KB pool,
/// the 250 KB object to the 1 MB pool, and the 1.5 MB object to the 10 MB
/// pool. This stresses the assertion that arrival order doesn't break the
/// JSON / NDJSON contract (summary is always last; JSON wrapper is sorted).
const POOL_DIVERSE_SIZES: &[(usize, &str)] = &[
    (50, "a-tiny.txt"),
    (250_000, "b-medium.txt"),
    (1_500_000, "c-large.txt"),
];

#[rstest]
#[case::json("json", true)]
#[case::ndjson("ndjson", false)]
#[tokio::test]
async fn test_dl_output_json_round_trip(
    #[case] mode: &str,
    #[case] expect_sorted: bool,
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = format!("dl-rt-{mode}");
    client.create_bucket().bucket(&bucket).send().await?;
    let mut expected_total: u64 = 0;
    for (size, name) in POOL_DIVERSE_SIZES {
        create_object_with_checksum(&client, &bucket, &format!("prefix/{name}"), *size, sha256())
            .await?;
        expected_total += *size as u64;
    }

    let server_by_key = snapshot_by_key(
        &client
            .list_objects_v2()
            .bucket(&bucket)
            .prefix("prefix/")
            .send()
            .await?,
    );

    // Uploaded with SHA256 so assert_object_metadata_matches compares a
    // non-empty checksum_algorithms list, not just its absence.
    assert!(
        server_by_key
            .values()
            .all(|o| !o.checksum_algorithm().is_empty()),
        "server did not report checksum_algorithm: {server_by_key:#?}"
    );

    let tempdir = TempDir::new()?;
    let out_path = tempdir.path().to_str().unwrap();
    let pattern = format!("s3://{bucket}/prefix/*");
    let stdout = run_and_capture_stdout(run_s3glob(
        port,
        &[
            "dl",
            "--output",
            mode,
            "-p",
            "abs",
            pattern.as_str(),
            out_path,
        ],
    )?)?;

    let (downloads, summary) = parse_dl_records(&stdout, mode)?;
    assert_eq!(downloads.len(), server_by_key.len());

    if expect_sorted {
        let keys: Vec<&str> = downloads
            .iter()
            .map(|d| d["key"].as_str().unwrap())
            .collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted, "json downloads must be sorted by key");
    }

    for record in &downloads {
        let key = record["key"].as_str().unwrap();
        let server = server_by_key
            .get(key)
            .ok_or_else(|| anyhow::anyhow!("emitted key {key:?} not in server snapshot"))?;
        assert_object_metadata_matches(record, &bucket, server)?;
        let local_path = record["local_path"].as_str().unwrap();
        assert!(
            std::path::Path::new(local_path).exists(),
            "local_path {local_path} does not exist"
        );
    }
    assert_eq!(summary["bytes"], expected_total);
    for field in ["discovery_ms", "download_ms", "bytes_per_sec"] {
        assert!(
            summary.get(field).and_then(|v| v.as_u64()).is_some(),
            "summary missing or non-integer {field}: {summary}"
        );
    }
    Ok(())
}

/// Closing stdout early (e.g. piping to `head`) should not panic or
/// crash; s3glob must exit cleanly with status 0.
#[tokio::test]
async fn test_ls_pipe_closed_early_exits_cleanly() -> anyhow::Result<()> {
    use std::process::{Command as StdCommand, Stdio};

    let (_node, port, client) = s3_server_and_client().await;

    let bucket = "pipe-test";
    client.create_bucket().bucket(bucket).send().await?;
    for i in 0..200 {
        create_object(&client, bucket, &format!("prefix/{i:04}/file.txt")).await?;
    }

    // In `--stream` mode s3glob writes each result as it arrives, and the
    // reader below takes one line then drops the pipe so the next write
    // already hits EPIPE. That alone is enough to exercise the path. The
    // wide `--format` literal (~2 KiB/line, ~400 KiB total for 200 keys)
    // additionally makes it a hard guarantee: that much output cannot fit
    // the OS pipe buffer (~64 KiB), so the child is provably still blocked
    // in `write` when the reader drops, independent of streaming pace or
    // OS scheduling.
    let wide_format = format!("{}{{key}}", "x".repeat(2000));

    let cargo_bin = assert_cmd::cargo::cargo_bin("s3glob");
    let mut child = StdCommand::new(&cargo_bin)
        .env("AWS_ENDPOINT_URL", format!("http://127.0.0.1:{}", port))
        .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
        .env("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
        .args([
            "ls",
            "--stream",
            "--format",
            &wide_format,
            &format!("s3://{}/prefix/**", bucket),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    // Read just one line then drop the pipe — the child should keep
    // trying to write more, hit EPIPE, and exit cleanly.
    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    assert!(!line.is_empty(), "expected at least one output line");
    drop(reader);

    let output = child.wait_with_output()?;
    assert!(
        output.status.success(),
        "s3glob did not exit cleanly when stdout pipe closed: {:?}",
        output.status,
    );
    // The "Matched ..." summary is emitted to stderr after the stdout
    // loop exits, and must still appear when the pipe closed early.
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Matched "),
        "expected 'Matched' summary in stderr after pipe-close, got:\n{stderr}",
    );

    Ok(())
}

//
// Failure reporting: a failed request must never silently truncate output
//

/// Bucket with `prefix/NNNN/file.txt` for `count` prefixes.
async fn bucket_with_prefixes(client: &Client, bucket: &str, count: usize) -> anyhow::Result<()> {
    client.create_bucket().bucket(bucket).send().await?;
    for i in 0..count {
        create_object(client, bucket, &format!("prefix/{i:04}/file.txt")).await?;
    }
    Ok(())
}

#[rstest]
#[case::default(&[])]
#[case::fail_fast(&["--fail-fast"])]
#[case::fail_fast_then_negated(&["--fail-fast", "--no-fail-fast"])]
// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_ls_listing_failure_exits_nonzero(#[case] flags: &[&str]) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "ls-failure";
    bucket_with_prefixes(&client, bucket, 20).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0003/")]).await;

    // --no-recursive-auto-parallel sends each `prefix/NNNN/` straight to
    // the per-prefix recursive listing, which is where the failure lands.
    let pattern = format!("s3://{bucket}/prefix/*/**");
    let mut args = vec!["ls", "--no-recursive-auto-parallel", "--max-retries=0"];
    args.extend_from_slice(flags);
    args.push(&pattern);
    let output = run_s3glob(proxy.port, &args)?.output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    assert!(
        stderr.contains(&format!("listing s3://{bucket}/prefix/0003/")),
        "stderr should name the failed prefix:\n{stderr}"
    );
    assert!(
        stderr.contains("listing is incomplete"),
        "stderr:\n{stderr}"
    );
    assert!(!stdout.contains("prefix/0003/file.txt"));
    if flags.last() == Some(&"--fail-fast") {
        assert!(stderr.contains("--fail-fast"), "stderr:\n{stderr}");
    } else {
        // Without --fail-fast every other prefix is still listed.
        for i in (0..20).filter(|i| *i != 3) {
            let key = format!("prefix/{i:04}/file.txt");
            assert!(stdout.contains(&key), "missing {key} in:\n{stdout}");
        }
    }
    Ok(())
}

// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
/// Here the failing prefix is hit while discovering prefixes (the `*` in
/// `file*` is resolved by scanning each `prefix/NNNN/`), before any
/// per-prefix listing.
#[rstest]
#[case::default(&[])]
#[case::fail_fast(&["--fail-fast"])]
#[tokio::test(flavor = "multi_thread")]
async fn test_ls_discovery_failure_exits_nonzero(#[case] flags: &[&str]) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "discovery-failure";
    bucket_with_prefixes(&client, bucket, 5).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0003/")]).await;

    let pattern = format!("s3://{bucket}/prefix/*/file*");
    let mut args = vec!["ls", "--max-retries=0"];
    args.extend_from_slice(flags);
    args.push(&pattern);
    let output = run_s3glob(proxy.port, &args)?.output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    assert!(proxy.injected()[0] > 0, "fault never fired");
    assert!(
        stderr.contains(&format!("s3://{bucket}/prefix/0003/")),
        "stderr should name the failed prefix:\n{stderr}"
    );
    assert!(!stdout.contains("prefix/0003/file.txt"));
    if flags.is_empty() {
        for i in [0, 1, 2, 4] {
            let key = format!("prefix/{i:04}/file.txt");
            assert!(stdout.contains(&key), "missing {key} in:\n{stdout}");
        }
    }
    Ok(())
}

/// With `--max-parallelism=1` the per-prefix listings run one at a time
/// in key order, so `prefix/0000/` to `prefix/0002/` are found, and handed
/// to the downloader, before the listing of `prefix/0003/` fails.
#[rstest]
#[case::default(&[])]
#[case::fail_fast(&["--fail-fast"])]
// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_dl_listing_failure_exits_nonzero(#[case] flags: &[&str]) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "dl-failure";
    bucket_with_prefixes(&client, bucket, 5).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0003/")]).await;

    let tempdir = TempDir::new()?;
    let pattern = format!("s3://{bucket}/prefix/*/**");
    let mut args = vec![
        "dl",
        "--no-recursive-auto-parallel",
        "--max-retries=0",
        "--max-parallelism=1",
        "-pabs",
    ];
    args.extend_from_slice(flags);
    args.push(&pattern);
    args.push(tempdir.path().to_str().unwrap());
    let output = run_s3glob(proxy.port, &args)?.output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("download is incomplete"),
        "stderr:\n{stderr}"
    );
    tempdir
        .child("prefix/0003/file.txt")
        .assert(predicate::path::missing());
    // Found before the failure: downloaded in both modes.
    for i in [0, 1, 2] {
        tempdir
            .child(format!("prefix/{i:04}/file.txt"))
            .assert(predicate::path::exists());
    }
    if flags.is_empty() {
        tempdir
            .child("prefix/0004/file.txt")
            .assert(predicate::path::exists());
    } else {
        assert!(
            stderr.contains("stopped early because of --fail-fast"),
            "stderr:\n{stderr}"
        );
    }
    Ok(())
}

/// A pattern whose frontier expands past `--max-prefixes` before a step
/// that spends requests on it stops discovery: `ls` prints what discovery
/// found once each, then the limit error, and exits non-zero; `dl` misses
/// what the full run downloads and exits non-zero. An `Any` with no
/// request-spending step after it is not limited.
#[tokio::test]
async fn test_max_prefixes_limit_is_reported() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "prefix-limit";
    bucket_with_prefixes(&client, bucket, 5).await?;
    create_object(&client, bucket, "prefix/top1").await?;
    create_object(&client, bucket, "prefix/top2").await?;

    // `prefix/*` at the end: its five common prefixes cost no request, so
    // the limit doesn't apply and every match is printed.
    let last_any = format!("s3://{bucket}/prefix/*");
    let full = run_s3glob(port, &["ls", &last_any])?.output()?;
    let limited = run_s3glob(port, &["ls", "--max-prefixes=2", &last_any])?.output()?;
    let stderr = String::from_utf8_lossy(&limited.stderr);
    assert!(limited.status.success(), "stderr:\n{stderr}");
    assert!(!stderr.contains("ERROR"), "stderr:\n{stderr}");
    let full_stdout = String::from_utf8_lossy(&full.stdout);
    let limited_stdout = String::from_utf8_lossy(&limited.stdout);
    assert_eq!(limited_stdout, full_stdout);
    for want in ["prefix/top1", "prefix/top2", "prefix/0004/"] {
        assert!(limited_stdout.contains(want), "stdout:\n{limited_stdout}");
    }

    // `prefix/*/*`: the scan of `prefix/` finds five common prefixes, more
    // than 2, and the second `*` would scan each of them.
    let pattern = format!("s3://{bucket}/prefix/*/*");
    let output = run_s3glob(port, &["ls", "--max-prefixes=2", &pattern])?.output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "stderr:\n{stderr}");
    assert!(
        stderr.contains(
            "ERROR: discovery stopped: \"prefix/*\" expanded to more than 2 prefixes to search; \
             the listing may be missing matches. Raise --max-prefixes or narrow the pattern."
        ),
        "stderr:\n{stderr}"
    );
    assert!(
        stderr.contains(
            "discovery stopped at the --max-prefixes limit (2): listing may be incomplete"
        ),
        "stderr:\n{stderr}"
    );
    assert!(!stdout.contains("file.txt"), "stdout:\n{stdout}");
    let lines: Vec<&str> = stdout.lines().collect();
    let unique: std::collections::BTreeSet<&str> = lines.iter().copied().collect();
    assert!(unique.len() == lines.len(), "repeated lines:\n{stdout}");

    let full_dir = TempDir::new()?;
    let output = run_s3glob(
        port,
        &["dl", "-pabs", &pattern, full_dir.path().to_str().unwrap()],
    )?
    .output()?;
    assert!(
        output.status.success(),
        "stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    full_dir
        .child("prefix/0000/file.txt")
        .assert(predicate::path::exists());

    let tempdir = TempDir::new()?;
    let output = run_s3glob(
        port,
        &[
            "dl",
            "--max-prefixes=2",
            "-pabs",
            &pattern,
            tempdir.path().to_str().unwrap(),
        ],
    )?
    .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "stderr:\n{stderr}");
    assert!(
        stderr.contains(
            "discovery stopped at the --max-prefixes limit (2): download may be incomplete"
        ),
        "stderr:\n{stderr}"
    );
    tempdir
        .child("prefix/0000/file.txt")
        .assert(predicate::path::missing());
    Ok(())
}

/// The `*` after `prefix/NNNN/` is resolved by scanning each prefix
/// during discovery, and those scans find the matches themselves. With
/// `--max-parallelism=1` the scans run one at a time in key order, so
/// the fault on `prefix/0003/` lands after three prefixes have produced
/// matches.
#[rstest]
#[case::default(&[])]
#[case::fail_fast(&["--fail-fast"])]
// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_ls_discovery_fail_fast_keeps_earlier_matches(
    #[case] flags: &[&str],
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "discovery-earlier-matches";
    bucket_with_prefixes(&client, bucket, 6).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0003/")]).await;

    let pattern = format!("s3://{bucket}/prefix/*/*");
    let mut args = vec!["ls", "--max-retries=0", "--max-parallelism=1"];
    args.extend_from_slice(flags);
    args.push(&pattern);
    let output = run_s3glob(proxy.port, &args)?.output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    assert!(proxy.injected()[0] > 0, "fault never fired");
    assert!(
        stderr.contains("listing is incomplete"),
        "stderr:\n{stderr}"
    );
    assert!(!stdout.contains("prefix/0003/file.txt"));
    // Found before the fault: shown in both modes.
    for i in 0..3 {
        let key = format!("prefix/{i:04}/file.txt");
        assert!(stdout.contains(&key), "missing {key} in:\n{stdout}");
    }
    let after_fault = ["prefix/0004/file.txt", "prefix/0005/file.txt"];
    if flags.is_empty() {
        assert!(!stderr.contains("--fail-fast"), "stderr:\n{stderr}");
        for key in after_fault {
            assert!(stdout.contains(key), "missing {key} in:\n{stdout}");
        }
    } else {
        assert!(
            stderr.contains("stopped early because of --fail-fast"),
            "stderr:\n{stderr}"
        );
        for key in after_fault {
            assert!(
                !stdout.contains(key),
                "{key} listed after the fault:\n{stdout}"
            );
        }
    }
    Ok(())
}

/// Characterization of the CLI: one download fails.
///
/// `-p shortest` queues every download only after listing has ended, and
/// the download notification loop runs straight away. With
/// `--max-parallelism=1` the downloads run one at a time in listing
/// order, and the failing key is the first one listed, so when the loop
/// reads the failure at most one other download (the next one, which took
/// the freed slot) can be in flight. With `--fail-fast` the loop stops
/// there and the process exits, so at most that one other file exists.
/// It is not exactly zero only because that download can finish before
/// the process exits.
///
/// `listing_fault` adds a listing failure on `prefix/0006/`: under
/// `--fail-fast` listing stops there, the matches found before it are
/// queued, and the first failed download still stops the downloads.
#[rstest]
#[case::default(&[], false)]
#[case::fail_fast(&["--fail-fast"], false)]
#[case::fail_fast_after_listing_fault(&["--fail-fast"], true)]
// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_dl_download_failure(
    #[case] flags: &[&str],
    #[case] listing_fault: bool,
) -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "dl-download-failure";
    let count = 10;
    bucket_with_prefixes(&client, bucket, count).await?;
    let mut faults = vec![Fault::get_always("prefix/0000/file.txt")];
    if listing_fault {
        faults.push(Fault::always("prefix/0006/"));
    }
    let proxy = FaultProxy::start(port, faults).await;

    let tempdir = TempDir::new()?;
    let pattern = format!("s3://{bucket}/prefix/*/**");
    let mut args = vec![
        "dl",
        "--no-recursive-auto-parallel",
        "--max-retries=0",
        "--max-parallelism=1",
        "-pshortest",
    ];
    args.extend_from_slice(flags);
    args.push(&pattern);
    args.push(tempdir.path().to_str().unwrap());
    let output = run_s3glob(proxy.port, &args)?.output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    assert!(proxy.injected()[0] > 0, "download fault never fired");
    assert!(
        stderr.contains(&format!("downloading s3://{bucket}/prefix/0000/file.txt")),
        "stderr should name the failed download:\n{stderr}"
    );
    assert!(
        stderr.contains("download is incomplete"),
        "stderr:\n{stderr}"
    );
    // `-p shortest` strips the common `prefix/`.
    let exists = |i: usize| tempdir.child(format!("{i:04}/file.txt")).path().exists();
    assert!(!exists(0), "the failed download left a file");
    // Listed before the listing fault (if any); the rest were never found.
    let listed = if listing_fault { 6 } else { count };
    let downloaded = (1..listed).filter(|i| exists(*i)).count();
    if listing_fault {
        assert!(proxy.injected()[1] > 0, "listing fault never fired");
        assert!(
            stderr.contains(&format!("listing s3://{bucket}/prefix/0006/")),
            "stderr:\n{stderr}"
        );
        assert!((listed..count).all(|i| !exists(i)), "stderr:\n{stderr}");
    }
    if flags.is_empty() {
        assert!(!stderr.contains("--fail-fast"), "stderr:\n{stderr}");
        assert_eq!(downloaded, listed - 1, "stderr:\n{stderr}");
    } else {
        assert!(
            stderr.contains("stopped early because of --fail-fast"),
            "stderr:\n{stderr}"
        );
        assert!(
            downloaded <= 1,
            "{downloaded} downloads finished after the failed one; stderr:\n{stderr}"
        );
    }
    Ok(())
}

/// A key whose local path would leave the destination is a failed
/// download: nothing is requested or created for it, and the ordinary key
/// is still downloaded.
// The proxy runs in this process, so the test's blocking wait on s3glob
// must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_dl_refuses_keys_outside_the_destination() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "dl-hostile-keys";
    client.create_bucket().bucket(bucket).send().await?;
    for key in ["a/ok.txt", "a/stored-parent", "a/stored-absolute"] {
        create_object(&client, bucket, key).await?;
    }

    // Everything a hostile key could reach is inside `tempdir`.
    let tempdir = TempDir::new()?;
    let dest = tempdir.child("dest");
    let absolute_target = tempdir.child("absolute/x");
    let parent_key = "a/../parent/x".to_owned();
    let absolute_key = format!("a/{}", absolute_target.path().display());
    assert!(absolute_key.starts_with("a//"), "{absolute_key}");
    let proxy = FaultProxy::start_with_aliases(
        port,
        Vec::new(),
        vec![
            KeyAlias {
                stored: "a/stored-parent".to_owned(),
                shown: parent_key.clone(),
            },
            KeyAlias {
                stored: "a/stored-absolute".to_owned(),
                shown: absolute_key.clone(),
            },
        ],
    )
    .await;

    let output = run_s3glob(
        proxy.port,
        &[
            "dl",
            &format!("s3://{bucket}/a/**"),
            dest.path().to_str().unwrap(),
        ],
    )?
    .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    let entries = |dir: &std::path::Path| -> anyhow::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            names.push(entry?.file_name().to_string_lossy().into_owned());
        }
        names.sort();
        Ok(names)
    };
    assert_eq!(entries(tempdir.path())?, ["dest"], "stderr:\n{stderr}");
    assert_eq!(entries(dest.path())?, ["ok.txt"], "stderr:\n{stderr}");
    assert_eq!(proxy.alias_gets(), Vec::<String>::new());
    assert!(!output.status.success(), "stderr:\n{stderr}");
    for (key, reason) in [
        (&parent_key, "its local path contains `..`"),
        (&absolute_key, "its local path is absolute"),
    ] {
        let message = format!("downloading s3://{bucket}/{key}: refused: {reason}");
        assert!(stderr.contains(&message), "no {message:?} in:\n{stderr}");
    }
    Ok(())
}

/// A reader that closes stdout early chose to stop reading, so errors in
/// the part of the listing it never asked for must not fail the run.
// The fault proxy runs in this process, so the test's blocking wait on
// s3glob must not starve it.
#[tokio::test(flavor = "multi_thread")]
async fn test_ls_pipe_closed_with_listing_failure_exits_cleanly() -> anyhow::Result<()> {
    use std::process::{Command as StdCommand, Stdio};

    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "pipe-failure";
    bucket_with_prefixes(&client, bucket, 200).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0150/")]).await;

    // See test_ls_pipe_closed_early_exits_cleanly for why the format is wide.
    let wide_format = format!("{}{{key}}", "x".repeat(2000));
    let mut child = StdCommand::new(assert_cmd::cargo::cargo_bin("s3glob"))
        .env(
            "AWS_ENDPOINT_URL",
            format!("http://127.0.0.1:{}", proxy.port),
        )
        .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
        .env("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
        .args([
            "ls",
            "--stream",
            "--no-recursive-auto-parallel",
            "--max-retries=0",
            "--format",
            &wide_format,
            &format!("s3://{bucket}/prefix/*/**"),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let mut reader = BufReader::new(child.stdout.take().expect("piped stdout"));
    let mut line = String::new();
    reader.read_line(&mut line)?;
    assert!(!line.is_empty(), "expected at least one output line");
    drop(reader);

    let output = child.wait_with_output()?;
    assert!(
        output.status.success(),
        "s3glob should exit 0 when the reader closed stdout: {:?}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
    Ok(())
}

//
// Retries: throttled requests are retried, politely
//

#[tokio::test(flavor = "multi_thread")]
async fn test_ls_retries_throttled_listing() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "ls-retry";
    bucket_with_prefixes(&client, bucket, 20).await?;
    let proxy = FaultProxy::start(port, vec![Fault::times("prefix/0003/", 3)]).await;

    let pattern = format!("s3://{bucket}/prefix/*/**");
    let output = run_s3glob(
        proxy.port,
        &[
            "ls",
            "--no-recursive-auto-parallel",
            "--max-backoff=0.05",
            &pattern,
        ],
    )?
    .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        output.status.success(),
        "expected success, stderr:\n{stderr}"
    );
    assert_eq!(proxy.injected(), vec![3]);
    for i in 0..20 {
        let key = format!("prefix/{i:04}/file.txt");
        assert!(stdout.contains(&key), "missing {key} in:\n{stdout}");
    }
    assert!(
        stderr.contains("S3 is throttling requests (SlowDown):")
            && stderr.contains("reducing parallelism to"),
        "stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("S3 throttled 1 request (3 throttled responses in all)"),
        "stderr:\n{stderr}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ls_honors_server_retry_after() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "ls-retry-after";
    bucket_with_prefixes(&client, bucket, 3).await?;
    let proxy = FaultProxy::start(
        port,
        vec![Fault {
            retry_after_ms: Some(2000),
            ..Fault::times("prefix/0001/", 1)
        }],
    )
    .await;

    let pattern = format!("s3://{bucket}/prefix/*/**");
    let start = std::time::Instant::now();
    // --max-backoff is far below the server's request: the server wins.
    let output = run_s3glob(
        proxy.port,
        &[
            "ls",
            "--no-recursive-auto-parallel",
            "--max-backoff=0.01",
            &pattern,
        ],
    )?
    .output()?;
    let elapsed = start.elapsed();
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        output.status.success(),
        "expected success, stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("S3 asked for a 2s wait"),
        "stderr:\n{stderr}"
    );
    assert!(
        elapsed >= std::time::Duration::from_secs(2),
        "finished in {elapsed:?}, before the requested wait"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ls_gives_up_after_max_retries() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "ls-give-up";
    bucket_with_prefixes(&client, bucket, 3).await?;
    let proxy = FaultProxy::start(port, vec![Fault::always("prefix/0001/")]).await;

    let pattern = format!("s3://{bucket}/prefix/*/**");
    let output = run_s3glob(
        proxy.port,
        &[
            "ls",
            "--no-recursive-auto-parallel",
            "--max-retries=2",
            "--max-backoff=0.01",
            &pattern,
        ],
    )?
    .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "expected failure, stderr:\n{stderr}"
    );
    // One attempt plus two retries.
    assert_eq!(proxy.injected(), vec![3]);
    assert!(
        stderr.contains("still throttled after 2 retries"),
        "stderr:\n{stderr}"
    );
    Ok(())
}

/// Known-answer cases where versitygw differs from AWS's documented
/// ListObjectsV2 behaviour, each with its reason. The fake's unit tests pin
/// AWS's answer for every case, these included. A case listed here must
/// still differ, so the list shrinks when versitygw catches up.
const VERSITYGW_EXCEPTIONS: &[(&str, &str)] = &[];

/// One listed page: its keys, common prefixes, `KeyCount` and
/// `IsTruncated`.
type ListedPage = (Vec<String>, Vec<String>, i32, bool);

/// The fake keyspace's known-answer cases, run against versitygw as an
/// S3-compatible reference with a small `max-keys`.
#[tokio::test]
async fn test_listing_known_answers_match_versitygw() -> anyhow::Result<()> {
    use common::listing_cases::CASES;

    let (_node, _port, client) = s3_server_and_client().await;
    assert!(!CASES.is_empty());
    let mut mismatches = Vec::new();
    for (i, case) in CASES.iter().enumerate() {
        let bucket = format!("known-answer-{i}");
        client.create_bucket().bucket(&bucket).send().await?;
        for key in case.keys {
            // Empty, because versitygw refuses a folder marker (`a/`) with
            // a body.
            create_object_with_size(&client, &bucket, key, 0).await?;
        }
        let want: Vec<ListedPage> = case
            .pages
            .iter()
            .enumerate()
            .map(|(n, page)| {
                (
                    page.objects.iter().map(|k| k.to_string()).collect(),
                    page.common_prefixes.iter().map(|p| p.to_string()).collect(),
                    i32::try_from(page.objects.len() + page.common_prefixes.len()).unwrap(),
                    n + 1 < case.pages.len(),
                )
            })
            .collect();
        let got = list_known_answer_case(&client, &bucket, case, want.len() + 2).await?;
        let exception = VERSITYGW_EXCEPTIONS
            .iter()
            .find(|(name, _)| *name == case.name);
        match exception {
            None if got != want => mismatches.push(format!(
                "{}:\n  versitygw: {got:?}\n  AWS:       {want:?}",
                case.name
            )),
            Some((name, _)) if got == want => mismatches.push(format!(
                "{name}: listed as an exception but versitygw now agrees with AWS; remove it"
            )),
            None | Some(_) => {}
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    Ok(())
}

/// Follow continuation tokens from the case's first request, stopping
/// after `max_pages` so a token that doesn't advance can't loop forever.
async fn list_known_answer_case(
    client: &Client,
    bucket: &str,
    case: &common::listing_cases::ListingCase,
    max_pages: usize,
) -> anyhow::Result<Vec<ListedPage>> {
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    while pages.len() < max_pages {
        let mut request = client
            .list_objects_v2()
            .bucket(bucket)
            .prefix(case.prefix)
            .set_delimiter(case.delimiter.map(str::to_owned))
            .max_keys(case.max_keys)
            .set_continuation_token(token.clone());
        if token.is_none() {
            request = request.set_start_after(case.start_after.map(str::to_owned));
        }
        let output = request.send().await?;
        let truncated = output.is_truncated == Some(true);
        pages.push((
            output
                .contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned))
                .collect(),
            output
                .common_prefixes()
                .iter()
                .filter_map(|p| p.prefix().map(str::to_owned))
                .collect(),
            output.key_count.unwrap_or(0),
            truncated,
        ));
        token = output.next_continuation_token;
        if !truncated {
            break;
        }
    }
    Ok(pages)
}

/// A `*` after a filter matches within the level an earlier scan returned:
/// `*d*/a/c` finds `xdy/a/c`, three levels down, and nothing else.
#[tokio::test]
async fn test_any_after_filter_finds_deep_literal() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "any-after-filter";
    client.create_bucket().bucket(bucket).send().await?;
    for key in ["xdy/a/c", "xdy/b/c", "zzz/a/c"] {
        create_object(&client, bucket, key).await?;
    }

    let pattern = format!("s3://{bucket}/*d*/a/c");
    let output = run_s3glob(port, &["ls", &pattern])?.output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stderr:\n{stderr}");
    assert!(stdout.contains("xdy/a/c"), "stdout:\n{stdout}");
    assert!(!stdout.contains("xdy/b/c"), "stdout:\n{stdout}");
    assert!(!stdout.contains("zzz/a/c"), "stdout:\n{stdout}");
    assert_eq!(stdout.matches("xdy/a/c").count(), 1, "stdout:\n{stdout}");
    Ok(())
}

/// With `cross_delim` on (the default), `[!x]` can match the delimiter
/// that ends the level `a` was listed into, so `a[!x]b*` goes on beneath
/// `a/` and finds `a/bc`. With it off, the class stays within a level.
#[tokio::test]
async fn test_cross_delim_part_goes_on_beneath_the_level() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "cross-delim-beneath";
    client.create_bucket().bucket(bucket).send().await?;
    // No key at the top level: a match there would keep `a/` alive past
    // the `b` filter by another path.
    for key in ["a/bc", "a/cb"] {
        create_object(&client, bucket, key).await?;
    }

    let pattern = format!("s3://{bucket}/a[!x]b*");
    for (mode, expect_beneath) in [("--cross-delim=true", true), ("--no-cross-delim", false)] {
        let output = run_s3glob(port, &["ls", mode, &pattern])?.output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{mode} stderr:\n{stderr}");
        assert_eq!(
            stdout.matches("a/bc").count(),
            usize::from(expect_beneath),
            "{mode} stdout:\n{stdout}"
        );
        assert!(!stdout.contains("a/cb"), "{mode} stdout:\n{stdout}");
    }
    Ok(())
}

/// `S3GLOB_CROSS_DELIM` is only the default: either flag wins over it, and the
/// later flag wins over the earlier one. What was in force shows in whether
/// `a[!x]b*` finds `a/bc`.
#[tokio::test]
async fn test_cross_delim_flags_win_over_the_variable() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "cross-delim-variable";
    client.create_bucket().bucket(bucket).send().await?;
    create_object(&client, bucket, "a/bc").await?;

    let pattern = format!("s3://{bucket}/a[!x]b*");
    const ON: &str = "--cross-delim=true";
    const OFF: &str = "--no-cross-delim";
    for variable in [None, Some("true"), Some("false")] {
        for (flags, set) in [
            (&[][..], None),
            (&[ON], Some(true)),
            (&["--cross-delim=false"], Some(false)),
            (&[OFF], Some(false)),
            (&[ON, OFF], Some(false)),
            (&[OFF, ON], Some(true)),
        ] {
            let case = format!("{variable:?} {flags:?}");
            let mut command = run_s3glob(port, &[&["ls"], flags, &[&pattern]].concat())?;
            match variable {
                Some(value) => command.env("S3GLOB_CROSS_DELIM", value),
                None => command.env_remove("S3GLOB_CROSS_DELIM"),
            };
            let output = command.output()?;
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{case} stderr:\n{stderr}");
            let on = set.unwrap_or(variable != Some("false"));
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert_eq!(stdout.contains("a/bc"), on, "{case} stdout:\n{stdout}");
        }
    }

    let output = run_s3glob(port, &["ls", &pattern])?
        .env("S3GLOB_CROSS_DELIM", "nope")
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && stderr.contains("S3GLOB_CROSS_DELIM"));
    Ok(())
}

/// A literal after a level the second `*` listed is anchored where the
/// pattern before it ends: `*{d,d/e}*/q/r` lists beneath `xd/` (viable
/// through `d/e`) and still finds `xd/q/r`, in both `cross_delim` modes.
#[tokio::test]
async fn test_choice_anchored_where_pattern_before_ends() -> anyhow::Result<()> {
    let (_node, port, client) = s3_server_and_client().await;
    let bucket = "choice-anchored";
    client.create_bucket().bucket(bucket).send().await?;
    for key in ["xd/q/r", "xd/z/r"] {
        create_object(&client, bucket, key).await?;
    }

    let pattern = format!("s3://{bucket}/*{{d,d/e}}*/q/r");
    for mode in ["--cross-delim=true", "--no-cross-delim"] {
        let output = run_s3glob(port, &["ls", mode, &pattern])?.output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{mode} stderr:\n{stderr}");
        assert_eq!(
            stdout.matches("xd/q/r").count(),
            1,
            "{mode} stdout:\n{stdout}"
        );
        assert!(!stdout.contains("xd/z/r"), "{mode} stdout:\n{stdout}");
    }
    Ok(())
}
