//! The one place a `ProptestConfig` is built.
//!
//! A `cases:` set explicitly in a config overrides `PROPTEST_CASES`, so every
//! proptest in the workspace takes its config from [`config`]: the variable
//! wins when set, and the property's own default applies otherwise.
//! `clippy.toml` bans `Config::with_cases`, and a test below scans every
//! package's sources for a `cases:` field or a `Config::default` call
//! outside this module. A `TestRunner` built another way
//! (`TestRunner::deterministic`) is not caught; it sets no case count.

use proptest::test_runner::Config;

const CASES_VAR: &str = "PROPTEST_CASES";

/// A config running `default_cases` cases, or `PROPTEST_CASES` when that is
/// set. A set but unparsable value panics: ignoring it is the failure this
/// module exists to prevent.
pub fn config(default_cases: u32) -> Config {
    config_with_cases(cases(
        default_cases,
        std::env::var(CASES_VAR).ok().as_deref(),
    ))
}

fn cases(default_cases: u32, var: Option<&str>) -> u32 {
    match var {
        None => default_cases,
        Some(value) => value
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{CASES_VAR}={value:?} is not a case count")),
    }
}

/// `Config` with only its case count chosen. Proptest's own `Config::default`
/// also reads `PROPTEST_CASES`, which is why a config that names `cases`
/// must come through here.
fn config_with_cases(cases: u32) -> Config {
    Config {
        cases,
        ..Config::default()
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;

    use super::*;

    #[test]
    fn the_variable_overrides_the_default_and_unset_keeps_it() {
        check!(cases(256, None) == 256);
        check!(cases(256, Some("3000")) == 3000);
        check!(cases(256, Some(" 7\n")) == 7);
    }

    #[test]
    #[should_panic(expected = "PROPTEST_CASES=\"lots\"")]
    fn an_unparsable_variable_is_loud() {
        cases(256, Some("lots"));
    }

    /// Lines that build a config other than through [`config`]: a `cases:`
    /// field (on a line of its own, or in a one-line `...Config { .. }`
    /// literal), or a `Config::default`/`ProptestConfig::default` call.
    fn bypasses(source: &str) -> Vec<&str> {
        source
            .lines()
            .filter(|line| {
                let code = line.split("//").next().unwrap_or_default();
                code.contains("Config::default")
                    || code.trim_start().starts_with("cases:")
                    || (code.contains("Config") && code.contains("cases:"))
            })
            .collect()
    }

    fn rust_sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                rust_sources(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }

    /// Every file under each package's `src` builds its proptest configs
    /// through [`config`]. The one allowed `Config::default` is this
    /// module's.
    #[test]
    fn no_proptest_config_bypasses_the_helper() {
        // This package is `crates/<name>`, beside the other members.
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut packages = vec![crates.join("..")];
        packages.extend(
            std::fs::read_dir(&crates)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.join("Cargo.toml").exists()),
        );
        check!(packages.len() > 1);
        let mut files = Vec::new();
        for package in packages {
            let before = files.len();
            rust_sources(&package.join("src"), &mut files);
            check!(files.len() > before, "no sources in {}", package.display());
        }
        let mut found = Vec::new();
        for file in files.iter().filter(|f| !f.ends_with("proptest_support.rs")) {
            let source = std::fs::read_to_string(file).unwrap();
            found.extend(
                bypasses(&source)
                    .into_iter()
                    .map(|line| format!("{}: {line}", file.display())),
            );
        }
        check!(found.is_empty(), "{found:#?}");
    }

    #[test]
    fn the_scan_sees_each_way_to_bypass() {
        check!(bypasses("        cases: 256,").len() == 1);
        check!(bypasses("..ProptestConfig::default()").len() == 1);
        check!(bypasses("Config::default(),").len() == 1);
        check!(bypasses("ProptestConfig { cases: 5, ..Default::default() }").len() == 1);
        check!(bypasses("fn f(delim: char, cases: &[&str]) {}").is_empty());
        check!(bypasses("..crate::proptest_support::config(256)").is_empty());
        check!(bypasses("// cases: 256").is_empty());
    }
}
