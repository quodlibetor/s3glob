//! What `s3glob`'s programs share: the matcher and the listing seam, the
//! session and its cache, the bucket, retries, downloads, the options and
//! connection every program starts from, the log of past queries, and [`app`], what an app with a
//! person in front of it does whatever its toolkit is.
//!
//! It names no terminal and no GUI toolkit: none is among its dependencies.
//! ARCHITECTURE.md § *The shared app core* has the design. An item is `pub`
//! only when another package, or its tests, use it, so the rest stays covered
//! by the compiler's dead-code warnings. The fakes that `test-support` turns on
//! are shared whole.

pub mod app;
pub mod bucket;
pub mod cache;
pub mod columns;
pub mod connect;
mod credential_process;
pub mod download;
pub mod glob_matcher;
pub mod listing;
pub mod logging;
pub mod messaging;
pub mod object;
pub mod open_files;
pub mod options;
pub mod path_mode;
mod platform_tls;
pub mod progress;
#[cfg(any(test, feature = "test-support"))]
pub mod proptest_support;
pub mod query_log;
pub mod retry;
pub mod run_control;
pub mod session;
mod settings;
pub mod spawn;
pub mod stderr_capture;
pub mod stop;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no app reads it before the next change")
)]
mod waits;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use assert2::check;

    /// What each package in a `Cargo.lock` depends on, by name. Versions of
    /// one package are taken together.
    fn dependencies(lock: &str) -> BTreeMap<&str, Vec<&str>> {
        let mut all = BTreeMap::<&str, Vec<&str>>::new();
        for package in lock.split("[[package]]").skip(1) {
            let lines = || package.lines().map(str::trim);
            let name = lines()
                .find_map(|line| line.strip_prefix("name = \"")?.strip_suffix('"'))
                .unwrap();
            // Each is `"name",`, `"name version",` or longer.
            let on = lines()
                .skip_while(|line| *line != "dependencies = [")
                .skip(1)
                .take_while(|line| *line != "]")
                .map(|line| line.trim_matches(['"', ',']).split(' ').next().unwrap());
            all.entry(name).or_default().extend(on);
        }
        all
    }

    /// `Cargo.lock` lists a dependency's optional crates once any member
    /// turns them on, so this sees what another package's features bring
    /// under the core, which `cargo tree -p s3glob-core` does not.
    #[test]
    fn no_terminal_crate_is_under_the_core() {
        let all = dependencies(include_str!("../../../Cargo.lock"));
        let core = under(&all, "s3glob-core");
        // Under it only through another package, so the walk goes on past
        // the core's own list.
        check!(core.contains("mio"));
        // Each is in the file, or the checks below would hold for a
        // misspelt name.
        for toolkit in ["ratatui", "crossterm", "tui-panel-select", "gpui"] {
            check!(all.contains_key(toolkit));
            check!(!core.contains(toolkit));
        }
        // The command line's own packages: a build of them needs no GUI
        // toolkit, and the two apps don't share one.
        check!(under(&all, "s3glob").contains("ratatui"));
        check!(!under(&all, "s3glob").contains("gpui"));
        check!(under(&all, "s3glob-gui").contains("gpui"));
        check!(!under(&all, "s3glob-gui").contains("ratatui"));
    }

    /// `package` and all that it depends on.
    fn under<'a>(all: &BTreeMap<&'a str, Vec<&'a str>>, package: &'a str) -> BTreeSet<&'a str> {
        let mut under = BTreeSet::new();
        let mut unread = vec![package];
        while let Some(name) = unread.pop() {
            if under.insert(name) {
                unread.extend(&all[name]);
            }
        }
        under
    }
}
