//! `s3glob gui`: finds the program `s3glob-gui` and runs it with the same
//! arguments (ARCHITECTURE.md § The shared app core § Crates).

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command as Program;

use anyhow::{Context as _, Result};
use clap::Parser as _;
use s3glob::options::STARTED_BY_S3GLOB;

use crate::{Command, Opts, message_err};

/// What is printed when there is no `s3glob-gui`.
const NOT_INSTALLED: &str = "\
s3glob gui needs the program s3glob-gui, which is not installed.
Install it beside s3glob, or on your PATH, from
  https://github.com/quodlibetor/s3glob/releases/latest
or with
  cargo install --git https://github.com/quodlibetor/s3glob s3glob-gui --locked";

/// Become `s3glob-gui`, or on Windows run it and exit with its status.
/// Returns only when it could not be started.
pub(crate) fn run() -> Result<()> {
    let Some(program) = installed() else {
        message_err!("{NOT_INSTALLED}");
        std::process::exit(1);
    };
    let mut command = Program::new(&program);
    command.args(arguments(std::env::args_os()));
    Err(anyhow::Error::from(start(&mut command)))
        .with_context(|| format!("could not run {}", program.display()))
}

/// The program `s3glob gui` runs, if there is one.
pub(crate) fn installed() -> Option<PathBuf> {
    let own = std::env::current_exe().ok();
    let path = std::env::var_os("PATH");
    program(own.as_deref(), path.as_deref())
}

#[cfg(unix)]
fn start(command: &mut Program) -> std::io::Error {
    std::os::unix::process::CommandExt::exec(command)
}

#[cfg(not(unix))]
fn start(command: &mut Program) -> std::io::Error {
    // What the window starts has nothing to read here, as `terminal::leave` has
    // it for the others.
    match command.stdin(std::process::Stdio::null()).status() {
        // No code: it was ended from outside.
        Ok(status) => std::process::exit(status.code().unwrap_or(1)),
        Err(error) => error,
    }
}

/// The one decider for which program `s3glob gui` runs: the one beside `own`,
/// this program's path, or else the first on `path`. A relative entry of
/// `path` is passed over, so that the directory a shell is in can't choose
/// the program.
fn program(own: Option<&Path>, path: Option<&OsStr>) -> Option<PathBuf> {
    let name = format!("s3glob-gui{}", std::env::consts::EXE_SUFFIX);
    let beside = own.and_then(Path::parent).map(Path::to_owned);
    let on_path = path.into_iter().flat_map(std::env::split_paths);
    beside
        .into_iter()
        .chain(on_path.filter(|dir| dir.is_absolute()))
        .map(|dir| dir.join(&name))
        .find(|program| can_run(program))
}

#[cfg(unix)]
fn can_run(program: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::metadata(program).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn can_run(program: &Path) -> bool {
    program.is_file()
}

/// What `s3glob-gui` is given: that this program started it, then `argv`,
/// which parsed as `gui`, without its first word and `gui` itself.
/// An option's value can be `gui` too: the subcommand is the first word that
/// makes the words up to it parse as one.
fn arguments(argv: impl Iterator<Item = OsString>) -> Vec<OsString> {
    let argv: Vec<OsString> = argv.collect();
    let gui = (1..argv.len()).find(|&i| {
        Opts::try_parse_from(&argv[..=i])
            .is_ok_and(|opts| matches!(opts.command, Command::Gui { pattern: _ }))
    });
    let words = argv
        .into_iter()
        .enumerate()
        .filter(|(i, _)| *i > 0 && Some(*i) != gui)
        .map(|(_, word)| word);
    // First, where no `--` of the person's can make a pattern of it.
    std::iter::once(format!("--{STARTED_BY_S3GLOB}").into())
        .chain(words)
        .collect()
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory as _;
    use rstest::rstest;
    use s3glob::options::GuiOpts;

    use super::*;

    #[rstest]
    #[case(&["gui"], &[])]
    #[case(&["gui", "gui"], &["gui"])]
    #[case(&["gui", "b/*", "-v"], &["b/*", "-v"])]
    #[case(&["-v", "gui", "b"], &["-v", "b"])]
    #[case(&["--region", "gui", "-v", "gui", "b"], &["--region", "gui", "-v", "b"])]
    #[case(&["--region=gui", "gui", "--region", "gui"], &["--region=gui", "--region", "gui"])]
    #[case(&["--region", "a", "gui", "--region", "b", "x"], &["--region", "a", "--region", "b", "x"])]
    #[case(&["gui", "--fail-fast", "x", "--no-fail-fast"], &["--fail-fast", "x", "--no-fail-fast"])]
    #[case(&["-vv", "gui", "x"], &["-vv", "x"])]
    #[case(&["gui", "x", "-v", "-v"], &["x", "-v", "-v"])]
    #[case(&["gui", "--", "x"], &["--", "x"])]
    fn the_other_program_is_told_who_started_it_and_gets_every_argument_but_gui(
        #[case] argv: &[&str],
        #[case] want: &[&str],
    ) {
        let argv = || ["s3glob"].iter().chain(argv).map(OsString::from);
        let given = arguments(argv());
        assert_eq!(given[0], "--started-by-s3glob");
        assert_eq!(given[1..], *want);

        // That program accepts them, and reads them as this one does.
        let program = [OsString::from("s3glob-gui")];
        let there = GuiOpts::try_parse_from(program.into_iter().chain(given)).unwrap();
        let here = Opts::try_parse_from(argv()).unwrap();
        let Command::Gui { pattern } = here.command else {
            panic!("no gui: {here:?}");
        };
        assert_eq!(there.pattern, pattern);
        assert!(there.started_by_s3glob);
        assert_eq!(format!("{:?}", there.global), format!("{:?}", here.global));
    }

    #[test]
    fn who_started_the_other_program_is_no_documented_option() {
        let help = GuiOpts::command().render_long_help().to_string();
        assert!(help.contains("--no-sign-request"), "{help}");
        assert!(!help.contains(STARTED_BY_S3GLOB), "{help}");
        assert!(!GuiOpts::parse_from(["s3glob-gui"]).started_by_s3glob);
    }

    /// A file that can be run, or can't, as `s3glob-gui` in a new `dir`.
    fn install(dir: &Path, runs: bool) -> PathBuf {
        let program = dir.join(format!("s3glob-gui{}", std::env::consts::EXE_SUFFIX));
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(&program, "").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = if runs { 0o755 } else { 0o644 };
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        assert_eq!(can_run(&program), runs || cfg!(not(unix)));
        program
    }

    #[test]
    fn the_program_is_beside_this_one_or_else_on_the_path() {
        let dir = assert_fs::TempDir::new().unwrap();
        let at = |sub: &str| dir.path().join(sub);
        let own = at("own").join("s3glob");
        let path = std::env::join_paths(["empty", "first", "second"].map(at)).unwrap();
        let found = || program(Some(&own), Some(&path));

        assert_eq!(found(), None);
        let second = install(&at("second"), true);
        assert_eq!(found(), Some(second));
        let first = install(&at("first"), true);
        assert_eq!(found(), Some(first.clone()));
        if cfg!(unix) {
            install(&at("own"), false);
            assert_eq!(found(), Some(first));
        }
        let own_one = install(&at("own"), true);
        assert_eq!(found(), Some(own_one));
        assert_eq!(program(None, None), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_relative_entry_of_the_path_is_passed_over() {
        let dir = assert_fs::TempDir::new().unwrap();
        install(dir.path(), true);
        // The same directory, from the one the test runs in.
        let up = std::env::current_dir()
            .unwrap()
            .components()
            .skip(1)
            .count();
        let relative: PathBuf = std::iter::repeat_n("..", up).collect();
        let relative = relative.join(dir.path().strip_prefix("/").unwrap());
        assert!(relative.join("s3glob-gui").is_file());
        assert!(program(None, Some(dir.path().as_os_str())).is_some());
        assert_eq!(program(None, Some(relative.as_os_str())), None);
    }
}
