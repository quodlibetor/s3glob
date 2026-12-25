//! `s3glob self-update`: replaces this program with the newest release, by
//! that release's own installer (ARCHITECTURE.md § Self-update).

use std::ffi::OsStr;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command as Program;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use axoupdater::{
    AxoUpdater, AxoupdateError, AxoupdateResult, ReleaseSource, ReleaseSourceType, Version,
};
use s3glob::progressln;

use crate::gui;

/// The name that the releases, the receipt and the program share.
const APP: &str = "s3glob";
const RUNNING: &str = env!("CARGO_PKG_VERSION");
const OWNER: &str = "quodlibetor";
const RELEASES: &str = "https://github.com/quodlibetor/s3glob/releases/latest";

/// The longest wait for GitHub's answer, and for the installer's script.
const PATIENCE: Duration = Duration::from_secs(60);

pub(crate) async fn run() -> Result<()> {
    let exe = std::env::current_exe()
        .and_then(|exe| exe.canonicalize())
        .context("could not find out where s3glob is installed")?;
    let program_files =
        std::env::var_os("ProgramFiles").and_then(|dir| Path::new(&dir).canonicalize().ok());
    if let Some(manager) = manager(&exe, program_files.as_deref()) {
        bail!("{}", manager.how_to_update());
    }
    let Some(mut updater) = updater(&exe)? else {
        bail!(
            "s3glob's install script didn't install this copy, {}, so self-update \
             can't update it. Update it the way you installed it, or get the newest \
             release from\n  {RELEASES}",
            exe.display()
        );
    };

    let newest = in_time(updater.query_new_version())
        .await
        .context("could not find out which release of s3glob is the newest")?
        .context("s3glob has no release")?
        .clone();
    if newest > RUNNING.parse()? {
        can_replace(&exe)?;
        progressln!("Updating s3glob {RUNNING}...");
        let dir = private_dir().context("could not make a temporary directory")?;
        let script = installer(&newest, dir.path())
            .await
            .context("could not download the newest release's installer")?;
        updater.configure_installer_path(script);
        updater
            .run()
            .await
            .context("could not install the newest release of s3glob")?;
        check_installed(&exe, &newest)?;
        writeln!(
            std::io::stdout(),
            "Updated s3glob from {RUNNING} to {newest}."
        )?;
    } else {
        writeln!(
            std::io::stdout(),
            "This is s3glob {RUNNING}, and there is no newer release."
        )?;
    }
    if let Some(app) = desktop_app() {
        progressln!(
            "The desktop app is a separate download, which this doesn't update: {}\n  {RELEASES}",
            app.display()
        );
    }
    Ok(())
}

/// What installs and updates s3glob by itself, without a receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Manager {
    Homebrew,
    Mise,
    Msi,
    Cargo,
}

impl Manager {
    fn how_to_update(self) -> String {
        match self {
            Manager::Homebrew => "Homebrew installed this copy of s3glob. Update it with\n  \
                 brew upgrade quodlibetor/tap/s3glob"
                .to_owned(),
            Manager::Mise => "mise installed this copy of s3glob. Update it with `mise upgrade` \
                 and the name that `mise ls` has for it."
                .to_owned(),
            Manager::Msi => format!(
                "An .msi file installed this copy of s3glob. Update it with \
                 s3glob-x86_64-pc-windows-msvc.msi from\n  {RELEASES}"
            ),
            Manager::Cargo => "cargo installed this copy of s3glob. Update it with\n  \
                 cargo install --git https://github.com/quodlibetor/s3glob s3glob --locked"
                .to_owned(),
        }
    }
}

/// Who installed `exe`, a path without symlinks, if that can be told.
fn manager(exe: &Path, program_files: Option<&Path>) -> Option<Manager> {
    let dirs: Vec<&OsStr> = exe.iter().collect();
    let has = |pair: [&str; 2]| dirs.windows(2).any(|dirs| dirs == pair.map(OsStr::new));
    if has(["Cellar", APP]) {
        Some(Manager::Homebrew)
    } else if has(["mise", "installs"]) {
        Some(Manager::Mise)
    } else if program_files.is_some_and(|dir| exe.starts_with(dir.join(APP))) {
        Some(Manager::Msi)
    } else if cargo_installed(exe) {
        Some(Manager::Cargo)
    } else {
        None
    }
}

/// Whether cargo's own record has this version in `exe`'s directory, which is
/// where the install script puts its copy too. An older version in it is from
/// before that script ran.
fn cargo_installed(exe: &Path) -> bool {
    let Some(root) = exe.parent().and_then(Path::parent) else {
        return false;
    };
    let entry = format!("\"{APP} {RUNNING} (");
    std::fs::read_to_string(root.join(".crates.toml"))
        .is_ok_and(|record| record.lines().any(|line| line.starts_with(&entry)))
}

/// An updater for `exe`, if the install script's receipt is for it.
fn updater(exe: &Path) -> Result<Option<AxoUpdater>> {
    // The script would write `s3glob` beside a copy with another name.
    if exe.file_stem() != Some(OsStr::new(APP)) {
        return Ok(None);
    }
    let mut updater = AxoUpdater::new_for(APP);
    match updater.load_receipt() {
        Ok(_) => {}
        Err(AxoupdateError::NoReceipt { .. } | AxoupdateError::NoHome {}) => return Ok(None),
        Err(error) => return Err(error).context("could not read the install script's receipt"),
    }
    // axoupdater takes a program in the prefix itself for the receipt's too, but
    // the installers write to `bin` in it, whatever layout the receipt names.
    let bin = updater.install_prefix_root()?.join("bin");
    let in_bin = bin
        .canonicalize()
        .is_ok_and(|bin| exe.parent() == Some(bin.as_path()));
    if !in_bin || !updater.check_receipt_is_for_this_executable()? {
        return Ok(None);
    }
    // The repository that `installer` downloads from.
    updater.set_release_source(ReleaseSource {
        release_type: ReleaseSourceType::GitHub,
        owner: OWNER.to_owned(),
        name: APP.to_owned(),
        app_name: APP.to_owned(),
    });
    updater.set_current_version(RUNNING.parse()?)?;
    updater.disable_installer_output();
    Ok(Some(updater))
}

/// A temporary directory that no other user can write to, whatever the umask: a
/// script in it is about to be run.
fn private_dir() -> std::io::Result<tempfile::TempDir> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let private = std::fs::Permissions::from_mode(0o700);
        tempfile::Builder::new().permissions(private).tempdir()
    }
    // A person's own temporary directory is theirs alone there.
    #[cfg(not(unix))]
    tempfile::tempdir()
}

/// The installer of the release `newest`, downloaded into `dir`.
///
/// axoupdater would download it itself, but runs whatever comes back, an error's
/// page too.
async fn installer(newest: &Version, dir: &Path) -> Result<String> {
    let name = format!(
        "{APP}-installer.{}",
        if cfg!(windows) { "ps1" } else { "sh" }
    );
    // Set, these redirect axoupdater and the installer itself too.
    let base = [
        "S3GLOB_INSTALLER_GHE_BASE_URL",
        "S3GLOB_INSTALLER_GITHUB_BASE_URL",
    ]
    .into_iter()
    .find_map(|name| std::env::var(name).ok())
    .unwrap_or_else(|| "https://github.com".to_owned());
    let base = base.trim_end_matches('/');
    let url = format!("{base}/{OWNER}/{APP}/releases/download/v{newest}/{name}");
    let script = in_time(async {
        let answer = reqwest::get(url).await?.error_for_status()?;
        Ok(answer.bytes().await?)
    })
    .await?;
    if script.trim_ascii().is_empty() {
        bail!("GitHub sent an empty file");
    }
    let path = dir.join(name);
    std::fs::write(&path, script)?;
    // axoupdater starts it as a program, except on Windows, by PowerShell.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))?;
    }
    path.into_os_string()
        .into_string()
        .map_err(|path| anyhow::anyhow!("{} is not UTF-8", path.display()))
}

/// Fails if the program at `exe` doesn't run, or is still this version: an
/// installer can exit with 0 and have installed nothing. What else a later
/// release says for `--version` is its own business.
fn check_installed(exe: &Path, newest: &Version) -> Result<()> {
    let there = match Program::new(exe).arg("--version").output() {
        Ok(output) if output.status.success() => {
            let said = String::from_utf8_lossy(&output.stdout);
            if !said.split_whitespace().any(|word| word == RUNNING) {
                return Ok(());
            }
            format!("is still {RUNNING}")
        }
        Ok(output) => format!("doesn't run ({})", output.status),
        Err(error) => format!("can't be run: {error}"),
    };
    bail!(
        "s3glob was not updated to {newest}: its installer reported no error, but {} {there}. \
         To install it again, see\n  {RELEASES}",
        exe.display()
    )
}

/// `asked`'s answer, or why there is none, in a person's words.
async fn in_time<T>(asked: impl Future<Output = AxoupdateResult<T>>) -> Result<T> {
    let Ok(answer) = tokio::time::timeout(PATIENCE, asked).await else {
        bail!("GitHub didn't answer within {} seconds", PATIENCE.as_secs());
    };
    answer.map_err(|error| {
        let why = match &error {
            AxoupdateError::Reqwest(error) if error.is_connect() => {
                Some("could not connect to GitHub")
            }
            AxoupdateError::Reqwest(error) => match error.status().map(|status| status.as_u16()) {
                Some(403 | 429) => Some(
                    "GitHub, or a proxy on the way to it, refused to answer. GitHub allows each \
                     network address a number of questions an hour: try again later",
                ),
                _ => None,
            },
            _ => None,
        };
        let error = anyhow::Error::from(error);
        match why {
            Some(why) => error.context(why),
            None => error,
        }
    })
}

/// Fails if no file can be made beside `exe`, which is how the installer
/// replaces it.
fn can_replace(exe: &Path) -> Result<()> {
    let dir = exe.parent().context("s3glob is in no directory")?;
    tempfile::tempfile_in(dir).with_context(|| {
        format!(
            "there is a newer release, but you may not write to {}",
            dir.display()
        )
    })?;
    Ok(())
}

/// The desktop app, if it is somewhere it is known to be put.
fn desktop_app() -> Option<PathBuf> {
    let mac_app = Path::new("/Applications/s3glob.app");
    gui::installed()
        .or_else(|| (cfg!(target_os = "macos") && mac_app.exists()).then(|| mac_app.to_owned()))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(
        "/opt/homebrew/Cellar/s3glob/0.4.19/bin/s3glob",
        Some(Manager::Homebrew)
    )]
    #[case(
        "/home/me/.local/share/mise/installs/s3glob/0.4.19/s3glob",
        Some(Manager::Mise)
    )]
    #[case("/Program Files/s3glob/bin/s3glob", Some(Manager::Msi))]
    #[case("/Program Files/other/s3glob", None)]
    #[case("/home/me/Cellar/other/s3glob", None)]
    #[case("/home/me/mise/s3glob", None)]
    fn the_path_tells_who_installed_it(#[case] exe: &str, #[case] want: Option<Manager>) {
        let program_files = Path::new("/Program Files");
        assert_eq!(manager(Path::new(exe), Some(program_files)), want);
    }

    #[rstest]
    #[case(&format!("\"s3glob {RUNNING} (git+https://x#1)\" = [\"s3glob\"]"), Some(Manager::Cargo))]
    #[case("\"s3glob 0.1.0 (git+https://x#1)\" = [\"s3glob\"]", None)]
    #[case(&format!("\"s3glob-gui {RUNNING} (git+https://x#1)\" = [\"s3glob-gui\"]"), None)]
    fn cargos_record_counts_for_this_version_alone(
        #[case] entry: &str,
        #[case] want: Option<Manager>,
    ) {
        let root = assert_fs::TempDir::new().unwrap();
        std::fs::write(root.path().join(".crates.toml"), format!("[v1]\n{entry}\n")).unwrap();
        assert_eq!(manager(&root.path().join("bin").join(APP), None), want);
    }
}
