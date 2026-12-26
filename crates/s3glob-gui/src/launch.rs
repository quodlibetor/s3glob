//! How the app was started, which says where its first download goes
//! (ARCHITECTURE.md § *Downloading*, *Where To starts*).

use std::path::PathBuf;

use s3glob::app::sheet::HERE;

/// What To's first text goes by.
pub struct Launch {
    /// `s3glob gui` started the program.
    pub by_s3glob: bool,
    /// The program was started with a controlling terminal. Never on Windows.
    pub has_terminal: bool,
    /// The system's Downloads folder, if it names one.
    pub downloads: Option<PathBuf>,
    pub home: Option<PathBuf>,
}

impl Launch {
    /// This process's, with the folders as the system names them now.
    pub fn here(by_s3glob: bool, has_terminal: bool) -> Self {
        Launch {
            by_s3glob,
            has_terminal,
            downloads: dirs::download_dir(),
            home: dirs::home_dir(),
        }
    }
}

/// Whether the process has a controlling terminal, asked and then given up by
/// [`crate::terminal::leave`], whose result comes with it. In this order:
/// afterwards there is none to find.
#[cfg(unix)]
pub fn ask_then_leave() -> (bool, std::io::Result<()>) {
    let has_terminal = std::fs::File::open("/dev/tty").is_ok();
    (has_terminal, crate::terminal::leave())
}

/// The one decider for what To starts as.
///
/// From a command line it is the directory that the app was started in. An app
/// that was opened otherwise was started in a directory that nobody chose, so it
/// is the whole path of the Downloads folder, or else of the home.
///
/// A folder whose path is relative, or isn't text, which is what To holds, is
/// passed over.
pub fn first_to(launch: &Launch) -> String {
    let Launch {
        by_s3glob,
        has_terminal,
        downloads,
        home,
    } = launch;
    if *by_s3glob || *has_terminal {
        return HERE.to_owned();
    }
    [downloads, home]
        .into_iter()
        .flatten()
        .filter(|dir| dir.is_absolute())
        .find_map(|dir| dir.to_str())
        .unwrap_or(HERE)
        .to_owned()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn to_starts_by_how_the_app_was_started_and_what_the_system_names() {
        // Absolute on every system.
        let root = std::env::temp_dir();
        let downloads = root.join("Downloads");
        let (there, home) = (downloads.to_str().unwrap(), root.to_str().unwrap());
        let relative = Path::new("Downloads");
        let (d, h) = (Some(downloads.as_path()), Some(root.as_path()));
        // By s3glob, with a terminal, the Downloads folder, the home.
        let table = [
            (true, false, d, h, HERE),
            (false, true, d, h, HERE),
            (true, true, d, h, HERE),
            (false, false, d, h, there),
            (false, false, d, None, there),
            (false, false, None, h, home),
            (false, false, None, None, HERE),
            (false, false, Some(relative), h, home),
            (false, false, None, Some(relative), HERE),
        ];
        for (row, (by_s3glob, has_terminal, downloads, home, want)) in table.into_iter().enumerate()
        {
            let launch = Launch {
                by_s3glob,
                has_terminal,
                downloads: downloads.map(Path::to_owned),
                home: home.map(Path::to_owned),
            };
            assert_eq!(first_to(&launch), want, "row {row}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_folder_whose_path_is_no_text_is_passed_over() {
        use std::os::unix::ffi::OsStringExt as _;

        let home = std::env::temp_dir();
        let odd = home.join(std::ffi::OsString::from_vec(vec![0xff]));
        let launch = Launch {
            by_s3glob: false,
            has_terminal: false,
            downloads: Some(odd),
            home: Some(home.clone()),
        };
        assert_eq!(first_to(&launch), home.to_str().unwrap());
    }
}
