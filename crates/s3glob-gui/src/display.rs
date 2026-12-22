//! Whether there is a display to open a window on. gpui panics when it can't
//! reach the one that the environment names, so this asks first.

use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use anyhow::{Context as _, bail};
use gpui::GraphicalEnvironment;

#[cfg(feature = "x11")]
const NONE: &str = "no display: neither WAYLAND_DISPLAY nor DISPLAY is set";
#[cfg(not(feature = "x11"))]
const NONE: &str = "no display: WAYLAND_DISPLAY is not set, and this build has no X11 \
                    (build it with `--features x11`)";

/// Say why no window can be opened in `environment`, if none can. An X server
/// is not asked.
pub fn check(environment: &GraphicalEnvironment) -> anyhow::Result<()> {
    match environment.guess_compositor() {
        "headless" => bail!(NONE),
        "Wayland" => {}
        _ => return Ok(()),
    }
    // A connection that whoever started the program made for it.
    if std::env::var_os("WAYLAND_SOCKET").is_some() {
        return Ok(());
    }
    let named = PathBuf::from(environment.wayland_display.clone().unwrap_or_default());
    let socket = if named.is_absolute() {
        named
    } else {
        let dir = environment.xdg_runtime_dir.as_ref();
        let dir = dir.filter(|dir| !dir.is_empty()).with_context(|| {
            format!(
                "no display: WAYLAND_DISPLAY is {}, but XDG_RUNTIME_DIR, the directory it is in, \
                 is not set",
                named.display()
            )
        })?;
        PathBuf::from(dir).join(named)
    };
    UnixStream::connect(&socket).with_context(|| {
        format!(
            "no display: WAYLAND_DISPLAY names {}, and nothing answers there",
            socket.display()
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener;

    use assert_fs::TempDir;

    use super::*;

    #[test]
    fn a_display_that_does_not_answer_is_said_and_one_that_does_is_taken() {
        let dir = TempDir::new().unwrap();
        let environment = |display: &str, runtime: bool| GraphicalEnvironment {
            wayland_display: Some(display.into()),
            xdg_runtime_dir: runtime.then(|| dir.path().into()),
            ..GraphicalEnvironment::default()
        };
        let said = |environment| check(&environment).unwrap_err().to_string();
        assert_eq!(said(GraphicalEnvironment::default()), NONE);

        // Stale: the socket's file is there, and its server is not.
        let socket = dir.path().join("wayland-9");
        let server = UnixListener::bind(&socket).unwrap();
        check(&environment("wayland-9", true)).unwrap();
        check(&environment(socket.to_str().unwrap(), false)).unwrap();
        drop(server);
        assert!(socket.exists());
        let stale = format!(
            "no display: WAYLAND_DISPLAY names {}, and nothing answers there",
            socket.display()
        );
        assert_eq!(said(environment("wayland-9", true)), stale);
        assert_eq!(
            said(environment("wayland-9", false)),
            "no display: WAYLAND_DISPLAY is wayland-9, but XDG_RUNTIME_DIR, the directory it is \
             in, is not set"
        );
    }
}
