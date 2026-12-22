use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MessageLevel {
    VeryQuiet,
    Quiet,
    Normal,
}

pub static MESSAGE_LEVEL: OnceLock<MessageLevel> = OnceLock::new();

/// Writes a line to stderr, through `stderr_capture`, if the message level
/// is louder than VeryQuiet.
#[macro_export]
macro_rules! message_err {
    ($($args:tt)*) => {
        if $crate::messaging::louder_than($crate::messaging::MessageLevel::VeryQuiet) {
            $crate::stderr_capture::write_line(format_args!($($args)*));
        }
    };
}

pub fn louder_than(level: MessageLevel) -> bool {
    let current = *MESSAGE_LEVEL.get_or_init(|| MessageLevel::Normal);
    current > level
}

/// What a program that ends with `err` says: the error, then each cause that
/// says something the line before it doesn't.
pub fn error_lines(err: &anyhow::Error) -> Vec<String> {
    /// A chain longer than this says nothing more to a person.
    const CAUSES: usize = 11;
    let mut lines = vec![format!("Error: {err}")];
    let mut said = String::new();
    for cause in err.chain().skip(1).take(CAUSES) {
        let words = cause.to_string();
        if words != said {
            lines.push(format!("  : {words}"));
            said = words;
        }
    }
    lines
}

/// Suppress progress output from the calling test process.
///
/// Intended for proptest cases that would otherwise spam stderr. Safe to
/// call multiple times. The first caller in a process wins — subsequent
/// callers (and any unrelated MESSAGE_LEVEL initializer) silently no-op.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn silence_for_tests() {
    let _ = MESSAGE_LEVEL.set(MessageLevel::VeryQuiet);
}

#[test]
fn test_message_level_ordering() {
    assert2::assert!(MessageLevel::Quiet < MessageLevel::Normal);
    assert2::assert!(MessageLevel::VeryQuiet < MessageLevel::Quiet);
}

#[test]
fn an_error_says_each_cause_once() {
    let repeated = anyhow::anyhow!("denied")
        .context("denied")
        .context("no bucket");
    assert_eq!(error_lines(&repeated), ["Error: no bucket", "  : denied"]);
    let long = (0..20).fold(anyhow::anyhow!("root"), |e, i| e.context(i));
    assert_eq!(error_lines(&long).len(), 12);
}
