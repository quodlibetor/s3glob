//! How `dl` and the TUI's download sheet map a key to a local path.

use clap::ValueEnum;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PathMode {
    Abs,
    Absolute,
    G,
    FromFirstGlob,
    S,
    Shortest,
}

impl ValueEnum for PathMode {
    fn value_variants<'a>() -> &'a [Self] {
        &[
            PathMode::Absolute,
            PathMode::Abs,
            PathMode::FromFirstGlob,
            PathMode::G,
            PathMode::S,
            PathMode::Shortest,
        ]
    }

    fn from_str(s: &str, _ignore_case: bool) -> Result<Self, String> {
        match s {
            "absolute" | "abs" => Ok(PathMode::Absolute),
            "from-first-glob" | "g" => Ok(PathMode::FromFirstGlob),
            "shortest" | "s" => Ok(PathMode::Shortest),
            _ => Err(format!("invalid path type: {}", s)),
        }
    }

    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        match self {
            PathMode::Abs => Some(clap::builder::PossibleValue::new("abs")),
            PathMode::Absolute => Some(clap::builder::PossibleValue::new("absolute")),
            PathMode::FromFirstGlob => Some(clap::builder::PossibleValue::new("from-first-glob")),
            PathMode::G => Some(clap::builder::PossibleValue::new("g")),
            PathMode::Shortest => Some(clap::builder::PossibleValue::new("shortest")),
            PathMode::S => Some(clap::builder::PossibleValue::new("s")),
        }
    }
}
