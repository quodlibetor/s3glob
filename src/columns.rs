//! A match as columns of text.

use humansize::{DECIMAL, FormatSizeOptions, SizeFormatter};

use crate::glob_matcher::PrefixResult;
use crate::object::S3Object;

/// How a match is shown as text: its date, size and key. A common prefix
/// has no date, and `PRE` for its size. `ls`'s text output and the TUI's
/// results both read their columns here.
pub(crate) struct MatchColumns<'a> {
    pub date: Option<String>,
    pub size: String,
    pub key: &'a str,
}

pub(crate) fn match_columns(result: &PrefixResult, sizes: FormatSizeOptions) -> MatchColumns<'_> {
    match result {
        PrefixResult::Object(obj) => object_columns(obj, sizes),
        PrefixResult::Prefix(prefix) => MatchColumns {
            date: None,
            size: "PRE".to_owned(),
            key: prefix,
        },
    }
}

/// [`match_columns`] of an object.
pub(crate) fn object_columns(object: &S3Object, sizes: FormatSizeOptions) -> MatchColumns<'_> {
    MatchColumns {
        date: Some(object.last_modified.to_string()),
        size: SizeFormatter::new(object.size as u64, sizes).to_string(),
        key: &object.key,
    }
}

/// The size format of `ls`'s text output and the TUI's results.
pub(crate) fn decimal_format() -> FormatSizeOptions {
    FormatSizeOptions::from(DECIMAL)
        .decimal_places(1)
        .space_after_value(false)
}
