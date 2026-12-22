//! An S3 object as a listing gives it.

use aws_sdk_s3::primitives::DateTime;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct S3Object {
    pub(crate) key: String,
    pub(crate) size: i64,
    pub(crate) last_modified: DateTime,
    pub(crate) etag: Option<String>,
    pub(crate) storage_class: Option<String>,
    pub(crate) checksum_algorithms: Option<Vec<String>>,
    pub(crate) restore_status: Option<RestoreStatus>,
}

impl S3Object {
    /// The bytes of the strings this object owns on the heap.
    pub(crate) fn heap_bytes(&self) -> usize {
        let Self {
            key,
            size: _,
            last_modified: _,
            etag,
            storage_class,
            checksum_algorithms,
            restore_status,
        } = self;
        let restore = restore_status.as_ref().map_or(0, |status| {
            let RestoreStatus {
                in_progress: _,
                expiry,
            } = status;
            std::mem::size_of::<RestoreStatus>() + expiry.as_ref().map_or(0, String::len)
        });
        key.len()
            + etag.as_ref().map_or(0, String::len)
            + storage_class.as_ref().map_or(0, String::len)
            + checksum_algorithms
                .as_ref()
                .map_or(0, |algos| algos.iter().map(String::len).sum())
            + restore
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct RestoreStatus {
    pub(crate) in_progress: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) expiry: Option<String>,
}

pub(crate) fn fmt_rfc3339(d: &DateTime) -> String {
    d.fmt(aws_sdk_s3::primitives::DateTimeFormat::DateTime)
        .unwrap_or_default()
}
