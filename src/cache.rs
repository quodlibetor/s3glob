//! The session's page-level cache of listings.
//!
//! [`Cache`] owns its [`PageSource`] and keeps listing records and head
//! records. The record logic is the [`record`] submodule, whose only
//! mutating entry point is `apply`. ARCHITECTURE.md § *Session cache* has
//! the design: the record lifecycle, the event table, the hit table, and
//! how a query's `CoverageReport` is written.

mod record;

use std::fmt;

use crate::S3Object;

/// What a listing record is keyed by: the request that produced it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RecordKey {
    /// Listings with no delimiter: every key under `prefix`.
    Recursive { prefix: String },
    /// Listings with a delimiter: one level under `prefix`.
    Delimited { prefix: String, delimiter: String },
}

impl RecordKey {
    pub(crate) fn new(prefix: &str, delimiter: Option<&str>) -> Self {
        match delimiter {
            None => Self::Recursive {
                prefix: prefix.to_owned(),
            },
            Some(d) => Self::Delimited {
                prefix: prefix.to_owned(),
                delimiter: d.to_owned(),
            },
        }
    }

    pub(crate) fn prefix(&self) -> &str {
        match self {
            Self::Recursive { prefix } | Self::Delimited { prefix, .. } => prefix,
        }
    }

    pub(crate) fn delimiter(&self) -> Option<&str> {
        match self {
            Self::Recursive { .. } => None,
            Self::Delimited { delimiter, .. } => Some(delimiter),
        }
    }
}

impl fmt::Display for RecordKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recursive { prefix } => write!(f, "{prefix:?}"),
            Self::Delimited { prefix, delimiter } => {
                write!(f, "{prefix:?} with delimiter {delimiter:?}")
            }
        }
    }
}

/// One entry of a listing, in S3 order: an object, or a common prefix
/// (delimited listings only).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Entry {
    Object(S3Object),
    Prefix(String),
}

impl Entry {
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Object(o) => &o.key,
            Self::Prefix(p) => p,
        }
    }
}

/// Why a question did or did not change the cache, as its `CoverageReport`
/// entry says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recording {
    Recorded,
    /// No page or head was applied: the request failed, or the listing was
    /// dropped, before its first page.
    NoPage,
    /// A single page that reached no further than the record already did.
    NotNewer,
    OrderViolation,
    /// Unreachable: leases are exclusive (row 27).
    StaleLease,
    /// Another query holds the record's lease.
    LeaseHeld,
    DirectoryBucket,
    /// A Hit writes nothing.
    NotApplicable,
}

/// Why a cache passes every question through to its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassThroughReason {
    /// An S3 Express directory bucket, which doesn't list in byte order.
    DirectoryBucket,
    /// A page failed the order check (row 26).
    OrderViolation,
}

impl PassThroughReason {
    pub(crate) fn recording(self) -> Recording {
        match self {
            Self::DirectoryBucket => Recording::DirectoryBucket,
            Self::OrderViolation => Recording::OrderViolation,
        }
    }
}

/// A page that failed the order check: the bucket doesn't list the way
/// the cache's coverage rules rely on, so the cache stops caching.
#[derive(Debug, Clone)]
pub(crate) struct OrderViolation {
    pub key: RecordKey,
    pub why: String,
}

impl fmt::Display for OrderViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "listing {} came back out of order ({}); the session stops caching this bucket",
            self.key, self.why
        )
    }
}

impl std::error::Error for OrderViolation {}
