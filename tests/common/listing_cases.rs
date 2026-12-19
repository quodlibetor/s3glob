//! Known-answer ListObjectsV2 cases, shared by the fake keyspace's unit
//! tests (`src/listing/fake.rs`) and the integration suite, which runs them
//! against versitygw. Each answer is what AWS documents for ListObjectsV2:
//! entries in UTF-8 byte order; with a delimiter, every key that has the
//! delimiter after the prefix rolls up into one common prefix (the key up
//! to and including that delimiter), returned once, and counted as one
//! entry toward `max-keys`.
//!
//! Plain `std` only: this file is compiled into both crates.

/// One listing, followed by continuation token from its first request to
/// its last page.
pub struct ListingCase {
    pub name: &'static str,
    pub keys: &'static [&'static str],
    pub prefix: &'static str,
    pub delimiter: Option<&'static str>,
    pub start_after: Option<&'static str>,
    pub max_keys: i32,
    /// Every page, in order. Each page but the last is truncated.
    pub pages: &'static [ExpectedPage],
}

pub struct ExpectedPage {
    pub objects: &'static [&'static str],
    pub common_prefixes: &'static [&'static str],
}

const fn objects(objects: &'static [&'static str]) -> ExpectedPage {
    ExpectedPage {
        objects,
        common_prefixes: &[],
    }
}

const fn prefixes(common_prefixes: &'static [&'static str]) -> ExpectedPage {
    ExpectedPage {
        objects: &[],
        common_prefixes,
    }
}

pub const CASES: &[ListingCase] = &[
    ListingCase {
        name: "a resumed listing returns exactly the remainder",
        keys: &["a/1", "a/2", "a/3", "a/4", "a/5", "b"],
        prefix: "a/",
        delimiter: None,
        start_after: None,
        max_keys: 2,
        pages: &[
            objects(&["a/1", "a/2"]),
            objects(&["a/3", "a/4"]),
            objects(&["a/5"]),
        ],
    },
    ListingCase {
        name: "a delimited listing returns one level of common prefixes",
        keys: &[
            "data/a/x.txt",
            "data/a/y/z.txt",
            "data/b.txt",
            "data/c/deep/er.txt",
            "other.txt",
        ],
        prefix: "data/",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 10,
        pages: &[ExpectedPage {
            objects: &["data/b.txt"],
            common_prefixes: &["data/a/", "data/c/"],
        }],
    },
    ListingCase {
        name: "common prefixes count toward max-keys",
        keys: &["p/a/1", "p/a/2", "p/b/1", "p/c.txt", "p/d/1"],
        prefix: "p/",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 2,
        pages: &[
            prefixes(&["p/a/", "p/b/"]),
            ExpectedPage {
                objects: &["p/c.txt"],
                common_prefixes: &["p/d/"],
            },
        ],
    },
    ListingCase {
        name: "no common prefix is repeated across pages",
        keys: &["p/a/1", "p/a/2", "p/a/3", "p/b/1", "p/b/2"],
        prefix: "p/",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 1,
        pages: &[prefixes(&["p/a/"]), prefixes(&["p/b/"])],
    },
    ListingCase {
        name: "objects and common prefixes interleave in byte order",
        keys: &["d/a.txt", "d/a/x", "d/a0"],
        prefix: "d/",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 1,
        pages: &[
            objects(&["d/a.txt"]),
            prefixes(&["d/a/"]),
            objects(&["d/a0"]),
        ],
    },
    ListingCase {
        name: "a folder marker rolls up into its common prefix",
        keys: &["f/", "f/x", "g"],
        prefix: "",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 10,
        pages: &[ExpectedPage {
            objects: &["g"],
            common_prefixes: &["f/"],
        }],
    },
    ListingCase {
        name: "a folder marker is an object under its own prefix",
        keys: &["f/", "f/x"],
        prefix: "f/",
        delimiter: Some("/"),
        start_after: None,
        max_keys: 10,
        pages: &[objects(&["f/", "f/x"])],
    },
    ListingCase {
        name: "start-after lists the keys after it",
        keys: &["a/1", "a/2", "a/3", "a/4"],
        prefix: "a/",
        delimiter: None,
        start_after: Some("a/2"),
        max_keys: 10,
        pages: &[objects(&["a/3", "a/4"])],
    },
];
