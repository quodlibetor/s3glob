//! What bytes are, by the bytes alone: neither a key's ending nor what the
//! uploader said of it is asked. ARCHITECTURE.md § TUI § Previewing a file has
//! the table.

use std::io::Read as _;

use flate2::bufread::MultiGzDecoder;

use super::{Extent, LOOK_BYTES, tar};

/// An image's format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Png,
    Jpeg,
    Gif,
    WebP,
}

impl Format {
    pub fn name(self) -> &'static str {
        match self {
            Format::Png => "PNG",
            Format::Jpeg => "JPEG",
            Format::Gif => "GIF",
            Format::WebP => "WebP",
        }
    }
}

/// What the first bytes of a file say that it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Empty,
    Tar,
    Image(Format),
    Gzip,
    Zip,
    /// Something that is only named.
    Other(&'static str),
    Binary,
    Text,
}

/// How a zip begins: with a file in it, with none, and as one of several parts.
const ZIP: [&[u8]; 3] = [b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08"];

/// What the file is that begins with `bytes`. No more than [`LOOK_BYTES`] of them
/// are looked at.
pub(super) fn kind(bytes: &[u8]) -> Kind {
    let bytes = &bytes[..bytes.len().min(LOOK_BYTES)];
    let begins = |with: &[u8]| bytes.starts_with(with);
    if bytes.is_empty() {
        Kind::Empty
    } else if tar::begins(bytes) {
        Kind::Tar
    } else if begins(b"\x89PNG\r\n\x1a\n") {
        Kind::Image(Format::Png)
    } else if begins(b"\xff\xd8\xff") {
        Kind::Image(Format::Jpeg)
    } else if begins(b"GIF87a") || begins(b"GIF89a") {
        Kind::Image(Format::Gif)
    } else if begins(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Kind::Image(Format::WebP)
    } else if begins(b"\x1f\x8b") {
        Kind::Gzip
    } else if ZIP.into_iter().any(begins) {
        Kind::Zip
    } else if begins(b"\x28\xb5\x2f\xfd") {
        Kind::Other("zstd")
    } else if is_bzip2(bytes) {
        Kind::Other("bzip2")
    } else if begins(b"\xfd7zXZ\0") {
        Kind::Other("xz")
    } else if begins(b"%PDF-") {
        Kind::Other("PDF")
    // With the first byte of what follows in every such file, or a text could
    // begin so.
    } else if begins(b"PAR1\x15") {
        Kind::Other("Parquet")
    } else if bytes.contains(&0) {
        Kind::Binary
    } else {
        Kind::Text
    }
}

/// Its first letters alone begin a text too, so its first block's mark counts, or
/// the mark of an end with no block.
fn is_bzip2(bytes: &[u8]) -> bool {
    let Some((b"BZh", [b'1'..=b'9', rest @ ..])) = bytes.split_at_checked(3) else {
        return false;
    };
    rest.starts_with(b"1AY&SY") || rest.starts_with(b"\x17\x72\x45\x38\x50\x90")
}

/// The first of what the gzip that begins with `bytes` holds: at most
/// [`LOOK_BYTES`] of them go in, and at most as many come out. `more` says that
/// the object goes on after `bytes`.
pub(super) fn unpack(bytes: &[u8], more: bool) -> (Vec<u8>, Extent) {
    let packed = &bytes[..bytes.len().min(LOOK_BYTES)];
    let more = more || packed.len() < bytes.len();
    // Joined gzips are one file, and `GzDecoder` would stop after the first.
    let mut decoder = MultiGzDecoder::new(packed);
    let mut out = Vec::new();
    // What the decoder made in the call that fails is lost, so each is small.
    let mut some = [0; 512];
    let extent = loop {
        let left = LOOK_BYTES - out.len();
        if left == 0 {
            break Extent::Beginning;
        }
        let room = some.len().min(left);
        match decoder.read(&mut some[..room]) {
            Ok(0) if more => break Extent::Beginning,
            Ok(0) => break Extent::Whole,
            Ok(n) => out.extend_from_slice(&some[..n]),
            Err(_) if more => break Extent::Beginning,
            Err(_) => break Extent::Damaged,
        }
    };
    (out, extent)
}
