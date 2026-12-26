//! An image's bytes to the pixels that gpui draws (ARCHITECTURE.md § TUI §
//! Previewing a file § Hostile content). The bytes are a stranger's: what they say
//! of the image is checked before anything is decoded, and only the first frame is.

use std::io::Cursor;

use image::{DynamicImage, ImageDecoder as _, ImageFormat, ImageReader};
use s3glob::app::look::{Format, Limits, NotShown, Picture};

/// The longer side of what is kept. A graphics card limits a texture's side.
const PICTURE_SIDE: u32 = 2048;

/// The core's [`Decode`](s3glob::app::look::Decode). At most `allowed.pixels` are decoded.
/// The decoded image takes at most `allowed.decoded` bytes, and its decoder as many
/// beside them where it asks. Most don't: ARCHITECTURE.md has what a decode takes at its
/// peak.
pub fn decode(format: Format, bytes: &[u8], allowed: &Limits) -> Result<Picture, NotShown> {
    if format == Format::WebP && !webp_is_whole(bytes) {
        return Err(NotShown::Broken);
    }
    let broken = |_| NotShown::Broken;
    let mut limits = image::Limits::no_limits();
    // A GIF's frame has a size of its own, and room is made for it.
    limits.max_alloc = Some(allowed.decoded);
    #[expect(
        clippy::disallowed_methods,
        reason = "the one decoder: what it is given is checked below"
    )]
    let mut reader = ImageReader::with_format(
        Cursor::new(bytes),
        match format {
            Format::Png => ImageFormat::Png,
            Format::Jpeg => ImageFormat::Jpeg,
            Format::Gif => ImageFormat::Gif,
            Format::WebP => ImageFormat::WebP,
        },
    );
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(broken)?;
    let (width, height) = decoder.dimensions();
    let decoded = decoder.total_bytes();
    if u64::from(width) * u64::from(height) > allowed.pixels || decoded > allowed.decoded {
        return Err(NotShown::TooManyPixels {
            width,
            height,
            decoded,
        });
    }
    if format == Format::WebP && lossy_frames(bytes).any(|pixels| pixels > allowed.pixels) {
        return Err(NotShown::Broken);
    }
    let orientation = decoder.orientation().map_err(broken)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "the one decoder: what it is given is checked above"
    )]
    let mut image = DynamicImage::from_decoder(decoder).map_err(broken)?;
    if width.max(height) > PICTURE_SIDE {
        image = image.thumbnail(PICTURE_SIDE, PICTURE_SIDE);
    }
    image.apply_orientation(orientation);
    let mut image = image.into_rgba8();
    for pixel in image.pixels_mut() {
        // gpui's order is blue, green, red, alpha.
        pixel.0.swap(0, 2);
    }
    Ok(Picture {
        width: image.width(),
        height: image.height(),
        pixels: image.into_raw(),
    })
}

/// Whether each chunk of a WebP that its decoder looks at ends within the file. The
/// decoder makes room for the camera's words by the length that they say they have, up
/// to 4 GB, and room that the system refuses ends the program. image-rs/image#3135,
/// which hands `Limits::max_alloc` to it, would take this function's place.
fn webp_is_whole(bytes: &[u8]) -> bool {
    let Some((head, chunks)) = bytes.split_first_chunk::<12>() else {
        return false;
    };
    // The decoder goes on after an extended header alone, and so far past the file's
    // own end as that header is long.
    let more = if chunks.starts_with(b"VP8X") {
        length_at_4(head).saturating_sub(12)
    } else {
        0
    };
    chunks_are_whole(chunks, Some(more))
}

/// Whether each chunk ends within `chunks`: the first, and those that start in the `more`
/// bytes after it, or all.
fn chunks_are_whole(mut chunks: &[u8], mut more: Option<usize>) -> bool {
    let mut is_first = true;
    while let Some((head, rest)) = chunks.split_first_chunk::<8>() {
        if more == Some(0) && !is_first {
            break;
        }
        let length = length_at_4(head);
        let Some(chunk) = rest.get(..length) else {
            return false;
        };
        // A frame of an animation: 16 bytes, then chunks.
        if head.starts_with(b"ANMF")
            && let Some(inner) = chunk.get(16..)
            && !chunks_are_whole(inner, None)
        {
            return false;
        }
        let even = length + length % 2;
        if !is_first {
            more = more.map(|more| more.saturating_sub(8 + even));
        }
        is_first = false;
        chunks = rest.get(even..).unwrap_or_default();
    }
    true
}

fn length_at_4<const N: usize>(head: &[u8; N]) -> usize {
    u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize
}

/// The pixels that each lossy frame of a WebP says it has. Its decoder makes room for
/// them before it compares them with the image's.
fn lossy_frames(bytes: &[u8]) -> impl Iterator<Item = u64> {
    // The chunk's name and length, 3 bytes of the frame's, its start code, and the
    // sides, of 14 bits each.
    bytes.windows(18).filter_map(|chunk| {
        let is_frame = chunk.starts_with(b"VP8 ") && chunk[11..14] == *b"\x9d\x01\x2a";
        let side = |at: usize| u64::from(u16::from_le_bytes([chunk[at], chunk[at + 1]]) & 0x3fff);
        is_frame.then(|| side(14) * side(16))
    })
}
