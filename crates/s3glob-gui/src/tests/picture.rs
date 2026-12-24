//! What a stranger's image costs (ARCHITECTURE.md § TUI § Previewing a file).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::Cursor;

use image::codecs::gif::GifEncoder;
use image::codecs::jpeg::JpegEncoder;
use image::codecs::png::{CompressionType, FilterType, PngEncoder};
use image::codecs::webp::WebPEncoder;
use image::{ExtendedColorType, ImageEncoder as _};
use s3glob::app::look::{Format, Limits, NotShown, Picture};

use crate::picture;

/// An image that nobody asked for by name.
fn decode(format: Format, bytes: &[u8]) -> Result<Picture, NotShown> {
    picture::decode(format, bytes, &Limits::unasked())
}

/// The system's allocator, which counts what the thread holds and held at its most.
struct Counting;

thread_local! {
    static HELD: Cell<(isize, isize)> = const { Cell::new((0, 0)) };
}

fn count(by: isize) {
    // An error is that the thread ends.
    let _ = HELD.try_with(|held| {
        let now = held.get().0 + by;
        held.set((now, held.get().1.max(now)));
    });
}

#[global_allocator]
static COUNTING: Counting = Counting;

// SAFETY: every call is the system's allocator's.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // Both are held while it is copied.
        count(size as isize);
        count(-(layout.size() as isize));
        unsafe { System.realloc(at, layout, size) }
    }
}

const MB: usize = 1_000_000;

/// What becomes of `bytes`, and the MB that it took at its most.
fn costs(format: Format, bytes: &[u8]) -> (Result<Picture, NotShown>, usize) {
    let before = HELD.get().0;
    HELD.set((before, before));
    let made = decode(format, bytes);
    let peak = HELD.get().1 - before;
    (made, usize::try_from(peak).unwrap() / MB)
}

fn png(width: u32, height: u32, color: ExtendedColorType) -> Vec<u8> {
    let bits = u64::from(width) * u64::from(height) * u64::from(color.bits_per_pixel());
    let len = usize::try_from(bits / 8).unwrap();
    let mut bytes = Vec::new();
    let (fast, plain) = (CompressionType::Fast, FilterType::NoFilter);
    let encoder = PngEncoder::new_with_quality(&mut bytes, fast, plain);
    encoder
        .write_image(&vec![0; len], width, height, color)
        .unwrap();
    bytes
}

/// A PNG that says it has these sides, and has one pixel.
pub(super) fn png_header(width: u32, height: u32, color: ExtendedColorType) -> Vec<u8> {
    with_sides(png(1, 1, color), width, height)
}

/// A PNG of some more pixels than are decoded unasked.
pub(super) fn just_over() -> Vec<u8> {
    // 8 pixels in a byte, by its depth.
    let mut png = png(6_250_001, 1, ExtendedColorType::L8);
    png[24] = 1;
    with_sides(png, 50_000_008, 1)
}

fn with_sides(mut png: Vec<u8>, width: u32, height: u32) -> Vec<u8> {
    png[16..20].copy_from_slice(&width.to_be_bytes());
    png[20..24].copy_from_slice(&height.to_be_bytes());
    // Its checksum.
    let crc = crc32(&png[12..29]);
    png[29..33].copy_from_slice(&crc.to_be_bytes());
    png
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 & (crc & 1).wrapping_neg())
        })
    })
}

fn jpeg(width: u32, height: u32, exif: Option<Vec<u8>>) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = JpegEncoder::new(&mut bytes);
    if let Some(exif) = exif {
        encoder.set_exif_metadata(exif).unwrap();
    }
    let grey = vec![90; (width * height) as usize];
    encoder
        .write_image(&grey, width, height, ExtendedColorType::L8)
        .unwrap();
    bytes
}

fn gif(frames: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut encoder = GifEncoder::new(&mut bytes);
    for _ in 0..frames {
        encoder
            .encode(&[200; 40 * 30 * 4], 40, 30, ExtendedColorType::Rgba8)
            .unwrap();
    }
    drop(encoder);
    bytes
}

/// A WebP that says it has these sides, with `chunk` as its one frame.
fn webp(width: u32, height: u32, name: &[u8; 4], chunk: &[u8]) -> Vec<u8> {
    let mut bytes = b"WEBPVP8X\x0a\0\0\0\0\0\0\0".to_vec();
    bytes.extend(&(width - 1).to_le_bytes()[..3]);
    bytes.extend(&(height - 1).to_le_bytes()[..3]);
    bytes.extend(name);
    bytes.extend((chunk.len() as u32).to_le_bytes());
    bytes.extend(chunk);
    let mut file = b"RIFF".to_vec();
    file.extend((bytes.len() as u32).to_le_bytes());
    file.extend(bytes);
    file
}

/// `file` with this chunk after its others, which says it has `size` bytes.
fn with_chunk(file: &[u8], name: &[u8; 4], size: u32, chunk: &[u8]) -> Vec<u8> {
    let mut file = [file, name, &size.to_le_bytes(), chunk].concat();
    let riff = (file.len() - 8) as u32;
    file[4..8].copy_from_slice(&riff.to_le_bytes());
    file
}

/// The lossless frame of a WebP of one pixel.
fn webp_frame() -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    WebPEncoder::new_lossless(&mut bytes)
        .write_image(&[9, 9, 9], 1, 1, ExtendedColorType::Rgb8)
        .unwrap();
    bytes.into_inner().split_off(20)
}

fn u16_at(bytes: &mut [u8], at: usize, value: u16) {
    bytes[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

fn find(bytes: &[u8], what: &[u8]) -> usize {
    bytes.windows(what.len()).position(|it| it == what).unwrap()
}

/// The invariant's name in ARCHITECTURE.md.
#[test]
fn a_hostile_image_is_refused_or_small() {
    use ExtendedColorType::{L8, Rgb8, Rgba16};
    let refused = |format, bytes: &[u8], want| {
        let (made, peak) = costs(format, bytes);
        assert_eq!(made, Err(want), "{format:?}");
        assert!(peak <= 1, "{format:?}: {peak} MB");
    };
    let too_many = |width, height, bytes: u32| NotShown::TooManyPixels {
        width,
        height,
        decoded: u64::from(width) * u64::from(height) * u64::from(bytes),
    };
    let huge = |bytes| too_many(60_000, 60_000, bytes);
    refused(Format::Png, &png_header(60_000, 60_000, Rgba16), huge(8));
    let mut bytes = jpeg(8, 8, None);
    let frame = find(&bytes, b"\xff\xc0");
    let side = 60_000_u16.to_be_bytes();
    bytes[frame + 5..frame + 9].copy_from_slice(&[side, side].concat());
    refused(Format::Jpeg, &bytes, huge(1));
    let mut bytes = gif(1);
    u16_at(&mut bytes, 6, 60_000);
    u16_at(&mut bytes, 8, 60_000);
    refused(Format::Gif, &bytes, huge(4));
    refused(
        Format::WebP,
        &webp(60_000, 60_000, b"VP8L", b"\x2f"),
        huge(3),
    );

    // Few enough pixels, and 8 bytes for each.
    let deep = too_many(7000, 7000, 8);
    refused(Format::Png, &png_header(7000, 7000, Rgba16), deep);

    // A frame that is larger than its image says, for which room would be made.
    let mut bytes = gif(1);
    let frame = find(&bytes, b"\x2c\0\0\0\0") + 5;
    u16_at(&mut bytes, frame, 65_535);
    u16_at(&mut bytes, frame + 2, 65_535);
    refused(Format::Gif, &bytes, NotShown::Broken);
    let mut lossy = b"\x10\x02\0\x9d\x01\x2a\xff\x3f\xff\x3f".to_vec();
    lossy.resize(5000, 0);
    let bytes = webp(16, 16, b"VP8 ", &lossy);
    refused(Format::WebP, &bytes, NotShown::Broken);

    // A chunk that says it is longer than the file: the camera's words, for which
    // room would be made, with the flag that it is there; in a frame of an animation;
    // and one that nobody reads.
    let one = webp(1, 1, b"VP8L", &webp_frame());
    for (name, flags) in [(b"EXIF", 8), (b"none", 0)] {
        let mut bytes = with_chunk(&one, name, 0xffff_fff0, &[0; 20]);
        bytes[20] = flags;
        refused(Format::WebP, &bytes, NotShown::Broken);
    }
    let animation = |of_frame: &[u8]| {
        let mut bytes = webp(1, 1, b"ANIM", &[0; 6]);
        bytes[20] = 2;
        let of_frame = [&[0; 16], of_frame].concat();
        with_chunk(&bytes, b"ANMF", of_frame.len() as u32, &of_frame)
    };
    // The chunks alone, without the file's 12 bytes and its header's 18.
    let whole = one[30..].to_vec();
    assert!(decode(Format::WebP, &animation(&whole)).is_ok());
    let lies = with_chunk(&one, b"EXIF", 0xffff_fff0, &[0; 20])[30..].to_vec();
    refused(Format::WebP, &animation(&lies), NotShown::Broken);

    // As many pixels as may be, in one row.
    let bytes = png(50_000_000, 1, L8);
    let (made, peak) = costs(Format::Png, &bytes);
    let made = made.unwrap();
    assert_eq!((made.width, made.height), (2048, 1));
    assert!((50..260).contains(&peak), "{peak} MB");
    let bytes = png_header(50_000_001, 1, L8);
    refused(Format::Png, &bytes, too_many(50_000_001, 1, 1));

    // Thousands of frames, of which one is made.
    let (one, two) = (gif(1), gif(2));
    let frame = &two[one.len() - 1..two.len() - 1];
    let bytes = [&one[..one.len() - 1], &frame.repeat(5000), b"\x3b"].concat();
    let (made, peak) = costs(Format::Gif, &bytes);
    let made = made.unwrap();
    assert_eq!((made.width, made.height, peak), (40, 30, 0));

    let whole = png(300, 300, Rgb8);
    let cut = &whole[..whole.len() / 2];
    refused(Format::Png, cut, NotShown::Broken);
    for format in [Format::Png, Format::Jpeg, Format::Gif, Format::WebP] {
        refused(format, b"", NotShown::Broken);
        refused(format, b"no image at all", NotShown::Broken);
    }
}

/// The larger limits hold as the smaller ones do.
#[test]
fn an_image_that_was_asked_for_may_be_larger() {
    use ExtendedColorType::{L8, Rgba16};
    let asked = |bytes: &[u8]| picture::decode(Format::Png, bytes, &Limits::asked());
    let just_over = just_over();
    let refused = decode(Format::Png, &just_over).unwrap_err();
    assert!(matches!(refused, NotShown::TooManyPixels { .. }));
    let made = asked(&just_over).unwrap();
    assert_eq!((made.width, made.height), (2048, 1));
    for (width, height, color, bytes) in [
        // Too many pixels, and too many bytes.
        (200_000_001, 1, L8, 1),
        (12_501, 10_000, Rgba16, 8),
    ] {
        let refused = NotShown::TooManyPixels {
            width,
            height,
            decoded: u64::from(width) * u64::from(height) * bytes,
        };
        assert_eq!(asked(&png_header(width, height, color)), Err(refused));
        // Its pixels are missing, and nothing else is wrong.
        let most = asked(&png_header(width - 1, height, color));
        assert_eq!(most, Err(NotShown::Broken));
    }
}

/// In gpui's order of colours, shrunk to a texture's side, and turned as its camera
/// said.
#[test]
fn an_image_is_as_gpui_draws_it() {
    let red = [255, 0, 0, 128];
    let mut bytes = Vec::new();
    let rgba = ExtendedColorType::Rgba8;
    PngEncoder::new(&mut bytes)
        .write_image(&red, 1, 1, rgba)
        .unwrap();
    let want = Picture {
        width: 1,
        height: 1,
        pixels: vec![0, 0, 255, 128],
    };
    assert_eq!(decode(Format::Png, &bytes), Ok(want));
    let mut bytes = Cursor::new(Vec::new());
    WebPEncoder::new_lossless(&mut bytes)
        .write_image(&red, 1, 1, rgba)
        .unwrap();
    let made = decode(Format::WebP, &bytes.into_inner()).unwrap();
    assert_eq!(made.pixels, [0, 0, 255, 128]);

    // As the last, of an odd length, with no byte to make it even.
    let one = webp(1, 1, b"VP8L", &webp_frame());
    let made = decode(Format::WebP, &with_chunk(&one, b"XMP ", 1, b"x")).unwrap();
    assert_eq!(made.pixels, [9, 9, 9, 255]);

    let turned = b"II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0";
    let sides = |width, height, exif: Option<&[u8]>| {
        let bytes = jpeg(width, height, exif.map(<[u8]>::to_vec));
        let made = decode(Format::Jpeg, &bytes).unwrap();
        let len = (made.width * made.height * 4) as usize;
        assert_eq!(made.pixels.len(), len);
        (made.width, made.height)
    };
    assert_eq!(sides(2048, 16, None), (2048, 16));
    assert_eq!(sides(4096, 32, None), (2048, 16));
    assert_eq!(sides(4096, 32, Some(turned)), (16, 2048));
}
