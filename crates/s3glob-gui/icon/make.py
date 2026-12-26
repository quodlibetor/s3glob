# /// script
# requires-python = ">=3.12"
# dependencies = ["pillow==13.0.0", "resvg-py==0.5.0"]
# ///
"""Make the icon files that the packages need from s3glob.svg, beside this file.

They are committed, so that no build needs this script or its tools. Run it with
`mise run icon` after a change to the drawing. make.py.lock pins the tools.
"""

import io
import re
from pathlib import Path

import resvg_py
from PIL import Image

HERE = Path(__file__).parent
SVG = (HERE / "s3glob.svg").read_text()
# Each size is drawn from the paths, not scaled from a larger picture.
WINDOWS = [16, 20, 24, 32, 40, 48, 64, 256]
# Pillow writes no smaller one: a Mac makes the size of 16 from 32.
MAC = [32, 64, 128, 256, 512, 1024]


def draw(size: int, margin: int = 0) -> Image.Image:
    """The icon, `size` pixels wide, with `margin` of the drawing's units around it."""
    wide = 1024 + 2 * margin
    svg, found = re.subn(
        r'viewBox="0 0 1024 1024" width="1024" height="1024"',
        f'viewBox="{-margin} {-margin} {wide} {wide}" width="{size}" height="{size}"',
        SVG,
    )
    if found != 1:
        raise SystemExit("s3glob.svg is not 1024 by 1024 any more")
    image = Image.open(io.BytesIO(bytes(resvg_py.svg_to_bytes(svg_string=svg))))
    if image.size != (size, size):
        raise SystemExit(f"asked for {size} pixels and got {image.size}")
    return image.convert("RGBA")


def save(name: str, images: list[Image.Image], **options) -> None:
    *smaller, largest = images
    largest.save(HERE / name, append_images=smaller, **options)


# The AppImage's.
draw(256).save(HERE / "s3glob.png", optimize=True)
save(
    "s3glob.ico",
    [draw(size) for size in WINDOWS],
    sizes=[(size, size) for size in WINDOWS],
)
# On a Mac the tile is 824 of 1024 pixels wide, so that it lines up with the others.
save("s3glob.icns", [draw(size, margin=124) for size in MAC])
