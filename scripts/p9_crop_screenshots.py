"""Crop the Hive session screenshots to the terminal text, lossless.

Usage: python scripts/p9_crop_screenshots.py <input dir> <output dir>

Each <id>.png of the input dir is cropped to the bounding box of the
terminal text between the window's tab bar and the Windows taskbar, with a
small margin, and saved as an optimized PNG. Nothing is drawn, scaled or
retouched: the pixels inside the box are copied unchanged.
"""
import sys
from pathlib import Path

from PIL import Image

TOP = 60          # below the terminal tab bar (2520x1680 screenshots)
BOTTOM = 1585     # above the Windows taskbar
THRESHOLD = 40    # a pixel brighter than this in any channel is text
MARGIN = 16
RIGHT = 2470      # left of the terminal scrollbar


def text_box(img):
    region = img.crop((0, TOP, RIGHT, BOTTOM))
    mask = region.convert("RGB").point(lambda v: 255 if v > THRESHOLD else 0).convert("L")
    box = mask.getbbox()
    if box is None:
        raise ValueError("no text found")
    left, upper, right, lower = box
    return (max(0, left - MARGIN), TOP + max(0, upper - MARGIN),
            min(RIGHT, right + MARGIN), TOP + min(BOTTOM - TOP, lower + MARGIN))


def main(src, dst):
    dst.mkdir(parents=True, exist_ok=True)
    for path in sorted(src.glob("*.png")):
        with Image.open(path) as img:
            box = text_box(img)
            out = img.crop(box).convert("RGB")
            target = dst / path.name
            out.save(target, optimize=True)
            print(f"{path.stem}\t{box}\t{out.width}x{out.height}\t{target.stat().st_size}")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
