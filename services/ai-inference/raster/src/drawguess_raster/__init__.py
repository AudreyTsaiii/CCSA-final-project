"""Strokes -> 28 x 28 raster: the one rasterization function shared by training (P1-1)
and the AI worker (P1-3), as `contracts/model.md` (I3) requires.

Input strokes have the shape of `ws-protocol.schema.json#/$defs/strokeRecord`, as stored in
the Redis list `room:{id}:strokes`: `points` = [[x, y], ...] normalized 0..1 (x right, y down,
square canvas) and `width` = pixels on the 512 x 512 reference canvas. Other fields (`seq`,
`cid`, `color`, ...) are ignored: every stroke is ink.

Steps:
1. Scale the bounding box of all points to fit GRID - 2 * MARGIN pixels, keeping the aspect
   ratio, and center it in the GRID x GRID image.
2. Scale each stroke's width by the same factor, clamped to [MIN_WIDTH, MAX_WIDTH] grid pixels
   (a big drawing in a thin pen would otherwise vanish, a tiny scribble become a blob).
3. Draw round-capped, round-joined lines at SUPERSAMPLE x resolution and box-filter down,
   which anti-aliases them.

Output: float32 array (GRID, GRID), values 0..1, 1 = ink, row 0 = top.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import numpy as np
from PIL import Image, ImageDraw

__all__ = ["GRID", "MARGIN", "MAX_WIDTH", "MIN_WIDTH", "REFERENCE_CANVAS", "rasterize"]

GRID = 28
MARGIN = 2.0
REFERENCE_CANVAS = 512.0
MIN_WIDTH = 1.5
MAX_WIDTH = 3.0
SUPERSAMPLE = 4


def rasterize(strokes: Iterable[Mapping[str, Any]]) -> np.ndarray:
    """Render strokes (strokeRecord-shaped mappings) to a (28, 28) float32 image, 1 = ink."""
    parsed: list[tuple[np.ndarray, float]] = []
    for s in strokes:
        pts = np.asarray(s["points"], dtype=np.float64).reshape(-1, 2)
        if len(pts):
            parsed.append((pts * REFERENCE_CANVAS, float(s["width"])))
    if not parsed:
        return np.zeros((GRID, GRID), np.float32)

    allpts = np.concatenate([p for p, _ in parsed])
    lo, hi = allpts.min(axis=0), allpts.max(axis=0)
    extent = float((hi - lo).max())
    scale = (GRID - 2 * MARGIN) / extent if extent > 0 else 0.0
    offset = (GRID - (hi - lo) * scale) / 2  # centers the box (x, y)

    big = GRID * SUPERSAMPLE
    img = Image.new("L", (big, big), 0)
    draw = ImageDraw.Draw(img)
    for pts, width in parsed:
        w = min(max(width * scale, MIN_WIDTH), MAX_WIDTH) * SUPERSAMPLE
        # round away float noise so the same drawing anywhere on the canvas gives the same pixels
        xy = np.round(((pts - lo) * scale + offset) * SUPERSAMPLE, 6)
        _draw_stroke(draw, [(float(x), float(y)) for x, y in xy], w)

    small = img.resize((GRID, GRID), Image.Resampling.BOX)
    return np.asarray(small, dtype=np.float32) / 255.0


def _draw_stroke(draw: ImageDraw.ImageDraw, xy: Sequence[tuple[float, float]], w: float) -> None:
    if len(xy) > 1:
        draw.line(xy, fill=255, width=max(1, round(w)), joint="curve")
    r = w / 2
    for x, y in (xy[0], xy[-1]):  # round caps (and a dot for a single point)
        draw.ellipse((x - r, y - r, x + r, y + r), fill=255)
