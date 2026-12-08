# drawguess-raster

The **one** rasterization function shared by training (P1-1) and the AI worker (P1-3), as `contracts/model.md` (I3) requires: `rasterize(strokes) -> float32[28, 28]`, 1 = ink.

Input: strokes shaped like `strokeRecord` in `contracts/ws-protocol.schema.json` (the items of the Redis list `room:{id}:strokes`): `points` normalized 0..1, `width` in pixels on the 512 × 512 reference canvas. Other fields are ignored.

Rules (see the module docstring): fit the bounding box of all points into 24 × 24 (2 px margin) keeping the aspect ratio, centered; stroke width scaled by the same factor and clamped to 1.5–3 px; round caps and joins, anti-aliased by drawing at 4× and box-filtering down. Worst case (2000 strokes × 256 points) takes ~1.7 s on the lab host; normal drawings take a few ms.

Training feeds QuickDraw *simplified* drawings through the same function (coordinates `/ 255`), never QuickDraw's pre-rendered bitmaps.

```bash
uv run pytest
```
