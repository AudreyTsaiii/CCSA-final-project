"""Download QuickDraw *simplified* drawings and rasterize them with the shared function (P1-1).

For every category in ../categories.txt: stream
https://storage.googleapis.com/quickdraw_dataset/full/simplified/<category>.ndjson, keep the
first --per-class drawings that QuickDraw marked `recognized`, stop reading (the full files are
hundreds of MB; nothing but the result is written to disk), rasterize them with
drawguess_raster.rasterize (the same function the worker uses, contracts/model.md), and save
data/raster/<category>.npy as uint8 [n, 28, 28] (255 = ink). Finished categories are skipped,
so an interrupted run resumes. data/raster/meta.json records what was downloaded.

Usage: uv run python download.py [--per-class 12000] [--jobs 8] [--out data/raster]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Iterable, Iterator
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from drawguess_raster import rasterize

from model_contract import load_categories

BASE_URL = "https://storage.googleapis.com/quickdraw_dataset/full/simplified/"
QUICKDRAW_MAX = 255.0  # simplified drawings are scaled to 0..255
WIDTH = 4  # pen width on the 512 px reference canvas; the rasterizer clamps it anyway
USER_AGENT = "drawguess-training/0.1"


def category_url(category: str) -> str:
    return BASE_URL + urllib.parse.quote(category) + ".ndjson"


def to_strokes(drawing: list[list[list[float]]]) -> list[dict]:
    """QuickDraw simplified [[xs], [ys]] per stroke -> strokeRecord-shaped dicts (0..1)."""
    return [
        {"points": [[x / QUICKDRAW_MAX, y / QUICKDRAW_MAX] for x, y in zip(xs, ys, strict=True)],
         "width": WIDTH}
        for xs, ys, *_ in drawing
    ]


def first_recognized(lines: Iterable[bytes], n: int, word: str) -> Iterator[list[dict]]:
    """Yield the strokes of the first n recognized drawings of `word`."""
    if n <= 0:
        return
    taken = 0
    for line in lines:
        if not line.strip():
            continue
        rec = json.loads(line)
        if rec.get("recognized") and rec.get("word") == word:
            yield to_strokes(rec["drawing"])
            taken += 1
            if taken >= n:
                return  # stop before reading another line


def rasterize_all(drawings: Iterable[list[dict]]) -> np.ndarray:
    imgs = [np.round(rasterize(s) * 255).astype(np.uint8) for s in drawings]
    return np.stack(imgs) if imgs else np.zeros((0, 28, 28), np.uint8)


def fetch_category(
    category: str, n: int, out_dir: Path, retries: int = 3
) -> tuple[str, int, float]:
    out = out_dir / f"{category}.npy"
    if out.exists() and len(np.load(out, mmap_mode="r")) >= n:
        return category, -1, 0.0  # already done
    start = time.monotonic()
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(category_url(category), headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=60) as resp:
                imgs = rasterize_all(first_recognized(resp, n, category))
            break
        except OSError:
            if attempt == retries:
                raise
            time.sleep(5 * attempt)
    if len(imgs) < n:
        raise RuntimeError(f"{category}: only {len(imgs)} recognized drawings, wanted {n}")
    tmp = out.with_name(out.name + ".tmp.npy")
    np.save(tmp, imgs)
    tmp.replace(out)  # atomic: a crash never leaves a half-written file that looks finished
    return category, len(imgs), time.monotonic() - start


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--per-class", type=int, default=12000)
    p.add_argument("--jobs", type=int, default=8, help="categories processed in parallel")
    p.add_argument("--out", type=Path, default=Path("data/raster"))
    p.add_argument("--only", nargs="*", help="limit to these categories (for a quick try)")
    args = p.parse_args(argv)

    categories = load_categories()
    todo = [c for c in categories if not args.only or c in args.only]
    args.out.mkdir(parents=True, exist_ok=True)

    failed = []
    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        futures = {pool.submit(fetch_category, c, args.per_class, args.out): c for c in todo}
        for i, fut in enumerate(as_completed(futures), 1):
            cat = futures[fut]
            try:
                _, count, secs = fut.result()
            except Exception as e:  # report every failure, keep the others going
                failed.append(cat)
                print(f"[{i:2d}/{len(todo)}] FAIL {cat}: {e}", file=sys.stderr)
                continue
            status = "cached" if count < 0 else f"{count} drawings in {secs:.0f} s"
            print(f"[{i:2d}/{len(todo)}] {cat:<12} {status}", flush=True)

    meta = {
        "source": BASE_URL,
        "filter": "recognized == true, first N in file order",
        "per_class": args.per_class,
        "width": WIDTH,
        "categories": categories,
        "counts": {c: int(len(np.load(args.out / f"{c}.npy", mmap_mode="r")))
                   for c in categories if (args.out / f"{c}.npy").exists()},
        "written": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    (args.out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
    if failed:
        print(f"{len(failed)} categories failed: {', '.join(failed)} (run again to retry)",
              file=sys.stderr)
        return 1
    print(f"done: {len(meta['counts'])} categories in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
