"""Load the rasters written by download.py and split them reproducibly (P1-1).

Every category is split on its own (stratified) with a fixed seed: 80 % train, 10 % validation,
10 % test. train.py and predict.py use the same split, so the test drawings are never trained on.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np

from model_contract import load_categories

DATA_DIR = Path(__file__).resolve().parent / "data" / "raster"
SPLIT_SEED = 1234
FRACTIONS = (0.8, 0.1, 0.1)


@dataclass
class Split:
    x: np.ndarray  # uint8 [n, 28, 28], 255 = ink
    y: np.ndarray  # int64 [n], index into categories


def split_indices(n: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    order = np.random.default_rng(seed).permutation(n)
    a = int(n * FRACTIONS[0])
    b = a + int(n * FRACTIONS[1])
    return order[:a], order[a:b], order[b:]


def load_splits(data_dir: Path = DATA_DIR) -> tuple[list[str], dict[str, Split]]:
    categories = load_categories()
    parts: dict[str, tuple[list, list]] = {k: ([], []) for k in ("train", "val", "test")}
    for label, cat in enumerate(categories):
        path = data_dir / f"{cat}.npy"
        if not path.exists():
            raise FileNotFoundError(f"{path} missing: run `uv run python download.py` first")
        x = np.load(path)
        for name, idx in zip(parts, split_indices(len(x), SPLIT_SEED + label), strict=True):
            parts[name][0].append(x[idx])
            parts[name][1].append(np.full(len(idx), label, np.int64))
    return categories, {
        name: Split(np.concatenate(xs), np.concatenate(ys)) for name, (xs, ys) in parts.items()
    }
