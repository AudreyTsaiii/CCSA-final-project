"""Print a model's top-3 guesses for sample test drawings (P1-1 acceptance).

Uses only ONNX Runtime (as the worker does) and the test split from quickdraw_data, so the
drawings were never trained on. Each drawing is shown as ASCII art.

Usage: uv run python predict.py <model.onnx> [--n 5] [--seed 0]
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import onnxruntime as ort

from quickdraw_data import load_splits

SHADES = " .:-=+*#%@"


def ascii_art(img: np.ndarray) -> str:
    rows = [r for r in img if r.any()] or [img[0]]  # drop empty rows
    return "\n".join("".join(SHADES[min(9, int(v) * 10 // 256)] for v in r) for r in rows)


def softmax(z: np.ndarray) -> np.ndarray:
    e = np.exp(z - z.max())
    return e / e.sum()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("model", type=Path)
    p.add_argument("--n", type=int, default=5)
    p.add_argument("--seed", type=int, default=0)
    args = p.parse_args()

    categories, splits = load_splits()
    test = splits["test"]
    sess = ort.InferenceSession(str(args.model), providers=["CPUExecutionProvider"])
    rng = np.random.default_rng(args.seed)
    # one drawing from each of n different categories
    for label in rng.choice(len(categories), args.n, replace=False):
        idx = rng.choice(np.flatnonzero(test.y == label))
        img = test.x[idx]
        (logits,) = sess.run(["logits"], {"input": img[None, None].astype(np.float32) / 255})
        probs = softmax(logits[0])
        top = np.argsort(-probs)[:3]
        guesses = ", ".join(f"{categories[i]} {probs[i]:.0%}" for i in top)
        verdict = "OK  " if top[0] == label else "MISS"
        print(f"{verdict} drawn: {categories[label]:<12} guesses: {guesses}")
        print(ascii_art(img), end="\n\n")


if __name__ == "__main__":
    main()
