"""Contract test for model.onnx (contracts/model.md, interface I3).

The dummy model (P0.5-4) and the trained model (P1-1) must both pass `check_model`.
Usage: uv run python model_contract.py <model.onnx>
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import onnxruntime as ort

CATEGORIES_PATH = Path(__file__).resolve().parent.parent / "categories.txt"
MAX_BYTES = 5 * 1024 * 1024
INPUT_NAME = "input"
OUTPUT_NAME = "logits"
NUM_CLASSES = 50


class ContractError(AssertionError):
    """The model does not satisfy contracts/model.md."""


def load_categories(path: Path = CATEGORIES_PATH) -> list[str]:
    cats = [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if len(cats) != NUM_CLASSES or len(set(cats)) != NUM_CLASSES:
        raise ContractError(f"{path}: expected {NUM_CLASSES} unique categories, got {len(cats)}")
    return cats


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise ContractError(msg)


def check_model(path: str | Path, categories: list[str] | None = None) -> None:
    """Raise ContractError unless the model at `path` satisfies contracts/model.md."""
    path = Path(path)
    categories = categories if categories is not None else load_categories()

    size = path.stat().st_size
    _require(size < MAX_BYTES, f"model is {size} bytes, limit {MAX_BYTES}")

    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 1
    sess = ort.InferenceSession(str(path), opts, providers=["CPUExecutionProvider"])

    inputs, outputs = sess.get_inputs(), sess.get_outputs()
    _require(len(inputs) == 1, f"expected 1 input, got {len(inputs)}")
    _require(len(outputs) == 1, f"expected 1 output, got {len(outputs)}")
    inp, out = inputs[0], outputs[0]

    _require(inp.name == INPUT_NAME, f"input name {inp.name!r}, expected {INPUT_NAME!r}")
    _require(inp.type == "tensor(float)", f"input type {inp.type}, expected float32")
    _require(len(inp.shape) == 4 and list(inp.shape[1:]) == [1, 28, 28],
             f"input shape {inp.shape}, expected [N, 1, 28, 28]")
    _require(not isinstance(inp.shape[0], int),
             f"input batch dim must be dynamic, got {inp.shape[0]}")

    _require(out.name == OUTPUT_NAME, f"output name {out.name!r}, expected {OUTPUT_NAME!r}")
    _require(out.type == "tensor(float)", f"output type {out.type}, expected float32")
    _require(len(out.shape) == 2 and out.shape[1] == NUM_CLASSES,
             f"output shape {out.shape}, expected [N, {NUM_CLASSES}]")

    rng = np.random.default_rng(0)
    batches = [
        np.zeros((1, 1, 28, 28), np.float32),
        np.ones((1, 1, 28, 28), np.float32),
        rng.random((4, 1, 28, 28), dtype=np.float32),
    ]
    for x in batches:
        (logits,) = sess.run([OUTPUT_NAME], {INPUT_NAME: x})
        _require(logits.dtype == np.float32, f"logits dtype {logits.dtype}")
        _require(logits.shape == (x.shape[0], NUM_CLASSES),
                 f"batch {x.shape[0]}: logits shape {logits.shape}")
        _require(bool(np.isfinite(logits).all()), f"batch {x.shape[0]}: non-finite logits")

    meta = sess.get_modelmeta().custom_metadata_map
    _require("categories" in meta, "metadata property 'categories' missing")
    _require(meta["categories"].split("\n") == categories,
             "metadata 'categories' differs from categories.txt")


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: model_contract.py <model.onnx>", file=sys.stderr)
        return 2
    try:
        check_model(argv[1])
    except ContractError as e:
        print(f"FAIL {argv[1]}: {e}", file=sys.stderr)
        return 1
    print(f"OK {argv[1]} satisfies contracts/model.md")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
