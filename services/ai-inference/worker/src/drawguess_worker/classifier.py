"""strokes -> 28x28 -> ONNX -> top 3 (contracts/model.md, I3)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
from drawguess_raster import rasterize

INPUT_NAME = "input"
OUTPUT_NAME = "logits"
NUM_CLASSES = 50
TOP_K = 3


def load_categories(path: str | Path) -> list[str]:
    labels = [line.strip() for line in Path(path).read_text().splitlines() if line.strip()]
    if len(labels) != NUM_CLASSES:
        raise ValueError(f"{path}: {len(labels)} labels, expected {NUM_CLASSES}")
    return labels


def softmax(z: np.ndarray) -> np.ndarray:
    e = np.exp(z - z.max())
    return e / e.sum()


class Classifier:
    def __init__(self, model_path: str | Path, categories: list[str], intra_op_threads: int = 1):
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = intra_op_threads  # D12
        opts.inter_op_num_threads = 1
        self._session = ort.InferenceSession(
            str(model_path), sess_options=opts, providers=["CPUExecutionProvider"]
        )
        inp = self._session.get_inputs()[0]
        out = self._session.get_outputs()[0]
        if inp.name != INPUT_NAME or out.name != OUTPUT_NAME:
            raise ValueError(f"model I/O is {inp.name}->{out.name}, expected input->logits")
        self.categories = categories

    def guess(self, strokes: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        """Top 3 as ai_guess.guesses: [{label, confidence}], best first."""
        x = rasterize(strokes)[None, None].astype(np.float32)
        logits = self._session.run([OUTPUT_NAME], {INPUT_NAME: x})[0][0]
        if logits.shape != (NUM_CLASSES,):
            raise ValueError(f"model output shape {logits.shape}, expected ({NUM_CLASSES},)")
        p = softmax(logits.astype(np.float64))
        top = np.argsort(-p, kind="stable")[:TOP_K]
        return [
            {"label": self.categories[i], "confidence": round(float(p[i]), 4)} for i in top
        ]
