"""Write a random-weight model.onnx that satisfies contracts/model.md (P0.5-4).

It guesses nothing useful; it lets the AI worker (P1-3) be built and tested before the
trained model (P1-1) exists. Graph: Flatten -> Gemm(784 -> 50) = logits.
Usage: uv run python dummy_model.py [--out model.onnx] [--seed 0]
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

from model_contract import INPUT_NAME, NUM_CLASSES, OUTPUT_NAME, load_categories

OPSET = 17
IR_VERSION = 9  # ONNX Runtime >= 1.15 loads it


def build(seed: int = 0) -> onnx.ModelProto:
    rng = np.random.default_rng(seed)
    w = (rng.standard_normal((28 * 28, NUM_CLASSES)) * 0.01).astype(np.float32)
    b = np.zeros(NUM_CLASSES, np.float32)

    graph = helper.make_graph(
        nodes=[
            helper.make_node("Flatten", [INPUT_NAME], ["flat"], axis=1),
            helper.make_node("Gemm", ["flat", "W", "B"], [OUTPUT_NAME]),
        ],
        name="drawguess_dummy",
        inputs=[helper.make_tensor_value_info(INPUT_NAME, TensorProto.FLOAT, ["N", 1, 28, 28])],
        outputs=[helper.make_tensor_value_info(OUTPUT_NAME, TensorProto.FLOAT, ["N", NUM_CLASSES])],
        initializer=[numpy_helper.from_array(w, "W"), numpy_helper.from_array(b, "B")],
    )
    model = helper.make_model(
        graph,
        opset_imports=[helper.make_opsetid("", OPSET)],
        producer_name="drawguess-dummy",
    )
    model.ir_version = IR_VERSION
    helper.set_model_props(model, {"categories": "\n".join(load_categories())})
    onnx.checker.check_model(model)
    return model


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", type=Path, default=Path("model.onnx"))
    p.add_argument("--seed", type=int, default=0)
    args = p.parse_args()
    onnx.save(build(args.seed), args.out)
    print(f"wrote {args.out} ({args.out.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
