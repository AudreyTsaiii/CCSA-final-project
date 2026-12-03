from __future__ import annotations

import io
import json
import os
from pathlib import Path

import numpy as np
import onnx
import pytest
from jsonschema import Draft202012Validator
from onnx import TensorProto, helper, numpy_helper
from referencing import Registry, Resource

from drawguess_worker.classifier import Classifier, load_categories
from drawguess_worker.config import Config
from drawguess_worker.log import Logger
from drawguess_worker.metrics import Metrics

HERE = Path(__file__).parent
AI = HERE.parents[1]  # services/ai-inference
REPO = AI.parents[1]
CATEGORIES = AI / "categories.txt"
CONTRACTS = REPO / "contracts"


def real_model_path() -> Path | None:
    """The trained model: MODEL_PATH, else the newest local training run (git-ignored)."""
    env = os.environ.get("MODEL_PATH")
    if env and Path(env).is_file():
        return Path(env)
    runs = sorted((AI / "training" / "data" / "runs").glob("*/model.onnx"))
    return runs[-1] if runs else None


@pytest.fixture(scope="session")
def dummy_model(tmp_path_factory) -> Path:
    """Same I/O as contracts/model.md, random weights (like training/dummy_model.py)."""
    rng = np.random.default_rng(0)
    w = (rng.standard_normal((784, 50)) * 0.01).astype(np.float32)
    graph = helper.make_graph(
        [helper.make_node("Flatten", ["input"], ["flat"], axis=1),
         helper.make_node("Gemm", ["flat", "W", "B"], ["logits"])],
        "dummy",
        [helper.make_tensor_value_info("input", TensorProto.FLOAT, ["N", 1, 28, 28])],
        [helper.make_tensor_value_info("logits", TensorProto.FLOAT, ["N", 50])],
        initializer=[numpy_helper.from_array(w, "W"),
                     numpy_helper.from_array(np.zeros(50, np.float32), "B")],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 9
    path = tmp_path_factory.mktemp("model") / "model.onnx"
    onnx.save(model, path)
    return path


@pytest.fixture(scope="session")
def categories() -> list[str]:
    return load_categories(CATEGORIES)


@pytest.fixture(scope="session")
def dummy_classifier(dummy_model, categories) -> Classifier:
    return Classifier(dummy_model, categories)


@pytest.fixture(scope="session")
def real_classifier(categories) -> Classifier:
    path = real_model_path()
    if path is None:
        pytest.skip("trained model.onnx not found (set MODEL_PATH or run P1-1 training)")
    return Classifier(path, categories)


@pytest.fixture(scope="session")
def cat() -> dict:
    return json.loads((HERE / "fixtures" / "cat.json").read_text())


@pytest.fixture
def cfg() -> Config:
    return Config(pod="drawguess-ai-inference-test-0", block_ms=50, heartbeat_s=0.05,
                  queue_metric_s=0.05)


@pytest.fixture
def log_buf() -> io.StringIO:
    return io.StringIO()


@pytest.fixture
def logger(cfg, log_buf) -> Logger:
    return Logger(cfg.pod, cfg.component, cfg.version, "debug", out=log_buf)


@pytest.fixture
def metrics() -> Metrics:
    return Metrics()


@pytest.fixture(scope="session")
def contract():
    """validate(def_ref, instance) against contracts/*.schema.json (raises on error)."""
    resources = []
    for name in ("ws-protocol", "ai-stream", "services"):
        schema = json.loads((CONTRACTS / f"{name}.schema.json").read_text())
        resources.append((schema["$id"], Resource.from_contents(schema)))
    registry = Registry().with_resources(resources)

    def validate(ref: str, instance) -> None:
        file, _, pointer = ref.partition("#")
        base = f"https://drawguess.local/contracts/{file}"
        Draft202012Validator({"$ref": f"{base}#{pointer}"}, registry=registry).validate(instance)

    return validate
