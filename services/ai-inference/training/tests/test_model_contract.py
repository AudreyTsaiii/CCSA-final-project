import os
from pathlib import Path

import onnx
import pytest
from onnx import helper

import dummy_model
from model_contract import ContractError, check_model, main


@pytest.fixture
def dummy(tmp_path: Path) -> Path:
    path = tmp_path / "model.onnx"
    onnx.save(dummy_model.build(), path)
    return path


def test_dummy_model_satisfies_contract(dummy: Path) -> None:
    check_model(dummy)
    assert main(["model_contract.py", str(dummy)]) == 0


def test_dummy_model_is_deterministic(tmp_path: Path) -> None:
    assert dummy_model.build(1).SerializeToString() == dummy_model.build(1).SerializeToString()


def test_rejects_wrong_input_name(tmp_path: Path) -> None:
    model = dummy_model.build()
    model.graph.input[0].name = "image"
    model.graph.node[0].input[0] = "image"
    path = tmp_path / "bad.onnx"
    onnx.save(model, path)
    with pytest.raises(ContractError, match="input name"):
        check_model(path)


def test_rejects_category_mismatch(tmp_path: Path) -> None:
    model = dummy_model.build()
    del model.metadata_props[:]
    helper.set_model_props(model, {"categories": "cat\ndog"})
    path = tmp_path / "bad.onnx"
    onnx.save(model, path)
    with pytest.raises(ContractError, match="categories"):
        check_model(path)
    assert main(["model_contract.py", str(path)]) == 1


@pytest.mark.skipif(not os.environ.get("MODEL_PATH"), reason="set MODEL_PATH to check a real model")
def test_model_at_model_path() -> None:
    check_model(os.environ["MODEL_PATH"])
