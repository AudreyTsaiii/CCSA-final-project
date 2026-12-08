from __future__ import annotations

import pytest

from drawguess_worker.classifier import Classifier, load_categories


def test_dummy_model_gives_three_valid_guesses_best_first(dummy_classifier, categories, cat,
                                                         contract):
    guesses = dummy_classifier.guess(cat["strokes"])
    assert len(guesses) == 3
    assert all(g["label"] in categories for g in guesses)
    conf = [g["confidence"] for g in guesses]
    assert conf == sorted(conf, reverse=True)
    assert 0 <= sum(conf) <= 1.0001
    contract("ws-protocol.schema.json#/$defs/s2c_ai_guess",
             {"type": "ai_guess", "round": 1, "team": "a", "seq": 14, "guesses": guesses})


def test_empty_canvas_still_answers(dummy_classifier):
    assert len(dummy_classifier.guess([])) == 3


def test_one_inference_thread_by_default(dummy_classifier):
    assert dummy_classifier._session.get_session_options().intra_op_num_threads == 1  # D12


def test_wrong_io_names_are_refused(tmp_path, categories):
    import onnx
    from onnx import TensorProto, helper

    graph = helper.make_graph(
        [helper.make_node("Identity", ["x"], ["y"])], "bad",
        [helper.make_tensor_value_info("x", TensorProto.FLOAT, [1, 50])],
        [helper.make_tensor_value_info("y", TensorProto.FLOAT, [1, 50])],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 9
    onnx.save(model, tmp_path / "bad.onnx")
    with pytest.raises(ValueError, match="input->logits"):
        Classifier(tmp_path / "bad.onnx", categories)


def test_categories_must_have_50_lines(tmp_path):
    (tmp_path / "c.txt").write_text("cat\ndog\n")
    with pytest.raises(ValueError, match="expected 50"):
        load_categories(tmp_path / "c.txt")


def test_real_model_sees_the_cat(real_classifier, cat):
    guesses = real_classifier.guess(cat["strokes"])
    assert "cat" in [g["label"] for g in guesses]  # acceptance: cat in the top 3
    assert guesses[0]["label"] == "cat"
