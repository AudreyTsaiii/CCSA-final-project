import numpy as np
import pytest

from quickdraw_data import split_indices


def test_split_is_disjoint_complete_and_reproducible():
    a, b, c = split_indices(1000, 7)
    assert (len(a), len(b), len(c)) == (800, 100, 100)
    assert len(np.unique(np.concatenate([a, b, c]))) == 1000
    for x, y in zip((a, b, c), split_indices(1000, 7), strict=True):
        assert np.array_equal(x, y)


# The tests below need PyTorch: `uv run --group train pytest`. CI skips them.
torch = pytest.importorskip("torch")


def test_model_shapes_and_size():
    from model import SketchNet

    m = SketchNet(50).eval()
    assert m(torch.zeros(3, 1, 28, 28)).shape == (3, 50)
    assert sum(p.numel() for p in m.parameters()) * 4 < 5 * 1024 * 1024  # float32 < 5 MB


def test_augment_keeps_shape_and_range():
    from train import augment

    x = torch.rand(8, 1, 28, 28)
    y = augment(x, torch.Generator().manual_seed(0))
    assert y.shape == x.shape and y.min() >= 0 and y.max() <= 1


def test_exported_model_passes_contract(tmp_path):
    from model import SketchNet
    from model_contract import check_model, load_categories
    from train import export_onnx

    path = tmp_path / "model.onnx"
    export_onnx(SketchNet(50), path, load_categories())
    check_model(path)
