import time

import numpy as np
import pytest

from drawguess_raster import GRID, rasterize


def stroke(points, width=4, **extra):
    return {"points": points, "width": width, **extra}


def test_empty_is_blank():
    for strokes in ([], [stroke([])]):
        img = rasterize(strokes)
        assert img.shape == (GRID, GRID) and img.dtype == np.float32
        assert not img.any()


def test_values_in_range_and_inked():
    img = rasterize([stroke([[0.1, 0.1], [0.9, 0.9]])])
    assert img.min() >= 0.0 and img.max() <= 1.0
    assert img.max() > 0.9  # the line's core is solid ink


def test_anti_aliased_edges():
    img = rasterize([stroke([[0.1, 0.2], [0.9, 0.7]])])
    partial = ((img > 0.05) & (img < 0.95)).sum()
    assert partial > 0


def test_fills_box_and_centers_keeping_aspect_ratio():
    img = rasterize([stroke([[0.2, 0.5], [0.8, 0.5]])])  # horizontal line
    cols = np.where(img.max(axis=0) > 0.5)[0]
    rows = np.where(img.max(axis=1) > 0.5)[0]
    assert cols.min() <= 3 and cols.max() >= GRID - 4  # stretched to the margins
    assert len(rows) <= 3  # stays thin: aspect ratio kept
    assert abs(rows.mean() - (GRID - 1) / 2) <= 1  # vertically centered


def test_position_and_size_on_canvas_do_not_matter():
    shape = [[0.0, 0.0], [1.0, 0.0], [0.5, 1.0], [0.0, 0.0]]

    def place(scale, dx, dy):
        return [stroke([[x * scale + dx, y * scale + dy] for x, y in shape], width=1)]

    a = rasterize(place(0.3, 0.05, 0.1))
    b = rasterize(place(0.6, 0.35, 0.3))
    assert np.abs(a - b).max() < 0.05


def test_y_axis_points_down():
    img = rasterize([stroke([[0.2, 0.2], [0.8, 0.2]]), stroke([[0.5, 0.2], [0.5, 0.8]])])  # "T"
    top, bottom = img[:GRID // 2].sum(), img[GRID // 2:].sum()
    assert top > bottom


def test_single_point_is_a_dot_in_the_middle():
    img = rasterize([stroke([[0.3, 0.7]])])
    assert img.any()
    ys, xs = np.nonzero(img > 0.2)
    assert abs(ys.mean() - (GRID - 1) / 2) <= 1 and abs(xs.mean() - (GRID - 1) / 2) <= 1


def test_width_scales_with_the_drawing_and_is_clamped():
    line = [[0.4, 0.5], [0.6, 0.5]]  # small drawing: scale ~0.23 grid px per canvas px
    thin = rasterize([stroke(line, width=1)]).sum()  # 0.23 px -> clamped up to MIN_WIDTH
    thick = rasterize([stroke(line, width=12)]).sum()  # ~2.8 px
    w14 = rasterize([stroke(line, width=14)]).sum()  # ~3.3 px -> clamped down to MAX_WIDTH
    w20 = rasterize([stroke(line, width=20)]).sum()
    assert 0 < thin < thick < w20
    assert w14 == pytest.approx(w20)  # no blob beyond MAX_WIDTH


def test_accepts_redis_stroke_records():
    record = {
        "seq": 1,
        "cid": "0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21:1",
        "by": "0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21",
        "points": [[0.1, 0.2], [0.15, 0.25], [0.2, 0.3]],
        "color": "#1a1a1a",
        "width": 4,
    }
    assert rasterize([record]).any()


def test_deterministic():
    s = [stroke([[0.1, 0.3], [0.4, 0.9], [0.8, 0.2]])]
    assert np.array_equal(rasterize(s), rasterize(s))


POINTS_CAP = 30_000  # game-server cap per canvas since its last clear (I1, lane A; may be tuned)


@pytest.mark.parametrize("n_strokes,n_points", [(117, 256), (2000, 15)])
def test_worst_case_canvas_is_fast(n_strokes, n_points):
    # The largest canvas the game-server lets through: POINTS_CAP points (long strokes, or the
    # 2000-stroke cap with short ones), random points, the widest pen. Its rasterization must
    # stay well below the 3 s after which XAUTOCLAIM hands an entry to another worker (P2-5b):
    # about 0.09 s on an i9-12900K, so 1 s leaves room for a slow CI runner or a CPU-limited pod.
    # Pixels must not change for speed (training used this function).
    assert n_strokes * n_points <= POINTS_CAP
    rng = np.random.default_rng(0)
    strokes = [stroke(rng.random((n_points, 2)).tolist(), width=20) for _ in range(n_strokes)]
    start = time.perf_counter()
    rasterize(strokes)
    assert time.perf_counter() - start < 1.0
