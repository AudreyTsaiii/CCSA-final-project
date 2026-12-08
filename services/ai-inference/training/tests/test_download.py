import json

import numpy as np

from download import category_url, first_recognized, rasterize_all, to_strokes


def line(word="cat", recognized=True, drawing=None):
    drawing = drawing or [[[0, 255], [0, 255]], [[255, 0], [0, 255]]]  # an "X"
    rec = {"word": word, "countrycode": "TW", "timestamp": "2017-01-01 00:00:00.0",
           "recognized": recognized, "key_id": "1", "drawing": drawing}
    return (json.dumps(rec) + "\n").encode()


def test_category_url_escapes_spaces():
    assert category_url("ice cream").endswith("/simplified/ice%20cream.ndjson")
    assert category_url("t-shirt").endswith("/simplified/t-shirt.ndjson")


def test_to_strokes_normalizes_to_unit_square():
    strokes = to_strokes([[[0, 255, 51], [255, 0, 102]]])
    assert strokes == [{"points": [[0.0, 1.0], [1.0, 0.0], [0.2, 0.4]], "width": 4}]


def test_to_strokes_ignores_extra_arrays():
    # raw (non-simplified) files carry a third array of timestamps; tolerate it
    points = to_strokes([[[0, 10], [0, 10], [0, 5]]])[0]["points"]
    assert points == [[0.0, 0.0], [10 / 255, 10 / 255]]


def test_first_recognized_filters_and_stops_early():
    lines = [line(recognized=False), line(), b"\n", line(word="dog"), line(), line()]
    consumed = []

    def stream():
        for ln in lines:
            consumed.append(ln)
            yield ln

    got = list(first_recognized(stream(), 2, "cat"))
    assert len(got) == 2
    assert len(consumed) == 5  # never reads the 6th line


def test_rasterize_all_shape_and_dtype():
    imgs = rasterize_all(first_recognized([line(), line()], 2, "cat"))
    assert imgs.shape == (2, 28, 28) and imgs.dtype == np.uint8
    assert imgs.max() == 255
    assert rasterize_all([]).shape == (0, 28, 28)
