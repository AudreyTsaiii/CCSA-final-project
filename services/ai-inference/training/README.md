# training (offline, not deployed)

Download QuickDraw simplified drawings for the categories in `../categories.txt`, train a small CNN on 28×28 rasters, export `model.onnx` (< 5 MB, top-1 ≥ 80 %). Use the **same rasterization code** as the inference worker. Task: P1-1.

The model must satisfy `contracts/model.md` (I3).

```bash
uv run python dummy_model.py --out model.onnx      # random-weight model for worker development (P0.5-4)
uv run python model_contract.py model.onnx         # contract test, for the dummy and the real model
MODEL_PATH=model.onnx uv run pytest                # same check inside the test suite
```

Data (P1-1 step 2): `uv run python download.py` streams QuickDraw *simplified* drawings, keeps the first 12 000 `recognized` drawings per category, rasterizes them with the shared `drawguess_raster.rasterize`, and writes `data/raster/<category>.npy` (uint8 `[n, 28, 28]`, ~9 MB each, ~470 MB in total; `data/` is git-ignored) plus `meta.json`. Only the result touches the disk; finished categories are skipped, so it resumes after an interruption.

`*.onnx` is git-ignored: publish real models as a GitHub release asset.

Training plan (P1-1): PyTorch, ResNet-style CNN following [Escgot/Sketch-Classifier](https://github.com/Escgot/Sketch-Classifier) (MIT; Keras, 30 classes), adapted to 50 classes, NCHW input, raw `logits` output, and trained from simplified strokes through our shared rasterizer instead of `numpy_bitmap`.
