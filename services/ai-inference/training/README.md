# training (offline, not deployed)

Latest results, data split and training log: [`RESULTS.md`](RESULTS.md).

Download QuickDraw simplified drawings for the categories in `../categories.txt`, train a small CNN on 28×28 rasters, export `model.onnx` (< 5 MB, top-1 ≥ 80 %). Use the **same rasterization code** as the inference worker. Task: P1-1.

The model must satisfy `contracts/model.md` (I3).

```bash
uv run python dummy_model.py --out model.onnx      # random-weight model for worker development (P0.5-4)
uv run python model_contract.py model.onnx         # contract test, for the dummy and the real model
MODEL_PATH=model.onnx uv run pytest                # same check inside the test suite
```

Data (P1-1 step 2): `uv run python download.py` streams QuickDraw *simplified* drawings, keeps the first 12 000 `recognized` drawings per category, rasterizes them with the shared `drawguess_raster.rasterize`, and writes `data/raster/<category>.npy` (uint8 `[n, 28, 28]`, ~9 MB each, ~470 MB in total; `data/` is git-ignored) plus `meta.json`. Only the result touches the disk; finished categories are skipped, so it resumes after an interruption.

Training (P1-1 step 3, GPU machine):

```bash
uv run --group train python train.py               # ~12 min on an RTX 3080; writes data/runs/<time>/
uv run python predict.py data/runs/<time>/model.onnx   # top-3 for 5 test drawings, as ASCII art
uv run --group train pytest                        # also runs the PyTorch tests (CI skips them)
```

`train.py` keeps the whole dataset on the GPU, augments there (rotation ±15°, zoom ±10 %, shift ±10 %), halves the learning rate after 2 stalled epochs, stops after 5, exports the best weights to ONNX (opset 17, `categories` metadata), runs `check_model`, and measures top-1/top-3 with ONNX Runtime on one thread. `report.json` holds per-class accuracy and the history, `train.log` what it printed. PyTorch comes from the CUDA 12.6 index (`pyproject.toml`); the `train` group adds ~6 GB to `.venv`.

`*.onnx` is git-ignored: publish real models as a GitHub release asset.

Training plan (P1-1): PyTorch, ResNet-style CNN following [Escgot/Sketch-Classifier](https://github.com/Escgot/Sketch-Classifier) (MIT; Keras, 30 classes), adapted to 50 classes, NCHW input, raw `logits` output, and trained from simplified strokes through our shared rasterizer instead of `numpy_bitmap`.
