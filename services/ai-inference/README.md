# ai-inference

Redis Streams worker (group `ai-workers` on `ai:snapshots`): load room strokes, rasterize to 28×28, run the ONNX CNN, publish top-3 `ai_guess` to `room:{id}`, `XACK`, clear `ai:pending:{room}`, refresh `ai:last_ok`, reclaim stuck entries with `XAUTOCLAIM`.

Stack: Python 3.12, ONNX Runtime (CPU), `redis`, `prometheus-client`. The word list is `categories.txt`. Tasks: P1-1, P1-3, P2-5.

Layout: `raster/` is the shared strokes → 28×28 function (`drawguess_raster.rasterize`), used by `training/` and by the worker; `worker/` is the deployed queue worker (P1-3, `worker/README.md`); `training/` is offline only.

## Image (P1-5)

`services/ai-inference/Dockerfile` (context: this folder) installs the worker and `raster/` into a venv with `uv sync --locked --no-dev --no-editable`, and downloads `model.onnx` from the `model-v1` release, failing the build if its sha256 differs (`MODEL_URL` / `MODEL_SHA256` build args). The runtime stage is `python:3.12.16-slim-bookworm` running `drawguess-worker` as uid 1000 with `MODEL_PATH=/app/model/model.onnx` and `CATEGORIES_PATH=/app/categories.txt`; nothing is written at run time, so the read-only root filesystem works. `training/` is not in the image.

```bash
docker build -t drawguess/ai-inference:test services/ai-inference
docker run --rm --read-only --tmpfs /tmp --network host -e PORT=18082 \
  -e REDIS_URL=redis://127.0.0.1:16379 drawguess/ai-inference:test
```
