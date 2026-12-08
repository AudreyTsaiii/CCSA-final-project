# AI inference worker (P1-3), image drawguess/ai-inference (P1-5). Multi-stage, non-root uid 1000,
# read-only root filesystem (AGENTS.md rule 6, contracts/services.md). Build context: this folder
# (scripts/build.sh), so the shared rasterizer in raster/ is installed from source.

# ---- build: the worker and drawguess-raster into a venv, no dev tools -------------------------
FROM python:3.12.16-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
ENV UV_PYTHON=/usr/local/bin/python3.12 UV_PYTHON_DOWNLOADS=never UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
WORKDIR /app
COPY raster ./raster
COPY worker/pyproject.toml worker/uv.lock ./worker/
COPY worker/src ./worker/src
# --no-editable: the packages go into the venv itself, so the runtime stage needs no sources.
RUN cd worker && uv sync --locked --no-dev --no-editable

# ---- model: the trained model.onnx (P1-1) from a fixed release URL, checked by sha256 ----------
FROM python:3.12.16-slim-bookworm AS model
ARG MODEL_URL=https://github.com/AudreyTsaiii/CCSA-final-project/releases/download/model-v1/model.onnx
ARG MODEL_SHA256=16d86f5ac0d7ab95f070acca1c937d842bbed1f4e2b9bbca2c337d324b9e2bb0
RUN python - "$MODEL_URL" "$MODEL_SHA256" <<'PY'
import hashlib, sys, urllib.request
url, want = sys.argv[1], sys.argv[2]
data = urllib.request.urlopen(url, timeout=60).read()
got = hashlib.sha256(data).hexdigest()
if got != want:
    sys.exit(f"model.onnx sha256 {got} != expected {want} ({url})")
open("/model.onnx", "wb").write(data)
print(f"model.onnx {len(data)} bytes, sha256 ok")
PY

# ---- runtime ---------------------------------------------------------------------------------
FROM python:3.12.16-slim-bookworm
WORKDIR /app
COPY --from=build /app/worker/.venv /app/worker/.venv
COPY --from=model /model.onnx /app/model/model.onnx
COPY categories.txt /app/categories.txt
# PORT, MODEL_PATH, CATEGORIES_PATH: contracts/services.md. Nothing is written at run time
# (bytecode compiled at build), so the read-only root filesystem is fine; HOME is /tmp anyway.
ENV PATH=/app/worker/.venv/bin:$PATH \
    PORT=8080 \
    MODEL_PATH=/app/model/model.onnx \
    CATEGORIES_PATH=/app/categories.txt \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp
# Numeric, so the chart's runAsNonRoot can verify it (no passwd entry needed).
USER 1000:1000
EXPOSE 8080
CMD ["drawguess-worker"]
