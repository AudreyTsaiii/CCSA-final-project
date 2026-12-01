# I3 — Model contract (`model.onnx`)

Machine-checkable version of `docs/phase-0.5-design.md` §4. Producers: the dummy model
(P0.5-4) and training (P1-1). Consumer: the AI worker (P1-3). Both producers must pass the
same contract test: `services/ai-inference/training/model_contract.py` (`check_model`).

Changing anything here needs the other two lanes' approval (`docs/team-plan.md`).

## File

| Item | Value |
|---|---|
| Format | ONNX, opset 17, IR version ≤ 9 (loads on ONNX Runtime ≥ 1.15, CPU provider) |
| Size | < 5 MB |
| Location in the worker | `MODEL_PATH`, default `/app/model/model.onnx` |
| Distribution | GitHub release asset (never a plain git blob; `*.onnx` is git-ignored). The worker image downloads it at build time |

## Input

| Item | Value |
|---|---|
| Name | `input` |
| Type | `float32` |
| Shape | `[N, 1, 28, 28]` (NCHW), `N` is a dynamic batch dimension, `N ≥ 1` |
| Values | `0.0 .. 1.0`; **1 = ink**, 0 = background (no inversion; same polarity as QuickDraw) |
| Layout | row 0 is the top of the drawing, column 0 the left |

Rasterization (strokes → 28 × 28) is **one function** in `services/ai-inference/`, shared
by training and the worker: scale the bounding box of all points to fit 28 × 28 keeping the
aspect ratio, draw lines with the stroke width scaled to the 28 px grid, anti-aliased.
Training must not use QuickDraw's pre-rendered `numpy_bitmap` files, because their
rendering differs from the worker's and the accuracy would not carry over to the game.

## Output

| Item | Value |
|---|---|
| Name | `logits` |
| Type | `float32` |
| Shape | `[N, 50]` |
| Meaning | raw scores (**no softmax in the model**), column `i` = line `i` of `services/ai-inference/categories.txt` |

The worker applies softmax and publishes the top 3.

## Metadata

The model carries the ONNX metadata property `categories`: the contents of
`categories.txt` it was trained with, one category per line, joined with `\n`. The worker
refuses to load a model whose `categories` differ from its own `categories.txt`, so a model
and a word list from different versions cannot silently mislabel guesses.

## Contract test

`check_model(path)` fails unless all of these hold:

1. ONNX Runtime (CPU) loads the file; the file is < 5 MB.
2. Exactly one input `input`, `float32`, shape `[N, 1, 28, 28]` with a dynamic first dimension.
3. Exactly one output `logits`, `float32`, shape `[N, 50]`.
4. Batches of 1 and 4 (blank, full ink, random) return finite values of shape `[N, 50]`.
5. Metadata `categories` equals `categories.txt` (50 non-empty, unique lines).

Run it against any model: `cd services/ai-inference/training && uv run python model_contract.py <model.onnx>`.
