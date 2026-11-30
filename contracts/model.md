# I3 — ONNX model contract (training ↔ worker, lane B)

Source: `docs/phase-0.5-design.md` §4. The dummy model (P0.5-4) and the trained model (P1-1) must both satisfy this; the worker (P1-3) relies on nothing else.

| Item | Contract |
|---|---|
| File | `model.onnx`, smaller than 5 MB. Published as a GitHub release asset, never a plain git blob; the worker image downloads it at build time. |
| Location | Loaded from `MODEL_PATH` (default `/app/model/model.onnx`). |
| Dummy model (P0.5-4) | Same input and output names and shapes, random weights. |
| Runtime | ONNX Runtime, CPU, `intra_op_num_threads=1` (D12). |
| Input | Name `input`, float32, shape `[N, 1, 28, 28]`. Values `0..1`, **1 = ink** on a 0 background. Proposed (B to confirm): `N` is a dynamic batch axis and the worker sends `N = 1`. |
| Output | Name `logits`, float32, shape `[N, 50]`: raw scores in **`services/ai-inference/categories.txt` order**. The worker applies softmax and publishes the top 3 as `ai_guess.guesses`, best first. Proposed (B to confirm): `categories.txt` has one label per line, 50 lines, and `label` is that line. |
| Labels | `categories.txt` is also the game's word list, so every `round_start.word` is one of its lines and the owning game-server compares `guesses[0].label` with the word case-insensitively. |

## Rasterization

Training and the worker share **one** function in `services/ai-inference/`:

1. Take every point of every stroke in `room:{id}:strokes` (coordinates `0..1`, see `ws-protocol.schema.json#/$defs/strokeRecord`).
2. Scale the bounding box of all points to fit the 28 × 28 grid, keeping the aspect ratio.
3. Draw each stroke as anti-aliased line segments, with the stroke's `width` (pixels on the 512 × 512 reference canvas) scaled to the 28 px grid.
4. Output a float32 `28 × 28` array, 1 = ink.

## Contract test

"Loads; 28 × 28 in (`[1, 1, 28, 28]` float32, input `input`), 50 scores out (`[1, 50]` float32, output `logits`)." Both the dummy and the real model must pass it (lane B, P0.5-4).
