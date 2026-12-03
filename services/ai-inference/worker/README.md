# ai-inference worker (P1-3)

Consumer of the `ai:snapshots` Redis stream (group `ai-workers`). Team mode (proto 2): one entry per **submission**, with its `team`. The worker reads that team's canvas `room:{id}:strokes:{team}`, keeps the strokes with a `seq` smaller than the entry's (the canvas as it was when submitted), rasterizes them with the shared `drawguess_raster` (I3), runs the ONNX model, publishes the top 3 as an `ai_guess` envelope (with `team`, `seq` = the submission's) on `room:{id}`, `XACK`s and `DEL ai:pending:{id}:{team}`. Every second it refreshes `ai:last_ok`, also when idle (the game-server's circuit breaker). Contracts: `contracts/ai-stream.schema.json`, `contracts/model.md`, `contracts/services.md`; steps in `docs/phase-0.5-design.md` §3.

## Run it

```bash
uv sync
eval "$(make -s dev-env)"                 # REDIS_URL=redis://127.0.0.1:16379 (make dev-deps first)
MODEL_PATH=../training/data/runs/<run>/model.onnx PORT=18080 uv run python -m drawguess_worker
```

`MODEL_PATH` can also be the dummy model (`uv run python ../training/dummy_model.py --out /tmp/model.onnx` in `training/`).

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_URL` | `redis://127.0.0.1:16379` | Never the default 6379 locally (R3) |
| `MODEL_PATH` | `/app/model/model.onnx` | The model; the worker exits 1 if it cannot load it |
| `CATEGORIES_PATH` | `../categories.txt` in the repo | The 50 labels, `logits` order; the image sets it |
| `ORT_INTRA_OP_THREADS` | `1` | ONNX Runtime threads (D12: one core per replica) |
| `PORT` | `8080` | `/healthz`, `/readyz`, `/metrics` |
| `POD_NAME`, `COMPONENT`, `VERSION`, `LOG_LEVEL` | hostname, `ai-inference`, `dev`, `info` | Logs and the Pub/Sub `origin` (`ai-inference/<POD_NAME>`) |

## Behaviour

| Case | What happens |
|---|---|
| Entry for the current round | Guess published, `XACK`, `DEL ai:pending:{id}:{team}`, `drawguess_ai_snapshots_processed_total` +1 |
| Stale entry (`round` is not `room:{id}:state` `round`) | `XACK` and `DEL ai:pending:{id}:{team}` without a guess, so the next round's submission is not blocked for 5 s |
| Malformed entry (bad room, team not `a`/`b`, bad round or seq) | Logged, `XACK` |
| Model or Redis error during an entry | Logged; the entry is **not** `XACK`ed and stays pending for recovery (`XAUTOCLAIM`, dead letters: P2-5b) |
| Redis unreachable (also at start) | Retries with backoff 0.25 s → 5 s; `/readyz` 503 until the heartbeat succeeds |
| SIGTERM | `/readyz` 503, the entry in hand is finished, exit 0 (within the 25 s budget) |

Inference runs in one worker thread so the event loop keeps the heartbeat and probes alive (P0-5). `drawguess_ai_queue_pending` = entries delivered but not acknowledged plus entries not yet delivered (`XINFO GROUPS` `pending` + `lag`), polled every 2 s. Measured with the trained model: rasterize + model **1.1 ms** median per snapshot on the lab host, one thread.

## Tests

`uv run pytest` (also `make test`): classifier (dummy model built in the test, plus the trained model when present: the fixture cat, a QuickDraw drawing never used in training, must be the top guess), the worker against `fakeredis` (valid `ai_guess` envelope with `team`, only the team's strokes before the submission, stale and bad entries, a model error leaves the entry pending, the consumer group, publish within 1 s, heartbeat, Redis down at start then back, SIGTERM), probes and metrics names, config, and log lines checked against `contracts/`. `tests/test_real_redis.py` repeats the acceptance on a real Redis: database `TEST_REDIS_DB` (default 13) of `REDIS_URL`; it skips when no Redis answers and refuses to run on a non-empty database (R3).
