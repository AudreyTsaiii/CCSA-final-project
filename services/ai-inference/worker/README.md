# ai-inference worker (P1-3, P2-5b)

Consumer of the `ai:snapshots` Redis stream (group `ai-workers`). Team mode (proto 2): the game-server sends a **snapshot** of each team's canvas about every second; an entry carries the `team` and the `seq` of the canvas' last change. The worker reads that team's canvas `room:{id}:strokes:{team}`, keeps the strokes with `seq <=` the entry's (the canvas as it was at the snapshot), rasterizes them with the shared `drawguess_raster` (I3), runs the ONNX model, publishes the top 3 as an `ai_guess` envelope (with `team` and the entry's `seq`) on `room:{id}`, `XACK`s and releases `ai:pending:{id}:{team}`: it deletes the key **only while it still holds the entry's `seq`** (compare and delete, one Lua script), so a late worker never frees a newer snapshot's key. Every second it refreshes `ai:last_ok`, also when idle (the game-server's circuit breaker). Contracts: `contracts/ai-stream.schema.json`, `contracts/model.md`, `contracts/services.md`; steps in `docs/phase-0.5-design.md` §3.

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
| Entry for the current round | Guess published, `XACK`, pending key released, `drawguess_ai_snapshots_processed_total` +1 |
| Stale entry (`round` is not `room:{id}:state` `round`) | `XACK` and pending key released without a guess, so the next round's snapshot is not blocked for 5 s |
| Canvas empty by then (a `clear` came after the snapshot) | `XACK` and pending key released without a guess (three guesses for a blank canvas mean nothing) |
| Malformed entry (bad room, team not `a`/`b`, bad round or seq) | Logged, `XACK`; without a valid `seq` the pending key is left to expire (`EX 5`) |
| Model or Redis error during an entry | Logged; the entry is **not** `XACK`ed and stays pending; any worker (this one included) takes it over after 3 s (below) |
| Entry left unacknowledged for 3 s (its worker crashed, hangs, or failed on it) | Taken over with `XAUTOCLAIM` (checked every 0.25 s, 10 per pass) and processed, logged `claimed an abandoned snapshot` with its delivery count |
| Entry delivered more than twice (a poison snapshot that crashed every worker that tried it) | Not run again: `XADD ai:dead` with its fields and `reason` `delivered N times without XACK` (`MAXLEN ~ 10000`), `XACK`, pending key released so the canvas can be sent again; logged `snapshot dead-lettered` at `error` |
| Redis unreachable (also at start) | Retries with backoff 0.25 s → 5 s; `/readyz` 503 until the heartbeat succeeds |
| SIGTERM | `/readyz` 503, the entry in hand is finished, exit 0 (within the 25 s budget) |

Inference runs in one worker thread so the event loop keeps the heartbeat and probes alive (P0-5). `drawguess_ai_queue_pending` = entries delivered but not acknowledged plus entries not yet delivered (`XINFO GROUPS` `pending` + `lag`), polled every 2 s. Measured with the trained model: rasterize + model **1.1 ms** median per snapshot on the lab host, one thread.

## Recovery (P2-5b, D10)

A worker that dies with a snapshot in hand leaves it unacknowledged in the group's pending list. Every worker runs `XAUTOCLAIM ai:snapshots ai-workers <pod> 3000` every 0.25 s and runs what it claims, unless `XPENDING` says the entry was delivered more than twice: then it is dead-lettered as above, so one bad snapshot cannot take down every replica in turn. The pod's memory limit (chart `aiInference.resources.limits.memory`, 512 Mi) makes a snapshot that exhausts memory kill only that pod.

Timing: the guess for the snapshot that was in the dead worker's hands arrives **3.0–3.3 s** after it was delivered (3 s idle + up to 0.25 s until the next check + processing). Snapshots sent after the crash go straight to the surviving workers (and the game-server resends a canvas whose pending key has been gone for 1 s without an answer). A worker busy on one entry for more than 3 s can have it taken over while still working (unlikely: the game-server caps a canvas at 30 000 points, which rasterizes in about 0.1 s; `raster/tests` keeps it under 1 s), so the same `ai_guess` may be published twice; both carry the same `round`, `team` and `seq`, and lane A's game-server judges `ai_guess` idempotently, so the second changes nothing.

Inspect dead letters: `XRANGE ai:dead - +` (or `XLEN ai:dead`).

Measuring a takeover: every `ai_guess published` line carries `deliveries` (1 normally, 2 or more when the entry was taken over) and `queueMs` (from `enqueuedAt` to the publish). So the delay a dead worker causes is the `queueMs` of the lines with `deliveries` ≥ 2.

Fault injection (P2-5b acceptance only): with `FAULT_CRASH_ROOM=<room>` a worker that gets a snapshot of that room logs `fault injection: exiting on this snapshot` and exits at once (`os._exit(1)`, before `XACK`), like a worker killed by that snapshot. The check runs before the round check, so an entry `XADD`ed by hand for a room that does not exist is enough. Unset (the default), it does nothing; never put it in a values file.

## Tests

`uv run pytest` (also `make test`): classifier (dummy model built in the test, plus the trained model when present: the fixture cat, a QuickDraw drawing never used in training, must be the top guess), the worker against `fakeredis` (valid `ai_guess` envelope with `team`, only the team's canvas up to the snapshot's `seq`, stale, empty and bad entries, compare and delete of the pending key on every path, a model error leaves the entry pending, the consumer group, recovery (`tests/test_recovery.py`: an abandoned entry is taken over only after the idle time, a poison snapshot reaches `ai:dead` after two attempts while another room keeps getting guesses, the run loop reclaims by itself, a single worker retries its own failed entry), publish within 1 s, heartbeat, Redis down at start then back, SIGTERM), probes and metrics names, config, and log lines checked against `contracts/`. `tests/test_real_redis.py` repeats the P1-3 acceptance on a real Redis and measures the P2-5b takeover with the production timing (a pod reads a snapshot and dies; the survivor answers after 3 s): database `TEST_REDIS_DB` (default 13) of `REDIS_URL`; it skips when no Redis answers and refuses to run on a non-empty database (R3).
