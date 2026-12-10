# I4, I5 — Service runtime contract

Source: `docs/phase-0.5-design.md` §5–§6 and `AGENTS.md` §5. Every service image works inside the Helm chart (`deploy/helm/drawguess`) **unchanged**. Machine-checkable parts: `services.schema.json` (`/internal/rooms`, log line) and `metrics.json`.

## All services

| Item | Contract |
|---|---|
| Image | `services/<name>/Dockerfile`, multi-stage. `make build` tags it `drawguess/<name>:<short git sha>` (`<sha>-dirty-<hash>` when `services/` has uncommitted changes; `scripts/build.sh`); never `latest`. No secrets in the image (AGENTS.md §5). |
| User / filesystem | Numeric non-root **uid/gid 1000**, **read-only root filesystem**; only `/tmp` is writable. |
| Port | Listen on `PORT` (`8080`) on all interfaces. |
| `GET /healthz` | 200 while the process lives. Never checks dependencies. |
| `GET /readyz` | 200 only when dependencies are reachable (table below). game-server and ai-inference also stop being ready once SIGTERM arrives (as `services/stub` does: 503); the frontend is always ready. |
| `GET /metrics` | Prometheus text format (game-server, ai-inference; not the frontend). Names and types in `metrics.json`. Histograms use `metrics.json` `histogramBuckets`. No labels beyond what Prometheus adds; never `room`. |
| Shutdown | The chart's `preStop` sleeps 5 s, then SIGTERM; finish within 25 s (`terminationGracePeriodSeconds` 30). |
| Logs | One JSON object per line on stdout (`services.schema.json#/$defs/logLine`): `ts` (ISO 8601), `level` (`debug` `info` `warn` `error`), `msg`, `pod` (= `POD_NAME`), `component` (= `COMPONENT`), `version` (= `VERSION`), plus `room` where relevant. |
| CPU work | Never block the main event loop: probes would fail under load (P0-5). |
| Config | Only from the environment below; never hard-coded hosts or ports. Local runs use Redis on `127.0.0.1:16379` and PostgreSQL on `127.0.0.1:15432` (`make dev-deps`, R3). |

## Environment

The chart provides these; a new variable is added here first (contract change), then to the chart.

| Variable | Who | Value in the chart |
|---|---|---|
| `PORT` | all | `8080` |
| `VERSION` | all | image tag; shown in the UI for demo 4 (the frontend serves it as `GET /version.json` `{"version": "<tag>"}`; the page polls it every 10 s and after each reconnect) |
| `POD_NAME` | all | pod name (downward API), for logs and the Pub/Sub `origin` |
| `COMPONENT` | all | `frontend`, `game-server`, `ai-inference` |
| `LOG_LEVEL` | all | `info` (ConfigMap `drawguess-config`) |
| `REDIS_URL` | game-server, ai-inference | `redis://drawguess-redis:6379` |
| `PGHOST` `PGPORT` `PGDATABASE` `PGUSER` `PGPASSWORD` | game-server | libpq names, read natively by `pg`; password from the generated Secret |
| `SNAPSHOT_INTERVAL_MS` | game-server | `1000` (ConfigMap) |
| `MODEL_PATH` | ai-inference | `/app/model/model.onnx` (not in the chart yet: to be added) |
| `CATEGORIES_PATH` | ai-inference | path of `categories.txt` inside the image (optional; set by the Dockerfile, P1-5) |
| `ORT_INTRA_OP_THREADS` | ai-inference | `1` (optional, D12; ONNX Runtime threads per replica) |
| `FAULT_CRASH_ROOM` | ai-inference | **not set** (test only, P2-5b acceptance): a worker exits before `XACK` on a snapshot of this room, standing in for a snapshot that crashes it. Set for one test with `--set aiInference.env.FAULT_CRASH_ROOM=…`, never in a values file |

## Per service

| Service | `/readyz` needs | SIGTERM | Metrics |
|---|---|---|---|
| game-server | Redis and PostgreSQL reachable | stop accepting, send `reconnect` (with a `reason`, e.g. `{"type":"reconnect","reason":"server shutting down"}`) to every client, close them with `1012`, exit | `drawguess_ws_connections`, `drawguess_rooms_active`, `drawguess_stroke_fanout_seconds`, `drawguess_reconnects_total`, `drawguess_rounds_interrupted_total`, `drawguess_ai_circuit_open` |
| ai-inference | Redis reachable and model loaded | finish or release (do not `XACK`) the current entry, exit | `drawguess_ai_inference_seconds`, `drawguess_ai_snapshots_processed_total`, `drawguess_ai_queue_pending` |
| frontend | always 200 (served by nginx itself) | nginx default | none |

Frontend specifics: nginx (or similar) on 8080 as uid 1000 with a read-only root filesystem; temp, cache and pid paths under `/tmp`. The page connects to the same-origin `/ws`.

## I5 — `GET /internal/rooms` (game-server)

- Response: `{"activeRooms": <n>, "activeCanvases": <m>}` (`services.schema.json#/$defs/internalRooms`): `n` = rooms in `rooms:active` with activity in the last 60 s; `m` = 2 x the rooms playing a match (from `start` until back in the lobby; lobbies do not count; a room whose players all left mid-match drops out within 60 s). Global (from Redis), so every pod answers the same.
- Port 8080, not reachable from outside: the Ingress sends only `/ws` to game-server.
- Read by KEDA's `metrics-api` trigger for ai-inference (ADR-008, P2-6b): `activeCanvases` (team mode). Until the real game-server exists, `services/stub` serves it (P0.5-6) and `POST /fake?rooms=N` sets the value.
