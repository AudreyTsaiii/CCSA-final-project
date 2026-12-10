# Architecture

## 1. Components

| Component | Kind | Replicas | Responsibility |
|---|---|---|---|
| `frontend` | Deployment | 2 | nginx serving the built static client |
| `game-server` | Deployment + HPA | 3–8 (ADR-009) | WebSocket connections, room logic, scoring, enqueue snapshots |
| `ai-inference` | Deployment + KEDA ScaledObject | 2–6 during play (0 allowed in `idle` profile); all active, one spare (ADR-008) | Consume snapshots, run the CNN, publish guesses |
| `redis` | StatefulSet + PVC | 1 | Live room state, stroke log, Pub/Sub, the `ai:snapshots` stream |
| `postgres` | StatefulSet + PVC | 1 | Players, rounds, scores, leaderboard |
| Ingress | Traefik (k3s built-in) | — | Single entry point, TLS, WebSocket upgrade, rate limiting middleware |

Production note: in a real deployment Redis and PostgreSQL would be managed cloud services (or HA via Sentinel / an operator). We run them in-cluster on purpose to demonstrate StatefulSet and PersistentVolume management. See `decisions.md` ADR-004.

## 2. Request flow

1. Browser loads static files from `frontend` through the Ingress.
2. Browser opens `wss://<host>/ws` → Ingress → any `game-server` pod, and sends `join` (room, name, playerId, `lastSeq` on reconnect).
3. A stroke from a player is appended to Redis (`room:{id}:strokes`) and published on channel `room:{id}`. Every game-server pod subscribed to that channel forwards it to its own connected players in that room.
4. Every snapshot interval (default 1000 ms, configurable `SNAPSHOT_INTERVAL_MS`) the pod that owns the room's timer tries `SET ai:pending:{room} 1 NX EX 5`. Only if it succeeds does it `XADD ai:snapshots` with `{room, round, seq, enqueuedAt}` (`contracts/ai-stream.schema.json`). This guarantees **at most one pending AI request per room**.
5. An `ai-inference` worker reads from consumer group `ai-workers`, loads the room's strokes from Redis, rasterizes them to 28×28, runs the ONNX model, then publishes the envelope `{"origin":"ai-inference/<pod>","msg":{"type":"ai_guess",...}}` on `room:{id}`, `XACK`s the entry and deletes `ai:pending:{room}`.
6. If the request's `seq` is older than the room's current stroke seq by more than `STALE_SEQ_THRESHOLD`, the worker still runs the latest strokes (it always reads fresh strokes), so stale requests never produce stale guesses.
7. When a guess's top-1 label equals the secret word, the game-server owning the room ends the round, writes scores to PostgreSQL, and publishes `round_end`.

### Room ownership (timer)
Exactly one pod drives each room's timer and snapshot loop. Ownership is a Redis lease: `SET room:{id}:owner <pod> NX PX 3000`, renewed every second. If the owner pod dies, another pod with players in that room acquires the lease within ~3 s. This is what makes game-server pods safely killable.

### Game rules (decided 2026-11-30, `docs/phase-0.5-design.md` §9)
Rooms of up to 8 players draw the shown word together for 60 s; the AI guesses. If its top guess matches, every connected player scores `10 + seconds left`; on timeout nobody scores. 5 s break, then the next round.

## 3. WebSocket protocol (JSON messages)

Summary only: the source of truth is `contracts/` (`ws-protocol.schema.json`, fixtures; see `contracts/README.md`). Limits, error and close codes and client reconnect rules are in `docs/phase-0.5-design.md` §2.

Client → server

| type | fields | notes |
|---|---|---|
| `join` | `proto`, `room`, `name`, `playerId`, `lastSeq?` | `lastSeq` present on reconnect → server replays strokes after it |
| `stroke` | `cid`, `points: [[x,y],...]`, `color`, `width` | coordinates normalized 0–1; `cid` deduplicates resends (D5) |
| `clear` | `cid` | clears canvas for everyone |
| `chat` | `text` | |
| `pong` | `t` | reply to `ping` |

Server → client

| type | fields |
|---|---|
| `state` | `room`, `you`, `round`, `word`, `phase`, `timeLeftMs`, `paused`, `players`, `strokes[]`, `seq` |
| `stroke` / `clear` | `seq`, `cid`, `by`, (`points`, `color`, `width`); echoed to the sender as its acknowledgement |
| `chat` / `players` | chat line; player list with scores |
| `ai_guess` | `round`, `seq`, `guesses: [{label, confidence}]` (top 3) |
| `ai_status` | `available: bool` — drives the "AI busy, timer paused" banner |
| `round_start` / `round_end` | `round`, `word`, `durationMs` / `reason`, `scores` |
| `ping` | `t`, every 2 s; clients treat 5 s of silence as a dead connection (D15) |
| `reconnect` | `reason` — sent before graceful shutdown |
| `error` | `code`, `message` |

Every stroke gets a monotonically increasing `seq` per room (`INCR room:{id}:seq`), never reset between rounds. Clients store the last seq they saw.

## 4. Redis key layout

Summary only: values shared by lanes A and B are defined in `contracts/ai-stream.schema.json`; the full table is `docs/phase-0.5-design.md` §3.

| Key | Type | Purpose |
|---|---|---|
| `room:{id}:state` | hash | `round`, `word`, `phase`, `deadlineMs`, `paused`, `pausedLeftMs` (B reads `round`) |
| `room:{id}:strokes` | list | stroke JSON objects for the current round |
| `room:{id}:seq` | string (counter) | last stroke seq |
| `room:{id}:players` | hash | playerId → name, score |
| `room:{id}:cids` | set | client stroke ids seen this round (dedup, D5) |
| `rooms:active` | sorted set | room id → last activity ms; source of `GET /internal/rooms` for KEDA (ADR-008) |
| `room:{id}:owner` | string (lease) | pod that drives the timer |
| `room:{id}` | Pub/Sub channel | fan-out of strokes, guesses, round events |
| `ai:snapshots` | stream | AI work queue, consumer group `ai-workers` |
| `ai:pending:{id}` | string, TTL 5 s | coalescing flag, one pending request per room |
| `ai:last_ok` | string, TTL 10 s | epoch ms, refreshed by every worker each second even when idle; AI available while < 5 s old |
| `ai:dead` | stream | dead-letter: snapshots delivered more than twice, with a `reason`, kept for inspection |

All room keys get a TTL (e.g. 2 h) refreshed on activity so abandoned rooms disappear.

## 5. AI model

- Training data: QuickDraw simplified drawings, a subset of **~50 categories** (keeps the model small and accuracy high). The category list **is** the game's word list (`services/ai-inference/categories.txt`).
- Model: small CNN (2–3 conv layers) on 28×28 grayscale input, trained offline in `services/ai-inference/training/`, exported to ONNX (target size < 5 MB).
- Inference: ONNX Runtime on CPU, target < 50 ms per snapshot.
- Startup: model loaded before `/readyz` returns 200; a `startupProbe` covers load time.

## 6. Degradation and defence in depth (AI)

1. **Prevent** — ≥ 2 AI replicas spread across zones, one spare replica above the load (N+1, ADR-008), resource limits, PDB `minAvailable: 1` (voluntary disruptions only). Snapshot size is capped (strokes per round, points per stroke). An entry delivered more than twice goes to `ai:dead` and is acknowledged, so a poison snapshot cannot crash every worker in turn.
2. **Recover fast** — unacknowledged stream entries are reclaimed by other workers (`XAUTOCLAIM` after 3 s), so one pod crashing costs players ~1 s.
3. **Degrade gracefully** — if `ai:last_ok` is older than 5 s (circuit open), game-servers broadcast `ai_status {available:false}`, **pause the round timer**, and keep drawing/chat working. When the circuit closes, the timer resumes and the AI guesses the latest canvas. Players never lose points because of an AI outage.

## 7. Kubernetes resources (Helm chart)

| Resource | For | Key settings |
|---|---|---|
| Namespace | `drawguess-dev`, `drawguess-prod` | one per environment |
| Deployment | frontend, game-server, ai-inference | probes, requests/limits, topology spread on zone (`nodeTaintsPolicy: Honor`, `matchLabelKeys: [pod-template-hash]`), uid 1000 with read-only root filesystem (`/tmp` writable), `preStop` sleep 5 s, `maxUnavailable: 0`; tolerate `not-ready` / `unreachable` for 15 s, not 300 s |
| StatefulSet + PVC | redis, postgres | `local-path` StorageClass (k3s default); pinned to the server node (node-local volumes, D13); Redis AOF + `noeviction`; PostgreSQL password Secret generated once and kept across upgrade/uninstall |
| Service | all components | ClusterIP; headless for StatefulSets |
| Ingress + Traefik Middleware | frontend `/`, game-server `/ws` | retry middleware and a `ServersTransport` with a 1 s dial timeout on both (D15); rate limit on `/ws` (per k3d node, D14); dev on any host, prod on `prod.localhost` |
| ConfigMap / Secret | app config / DB password | ConfigMap `drawguess-config` (`LOG_LEVEL`, `SNAPSHOT_INTERVAL_MS`, …) via `envFrom`; the chart also injects `PORT`, `VERSION`, `POD_NAME`, `COMPONENT`, `REDIS_URL` and libpq `PG*` (password from the generated Secret) |
| HPA | game-server | 3–8 replicas on CPU 60 %; scale-in window 60 s (dev) / 300 s (prod); no `replicas` in the chart's manifest, so `helm upgrade` / `helm rollback` keep the HPA's count; `make deploy` waits for `minReplicas` Ready (ADR-011); stretch: custom metric `ws_connections` via prometheus-adapter |
| KEDA ScaledObject | ai-inference | `templates/scaledobject.yaml`, rendered only when the cluster has KEDA (`make keda`; otherwise a fixed 2 replicas). One formula over two triggers (ADR-008): `max(canvases > 0 ? ceil(canvases / R) + 1 : 0, ceil(lag / 5))`, R = 32, where `canvases` = `activeCanvases` from `/internal/rooms` (2 per room in a match) and `lag` = the `redis-streams` lag on `ai:snapshots` / group `ai-workers` (not `pendingEntriesCount`); `fallback` 4 replicas when a trigger fails; `pollingInterval` 5 s; `minReplicaCount` 2 (`play`) or 0 (`idle`); `maxReplicaCount` 6; scale-down window 60 s (dev) / 300 s (prod). No `replicas` in the Deployment (ADR-011) |
| PodDisruptionBudget | game-server (`minAvailable: 2`), ai-inference (`minAvailable: 1`), frontend (`minAvailable: 1`) | `unhealthyPodEvictionPolicy: AlwaysAllow`; the chart fails to render a PDB that would block every eviction (ADR-009) |
| ServiceMonitor | game-server, ai-inference | scraped by Prometheus |
| PrometheusRule | alerts | see `goals.md` G5 |
| CoreDNS (k3s add-on, not in the chart) | cluster DNS for every Service name | 2 replicas, one per node; node-failure toleration 15 s; set by `scripts/coredns-ha.sh` (ADR-010, D16) |

## 8. Metrics (Prometheus names)

Histograms use the buckets `0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5` s (0.15 so G4's 150 ms target is a bucket boundary). Dashboard: `deploy/monitoring/dashboards/drawguess.json`.

| Metric | Type | Service |
|---|---|---|
| `drawguess_ws_connections` | gauge | game-server |
| `drawguess_rooms_active` | gauge | game-server; global count (from Redis), so every pod reports the same value: query with `max()`, never `sum()` |
| `drawguess_stroke_fanout_seconds` | histogram | game-server (receive → forwarded) |
| `drawguess_reconnects_total` | counter | game-server |
| `drawguess_rounds_interrupted_total` | counter | game-server (used to prove "0 dropped games") |
| `drawguess_ai_circuit_open` | gauge 0/1 | game-server |
| `drawguess_ai_inference_seconds` | histogram | ai-inference |
| `drawguess_ai_snapshots_processed_total` | counter | ai-inference |
| `drawguess_ai_queue_pending` | gauge | ai-inference; consumer-group **lag** of `ai:snapshots` (entries no worker has read yet, the same quantity KEDA's lag trigger reads; not the delivered-but-unacked count, D8); global, query with `max()` |
