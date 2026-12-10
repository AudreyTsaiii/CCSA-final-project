# Roadmap & Task List

Three people work in parallel **lanes**: **A** game-server, **B** AI + frontend, **C** platform. Roles, directory ownership and team rules: `docs/team-plan.md`.

How to pick work (people and agents): take the first unchecked task **in your lane** whose **Needs** are done. A dependency on another lane is satisfied by the fakes from Phase 0.5 (contracts, mock WebSocket server, fake AI, dummy model, stub image), not by waiting for the real component. Each task lists **acceptance criteria** that must be verified by actually running commands. Tick the box only when all criteria pass.

Cross-cutting items are tagged inside the tasks that own them:

- **R1–R7** host-environment risks, see `docs/host-environment.md`.
- **D1–D18** demo pitfalls: designs or defaults that would make a demo scenario fail or mismeasure.

| # | Pitfall | Demo | Owner tasks |
|---|---|---|---|
| D1 | PDB `minAvailable` = min replicas blocks drain; cordoned zone keeps pods `Pending` | 7 | P2-2, P2-7 |
| D2 | Per-IP `/ws` rate limit throttles k6 (one source IP) | 5 | P2-2, P3-3 |
| D3 | HPA scale-in waits 300 s by default | 5 | P2-6a |
| D4 | KEDA `pollingInterval` 30 s dominates cold start | 6 | P2-6b |
| D5 | Strokes drawn while disconnected are lost or duplicated | 2 | P1-4, P2-3 |
| D6 | A killed pod cannot count its own interrupted round | 4 | P2-4 |
| D7 | Default scrape/eval intervals make a < 60 s alert impossible | 9 | P3-1 |
| D8 | KEDA `pendingEntriesCount` counts only delivered-but-unacked entries (≤ number of workers), so it never sees a backlog; use the stream **lag** | 6, 5 | P2-6b |
| D9 | Pods on a dead node are evicted only after `tolerationSeconds` 300 s (default), so replacements start 5+ min late | 10 | P2-2 |
| D10 | A snapshot that crashes workers is reclaimed by the next worker and crashes it too (poison message cascade) | 3 | P1-2, P2-5b |
| D11 | All clients of dead pods reconnect at once and overload the survivors (thundering herd) | 2, 10 | P1-4 |
| D12 | ONNX Runtime uses every CPU core by default, so extra AI replicas add no throughput | 5, 6 | P1-3, P2-6b |
| D13 | `local-path` volumes are tied to one node: draining or losing the node that holds Redis/PostgreSQL leaves them `Pending` and stops the game | 7, 10 | P2-1, P3-4 |
| D14 | Behind k3d's load balancer Traefik sees one source IP per k3d node, not per player: a per-IP rate limit is really a shared limit of about nodes × average | 5 | P2-2, P1-2, P3-3 |
| D15 | For ~45 s after a node dies its pods stay in the endpoints, and k3d's load balancer still routes some connections through the dead node: new connections hang, and some open WebSockets go silent without a close event | 10, 2 | P2-2, P1-2, P1-4 |
| D16 | k3s runs one CoreDNS replica that stays on a dead node for the default 300 s: no pod can resolve a Service name meanwhile, so replacements never reach Redis/PostgreSQL and stay unready (open connections keep working) | 10, 7 | P0-2, P3-4 |
| D17 | Zone spread drifts: topology spread applies only when a pod is scheduled, and an HPA scale-in deletes pods without looking at zones (seen: 2-1-0 game-servers). A node failure then takes out more than its share of players | 10, 2 | P3-4 |
| D18 | The AI workers report the queue length, so during an AI outage `drawguess_ai_queue_pending` disappears: a stat panel reducing a range query with `lastNotNull` keeps showing the last value from before (a green 0), and `AIQueueBacklog` cannot fire (`AIUnavailable` covers that case) | 3, 9 | P3-1, P3-2 |

---

## Phase 0 — Repository foundation

- [x] **P0-1 Makefile & scripts skeleton** · Owner: C
  - Create `Makefile` with the targets listed in `AGENTS.md` §6; each calls a script in `scripts/`.
  - Acceptance: `make help` lists all targets; unimplemented targets exit non-zero with a clear "not implemented yet" message.
  - Done: stubs exit 2 and name the task that implements them. Also added `scripts/lib.sh` (root guard, `kc`/`hc` pinned to `k3d-drawguess`), `make preflight` / `preflight-measure` (checks for R1–R6, `docs/host-environment.md`), `make host-sysctl`, `.nvmrc` (Node 24).
  - Human note: on a new host run `make preflight` first; if inotify FAILs, run `make host-sysctl` (sudo).

- [x] **P0-2 Local cluster** · Owner: C
  - D16 (2026-12-08): `cluster-up` runs `scripts/coredns-ha.sh` (CoreDNS 2 replicas, one per node by k3s' own spread, node-failure toleration 15 s like D9); `make deploy` and demos 7 / 10 run it too (idempotent), in case k3s re-applies its add-on manifest. ADR-010.
  - `scripts/cluster-up.sh` creates the cluster from `deploy/k3d/cluster.yaml`.
  - Host safeguards (`docs/host-environment.md`):
    - R6: API server on `127.0.0.1:6550`; TLS on 8443, never host 80/443/6443.
    - R6: pin the k3s image in `cluster.yaml` to a version within ±1 minor of the documented kubectl (k3d's default k3s 1.35 vs kubectl 1.37 is out of skew policy).
    - R5: ingress on `127.0.0.1:8080` by default; `make cluster-up EXPOSE=1` binds `0.0.0.0` for the live demo.
    - R2: configure a registry mirror (pull-through cache) via k3d `registries`, so recreated clusters do not pull from Docker Hub again.
    - `cluster-up` runs `scripts/preflight.sh` first and aborts on FAIL.
  - Acceptance: `kubectl get nodes -L topology.kubernetes.io/zone` shows 1 server + 3 agents with zones `zone-a/b/c`; `make cluster-down` removes it; `ss -ltn` shows 6550 and 8080 bound to 127.0.0.1 only; a second `cluster-down` / `cluster-up` cycle pulls system images from the mirror, not from Docker Hub.
  - Done: k3s pinned to `v1.37.2-k3s1`; cache registry `k3d-drawguess-cache` (`registry:2.8.3`, `127.0.0.1:5005`, volume `drawguess-registry-cache`) is created by `cluster-up`, kept by `cluster-down`, removed by `make cache-down`. Measured: cycle 1 the cache received 407 MB from upstream; cycle 2 it received 241 KB while serving 132 blob requests (cache size unchanged at 190 MB). Cluster ready in ~45 s.
  - Human note: the Docker Hub quota shown by `preflight` did not drop in cycle 1 because `rancher/*` images are exempt from the anonymous limit; application base images (node, nginx, python, redis, postgres) do count, and the cache absorbs them too. `EXPOSE=1` was verified reachable from the LAN address and unreachable again after recreating without it.

- [x] **P0-3 CI** · Owner: C
  - GitHub Actions workflow: lint + unit tests for each service, and `helm lint` + `helm template` for the chart.
  - Acceptance: workflow passes on the default branch.
  - Done: `.github/workflows/ci.yml` runs `make lint` + `make test`, which discover service projects and the chart (`scripts/projects.sh`, convention in `AGENTS.md` §6). First green run: commit `d5edfc8` on `main`. With no services yet, CI covers shellcheck, the Makefile contract and `make help`; the service, Helm and dashboard branches were verified locally on a fixture copy (all pass; 10 injected faults each fail the run).
  - Human note: the setup-uv warning "No file matched … uv.lock" is expected until the first Python service commits `uv.lock`. `astral-sh/setup-uv` has no floating major tag, so it is pinned by commit SHA; bump it by hand.

- [x] **P0-4 Developer setup (Linux + Windows/WSL2)** · Owner: C
  - `make tools` installs the pinned toolchain; `.gitattributes` forces LF; preflight checks CRLF, RAM and WSL pitfalls; `docs/dev-setup.md`.
  - Acceptance: `make tools` on a fresh `$HOME` installs all 7 tools with checksums; a re-run skips them; preflight FAILs on an injected CRLF script.
  - Done: verified on Linux. Human note: the WSL2 steps are untested; the Windows teammate runs `make preflight` on first setup and reports anything it flags.

- [x] **P0-5 Stub service image** (`services/stub`) · Owner: C
  - Placeholder image with probes, §8 metric names, WebSocket echo, graceful shutdown and failure knobs (`READY_DELAY_MS`, `FAIL_READY`, `CRASH_AFTER_MS`, `/burn`), so chart, autoscaling, monitoring and demo work can start before the real services (see `services/stub/README.md`).
  - Acceptance: `make test` runs its unit tests; the image runs as non-root; on k3d it spreads across zones, drains WebSocket clients on pod delete, blocks a `FAIL_READY=1` rollout, crash-loops with `CRASH_AFTER_MS`, and scales an HPA with `/burn`.
  - Done: all verified on k3d (numbers in the stub README).

## Phase 0.5 — Contracts and fakes (all three, first 1–2 days)

Design (agreed 2026-11-30): `docs/phase-0.5-design.md`, the five interfaces I1–I5 between the lanes. After this phase nobody waits for another lane: every lane develops against the contracts and the fakes, then swaps in the real component. Tools under `tools/` follow the same lint/test convention as services; P0.5-2 adds `tools/*` to `scripts/projects.sh` discovery.

- [x] **P0.5-1 Contracts** (`contracts/`) · Owner: A (leads), with B and C
  - Machine-checkable versions of `docs/phase-0.5-design.md` §2–§6 (I1–I5):
    - `ws-protocol.schema.json`: every client→server and server→client message, including the stroke `cid` (D5);
    - `ai-stream.schema.json`: the `ai:snapshots` entry `{room, round, seq, enqueuedAt}` and the `ai_guess` payload;
    - `model.md`: the ONNX input/output contract (input name, shape `[N,1,28,28]` float32, normalization, output = 50 scores in `categories.txt` order);
    - `services.md`: per service, the env vars, port, `/healthz` `/readyz` `/metrics` behaviour and metric names. Start from what the chart already injects (P2-2): `PORT` (8080), `VERSION`, `POD_NAME`, `COMPONENT`, `LOG_LEVEL`, `SNAPSHOT_INTERVAL_MS`, `REDIS_URL`, and libpq's `PGHOST` `PGPORT` `PGDATABASE` `PGUSER` `PGPASSWORD`. Pods run as uid 1000 with a read-only root filesystem (only `/tmp` writable);
    - histogram buckets for `drawguess_stroke_fanout_seconds` and `drawguess_ai_inference_seconds`: `0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5`. 0.15 is a boundary so G4's "p99 < 150 ms" reads exactly; the stub and the dashboard already use these;
    - `fixtures/*.jsonl`: example sessions (join, strokes, reconnect with `lastSeq`, `ai_guess`, `ai_status`, `round_end`).
  - Rule: changing anything in `contracts/` needs the other two lanes' approval (`docs/team-plan.md`).
  - Acceptance: `make lint` validates every fixture against its schema and fails on an invalid one.
  - Done: `contracts/` is a Node project (`scripts/projects.sh` discovers it), so `make lint` runs `validate.mjs` (valid fixtures pass, every `fixtures/invalid/` line is rejected for the error it names, `fixtures/lenient/` pins the lenient-receiver rule, coverage of every message type, `metrics.json`) and `make test` proves it fails on broken fixtures and schemas. Open questions for B and C are in the PR.

- [x] **P0.5-2 Mock WebSocket server** (`tools/mock-ws/`) · Owner: B · Needs: P0.5-1
  - Small Node server that speaks the contract protocol: rooms, stroke broadcast with `seq`, `lastSeq` replay, a round timer, a fake `ai_guess` every few seconds, and an admin endpoint that sends `reconnect` to all clients (simulates a pod shutdown).
  - Used by: the frontend (P1-4) and k6 (P3-3) until the real game-server is ready.
  - Acceptance: two `wscat` clients in one room see each other's strokes; every message it sends validates against `ws-protocol.schema.json` in its unit tests.
  - Done (B, 2026-12-02; details in `tools/mock-ws/README.md`): Node 24 + `ws` + `ajv`, in memory. `npm start` serves `ws://127.0.0.1:8090/ws`. Rooms of 8, `seq` echo to the sender, `cid` dedupe, `lastSeq` replay (split into `state` + `stroke` messages above 16 KB), 60 s rounds / 5 s breaks, a fake `ai_guess` every 3 s once something is drawn (right with `P_CORRECT`, scores 10 + seconds left), `ping` every 2 s, the D14 limits and D10 cap, lenient receiver. Admin: `POST /admin/reconnect` (`reconnect` + close `1012`), `POST /admin/ai?available=false|true` (`ai_status`, timer pause, for the frontend banner), `POST /admin/guess?room=…`, `GET /admin/state`.
  - Verified: 14 tests (every message sent and received is checked against `ws-protocol.schema.json`, and the server records any violation); two clients against `node src/main.js` saw each other's stroke with `seq` 1 (with the project's `ws` client: fetching `wscat` with `npx` was not allowed in the agent session, so the `wscat` check is left to a human; the commands are in the README). `make test` passes with Node 24.
  - Revised (B, 2026-12-08) for team mode as revised by C (`docs/phase-0.5-design.md` §10; README there): lobby with `ready`, `team`, `start` by the host, roster and watchers, the whole team draws, a snapshot of each changed canvas every second from second 5, the earliest correct snapshot wins, back to the lobby after `match_end`, `POST /admin/start` for single-tab development. 22 tests.
  - Human note: this branch starts from lane A's P0.5-1 commit (`contracts/`), so merge A's contracts first.

- [x] **P0.5-3 Fake AI worker** (`tools/fake-ai/`) · Owner: A · Needs: P0.5-1
  - Reads `ai:snapshots` in group `ai-workers`, publishes a random `ai_guess` (the secret word with probability `P_CORRECT`), `XACK`s, clears `ai:pending:{room}`, refreshes `ai:last_ok`. Modes via env: `ok`, `slow` (delay), `down` (stops refreshing `ai:last_ok`).
  - Used by: game-server development (P1-2, P2-5a) until the real worker is ready.
  - Acceptance: an enqueued snapshot produces a valid `ai_guess` within 1 s; in `down` mode `ai:last_ok` expires.
  - Done (details in `tools/fake-ai/README.md`): Node 24 + ioredis; `startFakeAi()` for in-process use (`setMode` at runtime) and a CLI (`MODE`, `P_CORRECT`, `AI_DELAY_MS`, `POD_NAME`, `KEY_PREFIX`). `down` stops the heartbeat and reading, like a dead worker; entries read just as it goes down stay pending and are answered after recovery. Every published envelope is validated against `contracts/`.
  - Verified against local Redis 8.10.3 (`make dev-deps`), 28 tests × 4 runs: enqueue → valid `ai_guess` in 3.0–3.6 ms; in `down` mode `ai:last_ok` was gone 10.0 s after switching, nothing was published while down, and the waiting snapshot was answered after recovery. Also verified: the group is recreated after Redis loses it; killing the reader connection while it is blocked (`CLIENT KILL`) does not stop it answering, and an entry whose reply was lost is re-read, after a reconnect and after a timed-out read without a disconnect (mutation checks confirmed both tests fail without the re-read); SIGTERM with Redis stopped exits 0 within 20 ms.
  - Human notes:
    - CI has no Redis, so CI runs only the unit tests; the integration tests (`REQUIRE_REDIS=1 npm test` with `REDIS_URL`) must be run locally. A Redis service in CI would also help P1-2 / P1-3 (lane C's call).
    - Run `make dev-deps` again after WSL restarts: the dev containers do not come back on their own.
    - `make test` failed once on the development laptop (WSL) right after the Redis stop/start check and was not reproduced in 18 later runs; the failing project was not captured. If it happens again, keep the full output.

- [x] **P0.5-4 Dummy ONNX model** · Owner: B · Needs: P0.5-1
  - Script that writes a random-weight `model.onnx` satisfying `contracts/model.md`.
  - Used by: the AI worker (P1-3) until training (P1-1) produces the real model. The real model must pass the same contract test.
  - Acceptance: ONNX Runtime loads it and returns 50 scores for a 28×28 input.
  - Done (B, 2026-12-01): `services/ai-inference/training/` (uv project): `dummy_model.py` writes a Flatten → Gemm model (157 KB, opset 17, IR 9) with the `categories` metadata; `model_contract.py` is the I3 contract test (`check_model`), which the trained model (P1-1) must also pass (`MODEL_PATH=… uv run pytest`). Verified: ONNX Runtime 1.32 loads it and returns `[1, 50]`; 4 tests pass, 2 of them negative cases (wrong input name, category mismatch).
    - `contracts/model.md` itself comes from P0.5-1 (lane A). `check_model` is stricter than its contract test: it also requires ONNX opset 17 / IR ≤ 9 (loads on ONNX Runtime ≥ 1.15) and the metadata property `categories` equal to `categories.txt`, so the worker (P1-3) can refuse a model trained on another word list. Proposed for `model.md` in review.

- [x] **P0.5-5 Local dev dependencies** (`make dev-deps`) · Owner: C · Needs: —
  - Redis 8 on `127.0.0.1:16379` and PostgreSQL 18 on `127.0.0.1:15432` (R3), the same images as the chart; `make dev-env` prints the matching `REDIS_URL` / `PG*` exports; `make dev-deps-down` removes them with their data.
  - Acceptance: after `make dev-deps`, Redis answers `PING` and PostgreSQL accepts the printed credentials on those ports; the host's own 6379/5432 are untouched; `make dev-deps-down` removes only these containers and volumes.
  - Done: compose project `drawguess-dev-deps` (`deploy/dev/docker-compose.deps.yml`, same images as the chart). Verified: both ports bound to 127.0.0.1 only; `+PONG`; `psql` with the `make dev-env` credentials connected to PostgreSQL 18.7; the host's 6379/5432 still answered; a second `make dev-deps` was a no-op; `dev-deps-down` left 0 containers / 0 volumes of the project and touched nothing else.

- [x] **P0.5-6 Stub: I5 room count** · Owner: C · Needs: P0-5
  - `GET /internal/rooms` → `{"activeRooms": n}` (connections / 4 with `FAKE_METRICS`); `POST /fake?rooms=N` overrides it and the `drawguess_rooms_active` gauge, so KEDA's rooms trigger (P2-6b) can be tested before the real game-server.
  - Team mode (2026-12-08, ADR-008 update): also `activeCanvases` = 2 × n (the stub has no lobby), `POST /fake?canvases=N|auto` overrides it alone; 15 stub tests.
  - Acceptance: unit tests cover both; through the chart, `GET http://drawguess-game-server/internal/rooms` answers inside the cluster; the Ingress does not route `/internal` to the game-server.
  - Done: 13 stub tests pass. In the cluster: `{"activeRooms":0}`; through the Ingress the frontend answers 404.
    - Each stub pod keeps its own fake values, so `scripts/stub-fake.sh <component> '<query>'` POSTs `/fake` to **every** pod. After `rooms=40`, all 6 in-cluster requests returned 40. Use it for KEDA (P2-6b) and alert (P3-2) tests.

- Cancelled: per-user cluster names/ports. Everyone develops on their own machine, so there is no shared Docker daemon (`docs/team-plan.md`).

## Phase 1 — MVP gameplay (Docker Compose)

Every service project follows the lint/test convention in `AGENTS.md` §6 (npm `lint` + `test` scripts, or uv + ruff + pytest), so `make lint`, `make test` and CI pick it up automatically. Each service's tests include **contract tests**: its inputs and outputs validate against `contracts/`.

- [x] **P1-1 AI model training** (`services/ai-inference/training/`) · Owner: B · Needs: P0.5-1
  - Download QuickDraw simplified data for the categories in `categories.txt` (~50), train a small CNN on 28×28 rasters, export `model.onnx`.
  - Acceptance: top-1 validation accuracy ≥ 80 %; ONNX file < 5 MB; passes the `contracts/model.md` test; a script prints predictions for 5 sample drawings. The model file is published as a release asset or stored via Git LFS — not as a plain git blob.
  - Progress (B, 2026-12-02):
    - `services/ai-inference/raster/` (`drawguess_raster.rasterize`): the shared strokes → 28×28 function (bounding box fitted into 24×24 keeping the aspect ratio, stroke width scaled and clamped to 1.5–3 px, anti-aliased). The worker (P1-3) must use it too.
    - `training/download.py`: first 12 000 `recognized` drawings per category from QuickDraw *simplified*, rasterized with that function (449 MB, < 1 min). `train.py`: PyTorch ResNet-style CNN after Escgot/Sketch-Classifier (722 k parameters), split 80/10/10 per category, export with opset 17. PyTorch is in the optional `train` dependency group, so CI never installs it.
    - Result (RTX 3080, 30 epochs × 23 s): **test top-1 95.5 %, top-3 99.2 %** (ONNX Runtime on the exported model), **2.89 MB**, 0.83 ms per drawing on one CPU thread; passes `check_model`. Hardest classes: moon 0.83, pizza 0.86, dog 0.88, bird 0.88, cat 0.91. `predict.py` prints 5 test drawings with their top 3 (all correct).
    - Done (2026-12-10): `model.onnx` is the `model-v1` release asset of this repo, https://github.com/hokusai0603/CCSA-final-project/releases/download/model-v1/model.onnx , sha256 `16d86f5ac0d7ab95f070acca1c937d842bbed1f4e2b9bbca2c337d324b9e2bb0` (downloaded and checked); the ai-inference image takes it from there (P1-5).
    - Human note: accuracy is on QuickDraw test drawings. Drawings made in the game (several players, a mouse) may score lower; check at IC1.

- [x] **P1-2 Game server core** · Owner: A · Needs: P0.5-1, P0.5-3
  - WebSocket server implementing the protocol in `architecture.md` §3; rooms, strokes with `seq`, round timer, scoring; Redis keys per §4.
  - R3: default local config uses Redis `16379` / PostgreSQL `15432` (never 6379/5432); test helpers use a unique key prefix and refuse to run against a non-empty Redis/database they did not create.
  - Demo pitfall (D10): cap strokes per round and points per stroke (reject beyond the cap), so no snapshot can grow without bound and crash the AI.
  - Lesson from the stub (P0-5): keep CPU-heavy work off the event loop, or probes fail under load.
  - Demo pitfall (D14): rate-limit **per connection** (strokes and chat per second, oversized messages) in the server; Traefik cannot tell players apart on k3d.
  - Demo pitfall (D15): send an application-level heartbeat (e.g. `{"type":"ping"}` every 2 s, part of the contract) so clients can detect a dead path; a dead node does not always close the socket.
  - Acceptance: unit tests for room logic and protocol validation; contract tests pass; two `wscat` clients in one room see each other's strokes.
  - Done (details in `services/game-server/README.md`): Node 24 + TypeScript run directly (type stripping, `tsc --noEmit` in lint), `ws`, `ioredis`, `pg`, `prom-client`. Built on Redis Pub/Sub and a per-room lease from the start; stroke/clear (cid dedupe, 2000 cap, `seq`, list append, publish) and round transitions are single Lua scripts (compare-and-set), so P2-3 is mostly verification. Scores also go to PostgreSQL (`round_scores`, asynchronous). Minimal SIGTERM (reconnect + 1012); the rest is P2-4. Provisional answers to the P0.5-1 open questions are listed in the README.
  - Verified against local Redis 8.10.3 + PostgreSQL 18.7: 36 tests (11 unit/contract tests also run in CI; 25 integration tests need `REDIS_URL`); after every test, every frame a test client received is checked against `contracts/` and 16 KB, and what the server writes to Redis against `ai-stream.schema.json`. Two clients see each other's strokes (also via the real entry point `node src/main.ts`); with the fake AI (`P_CORRECT=1`) the guess ends the round and both players score 10 + seconds left; the image runs as uid 1000 with a read-only root filesystem.
  - Human notes: CI has no Redis, so CI runs only the unit and contract tests; run the integration tests locally (`REQUIRE_REDIS=1 npm test`). The image carries copies of `contracts/*.json` and `categories.txt` (build context is the service folder); `npm run lint` fails when they drift.

- [x] **P1-3 AI worker** · Owner: B · Needs: P0.5-1, P0.5-4
  - Consumer group on `ai:snapshots`, rasterize strokes, ONNX inference, publish `ai_guess`, `XACK`, clear `ai:pending:{room}`, refresh `ai:last_ok`.
  - R3: same port and test-isolation rules as P1-2.
  - Demo pitfall (D12): create the ONNX Runtime session with `intra_op_num_threads=1` (configurable), so each replica uses one core and throughput grows with replicas.
  - Acceptance: with a fake stroke list for "cat" in Redis and an enqueued snapshot, an `ai_guess` containing `cat` in the top 3 is published within 1 s (with the real model; with the dummy model: a valid `ai_guess` within 1 s).
  - Done (B, 2026-12-03): implemented in `services/ai-inference/worker/` (README there), for **team mode** (proto 2 proposal, `docs/phase-0.5-design.md` §10: entries carry `team`, keys `room:{id}:strokes:{team}` and `ai:pending:{id}:{team}`, only strokes with a `seq` below the submission's are rasterized). Python 3.12, `redis.asyncio`, ONNX Runtime with `intra_op_num_threads=1` (`ORT_INTRA_OP_THREADS`), inference in one worker thread, probes and metrics on `PORT`, JSON logs, SIGTERM finishes the entry in hand. A stale entry is also `DEL ai:pending:{id}` (not only `XACK`), so the next round is not blocked for 5 s. 16 tests pass: against `fakeredis` with the trained model, a real QuickDraw cat never used in training is the top guess (99.8 %) and the envelope (valid against `aiGuessEnvelope`) arrives well within 1 s; rasterize + model takes 1.1 ms. Run as a process with the trained model: model loads, `/healthz` 200, `/readyz` 503 without Redis, retries, SIGTERM exits 0.
  - Acceptance on a real Redis (B, 2026-12-03): `tests/test_real_redis.py` against a Redis 8 built from source on `127.0.0.1:16379` (the host has no Docker access for this user, `make dev-deps` is equivalent), database 13, with the trained model (`MODEL_PATH=…/data/runs/20261202-144457/model.onnx`): `cat` first with 99.77 %, `ai_guess` 4.0 ms after `XADD`, envelope valid, `ai:pending:{id}:a` deleted and nothing pending. The first run showed that the guess can arrive before the worker's `XACK` and `DEL` (it publishes first, as I2 §3 says); the test now waits up to 1 s for them. `contracts/services.md` gained two optional ai-inference variables (`CATEGORIES_PATH`, `ORT_INTRA_OP_THREADS`).
  - Revised (B, 2026-12-08) for team mode as revised by C (`docs/phase-0.5-design.md` §10: snapshots every second, `seq` = the canvas' last change): strokes with `seq <=` the entry's are rasterized; a canvas emptied by a later `clear` is `XACK`ed without a guess; `ai:pending:{id}:{team}` holds the entry's `seq` and is deleted only while it still does (compare and delete, a Lua script), on every path. 25 tests pass with the trained model (`fakeredis[lua]` for the script). Rerun on the real Redis (B, 2026-12-08): `cat` first with 99.77 %, `ai_guess` 14.9 ms after `XADD`.

- [x] **P1-4 Frontend** · Owner: B · Needs: P0.5-1, P0.5-2
  - Canvas drawing (mouse + touch), join by URL `?room=`, live strokes, AI guesses panel, timer, scores, banner for `ai_status`. Develop against the mock WebSocket server; switch to the real game-server at IC1.
  - Demo pitfall (D5, "0 lost strokes"): `lastSeq` replay only restores strokes the server already has. Strokes the player draws **while disconnected** must be queued in the client and resent after reconnect, each with a client stroke id `cid` so the server can drop duplicates (P2-3).
  - Demo pitfall (D11): reconnect with exponential backoff plus random jitter (e.g. 250 ms base, ×2, cap 5 s, ±50 %), so the clients of a dead pod do not all hit the survivors in the same instant.
  - Demo pitfall (D15): treat ~5 s without any server message (heartbeat) as a dead connection and reconnect; give each connection attempt a ~3 s timeout. On k3d, 2 of 9 open sockets stayed silently open for 77 s after a node stop.
  - Acceptance: two browsers draw together; AI guesses appear; correct guess ends the round; after the mock's `reconnect`, strokes drawn while disconnected appear once.
  - Done (B, 2026-12-03; details in `services/frontend/README.md`): TypeScript + Vite, no framework, **team mode (proto 2, `docs/phase-0.5-design.md` §10, still a proposal)**. Pointer Events canvas, strokes chunked at 50 ms / 256 points, outbox with `cid` resent after every reconnect (D5), full own-canvas replay on reconnect, backoff 250 ms ×2 cap 5 s ±50 % (D11), 5 s heartbeat and 3 s connect timeout (D15), scoreboard with match dots, relay strip, Pass / Submit, AI result, players by team, chat, `ai_status` banner. `npm run dev` proxies `/ws` to the mock on 8090.
  - Verified: 24 tests (18 unit, 6 integration against `tools/mock-ws` in-process: teammates share a hidden canvas, relay with pass and submit, wrong and right answers, the right one winning the round, strokes drawn during a forced `reconnect` appear exactly once, heartbeat finds a silently dead socket, clear missed while away, connect timeout with backoff); every client message type validates against the schema. In headless Chrome with four players (two per team): round 1 won by team A after a forced right answer, round 2 relay of two with pass, a wrong answer and the 3 s resubmit wait, team B never received team A's strokes, AI outage banner and paused timer. `npm run build` passes.
  - Revised (B, 2026-12-08) for team mode as revised by C (`docs/phase-0.5-design.md` §10), with `tools/mock-ws` (22 tests): lobby (Ready, Switch team, Start match for the host), the whole team draws, live AI guesses every second with a countdown until the AI starts, a watcher screen, 4001 (another tab) stops reconnecting, the outbox resent at most 20 per second after a reconnect (lane A measured `rate_limited` and a 1008 close after a 13 s outage on k3d). 27 tests (17 unit, 10 integration against the mock). In headless Chrome with four players and a watcher: lobby, ready, host start, two players of team A drawing together, live guesses on both teams, the watcher screen, the AI outage banner, a round won by team A.
  - Human notes: switch from the mock to the real game-server at IC1 (lane A's `p2-proto2` branch already speaks this protocol).

- [ ] **P1-5 Docker images & Compose** · Owner: C (compose, review) · each service owner writes their Dockerfile · Needs: P0-5
  - Multi-stage, non-root Dockerfiles for all three services; `docker-compose.yml` with Redis + PostgreSQL. Start the compose file with stub images; swap in each real image as it lands.
  - R3: Compose serves the game on **8081** (so it can run next to k3d on 8080) and does not publish Redis/PostgreSQL, or publishes them only as `127.0.0.1:16379` / `127.0.0.1:15432`.
  - Acceptance: `docker compose up` gives a fully playable game at `http://localhost:8081`; `docker run --rm <image> id -u` is not 0 for every image.
  - B (2026-12-08): `services/frontend/Dockerfile` (Vite build → nginx, `nginx.conf`) and `services/ai-inference/Dockerfile` (uv venv + `model.onnx` from the `model-v1` release, sha256-checked). Checked without Docker: `npm run build`, and the worker's `uv sync --locked --no-dev --no-editable` run from the venv alone (model loaded, `/healthz` 200, `/readyz` 503 without Redis). **Not yet built as images** (no Docker access on B's host); the chart still uses the stub image for both (C switches it).
  - C (2026-12-08, after PR #3): `MODEL_URL` points at this repo's `model-v1` release (same sha256). `make build` at 22fa618 built all four images, each running as uid 1000 (ai-inference 304 MB, game-server 179 MB, frontend 68.5 MB, stub 172 MB); the chart's defaults are now the three real images (IC2 below). Compose (`docker-compose.yml`) is still to do, so the task stays open.

**IC1 — integration checkpoint:** Compose runs the real game-server, AI worker and frontend; a full round can be played. Not blocking: lanes keep using fakes for parts that are not real yet.

## Phase 2 — Kubernetes

- [x] **P2-1 Helm chart: stateful services** · Owner: C · Needs: —
  - Redis and PostgreSQL StatefulSets with PVCs, headless Services, Secret for the DB password.
  - Acceptance: delete the postgres pod; after it restarts, previously written scores are still there.
  - Done (details in `deploy/helm/drawguess/README.md`):
    - Redis 8.10.3 with AOF and `noeviction` (≥ 7 for D8); PostgreSQL 18.7 with a `pg_ctl -m fast` preStop; both non-root with read-only root filesystems.
    - The generated password survives `helm upgrade` (`lookup`) and `helm uninstall` (`resource-policy: keep`), so a reinstall matches the data kept on the PVC.
    - D13: both pods are pinned to the server node.
  - Verified on k3d, `drawguess-dev`:
    - Scores written through the Service with the Secret's password, the pod deleted (clean shutdown in 1.1 s, Ready again 3.0 s later): 3 rows / sum 60 still there.
    - The same for a Redis key and an `ai:snapshots` entry.
    - The password is unchanged after `helm upgrade` and after uninstall + reinstall, with the data intact.
    - `drawguess-prod` installs alongside with its own password and larger PVCs.
  - Human note: `helm uninstall --wait` returns while the pods are still `Terminating` (and still shown Ready). Before reinstalling, `kubectl wait --for=delete pod -l app.kubernetes.io/instance=drawguess`; otherwise the first commands can hit the old, stopping pod.

- [x] **P2-2 Helm chart: app services** · Owner: C · Needs: P0-5 (stub image), P2-1
  - Deployments, Services, Ingress (`/` → frontend, `/ws` → game-server), ConfigMap, probes, requests/limits, topology spread, non-root securityContext, `values-dev.yaml` / `values-prod.yaml`. Start with the stub image for every component; switch per component as real images land.
  - Demo pitfall (D1, demo 7): topology spread constraints set `nodeTaintsPolicy: Honor`. Otherwise a cordoned node's zone still counts as a domain with 0 pods, and with `DoNotSchedule` the evicted pod stays `Pending`.
  - Demo pitfall (D2, demo 5): the `/ws` rate limit is a values setting (`ingress.rateLimit`), so the load test can raise it (P3-3).
  - Demo pitfall (D9, demo 10): game-server and ai-inference tolerate `node.kubernetes.io/not-ready` and `node.kubernetes.io/unreachable` for **15 s** (values setting), not the default 300 s, so pods on a dead node are replaced in about a minute.
  - Lessons from the stub on k3d (P0-5):
    - A Node service that blocks its event loop under load (synchronous CPU work) fails its probes: pods turn unready (503 at the Ingress) and liveness restarts them. Keep CPU work off the main thread. Give liveness `timeoutSeconds` ≥ 2 and `failureThreshold` ≥ 3, so load alone does not restart pods.
    - Traefik starts routing to a newly Ready pod a few seconds after `rollout status` returns. Count that lag in G2's "pod Ready" vs "players back" numbers.
  - Acceptance: `make build deploy ENV=dev` on a fresh cluster → all pods Ready; through the Ingress `/` reaches the frontend and `/ws` the game-server; pods of each Deployment are spread across ≥ 2 zones. (Under the parallel plan the components are still stubs; "game playable through the Ingress" is checked at IC2 with the real images.)
  - Done (details in `deploy/helm/drawguess/README.md`):
    - `make build` / `make deploy ENV=…`; one image tag for all components, computed from `services/` so chart-only edits keep it. Deploy checks every `drawguess/*` image exists and re-imports any missing from the nodes.
    - Deployments with the shared ConfigMap, `REDIS_URL` / `PG*` injection, probes, `preStop` sleep 5 s, D9 tolerations 15 s, and zone spread with `nodeTaintsPolicy: Honor` plus `matchLabelKeys: [pod-template-hash]`.
    - Two Ingresses (`/`, `/ws`) with a Traefik retry middleware and a 1 s dial timeout (D15), plus the `/ws` rate limit (D2/D14). Prod uses host `prod.localhost`, so dev and prod coexist.
  - Verified on k3d (stub images):
    - Fresh `make cluster-up build deploy ENV=dev` in 50 s, all pods Ready, no app pod on the server node; game-server in 3 zones, the others in 2.
    - `/` → frontend, `/ws` → game-server (12/12 sessions).
    - Drain of zone-a: done in 3 s, nothing Pending (D1).
    - Node stop: NotReady after ~45 s, replacements Ready at ~62 s (D9; the default would be ~340 s).
    - Rolling update under load: 243,762 HTTP requests and 2,692 new WebSocket sessions, **0 failures** (before `preStop`: 70 WebSocket 503s).
    - Node stop with the D15 fixes: 28 of 30 new sessions succeeded (2 timed out because k3d's LB still routed through the dead node).
  - Human notes:
    - Never `kubectl edit/patch` a Helm-managed object: `helm upgrade` does not revert the drift if the chart did not change. Delete the object and `make deploy`.
    - Kubernetes does not move pods back after a drain or a node returns; rebalance with `kubectl rollout restart` before the next demo.

- [x] **P2-3 Multi-replica correctness** · Owner: A · Needs: P1-2
  - Redis Pub/Sub fan-out between pods; room owner lease (§2); reconnect with `lastSeq` replay.
  - Demo pitfall (D5): the server drops strokes whose `cid` it has already seen in the room (e.g. a Redis set with the room TTL); `cid` is already in `contracts/ws-protocol.schema.json`.
  - Acceptance: with 3 game-server replicas, players forced onto different pods see each other's strokes; deleting the room-owner pod hands the timer to another pod within 3 s; strokes drawn during a forced disconnect appear **exactly once** for every player.
  - Done (details in `services/game-server/README.md`): owner lease 2 s, renewed every 250 ms by each pod with a player in the room. Checked on k3d (3 replicas of the real image at commit 6e155f5, the fake AI on the host through a port-forward to Redis) with `services/game-server/scripts/drill.ts` (simulated proto-2 players; its checks are listed in the README), 3 runs of 100 s: 12 players in 3 rooms, each room's players spread over the 3 pods (one port-forward per pod; a player whose pod is gone moves to the Ingress), every player cutting its own socket about every 25 s right after sending a stroke, and drawing into its outbox for 1.5 s. Per run: 1,634–1,774 strokes confirmed; 103–161 drawn while disconnected, 67–126 of them confirmed later (the rest belonged to rounds that ended meanwhile, or were not resent yet when the drill stopped); up to 15–29 resent although the server already had them (dropped by the `cid` check); **0 duplicates, 0 missing, 0 lost** over 106–111 per-player canvases checked at round ends. The owner pod of one room killed with SIGKILL (`crictl stop -t 0`) 35 s in: the timer was taken over **2.03–2.07 s** after the dead owner's last renewal (`gapMs` in the new owner's log); the interrupted count did not change. (`kubectl delete --force` sends SIGTERM first: it measures the graceful path.) An earlier round of 3 runs had one failure, a false report of the drill itself (a player still disconnected when it stopped), fixed before these runs.
  - Human note: on WSL, the VM shuts down when no WSL process runs for a while; the k3d containers then restart with new IPs and the agents crash-loop ("failed to find interface with specified node ip"). Keep a WSL process running (e.g. `wsl -- sleep 14400`) during cluster work, or `make cluster-down cluster-up` after it happened.

- [x] **P2-4 Graceful shutdown** · Owner: A · Needs: P1-2
  - SIGTERM handling per `AGENTS.md` rule 3; `terminationGracePeriodSeconds: 30`; `maxUnavailable: 0`. The chart already adds a `preStop` sleep of 5 s (P2-2), so by the time SIGTERM arrives Traefik has stopped sending new connections; the server then sends `reconnect` to its clients and finishes in-flight work within the remaining ~25 s.
  - Demo pitfall (D6): a pod cannot count its own death, and its counter disappears with it. `drawguess_rounds_interrupted_total` must be incremented by a **surviving** pod: e.g. the pod that takes over a room's owner lease and finds the timer stalled longer than lease timeout + 2 s, or the round state lost. Demo 4 also checks it from the client side: every `round_start` seen by the probe client has a matching `round_end`.
  - Acceptance: demo scenario 4 passes — rolling update during play leaves `drawguess_rounds_interrupted_total` unchanged; **negative test**: scaling game-server to 0 for 10 s mid-round increases it (proves the metric can see an interruption).
  - Done (details in `services/game-server/README.md`): the pod that takes a lease over counts the round (in the lease script) when it is a drawing round, not paused, and the last owner renewed more than 4 s ago; once per round; also a join to an abandoned match. Total in Redis `stats:rounds_interrupted` (what tests and demo 4 should compare); the counting pod's `drawguess_rounds_interrupted_total` is held back until its first scrape, so Prometheus sees the new series at 0 first. SIGTERM: `reconnect` to every client, leases given up keeping the owner's beat, ticks / judgements / accepted messages finished, close 1012, score writes flushed; every step bounded.
  - Checked on k3d with the drill (fake AI with `P_CORRECT=0`, so rounds run their 35 s), every drill report passing: `helm upgrade` to a new image tag (1 run) and `kubectl rollout restart` (2 runs) 40 s into play, 16 players in 4 rooms through the Ingress: interrupted count **unchanged**; 18–19 outages per run, each a `reconnect` message then close 1012, back to a `state` within 0.45 s; 0 duplicate / missing / lost among 5,340–5,400 strokes; takeovers at most 459 ms after the last renewal (rollout runs). Old pods' logs (these and earlier runs) show `shutdown complete` 5–32 ms after SIGTERM. **Negative** (2 runs, 12 players in 3 rooms): scaled to 0 15 s after the drill started (about 14 s into the first round), back to 3 10 s after the last pod was gone (all ready 16–17 s after the scale-down): count **+3** in each run (the 3 rooms, counted by the pods that took them over); those pods' metric read 0 at the first scrape, then their counts (3; 2 + 1). The pods were back before the rounds' deadlines, so the rounds still ended on time (one player in the first run came back only after its round ended and learnt it from the state): the drill's client checks passed as well, so the Redis count is what demo 4 should compare. Prometheus was not installed for these runs. The P2-4 runs used the drill before its last changes (round-end check for players disconnected when it stops; review fixes that only make it stricter about error and close codes, which these reports pass: only `not_drawing` errors, closes 1006 / 1012). The P2-3 runs used it before the review fixes too. Drill reports and harness output are kept by lane A, not committed.
  - Human notes: (1) a round owned by a pod that has just started can end up to ~3 s after its deadline (it waits to see the AI heartbeat first, P2-5a); seen once, in an earlier rollout run (38.0 s for a 35 s round). (2) After a long outage a client must resend its outbox paced (the drill: 20 per second): in an earlier negative run, before the drill paced its resend, a burst over 30 strokes/s was rate-limited and 11 connections were closed with 1008. Check the frontend's outbox (P1-4). (3) A beat kept by a shutdown lasts as long as the room: after a scale to 0, a room left in a drawing round counts when someone comes back, even much later, so use new rooms for demo 4 after the negative test.

- [x] **P2-5a AI degradation: game-server side** · Owner: A · Needs: P1-2, P0.5-3
  - Circuit breaker on `ai:last_ok`, timer pause, `ai_status` messages. Develop against the fake AI's `down` mode.
  - Acceptance: with the fake AI in `down` mode, `ai_status {available:false}` is broadcast within 6 s, the timer pauses, drawing and chat keep working; when it recovers, the timer resumes.
  - Done (details in `services/game-server/README.md`): every pod reads `ai:last_ok` and its TTL every 100 ms; the circuit opens when the value has not changed for 5 s. The room owner pauses and resumes the room with one Lua script each, which also publishes `ai_status` (once per change, whichever pod owns the room). Both the round and the break pause. No points are lost: the frozen time counts from when the AI was last seen alive, and a timeout waits until a heartbeat was seen after the deadline. On resume the latest canvas goes to the AI again, with at least 2 s left.
  - Demo pitfall: the WSL wall clock jumps (measured: back ~1.3 s twice in 60 s), which made the circuit close and reopen right after it opened. Heartbeat ages use the monotonic clock; the same applies to any timing in P2-3 / P2-4.
  - Verified against local Redis 8.10.3: 41 tests (12 unit, 29 integration), the P2-5a tests 8 times and the full suite 3 times in a row. With the fake AI, `ai_status false` came within 6 s of switching to `down` (asserted every run); a joiner saw the timer frozen past the old deadline; strokes and chat kept flowing; no snapshots were queued; after recovery the AI guessed the latest canvas and the round ran out only after the frozen time. Each fix was broken on purpose once, and a test failed every time.

- [ ] **P2-5b AI degradation: worker side** · Owner: B · Needs: P1-3
  - `XAUTOCLAIM` of entries idle > 3 s.
  - Demo pitfall (D10): before processing a claimed entry, check its delivery count (`XPENDING`). Past 2 deliveries, move it to the `ai:dead` stream and `XACK` it, so one bad snapshot cannot take down every worker in turn. Set a memory limit so a bad input kills one pod, not the node.
  - Acceptance: demo scenario 3 passes (with P2-5a); killing one of two AI pods mid-round delays guesses by ≤ 3 s; an injected snapshot that crashes the worker ends up in `ai:dead` after 2 attempts while other rooms keep getting guesses.
  - Status (B, 2026-12-03; not ticked: the acceptance needs the cluster): worker side implemented (`services/ai-inference/worker/README.md` "Recovery"). Every worker `XAUTOCLAIM`s entries idle for 3 s (checked every 0.25 s); an entry delivered more than twice is not run again but `XADD`ed to `ai:dead` with `reason` `delivered N times without XACK`, `XACK`ed and its `ai:pending:{id}:{team}` deleted. The memory limit was already in the chart (`aiInference.resources.limits.memory: 512Mi`). Tests against `fakeredis` (20 in the worker, stable over 15 runs): an abandoned entry is taken over only after the idle time; a poison snapshot reaches `ai:dead` (valid `deadEntry`) after two attempts while another room keeps getting guesses; the run loop reclaims by itself; a single worker retries its own failed entry. `tests/test_real_redis.py` measures the takeover on a real Redis with the production timing. Measured (2026-12-08, Redis 8 on `127.0.0.1:16379`): the entry of a dead pod answered **3.12 s** after it was read.
  - Human notes: (1) the entry a pod held when it died is answered **3.0–3.3 s** after delivery (3 s idle, as I2 §3 says), slightly over the "≤ 3 s" above; snapshots sent after the crash are not delayed. Lowering the idle time to 2 s would meet it, at a higher risk of taking over an entry a slow worker is still running (the same `ai_guess` published twice, same `seq`). A's game-server judges `ai_guess` idempotently, so a repeat is harmless; what is left to decide is whether 3.0–3.3 s is acceptable. (2) Still to do on the cluster: demo 3 with P2-5a, killing one of two pods mid-round, a crash-inducing snapshot (`docs/demo-scenarios.md`).
  - Checked on k3d (B, 2026-12-10, images 56a19cd, 2 AI workers, 30 probe players in 5 rooms; scripts kept outside the repo, a `make demo-3` comes with P3-4):
    - **Kill one of two AI pods mid-round** (`crictl stop --timeout 0` on its node, i.e. SIGKILL, 60 s into the run): guesses never stopped; in the 15 s after, the other worker answered 130 of 150 snapshots, queue wait p50 38 ms, **max 77 ms** (54 ms before). The killed container was back 11.5 s later. That pod held no entry at the moment (no line with `deliveries` ≥ 2): a worker is busy a few ms per snapshot, so a kill usually finds it idle. Probe: 0 outages, 0 errors, 4020/4020 strokes acknowledged.
    - **Poison snapshot** (`FAULT_CRASH_ROOM=poison-1` set with `helm upgrade --reuse-values`, one entry `XADD`ed by hand): delivery 1 killed one pod at once; **3.44 s** later the other pod claimed it (delivery 2) and died too; 3.25 s after that the restarted container claimed it again and dead-lettered it (`delivered 3 times without XACK`), **6.7 s** after the `XADD`. `XPENDING` 0 afterwards. Each container was back in about 1 s. Other rooms: 182 guesses in the 20 s after the injection, queue wait max 33 ms, no gap in the guesses; probe 0 outages, 0 errors. Switch removed again with `make deploy`.
    - So the held entry of a dead worker waits about 3.2–3.4 s (3 s idle + the 0.25 s claim interval), as note (1) says; a crash without a held entry costs nothing.
    - Still to do: demo 3 (`make demo-3`, P3-4), then tick.
    - Found on the way (R7, for C): on the lab host's 938 GB disk at 97 % used, the kubelets' `image-gc-high-threshold=95` deletes every image no pod uses, so a pod rescheduled to a node it never ran on hits `ImagePullBackOff` (local `drawguess/*` images cannot be pulled). Here the `helm upgrade` rolled an AI pod onto agent-1 and timed out; `k3d image import` fixed it. `make deploy` re-imports missing images, but drains (demo 7), node failures (demo 10) and rollouts after deploy do not.

- [x] **P2-6a game-server HPA** · Owner: C · Needs: P2-2
  - HPA on CPU for game-server (stub `/burn` drives it before the real server exists).
  - Demo pitfall (D3, demo 5): HPA waits 300 s by default before scaling in. Make `behavior.scaleDown.stabilizationWindowSeconds` a values setting (demo: 60 s).
  - Acceptance: `kubectl get hpa` healthy; load scales out and, after it stops, back in within the configured window.
  - Done: HPA 3–8 on 60 % CPU, `scaleDown.stabilizationWindowSeconds` 60 in dev, 300 in prod.
    - With an HPA the chart renders the **live** replica count (or `minReplicas` on first install). A fixed count resets the HPA on every `helm upgrade`. Omitting the field is worse: Helm deletes it, and the Deployment dropped to 1 replica on k3d.
    - Superseded by ADR-011 (2026-12-09). `helm rollback` re-applied the stored count over the HPA's (fivefive55, demo 8). The chart now renders no `replicas` with an HPA. The drop to 1 happens only once, at the first deploy over an older release.
  - Verified on k3d (in-cluster load on the stub's `/burn`): 3 → 7 replicas in ~20 s, 8 (max) at ~40 s, no restarts. After the load, CPU read 1 % about 40 s later (metrics lag), and replicas were back at 3 about 50 s after that. Scaled to 5, the count survived two `make deploy` runs.
  - Human note for demo 5: scale-in after the load stops ≈ metrics lag (~30–40 s) + the window. Report both values.

- [ ] **P2-6b AI autoscaling with KEDA** · Owner: B · Needs: P2-1, P1-3 · Design: ADR-008
  - Install KEDA (`make keda`); ScaledObject for ai-inference with `play` (min 2) and `idle` (min 0) profiles, max 6.
  - Two triggers, KEDA takes the higher (ADR-008):
    - **active canvases** (proactive): `ceil(canvases / R) + 1` replicas, i.e. the live capacity plus one spare (N+1). Source: `activeCanvases` from game-server's `GET /internal/rooms` (I5, `metrics-api` scaler): 2 per room playing a match (team mode), 0 for lobbies.
    - **stream lag** (reactive safety net): `ceil(lag / 5)`.
  - Demo pitfall (D8): use the redis-streams scaler's lag metric (`lagCount`, needs Redis ≥ 7), **not** `pendingEntriesCount`. Verify: enqueue 50 snapshots with no workers running and check the replica count rises.
  - Demo pitfall (D4, demo 6): KEDA checks the queue every `pollingInterval` (default 30 s), which dominates the measured cold start. Set it to 5 s and keep `cooldownPeriod` explicit. Demo 6 reports the cold start broken down: queue seen by KEDA → pod scheduled → model loaded (`/readyz`) → first `ai_guess`; and compares "warm-up on room creation" (rooms trigger) with "warm-up on first snapshot" (lag trigger).
  - Before the real game-server: drive the canvases trigger with `scripts/stub-fake.sh game-server 'rooms=N'` (activeCanvases = 2N) or `'canvases=N'` (the stub serves I5, P0.5-6).
  - Measure **R** (canvases one replica serves at 1 snapshot/s per canvas) with one worker: add canvases until queue wait rises (needs D12). Record it in ADR-008.
  - `cooldownPeriod` and scale-down stabilization longer than the gap between rounds (and a short lobby between matches, where a room's canvases drop to 0), so replicas do not flap at every round or match end.
  - Overload: at `maxReplicaCount` with lag still rising, game-servers raise `SNAPSHOT_INTERVAL_MS` (1 s → 2 s), halving AI load (same idea as pausing the timer).
  - Record the HPA / KEDA timing values next to the demo 5 / 6 numbers in `goals.md`.
  - ADR-011: KEDA drives ai-inference's count through its own HPA, so the chart must render no `replicas` for ai-inference while KEDA is on. Otherwise every `helm upgrade` / `helm rollback` resets it to the chart's 2. Extend `$hpa` in `templates/_app.tpl`. `make lint` checks only the HPAs the chart renders, so add the ScaledObject's target to that check (`scripts/lint.sh`).
  - Acceptance: `kubectl get scaledobject` healthy; more rooms scale AI pods up before a backlog forms; enqueuing 50 snapshots scales them up; they scale down after the load stops.
  - `make keda` done (C, 2026-12-10): KEDA 2.21.1, all pods on the server node, images in `deploy/k3d/preload-images.txt`. Checked on k3d with a throwaway ScaledObject against `drawguess-dev`: the `activeCanvases` trigger (10 canvases / 4 → 3 replicas in 9.8 s from 0), the lag trigger (12 / 5 → 3 in 8.9 s from 0), back to 0 after `cooldownPeriod`, and the pause annotation. Human notes for B, details in `deploy/keda/README.md`:
    - Scalers run in namespace `keda`, so use full service names (`drawguess-redis.<namespace>.svc.cluster.local:6379`, `http://drawguess-game-server.<namespace>.svc.cluster.local/internal/rooms`).
    - D4: `pollingInterval` and `cooldownPeriod` apply only with `minReplicaCount: 0` (`idle`). In `play` (min 2) the HPA reads the triggers every ~15 s (lag 12 → 3 replicas in 3.2 / 14.7 / 13.6 s), and scale-down follows its stabilization window (`advanced.horizontalPodAutoscalerConfig.behavior`, default 300 s). Demo 6 and the anti-flap bullet above need this.
    - KEDA gives `ceil(value / target)` per trigger, so ADR-008's "+1" spare needs a formula (`advanced.scalingModifiers`). Checked on k3d with R = 4: 10 canvases → 4 replicas, and back to 0 in `idle`. The cost: with a formula, one failing trigger stops all scaling (the lag safety net too), so add `fallback`. Decide and record it in ADR-008.

- [x] **P2-7 PodDisruptionBudgets** · Owner: C · Needs: P2-2
  - PDBs per `architecture.md` §7.
  - Demo pitfall (D1, demo 7): as designed, game-server PDB `minAvailable: 2` with HPA `minReplicas: 2` lets **no** pod be evicted, so `kubectl drain` waits forever. Fix: game-server `minReplicas: 3` (recommended), or PDB `maxUnavailable: 1`; update `architecture.md` §7 and add an ADR. Same check for every PDB against its minimum replicas.
  - PDBs protect only against voluntary disruptions (drain, rollout); crashes and node failures are covered by N+1 capacity and D9.
  - Acceptance: demo scenario 7 passes; draining any agent node completes in < 2 min while available pods never drop below the PDB.
  - Done (ADR-009): PDBs frontend 1, game-server 2, ai-inference 1, with `unhealthyPodEvictionPolicy: AlwaysAllow`, so a crash-looping pod cannot block a drain. The chart **refuses to render** a PDB whose `minAvailable` is not below the component's minimum replicas (D1 guard).
  - Verified on k3d:
    - Each agent drained in turn: 8–9 s each; minimum Ready seen: frontend 1, game-server 2, ai-inference 1.
    - PDB pacing: game-server Ready delayed to 20 s, two agents drained 2 s apart. The second drain was refused 4 times ("would violate the pod's disruption budget") and finished after 30 s; game-server never dropped below 2.
  - The demo-7 script itself (`scripts/demo-7.sh`) is part of P3-4.

**IC2 — integration checkpoint:** the real images run in k3d; all pods Ready; a round is playable through the Ingress.
- Reached 2026-12-08 (C, images at 22fa618, `make deploy ENV=dev` on the running cluster): every pod Ready within 9.5 s of the upgrade; no `FAKE_*` variable on the real images. The probe through the Ingress (6 players, one room, 95 s): one match started, 3 rounds started per player, every finished round ended (`unended` 0), 504 / 504 strokes acked, no error, no outage. The two real workers read 138 snapshots, 69 each, 10.8 ms per inference on average, none dead-lettered, lag 0. On start-up the game-server's AI breaker opened for 0.3 s (the stub workers were gone, the new ones not yet beating), as P2-5a intends.

## Phase 3 — Operations & evidence

- [x] **P3-1 Monitoring stack** · Owner: C (A and B provide their metrics) · Needs: P2-2
  - `make monitoring` installs kube-prometheus-stack; ServiceMonitors; Grafana dashboard JSON committed in `deploy/monitoring/dashboards/`. Build the dashboard against the stub's placeholder metrics first.
  - R5: Grafana admin password from a Secret (never the chart default `prom-operator`); Grafana not routed through the Ingress, reached via `kubectl port-forward` on `localhost:3001`.
  - Demo pitfall (D7, demo 9): the alert delay adds up as circuit-breaker 5 s + scrape interval (default 30 s) + rule evaluation interval + `for: 30s`. Set scrape and evaluation intervals ≤ 15 s, or the < 60 s target is not reachable.
  - Acceptance: dashboard shows all metrics from `architecture.md` §8 with live data.
  - Done (details in `deploy/monitoring/README.md`):
    - `make monitoring` installs kube-prometheus-stack 93.4.1 as release `kps` in namespace `monitoring`. k3s's unexposed control-plane targets and their rules are off, so they raise no false alerts.
    - D7: our ServiceMonitors scrape every 10 s and rules are evaluated every 10 s. Worst-case `AIUnavailable` delay: 5 + 10 + 10 + 30 = 55 s.
    - R5: the Grafana password is random in Secret `monitoring/grafana-admin`; no Ingress; `make grafana` port-forwards to `127.0.0.1:3001`.
    - Dashboard `DrawGuess` (14 panels, `deploy/monitoring/dashboards/drawguess.json`) with an environment selector.
    - The app chart adds ServiceMonitors only when their CRD exists. The stub gained real histograms, `FAKE_METRICS=1` (moving placeholder values) and `POST /fake` (circuit, queue, reconnects).
  - Verified on k3d:
    - 5 drawguess targets up at 10 s; all 9 §8 metrics have live data; all **17/17** dashboard queries return data through Grafana's query API (fan-out p99 4.95 ms, AI inference p99 49.6 ms with the stub).
    - The default login `admin/prom-operator` is rejected (401).
    - `/fake circuit=1` was visible in Prometheus after 5.9 s.
    - With the app running, only `Watchdog` fires.
    - The stack uses about 1.2 GB of memory.
  - Fixed on the way: node-exporter's `hwmon` and `thermal_zone` collectors took ~25 s per scrape on the lab host, so every scrape timed out and `TargetDown` fired. Both are disabled; scrapes now take 0.05 s.
  - Human notes:
    - Order: `make monitoring` before `make deploy`; otherwise run `make deploy` again so the ServiceMonitors are created.
    - The stub's `FAKE_METRICS` is in `stubEnv`, so it applies only while a component runs the stub (the defaults are the real images since IC2); alert tests that need `/fake` run that component on the stub (`--set <component>.image.repository=drawguess/stub`).

- [x] **P3-2 Alerts** · Owner: C (rule thresholds with B) · Needs: P3-1
  - PrometheusRules from `goals.md` G5.
  - Test every rule before the real services exist: `scripts/stub-fake.sh game-server 'circuit=1'` (AIUnavailable), `scripts/stub-fake.sh ai-inference 'queue=30'` (AIQueueBacklog), `CRASH_AFTER_MS` (PodCrashLooping). Measure "fires" as the Prometheus alert state `firing`; Alertmanager's `group_wait` (default 30 s) delays only the notification. Set it to ≤ 10 s if the demo shows notifications.
  - Acceptance: demo scenario 9 passes; `PodCrashLooping` fires for the stub with `CRASH_AFTER_MS`.
  - Done (details in `deploy/monitoring/README.md`):
    - Rules in `deploy/helm/drawguess/rules/drawguess.rules.yaml`, deployed per environment as PrometheusRule `drawguess-alerts`, scoped to the release namespace: AIUnavailable, AIQueueBacklog, HighFanoutLatency, and our own PodCrashLooping (2 restarts within 5 min; the stack's own waits 15 min).
    - `make lint` runs `promtool check rules` and 7 rule unit tests (thresholds, `for` durations, resolve, namespace isolation). A mutation check confirmed they fail when `for` is shortened, `>` becomes `>=`, or the namespace filter is dropped.
    - The stub gained `fanoutMs` for HighFanoutLatency tests (14 tests).
  - Verified on k3d (stub inputs via `scripts/stub-fake.sh`; numbers are a preview, official ones are recorded in P3-5 on the measurement machine):
    - **AIUnavailable** fired 36.9 / 39.6 / 39.5 / 40.0 / 40.2 s after the circuit opened (median 39.6 s) and reached Alertmanager every time. It resolved ~19.5 s after the circuit closed. The real system adds up to 5 s of circuit-breaker delay: about 45 s, under demo 9's 60 s.
    - AIQueueBacklog fired after 69.9 s, HighFanoutLatency after 129.8 s, PodCrashLooping after 39.4 s; all reached Alertmanager.
    - With no fake inputs, only `Watchdog` fires.
  - Verified with the real images (C, 2026-12-09, images at 76c3e26; unofficial: a VirtualBox VM was running; 30 probe players for traffic):
    - All 5 targets are up (3 game-server, 2 ai-inference pods). All **17/17** dashboard queries return data through Grafana's query API. The 4 rules load with health `ok`, and their inputs evaluate on the real metrics.
    - **AIUnavailable**: ai-inference scaled to 0 with `kubectl scale` (no KEDA installed). The alert was firing and in Alertmanager **44.8 / 45.2 / 48.6 s** after the command (median 45.2 s; target < 60 s). Scaled back, it resolved after 14.6 s. Breakdown in `deploy/monitoring/README.md`. The probe players kept playing through all 3 outages: 0 errors, 0 outages, 0 interrupted rounds.
    - D18 found: the workers report `drawguess_ai_queue_pending`, so the metric disappears about 15–20 s into an AI outage. Through Grafana, the "AI queue pending" stat (a range query reduced with `lastNotNull`) still showed the last value from before the outage, a green 0, at three points inside the outages. It is now an instant query and shows "no workers"; both queue panels explain this in their descriptions. AIQueueBacklog cannot fire during an outage; AIUnavailable covers that case. Because each canvas queues at most one snapshot (coalescing), AIQueueBacklog also needs more than 20 active canvases and workers too slow to keep up. Inference takes ~10 ms, so in practice it has been shown firing only with the stub.
  - Human note (demos 3 and 9, B): during the AI outage, point at the "AI circuit" panel. "AI queue pending" says "no workers" then.
  - Human note: PodCrashLooping stays firing until the last restart leaves its 5-minute window, even after the pod is deleted (observed ~5 min).

- [x] **P3-3 Load test** · Owner: C · Needs: P0.5-2 (mock), later P2-2 with the real game-server
  - k6 script in `loadtest/` that joins rooms of 4–6 virtual players who send strokes at a realistic rate. Develop against the mock WebSocket server.
  - Demo pitfall (D2): all virtual players come from one source IP, so the per-IP `/ws` rate limit throttles the load test instead of the app being measured. Run with a load-test values override that raises the limit (and say so in the results).
  - D14: the limit applies per k3d node, so the total allowed connection rate is about (number of nodes) × `ingress.rateLimit.average`; size the override from k6's connection-open rate (an unpaced loop hit the limit at ~500 opens/s).
  - k6 runs on the same host as the cluster (R4): record its CPU use and run `make preflight-measure` first.
  - Acceptance: demo scenario 5 passes; k6 summary saved to `loadtest/results/` shows 0 failed WebSocket connects and 0 HTTP 429.
  - Done (details in `loadtest/README.md`):
    - `loadtest/drawguess.js`: rooms of 4–6, draw bursts averaging ~4 strokes/s per player, `cid`-matched round trip, `ping`/`reconnect` handling.
    - It uses legacy `k6/ws`, because `k6/websockets` reports only "bad handshake" and would hide 429s.
    - `make loadtest PLAYERS=N` records k6's CPU and memory; `RATE_LIMIT_AVERAGE` raises the limit for one run and restores it.
    - The stub gained `FAKE_WORK_US` (0.5 ms per message in the chart) so the stub load can drive the HPA (15 stub tests).
  - Verified with demo 5 (rehearsal, stub, 200 players, normal rate limit):
    - k6: 200 sessions, **0 failed, 0 HTTP 429**; 115,919 strokes at 703/s, all acknowledged.
    - Client round trip p50 4 / p95 14 / p99 22 ms. k6 used 37 % of one CPU, 103 MB.
  - Human note: re-run at IC2 against the real game-server (it fans each stroke out to the whole room, so it is heavier than the stub). The stub numbers prove the pipeline, not the capacity.

- [ ] **P3-4 Demo scripts** · Owner: C (framework, demos 1, 5, 7, 10); A (demos 2, 4, 8); B (demos 3, 6, 9)
  - `scripts/demo-1.sh` … `demo-10.sh` + `make demo-<n>`; each prints the measured numbers. Write each script against the stub first; it must pass with the real services.
  - R4: each script starts with `scripts/preflight.sh --measure` (aborts if other VMs or heavy jobs are running) and prints host load average next to its result; numbers in `goals.md` are the median of ≥ 3 runs, all on the one measurement machine (`docs/team-plan.md`).
  - R2: `make preload` (or equivalent) pulls every image into the nodes ahead of the demo, so live demo 1 works without Docker Hub.
  - D13: demos 7 and 10 drain or stop **agent** nodes only; Redis and PostgreSQL live on the server node (single point of failure, ADR-004).
  - Demo 10 on k3d: while a node is down, k3d's load balancer retries it every 10 s (`fail_timeout`), so an occasional new connection takes ~2 s; a cloud load balancer's health check would not. Say so when presenting the numbers.
  - Acceptance: all 10 scenarios run end-to-end on a fresh cluster.
  - Progress (C, 2026-11-30; not ticked until all 10 exist):
    - **Framework** `scripts/demo-lib.sh`: `demo_begin` runs `preflight --measure`; `DEMO_UNOFFICIAL=1` rehearses anyway and marks the result unofficial. Also `demo_metric` / `demo_check` / `demo_end`, and a JSON result per run in `results/demos/demo-<n>/` (official runs are committed, rehearsals are git-ignored).
    - Framework helpers: a ready-count sampler, Prometheus queries, `rebalance`.
    - **Player probe** `tools/probe`: 30 WebSocket clients following the I1 client rules, measuring each outage's reconnect time and player-visible gap (5 tests, including a silently frozen path for D15).
    - **Probe and k6 speak proto 2** (2026-12-07, ahead of A's team-mode game-server, branch `p2-proto2`): `tools/probe/src/autopilot.js`, shared by both, joins with proto 2, answers pings, readies in the lobby, and the room's host starts the match; players draw only while a round is drawing and they have a team. The probe puts its clients in rooms of 6 (`--room-size`; the game allows 8). Its summary adds `server` (stub / game), `playingClients`, `matchStarts`, `strokes` and `errors`; demos record them, and demos 1 and 5 fail when the server refuses players (`unsupported_protocol`, `room_full`, `bad_message`). Tested against the stub and a proto 2 fake (`tools/probe/fixtures/fake-game.js`); every frame the probe sends is valid against A's proto 2 schema. k6 against both: 15 players, 0 errors, 3 matches started, all strokes sent back.
    - **Probe counts rounds** (2026-12-08, for demo 4 / D6): per player, the rounds it saw start and whether each ended (`round_end`, or the `state` after a reconnect, counted apart as `endedFromState`); the round still drawing at the stop is not missing. Summary `rounds.unended` (with `unendedDetail`), recorded by every demo as `probe_rounds_unended`; demo 4 should check it is 0. Tested with a fake that plays whole matches and one that drops a `round_end`.
    - **`make preload`** (`SAVE=1` records the image list in `deploy/k3d/preload-images.txt`, 17 images). It takes ~5.5 min and costs disk: `k3d image import` stores a copy on **every** node. On the lab host that was ~16 GB across 4 nodes (freed by `cluster-down`) plus 3.2 GB in local Docker. Run it on demo day only; app-only demo 1 is already covered by the docker.io cache.
    - **Demo 7** (rehearsal, stub): drains in 9.1 s / 8.1 s; minimum Ready frontend 1, game-server 2, ai-inference 1 (all ≥ PDB); 10 affected players back in ≤ 497 ms. 7/7 checks.
    - **Demo 5** (rehearsal, stub, 200 players): HPA 3 → **8** (its maximum), first scale-out 66 s after the start (30 s ramp + metrics lag). Server-side fan-out p99 **≤ 5 ms** (the first bucket; bucket resolution); client round trip p99 22 ms; 0 failed connects, 0 HTTP 429. Back to 3 replicas 91.1 s after the load stopped (60 s window + metrics lag). 5/5 checks. Reaching the maximum means the stub load saturates 8 replicas; size the real capacity at IC2.
    - **Demo 10** (rehearsal, stub): NotReady at 48.3 s; all Deployments full again at **66.7 s** (< 90 s); AI circuit stayed 0. Of 14 affected players, 10 saw a close and 4 a silent path (D15). Reconnect ≤ 2.7 s after detection; the player-visible gap was ≤ 7.5 s, because detection takes 5 s. 5/5 checks.
    - **Demo 1** (rehearsal, stub, 2026-12-04, on a cluster created minutes before with `make cluster-down cluster-up monitoring build`): `make deploy` 11.0 s / 8.9 s (DEMO_RESET=1 rerun); every pod Ready within 11 s; ConfigMap, Secret, StatefulSets, 2 Bound PVCs, frontend 200 through the Ingress, 10 players joined over `/ws` with 0 outages. 7/7 checks. The stub ignores Redis, so its apps became Ready **before** Redis/PostgreSQL; the real game-server's `/readyz` checks both, so with real images the order becomes Redis/PostgreSQL → game-server. Re-run it then: "game playable" is only proven by the real services.
    - **R7 found on the way**: from 2026-12-01 the host's disk was 94 % full and the kubelets' percentage thresholds kept every node under `DiskPressure` (all pods evicted) while `preflight` passed. Fixed with absolute thresholds in `deploy/k3d/cluster.yaml` and new preflight checks (`docs/host-environment.md` R7); clusters created before that need `make cluster-down cluster-up`.
  - Progress (A, 2026-12-08): demos **2, 4, 8** (`scripts/demo-2.sh`, `demo-4.sh`, `demo-8.sh`, helpers in `scripts/demo-game.sh`), written for the real game-server. Rehearsed first with only the game-server real (2026-12-08, `--set gameServer.image.repository=drawguess/game-server`, below), then with all the real images after IC2 (2026-12-09, at the end).
    - Each runs C's probe (30 players, in rooms of its own run: the game-server keeps a match's seats for its roster, so the probe's fixed room names were `room_full` when the previous demo had played them less than 30 s before) and lane A's drill (16 players with an outbox; duplicate / missing / lost strokes, round ends, close codes) through the Ingress. The drill now stops on SIGTERM and still reports. Before acting, each checks that every drill room is in a running, unpaused round, and afterwards waits until those rounds have ended (the drill checks a canvas at its round's end). They use the AI worker in the cluster when its heartbeat moves (`ai_source` `worker`, since IC2); without one (ai-inference on the stub, every room would stay paused) they run `tools/fake-ai` on the host through a port-forward (`P_CORRECT=0`, full rounds; metric `ai_source`). With the stub as game-server the drill and Redis checks are recorded as skipped, never passed.
    - Rehearsals below (to the IC2 item): 2026-12-08, uncommitted tree (`-dirty` image tag), fake AI on the host; the result files were not kept. Prometheus was not installed, so the metric `drawguess_rounds_interrupted_total` was not read (recorded as `unavailable`); the Redis counter is the check.
    - **Demo 2** picks the owner (`room:{id}:owner`) of a drill room in a running round and deletes that pod with `kubectl delete pod` (graceful: the pod tells its players to reconnect; `--force` also sends SIGTERM, so it is no hard kill: SIGKILL was measured in P2-3). Recovered = a new pod Ready, or, when the HPA lowered the replica count meanwhile (no replacement then), every wanted pod Ready without the victim. Last rehearsal: replacement Ready **2.5 s** after the delete; 10 probe players reconnected within 457 ms (gap 468 ms); drill 0 / 0 / 0 duplicate / missing / lost of 1,456 strokes. 9/9 checks (earlier passing runs: 1.7–3.3 s). One earlier run failed at 45.2 s: the HPA scaled in as the pod was deleted, so no replacement came until it scaled out again; the HPA case above was added for it.
    - **Demo 4** tags the running images again as `<tag>-u<time>` (no registry: same code, new version), imports them and runs `helm upgrade` like `make deploy`, keeping the values the release was deployed with (`--reset-then-reuse-values`; without it an upgrade of a release deployed with `--set gameServer.image.repository=drawguess/game-server` put the chart's default stub in its place, which demo 4 now checks); every Deployment rolls. Before the upgrade it waits for the drill's and the probe's rooms to be drawing; after the rollout it checks the rounds then running in both ended within 75 s, and that the probe's `rounds.unended` is 0, with at least one ended round per probe player in total. Last rehearsal: rolled out in **7.6 s**; no Deployment had fewer Ready pods than its replica count at that moment (sampled every 0.5 s); every pod on the new version; 30 probe players back within 502 ms; `stats:rounds_interrupted` **40 → 40** with 4 drill rooms drawing at the upgrade; probe rounds 60 seen starting, 30 ended, **0 unended** (the other 30 still drawing at the stop); drill 0 / 0 / 0 of 1,456. 16/16 checks. It restores the old tag afterwards (not measured) and removes the extra tag from local Docker and the nodes.
    - **Demo 8** upgrades the game-server to the stub with `FAIL_READY=1` (C's bad release) for 30 s while the drill cuts its own sockets every ~10 s (new connections keep arriving), then `helm rollback`. Last rehearsal: the bad pods ran but were never Ready nor a ready endpoint (0 of 25 samples; good pods were in the endpoints in every sample); 0 probe outages while it was out and after the rollback; the drill's 86 reconnects all got back within 1.13 s; healthy **8.4 s** after the rollback; drill 0 / 0 / 0 of 2,136. 14/14 checks.
    - Found by demo 8: `helm rollback` re-applies the old revision's `replicas` over the HPA's count. In an earlier rehearsal the HPA had scaled the game-server to 6 meanwhile, so the rollback stopped 2 healthy pods and 15 probe players reconnected (within 475 ms, after `reconnect`); demo 8 fails then ("no probe player saw an outage after the rollback"). The chart's `lookup` of the live count did not help: `helm rollback` re-applies the manifest stored with the old revision, it renders nothing. Fixed by C on 2026-12-09 with ADR-011 (no `replicas` while the HPA is on).
    - Found on the way: with the fake AI behind a port-forward, its heartbeat stopped between two demos long enough to open the game-server's AI breaker; two runs then reported 4 rounds that ended more than 3 s late (all rooms at once: paused timers). The demos now wait 3 s after the heartbeat is back and record `ai_breaker_opened` and `drill_late_rounds`. A worker in the cluster (ai-inference real image) removes this. Also: a port-forward started as `kc ... &` leaves kubectl running after the demo (the recorded pid is the function's subshell, not kubectl), so the next run finds the port taken; the demos start `command kubectl` directly (C's `prom_query` had the same pattern; fixed 2026-12-09).
    - **With the real images** (IC2; 2026-12-09, this branch merged with main 5f44b75, images at f4b4eff, the AI workers in the cluster: `ai_source` `worker`; WSL 2 on the lab host, `preflight --measure` passing there; result files not kept):
      - **Demo 2**: 9/9 both runs; replacement Ready 4.1 s (second run); 10 probe players back within ≤ 470 ms; drill 0 / 0 / 0 of 1,680 and 1,764.
      - **Demo 4**: 16/16 in 7 of 10 runs, and in all 4 after the drill's clock fix below; rolled out in 6.2–55.9 s (most under 10 s; the long ones are not explained yet: no Deployment was ever short, so it is not checked); 30 probe players back within ≤ 511 ms; `stats:rounds_interrupted` 40 → 40; probe 0 unended rounds (up to 270 seen starting); drill 0 / 0 / 0 (up to 12,248 strokes). The 3 failures were "drill client checks" (late:4), before that fix (the clock note below).
      - **Demo 8**: 14/14 in 3 of 5 runs (healthy 7.3–11.1 s after the rollback, 0 probe outages). The other 2 failed "no probe player saw an outage after the rollback" (10 outages each): the HPA had scaled the game-server out to 5–6 by the rollback, which put back 3 (the finding above). Of the 5 runs, the first 2 (one failure) ran before demo 8 waited for the HPA, the last 3 (one failure, 6 replicas before the rollback) with the wait. Demo 8 now waits for the HPA to rest at its minimum for 60 s before it starts, and records `gs_replicas_at_bad_release`, `gs_replicas_before_rollback` and `gs_replicas_after_rollback`. The wait removes only scaling left over from the previous demo (the first failure started 27 s after a scale-in from 5); it cannot prevent a scale-out caused by the demo's own load (46 players and the surge pod), so demo 8 was flaky with the HPA on until ADR-011 (it failed this way on 2026-12-08 too, less often). On ADR-011 (this branch merged with main ec81cf4, 2026-12-09): 14/14 in 4 of 4 runs, 0 probe outages; game-server replicas before → after the rollback 7 → 7, 3 → 3, 3 → 4, 4 → 5 (the demo's own load scaling out); healthy 11.0–27.3 s after the rollback (two runs over 20 s, not explained; target 60 s). Demo 2 9/9 and demo 4 16/16 on it too; `make deploy` from the reverted chart kept 3 throughout.
      - Idle game-servers use 20–35m CPU each (request 100m, target 60 % = 60m); a starting one ~85m. A rollout or a few new pods alone can lift the average over the target, so the HPA sometimes scales out with no players (seen 3 → 6 right after a demo). A larger CPU request (or target) would make it less jumpy; for C with the HPA sizing (demo 5).
      - **The WSL 2 clock**: on this host the VM's wall clock is stepped back ~1.44 s about every 30 s (`dmesg`: "Time jumped backwards"; `time.time() - time.monotonic()` fell 2.88 s in 75 s), i.e. the two clocks drift apart by ~4–5 % (which one is right was not measured). The server's round deadlines are wall clock; the drill timed rounds on the monotonic clock, so a round with two steps in it measured ~38.1 s and was reported late (server log: that round ended 35.20 s after it started). The drill now calls a round late (and a round "still running" at its stop) only on both clocks, and reports how much shorter a round was on the wall clock at most (`drill_round_wall_short_max_ms`: 1,413–2,930 ms here). The demos' own timings (`now` / `elapsed` in `demo-lib.sh`) are wall clock: one that crosses a step reads ~1.44 s short (healthy-after-rollback, pod Ready, rollout times); the drill's reconnect times are monotonic (off by ~4–5 %, a few ms). The measurement machine should be checked for it (a later boot of the same VM may not show it).
    - Official runs (≥ 3, `make preflight-measure` passing) are still to do, from a commit, on the measurement machine (P3-5).
  - Progress (C, 2026-12-08): demos **1, 5, 7, 10 with the real images** (IC2, images at 76c3e26, the real AI workers; rehearsals: a VirtualBox VM and load average 3–5 on the host, so `preflight-measure` failed).
    - **Demo 1** (`DEMO_RESET=1`): 9/9; `make deploy` 17.0 s; Ready order frontend (2 s) > PostgreSQL / Redis (8 s) > ai-inference (12 s) > game-server (17 s); the 10 probe players all played.
    - **Demo 5** (200 players): 6/6 both runs; 617–619 strokes/s; HPA 3 → 8 (first scale-out 36–61 s); server fan-out p99 29.1 / 35.9 ms, client round trip p99 47 / 49 ms; back to 3 replicas 102.3 / 93.2 s after the load. The first run had 42 server errors, all `match_in_progress`: at a match start the game-server resets everyone's ready and publishes `players` just before `round_start`, and the autopilot answered that `players` with a `ready`. Fixed (the autopilot holds its ready for 1 s after a `players` takes it away; `match_end` releases it; 2 unit tests, and the probe's fake game now sends `players` before `round_start` like the game-server). Second run: 0 `match_in_progress`, 21 `not_drawing` (strokes in flight when a round ends, out of ~100 000). k6 now lists every error code (`k6_server_errors_by_code`).
    - **Demo 7**: 8/8; drain 7.8 s, no PDB refusal; 8 players moved, reconnect ≤ 471 ms.
    - **Demo 10**: the first run failed 4/6: the stopped node held the only CoreDNS replica, so the replacement pods could not resolve `drawguess-redis`, stayed unready, and the Deployments were not back after 288 s (D16; the stub's `/readyz` checks nothing, so stub rehearsals never saw it). Fixed by ADR-010 (`scripts/coredns-ha.sh`). Demo 10 now stops, by default, an agent with a game-server and a CoreDNS replica (`coredns_on_stopped_node`). The next run recovered in 64.8 s but failed "reconnect < 5 s" (12.3 s): the game-servers stood 2-1-0 after an HPA scale-in, so the stopped node held 2 of 3 (D17). Demo 10 now rebalances first when the spread is uneven (`rebalanced_before`). Last run: 6/6; CoreDNS and 1 of 3 game-servers on the stopped node; NotReady 44.1 s, all Deployments full again at **62.3 s**; 15 players affected, reconnect ≤ 3.9 s after detection (gap ≤ 7.9 s); the AI circuit never opened.
  - Progress (C, 2026-12-09): fivefive55's points 2–4 fixed. Rehearsals with the real images; unofficial: a VirtualBox VM was running.
    - **Rollback vs HPA (point 2)**: ADR-011. Reproduced first: a rollback took the game-server from 6 replicas to 3 and stopped 3 healthy pods. With the fix, a rollback from 6 kept 6 (0 stopped), and `make deploy` at 5 kept 5. The first deploy over the old release dropped to 1 once (back to 3 Ready at 15.6 s). `make lint` fails when an HPA-managed Deployment renders `replicas`; checked against the old template.
    - **Room names (point 3)**: every run uses rooms of its own. `probe_room` in `demo-lib.sh` gives `demo<n>-probe-<time>`, used by `probe_start`, by demo 1 and by lane A's `game_probe_start`, which starts the probe like `probe_start` with a known room size (demo 4 reads the probe's rooms). k6 gets `ROOM_PREFIX=load-<time>` from `scripts/loadtest.sh`.
    - **Port-forward (point 4)**: `prom_start` runs `command kubectl` in the background, so the EXIT trap stops kubectl itself. It listens on a port kubectl picks, so a leftover forward cannot collide. Called first inside `$(...)`, it warns and returns `unavailable` instead of leaking. Demos 5 and 10 call it first. Checked: no forward left after a run. A forward from an older run was still up after 3 days; stop such leftovers by hand.
    - Demo 1 (`DEMO_RESET=1`, the fresh install now starts the game-server at 1 pod): 9/9; deploy 17.4 s; game-server 3/3 Ready at 16 s. Demo 7: 8/8; drain 7.2 s; reconnect ≤ 442 ms. Demo 5: 6/6; HPA 3 → 8 → 3; scale-in 97.4 s; fan-out p99 31.0 ms; 21 `not_drawing`.
  - Progress (C, 2026-12-10): the notes for C in fivefive55's PR #4, and point 5 of PR #3.
    - **Point 5**: a run is official only from a clean commit. `demo_begin` stops on uncommitted tracked files or an app image with a `-dirty` tag, unless `DEMO_UNOFFICIAL=1`, which marks the run unofficial. The result records why (`dirty`).
    - **Clock steps** (WSL 2: ~1.44 s back every ~30 s): on the lab host the wall clock stayed within 0.3 ms of the monotonic one over 90 s, NTP synchronized, so it is not a preflight check. Catching a step takes ≥ 30 s of watching, which would delay every demo. Instead `demo_end` compares both clocks over the whole run (`clockDriftMs`); a run with more than 500 ms is marked unofficial. Tested with a simulated 1.44 s step.
    - **HPA with no players**: on the lab host idle game-servers use 18–25m CPU (19 % of the 100m request). A rollout with no players peaked at 34 % (target 60 %) and did not scale out. Not changed: a larger request or target would also change demo 5's scaling, and the lab host shows no need. Demo 8 still waits for the HPA at rest; the chained run will show whether a demo's own tail scales it out here.
    - **Probe / demo-lib**:
      - The probe's `state` after a reconnect now ends only the round that was running when the player went away. An older round without its `round_end` stays unended (D6); a new test fails on the old code.
      - `probe_stop` / `sampler_stop` tolerate a helper that already exited.
      - `probe_game` records missing round counts as `?`, not 0. When the probe's output is unreadable, the "players accepted" check now fails instead of passing.
  - Human note: G2's "reconnect < 5 s" is measured from detecting the failure. On a silently dead path the player sees up to ~5 s more (the heartbeat timeout). Present both numbers; a 4 s silence timeout would shorten it at the risk of false reconnects.

**IC3 — integration checkpoint:** all 10 demos pass on a fresh cluster on the measurement machine; recording numbers starts.

- [ ] **P3-5 Results & runbook** · Owner: all (each fills the rows of their demos)
  - Fill the results table in `goals.md`; complete `runbook.md`.
  - Acceptance: every row in the results table has a number and evidence.

## Stretch goals

- [ ] **S-1** HPA on custom metric `drawguess_ws_connections` via prometheus-adapter.
- [ ] **S-2** GitOps with ArgoCD watching this repo.
- [ ] **S-3** Canary releases with Argo Rollouts.
- [ ] **S-4** Loki for centralized logs; OpenTelemetry traces for stroke → guess latency.
- [ ] **S-5** Chaos Mesh experiments (pod kill, network delay) automated.
- [ ] **S-6** Deploy to a small managed cloud cluster with Cloudflare in front (CDN).
- [ ] **S-7** Zone-level redundancy for AI: size replicas as `ceil(need × 3/2)` so losing one of three zones keeps full capacity; measure the cost.
