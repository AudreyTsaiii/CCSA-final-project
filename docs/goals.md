# Project Goals

The project is graded on whether we can **manage Kubernetes and operate a live game service**, not on player count. Every goal below is measurable and maps to at least one demo scenario (`demo-scenarios.md`). Results go in the table at the bottom once measured.

## G1 — Cluster management
- Whole system deploys with one command (`make deploy ENV=dev`) on a fresh cluster.
- Separate `dev` and `prod` namespaces from the same chart with different values.
- Config in ConfigMaps, credentials in Secrets; Redis and PostgreSQL run as StatefulSets with PersistentVolumes and survive pod restarts without data loss.
- **Target:** a bad release is rolled back (`helm rollback`) and healthy in **< 60 s**.

## G2 — Stability & self-healing
- **Target:** a deleted game-server pod is replaced and Ready in **< 30 s**.
- **Target:** affected players reconnect automatically in **< 5 s** with **0 lost strokes**.
- **Target:** with all AI pods down, drawing/chat keep working, the timer pauses, and no points are lost.
- **Target:** when a whole node fails, its pods are replaced and Ready in **< 90 s**, and the AI circuit never opens (N+1 capacity, ADR-008).

## G3 — Zero-downtime operations
- **Target:** a rolling update of game-server during active play causes **0 interrupted rounds** (`drawguess_rounds_interrupted_total` unchanged).
- **Target:** `kubectl drain` of a node keeps at least `minAvailable` pods serving at all times (PDB).

## G4 — Elasticity
The game is small; autoscaling is here to prove the system *adapts*, and to control cost.
- **Target:** a k6 run with **200 simulated players** scales game-server out (HPA) and back in after the load stops, while stroke fan-out p99 stays **< 150 ms**.
- **Target:** KEDA scales ai-inference on queue backlog; in the `idle` profile it scales to 0 and we measure the **cold-start time** of the first guess.

## G5 — Observability
- Grafana dashboard showing: connections, active rooms, stroke fan-out p99, AI queue pending, AI inference p99, pod counts per deployment, AI circuit state.
- Alerts (PrometheusRule):
  - `AIUnavailable`: `drawguess_ai_circuit_open == 1` for 30 s
  - `AIQueueBacklog`: `max(drawguess_ai_queue_pending) > 20` for 1 m
  - `HighFanoutLatency`: stroke fan-out p99 > 150 ms for 2 m
  - `PodCrashLooping`: restarts increasing
- **Target:** an alert fires **< 1 min** after the corresponding failure is injected.

## Out of scope (documented as future work)
- Real multi-region / multi-AZ cloud deployment (we simulate zones with node labels).
- CDN in front of the frontend.
- Managed / HA Redis and PostgreSQL.
- Accounts and authentication beyond a nickname.

## Measured results (fill in after Phase 3)

| Goal | Metric | Target | Measured | Evidence (screenshot / log) |
|---|---|---|---|---|
| G1 | rollback to healthy | < 60 s | | |
| G2 | pod replaced & Ready | < 30 s | | |
| G2 | player reconnect | < 5 s, 0 lost strokes | | |
| G2 | node failure: replacements Ready | < 90 s, AI circuit stays closed | | |
| G2 | all AI pods down (demo 3) | drawing goes on, timers pause, no points lost | **pass ×3.** Every running room paused **10.1 s** after the scale-down (**5.6 s** after the last heartbeat); while the AI was down (30–40 s): 2130 strokes drawn, 0 snapshots queued, **0 rounds ended or started**; AI back: timers resumed after **3.7 s**, first guess after 1.4 s; **0 lost strokes** (drill), 0 player disconnects. Medians of 3 official runs, 15/15 checks each | `results/demos/demo-3/20261210T114935Z-official.json`, `…T141729Z…`, `…T142641Z…` |
| G3 | rounds interrupted during rolling update | 0 | | |
| G3 | min available pods during drain | ≥ PDB | | |
| G4 | game-server replicas at 200 players | > 3 (the HPA minimum, ADR-009) | | |
| G4 | stroke fan-out p99 at 200 players | < 150 ms | | |
| G4 | AI cold start from 0 | measure | **On room creation** (canvases trigger, the real path): AI pod Ready **3.1 s** after the first canvas (created 1.1 s, container started 2.1 s), timers resumed **4.2 s**, first guess **8.1 s**. **On one queued snapshot** (lag trigger): drained **3.6 s**. Back to 0 after the players left: 123 s. Medians of 3 official runs (`idle` profile, image already on the node), 8/8 checks each. Pod times have 1 s resolution | `results/demos/demo-6/20261210T140857Z-official.json`, `…T142115Z…`, `…T143003Z…` |
| G5 | alert latency | < 60 s | **AIUnavailable: 54.9 s** from the scale-down to firing and in Alertmanager (52.9 / 54.9 / 55.9 s; ~49 s from the last heartbeat); resolved 19.2 s after the AI was back. Medians of 3 official runs of demo 9, 19/19 checks each. Margin is small: see the P3-4 note for C | `results/demos/demo-9/20261210T135936Z-official.json`, `…T141902Z…`, `…T142815Z…` |
