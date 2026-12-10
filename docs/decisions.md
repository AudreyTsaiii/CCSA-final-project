# Architecture Decision Records

Short records of decisions and their trade-offs. Add a new entry instead of silently changing a decision.

## ADR-001 Stateless game servers, state in Redis
**Decision:** game-server pods hold no authoritative state; rooms live in Redis, fan-out via Pub/Sub, timer ownership via a Redis lease.
**Why:** any pod can be killed, updated, or scaled without losing a game — the basis of demo scenarios 2, 4, 5 and 7.
**Cost:** every stroke touches Redis; Redis becomes the critical dependency (acceptable at our scale).

## ADR-002 AI as a queue worker (Redis Streams), not a synchronous API
**Decision:** game-servers enqueue snapshots; AI workers consume them.
**Why:** decouples AI latency and failures from gameplay; enables coalescing (one pending request per room) and queue-based autoscaling with KEDA.
**Cost:** guesses are asynchronous (~1 s cadence), which fits the game.

## ADR-003 Small CNN on QuickDraw instead of a vision-language model
**Decision:** a fixed ~50-category classifier exported to ONNX, CPU only.
**Why:** tiny, fast (< 50 ms), cheap, deterministic, and the dataset is exactly human doodles. A VLM would need GPUs and be slower and less predictable.
**Cost:** the word list is limited to the trained categories.

## ADR-004 Redis and PostgreSQL in-cluster as StatefulSets
**Decision:** run them inside Kubernetes with PVCs.
**Why:** the course goal is to demonstrate Kubernetes management, including stateful workloads and persistent storage.
**Cost:** single replica each, so they are a single point of failure. In production we would use managed services or an HA setup (Redis Sentinel, CloudNativePG). We state this explicitly in the presentation.

## ADR-005 AI availability: minimum replicas during play
**Decision:** KEDA `minReplicaCount: 2` in the `play` profile; `0` only in the `idle` profile.
**Why:** scale-to-zero saves cost but adds cold-start delay and contradicts "AI stays available during play". We show both profiles and the measured trade-off.

## ADR-006 k3d for the demo cluster; zones simulated with node labels
**Decision:** 1 server + 3 agents, labelled `zone-a/b/c`.
**Why:** free, reproducible on a laptop, and still demonstrates topology spread, PDBs and node drains.
**Cost:** not real failure domains; noted as future work.

## ADR-007 No CDN in the demo environment
**Decision:** the frontend is served by nginx through the Ingress; a CDN is documented as production design only.
**Why:** with all players on one network a CDN shows no measurable effect. A CDN would only speed up static assets, not WebSocket or AI traffic.

## ADR-008 AI autoscaling: every replica active, N+1 spare, canvases + lag triggers
**Decision:** all ai-inference replicas consume the queue (no standby pods). KEDA scales them on two triggers and takes the higher: **active canvases** (proactive, `ceil(canvases / R) + 1`, i.e. live capacity plus one spare replica; `activeCanvases` from game-server's `GET /internal/rooms`, I5) and **stream lag** (reactive safety net, `ceil(lag / 5)`, the redis-streams lag metric, not `pendingEntriesCount`). Bounds: min 2 in `play` (spread across zones), 0 in `idle`, max 6. `R` = canvases one replica serves at one snapshot per second, measured in P2-6b; ONNX Runtime runs one intra-op thread per replica so throughput scales with replicas.
**Update 2026-12-08 (team mode, proto 2):** the trigger was active rooms. In team mode each team draws on its own canvas and the AI guesses each canvas once per second, with at most one pending snapshot per canvas (`ai:pending:{id}:{team}`); rooms in their lobby send nothing. So the load is 2 × the rooms playing a match = `activeCanvases`, not `activeRooms` (which also counts lobbies).
**Update 2026-12-10 (P2-6b, as built):** the two triggers are combined by one KEDA `scalingModifiers` formula, `max(canvases > 0 ? ceil(canvases / R) + 1 : 0, ceil(lag / 5))`, because plain triggers give `ceil(value / target)` each and cannot add the spare. A formula stops all scaling when one trigger fails (e.g. `/internal/rooms` unreachable: the lag trigger no longer scales either), so the ScaledObject sets `fallback` (after 3 failed polls, hold 4 replicas until the trigger works again). We accept that: a fixed 4 is more than `play`'s 2 and enough for the demos' load, and the failure shows as the ScaledObject's `Fallback` condition. The chart renders the ScaledObject only when KEDA's CRD exists; without it ai-inference falls back to `replicas: 2`. **R = 32** (measured on k3d 2026-12-10, `scripts/keda-measure-r.sh`, KEDA paused at 1 worker, probe players in 3 v 3 rooms): one worker answered every snapshot up to 64 canvases, the most tried (41.9 offered / 41.2 answered per s, about 0.65 per canvas because of breaks and the AI's start delay), with queue wait p50 / p95 / max **110 / 179 / 216 ms** and 2–5 ms inference; at 32 canvases 63 / 116 / 139 ms. The wait rises smoothly with load and never reached the 250 ms limit, so R is set to half the load measured: 2x headroom for a busy shared host (the same idea as the HPA's 60 % CPU target), and the demo loads still scale (200 players, about 66 canvases → 4 replicas). Raising R needs a run past 64 canvases.
**Why:**
- Workers are stateless queue consumers; a standby pod would idle while a crashed worker's entries are reclaimed by the others anyway (`XAUTOCLAIM`).
- AI load follows **canvases**, not players: coalescing allows one pending snapshot per canvas (2 per room in a match, none in a lobby).
- Scaling only on lag reacts after players already see late guesses, plus the cold start; the canvases trigger adds capacity as matches start (the host presses start).
- With one spare, a single crash costs no capacity. Two simultaneous crashes degrade gracefully: coalescing bounds the backlog to the number of canvases, so guesses slow down (e.g. 1 s → ~1.3 s per canvas) instead of piling up.
**Cost:** one extra replica during play; the canvases trigger needs a global count (game-server's I5 endpoint). Node failure is not covered by the triggers: dead pods still count as replicas, so D9 (`tolerationSeconds` 15 s) is required. Losing a whole zone keeps full capacity only with `ceil(need × 3/2)` replicas (stretch S-7).

## ADR-009 game-server runs at least 3 replicas; PDBs must leave room to evict
**Decision:** game-server's HPA minimum is 3 with a PDB of `minAvailable: 2`. frontend (2 replicas) and ai-inference (≥ 2 in `play`) have `minAvailable: 1`. The chart refuses to render any PDB whose `minAvailable` is not below the component's minimum replica count, and every PDB sets `unhealthyPodEvictionPolicy: AlwaysAllow`.
**Why:** the original design (HPA min 2, PDB 2) allowed zero evictions, so `kubectl drain` would wait forever (D1). With 3 replicas, one per zone, a whole zone can be drained while 2 keep serving. The render-time guard stops the same mistake from coming back through a values change. `AlwaysAllow` keeps a crash-looping pod from blocking maintenance: it serves nothing anyway.
**Cost:** one more game-server replica at idle. A drain still waits whenever the replacement is slow to become Ready; that pacing is intended, and was measured on k3d (second drain held for ~20 s).

## ADR-010 Cluster DNS survives one node: 2 CoreDNS replicas, 15 s node-failure toleration
**Decision:** `scripts/coredns-ha.sh` (run by `cluster-up`, `make deploy`, demos 7 and 10) scales k3s' CoreDNS to 2 replicas and sets its `not-ready` / `unreachable` tolerations to 15 s (D9). k3s' manifest already spreads CoreDNS one per node and sets neither value, so the script only adds them; it scales out before changing the tolerations, so DNS never drops during the change.
**Why:** demo 10 with the real images (2026-12-08) failed: the stopped node held the only CoreDNS replica, which k3s lets stay on a dead node for 300 s. Pods that were already connected kept working, but every replacement pod failed to resolve `drawguess-redis`, stayed unready (`/readyz` 503), and the Deployments were not back after 288 s (target 90 s; the stub never noticed, its `/readyz` checks nothing). Shortening only the toleration would still leave the whole cluster without DNS for about a minute (node detection ~45 s, then a restart); a second replica leaves no gap: the dead one leaves the Service endpoints when the node turns NotReady, before any replacement pod starts. After the change, demo 10 stopping the node with a CoreDNS replica on it recovered in 62–65 s.
**Cost:** one more CoreDNS pod (requests 100m CPU / 70 Mi; uses ~3m / ~15 Mi on k3d). The settings live outside the chart (k3s owns the add-on), so they are re-applied on every deploy and checked by the demos rather than set once. A managed cluster already runs ≥ 2 DNS replicas.


## ADR-011 The HPA owns the game-server's replica count: the chart renders no `replicas`
**Decision:** a Deployment with an HPA (`autoscaling.enabled`, the game-server) has no `replicas` in the chart's manifest. `make deploy` and the demos wait until each HPA's Deployment has its `minReplicas` Ready. `make lint` fails if an HPA-managed Deployment renders `replicas`. This replaces P2-6a's rule of rendering the live count through `lookup`.
**Why:** `helm rollback` re-applies the manifest stored with the target revision, and Helm's three-way merge sets every field in it. So the old revision's `replicas` overrode the HPA's count: measured on k3d, a rollback took the game-server from 6 to 3 replicas at once and stopped 3 healthy pods. Their players had to reconnect; fivefive55 saw demo 8 fail this way. `lookup` helped only `helm upgrade`, never a rollback. Kubernetes' own guidance for HPAs is to remove `spec.replicas` from the manifest. With the field gone in both revisions, a rollback from 6 kept 6 (0 pods stopped), and `make deploy` at 5 kept 5.
**Cost:**
- **Fresh install:** the Deployment starts at 1 pod until the HPA's first pass raises it to `minReplicas`. On k3d this was hidden: the game-server waits for Redis/PostgreSQL anyway, and demo 1 had 3/3 Ready at 16 s (deploy 17.4 s, before the change 17.0 s).
- **First deploy over an older release:** a release whose stored manifest still has `replicas` drops to 1 game-server once, because Helm deletes a field the previous revision had. Measured: 1 pod after 1.8 s, the HPA back to 3 at 12.6 s, all Ready at 15.6 s. Do that deploy outside a demo, or recreate the cluster.
- **Rollback to an older revision:** a rollback to a revision made before this change still sets its old count.
- **KEDA (P2-6b):** KEDA drives ai-inference's count through an HPA of its own, so ai-inference needs the same rule.
