# keda

KEDA for the k3d cluster. Lane B's ScaledObject for ai-inference (P2-6b, ADR-008) needs it.

```bash
make keda   # install/upgrade: release keda, namespace keda, chart 2.21.1 (pinned in scripts/keda.sh); safe to run again
```

The first install takes about 35 s, a second run about 3 s. The script waits until KEDA's external metrics API (`v1beta1.external.metrics.k8s.io`) is available, because the HPAs that KEDA creates get their metrics through it.

| File | What |
|---|---|
| `values.yaml` | KEDA chart values (below) |

Settings and why:

- **Version**: 2.21.1, the latest release on 2026-12-10. The KEDA project tests 2.21 on Kubernetes 1.34–1.36, and k3s here runs 1.37, which no KEDA release is tested on yet. The check below was run on this cluster instead.
- **Server node**: all three KEDA pods run on the server node, next to Redis and PostgreSQL (D13). Demos 7 and 10 drain or stop only agent nodes, so they never take away the autoscaler of ai-inference. A KEDA pod on a stopped node would stay there for the default 300 s (like CoreDNS, D16), and its HPAs would get no metrics during that time.
- **`pullPolicy: IfNotPresent`**: the chart's default `Always` pulls from ghcr.io on every pod start, which fails without network on demo day (R2). The images are in `deploy/k3d/preload-images.txt`, so `make preload` puts them on every node.
- **Resources**: the chart's defaults, per pod requests 100m CPU / 100 Mi and limits 1 CPU / 1000 Mi. Idle on k3d the three pods use 10 + 33 + 35 Mi.
- **First install**: `keda-operator` restarts once, a few seconds after it starts. It creates its certificates, stores them in a Secret and exits so that the pod restarts with them (log: `Secrets have been updated; exiting so pod can be restarted`). This is by design: `RESTARTS 1` after a fresh install is expected.

## Writing the ScaledObject (P2-6b)

- **Full service names.** The ScaledObject lives in the app namespace, but the scalers connect from the `keda-operator` pod in namespace `keda`, where a short name like `drawguess-redis` does not resolve. In the chart, use `{{ .Release.Namespace }}`:
  - `metrics-api`: `url: http://drawguess-game-server.<namespace>.svc.cluster.local/internal/rooms` (the Service's port 80), `valueLocation: activeCanvases`.
  - `redis-streams`: `address: drawguess-redis.<namespace>.svc.cluster.local:6379` (no password), `stream: ai:snapshots`, `consumerGroup: ai-workers`, `lagCount` (the lag, not `pendingEntriesCount`, D8).
- **Replica count per trigger**: KEDA gives `ceil(value / target)` for each trigger and takes the highest. Both checks below match this (lag 12 / 5 → 3, 10 canvases / 4 → 3). ADR-008's one spare replica (`ceil(canvases / R) + 1`) is not a target value, so plain triggers cannot give it. `advanced.scalingModifiers` can, with a trade-off (next bullet).
- **ADR-008 as a formula** (checked on k3d, below): `scalingModifiers` computes one value from the triggers' raw values (named by their `name`), and with `target: "1"` that value is the replica count:

  ```yaml
  advanced:
    scalingModifiers:
      target: "1"
      formula: "max(canvases > 0 ? ceil(canvases / R) + 1 : 0, ceil(lag / 5))"   # R: a number
  fallback: {failureThreshold: 3, replicas: N}   # needed with a formula, see below
  ```

  - The triggers keep their `targetValue` / `lagCount` (KEDA requires them), but the formula ignores them.
  - `canvases > 0 ? … : 0` lets the `idle` profile go back to 0; in `play` the minimum of 2 applies.
  - **The cost**: with a formula, one failing trigger stops all scaling. If `/internal/rooms` cannot be reached, KEDA skips the formula (guarding it with `canvases ?? 0` does not help), the ScaledObject turns `Ready` False and the lag trigger no longer scales either. Without a formula KEDA skips only the failing trigger. `fallback` covers this: after `failureThreshold` failed polls KEDA holds `replicas` (a fixed count, whatever the lag) until the trigger works again.
  - Whenever the ScaledObject changes (a `helm upgrade` that changes it), `keda-operator` logs one `error applying custom scalingModifiers.Formula … <nil>` while it starts the scalers again. Harmless.
- **ADR-011**: KEDA sets ai-inference's count through an HPA of its own (`keda-hpa-<ScaledObject name>`), so the chart must render no `replicas` for ai-inference while the ScaledObject is on (roadmap P2-6b).
- **At 0 replicas** that HPA reports no metrics (empty `status.currentMetrics`), which is normal: KEDA itself scales 0 ↔ 1.
- **`pollingInterval` and `cooldownPeriod` work only at min 0** (D4). With `minReplicaCount` ≥ 1, as in the `play` profile, KEDA's admission webhook warns that both are "not relevant". The HPA then reads the triggers itself, on its own sync period (Kubernetes default 15 s), and `pollingInterval` only refreshes the ScaledObject's status. So in `play`, scale-up reacts within the HPA's ~15 s, and scale-down follows the HPA's stabilization window (`advanced.horizontalPodAutoscalerConfig.behavior`, Kubernetes default 300 s), not `cooldownPeriod`. Measured with min 2 and a 30 s window: lag 12 → 3 replicas in 3.2 / 14.7 / 13.6 s, back to 2 in 29.2 / 29.3 / 30.3 s. The same window applies to every scale-down above 1 in `idle` too. Both still apply in the `idle` profile (min 0): how fast KEDA wakes ai-inference from 0, and how long it waits before going back to 0.
- **Pause** (alert tests, `docs/runbook.md`): `kubectl -n <ns> annotate scaledobject <name> autoscaling.keda.sh/paused-replicas=0`. KEDA removes its HPA, scales the target to 0 and keeps it there (status condition `Paused` = True). Remove the annotation (`autoscaling.keda.sh/paused-replicas-`) to resume: the target is back at its minimum within seconds. Checked on k3d with min 2: 2 → 0 and back to 2, each within 1 s. A plain `kubectl scale` does not work, because KEDA puts the workers back.

## Check on k3d (2026-12-10)

A throwaway Deployment (stub image, namespace `keda-smoke`, deleted afterwards) scaled by a ScaledObject with `pollingInterval: 5`, `cooldownPeriod: 20`, min 0, max 6 and three triggers against `drawguess-dev`, which ran the real images (8434ade):

- `metrics-api` on `/internal/rooms`, `activeCanvases`, target 4;
- `redis-streams` on the real `ai:snapshots` / `ai-workers`, `lagCount: 5` (read only);
- `redis-streams` on a test stream with a group nobody reads, `lagCount: 5` (the stream was deleted afterwards).

| Step | Result |
|---|---|
| Idle: no players, lag 0, 20 s | stayed at 0 |
| 12 entries in the test stream | 0 → 3 replicas in 8.9 s (lag trigger, 12 / 5) |
| Lag cleared | 3 → 0 after 20.0 s (the `cooldownPeriod`) |
| 30 probe players: 5 rooms in matches, `activeCanvases` 10 | 0 → 3 replicas in 9.8 s (canvases trigger, 10 / 4) |
| Real `ai:snapshots` lag | read 0 throughout (5 workers keep up), so the scaler reached the real stream |
| `keda-operator` errors | none |

The formula above, with R = 4, both triggers named, `behavior.scaleDown.stabilizationWindowSeconds: 30` and the same settings otherwise. Every step reached the count the formula gives:

| Step (min 0) | Formula | Result |
|---|---|---|
| Idle, 15 s | 0 | stayed at 0 |
| Lag 12 | max(0, 3) = 3 | 0 → 3 in 13.6 s |
| + 30 probe players (10 canvases) | max(ceil(10 / 4) + 1, 3) = 4 | 3 → 4 in 14.6 s (the spare) |
| Lag 22 | max(4, 5) = 5 | 4 → 5 in 14.6 s |
| Lag cleared | max(4, 0) = 4 | 5 → 4 in 29.1 s (the 30 s window) |
| Players gone | 0 | `activeCanvases` read 0 after 60.1 s; 0 replicas at 79.9 s (+ `cooldownPeriod`) |

With `canvases` pointed at a Service that does not exist and lag 12 (should give 3 replicas):

| ScaledObject | min 0 | min 2 |
|---|---|---|
| Two triggers, no formula | 0 → 3 in 9 s | 2 → 3 in 3 s |
| Formula | stayed 0 for 45 s, `Ready` False | stayed 2 for 45 s, HPA `FailedGetExternalMetric` |
| Formula with `?? 0` guards | the same | the same |
| Formula + `fallback: {failureThreshold: 3, replicas: 4}` | 4 (`Fallback` True) | 4 (`Fallback` True) |

These are scale-ups from 0: they include up to one `pollingInterval` (5 s) before KEDA sees the change, then the HPA that KEDA creates scales 1 → 3 straight away. From a minimum of 1 or more, the HPA's own period applies (above).
