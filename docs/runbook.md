# Runbook

Operational procedures. Agents and team members: keep each entry accurate as features land. Format per entry: **Symptom → Check → Fix → Verify**.

## Before anything on a new host
- **Check:** `make preflight` (details for each R-number in `docs/host-environment.md`).
- **Fix:** follow the hint printed on each FAIL line.
- **Verify:** `preflight: no failures`. Before recording any number, `make preflight-measure` must also pass.

## "too many open files" / `failed to create fsnotify watcher` (R1)
- **Symptom:** `kubectl logs -f` fails, or config-reloader / Grafana sidecar pods crash-loop.
- **Check:** `sysctl fs.inotify.max_user_instances fs.inotify.max_user_watches`.
- **Fix:** `make host-sysctl` (sudo, persists across reboots).
- **Verify:** `kubectl logs -f` on several pods at once works; affected pods become Ready after a restart.

## `ImagePullBackOff` with `429 Too Many Requests` (R2)
- **Check:** `kubectl describe pod` events; `make preflight` prints the remaining Docker Hub quota for this IP.
- **Fix:** check the cache is running (`docker ps --filter name=k3d-drawguess-cache`, `curl http://127.0.0.1:5005/v2/_catalog`); start it with `make cluster-up` (it re-creates a missing cache); wait for the hourly window or export `DOCKERHUB_USERNAME` / `DOCKERHUB_TOKEN`, then `make cluster-down cache-down cluster-up`.
- **Verify:** pods pull and become Ready; the image shows up in the cache catalog.

## Pods `Evicted` / `Pending`, nodes tainted `disk-pressure` (R7)
- `kubectl describe nodes | grep -E '^Name:|DiskPressure'` shows `True`; `make preflight` FAILs on it.
- `df -h /var/lib/docker`: the kubelets evict below 10 GiB free (`deploy/k3d/cluster.yaml`). Below that, space must be freed on the host (not ours to delete: ask its owners); our own share is the cluster, the image cache (`make cache-down`) and old `drawguess/*` images.
- Plenty of space but still `DiskPressure`: the cluster was created before the absolute thresholds and still uses the kubelet's percentages. `make cluster-down cluster-up`, then `make monitoring`, `make build`, `make deploy`.
- Evicted pods stay listed after recovery; the Deployments' new pods replace them. `kubectl -n <ns> delete pod --field-selector=status.phase=Failed` clears the list.

## Recreate the cluster / reclaim disk
- `make cluster-down cluster-up`: fresh cluster in about 45 s; images come from the cache.
- `make cluster-down cache-down`: also deletes the image cache (next `cluster-up` pulls everything from Docker Hub again).
- Never use `docker system prune` or other global cleanup on the shared host (AGENTS.md rule 12).

## AI unavailable (`AIUnavailable` alert / banner shown to players)
- **Check:** `kubectl -n <ns> get pods -l app.kubernetes.io/component=ai-inference`; `kubectl -n <ns> logs -l app.kubernetes.io/component=ai-inference --tail=100`; Grafana panel "AI circuit". "AI queue pending" shows "no workers" while no worker runs: the workers report it (D18).
- **Fix:** if pods are crash-looping after a release → `helm rollback`; if OOMKilled → raise memory limit in values; if KEDA shows 0 replicas in `play` profile → check the ScaledObject and Redis connectivity.
- **Verify:** `drawguess_ai_circuit_open` returns to 0; players see guesses again.

## AI queue backlog (`AIQueueBacklog`)
- **Check:** `kubectl get scaledobject,hpa -n <ns>`; is `maxReplicaCount` reached? Are workers stuck (pending entries not acknowledged)?
- **Fix:** raise `maxReplicaCount`; restart stuck workers; confirm `XAUTOCLAIM` is running.
- **Verify:** pending count trends to 0.

## High stroke latency (`HighFanoutLatency`)
- **Check:** game-server CPU and HPA status; Redis latency (`redis-cli --latency`).
- **Fix:** raise HPA `maxReplicas` or the CPU request; check Redis resource limits.
- **Verify:** fan-out p99 on the DrawGuess dashboard back below the 150 ms line; the alert resolves.

## A container keeps restarting (`PodCrashLooping`)
- **Check:** the alert's `pod` / `container` labels; `kubectl -n <ns> describe pod <pod>` (last state, exit code, OOMKilled); `kubectl -n <ns> logs <pod> --previous`.
- **Fix:** if it started with a release, see "Bad release"; if OOMKilled, raise the memory limit in values; if a dependency is missing, check Redis/PostgreSQL.
- **Verify:** no restarts for 5 minutes; the alert resolves. (kube-prometheus-stack's own `KubePodCrashLooping` fires only after 15 minutes; ours fires after 2 restarts within 5 minutes.)

## Test an alert
- **AIUnavailable with the real images:** `kubectl -n <ns> scale deploy/drawguess-ai-inference --replicas=0`. The alert fires after about 45 s; players keep drawing while the round timers pause. Then scale back to the chart's count (`--replicas=2`, or `make deploy`); it resolves about 15 s later. With the ScaledObject (P2-6b), `kubectl scale` does not stick (KEDA scales the workers back): annotate it with `autoscaling.keda.sh/paused-replicas=0` instead, and remove the annotation to bring them back (`deploy/keda/README.md`).
- The other alerts cannot be caused on demand with the real images. AIQueueBacklog needs more than 20 active canvases and slow workers. HighFanoutLatency needs an overloaded game-server. PodCrashLooping needs a crashing container. Test them with the stub instead.
- **With the stub:** the chart runs the real images since IC2, so run the component under test on the stub (`--set <component>.image.repository=drawguess/stub`, which also sets `FAKE_METRICS=1`). The stub fakes each alert's input: `scripts/stub-fake.sh game-server 'circuit=1'` (AIUnavailable), `scripts/stub-fake.sh ai-inference 'queue=30'` (AIQueueBacklog), `scripts/stub-fake.sh game-server 'fanoutMs=200'` plus WebSocket traffic (HighFanoutLatency), a Deployment of the stub with `CRASH_AFTER_MS=3000` (PodCrashLooping). Reset with `circuit=0`, `queue=0`, `fanoutMs=auto`.
- Rule logic is unit-tested offline by `make lint` (promtool, `deploy/monitoring/rules-tests/`).

## Bad release
- **Check:** `helm history drawguess -n <ns>`; readiness failures in `kubectl describe pod`.
- **Fix:** `helm rollback drawguess <previous-revision> -n <ns>`. The game-server keeps the HPA's replica count through the rollback (ADR-011). A rollback to a revision made before ADR-011 still sets its old count.
- **Verify:** all pods Ready; error rate back to baseline.

## Open Grafana / Prometheus
- `make grafana`: `http://localhost:3001`, login printed (Secret `monitoring/grafana-admin`); dashboard **DrawGuess**.
- Prometheus: `kubectl -n monitoring port-forward svc/kps-prometheus 19090:9090`, then `http://localhost:19090` (targets, alerts, ad-hoc queries).

## `TargetDown` / a target is down
- **Check:** Prometheus → Status → Targets, `lastError`. A timeout means the exporter is slow, not unreachable: time it from a pod (`wget -T 30 http://<node-ip>:9100/metrics`) and read `node_scrape_collector_duration_seconds`.
- **Fix:** disable the slow collector in `deploy/monitoring/values.yaml` (hwmon/thermal_zone already are); for app targets, check the pod is Ready and `/metrics` answers.
- **Verify:** the target is `up` and the alert clears.

## Scale-in looks slow (HPA)
- **Check:** `kubectl -n <ns> get hpa drawguess-game-server` and `describe` it. CPU usually reads low only 30–40 s after the load stops (metrics-server window). Scale-in then waits `scaleDownStabilizationSeconds`: 60 s in dev, 300 s in prod.
- **Fix:** nothing, if the numbers match. For a demo, use dev values.
- **Verify:** replicas return to `minReplicas` (3).

## Node maintenance
1. `kubectl cordon <node>`
2. `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data` (PDBs pace evictions). Messages like `Cannot evict pod as it would violate the pod's disruption budget … will retry` are normal while a replacement becomes Ready. A drain that never finishes means a replacement cannot become Ready: check `kubectl get pods` for `Pending` or not-Ready pods.
3. Do the maintenance, then `kubectl uncordon <node>`.

## Deploy or update
- `make build deploy ENV=dev` (or `ENV=prod`, served at `http://prod.localhost:8080`). The image tag is the git SHA, or `<sha>-dirty-<hash>` when `services/` has uncommitted changes; chart-only edits keep the tag.
- `deploy` fails with "not built for this tree" when `services/` changed since the last build: run `make build` first.
- The first deploy of the ADR-011 chart over an older release drops the game-server to 1 pod once. Helm removes the `replicas` the old revision had; the HPA restores 3 within ~15 s, and `make deploy` waits for that. Do it outside a demo, or recreate the cluster.
- Never `kubectl edit/patch` an object Helm manages: `helm upgrade` leaves the drift in place when the chart did not change. Delete the object and `make deploy` again.

## AI workers: KEDA (P2-6b)
- **Check:** `kubectl -n <ns> get scaledobject drawguess-ai-inference` (`READY` True, `ACTIVE` True with load, `FALLBACK` False) and `kubectl -n <ns> get hpa keda-hpa-drawguess-ai-inference` (the current values of both triggers).
- **`FALLBACK` True:** a trigger fails, so KEDA holds `fallbackReplicas` (4) and does not scale on the other one (ADR-008). Usually `/internal/rooms` cannot be reached (game-server down) or Redis: `kubectl -n keda logs deploy/keda-operator --tail=50`.
- **Profile:** `play` (default, never fewer than 2) or `idle` (0 when no match runs and the queue is empty; demo 6): `make deploy` uses `play`; for idle, `helm upgrade` with `--reuse-values --set aiInference.keda.profile=idle`.
- **Stop the workers on purpose** (alert tests, demo 3): annotate the ScaledObject `autoscaling.keda.sh/paused-replicas=0` (`kubectl scale` does not stick); remove the annotation to resume.
- **No ScaledObject after `make deploy`:** KEDA was installed after the chart. Run `make deploy` again: the chart renders the ScaledObject only when KEDA's CRD exists.
- **Scale-down looks slow:** it waits `scaleDownStabilizationSeconds` (60 s dev, 300 s prod) after the load drops; in `idle`, going to 0 also waits `cooldownPeriodSeconds` (60 s).

## Rebalance after a drain, a node coming back or an HPA scale-in
- Kubernetes does not move running pods back, and an HPA scale-in deletes pods without looking at zones (D17: seen 2-1-0 game-servers after a scale-in). Demo 10 rebalances first when the game-servers are uneven. Check: `kubectl -n <ns> get pods -o wide`. Fix: `kubectl -n <ns> rollout restart deploy`. Verify: each Deployment spread over its zones again.

## New pods stay unready after a node failure (`/readyz` 503, Redis/PostgreSQL "unreachable")
- Likely the cluster DNS (D16): pods that were already connected keep working, new ones cannot resolve `drawguess-redis`. Check: `kubectl -n kube-system get pods -l k8s-app=kube-dns -o wide` (want 2 Ready, on different nodes, none on the dead node). Fix: `scripts/coredns-ha.sh` (2 replicas, 15 s toleration; also run by `cluster-up` and `make deploy`).

## Reinstall the chart / reset stateful data
- `helm uninstall` keeps the PVCs and the PostgreSQL Secret, so a reinstall finds the same data and password.
- Wait for the old pods to be gone before reinstalling: `kubectl -n <ns> wait --for=delete pod -l app.kubernetes.io/instance=drawguess`. `helm uninstall --wait` returns while they are still `Terminating`.
- To start from empty: after uninstall, `kubectl -n <ns> delete pvc -l app.kubernetes.io/instance=drawguess` and `kubectl -n <ns> delete secret drawguess-postgres`.

## Redis / PostgreSQL pod restarted
- Data is on PVCs; confirm with `kubectl get pvc -n <ns>`. Game-servers reconnect automatically; rooms in progress resume from Redis.
