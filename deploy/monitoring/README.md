# monitoring

kube-prometheus-stack for the k3d cluster, plus the DrawGuess dashboard. Tasks: P3-1 (stack, dashboard), P3-2 (alert rules).

```bash
make monitoring   # install/upgrade: release kps, namespace monitoring, chart 93.4.1 (pinned in scripts/monitoring.sh)
make deploy       # (again) so the app chart creates its ServiceMonitors
make grafana      # http://localhost:3001, prints the login; Ctrl-C to stop
```

| File | What |
|---|---|
| `values.yaml` | kube-prometheus-stack values (below) |
| `dashboards/*.json` | Grafana dashboards; `make monitoring` puts them in ConfigMap `drawguess-dashboards` (label `grafana_dashboard=1`), and the Grafana sidecar loads them |

Settings and why:

- **Intervals (D7)**: global scrape 15 s; the app's ServiceMonitors scrape every 10 s (`monitoring.serviceMonitor.interval` in the app chart); rules are evaluated every 10 s. The worst-case delay of a `for: 30s` alert is 5 (circuit breaker) + 10 + 10 + 30 = 55 s.
- **k3s**: scheduler, controller-manager, etcd and kube-proxy metrics are not exposed by k3s, so their ServiceMonitors and default rules are off (otherwise they raise permanent `…Down` alerts).
- **Grafana (R5)**: admin login from Secret `grafana-admin` (random password, created once by `scripts/monitoring.sh`), no Ingress, reached only through `make grafana` on 127.0.0.1.
- **node-exporter**: the `hwmon` and `thermal_zone` collectors are disabled. On the lab host they took ~25 s per scrape, so every scrape timed out and `TargetDown` fired.
- **Selectors**: Prometheus picks up ServiceMonitors, PodMonitors and PrometheusRules from every namespace, not only those labelled with the `kps` release.

## Alert rules (P3-2)

The rules live in the app chart, `deploy/helm/drawguess/rules/drawguess.rules.yaml`, and are deployed per environment as PrometheusRule `drawguess-alerts`, scoped to the release namespace:

| Alert | Condition | For | Severity |
|---|---|---|---|
| `AIUnavailable` | `max(drawguess_ai_circuit_open) == 1` | 30 s | critical |
| `AIQueueBacklog` | `max(drawguess_ai_queue_pending) > 20` | 1 m | warning |
| `HighFanoutLatency` | fan-out p99 (1 m rate) > 0.15 s | 2 m | warning |
| `PodCrashLooping` | `increase(kube_pod_container_status_restarts_total[5m]) >= 2` | — | warning |

`make lint` runs `promtool check rules` and the unit tests in `rules-tests/drawguess.rules.test.yaml` (in the `quay.io/prometheus/prometheus:v3.16.0` image, the version kube-prometheus-stack runs). The tests check each threshold, each `for` duration, that alerts resolve, and that one namespace never fires another's alert. To try an alert live, see the runbook ("Test an alert").

Measured on k3d with the stub (P3-2): AIUnavailable fired in a median of 39.6 s (36.9–40.2 s over 5 runs) and resolved ~19.5 s after the circuit closed. AIQueueBacklog took 69.9 s, HighFanoutLatency 129.8 s, PodCrashLooping 39.4 s. PodCrashLooping clears only when the last restart leaves its 5-minute window.

With the real images (2026-12-09; unofficial, a VirtualBox VM was running; 3 runs), ai-inference was scaled to 0 with `kubectl scale`, with 30 probe players playing. Median times from the command:

| Step | Median (3 runs) |
|---|---|
| worker pods gone | 7.1 s |
| circuit open on a game-server pod (its `/metrics`, 5 s after the last heartbeat) | 10.0 s |
| circuit open in Prometheus | 11.9 s |
| AIUnavailable `pending` | 15.3 s |
| AIUnavailable `firing`, and in Alertmanager at the same check | **45.2 s** (44.8–48.6) |

Scaled back to 2, the workers were Ready after ~3 s, the circuit closed after 1.7 s, and the alert resolved after 14.6 s. The players kept playing throughout: 0 errors, 0 interrupted rounds. All 17 dashboard queries return data from the real pods.

"Fires" means the Prometheus alert state `firing`; Alertmanager holds the alert from then on. No receiver is configured, so nothing is sent anywhere; `group_wait` would only delay notifications.

## Dashboard

The `DrawGuess` dashboard (uid `drawguess`, environment selector `drawguess-dev` / `drawguess-prod`) shows every `docs/architecture.md` §8 metric:

- players: connections, rooms, reconnects, interrupted rounds;
- latency: stroke fan-out p50/p99 against the 150 ms line, AI inference p50/p99 against 50 ms;
- the AI pipeline: circuit, queue, throughput;
- Kubernetes: available pods per Deployment, HPA current/desired, container restarts.

"AI queue pending" is reported by the AI workers (D18). While no worker runs (an AI outage, or the `idle` profile at 0) the metric disappears. The stat then shows **no workers**: it is an instant query, because a range query reduced with `lastNotNull` kept showing the last value from before the outage (a green 0). The graph line stops. The queue does not grow meanwhile: rooms pause while the AI circuit is open and queue no snapshots. So `AIQueueBacklog` never fires for an outage (`AIUnavailable` does). Each canvas queues at most one snapshot, so it fires only with more than 20 active canvases and workers too slow to keep up.

The dashboard JSON was generated by a script and is meant to be edited directly from now on.
