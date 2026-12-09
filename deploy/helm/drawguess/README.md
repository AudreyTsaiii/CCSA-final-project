# Helm chart: drawguess

Contains every app component plus Redis and PostgreSQL. Resource list and key settings: `docs/architecture.md` §7. Values files: `values.yaml` (defaults), `values-dev.yaml`, `values-prod.yaml`. Tasks: P2-1 … P2-7.

```bash
make build deploy ENV=dev     # namespace drawguess-dev,  http://localhost:8080
make build deploy ENV=prod    # namespace drawguess-prod, http://prod.localhost:8080
```

`make deploy` runs `helm upgrade --install` with `values-<env>.yaml` and `--set image.tag=<tag>` (the tag `make build` used; `image.tag` is required).

## App services (P2-2)

`frontend`, `game-server`, `ai-inference`: one Deployment + ClusterIP Service each (`drawguess-<component>`, port 80 → 8080), each on its real image `drawguess/<component>` (since IC2, 2026-12-08; `make lint` checks the defaults). `--set <component>.image.repository=drawguess/stub` runs the placeholder instead, with its `stubEnv` knobs (`FAKE_METRICS`, ...).

| Setting | Value | Why |
|---|---|---|
| Replicas | frontend 2, game-server 3 (HPA min), ai-inference 2 (KEDA later) | game-server 3 for D1 |
| Env | ConfigMap `drawguess-config` + `PORT`, `VERSION` (= image tag), `POD_NAME`, `COMPONENT`; `REDIS_URL` (game-server, ai-inference); libpq `PG*` incl. `PGPASSWORD` from the Secret (game-server) | names to be fixed in `contracts/services.md` |
| Security | uid/gid 1000, `runAsNonRoot`, read-only root filesystem (`/tmp` emptyDir), all capabilities dropped, no service-account token | AGENTS.md rules 6, 8 |
| Probes | startup + liveness `/healthz` (liveness 10 s period, 2 s timeout, 3 failures), readiness `/readyz` | load alone must not restart a pod (P0-5 lesson) |
| Rollout | `maxUnavailable: 0`, `maxSurge: 1`, `preStop` sleep 5 s, grace 30 s | 0 failures in a rolling update under load |
| Spread | zone, `maxSkew: 1`, `DoNotSchedule`, `nodeTaintsPolicy: Honor`, `matchLabelKeys: [pod-template-hash]` | D1; without `matchLabelKeys` a rollout left 2 of 3 game-servers on one node |
| Node failure | tolerate `not-ready` / `unreachable` for `app.nodeFailureTolerationSeconds` (15) | D9: replacements in ~60 s instead of ~340 s |
| Autoscaling | game-server HPA 3–8 on CPU 60 %, scale-in window 60 s (dev) / 300 s (prod); no `replicas` in the Deployment (the HPA owns the count) | P2-6a; any `replicas` in the manifest is applied over the HPA's count, by `helm upgrade` and by `helm rollback` (demo 8). A stored revision of chart 0.1.0 has the field next to its HPA: an upgrade from it would delete it (game-server down to 1 for ~10–15 s, until the HPA's next sync) and a rollback to it set it again. `make deploy` first removes it from every such stored revision (`helm_unpin_replicas`; revisions with the HPA off keep their count) and after the deploy waits for each HPA's minimum Ready; demos 4 and 8 refuse to start while one is left (D18) |
| Disruption budgets | frontend 1, game-server 2, ai-inference 1; `unhealthyPodEvictionPolicy: AlwaysAllow`; rendering fails if a PDB would block every eviction | P2-7, ADR-009 |

D18 rewrite of stored revisions: `make deploy` saves the release Secrets first to `$TMPDIR/helm-release-<namespace>-drawguess-*` (mode 0600, the whole release including values; delete it once the deploy is fine). Only if the rewrite itself failed, put them back with `bash -c 'source scripts/lib.sh; helm_restore_release_secrets <namespace> <file>'` (it refuses once another Helm command changed the release's revisions). Run no other Helm command on the release while `make deploy` runs (Helm has no release lock; the rewrite checks the release afterwards, but not again right before the upgrade). Turning the HPA on for a release that had it off deletes the fixed `replicas` (down to 1 until the new HPA's first sync): `make deploy` stops there unless `D18_ALLOW_DROP=1`. A manual `helm rollback` across that boundary (from a revision with the HPA off to one with it on) drops to 1 the same way.

Chart version bumps: every pod template carries `helm.sh/chart` (name and version), so a `make deploy` that changes the chart version restarts every pod, Redis and PostgreSQL included (seen with 0.1.0 → 0.1.1: the game-servers were unready for ~5 s while Redis restarted). Do those deploys with no players on.

Ingress (Traefik): `drawguess` (`/` → frontend) and `drawguess-ws` (`/ws` → game-server). Both use the `drawguess-retry` middleware and the `drawguess-transport` ServersTransport (`dialTimeout: 1s`), so a dead pod costs a connection about one second instead of hanging (D15). `/ws` also has `drawguess-ws-ratelimit`. Traefik sees one source IP per k3d node (D14), so the limit is shared by everyone behind that node. Dev answers on any host; prod on `prod.localhost`.

## Stateful services (P2-1)

| | Redis | PostgreSQL |
|---|---|---|
| Image | `redis:8.10.3-alpine3.23` (≥ 7 needed for KEDA's lag trigger, ADR-008) | `postgres:18.7-alpine3.24` |
| Kind | StatefulSet, 1 replica, PVC `data` | StatefulSet, 1 replica, PVC `data` |
| Client Service | `drawguess-redis:6379` | `drawguess-postgres:5432`, db/user `drawguess` |
| Headless Service | `drawguess-redis-headless` | `drawguess-postgres-headless` |
| Persistence | AOF (`appendfsync everysec`), `maxmemory-policy noeviction` | data in `/var/lib/postgresql/18/docker` on the PVC |
| Runs as | uid 999, read-only root filesystem | uid 70, read-only root filesystem (emptyDirs for socket, `/tmp`, `/dev/shm`) |
| Shutdown | SIGTERM (AOF flushed) | `preStop`: `pg_ctl -m fast` (clean shutdown, no crash recovery) |

- **Password**: generated once per release into Secret `drawguess-postgres` (key `password`), reused by `helm upgrade` through `lookup`, and kept on `helm uninstall` (`helm.sh/resource-policy: keep`), because PostgreSQL stores it at initdb and the PVC outlives the release. To bring your own: `postgres.auth.existingSecret`.
- **Placement (D13)**: `local-path` volumes are tied to one node, so both pods are pinned to the k3d server node (`stateful.nodeSelector`), which demos 7 and 10 never drain or stop. Set `stateful.nodeSelector: {}` on a cluster with network storage.
- **Keeping data**: PVCs and the Secret survive `helm uninstall`; a reinstall finds the same data and password. To start over, delete them (the commands are in `NOTES.txt`).
- Redis has no password: it is reachable only through ClusterIP Services inside the cluster.
