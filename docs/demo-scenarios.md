# Demo Scenarios

Each scenario is run with the Grafana dashboard visible and at least two browser windows playing in the same room. Each must have a `make demo-<n>` target (implemented in `scripts/demo-<n>.sh`) that performs the action and prints the measured result.

| # | Scenario | Action | K8s capability shown | What the audience sees | Success criterion | Goal |
|---|---|---|---|---|---|---|
| 1 | One-command deploy | `make deploy ENV=dev` on a fresh cluster | Helm, namespaces, ConfigMap/Secret, StatefulSet + PVC | Pods go Running/Ready in order | All Ready, game playable | G1 |
| 2 | Kill a game-server pod | `kubectl delete pod` on the pod serving the room | Deployment self-healing, probes, stateless design | Brief "reconnecting…", canvas intact | Pod Ready < 30 s, reconnect < 5 s, 0 lost strokes | G2 |
| 3 | AI outage | scale ai-inference to 0 (bypassing KEDA) | Decoupling via queue, graceful degradation | Banner "AI busy — timer paused", drawing continues; AI resumes and guesses latest canvas | No points lost, no errors | G2 |
| 4 | Update during play | `helm upgrade` with a new image tag | Rolling update (`maxUnavailable: 0`), graceful shutdown | Version label in UI changes, round continues | `rounds_interrupted_total` unchanged | G3 |
| 5 | Load test | `make loadtest PLAYERS=200` | HPA | Replica graph rises then falls | fan-out p99 < 150 ms | G4 |
| 6 | AI from zero | `idle` profile, start a round | KEDA scale from 0 | AI pods 0 → 1 → n | Cold start measured and reported | G4 |
| 7 | Node maintenance | `kubectl drain` one agent node | PDB, topology spread | Pods move one by one | Available pods never below PDB | G3 |
| 8 | Bad release + rollback | deploy an image whose `/readyz` fails, then `helm rollback` | Readiness gating, rollback | New pods never receive traffic; rollback restores | Healthy < 60 s, no user-visible errors | G1 |
| 9 | Alerting | run scenario 3 and watch Alertmanager | PrometheusRule | `AIUnavailable` fires | Fires < 60 s | G5 |
| 10 | Node failure | `docker stop` one k3d agent node mid-round (it disappears without a drain), later `docker start` it | Node lifecycle, `tolerationSeconds`, N+1 spare capacity (ADR-008) | Node `NotReady`, its pods replaced on other zones; guesses slow down slightly but never stop | Replacements Ready < 90 s after the stop; no AI circuit open; affected players reconnect < 5 s | G2 |

Record every run: date, commit SHA, numbers, and a screenshot path, in the results table of `goals.md`.

## Running a demo

```bash
make preflight-measure        # must pass for numbers that count (R4)
make demo-7                   # official run: aborts if preflight --measure fails
DEMO_UNOFFICIAL=1 make demo-7 # rehearsal on a busy machine; the result is marked unofficial
```

- Every script uses `scripts/demo-lib.sh`. It prints each measured number and each check (PASS/FAIL), restores the cluster (uncordon, restart nodes, rebalance), and exits 0 only if every check passed.
- Each run writes `results/demos/demo-<n>/<UTC time>-official.json` (or `-unofficial.json`): commit, image, host load at start and end, metrics, checks. Commit the official ones as evidence; rehearsals are git-ignored.
- `tools/probe` plays 30 simulated players through the Ingress for the duration of the action, following the client rules in `docs/phase-0.5-design.md` §2. It reports every outage's reconnect time (from detecting the failure) and the player-visible gap.
- Before a live demo on a fresh cluster: `make preload` (all images into all nodes; see the roadmap P3-4 note on its disk cost).
- Demos 7 and 10 act on agent nodes only (D13); pick one with `DEMO_NODE=k3d-drawguess-agent-1`.
- Demo 1 deploys into a namespace that does not exist yet: run it on a fresh cluster (`make cluster-down cluster-up monitoring build`, then `make demo-1`), or `DEMO_RESET=1 make demo-1` to delete `drawguess-<env>` and its data first.
