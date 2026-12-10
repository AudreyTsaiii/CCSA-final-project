#!/usr/bin/env bash
# scripts/keda-measure-r.sh: measure R for ADR-008 (P2-6b): how many canvases ONE ai-inference
# replica serves at one snapshot per second each before the queue wait rises.
# KEDA is paused at 1 worker; then, step by step, probe players fill rooms of 6 (3 v 3, i.e.
# 2 canvases per room, 3 players per canvas) and keep drawing. For each step it measures, over a
# 30 s window while the rounds run:
#   canvases   distinct room/team canvases the worker answered
#   offered/s  snapshots the game-servers queued (ai:snapshots entries-added)
#   done/s     snapshots the worker answered ("ai_guess published" logs)
#   queue ms   p50 / p95 / max wait between queueing and answering (the worker's queueMs)
#   infer ms   mean inference time
# Coalescing (one pending snapshot per canvas) keeps the queue from growing without bound, so a
# saturated worker shows as a rising queue wait and fewer snapshots per canvas, not a backlog.
# R = the most canvases with p95 queue wait < R_P95_MS (default 250 ms, a quarter of the 1 s
# interval). Stops after the first step over it. Writes results/keda/r-<UTC time>.tsv.
# Env: ENV=dev|prod, R_STEPS="4 8 16 24 32 48 64" (canvases), R_P95_MS=250, R_WINDOW_S=30.
source "$(dirname "$0")/lib.sh"
source "$REPO_ROOT/scripts/projects.sh" # npm_install

ENV_NAME=${ENV:-dev}
NS="drawguess-$ENV_NAME"
AI=drawguess-ai-inference
SO=drawguess-ai-inference
SELECTOR=app.kubernetes.io/instance=drawguess,app.kubernetes.io/component=ai-inference
read -r -a STEPS <<< "${R_STEPS:-4 8 16 24 32 48 64}"
P95_MAX=${R_P95_MS:-250}
WINDOW=${R_WINDOW_S:-30}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$REPO_ROOT/results/keda/r-$STAMP.tsv"
TMP=$(mktemp -d)
PROBE=
resume() {
  [[ -n $PROBE ]] && { kill -TERM "$PROBE" 2>/dev/null || true; wait "$PROBE" 2>/dev/null || true; }
  kc -n "$NS" annotate scaledobject "$SO" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 ||
    warn "could not resume KEDA: kubectl -n $NS annotate scaledobject $SO autoscaling.keda.sh/paused-replicas-"
  rm -rf "$TMP"
}
trap resume EXIT
trap 'warn "keda-measure-r: a command failed at line $LINENO"' ERR

k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up"
kc -n "$NS" get scaledobject "$SO" >/dev/null 2>&1 || die "no ScaledObject $SO in $NS: make keda, then make deploy ENV=$ENV_NAME"
require_tool node
npm_install "$REPO_ROOT/tools/probe" >/dev/null
host=localhost
[[ $ENV_NAME == prod ]] && host=prod.localhost

redis() { kc -n "$NS" exec -i drawguess-redis-0 -c redis -- redis-cli --no-auth-warning "$@"; }
added() { redis XINFO STREAM ai:snapshots | awk 'p { print; exit } $0 == "entries-added" { p = 1 }'; }
one_worker() {
  local w r
  IFS='|' read -r w r <<< "$(kc -n "$NS" get deploy "$AI" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}')"
  [[ $w == 1 && ${r:-0} == 1 ]]
}
wait_until() { local end=$(($(date +%s) + $1)); shift; until "$@"; do (($(date +%s) >= end)) && return 1; sleep 1; done; }

info "pausing KEDA at 1 worker"
kc -n "$NS" annotate scaledobject "$SO" --overwrite autoscaling.keda.sh/paused-replicas=1 >/dev/null
wait_until 120 one_worker || die "ai-inference did not settle at 1 Ready worker"
sleep 5 # the other workers' pending entries are reclaimed by the one left (3 s idle)
info "worker: $(kc -n "$NS" get pods -l "$SELECTOR" -o name)"

mkdir -p "$(dirname "$OUT")"
printf 'target_canvases\tplayers\tcanvases\toffered_per_s\tdone_per_s\tqueue_p50_ms\tqueue_p95_ms\tqueue_max_ms\tinfer_mean_ms\tgame_servers\n' > "$OUT"
R=0
for target in "${STEPS[@]}"; do
  players=$((target * 3))
  info "--- step: $target canvases ($players players)"
  node "$REPO_ROOT/tools/probe/src/probe.js" --url "ws://$host:8080/ws" --clients "$players" --duration 180 \
    --room "r-$target-$(date +%s)" --room-size 6 > "$TMP/probe.json" 2> "$TMP/probe.log" &
  PROBE=$!
  # matches start within a few seconds; the AI starts guessing a few seconds into a round
  sleep 20
  w0=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
  a0=$(added)
  sleep "$WINDOW"
  a1=$(added)
  w1=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
  kill -TERM "$PROBE" 2>/dev/null || true
  wait "$PROBE" 2>/dev/null || true
  PROBE=
  gs=$(kc -n "$NS" get deploy drawguess-game-server -o jsonpath='{.spec.replicas}')
  row=$( { kc -n "$NS" logs -l "$SELECTOR" --since-time="$w0" --tail=-1 2>/dev/null || true; } | python3 -c '
import sys, json
from datetime import datetime
w0, w1, offered, window = sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4])
ts = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
lo, hi = ts(w0), ts(w1)
q, inf, canv = [], [], set()
for line in sys.stdin:
    try:
        d = json.loads(line)
    except ValueError:
        continue
    if d.get("msg") != "ai_guess published" or not lo <= ts(d["ts"]) < hi:
        continue
    canv.add((d.get("room"), d.get("team")))
    inf.append(d.get("inferenceMs") or 0)
    if d.get("queueMs") is not None:
        q.append(d["queueMs"])
q.sort()
pct = lambda p: q[min(len(q) - 1, int(p * len(q)))] if q else -1
print(len(canv), round(offered / window, 1), round(len(inf) / window, 1), pct(0.5), pct(0.95), q[-1] if q else -1,
      round(sum(inf) / len(inf), 1) if inf else -1)
' "$w0" "$w1" "$((a1 - a0))" "$WINDOW")
  read -r canvases offered done_s p50 p95 qmax infer <<< "$row"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$target" "$players" "$canvases" "$offered" "$done_s" "$p50" "$p95" "$qmax" "$infer" "$gs" >> "$OUT"
  info "  canvases $canvases, offered $offered/s, done $done_s/s, queue p50 $p50 / p95 $p95 / max $qmax ms, inference $infer ms, game-servers $gs"
  if ((p95 >= 0 && p95 < P95_MAX)); then
    R=$canvases
  else
    info "  p95 queue wait $p95 ms >= $P95_MAX ms: one worker is saturated"
    break
  fi
  sleep 10 # the rooms of this step go quiet
done

[[ $p95 -ge 0 && $p95 -lt $P95_MAX ]] && warn "never saturated up to ${STEPS[-1]} canvases: R is at least $R (add steps: R_STEPS=\"... 96 128\")"
column -t -s $'\t' "$OUT" >&2
info "results: ${OUT#"$REPO_ROOT"/}"
ok "R (canvases one worker serves with p95 queue wait < $P95_MAX ms): $R"
