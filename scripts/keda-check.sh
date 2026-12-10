#!/usr/bin/env bash
# scripts/keda-check.sh: check P2-6b's acceptance on the k3d cluster (ADR-008, lane B).
#   1. the ScaledObject for ai-inference is Ready, the workers at the play minimum (2);
#   2. idle profile: the workers go to 0 with no match running and an empty queue;
#   3. lag trigger: 50 snapshots queued with no worker running scale them up, and back to 0
#      once the queue is empty;
#   4. canvases trigger (play profile): enough probe players for more than R canvases (rooms of 6 =
#      2 canvases each; R + 2 canvases, e.g. 102 players for R = 32), so the formula wants 3 or more; they scale
#      the workers up before a backlog forms (the lag stays below one replica's worth), and back
#      to 2 after the players leave.
# Every second it records replicas, Ready workers, the stream lag and activeCanvases in
# results/keda/<UTC time>.tsv. It ends in the play profile (make deploy's). About 12 minutes.
# Needs: make keda, then make deploy ENV=dev (so the chart renders the ScaledObject).
# Env: ENV=dev|prod (default dev).
source "$(dirname "$0")/lib.sh"
source "$REPO_ROOT/scripts/projects.sh" # npm_install

ENV_NAME=${ENV:-dev}
NS="drawguess-$ENV_NAME"
CHART="$REPO_ROOT/deploy/helm/drawguess"
AI=drawguess-ai-inference
SO=drawguess-ai-inference
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT_DIR="$REPO_ROOT/results/keda"
OUT="$OUT_DIR/$STAMP.tsv"
TMP=$(mktemp -d)
PIDS=()
cleanup() {
  local p
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'warn "keda-check: a command failed at line $LINENO"' ERR
FAILED=0
check() { if [[ $2 == true ]]; then ok "$1 ($3)"; else fail "$1 ($3)"; FAILED=$((FAILED + 1)); fi; }

k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up"
kc get crd scaledobjects.keda.sh >/dev/null 2>&1 || die "KEDA is not installed: make keda, then make deploy ENV=$ENV_NAME"
kc -n "$NS" get scaledobject "$SO" >/dev/null 2>&1 || die "no ScaledObject $SO in $NS: make deploy ENV=$ENV_NAME (after make keda)"

require_tool node # Node 24 (nvm use 24): checked now, not after 5 minutes
npm_install "$REPO_ROOT/tools/probe" >/dev/null

redis() { kc -n "$NS" exec -i drawguess-redis-0 -c redis -- redis-cli --no-auth-warning "$@"; }
lag() { redis XINFO GROUPS ai:snapshots | awk 'p { print; exit } $0 == "lag" { p = 1 }'; }
canvases() {
  kc get --raw "/api/v1/namespaces/$NS/services/drawguess-game-server:http/proxy/internal/rooms" 2>/dev/null |
    python3 -c 'import sys, json; print(json.load(sys.stdin)["activeCanvases"])' 2>/dev/null || echo "?"
}
replicas() { kc -n "$NS" get deploy "$AI" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}'; }
so_status() { kc -n "$NS" get scaledobject "$SO" -o jsonpath='{range .status.conditions[*]}{.type}={.status} {end}'; }
upgrade() { # upgrade <profile>: the release's values, with this KEDA profile
  hc upgrade drawguess "$CHART" -n "$NS" --reset-then-reuse-values -f "$CHART/values-$ENV_NAME.yaml" \
    --set aiInference.keda.profile="$1" >/dev/null
}
trap 'upgrade play || warn "could not set the play profile back: make deploy ENV='"$ENV_NAME"'"; cleanup' EXIT

# --- sampler: one line per second -------------------------------------------------------------
mkdir -p "$OUT_DIR"
printf 'time_s\tphase\treplicas\tready\tlag\tcanvases\n' > "$OUT"
T0=$(date +%s.%N)
echo start > "$TMP/phase"
(
  while [ ! -e "$TMP/stop" ]; do
    IFS='|' read -r want ready <<< "$(replicas)"
    printf '%.1f\t%s\t%s\t%s\t%s\t%s\n' "$(echo "$(date +%s.%N) - $T0" | bc)" "$(cat "$TMP/phase")" \
      "${want:-?}" "${ready:-0}" "$(lag || echo '?')" "$(canvases)" >> "$OUT"
    sleep 1
  done
) &
PIDS+=("$!")
phase() { echo "$1" > "$TMP/phase"; info "--- $1"; }
t() { printf '%.1f' "$(echo "$(date +%s.%N) - $1" | bc)"; }
# last <column>: the latest sample of a column (replicas 3, ready 4, lag 5, canvases 6)
last() { tail -1 "$OUT" | cut -f"$1"; }
# max_in <phase> <column>
max_in() { awk -F'\t' -v p="$1" -v c="$2" '$2 == p && $c ~ /^[0-9]+$/ && $c + 0 > m { m = $c + 0 } END { print m + 0 }' "$OUT"; }
at_replicas() { IFS='|' read -r w r <<< "$(replicas)"; [[ ${w:-x} == "$1" && ${r:-0} -ge $1 ]]; }
at_zero() { IFS='|' read -r w r <<< "$(replicas)"; [[ ${w:-x} == 0 && -z $(kc -n "$NS" get pods -l app.kubernetes.io/component=ai-inference -o name) ]]; }
wait_until() { # wait_until <timeout s> <command...>
  local end=$(($(date +%s) + $1)); shift
  until "$@"; do (($(date +%s) >= end)) && return 1; sleep 1; done
}

# R7: on a host disk above the kubelets' image GC threshold (95 %) a node deletes images no pod
# uses, and a worker placed there stays in ImagePullBackOff. Copy the AI image to every node.
ensure_image() {
  local ai_image n
  ai_image=$(kc -n "$NS" get deploy "$AI" -o jsonpath='{.spec.template.spec.containers[0].image}')
  info "copying $ai_image into the nodes (R7)"
  k3d image import -c "$CLUSTER_NAME" "$ai_image" >/dev/null
  for n in $(docker ps --format '{{.Names}}' | grep -E "^k3d-$CLUSTER_NAME-(server|agent)-[0-9]+$"); do
    docker exec "$n" crictl inspecti "docker.io/$ai_image" >/dev/null 2>&1 || warn "$ai_image missing on $n right after the import (R7 image GC)"
  done
}
ai_pods() { kc -n "$NS" get pods -l app.kubernetes.io/component=ai-inference -o jsonpath='{range .items[*]}{.metadata.name} {.spec.nodeName} {.status.containerStatuses[0].state.waiting.reason}{"; "}{end}'; }

# --- 1. healthy at the play minimum ------------------------------------------------------------
ensure_image
phase play-start
st=$(so_status)
info "ScaledObject: $st"
check "ScaledObject Ready" "$([[ $st == *Ready=True* ]] && echo true || echo false)" "$st"
if wait_until 120 at_replicas 2; then ok2=true; else ok2=false; fi
check "play profile: 2 workers Ready" "$ok2" "replicas|ready $(replicas)$([[ $ok2 == true ]] || echo "; pods: $(ai_pods)")"

# --- 2. idle: down to 0 ------------------------------------------------------------------------
phase idle-down
upgrade idle
t2=$(date +%s.%N)
# activeCanvases forgets a room ~60 s after its last activity; then cooldownPeriod (60 s)
if wait_until 240 at_zero; then check "idle profile: workers at 0 with no match and an empty queue" true "$(t "$t2") s"
else check "idle profile: workers at 0 with no match and an empty queue" false "still $(replicas) after 240 s; canvases $(canvases), lag $(lag)"; fi

# --- 3. lag trigger: 50 snapshots, no worker running ------------------------------------------
# R7: at 0 workers the AI image is unused on every node; on a nearly full disk image GC deletes it.
ensure_image
phase lag-up
now_ms=$(date +%s%3N)
for i in $(seq 0 49); do echo "XADD ai:snapshots * room keda-check-$i team a round 1 seq 1 enqueuedAt $now_ms"; done |
  kc -n "$NS" exec -i drawguess-redis-0 -c redis -- redis-cli --no-auth-warning > /dev/null
t3=$(date +%s.%N)
info "queued 50 snapshots; lag $(lag)"
_some_ready() { IFS='|' read -r w r <<< "$(replicas)"; [[ ${r:-0} -ge 1 ]]; }
# A scale-up from 0 = a worker Ready that drains the queue. How far past 1 it goes is a race: the
# 50 test snapshots name rooms with no strokes, so the first worker answers them in about a second,
# often before KEDA's HPA (which would want ceil(50 / 5) = 10, capped at 6) acts. Recorded only.
_drained() { [[ $(lag) == 0 ]]; }
if wait_until 60 _some_ready; then first_ready_s=$(t "$t3"); ready=true; else first_ready_s=none; ready=false; fi
if wait_until 60 _drained; then drained_s=$(t "$t3"); else drained_s=none; fi
sleep 3 # the last samples of this phase
reason=""
if [[ $ready == false ]]; then
  reason="; pods: $(ai_pods)"
fi
check "50 queued snapshots scale the workers up from 0" "$([[ $ready == true && $drained_s != none ]] && echo true || echo false)" "first worker Ready after ${first_ready_s} s, queue drained after ${drained_s} s, max replicas $(max_in lag-up 3)$reason"
phase lag-down
t3b=$(date +%s.%N)
if wait_until 240 at_zero; then check "back to 0 after the queue drained" true "$(t "$t3b") s (cooldownPeriod 60 s + scale-down window)"
else check "back to 0 after the queue drained" false "still $(replicas) after 240 s"; fi

# --- 4. canvases trigger: more than R canvases, play profile -----------------------------------
R=$(hc get values drawguess -n "$NS" --all -o json | python3 -c 'import sys, json; print(json.load(sys.stdin)["aiInference"]["keda"]["canvasesPerReplica"])')
CANVASES=$(( (R + 2 + 1) / 2 * 2 )) # R + 2, rounded up to whole rooms
PLAYERS=$((CANVASES * 3))
phase play-back
upgrade play
wait_until 120 at_replicas 2 || warn "not back at 2 workers: $(replicas)"
host=localhost
[[ $ENV_NAME == prod ]] && host=prod.localhost
phase canvases-up
t4=$(date +%s.%N)
node "$REPO_ROOT/tools/probe/src/probe.js" --url "ws://$host:8080/ws" --clients "$PLAYERS" --duration 150 \
  --room "keda-check-$(date +%s)" --room-size 6 > "$TMP/probe.json" 2> "$TMP/probe.log" &
probe=$!
PIDS+=("$probe")
info "R = $R: $PLAYERS players for $CANVASES canvases"
_canvases_up() { [[ $(canvases) =~ ^[0-9]+$ ]] && (($(canvases) >= CANVASES)); }
wait_until 60 _canvases_up || warn "activeCanvases only $(canvases) after 60 s"
canvas_s=$(t "$t4")
want=$(python3 -c "import math; c = $(canvases | sed 's/?/0/'); print(min(6, max(2, math.ceil(c / $R) + 1)))")
_wanted() { IFS='|' read -r w r <<< "$(replicas)"; [[ ${w:-0} -ge $want && ${r:-0} -ge $want ]]; }
if wait_until 90 _wanted; then up4_s=$(t "$t4"); up4=true; else up4_s=90; up4=false; fi
sleep 20 # the players keep playing a while: does a backlog form?
check "more canvases scale the workers up ($want wanted by the formula)" "$up4" "canvases >= $CANVASES at ${canvas_s} s, $want Ready at ${up4_s} s after the players joined"
# A backlog = the lag stays at one replica's worth (5) or more for 2+ samples in a row (~2 s).
# A single sample above is a burst, not a backlog: rooms whose players joined together start their
# rounds together, so every canvas sends a snapshot at the same moment (seen: lag 9 in one sample,
# 0 in the next, with all 3 workers Ready).
lag_max=$(max_in canvases-up 5)
lag_run=$(awk -F'\t' '$2 == "canvases-up" { if ($5 ~ /^[0-9]+$/ && $5 + 0 >= 5) { n++; if (n > m) m = n } else n = 0 } END { print m + 0 }' "$OUT")
check "no backlog formed while scaling (lag >= 5 for at most 1 sample in a row)" "$([[ $lag_run -lt 2 ]] && echo true || echo false)" "max lag $lag_max, longest run at >= 5: $lag_run sample(s)"
kill -TERM "$probe" 2>/dev/null || true
wait "$probe" 2>/dev/null || true
phase canvases-down
t5=$(date +%s.%N)
if wait_until 300 at_replicas 2; then check "back to 2 after the players left" true "$(t "$t5") s (activeCanvases forgets rooms ~60 s, then the 60 s window)"
else check "back to 2 after the players left" false "still $(replicas) after 300 s; canvases $(canvases)"; fi

touch "$TMP/stop"
sleep 1.5
info "samples: ${OUT#"$REPO_ROOT"/}"
if ((FAILED)); then die "$FAILED check(s) failed"; fi
ok "P2-6b acceptance: all checks passed"
