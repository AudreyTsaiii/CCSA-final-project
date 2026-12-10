#!/usr/bin/env bash
# make demo-6: AI from zero (docs/demo-scenarios.md #6, G4; P2-6b, ADR-008, D4).
# The release runs KEDA's `idle` profile (minReplicaCount 0) for the demo and `play` again after.
# With no AI worker running, two cold starts are measured and broken down:
#   A. warm-up on room creation (the canvases trigger, the real path): probe players start
#      matches. With no worker the AI circuit is open, so the rooms start their rounds paused
#      ("AI busy — timer paused") and queue no snapshot: only activeCanvases can wake the AI.
#      From the first canvas seen: KEDA scales (replicas >= 1) → pod created → scheduled →
#      container started → Ready (model loaded, /readyz) → timers resumed → first ai_guess.
#   B. warm-up on first snapshot (the lag trigger alone): with no player, one test snapshot is
#      queued. From the XADD: KEDA scales → pod times → Ready → the queue drained.
# R7: on a host disk above 95 % the nodes' image GC deletes the AI image while no worker runs.
# Before each part the image is copied to every node (outside the timed span); a part whose pod
# waited for an image (ImagePullBackOff) is reported, its numbers are not a cold start.
# Env: ENV, DEMO_UNOFFICIAL (demo-lib.sh).
source "$(dirname "$0")/demo-lib.sh"
source "$(dirname "$0")/demo-game.sh"

AI_DEPLOY=drawguess-ai-inference
AI_SELECTOR=app.kubernetes.io/instance=drawguess,app.kubernetes.io/component=ai-inference
SO=drawguess-ai-inference

demo_begin 6 "AI from zero: KEDA cold start"
wait_for 120 deployments_ready || die "not every Deployment is fully ready after 120 s; fix that first (or: make deploy)"
game_mode
[[ $GAME_MODE == game ]] || die "demo 6 needs the real game-server (its /internal/rooms wakes the AI)"
kc -n "$DEMO_NS" get scaledobject "$SO" >/dev/null 2>&1 || die "no ScaledObject $SO: make keda, then make deploy ENV=$DEMO_ENV"
ai_image=$(kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
demo_metric ai_image "$ai_image"

canvases() {
  kc get --raw "/api/v1/namespaces/$DEMO_NS/services/drawguess-game-server:http/proxy/internal/rooms" 2>/dev/null |
    python3 -c 'import sys, json; print(json.load(sys.stdin)["activeCanvases"])' 2>/dev/null || echo "?"
}
ai_counts() { kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}'; }
_ai_zero() {
  local w r
  IFS='|' read -r w r <<< "$(ai_counts)"
  [[ $w == 0 && -z $(kc -n "$DEMO_NS" get pods -l "$AI_SELECTOR" -o name) ]]
}
_ai_wanted() { local w r; IFS='|' read -r w r <<< "$(ai_counts)"; ((${w:-0} >= 1)); }
_ai_ready() { local w r; IFS='|' read -r w r <<< "$(ai_counts)"; ((${r:-0} >= 1)); }
_canvases_seen() { local c; c=$(canvases); [[ $c =~ ^[0-9]+$ ]] && ((c > 0)); }
_lag_zero() { [[ $(redis_cli XINFO GROUPS ai:snapshots | awk 'p { print; exit } $0 == "lag" { p = 1 }') == 0 ]]; }

# ensure_image: copy the AI image to every node (R7); "true" if every node has it afterwards.
ensure_image() {
  local n all=true
  k3d image import -c "$CLUSTER_NAME" "$ai_image" >/dev/null
  for n in $(docker ps --format '{{.Names}}' | grep -E "^k3d-$CLUSTER_NAME-(server|agent)-[0-9]+$"); do
    docker exec "$n" crictl inspecti "docker.io/$ai_image" >/dev/null 2>&1 || { all=false; warn "$ai_image missing on $n right after the import (R7)"; }
  done
  echo "$all"
}

# pod_times <t0> <prefix>: the first AI pod created after t0 (epoch s): its creation, scheduling,
# container start and Ready times as seconds after t0, the node, and whether it ever waited for
# an image. Recorded as <prefix>_* metrics. Kubernetes timestamps have 1 s resolution.
pod_times() {
  local r
  r=$(kc -n "$DEMO_NS" get pods -l "$AI_SELECTOR" -o json | python3 -c '
import sys, json
from datetime import datetime
t0 = float(sys.argv[1])
ts = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None
pods = [p for p in json.load(sys.stdin)["items"] if ts(p["metadata"]["creationTimestamp"]) >= t0 - 1]
if not pods:
    print("none none none none - -"); sys.exit()
p = min(pods, key=lambda p: p["metadata"]["creationTimestamp"])
cond = {c["type"]: ts(c.get("lastTransitionTime")) for c in p["status"].get("conditions", [])}
cs = (p["status"].get("containerStatuses") or [{}])[0]
started = ts(((cs.get("state") or {}).get("running") or {}).get("startedAt"))
waiting = ((cs.get("state") or {}).get("waiting") or {}).get("reason") or "-"
rel = lambda v: "none" if v is None else f"{v - t0:.1f}"
print(rel(ts(p["metadata"]["creationTimestamp"])), rel(cond.get("PodScheduled")), rel(started),
      rel(cond.get("Ready") if (cs.get("ready")) else None), p["spec"].get("nodeName", "-"), waiting)
' "$1")
  read -r p_created p_scheduled p_started p_ready p_node p_waiting <<< "$r"
  demo_metric "$2_pod_created_s" "$p_created" s
  demo_metric "$2_pod_scheduled_s" "$p_scheduled" s
  demo_metric "$2_container_started_s" "$p_started" s
  demo_metric "$2_pod_ready_s" "$p_ready" s
  demo_metric "$2_node" "$p_node"
  [[ $p_waiting == - ]] || demo_metric "$2_pod_waiting_now" "$p_waiting"
}
# pull_failures: AI pod events about a failed image pull so far (R7 struck: such a part waited
# for an image, so it is not a cold start of our system). Compared before and after each part.
pull_failures() {
  kc -n "$DEMO_NS" get events --field-selector reason=Failed -o jsonpath='{range .items[*]}{.involvedObject.name} {.message}{"\n"}{end}' 2>/dev/null |
    grep '^drawguess-ai-inference' | grep -c -i 'pull' || true
}

# first_guess_after <t0> <prefix...>: seconds from t0 to the first "ai_guess published" for a
# room with one of the prefixes, from the workers' logs.
first_guess_after() {
  local t0=$1 iso
  shift
  iso=$(date -u -d "@${t0%.*}" +%Y-%m-%dT%H:%M:%SZ)
  { kc -n "$DEMO_NS" logs -l "$AI_SELECTOR" --since-time="$iso" --tail=-1 2>/dev/null || true; } | python3 -c '
import sys, json
from datetime import datetime
t0, prefixes = float(sys.argv[1]), sys.argv[2:]
best = None
for line in sys.stdin:
    try:
        d = json.loads(line)
    except ValueError:
        continue
    if d.get("msg") != "ai_guess published" or not any(d.get("room", "").startswith(p) for p in prefixes):
        continue
    t = datetime.fromisoformat(d["ts"].replace("Z", "+00:00")).timestamp() - t0
    best = t if best is None or t < best else best
print("none" if best is None else f"{best:.1f}")
' "$t0" "$@"
}

# --- idle profile, AI at 0 ----------------------------------------------------------------
info "switching ai-inference to KEDA's idle profile (min 0)"
game_on_exit "game_upgrade --set aiInference.keda.profile=play >/dev/null"
game_upgrade --set aiInference.keda.profile=idle >/dev/null
# activeCanvases forgets a room ~60 s after its players left, then cooldownPeriod (60 s)
wait_for 240 _ai_zero || die "ai-inference not at 0 within 240 s in the idle profile: $(ai_counts), canvases $(canvases)"
info "ai-inference at 0"

# --- A: warm-up on room creation (canvases trigger) ---------------------------------------
info "--- A: warm-up on room creation"
img=$(ensure_image)
demo_metric a_image_on_all_nodes "$img"
pulls0=$(pull_failures)
game_probe_start 12 400 # 2 rooms of 6 = 4 canvases: the formula wants ceil(4 / R) + 1 = 2 workers
wait_for 90 _canvases_seen || die "no active canvas 90 s after the players joined (lobby stuck?): $(tail -3 "$DEMO_TMP/probe.log" | tr '\n' ' ')"
tA=$(now)
info "canvases seen: $(canvases)"
if wait_for 60 _ai_wanted; then a_keda=$(elapsed "$tA"); else a_keda=none; fi
if wait_for 180 _ai_ready; then a_ready=$(elapsed "$tA"); else a_ready=none; fi
if wait_for 60 _probe_all_drawing; then a_resumed=$(elapsed "$tA"); else a_resumed=none; fi
wait_for 30 _ai_ready && sleep 6 # the AI starts guessing a few seconds into a running round
a_guess=$(first_guess_after "$tA" "$PROBE_PREFIX")
demo_metric a_keda_scaled_s "$a_keda" s
pod_times "$tA" a
a_pulled=$(( $(pull_failures) - pulls0 ))
demo_metric a_ai_ready_s "$a_ready" s
demo_metric a_timers_resumed_s "$a_resumed" s
demo_metric a_first_guess_s "$a_guess" s
sleep 20 # let KEDA's HPA reach the formula's count (~15 s period)
demo_metric a_replicas_after_warmup "$(ai_counts)"
probe_stop
demo_check "A: the AI woke from 0 on room creation" "$([[ $a_ready != none && $a_guess != none ]] && echo true || echo false)" \
  "KEDA ${a_keda} s, Ready ${a_ready} s, timers resumed ${a_resumed} s, first guess ${a_guess} s after the first canvas"
demo_check "A: no image pull during the cold start (R7)" "$([[ $a_pulled == 0 ]] && echo true || echo false)" "$a_pulled image pull failure event(s)"
demo_check "A: no player disconnected while the AI started" "$([[ $(probe_affected) == 0 ]] && echo true || echo false)" "$(probe_affected) affected probe client(s)"

# --- back to 0 ----------------------------------------------------------------------------
info "waiting for ai-inference to go back to 0 (activeCanvases forgets the rooms, then cooldownPeriod)"
tZ=$(now)
if wait_for 300 _ai_zero; then demo_metric back_to_zero_s "$(elapsed "$tZ")" s; else die "ai-inference not back at 0 within 300 s: $(ai_counts)"; fi

# --- B: warm-up on first snapshot (lag trigger) -------------------------------------------
info "--- B: warm-up on first snapshot"
img=$(ensure_image)
demo_metric b_image_on_all_nodes "$img"
pulls1=$(pull_failures)
tB=$(now)
redis_cli XADD ai:snapshots '*' room "demo6-lag-$(date +%s)" team a round 1 seq 1 enqueuedAt "$(date +%s%3N)" >/dev/null
if wait_for 60 _ai_wanted; then b_keda=$(elapsed "$tB"); else b_keda=none; fi
if wait_for 180 _ai_ready; then b_ready=$(elapsed "$tB"); else b_ready=none; fi
if wait_for 60 _lag_zero; then b_drained=$(elapsed "$tB"); else b_drained=none; fi
demo_metric b_keda_scaled_s "$b_keda" s
pod_times "$tB" b
b_pulled=$(( $(pull_failures) - pulls1 ))
demo_metric b_ai_ready_s "$b_ready" s
demo_metric b_queue_drained_s "$b_drained" s
demo_check "B: the AI woke from 0 on one queued snapshot" "$([[ $b_ready != none && $b_drained != none ]] && echo true || echo false)" \
  "KEDA ${b_keda} s, Ready ${b_ready} s, drained ${b_drained} s after the XADD"
demo_check "B: no image pull during the cold start (R7)" "$([[ $b_pulled == 0 ]] && echo true || echo false)" "$b_pulled new image pull failure event(s)"

# Real players cannot use path B: with no worker the circuit is open and rooms queue nothing, so
# only the canvases trigger (A) wakes the AI for them (ADR-008).
demo_metric real_play_wakes_by canvases-trigger
demo_end
