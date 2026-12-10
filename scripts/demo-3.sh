#!/usr/bin/env bash
# make demo-3: AI outage, graceful degradation (docs/demo-scenarios.md #3, G2; P2-5a + P2-5b).
# While C's probe (30 players) and lane A's drill (16 players with an outbox, checked for lost
# strokes) play through the Ingress, scale ai-inference to 0 (bypassing KEDA when it manages the
# Deployment), hold the outage, then scale it back. Shows and measures:
#   - every running room pauses (banner "AI busy — timer paused") within 6 s of the last heartbeat;
#   - drawing goes on, no snapshot is queued, no round ends while the AI is away (no points lost);
#   - after the scale-up the workers are Ready, the timers resume and the AI guesses again;
#   - no player is disconnected, no stroke is lost (drill), no unexpected error.
# The drill's "late" rounds (longer than 35 + 3 s) are expected here: the timers were frozen.
# Env: ENV, DEMO_UNOFFICIAL (demo-lib.sh); DEMO3_OUTAGE_S (default 30): how long the AI stays down.
# Demo 9 (scripts/demo-9.sh) runs this scenario too: it sets AI_OUTAGE_DEMO / AI_OUTAGE_TITLE and
# defines ai_outage_hook, called with: before (just before the scale-down), down (right after it,
# $t0 = its time), hold (after the outage was held; may hold longer), up (right after the
# scale-up, $t1), end (before demo_end).
source "$(dirname "$0")/demo-lib.sh"
source "$(dirname "$0")/demo-game.sh"
# set -e ends the demo at the first failing command: say where, instead of stopping silently.
trap 'warn "demo-3: a command failed at line $LINENO"' ERR

OUTAGE_S=${DEMO3_OUTAGE_S:-30}
declare -F ai_outage_hook >/dev/null || ai_outage_hook() { :; }
AI_DEPLOY=drawguess-ai-inference
AI_SELECTOR=app.kubernetes.io/instance=drawguess,app.kubernetes.io/component=ai-inference

demo_begin "${AI_OUTAGE_DEMO:-3}" "${AI_OUTAGE_TITLE:-AI outage: graceful degradation}"
wait_for 120 deployments_ready || die "not every Deployment is fully ready after 120 s; fix that first (or: make deploy)"
game_mode
[[ $GAME_MODE == game ]] || die "demo 3 needs the real game-server (it pauses the rounds)"
ai_image=$(kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
[[ $ai_image == drawguess/ai-inference:* ]] || die "demo 3 needs the real AI worker, ai-inference runs $ai_image"
demo_metric ai_image "$ai_image"
beat=$(redis_cli GET ai:last_ok)
sleep 2.5
if [[ -z $beat ]] || ! _beat_moved "$beat"; then die "no AI heartbeat moving in ai:last_ok: are the workers up?"; fi

# Bypass KEDA (P2-6b) when it manages the Deployment: pause it at 0 replicas, otherwise it would
# scale the workers right back. Without a ScaledObject, a plain scale.
scaled_object=$(kc -n "$DEMO_NS" get scaledobject -o jsonpath="{range .items[?(@.spec.scaleTargetRef.name==\"$AI_DEPLOY\")]}{.metadata.name}{end}" 2>/dev/null || true)
ai_down() {
  if [[ -n $scaled_object ]]; then
    kc -n "$DEMO_NS" annotate scaledobject "$scaled_object" --overwrite autoscaling.keda.sh/paused-replicas=0 >/dev/null
  fi
  kc -n "$DEMO_NS" scale deploy "$AI_DEPLOY" --replicas=0 >/dev/null
}
ai_up() {
  kc -n "$DEMO_NS" scale deploy "$AI_DEPLOY" --replicas="$replicas_before" >/dev/null
  if [[ -n $scaled_object ]]; then
    kc -n "$DEMO_NS" annotate scaledobject "$scaled_object" autoscaling.keda.sh/paused-replicas- >/dev/null
  fi
}
demo_metric ai_scaler "$([[ -n $scaled_object ]] && echo "keda:$scaled_object (paused at 0)" || echo none)"
RESTORE_AI="ai_up"

game_probe_start 30 400
drill_start 4 4 400
wait_drawing
# The probe's rooms too: a room still in its lobby could start a match during the outage.
wait_for 60 _probe_all_drawing || die "not every probe room reached a running round in 60 s"
sleep 3 # every player in, a few strokes drawn

# One redis-cli per poll (a kubectl exec each): the rooms' phase, paused flag, round and canvas sizes.
rooms() {
  local i
  for ((i = 0; i < PROBE_ROOMS; i++)); do echo "$PROBE_PREFIX-$i"; done
  for ((i = 0; i < DRILL_ROOMS; i++)); do echo "$DRILL_PREFIX-$i"; done
}
# room_snapshot: one line per room "<room> <phase> <paused> <round> <strokes a+b>", then "beat <ms>"
# and "added <ai:snapshots entries ever added>".
room_snapshot() {
  local r
  {
    for r in $(rooms); do
      echo "HMGET room:$r:state phase paused round"
      echo "LLEN room:$r:strokes:a"
      echo "LLEN room:$r:strokes:b"
    done
    echo "GET ai:last_ok"
    echo "XINFO STREAM ai:snapshots"
  } | kc -n "$DEMO_NS" exec -i drawguess-redis-0 -c redis -- redis-cli --no-auth-warning |
    python3 -c '
import sys
rooms = sys.argv[1].split()
out = [l.rstrip("\n") for l in sys.stdin]
i = 0
for r in rooms:
    phase, paused, rnd, a, b = out[i:i + 5]
    i += 5
    print(r, phase or "-", paused or "0", rnd or "0", int(a or 0) + int(b or 0))
print("beat", out[i] or "-")
x = out[i + 1:]
print("added", x[x.index("entries-added") + 1] if "entries-added" in x else "?")
' "$(rooms | paste -sd' ')"
}
# Rooms in a round or a break (not the lobby) that are not paused yet: 0 = every running room paused.
running_unpaused() { awk '$1 != "beat" && $1 != "added" && $2 != "waiting" && $2 != "-" && $3 != "1"' "$1" | wc -l; }
any_paused() { awk '$1 != "beat" && $1 != "added" && $3 == "1"' "$1" | wc -l; }
strokes_sum() { awk '$1 != "beat" && $1 != "added" { s += $5 } END { print s + 0 }' "$1"; }
added_of() { awk '$1 == "added" { print $2 }' "$1"; }
beat_of() { awk '$1 == "beat" { print $2 }' "$1"; }

# --- the outage ---------------------------------------------------------------------------
room_snapshot > "$DEMO_TMP/before.txt"
# Read now, with the players in: KEDA may have scaled the workers up for their canvases.
replicas_before=$(kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.replicas}')
demo_metric ai_replicas_before "$replicas_before"
info "AI down: scaling $AI_DEPLOY from $replicas_before to 0 for ${OUTAGE_S} s"
game_on_exit "$RESTORE_AI" # restored even if the demo fails halfway
ai_outage_hook before
t0=$(now)
ai_down
ai_outage_hook down
last_beat=$(beat_of "$DEMO_TMP/before.txt")
_all_paused() {
  room_snapshot > "$DEMO_TMP/poll.txt"
  local b
  b=$(beat_of "$DEMO_TMP/poll.txt")
  [[ $b != - ]] && last_beat=$b # the key expires 10 s after the last beat: keep the last value seen
  [[ $(running_unpaused "$DEMO_TMP/poll.txt") == 0 && $(any_paused "$DEMO_TMP/poll.txt") -gt 0 ]]
}
if wait_for 60 _all_paused; then
  paused_s=$(elapsed "$t0"); paused_ms=$(now_ms); paused=true
else
  paused_s=60; paused_ms=$(now_ms); paused=false
fi
cp "$DEMO_TMP/poll.txt" "$DEMO_TMP/paused.txt"
if [[ $last_beat =~ ^[0-9]+$ ]]; then pause_after_beat_ms=$((paused_ms - last_beat)); else pause_after_beat_ms=99999; fi
_ai_pods_gone() { [[ -z $(kc -n "$DEMO_NS" get pods -l "$AI_SELECTOR" -o name) ]]; }
wait_for 60 _ai_pods_gone || warn "AI pods still listed 60 s after the scale-down"
ai_gone_s=$(elapsed "$t0")
demo_metric ai_pods_gone_s "$ai_gone_s" s
demo_metric rooms_paused_s "$paused_s" s
demo_metric rooms_paused_after_last_beat_ms "$pause_after_beat_ms" ms
demo_check "every running room paused (AI busy, timer paused)" "$paused" "$paused_s s after the scale-down; $(any_paused "$DEMO_TMP/paused.txt") rooms paused"
# P2-5a: the circuit opens 5 s after the last heartbeat; one poll (~1 s here) on top.
demo_check "rooms paused < 7 s after the last heartbeat" "$([[ $paused == true && $pause_after_beat_ms -lt 7000 ]] && echo true || echo false)" "${pause_after_beat_ms} ms"

hold_end=$(( $(date +%s) + OUTAGE_S ))
while (( $(date +%s) < hold_end )); do sleep 1; done
ai_outage_hook hold
held_s=$(elapsed "$t0")
room_snapshot > "$DEMO_TMP/held.txt"
strokes_during=$(( $(strokes_sum "$DEMO_TMP/held.txt") - $(strokes_sum "$DEMO_TMP/paused.txt") ))
snapshots_during=$(( $(added_of "$DEMO_TMP/held.txt") - $(added_of "$DEMO_TMP/paused.txt") ))
rounds_moved=$(python3 - "$DEMO_TMP/paused.txt" "$DEMO_TMP/held.txt" <<'EOF'
import sys
def rounds(p):
    return {l.split()[0]: l.split()[3] for l in open(p) if l.split()[0] not in ("beat", "added")}
a, b = rounds(sys.argv[1]), rounds(sys.argv[2])
print(sum(1 for r in a if a[r] != b.get(r)))
EOF
)
demo_metric outage_s "$held_s" s # from the scale-down to the end of the hold
demo_metric strokes_during_outage "$strokes_during"
demo_metric snapshots_queued_during_outage "$snapshots_during"
demo_metric rooms_whose_round_moved_during_outage "$rounds_moved"
demo_check "drawing went on while the AI was down" "$([[ $strokes_during -gt 0 ]] && echo true || echo false)" "$strokes_during strokes while the rooms were paused"
demo_check "no snapshot queued while the AI was down" "$([[ $snapshots_during == 0 ]] && echo true || echo false)" "$snapshots_during added to ai:snapshots"
demo_check "no round ended or started during the outage (timers frozen, no points lost)" "$([[ $rounds_moved == 0 ]] && echo true || echo false)" "$rounds_moved room(s) changed round"

# --- recovery -----------------------------------------------------------------------------
# R7: with no AI pod left, the image is unused on every node, and on a host disk above 95 % the
# kubelets' image GC deletes it; the workers would then never start again (ImagePullBackOff, a
# local image cannot be pulled). Copy it back first, outside the timed recovery.
info "copying $ai_image into the nodes again (R7: image GC on a nearly full disk)"
k3d image import -c "$CLUSTER_NAME" "$ai_image" >/dev/null
info "AI back: scaling $AI_DEPLOY to $replicas_before"
t1=$(now)
t1_iso=$(date -u +%Y-%m-%dT%H:%M:%SZ)
ai_up
ai_outage_hook up
game_off_exit "$RESTORE_AI"
# Ready again = every wanted worker Ready (with KEDA the wanted count is KEDA's, maybe not the old one).
_ai_ready() {
  local want ready
  IFS='|' read -r want ready <<< "$(kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}')"
  ((${ready:-0} >= 1 && ${ready:-0} >= ${want:-1}))
}
if wait_for 120 _ai_ready; then ready_s=$(elapsed "$t1"); else ready_s=120; fi
_resumed() { room_snapshot > "$DEMO_TMP/poll.txt"; [[ $(any_paused "$DEMO_TMP/poll.txt") == 0 ]]; }
if wait_for 60 _resumed; then resumed_s=$(elapsed "$t1"); resumed=true; else resumed_s=60; resumed=false; fi
sleep 5 # the AI starts guessing aiDelayMs into a round; give it a moment to answer
# First guess after the scale-up for a room of this run, from the workers' logs.
first_guess_s=$({ kc -n "$DEMO_NS" logs -l "$AI_SELECTOR" --since-time="$t1_iso" --tail=-1 2> "$DEMO_TMP/ai-logs.err" || true; } |
  python3 -c '
import sys, json
from datetime import datetime
t1, prefixes = float(sys.argv[1]), sys.argv[2].split()
best = None
for line in sys.stdin:
    try:
        d = json.loads(line)
    except ValueError:
        continue
    if d.get("msg") != "ai_guess published" or not any(d.get("room", "").startswith(p) for p in prefixes):
        continue
    t = datetime.fromisoformat(d["ts"].replace("Z", "+00:00")).timestamp() - t1
    best = t if best is None or t < best else best
print("none" if best is None else f"{best:.1f}")
' "$t1" "$PROBE_PREFIX $DRILL_PREFIX")
demo_metric ai_ready_after_scale_up_s "$ready_s" s
demo_metric timers_resumed_after_scale_up_s "$resumed_s" s
demo_metric first_guess_after_scale_up_s "$first_guess_s" s
demo_metric ai_replicas_after "$(kc -n "$DEMO_NS" get deploy "$AI_DEPLOY" -o jsonpath='{.spec.replicas}')"
demo_check "AI workers Ready again" "$(_ai_ready && echo true || echo false)" "${ready_s} s after the scale-up"
demo_check "timers resumed (no room paused)" "$resumed" "${resumed_s} s after the scale-up"
demo_check "the AI guesses again" "$([[ $first_guess_s != none ]] && echo true || echo false)" "first guess ${first_guess_s} s after the scale-up$([[ -s $DEMO_TMP/ai-logs.err ]] && echo "; kubectl logs: $(head -c 200 "$DEMO_TMP/ai-logs.err" | tr '\n' ' ')")"

# --- players ------------------------------------------------------------------------------
wait_rounds_over "$(drill_rounds_now)"
probe_stop
drill_stop
outages=$(python3 -c "import json; print(json.load(open('$DEMO_TMP/probe.json'))['outages'])" 2>/dev/null || echo "?")
demo_check "no player disconnected by the AI outage" "$([[ $outages == 0 ]] && echo true || echo false)" "$outages probe outages"
probe_server_is_game

# The drill's own checks, except "late": rounds frozen during the outage run longer on purpose.
if [[ -s $DEMO_TMP/drill.json ]]; then
  r=$(python3 - "$DEMO_TMP/drill.json" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1])); c = d["checks"]
strokes = c["duplicates"] + c["missing"] + c["lost"]
rest = {k: v for k, v in c.items() if k not in ("duplicates", "missing", "lost", "late") and v}
print(d["players"], d["roundsEnded"], d["strokesConfirmed"], c["duplicates"], c["missing"], c["lost"], strokes, c["late"],
      ",".join(f"{k}:{v}" for k, v in rest.items()) or "-")
EOF
  ) || r=""
  if [[ -n $r ]]; then
    read -r d_players d_rounds d_strokes d_dup d_miss d_lost d_bad d_late d_rest <<< "$r"
    demo_metric drill_players "$d_players"
    demo_metric drill_rounds_ended "$d_rounds"
    demo_metric drill_strokes_confirmed "$d_strokes"
    demo_metric drill_rounds_longer_than_35s "$d_late" # expected: the rounds paused by the outage
    demo_check "0 lost strokes (drill: duplicate / missing / lost)" "$([[ $d_bad == 0 && $d_strokes -gt 0 ]] && echo true || echo false)" "$d_dup / $d_miss / $d_lost of $d_strokes confirmed"
    demo_check "drill client checks except late rounds (round ends, errors, close codes)" "$([[ $d_rest == - ]] && echo true || echo false)" "$d_rest"
  else
    demo_check "drill report readable" false "see $DEMO_TMP/drill.json"
  fi
else
  demo_check "drill report written" false "see $DEMO_TMP/drill.log"
fi
ai_outage_hook end
demo_end
