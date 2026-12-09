# shellcheck shell=bash
# Helpers for the game-server demos 2, 4 and 8 (lane A, P3-4). Source after demo-lib.sh:
#   game_mode               GAME_MODE = game (drawguess/game-server) or stub, from the deployment
#   game_tag                the image tag the release runs now (label app.kubernetes.io/version)
#   redis_cli <args...>     redis-cli in the cluster's Redis pod
#   ai_ensure               an AI heartbeat for the rounds to run: a worker in the cluster if one
#                           beats, else tools/fake-ai on the host (P_CORRECT=0: every round runs to
#                           its end) through a port-forward to the cluster's Redis; metric ai_source
#   drill_start <rooms> <players> <max s> [drill args...] / drill_stop / drill_record
#                           services/game-server/scripts/drill.ts through the Ingress: players with an
#                           outbox, checked for lost / missing / duplicate strokes (the probe is not)
#   drill_rooms_drawing     how many drill rooms are in a drawing, unpaused round now
#   wait_drawing            fail the demo unless every drill room is drawing within 60 s (no empty run)
#   game_upgrade [args...]  helm upgrade as `make deploy` does (values-<env>.yaml) plus the args, keeping
#                           the values the release was deployed with (--reset-then-reuse-values: new chart
#                           defaults, then the release's own --set values, e.g. a non-default image
#                           repository; plain --reuse-values would miss new chart defaults); back to a
#                           clean release: make deploy
#   game_on_exit <command>  restore step run on exit (also on failure), before the framework's cleanup
# In stub mode (the game-server runs drawguess/stub, e.g. deployed with
# --set gameServer.image.repository=drawguess/stub) the drill and the Redis counters mean
# nothing: their checks are recorded as skipped metrics, never as a PASS.
GAME_CHART="$REPO_ROOT/deploy/helm/drawguess"
GAME_DEPLOY=drawguess-game-server
# shellcheck disable=SC2034 # used by the demo scripts
GAME_SELECTOR=app.kubernetes.io/instance=drawguess,app.kubernetes.io/component=game-server
GAME_RESTORE=()
_game_exit() {
  local i idx=("${!GAME_RESTORE[@]}")
  # last registered first (like a stack): undo in the reverse order of doing
  for ((i = ${#idx[@]} - 1; i >= 0; i--)); do eval "${GAME_RESTORE[${idx[i]}]}" || warn "restore failed: ${GAME_RESTORE[${idx[i]}]}"; done
  _demo_cleanup
}
trap _game_exit EXIT
game_on_exit() { GAME_RESTORE+=("$1"); }
game_off_exit() { # game_off_exit <command>: done already, do not run it on exit
  local i
  for i in "${!GAME_RESTORE[@]}"; do [[ ${GAME_RESTORE[$i]} == "$1" ]] && unset 'GAME_RESTORE[i]'; done
  return 0 # (the last comparison may be false: not an error under set -e)
}

game_mode() {
  local image
  image=$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
  case $image in
    drawguess/game-server:*) GAME_MODE=game ;;
    drawguess/stub:*) GAME_MODE=stub; warn "game-server runs the stub image: drill and Redis checks are skipped" ;;
    *) die "unexpected game-server image $image" ;;
  esac
  demo_metric game_server_image "$image"
}
game_tag() { kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.template.metadata.labels.app\.kubernetes\.io/version}'; }

redis_cli() { kc -n "$DEMO_NS" exec drawguess-redis-0 -c redis -- redis-cli --no-auth-warning "$@"; }

_beat_moved() { local b; b=$(redis_cli GET ai:last_ok); [[ -n $b && $b != "$1" ]]; }
ai_ensure() {
  if [[ $GAME_MODE != game ]]; then demo_metric ai_source none; return; fi
  # A worker refreshes the heartbeat every second; a value that does not move is left over from
  # a stopped one (it lives 10 s).
  local beat
  beat=$(redis_cli GET ai:last_ok)
  if [[ -n $beat ]] && sleep 2.5 && _beat_moved "$beat"; then demo_metric ai_source worker; return; fi
  npm_install "$REPO_ROOT/tools/fake-ai" >/dev/null
  # kubectl itself in the background, not the kc function: the recorded pid must be kubectl's, or
  # the cleanup kills a subshell and leaves the forward holding the port
  command kubectl --context "$KUBE_CONTEXT" -n "$DEMO_NS" port-forward --address 127.0.0.1 svc/drawguess-redis 16391:6379 > "$DEMO_TMP/redis-pf.log" 2>&1 &
  local pf=$!
  DEMO_BG_PIDS+=("$pf")
  # our own forward is up when it says so (a leftover one on the same port would answer too)
  if ! wait_for 15 grep -q 'Forwarding from' "$DEMO_TMP/redis-pf.log" || ! kill -0 "$pf" 2>/dev/null; then
    die "port-forward to the cluster Redis failed (port 16391 taken?): $(cat "$DEMO_TMP/redis-pf.log")"
  fi
  (cd "$REPO_ROOT/tools/fake-ai" && REDIS_URL=redis://127.0.0.1:16391 MODE=ok P_CORRECT=0 exec node src/main.js) > "$DEMO_TMP/fake-ai.log" 2>&1 &
  DEMO_BG_PIDS+=("$!")
  local b0
  b0=$(redis_cli GET ai:last_ok)
  wait_for 15 _beat_moved "$b0" ||
    die "fake-ai wrote no heartbeat: $(tail -5 "$DEMO_TMP/fake-ai.log" | tr '\n' ' ')"
  sleep 3 # the game-servers' AI breakers (open while there was no heartbeat) close before rounds start
  demo_metric ai_source fake-ai-on-host
  AI_STEADY=$(date -u +%Y-%m-%dT%H:%M:%SZ) # breaker openings before this are the gap before the fake AI
}

drill_start() {
  local rooms=$1 players=$2 seconds=$3 host=localhost
  shift 3
  [[ $DEMO_ENV == prod ]] && host=prod.localhost
  DRILL_ROOMS=$rooms
  DRILL_PREFIX="demo$DEMO_N-$(date +%s)"
  if [[ $GAME_MODE != game ]]; then return; fi
  npm_install "$REPO_ROOT/services/game-server" >/dev/null
  node "$REPO_ROOT/services/game-server/scripts/drill.ts" --url "ws://$host:8080/ws" --rooms "$rooms" --players "$players" \
    --seconds "$seconds" --prefix "$DRILL_PREFIX" --out "$DEMO_TMP/drill.json" "$@" > /dev/null 2> "$DEMO_TMP/drill.log" &
  DRILL_PID=$!
  DEMO_BG_PIDS+=("$DRILL_PID")
}
drill_stop() {
  [[ -n ${DRILL_PID:-} ]] || return 0
  kill -TERM "$DRILL_PID" 2>/dev/null || true
  wait "$DRILL_PID" 2>/dev/null || true # its exit code is 1 when a check fails: drill_record reports that
  cp "$DEMO_TMP/drill.json" "$REPO_ROOT/results/demos/drill-last.json" 2>/dev/null || true
}

# game_probe_start <clients> <max s>: probe_start (demo-lib.sh) in rooms of this run. The
# game-server keeps a match's seats for its roster until the match ends or has had nobody for
# 30 s, so the probe's fixed room names, played by the previous demo, can still be full.
game_probe_start() {
  require_tool node
  npm_install "$REPO_ROOT/tools/probe" >/dev/null
  local host=localhost
  [[ $DEMO_ENV == prod ]] && host=prod.localhost
  PROBE_PREFIX="demo$DEMO_N-probe-$(date +%s)"
  local room_size=6
  PROBE_ROOMS=$((($1 + room_size - 1) / room_size)) # rooms <prefix>-0.. (probe.js roomOf)
  node "$REPO_ROOT/tools/probe/src/probe.js" --url "ws://$host:8080/ws" --clients "$1" --duration "$2" \
    --room "$PROBE_PREFIX" --room-size "$room_size" > "$DEMO_TMP/probe.json" 2> "$DEMO_TMP/probe.log" &
  DEMO_PROBE_PID=$!
  DEMO_BG_PIDS+=("$DEMO_PROBE_PID")
}
# probe_outages_between <from ms> <to ms>: outages of the probe detected in [from, to) (epoch ms).
probe_outages_between() {
  python3 -c "import json; d = json.load(open('$DEMO_TMP/probe.json')); print(sum(1 for o in d['detail'] if $1 <= o['detectedAt'] < $2))" 2>/dev/null || echo "?"
}
now_ms() { date +%s%3N; }

# The round each drill room is in now ("room round" lines), and waiting until all of those rounds
# have ended: the drill checks a canvas only at a round's end, so a demo must outlast them.
drill_rounds_now() {
  local i
  [[ $GAME_MODE == game ]] || return 0
  for ((i = 0; i < DRILL_ROOMS; i++)); do echo "$DRILL_PREFIX-$i $(redis_cli HGET "room:$DRILL_PREFIX-$i:state" round)"; done
}
# probe_rounds_now: the same marks for the probe's rooms (game_probe_start).
probe_rounds_now() {
  local i
  [[ $GAME_MODE == game ]] || return 0
  for ((i = 0; i < ${PROBE_ROOMS:-0}; i++)); do echo "$PROBE_PREFIX-$i $(redis_cli HGET "room:$PROBE_PREFIX-$i:state" round)"; done
}
_rounds_over() {
  local room r cur ph
  while read -r room r; do
    read -r cur ph <<< "$(redis_cli HMGET "room:$room:state" round phase | paste -sd' ')"
    [[ ${cur:-0} -gt ${r:-0} || $ph != drawing ]] || return 1
  done <<< "$1"
}
# shellcheck disable=SC2034 # ROUNDS_OVER is read by demo-4.sh
wait_rounds_over() {
  [[ $GAME_MODE == game ]] || return 0
  ROUNDS_OVER=true
  wait_for 75 _rounds_over "$1" || { ROUNDS_OVER=false; warn "rounds still running 75 s later"; }
  sleep 3 # round_end delivered, views taken
}
drill_rooms_drawing() {
  local i n=0 s
  for ((i = 0; i < DRILL_ROOMS; i++)); do
    s=$(redis_cli HMGET "room:$DRILL_PREFIX-$i:state" phase paused | paste -sd' ')
    [[ $s == "drawing "* && $s != *" 1" ]] && n=$((n + 1))
  done
  echo "$n"
}
wait_drawing() {
  [[ $GAME_MODE == game ]] || return 0
  wait_for 60 _all_drawing || die "not every drill room reached a running round in 60 s: $(tail -3 "$DEMO_TMP/drill.log" | tr '\n' ' ')"
}
_all_drawing() { [[ $(drill_rooms_drawing) -ge $DRILL_ROOMS ]]; } # a function: wait_for re-runs it on every poll
# probe_rooms_drawing: the same count for the probe's rooms (game_probe_start).
probe_rooms_drawing() {
  local i n=0 s
  for ((i = 0; i < ${PROBE_ROOMS:-0}; i++)); do
    s=$(redis_cli HMGET "room:$PROBE_PREFIX-$i:state" phase paused | paste -sd' ')
    [[ $s == "drawing "* && $s != *" 1" ]] && n=$((n + 1))
  done
  echo "$n"
}
_probe_all_drawing() { [[ $(probe_rooms_drawing) -ge ${PROBE_ROOMS:-0} ]]; }
# drill_record: the drill's numbers and checks (stroke integrity, client rules); "skipped" in stub mode.
drill_record() {
  if [[ $GAME_MODE != game ]]; then demo_metric drill skipped; return; fi
  [[ -s $DEMO_TMP/drill.json ]] || { demo_check "drill report written" false "see $DEMO_TMP/drill.log"; return; }
  local r
  r=$(python3 - "$DEMO_TMP/drill.json" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1])); c = d["checks"]; o = d["offline"]
strokes = c["duplicates"] + c["missing"] + c["lost"]
rest = {k: v for k, v in c.items() if k not in ("duplicates", "missing", "lost") and v}
late = ",".join(f"{l['round']}:{l['ms']}/{l.get('wallMs', '?')}" for l in d["details"]["late"]) or "-"
print(d["players"], d["roundsEnded"], d["strokesConfirmed"], d["outages"], d["reconnectToStateMs"]["max"] or 0,
      o.get("offlineDrawn", 0), o.get("offlineConfirmed", 0), o.get("droppedWhileAway", 0), o.get("resentKnown", 0),
      c["duplicates"], c["missing"], c["lost"], strokes, late, d.get("roundWallShortMaxMs", "?"),
      ",".join(f"{k}:{v}" for k, v in rest.items()) or "-")
EOF
  ) || { demo_check "drill report readable" false "see $DEMO_TMP/drill.json"; return; }
  read -r DRILL_PLAYERS DRILL_ROUNDS_ENDED DRILL_STROKES DRILL_OUTAGES DRILL_RECONNECT_MAX d_off d_offok d_dropped d_resent d_dup d_miss d_lost d_strokes d_late d_wall_short d_rest <<< "$r"
  demo_metric drill_players "$DRILL_PLAYERS"
  demo_metric drill_rounds_ended "$DRILL_ROUNDS_ENDED"
  demo_metric drill_strokes_confirmed "$DRILL_STROKES"
  demo_metric drill_outages "$DRILL_OUTAGES"
  demo_metric drill_reconnect_to_state_max_ms "$DRILL_RECONNECT_MAX" ms
  demo_metric drill_offline_drawn "$d_off"
  demo_metric drill_offline_confirmed "$d_offok"
  demo_metric drill_dropped_while_away "$d_dropped"
  demo_metric drill_resent_known "$d_resent"
  # Counted over the strokes the server confirmed; strokes drawn while away in a round that ended
  # meanwhile are dropped by design (drill_dropped_while_away), not lost.
  demo_check "0 lost strokes (drill: duplicate / missing / lost)" "$([[ $d_strokes == 0 && $DRILL_STROKES -gt 0 ]] && echo true || echo false)" "$d_dup / $d_miss / $d_lost of $DRILL_STROKES confirmed; $d_dropped dropped with their ended round"
  demo_check "drill client checks (round ends, recovery, errors, close codes)" "$([[ $d_rest == - ]] && echo true || echo false)" "$d_rest"
  # Rounds that ended late (> 35 + 3 s on both clocks: room/round:monotonic ms/wall ms), how much
  # shorter a round was on the wall clock than on the monotonic one at most (the wall clock's steps
  # back within a round; WSL 2 can step it back ~1.4 s every ~30 s), and
  # whether the AI breaker paused the timers meanwhile (a heartbeat gap pauses every room at once),
  # from the game-server pods still running.
  demo_metric drill_late_rounds "$d_late"
  demo_metric drill_round_wall_short_max_ms "$d_wall_short" ms
  demo_metric ai_breaker_opened "$(kc -n "$DEMO_NS" logs -l "$GAME_SELECTOR" --since-time="${AI_STEADY:-$(date -u -d "@${DEMO_T0%.*}" +%Y-%m-%dT%H:%M:%SZ)}" --tail=-1 2>/dev/null | grep -c 'AI circuit open' || true)"
}

# How many clients of C's probe lived through an outage (a demo that disrupted nobody proves nothing).
probe_affected() { python3 -c "import json; print(json.load(open('$DEMO_TMP/probe.json'))['affectedClients'])" 2>/dev/null || echo 0; }

# probe_server_is_game: a check that every probe player talked to the real game-server (a reply
# from a stub pod would show as "game,stub").
probe_server_is_game() {
  local s
  s=$(python3 -c "import json; print(json.load(open('$DEMO_TMP/probe.json'))['server'])" 2>/dev/null || echo "?")
  [[ $GAME_MODE == game ]] || return 0
  demo_check "every probe player was served by the game-server" "$([[ $s == game ]] && echo true || echo false)" "server $s"
}

game_upgrade() {
  # the values reused are the latest revision's, even a failed one (e.g. demo 8's bad release)
  [[ $(hc status drawguess -n "$DEMO_NS" 2>/dev/null) == *"STATUS: deployed"* ]] || warn "the release's latest revision is not deployed: its values are reused (make deploy for a clean one)"
  hc upgrade drawguess "$GAME_CHART" -n "$DEMO_NS" --reset-then-reuse-values -f "$GAME_CHART/values-$DEMO_ENV.yaml" "$@"
}

# require_hpa_owns_replicas: stop when the demo's own `helm upgrade` (or demo 8's rollback) would
# change an HPA's count (D18): a stored revision still sets `replicas` for a Deployment its HPA scales
# (chart 0.1.0: an upgrade from it deletes the field with players on, down to 1 replica, and a
# rollback to it sets it again), or the revision the upgrade starts from has a fixed `replicas` for
# a Deployment the upgrade's own rendering (the chart with the release's values, as game_upgrade)
# gives an HPA. Used by demos 4, 8.
require_hpa_owns_replicas() {
  local revs rendered pinned targets=()
  revs=$(helm_pinned_revisions drawguess "$DEMO_NS") || die "could not read the release Secrets of drawguess in $DEMO_NS"
  [[ -z $revs ]] || die "revision(s) $revs of drawguess store replicas for Deployments their HPA scales (D18): run make deploy once (it removes them from the stored manifests), then this demo"
  rendered=$(hc get values drawguess -n "$DEMO_NS" -o yaml |
    hc template drawguess "$GAME_CHART" -n "$DEMO_NS" -f - -f "$GAME_CHART/values-$DEMO_ENV.yaml") ||
    die "could not render the chart with the release's values"
  mapfile -t targets < <(manifest_hpa_targets <<< "$rendered")
  pinned=$(hpa_pinned_deploys drawguess "$DEMO_NS" "${targets[@]}") || die "could not read the release history of drawguess in $DEMO_NS"
  [[ -z $pinned ]] || die "the demo's upgrade would turn the HPA on for $(paste -sd' ' <<< "$pinned") (fixed replicas now, D18): run make deploy first, then this demo"
}

# gs_replicas: the game-server's wanted replica count now (the HPA's, when it is enabled).
gs_replicas() { local r; r=$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.replicas}') || return 1; echo "${r:-?}"; }
# hpa_at_rest: the game-server HPA (if any) is at its minimum, wants no other count, and last
# scaled $1 s ago or more (default 60). New pods use more CPU while they start, so right after a
# scale the HPA often scales again (used by demo 8).
hpa_at_rest() {
  local h cur min want last t
  h=$(kc -n "$DEMO_NS" get hpa "$GAME_DEPLOY" --ignore-not-found -o jsonpath='{.status.currentReplicas}|{.spec.minReplicas}|{.status.desiredReplicas}|{.status.lastScaleTime}') || return 1
  [[ -n $h ]] || return 0 # no HPA
  IFS='|' read -r cur min want last <<< "$h"
  min=${min:-1} # autoscaling/v2 default
  [[ -n $cur && $cur == "$min" && $want == "$min" ]] || return 1
  [[ -n $last ]] || return 0
  t=$(date -d "$last" +%s 2>/dev/null) || return 1
  (( $(date +%s) - t >= ${1:-60} ))
}

# game_sampler_start / game_sampler_stop / game_sampler_short <deployment>: every 0.5 s, how far
# each Deployment's ready count was below its replica count at that moment (the HPA may change
# the replica count meanwhile, so comparing with the final count would be wrong). 0 = never short.
game_sampler_start() {
  # '|'-separated: readyReplicas is absent (not 0) when no pod is Ready. A scale-out by the HPA
  # raises the replica count before its new pods can be Ready, so the count is capped at the one
  # seen first: only pods that were wanted already count as missing.
  ( declare -A short=() first=()
    while [ ! -e "$DEMO_TMP/gsampler.stop" ]; do
      while IFS='|' read -r name want ready; do
        [[ -n $name ]] || continue
        first[$name]=${first[$name]:-${want:-0}}
        ((want > first[$name])) && want=${first[$name]}
        gap=$(( ${want:-0} - ${ready:-0} ))
        if [[ -z ${short[$name]:-} || $gap -gt ${short[$name]} ]]; then short[$name]=$gap; fi
      done < <(kc -n "$DEMO_NS" get deploy -o jsonpath='{range .items[*]}{.metadata.name}|{.spec.replicas}|{.status.readyReplicas}{"\n"}{end}')
      sleep 0.5
    done
    for name in "${!short[@]}"; do printf '%s %s\n' "$name" "${short[$name]}"; done > "$DEMO_TMP/gsampler.txt"
  ) &
  GAME_SAMPLER_PID=$!
  DEMO_BG_PIDS+=("$GAME_SAMPLER_PID")
}
game_sampler_stop() { touch "$DEMO_TMP/gsampler.stop"; wait "$GAME_SAMPLER_PID" 2>/dev/null || true; }
game_sampler_short() { awk -v n="$1" '$1 == n { print $2 }' "$DEMO_TMP/gsampler.txt" 2>/dev/null || true; }

# node_untag <image...>: remove these image names from every k3d node (k3d image import copies
# them to each). Only the names: `crictl rmi` would delete the image itself, which the other tag
# of the same image (the release's own) still needs.
node_untag() {
  local n
  for n in $(docker ps --format '{{.Names}}' | grep -E "^k3d-$CLUSTER_NAME-(server|agent)-[0-9]+$"); do
    docker exec "$n" ctr -n k8s.io images rm "${@/#/docker.io/}" >/dev/null 2>&1 || true
  done
}
