#!/usr/bin/env bash
# make demo-2: kill the game-server pod serving a room (docs/demo-scenarios.md #2, G2).
# While C's probe (30 players) and lane A's drill (16 players with an outbox, checked for lost
# strokes) play through the Ingress, delete the pod that owns a drill room in a running round
# (`room:{id}:owner`). Measures how fast its replacement is Ready, how fast the players reconnect,
# and whether any stroke was lost or doubled. `kubectl delete pod` is graceful: the pod tells its
# players to reconnect (`--force` is too: it still sends SIGTERM). A hard kill (SIGKILL, the
# room's lease taken over after 2 s) was measured in P2-3 with crictl.
# Env: ENV, DEMO_UNOFFICIAL (demo-lib.sh).
source "$(dirname "$0")/demo-lib.sh"
source "$(dirname "$0")/demo-game.sh"

demo_begin 2 "Kill the game-server pod serving a room"
wait_for 120 deployments_ready || die "not every Deployment is fully ready after 120 s; fix that first (or: make deploy)"
game_mode
ai_ensure

game_probe_start 30 300
drill_start 4 4 300
wait_drawing
sleep 3 # every player in, a few strokes drawn

victim=
if [[ $GAME_MODE == game ]]; then
  for ((i = 0; i < DRILL_ROOMS; i++)); do
    s=$(redis_cli HMGET "room:$DRILL_PREFIX-$i:state" phase paused | paste -sd' ')
    [[ $s == "drawing "* && $s != *" 1" ]] || continue
    victim=$(redis_cli GET "room:$DRILL_PREFIX-$i:owner")
    [[ -n $victim ]] && { room="$DRILL_PREFIX-$i"; break; }
  done
  [[ -n $victim ]] || die "no drill room has an owner in a running round"
  kc -n "$DEMO_NS" get pod "$victim" >/dev/null || die "owner $victim of $room is not a pod in $DEMO_NS"
  info "room $room is served by $victim"
else
  victim=$(kc -n "$DEMO_NS" get pods -l "$GAME_SELECTOR" -o jsonpath='{.items[0].metadata.name}') # stub: any pod
fi
before=" $(kc -n "$DEMO_NS" get pods -l "$GAME_SELECTOR" -o jsonpath='{.items[*].metadata.name}') "

# A replacement = a game-server pod that did not exist before the kill, Ready.
new_ready() {
  local name ready
  while read -r name ready; do
    [[ $before == *" $name "* ]] && continue
    [[ $ready == True ]] && { echo "$name"; return 0; }
  done < <(kc -n "$DEMO_NS" get pods -l "$GAME_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}')
  return 1
}
# Recovered = a replacement is Ready, or the HPA lowered the replica count meanwhile (then the
# ReplicaSet makes no replacement): the victim is gone and every wanted pod is Ready.
victim_gone() { ! kc -n "$DEMO_NS" get pod "$victim" >/dev/null 2>&1; }
recovered() {
  if new_ready >/dev/null; then how=replacement; return 0; fi
  local want ready
  IFS='|' read -r want ready <<< "$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}')"
  if [[ ${want:-0} -lt $replicas_before && ${ready:-0} -ge ${want:-1} ]] && victim_gone; then how=hpa-scaled-in; return 0; fi
  return 1
}

info "deleting $victim"
IFS='|' read -r replicas_before ready_before <<< "$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}')"
how=none
t0=$(now)
kc -n "$DEMO_NS" delete pod "$victim" --wait=false > "$DEMO_TMP/delete.log" 2>&1 || die "kubectl delete pod $victim failed: $(cat "$DEMO_TMP/delete.log")"
if wait_for 60 recovered; then ready_s=$(elapsed "$t0"); replaced=true; else ready_s=60; replaced=false; fi
demo_metric recovered_by "$how"
demo_metric replicas_before_after "$replicas_before -> $(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.replicas}')"
wait_for 60 victim_gone || warn "$victim still exists 60 s later"
wait_for 60 deployments_ready || warn "Deployments not fully ready 60 s after the kill"
full_s=$(elapsed "$t0")
IFS='|' read -r want_after ready_after <<< "$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.replicas}|{.status.readyReplicas}')"
# the rounds running now (after the recovery) must end before the drill stops: it checks each
# canvas when its round ends (rounds that ended earlier are checked already)
wait_rounds_over "$(drill_rounds_now)"
probe_stop
drill_stop
affected=$(probe_affected)

demo_metric replacement_ready_s "$ready_s" s
demo_metric deployments_ready_s "$full_s" s
demo_check "replacement pod Ready < 30 s (or the HPA's lower count all Ready)" "$([[ $replaced == true ]] && awk -v s="$ready_s" 'BEGIN { print (s < 30) ? "true" : "false" }' || echo false)" "${ready_s} s after the delete ($how)"
demo_check "game-server back to its wanted count, all Ready" "$([[ ${ready_after:-0} -ge ${want_after:-1} ]] && echo true || echo false)" "${ready_before:-?} ready before; ${ready_after:-0} of ${want_after:-?} after"
demo_check "the kill reached players" "$([[ $affected -gt 0 ]] && echo true || echo false)" "$affected probe clients lived through an outage"
drill_record
if [[ $GAME_MODE == game ]]; then
  # any pod holds any player's socket: drill players on the victim are likely, not certain
  demo_metric drill_players_reached "${DRILL_OUTAGES:-0}"
  if [[ ${DRILL_OUTAGES:-0} -gt 0 ]]; then
    demo_check "drill players back to a state < 5 s" "$([[ -n ${DRILL_RECONNECT_MAX:-} && $DRILL_RECONNECT_MAX -lt 5000 ]] && echo true || echo false)" "max ${DRILL_RECONNECT_MAX:-?} ms from losing the connection"
  else
    demo_metric drill_reconnect_check skipped # no drill player was on the victim
  fi
fi
demo_end
