#!/usr/bin/env bash
# make demo-8: bad release + rollback (docs/demo-scenarios.md #8, G1).
# While C's probe and lane A's drill play through the Ingress (the drill cuts its own sockets every
# ~10 s, so new connections keep arriving while the bad release is out), `helm upgrade` the
# game-server to a release whose /readyz never passes: the stub image with FAIL_READY=1 (kept for
# this demo, services/stub/README.md; the image is swapped, the game-server code is not broken).
# The rollout stalls (maxUnavailable 0): the bad pod runs but is never Ready nor an endpoint, so no
# player reaches it. Then `helm rollback` to the revision before; "healthy" = the game-server
# rollout complete and no pod of the bad release left, timed from the rollback command.
# Env: DEMO_STALL_S (default 30): how long the bad release stays out. ENV, DEMO_UNOFFICIAL.
source "$(dirname "$0")/demo-lib.sh"
source "$(dirname "$0")/demo-game.sh"

demo_begin 8 "Bad release + helm rollback"
wait_for 120 deployments_ready || die "not every Deployment is fully ready after 120 s; fix that first (or: make deploy)"
game_mode
require_hpa_owns_replicas
[[ $GAME_MODE == game ]] || warn "the game-server is the stub already: the bad release differs only by FAIL_READY"
tag=$(game_tag)
kc -n "$DEMO_NS" rollout status deploy/"$GAME_DEPLOY" --timeout=120s >/dev/null || die "the game-server rollout is not complete (a bad release left over?)"
# the revision to go back to: the deployed one (not a failed or superseded one left by an earlier run)
rev=$(hc history drawguess -n "$DEMO_NS" -o json | python3 -c "import json, sys; print([r['revision'] for r in json.load(sys.stdin) if r['status'] == 'deployed'][-1])")
demo_metric good_revision "$rev"
stall=${DEMO_STALL_S:-30}
# The bad release's image must be on the nodes, or its pod fails to pull instead of failing /readyz.
docker image inspect "drawguess/stub:$tag" >/dev/null 2>&1 || die "drawguess/stub:$tag is not in local Docker (make build)"
k3d image import -c "$CLUSTER_NAME" "drawguess/stub:$tag" >/dev/null 2>&1 || die "k3d image import of drawguess/stub:$tag failed"

# Start with the HPA at rest at its minimum: a scale-in left over from a previous demo stops
# game-server pods and their players reconnect (seen without this wait: started at 6, 3 at the
# bad release, 15 probe outages "while the bad release was out", all `server-reconnect`;
# presumably that scale-in, its time was not recorded). The
# rollback itself keeps the HPA's count (D18).
wait_for 240 hpa_at_rest 60 || warn "the game-server HPA did not rest at its minimum for 60 s within 240 s"
ai_ensure
game_probe_start 30 300
drill_start 4 4 300 --cut-every 10 --cut-ms 1000
wait_drawing
sleep 3

# Game-server pods: name, image, IP, Ready, container running since (empty = not running).
gs_pods() { kc -n "$DEMO_NS" get pods -l "$GAME_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name}|{.spec.containers[0].image}|{.status.podIP}|{.status.conditions[?(@.type=="Ready")].status}|{.status.containerStatuses[0].state.running.startedAt}|{.metadata.labels.pod-template-hash}|{.metadata.deletionTimestamp}{"\n"}{end}'; }
ready_ips() { kc -n "$DEMO_NS" get endpointslices -l kubernetes.io/service-name="$GAME_DEPLOY" -o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}{.addresses[0]}{"\n"}{end}'; }
# The bad release's pods: those of a pod template that did not exist before the upgrade (works
# whether the good release is the real game-server or the stub).
good_hashes=" $(gs_pods | cut -d'|' -f6 | sort -u | paste -sd' ') "
bad_pods() { gs_pods | awk -F'|' -v good="$good_hashes" 'index(good, " " $6 " ") == 0'; }

info "helm upgrade: game-server -> drawguess/stub:$tag with FAIL_READY=1 (no --wait: it would never finish)"
demo_metric gs_replicas_at_bad_release "$(gs_replicas)"
t_bad=$(now_ms)
game_upgrade --set image.tag="$tag" --set gameServer.image.repository=drawguess/stub --set-string gameServer.env.FAIL_READY=1 > "$DEMO_TMP/upgrade.log" 2>&1 ||
  die "helm upgrade of the bad release failed: $(tail -1 "$DEMO_TMP/upgrade.log")"
rollback_cmd="hc rollback drawguess $rev -n $DEMO_NS --wait --timeout 5m >/dev/null"
game_on_exit "$rollback_cmd"

# Watch the stalled rollout. Bad pods: never Ready, never a ready endpoint, but running (so it is
# /readyz that keeps them out, not a failed pull). Good pods: always ready endpoints (shows the
# endpoint query itself works).
bad_seen=0 bad_running=0 bad_ready=0 bad_endpoint=0 good_missing=0 samples=0 blind=0
end=$(( $(date +%s) + stall ))
while [ "$(date +%s)" -lt "$end" ]; do
  pods=$(gs_pods) || pods= # a failed query is a lost sample, not the end of the demo
  ips=$(ready_ips) || ips=
  n_bad=0 n_good_in=0
  while IFS='|' read -r _ image ip ready running hash deleting; do
    [[ -n $image ]] || continue
    if [[ $good_hashes != *" $hash "* ]]; then
      n_bad=$((n_bad + 1))
      [[ -n $running ]] && bad_running=$((bad_running + 1))
      [[ $ready == True ]] && bad_ready=$((bad_ready + 1))
      [[ -n $ip ]] && grep -qx "$ip" <<< "$ips" && bad_endpoint=$((bad_endpoint + 1))
    elif [[ $ready == True && -n $ip && -z $deleting ]]; then # (a terminating pod leaves the endpoints first)
      # (the two queries are not atomic: a pod the HPA just added may be missing once)
      if grep -qx "$ip" <<< "$ips"; then n_good_in=$((n_good_in + 1)); else good_missing=$((good_missing + 1)); fi
    fi
  done <<< "$pods"
  ((n_good_in == 0)) && blind=$((blind + 1)) # no good pod found in the endpoints: the query saw nothing
  ((n_bad > bad_seen)) && bad_seen=$n_bad
  samples=$((samples + 1))
  sleep 1
done
good_ready=$(gs_pods | awk -F'|' -v good="$good_hashes" 'index(good, " " $6 " ") > 0 && $4 == "True"' | wc -l)

info "helm rollback to revision $rev"
marks=$(drill_rounds_now)
rb_from=$(gs_replicas) || rb_from='?'
demo_metric gs_replicas_before_rollback "$rb_from"
t_rb=$(now_ms)
t0=$(now)
hc rollback drawguess "$rev" -n "$DEMO_NS" > "$DEMO_TMP/rollback.log" 2>&1 || warn "helm rollback: $(tail -1 "$DEMO_TMP/rollback.log")"
healthy() { kc -n "$DEMO_NS" rollout status deploy/"$GAME_DEPLOY" --timeout=1s >/dev/null 2>&1 && [[ -z $(bad_pods) ]] && deployments_ready; }
if wait_for 90 healthy; then healthy_s=$(elapsed "$t0"); recovered=true; else healthy_s=90; recovered=false; fi
[[ $recovered == true ]] && game_off_exit "$rollback_cmd" # else: roll back once more on exit
rb_to=$(gs_replicas) || rb_to='?'
demo_metric gs_replicas_after_rollback "$rb_to"
sleep 8 # players reconnect after any pod the rollback stopped (preStop 5 s, then `reconnect`)
wait_rounds_over "$marks"
probe_stop
drill_stop

demo_metric stall_seconds "$stall" s
demo_metric bad_pods_seen "$bad_seen"
demo_metric good_pods_ready_during_stall "$good_ready"
demo_metric healthy_after_rollback_s "$healthy_s" s
demo_check "the bad release was rolled out (a bad pod existed)" "$([[ $bad_seen -gt 0 ]] && echo true || echo false)" "$bad_seen bad pods"
demo_check "bad pods ran (failing /readyz, not a failed pull)" "$([[ $bad_running -gt 0 ]] && echo true || echo false)" "running in $bad_running pod samples"
demo_check "bad pods never Ready" "$([[ $bad_ready == 0 ]] && echo true || echo false)" "$bad_ready of $samples samples"
demo_metric good_pod_samples_missing_from_endpoints "$good_missing"
demo_check "bad pods never a ready endpoint (no traffic)" "$([[ $bad_endpoint == 0 && $blind == 0 ]] && echo true || echo false)" \
  "$bad_endpoint bad pod samples in the endpoints; $blind samples with no good pod found there (should be 0)"
demo_check "healthy < 60 s after helm rollback" "$([[ $recovered == true ]] && awk -v s="$healthy_s" 'BEGIN { print (s < 60) ? "true" : "false" }' || echo false)" "${healthy_s} s"
during=$(probe_outages_between "$t_bad" "$t_rb")
after=$(probe_outages_between "$t_rb" 99999999999999)
demo_metric probe_outages_during_bad_release "$during"
demo_metric probe_outages_after_rollback "$after"
# "No user-visible errors" covers the rollback too. Fewer game-server replicas after the rollback
# than before mean pods were stopped: an HPA scale-in, or a rollback to a revision that sets
# `replicas` (D18; require_hpa_owns_replicas refuses to start on such a revision).
demo_check "no probe player saw an outage while the bad release was out" "$([[ $during == 0 ]] && echo true || echo false)" "$during outages in ${stall} s"
demo_check "no probe player saw an outage after the rollback" "$([[ $after == 0 ]] && echo true || echo false)" "$after outages$([[ $rb_from =~ ^[0-9]+$ && $rb_to =~ ^[0-9]+$ && $rb_to -lt $rb_from ]] && echo "; game-server replicas $rb_from -> $rb_to across the rollback (an HPA scale-in, or D18)")"
probe_server_is_game
drill_record
if [[ $GAME_MODE == game ]]; then
  # the drill's own cuts reconnect throughout the bad release: every new connection found a good pod
  demo_check "drill reconnects back to a state < 5 s" "$([[ -n ${DRILL_RECONNECT_MAX:-} && $DRILL_RECONNECT_MAX -lt 5000 ]] && echo true || echo false)" "max ${DRILL_RECONNECT_MAX:-?} ms over ${DRILL_OUTAGES:-?} reconnects"
fi
demo_end
