#!/usr/bin/env bash
# make demo-4: update during play (docs/demo-scenarios.md #4, G3).
# While C's probe and lane A's drill play through the Ingress, `helm upgrade` the release to a new
# image tag. There is no registry: the new tag is the images the release runs now, tagged again
# (<tag>-u<time>) and imported into the nodes, so the same code rolls out as a new version. Every
# Deployment rolls (one tag for all images). The success criterion is the interrupted-round count
# (Redis `stats:rounds_interrupted`, D6: all pods together) unchanged; the Prometheus metric is
# recorded beside it. Restores the old tag afterwards (not measured).
# Env: ENV, DEMO_UNOFFICIAL (demo-lib.sh).
source "$(dirname "$0")/demo-lib.sh"
source "$(dirname "$0")/demo-game.sh"

demo_begin 4 "Update during play: helm upgrade to a new image tag"
wait_for 120 deployments_ready || die "not every Deployment is fully ready after 120 s; fix that first (or: make deploy)"
game_mode
require_hpa_owns_replicas
gs_repo_before=$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
gs_repo_before=${gs_repo_before%:*}
old=$(game_tag)
[[ -n $old ]] || die "no version label on $GAME_DEPLOY"
new="${old%%-u*}-u$(date +%s)"
mapfile -t repos < <(kc -n "$DEMO_NS" get deploy -o jsonpath='{range .items[*]}{.spec.template.spec.containers[0].image}{"\n"}{end}' |
  sed -nE 's/^(drawguess\/[^:]+):.*/\1/p' | sort -u)
images=()
for r in "${repos[@]}"; do
  docker image inspect "$r:$old" >/dev/null 2>&1 || die "$r:$old is not in local Docker (make build)"
  docker tag "$r:$old" "$r:$new"
  images+=("$r:$new")
done
# undone last (restores run in reverse order), and only once the release no longer runs the new
# tag (if restoring the old tag failed, its pods still need these images)
game_on_exit "if [[ \$(game_tag) != $new ]]; then docker rmi ${images[*]} >/dev/null 2>&1; node_untag ${images[*]}; else warn 'release still on $new: its images are kept'; fi"
info "importing ${images[*]}"
k3d image import -c "$CLUSTER_NAME" "${images[@]}" >/dev/null 2>&1 || die "k3d image import failed"
demo_metric old_tag "$old"
demo_metric new_tag "$new"

ai_ensure
game_probe_start 30 400
drill_start 4 4 400
wait_drawing
# the probe's rooms too, so every probe player has a round running through the upgrade
if [[ $GAME_MODE == game ]]; then wait_for 60 _probe_all_drawing || warn "not every probe room is in a running round"; fi
sleep 5 # everyone joined: a room the probe left last time may count once on its first join
count() { local c; c=$(redis_cli GET stats:rounds_interrupted); echo "${c:-0}"; }
if [[ $GAME_MODE == game ]]; then
  base=$(count)
  drawing=$(drill_rooms_drawing)
  demo_metric rooms_drawing_at_upgrade "$drawing"
fi

game_sampler_start
game_on_exit "game_upgrade --set image.tag=$old --wait --timeout 5m >/dev/null"
info "helm upgrade to $new"
t0=$(now)
if game_upgrade --set image.tag="$new" --wait --timeout 5m > "$DEMO_TMP/upgrade.log" 2>&1; then upgraded=true; else upgraded=false; fi
for d in $(kc -n "$DEMO_NS" get deploy -o name); do kc -n "$DEMO_NS" rollout status "$d" --timeout=180s >/dev/null || upgraded=false; done
upgrade_s=$(elapsed "$t0")
gs_repo_after=$(kc -n "$DEMO_NS" get deploy "$GAME_DEPLOY" -o jsonpath='{.spec.template.spec.containers[0].image}')
gs_repo_after=${gs_repo_after%:*}
# the rounds running after the rollout have ended, the probe's rooms too (checked)
wait_rounds_over "$(drill_rounds_now && probe_rounds_now)"
probe_stop
drill_stop
game_sampler_stop

demo_metric upgrade_seconds "$upgrade_s" s
demo_check "helm upgrade completed" "$upgraded" "every Deployment rolled out in ${upgrade_s} s"
# app pods only (Deployments); Redis and PostgreSQL are StatefulSets on their own images
stale=$(kc -n "$DEMO_NS" get pods -l app.kubernetes.io/instance=drawguess --field-selector=status.phase=Running \
  -o jsonpath='{range .items[*]}{.metadata.ownerReferences[0].kind}|{.metadata.labels.app\.kubernetes\.io/version}|{.metadata.deletionTimestamp}{"\n"}{end}' |
  awk -F'|' -v t="$new" '$1 == "ReplicaSet" && $2 != t && $3 == ""' | wc -l) # (terminating pods excluded)
demo_check "every running pod is the new version" "$([[ $stale == 0 ]] && echo true || echo false)" "$stale pods not on $new"
# same code, new tag: the upgrade must not swap the game-server image (e.g. to the stub)
demo_check "game-server image repository unchanged" "$([[ $gs_repo_after == "$gs_repo_before" ]] && echo true || echo false)" "$gs_repo_before -> $gs_repo_after"
for d in $(kc -n "$DEMO_NS" get deploy -o jsonpath='{.items[*].metadata.name}'); do
  gap=$(game_sampler_short "$d")
  demo_metric "max_short_${d#drawguess-}" "${gap:-?}"
  demo_check "${d#drawguess-} never below its replicas" "$([[ ${gap:-1} -le 0 ]] && echo true || echo false)" "at most ${gap:-?} ready pods short of the replica count at that moment (maxUnavailable 0)"
done
demo_check "the rollout reached players" "$([[ $(probe_affected) -gt 0 ]] && echo true || echo false)" "$(probe_affected) probe clients lived through an outage"

if [[ $GAME_MODE == game ]]; then
  after=$(count)
  demo_metric rounds_interrupted_before "$base"
  demo_metric rounds_interrupted_after "$after"
  window=$(printf '%.0f' "$(elapsed "$t0")")
  # in this shell, not $(...): prom_query starts a port-forward and records its pid for cleanup
  prom_query "sum(increase(drawguess_rounds_interrupted_total[$((window + 30))s]))" > "$DEMO_TMP/prom.txt"
  demo_metric prom_rounds_interrupted_increase "$(cat "$DEMO_TMP/prom.txt")"
  demo_check "rounds_interrupted unchanged" "$([[ $after == "$base" ]] && echo true || echo false)" "Redis stats:rounds_interrupted $base -> $after"
  drill_record
  demo_check "rounds running after the rollout ended within 75 s" "${ROUNDS_OVER:-false}" "drill and probe rooms"
  demo_check "rounds were running during the rollout" "$([[ ${drawing:-0} -gt 0 && ${DRILL_ROUNDS_ENDED:-0} -gt 0 ]] && echo true || echo false)" \
    "${drawing:-0} drill rooms drawing at the upgrade, ${DRILL_ROUNDS_ENDED:-0} rounds ended"
  # D6 from the players' side: every round a probe player saw start also ended for it (round_end,
  # or the state after a reconnect). The round still drawing at the probe's stop is not counted, so
  # the probe's rooms were waited for above; the rounds ended, summed over the players, must be at
  # least one per player (one per player when every probe room was drawing at the upgrade).
  pr=$(python3 - "$DEMO_TMP/probe.json" <<'EOF'
import json, sys
s = json.load(open(sys.argv[1]))
r = s.get("rounds") or {}
n = lambda k, dflt=0: dflt if r.get(k) is None else int(r[k])
d = ",".join(f"c{x['client']}:r{x['round']}" for x in (r.get("unendedDetail") or [])[:5]) or "-"
print(int(s.get("clients") or 0), n("started"), n("ended"), n("endedFromState"), n("unended", -1), d)
EOF
  ) || pr="0 0 0 0 -1 -"
  read -r pr_clients pr_started pr_ended pr_state pr_unended pr_detail <<< "$pr"
  demo_check "every round a probe player saw start also ended" \
    "$([[ $pr_unended == 0 && $pr_clients -gt 0 && $pr_ended -ge $pr_clients ]] && echo true || echo false)" \
    "$pr_unended unended, $pr_ended ended of $pr_started seen starting by $pr_clients players ($pr_state ended by the state after a reconnect; first unended: $pr_detail)"
else
  demo_metric rounds_interrupted skipped
  drill_record
fi

info "restoring tag $old"
if game_upgrade --set image.tag="$old" --wait --timeout 5m >/dev/null; then
  game_off_exit "game_upgrade --set image.tag=$old --wait --timeout 5m >/dev/null"
else
  warn "restoring tag $old failed: retried on exit"
fi
demo_end
