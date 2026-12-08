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
wait_rounds_over "$(drill_rounds_now)" # the rounds running after the rollout have ended (checked)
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
  demo_check "rounds were running during the rollout" "$([[ ${drawing:-0} -gt 0 && ${DRILL_ROUNDS_ENDED:-0} -gt 0 ]] && echo true || echo false)" \
    "${drawing:-0} drill rooms drawing at the upgrade, ${DRILL_ROUNDS_ENDED:-0} rounds ended"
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
