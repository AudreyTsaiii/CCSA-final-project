#!/usr/bin/env bash
# make demo-1: one-command deploy on a fresh cluster (docs/demo-scenarios.md #1, G1).
# Runs `make deploy ENV=<env>` (scripts/deploy.sh) into a namespace that does not exist yet,
# with its output on screen, and measures: the whole deploy (helm --wait), when each
# component's pods became Ready (the order the audience sees), and how many images had to be
# imported. Checks the namespace, ConfigMap and Secret, StatefulSets with Bound PVCs, every
# Deployment Ready, the frontend through the Ingress, and players joining over /ws.
#
# Full demo: a fresh cluster, `make cluster-down cluster-up monitoring build`, then this.
# On an existing cluster DEMO_RESET=1 first deletes namespace drawguess-<env> (its data too).
# Env: ENV, DEMO_UNOFFICIAL, DEMO_RESET=1.
source "$(dirname "$0")/demo-lib.sh"

demo_begin 1 "One-command deploy on a fresh cluster" --fresh

if kc get ns "$DEMO_NS" >/dev/null 2>&1; then
  [[ ${DEMO_RESET:-0} == 1 ]] ||
    die "$DEMO_NS already exists; demo 1 deploys from scratch: recreate the cluster (make cluster-down cluster-up monitoring build), or DEMO_RESET=1 to delete $DEMO_NS and its data"
  info "DEMO_RESET=1: deleting release drawguess and namespace $DEMO_NS (PVCs included)"
  hc uninstall drawguess -n "$DEMO_NS" --wait >/dev/null 2>&1 || true
  kc delete ns "$DEMO_NS" --wait --timeout=300s >/dev/null
fi

# Context for the numbers: a cluster created minutes ago still has to import our images.
created=$(kc get node "k3d-${CLUSTER_NAME}-server-0" -o jsonpath='{.metadata.creationTimestamp}')
demo_metric cluster_age_s "$(( $(date +%s) - $(date -d "$created" +%s) ))" s
if kc get crd servicemonitors.monitoring.coreos.com >/dev/null 2>&1; then mon=true; else mon=false; fi
demo_metric monitoring_installed "$mon"
[[ $mon == true ]] || warn "kube-prometheus-stack not installed: no ServiceMonitors / alert rules (make monitoring first)"

info "make deploy ENV=$DEMO_ENV"
t0=$(now)
t0_epoch=$(date +%s)
if "$REPO_ROOT/scripts/deploy.sh" "$DEMO_ENV" 2>&1 | tee "$DEMO_TMP/deploy.log"; then deployed=true; else deployed=false; fi
deploy_s=$(elapsed "$t0")
demo_image

demo_metric deploy_seconds "$deploy_s" s
demo_metric images_imported "$(sed -nE 's/.*importing ([0-9]+) image.*/\1/p' "$DEMO_TMP/deploy.log" | head -1 | grep . || echo 0)"
demo_check "make deploy succeeded" "$deployed" "helm upgrade --install --wait, ${deploy_s} s"

# When each component became Ready, from the pods' own Ready conditions (1 s resolution).
kc -n "$DEMO_NS" get pods -o json > "$DEMO_TMP/pods.json"
python3 - "$DEMO_TMP/pods.json" "$t0_epoch" > "$DEMO_TMP/ready.tsv" <<'EOF'
import json, sys
from datetime import datetime
pods, t0 = json.load(open(sys.argv[1]))["items"], int(sys.argv[2])
by = {}
for p in pods:
    comp = p["metadata"].get("labels", {}).get("app.kubernetes.io/component", "?")
    ready = [c for c in p["status"].get("conditions", []) if c["type"] == "Ready" and c["status"] == "True"]
    t = datetime.fromisoformat(ready[0]["lastTransitionTime"].replace("Z", "+00:00")).timestamp() - t0 if ready else None
    by.setdefault(comp, []).append(t)
for comp, ts in sorted(by.items(), key=lambda kv: max((t for t in kv[1] if t is not None), default=1e9)):
    done = [t for t in ts if t is not None]
    print(f"{comp}\t{len(done)}\t{len(ts)}\t{min(done) if done else ''}\t{max(done) if done else ''}")
EOF
order=()
while IFS=$'\t' read -r comp n total first last; do
  [[ -n $last ]] || continue
  demo_metric "ready_${comp}_first_s" "$first" s
  demo_metric "ready_${comp}_all_s" "$last" s
  order+=("$comp ${last}s ($n/$total)")
done < "$DEMO_TMP/ready.tsv"
info "ready order: ${order[*]}"
demo_metric ready_order "$(cut -f1 "$DEMO_TMP/ready.tsv" | paste -sd '>' -)"

# What the scenario shows besides pods: namespace, configuration, state with storage.
kc -n "$DEMO_NS" get configmap drawguess-config >/dev/null 2>&1 && cm=true || cm=false
kc -n "$DEMO_NS" get secret drawguess-postgres >/dev/null 2>&1 && sec=true || sec=false
demo_check "ConfigMap and Secret created" "$([[ $cm == true && $sec == true ]] && echo true || echo false)" "drawguess-config $cm, drawguess-postgres $sec"
sts_bad=$(kc -n "$DEMO_NS" get sts -o jsonpath='{range .items[*]}{.metadata.name} {.status.readyReplicas} {.spec.replicas}{"\n"}{end}' |
  awk '$2 != $3 { print $1 }' | paste -sd ' ' -)
demo_check "StatefulSets Ready" "$([[ -z $sts_bad ]] && echo true || echo false)" "${sts_bad:-redis, postgres}"
pvc_total=$(kc -n "$DEMO_NS" get pvc --no-headers 2>/dev/null | wc -l)
pvc_bound=$(kc -n "$DEMO_NS" get pvc --no-headers 2>/dev/null | awk '$2 == "Bound"' | wc -l)
demo_check "PVCs Bound" "$([[ $pvc_total -ge 2 && $pvc_bound == "$pvc_total" ]] && echo true || echo false)" "$pvc_bound of $pvc_total"
if deployments_ready; then dep=true; else dep=false; fi
demo_check "every Deployment Ready" "$dep" "$(kc -n "$DEMO_NS" get deploy --no-headers | awk '{ printf "%s %s  ", $1, $2 }')"

# Reachable like a player: the page through the Ingress, then players joining over /ws.
host=localhost
[[ $DEMO_ENV == prod ]] && host=prod.localhost
code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://$host:8080/" || true)
demo_check "frontend through the Ingress" "$([[ $code == 200 ]] && echo true || echo false)" "GET http://$host:8080/ -> $code"
npm_install "$REPO_ROOT/tools/probe" >/dev/null
node "$REPO_ROOT/tools/probe/src/probe.js" --url "ws://$host:8080/ws" --clients 10 --duration 10 \
  --room "$(probe_room)" > "$DEMO_TMP/probe.json" 2> "$DEMO_TMP/probe.log" || true
outages=$(python3 -c "import json; print(json.load(open('$DEMO_TMP/probe.json'))['outages'])" 2>/dev/null || echo "?")
demo_check "10 players join over /ws and stay connected for 10 s" "$([[ $outages == 0 ]] && echo true || echo false)" "$outages outages"
probe_game "$DEMO_TMP/probe.json"
playing=$(python3 -c "import json; print(json.load(open('$DEMO_TMP/probe.json'))['playingClients'])" 2>/dev/null || echo 0)
demo_check "the 10 players play (match started, strokes sent back)" "$([[ $playing == 10 ]] && echo true || echo false)" "$playing of 10 drawing"

demo_end
