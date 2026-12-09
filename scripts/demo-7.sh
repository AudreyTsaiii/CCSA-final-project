#!/usr/bin/env bash
# make demo-7: node maintenance (docs/demo-scenarios.md #7, G3).
# Drain one agent node while simulated players are connected. Measures how long the drain
# takes, how often the PDBs paced it, the lowest number of ready pods per Deployment, and
# how fast the players on evicted game-server pods reconnect. Restores the node afterwards.
# Env: DEMO_NODE (default k3d-drawguess-agent-0; agent nodes only, D13), ENV, DEMO_UNOFFICIAL.
source "$(dirname "$0")/demo-lib.sh"

demo_begin 7 "Node maintenance: drain an agent node"

node=${DEMO_NODE:-k3d-${CLUSTER_NAME}-agent-0}
[[ $node == *-agent-* ]] || die "D13: drain agent nodes only; Redis/PostgreSQL live on the server node"
kc get node "$node" >/dev/null || die "no node $node"
deployments_ready || die "not every Deployment is fully ready; fix that first (or: make deploy)"
"$REPO_ROOT/scripts/coredns-ha.sh" || die "CoreDNS would not survive the drain (D16)"

# The budgets to respect, straight from the cluster.
declare -A pdb_min=()
while read -r name min; do pdb_min[$name]=$min; done < <(
  kc -n "$DEMO_NS" get pdb -o jsonpath='{range .items[*]}{.metadata.name} {.spec.minAvailable}{"\n"}{end}')
((${#pdb_min[@]})) || die "no PodDisruptionBudgets in $DEMO_NS (P2-7)"

info "draining $node; pods on it: $(kc -n "$DEMO_NS" get pods --field-selector "spec.nodeName=$node" -o name | sed 's|pod/drawguess-||' | tr '\n' ' ')"
sampler_start
probe_start 30 300
sleep 5 # players connected

t0=$(now)
if kc drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout=180s > "$DEMO_TMP/drain.log" 2>&1; then drained=true; else drained=false; fi
drain_s=$(elapsed "$t0")
wait_for 120 deployments_ready || warn "Deployments not fully ready 120 s after the drain"
sleep 8 # let reconnects finish
probe_stop
sampler_stop

demo_metric drain_seconds "$drain_s" s
demo_metric pdb_refusals "$(grep -c 'disruption budget' "$DEMO_TMP/drain.log")"
demo_check "drain completed" "$drained" "$(tail -1 "$DEMO_TMP/drain.log")"
demo_check "drain < 120 s" "$(awk -v s="$drain_s" 'BEGIN { print (s < 120) ? "true" : "false" }')" "${drain_s} s"
for pdb in "${!pdb_min[@]}"; do
  min_ready=$(sampler_min "$pdb")
  demo_metric "min_ready_${pdb#drawguess-}" "${min_ready:-?}"
  demo_check "${pdb#drawguess-} never below its PDB" "$([[ ${min_ready:-0} -ge ${pdb_min[$pdb]} ]] && echo true || echo false)" "min ${min_ready:-?} >= ${pdb_min[$pdb]}"
done

info "restoring: uncordon $node and rebalance"
kc uncordon "$node" >/dev/null
rebalance
demo_end
