#!/usr/bin/env bash
# make demo-10: node failure (docs/demo-scenarios.md #10, G2).
# Stop one agent node's container without a drain (it just disappears) while simulated
# players are connected. Measures when the node turns NotReady, when every Deployment is
# back at full strength (target < 90 s, D9), whether the AI circuit ever opened, and how
# fast affected players reconnect (< 5 s after detecting the failure). Restores the node.
# k3d caveat: its load balancer keeps retrying the dead node's port every 10 s, so a few
# new connections take ~2 s longer than behind a cloud load balancer (roadmap P3-4).
# Env: DEMO_NODE (default: the agent hosting the first game-server pod; agents only, D13).
source "$(dirname "$0")/demo-lib.sh"

demo_begin 10 "Node failure: stop an agent node"

node=${DEMO_NODE:-$(kc -n "$DEMO_NS" get pods -l app.kubernetes.io/component=game-server \
  -o jsonpath='{.items[0].spec.nodeName}')}
[[ $node == *-agent-* ]] || die "D13: stop agent nodes only; Redis/PostgreSQL live on the server node ($node)"
deployments_ready || die "not every Deployment is fully ready; fix that first (or: make deploy)"
node_ready() { [[ $(kc get node "$node" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}') == "$1" ]]; }
node_ready True || die "$node is not Ready"

info "stopping $node; pods on it: $(kc -n "$DEMO_NS" get pods --field-selector "spec.nodeName=$node" -o name | sed 's|pod/drawguess-||' | tr '\n' ' ')"
prom_query 'vector(1)' >/dev/null # open the Prometheus port-forward before the node goes away
probe_start 30 400
sleep 5

t0=$(now)
docker stop "$node" >/dev/null
wait_for 180 bash -c "! [[ \$(kubectl --context $KUBE_CONTEXT get node $node -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}') == True ]]" ||
  warn "node never turned NotReady within 180 s"
notready_s=$(elapsed "$t0")
if wait_for 240 deployments_ready; then recovered=true; else recovered=false; fi
recovered_s=$(elapsed "$t0")
sleep 8 # let reconnects finish
probe_stop

window=$(printf '%.0f' "$(echo "$(elapsed "$t0") + 20" | bc)")
circuit=$(prom_query "max_over_time((max(drawguess_ai_circuit_open{namespace=\"$DEMO_NS\"}) or vector(0))[${window}s:5s])")

demo_metric node_notready_seconds "$notready_s" s
demo_metric replacements_ready_seconds "$recovered_s" s
demo_metric ai_circuit_max "$circuit"
demo_check "all Deployments back at full strength" "$recovered" "${recovered_s} s after the stop"
demo_check "replacements Ready < 90 s" "$(awk -v s="$recovered_s" -v r="$recovered" 'BEGIN { print (r == "true" && s < 90) ? "true" : "false" }')" "${recovered_s} s"
if [[ $circuit == unavailable ]]; then
  demo_check "AI circuit never opened" false "monitoring not installed (make monitoring)"
else
  demo_check "AI circuit never opened" "$([[ $circuit == 0 ]] && echo true || echo false)" "max over the run: $circuit"
fi

info "restoring: start $node, wait until Ready, rebalance"
docker start "$node" >/dev/null
wait_for 180 node_ready True || warn "$node not Ready again after 180 s"
rebalance
demo_end
