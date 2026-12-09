#!/usr/bin/env bash
# D16: make the cluster DNS survive the loss of one node. k3s runs ONE CoreDNS replica that
# stays on a dead node for the default 300 s (DefaultTolerationSeconds). While it is gone, no
# pod can resolve a Service name: open connections keep working, but every new pod (and every
# reconnect) fails to reach drawguess-redis / drawguess-postgres, so replacements never get
# Ready (demo 10 took > 288 s). This sets:
#   - 2 replicas: k3s' manifest already spreads them one per node (hostname, DoNotSchedule);
#   - the D9 tolerations (not-ready / unreachable for 15 s), so a dead node's replica moves on.
# Idempotent (nothing changes when both are set already); scales out first, so the toleration
# rollout replaces one replica at a time and DNS never drops. k3s' manifest sets neither
# field's value, and its deploy controller re-applies the manifest only when the file changes
# (a k3s upgrade): cluster-up, make deploy and demos 7 / 10 run this, so a reset is undone.
# Env: COREDNS_REPLICAS (2), COREDNS_TOLERATION_S (15, the chart's app.nodeFailureTolerationSeconds).
source "$(dirname "$0")/lib.sh"
require_tool kubectl python3

replicas=${COREDNS_REPLICAS:-2}
toleration=${COREDNS_TOLERATION_S:-15}
deploy=(-n kube-system deploy/coredns)

kc get "${deploy[@]}" >/dev/null 2>&1 || die "kube-system/coredns not found (k3s add-on not ready yet?)"

changed=0
current=$(kc get "${deploy[@]}" -o jsonpath='{.spec.replicas}')
if ((current < replicas)); then
  kc scale "${deploy[@]}" --replicas="$replicas" >/dev/null
  changed=1
fi
kc rollout status "${deploy[@]}" --timeout=120s >/dev/null || die "coredns did not become available"

# The pod template's tolerations with not-ready / unreachable set to $toleration s (others kept).
patch=$(kc get "${deploy[@]}" -o jsonpath='{.spec.template.spec.tolerations}' | python3 -c '
import json, sys
seconds = int(sys.argv[1])
raw = sys.stdin.read().strip()
tol = json.loads(raw) if raw else []
keys = ("node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable")
want = [{"key": k, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": seconds} for k in keys]
if all(w in tol for w in want):
    sys.exit(0)  # already set: print nothing
kept = [t for t in tol if t.get("key") not in keys]
print(json.dumps({"spec": {"template": {"spec": {"tolerations": kept + want}}}}))
' "$toleration")
if [[ -n $patch ]]; then
  kc patch "${deploy[@]}" --type=strategic -p "$patch" >/dev/null
  kc rollout status "${deploy[@]}" --timeout=120s >/dev/null || die "coredns rollout after the toleration patch did not finish"
  changed=1
fi

# Verify what demo 10 relies on: the wanted number of Ready replicas, each on its own node.
mapfile -t nodes < <(kc -n kube-system get pods -l k8s-app=kube-dns -o json | python3 -c '
import json, sys
for p in json.load(sys.stdin)["items"]:
    ready = any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))
    if ready and not p["metadata"].get("deletionTimestamp"):
        print(p["spec"]["nodeName"])
' | sort -u)
((${#nodes[@]} >= replicas)) ||
  die "coredns: ${#nodes[@]} Ready replica node(s) (${nodes[*]:-none}), want $replicas on different nodes"
if ((changed)); then
  ok "coredns: $replicas replicas on ${nodes[*]}, node-failure toleration ${toleration} s (D16)"
else
  info "coredns: already $current replicas on ${nodes[*]}, toleration ${toleration} s (D16)"
fi
