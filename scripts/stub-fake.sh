#!/usr/bin/env bash
# Set the stub's fake metrics on EVERY pod of a component (each pod keeps its own values,
# and a Service would hit only one of them). For KEDA (I5) and alert (P3-2) tests while
# the component runs the stub image (the chart defaults are the real images since IC2: deploy
# with --set <component>.image.repository=drawguess/stub; stubEnv then adds FAKE_METRICS=1).
#   scripts/stub-fake.sh game-server 'rooms=40'          (activeCanvases follows: 80)
#   scripts/stub-fake.sh game-server 'canvases=10'
#   scripts/stub-fake.sh game-server 'circuit=1'
#   scripts/stub-fake.sh ai-inference 'queue=30'
# Env: ENV=dev|prod (namespace drawguess-<env>, default dev).
source "$(dirname "$0")/lib.sh"
require_tool kubectl

component=${1:?usage: stub-fake.sh <game-server|ai-inference> '<query, e.g. circuit=1>'}
query=${2:?usage: stub-fake.sh <component> '<query>'}
ns="drawguess-${ENV:-dev}"

mapfile -t pods < <(kc -n "$ns" get pods -l "app.kubernetes.io/component=$component" \
  --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
((${#pods[@]})) || die "no running $component pods in $ns"
for pod in "${pods[@]}"; do
  out=$(kc -n "$ns" exec "$pod" -- wget -qO- --post-data= "http://127.0.0.1:8080/fake?${query}") ||
    die "$pod: /fake failed (is it the stub with FAKE_METRICS=1?)"
  info "$pod: $out"
done
ok "set '$query' on ${#pods[@]} $component pod(s) in $ns"
