#!/usr/bin/env bash
# make keda: install KEDA (release "keda", namespace "keda") with deploy/keda/values.yaml.
# Lane B's ScaledObject for ai-inference (P2-6b, ADR-008) needs it. Safe to run again.
#   - Version: KEDA 2.21 is tested by its project on Kubernetes 1.34-1.36; k3s here runs
#     1.37 (no KEDA release is tested on it yet). Checked on k3d instead: both triggers of
#     ADR-008 (metrics-api on /internal/rooms, redis-streams lag) and scaling from and to 0
#     (deploy/keda/README.md).
#   - The images come from ghcr.io (not Docker Hub, R2); `make preload SAVE=1` lists them.
source "$(dirname "$0")/lib.sh"
require_tool helm kubectl k3d

KEDA_REPO=https://kedacore.github.io/charts
KEDA_VERSION=2.21.1
NS=keda

k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up first"

info "installing KEDA $KEDA_VERSION (first install pulls 3 images from ghcr.io) ..."
hc upgrade --install keda keda --repo "$KEDA_REPO" --version "$KEDA_VERSION" -n "$NS" --create-namespace \
  -f "$REPO_ROOT/deploy/keda/values.yaml" --wait --timeout 5m >/dev/null

# KEDA feeds the HPAs it creates through the external metrics API; until the API server
# reaches it, every ScaledObject reports no metrics.
api_ready() {
  [[ $(kc get apiservice v1beta1.external.metrics.k8s.io \
    -o jsonpath='{.status.conditions[?(@.type=="Available")].status}' 2>/dev/null) == True ]]
}
for _ in $(seq 60); do api_ready && break; sleep 1; done
api_ready || die "KEDA's external metrics API (v1beta1.external.metrics.k8s.io) is not available after 60 s"
kc -n "$NS" get pods -o wide
ok "KEDA $KEDA_VERSION ready (namespace $NS, on the server node; external metrics API available)"
