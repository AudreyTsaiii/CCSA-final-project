#!/usr/bin/env bash
# make monitoring: install kube-prometheus-stack (release "kps", namespace "monitoring")
# with deploy/monitoring/values.yaml, plus the DrawGuess Grafana dashboards.
#   - R5: the Grafana admin password is random, kept in Secret monitoring/grafana-admin.
#   - Dashboards: deploy/monitoring/dashboards/*.json -> ConfigMap drawguess-dashboards.
# Run before `make deploy`: the app chart creates ServiceMonitors only when their CRD exists.
source "$(dirname "$0")/lib.sh"
require_tool helm kubectl k3d

KPS_CHART=oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack
KPS_VERSION=93.4.1
NS=monitoring

k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up first"

kc create namespace "$NS" --dry-run=client -o yaml | kc apply -f - >/dev/null

if ! kc -n "$NS" get secret grafana-admin >/dev/null 2>&1; then
  pw=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 24)
  kc -n "$NS" create secret generic grafana-admin --from-literal=admin-user=admin --from-literal=admin-password="$pw" >/dev/null
  ok "created Secret $NS/grafana-admin (random password)"
fi

kc -n "$NS" create configmap drawguess-dashboards --from-file="$REPO_ROOT/deploy/monitoring/dashboards" \
  --dry-run=client -o yaml | kc label --local -f - grafana_dashboard=1 -o yaml | kc apply -f - >/dev/null
ok "dashboards: $(find "$REPO_ROOT/deploy/monitoring/dashboards" -name '*.json' | wc -l) JSON file(s) in ConfigMap drawguess-dashboards"

info "installing kube-prometheus-stack $KPS_VERSION (first install pulls ~10 images) ..."
hc upgrade --install kps "$KPS_CHART" --version "$KPS_VERSION" -n "$NS" \
  -f "$REPO_ROOT/deploy/monitoring/values.yaml" --wait --timeout 10m >/dev/null
kc -n "$NS" get pods
ok "monitoring ready. Grafana: make grafana (http://localhost:3001). Redeploy the app (make deploy) if it was installed before monitoring, so its ServiceMonitors get created."
