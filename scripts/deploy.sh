#!/usr/bin/env bash
# make deploy ENV=dev|prod: helm upgrade --install the chart into namespace drawguess-<env>
# with values-<env>.yaml and image.tag = the tag `make build` used (image_tag in lib.sh).
# drawguess/* images exist only locally (no registry), so before installing, every one
# the chart references must exist in local Docker; images missing from the cluster nodes
# (e.g. after a cluster-down/up) are imported again.
source "$(dirname "$0")/lib.sh"
require_tool helm kubectl docker k3d

env=${1:-dev}
[[ $env == dev || $env == prod ]] || die "ENV must be dev or prod, got: $env"
ns="drawguess-$env"
chart="$REPO_ROOT/deploy/helm/drawguess"
values="$chart/values-$env.yaml"

k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up first"
tag=$(image_tag services)

rendered=$(hc template drawguess "$chart" -n "$ns" -f "$values" --set image.tag="$tag") || die "helm template failed"
mapfile -t refs < <(sed -nE 's/^ *image: *"?(drawguess\/[^" ]+)"? *$/\1/p' <<< "$rendered" | sort -u)
# Deployments this chart scales with an HPA (D18)
mapfile -t hpa_targets < <(manifest_hpa_targets <<< "$rendered")
node="k3d-${CLUSTER_NAME}-agent-0"
missing=()
for ref in "${refs[@]}"; do
  docker image inspect "$ref" >/dev/null 2>&1 || die "image $ref not built for this tree: run make build"
  docker exec "$node" crictl inspecti "docker.io/$ref" >/dev/null 2>&1 || missing+=("$ref")
done
if ((${#missing[@]})); then
  info "importing ${#missing[@]} image(s) missing from the cluster nodes"
  k3d image import -c "$CLUSTER_NAME" "${missing[@]}" >/dev/null
fi
ok "images present: ${refs[*]}"
# D16: the cluster DNS must survive a node failure (a no-op when already set).
"$REPO_ROOT/scripts/coredns-ha.sh"

# D18: with an HPA the chart sets no `replicas`. Stored revisions from chart 0.1.0 still set it for
# their HPA's Deployments: this upgrade (from such a revision) would delete it and drop them to 1
# replica, and a rollback to one would set it over the HPA's count. Remove it from every such stored
# revision first (live objects unchanged).
helm_unpin_replicas drawguess "$ns" || die "could not rewrite the stored revisions of release drawguess (nothing deployed yet)"
# What remains: a revision with the HPA off (a fixed `replicas`) that this deploy turns the HPA on for.
toggled=$(hpa_pinned_deploys drawguess "$ns" "${hpa_targets[@]}") || die "could not read the release history of drawguess in $ns"
if [[ -n $toggled ]]; then
  msg="the revision this upgrade starts from has fixed replicas for $(paste -sd' ' <<< "$toggled") that the chart now gives an HPA (the HPA is turned on, or another Helm command changed the release meanwhile: then run make deploy again): this upgrade deletes them, so they drop to 1 until the HPA's first sync raises them to its minimum (D18)"
  [[ ${D18_ALLOW_DROP:-} == 1 ]] || die "$msg. Do it with no players on: D18_ALLOW_DROP=1 make deploy"
  warn "$msg (D18_ALLOW_DROP=1)"
fi
# Every pod template carries the chart version (label helm.sh/chart): a new version restarts every pod.
chart_now=$(hc list -n "$ns" --filter '^drawguess$' -o json | python3 -c "import json, sys; r = json.load(sys.stdin); print(r[0]['chart'] if r else '')") ||
  die "could not list the releases in $ns"
chart_new="drawguess-$(sed -nE 's/^version: *//p' "$chart/Chart.yaml")"
[[ -z $chart_now || $chart_now == "$chart_new" ]] || warn "chart $chart_now -> $chart_new: every pod restarts, Redis and PostgreSQL included (players reconnect; deploy with no players on)"

hc upgrade --install drawguess "$chart" -n "$ns" --create-namespace \
  -f "$values" --set image.tag="$tag" --wait --timeout 5m
# A new install starts an HPA's Deployment at 1 until the HPA's first sync, so `--wait` can return
# early: wait until each one has at least its HPA minimum Ready (demos start right after).
hpas=$(kc -n "$ns" get hpa -o jsonpath='{range .items[?(@.spec.scaleTargetRef.kind=="Deployment")]}{.spec.scaleTargetRef.name}|{.spec.minReplicas}{"\n"}{end}') ||
  die "could not list the HPAs in $ns"
for target in "${hpa_targets[@]}"; do
  min=$(awk -F'|' -v t="$target" '$1 == t { print ($2 == "" ? 1 : $2); exit }' <<< "$hpas") # (minReplicas defaults to 1)
  [[ -n $min ]] || die "no HPA for $target in $ns after the deploy"
  r=
  for _ in $(seq 60); do
    r=$(kc -n "$ns" get deploy "$target" -o jsonpath='{.spec.replicas}') || r=
    ((${r:-0} >= min)) && break
    sleep 1
  done
  ((${r:-0} >= min)) || die "$target has ${r:-?} replicas, below its HPA minimum $min, 60 s after the deploy"
  kc -n "$ns" rollout status deploy/"$target" --timeout=5m >/dev/null || die "$target did not become ready"
done
kc -n "$ns" get pods -o wide

host=$(hc get values drawguess -n "$ns" --all -o json | sed -nE 's/.*"host":"([^"]*)".*/\1/p' | head -1)
ok "deployed $ns with image tag $tag: http://${host:-localhost}:8080/"
