#!/usr/bin/env bash
# make preload [SAVE=1]: put every image the demo needs into all k3d nodes ahead of time (R2),
# so live demo 1 on a fresh cluster pulls nothing from the network.
#   SAVE=1  record the images the running cluster uses in deploy/k3d/preload-images.txt
#           (do this once the full stack runs: app, monitoring, KEDA)
#   default pull every listed image into local Docker if missing, then `k3d image import`
#           them into all nodes. drawguess/* images are left out: `make build` imports them.
source "$(dirname "$0")/lib.sh"
require_tool docker k3d kubectl

list="$REPO_ROOT/deploy/k3d/preload-images.txt"
k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up"

if [[ ${SAVE:-0} == 1 ]]; then
  {
    echo "# Images the demo cluster runs, for \`make preload\` (R2). Regenerate: make preload SAVE=1"
    {
      kc get pods -A -o jsonpath='{range .items[*]}{range .spec.initContainers[*]}{.image}{"\n"}{end}{range .spec.containers[*]}{.image}{"\n"}{end}{end}'
      # Every pod also needs the sandbox ("pause") image, which no pod spec names.
      docker exec "k3d-${CLUSTER_NAME}-server-0" crictl images 2>/dev/null | awk '/pause/ { print $1 ":" $2 }'
    } | grep -v '^drawguess/' | sort -u
  } > "$list"
  ok "saved $(grep -vc '^#' "$list") image(s) to ${list#"$REPO_ROOT"/}"
  exit 0
fi

[[ -f $list ]] || die "${list#"$REPO_ROOT"/} missing: run make preload SAVE=1 on a cluster with the full stack"
mapfile -t images < <(grep -v '^#' "$list" | grep .)
pulled=0
for img in "${images[@]}"; do
  if ! docker image inspect "$img" >/dev/null 2>&1; then
    docker pull -q "$img" >/dev/null || die "cannot pull $img"
    pulled=$((pulled + 1))
  fi
done
ok "${#images[@]} image(s) in local Docker ($pulled pulled now)"
t0=$(date +%s)
k3d image import -c "$CLUSTER_NAME" "${images[@]}" >/dev/null
ok "imported ${#images[@]} image(s) into every node of $CLUSTER_NAME in $(( $(date +%s) - t0 )) s"
