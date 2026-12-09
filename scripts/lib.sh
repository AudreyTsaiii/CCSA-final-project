# shellcheck shell=bash
# Common helpers for every script behind the Makefile. Source it, do not run it:
#   source "$(dirname "$0")/lib.sh"
#
# Safety guarantees every script gets by sourcing this file (see docs/host-environment.md):
#   - refuses to run as root (R6: `sudo kubectl` on a host that also runs k3s would
#     talk to the host cluster, not ours);
#   - all kubectl / helm calls go through kc / hc, pinned to the k3d context (R6).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export REPO_ROOT

CLUSTER_NAME="${CLUSTER_NAME:-drawguess}"
KUBE_CONTEXT="k3d-${CLUSTER_NAME}"
export CLUSTER_NAME KUBE_CONTEXT

# Docker Hub pull-through cache shared by every recreated cluster (R2).
# k3d prefixes registry names with "k3d-"; cluster.yaml refers to the container name.
CACHE_NAME="${CLUSTER_NAME}-cache"
CACHE_CONTAINER="k3d-${CACHE_NAME}"
CACHE_PORT="${CACHE_PORT:-5005}"
CACHE_VOLUME="${CLUSTER_NAME}-registry-cache"
CACHE_IMAGE="registry:2.8.3"
export CACHE_NAME CACHE_CONTAINER CACHE_PORT CACHE_VOLUME CACHE_IMAGE

if [[ -t 2 ]]; then
  _c_red=$'\e[31m' _c_yel=$'\e[33m' _c_grn=$'\e[32m' _c_off=$'\e[0m'
else
  _c_red='' _c_yel='' _c_grn='' _c_off=''
fi

info() { printf '%s\n' "$*" >&2; }
ok()   { printf '%sPASS%s %s\n' "$_c_grn" "$_c_off" "$*" >&2; }
warn() { printf '%sWARN%s %s\n' "$_c_yel" "$_c_off" "$*" >&2; }
fail() { printf '%sFAIL%s %s\n' "$_c_red" "$_c_off" "$*" >&2; }
die()  { fail "$*"; exit 1; }

# Exit code 2 = "not implemented yet", distinct from real failures (1).
not_implemented() {
  local target=$1 task=$2
  printf '%s: not implemented yet (roadmap task %s, see docs/roadmap.md)\n' "$target" "$task" >&2
  exit 2
}

require_non_root() {
  if [[ $EUID -eq 0 ]]; then
    die "do not run as root: under sudo, kubectl/helm may reach the host's own cluster instead of ${KUBE_CONTEXT} (docs/host-environment.md R6)"
  fi
}

require_tool() {
  local t
  for t in "$@"; do
    command -v "$t" >/dev/null 2>&1 || die "missing tool: $t (see README prerequisites)"
  done
}

# kubectl / helm pinned to our cluster. Never call bare kubectl/helm in scripts.
kc() { command kubectl --context "$KUBE_CONTEXT" "$@"; }
hc() { command helm --kube-context "$KUBE_CONTEXT" "$@"; }

# Short git SHA used as the image tag (never `latest`, AGENTS.md rule 6).
git_sha() { git -C "$REPO_ROOT" rev-parse --short HEAD; }

# Image tag for the given repo paths (default: the whole repo): the short SHA, or
# "<sha>-dirty-<content hash>" if those paths have uncommitted changes. The hash makes
# every edit produce a new tag; reusing one "-dirty" tag would leave k3d nodes on the
# image imported first (same tag, so IfNotPresent never replaces it).
image_tag() {
  local paths=("$@") sha content
  ((${#paths[@]})) || paths=(.)
  sha=$(git_sha)
  if [[ -z $(git -C "$REPO_ROOT" status --porcelain -- "${paths[@]}") ]]; then
    echo "$sha"
    return
  fi
  content=$(cd "$REPO_ROOT" && find "${paths[@]}" -type f -not -path '*/node_modules/*' -not -path '*/.git/*' \
    -not -path '*/.venv/*' -not -path '*/__pycache__/*' -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -c1-8)
  echo "${sha}-dirty-${content}"
}

# --- D18: Deployments scaled by an HPA must not carry `replicas` in Helm's stored manifests ---
# Helm 3 upgrades and rolls back with a three-way merge against the stored manifest of the
# revision it starts from: a `replicas` there that the new manifest lacks is deleted (the
# Deployment drops to 1 replica until the HPA restores it), and a rollback to a revision that
# has one sets it over the HPA's count. Chart 0.1.1 renders none while the HPA is on.

# The revision Helm upgrades from for release $1 in namespace $2: the deployed one, or with none
# the latest (e.g. a failed first install). Empty when there is no release; status 1 when the
# history query fails.
helm_base_revision() {
  local h e
  e=$(mktemp) || return 1
  if ! h=$(hc history "$1" -n "$2" -o json 2>"$e"); then
    if grep -q 'release: not found' "$e"; then rm -f "$e"; return 0; fi
    cat "$e" >&2
    rm -f "$e"
    return 1
  fi
  rm -f "$e"
  python3 -c "import json, sys; h = json.load(sys.stdin); d = [r['revision'] for r in h if r['status'] == 'deployed']; print(d[-1] if d else (h[-1]['revision'] if h else ''))" <<< "$h"
}

# Manifest text on stdin -> the Deployment names an HPA in it scales (scaleTargetRef kind Deployment).
manifest_hpa_targets() {
  awk '/^---/ { k = ""; s = 0; tk = "" } /^kind: / { k = $2 }
    k == "HorizontalPodAutoscaler" && /^  scaleTargetRef:/ { s = 1; next }
    s && !/^    / { s = 0 }
    s && /^    kind: / { tk = $2 }
    s && /^    name: / && tk == "Deployment" { print $2 }'
}

# Manifest text on stdin -> the Deployment names that set spec.replicas.
manifest_replicas_deploys() {
  awk '/^---/ { k = ""; n = "" } /^kind: / { k = $2 } k == "Deployment" && n == "" && /^  name: / { n = $2 } k == "Deployment" && /^  replicas: [0-9]+$/ { print n }'
}

# hpa_pinned_deploys <release> <namespace> <deployment>...: those of the given Deployments whose
# stored manifest in the revision Helm upgrades from still sets `replicas`. Status 1 when a query fails.
hpa_pinned_deploys() {
  local rel=$1 ns=$2 rev m
  shift 2
  (($#)) || return 0
  rev=$(helm_base_revision "$rel" "$ns") || return 1
  [[ -n $rev ]] || return 0
  m=$(hc get manifest "$rel" -n "$ns" --revision "$rev") || return 1
  manifest_replicas_deploys <<< "$m" | grep -Fx -f <(printf '%s\n' "$@") || [[ $? == 1 ]]
}

# Release Secrets (Helm's default storage) as JSON on stdin -> a plan as JSON: "items", the Secrets
# whose stored manifest sets `replicas` for a Deployment that an HPA in that same manifest scales,
# with that line removed; "revisions", their revision numbers; "max", the highest revision. A
# revision with the HPA off keeps its `replicas` (its fixed count is what a rollback to it means).
read -r -d '' _D18_PLAN_PY <<'EOF' || true
import base64, gzip, json, sys
items, revs, top = [], [], 0
for s in json.load(sys.stdin)["items"]:
    v = int(s["metadata"].get("labels", {}).get("version", "0"))
    top = max(top, v)
    raw = base64.b64decode(base64.b64decode(s["data"]["release"]))
    gz = raw[:3] == b"\x1f\x8b\x08"
    rel = json.loads(gzip.decompress(raw) if gz else raw)
    lines = rel.get("manifest", "").split("\n")
    targets, kind, inref, tkind = set(), "", False, ""
    for line in lines:
        if line.startswith("---"):
            kind, inref, tkind = "", False, ""
        elif line.startswith("kind: "):
            kind = line[6:].strip()
        elif kind == "HorizontalPodAutoscaler":
            if line.startswith("  scaleTargetRef:"):
                inref = True
            elif inref and not line.startswith("    "):
                inref = False
            elif inref and line.startswith("    kind: "):
                tkind = line[10:].strip()
            elif inref and line.startswith("    name: ") and tkind == "Deployment":
                targets.add(line[10:].strip())
    keep, kind, name = [], "", ""
    for line in lines:
        if line.startswith("---"):
            kind, name = "", ""
        elif line.startswith("kind: "):
            kind = line[6:].strip()
        elif kind == "Deployment" and not name and line.startswith("  name: "):
            name = line[8:].strip()
        if kind == "Deployment" and name in targets and line.startswith("  replicas: ") and line[12:].strip().isdigit():
            continue
        keep.append(line)
    if len(keep) == len(lines):
        continue
    rel["manifest"] = "\n".join(keep)
    data = json.dumps(rel, separators=(",", ":")).encode()
    s["data"]["release"] = base64.b64encode(base64.b64encode(gzip.compress(data) if gz else data)).decode()
    for k in ("managedFields", "creationTimestamp", "uid"):
        s["metadata"].pop(k, None)
    items.append(s)
    revs.append(v)
print(json.dumps({"items": items, "revisions": sorted(revs), "max": top}))
EOF

_helm_release_secrets() { kc -n "$2" get secret -l "owner=helm,name=$1" -o json; }
_d18_field() { python3 -c 'import json, sys; v = json.load(sys.stdin)[sys.argv[1]]; print(" ".join(map(str, v)) if isinstance(v, list) else v)' "$1"; }

# helm_pinned_revisions <release> <namespace>: the revisions whose stored manifest sets `replicas`
# for a Deployment its own HPA scales (empty: none). Status 1 when a query fails.
helm_pinned_revisions() {
  local s p
  s=$(_helm_release_secrets "$1" "$2") || return 1
  p=$(python3 -c "$_D18_PLAN_PY" <<< "$s") || return 1
  _d18_field revisions <<< "$p"
}

# helm_unpin_replicas <release> <namespace>: in every revision of the release, remove the `replicas`
# line of each Deployment that an HPA in that revision scales, from Helm's stored manifest (the
# release Secrets, the way helm-mapkubeapis rewrites them), so neither an upgrade from it nor a
# rollback to it touches the HPA's count. Live objects are not changed. The Secrets are saved first
# (path on stderr; helm_restore_release_secrets puts them back), each is replaced on its own with
# its resourceVersion (a concurrent change fails it), and afterwards the release is read again: it
# fails if any revision still has such a line or a revision was added meanwhile (run it again).
helm_unpin_replicas() {
  local rel=$1 ns=$2 s p revs top base backup n i
  s=$(_helm_release_secrets "$rel" "$ns") || return 1
  p=$(python3 -c "$_D18_PLAN_PY" <<< "$s") || return 1
  top=$(_d18_field max <<< "$p") || return 1
  if [[ $top == 0 ]]; then # no release Secret: no release, or another storage driver
    base=$(helm_base_revision "$rel" "$ns") || return 1
    [[ -z $base ]] || { fail "D18: release $rel has revisions but no release Secrets (HELM_DRIVER other than secret?)"; return 1; }
  fi
  revs=$(_d18_field revisions <<< "$p")
  [[ -n $revs ]] || return 0
  backup=$(mktemp "${TMPDIR:-/tmp}/helm-release-$ns-$rel-XXXXXX") || return 1
  printf '%s\n' "$s" > "$backup" && [[ -s $backup ]] || { fail "D18: could not write the backup $backup"; return 1; }
  info "D18: removing replicas of HPA-scaled Deployments from the stored manifests of $rel revision(s) $revs (backup: $backup)"
  n=$(python3 -c 'import json, sys; print(len(json.load(sys.stdin)["items"]))' <<< "$p") || return 1
  for ((i = 0; i < n; i++)); do
    python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["items"][int(sys.argv[1])]))' "$i" <<< "$p" |
      kc -n "$ns" replace -f - >/dev/null || { fail "D18: replacing a release Secret of $rel failed (others may be done; run it again)"; return 1; }
  done
  s=$(_helm_release_secrets "$rel" "$ns") || return 1
  p=$(python3 -c "$_D18_PLAN_PY" <<< "$s") || return 1
  if [[ -n $(_d18_field revisions <<< "$p") || $(_d18_field max <<< "$p") != "$top" ]]; then
    fail "D18: release $rel changed meanwhile (revisions still with replicas: $(_d18_field revisions <<< "$p"); latest $(_d18_field max <<< "$p"), was $top); run it again"
    return 1
  fi
}

# helm_restore_release_secrets <namespace> <backup>: put back release Secrets saved by
# helm_unpin_replicas, for when the rewrite failed. Refuses when the release changed since the backup
# (other revisions, or a revision's status changed: a Helm command ran after it); each Secret is
# replaced with its current resourceVersion, so a concurrent change fails it.
helm_restore_release_secrets() {
  local ns=$1 backup=$2 rel cur out
  rel=$(python3 -c 'import json, sys; i = json.load(open(sys.argv[1]))["items"]; print(i[0]["metadata"]["labels"]["name"] if i else "")' "$backup") || return 1
  [[ -n $rel ]] || { fail "no release Secrets in $backup"; return 1; }
  cur=$(_helm_release_secrets "$rel" "$ns") || return 1
  out=$(python3 -c '
import json, sys
old = {s["metadata"]["name"]: s for s in json.load(open(sys.argv[1]))["items"]}
cur = {s["metadata"]["name"]: s for s in json.loads(sys.stdin.read())["items"]}
st = lambda d: {n: s["metadata"].get("labels", {}).get("status") for n, s in d.items()}
if set(old) != set(cur) or st(old) != st(cur):
    sys.exit("the release changed since the backup (revisions or their status): not restored")
for n, s in old.items():
    for k in ("managedFields", "creationTimestamp", "uid"):
        s["metadata"].pop(k, None)
    s["metadata"]["resourceVersion"] = cur[n]["metadata"]["resourceVersion"]
print(json.dumps({"apiVersion": "v1", "kind": "List", "items": list(old.values())}))' "$backup" <<< "$cur") || return 1
  kc -n "$ns" replace -f - <<< "$out" >/dev/null || { fail "restoring the release Secrets of $rel failed (some may be restored; run it again)"; return 1; }
}

require_non_root
