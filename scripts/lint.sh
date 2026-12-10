#!/usr/bin/env bash
# make lint: static checks, identical locally and in CI (.github/workflows/ci.yml).
#   - shellcheck for scripts/*.sh
#   - Makefile contract: every script a target calls exists and is executable
#   - Node projects (node_projects in scripts/projects.sh): `npm run lint`
#   - Python projects (python_projects in scripts/projects.sh, uv): `uv run ruff check .`
#   - Helm chart (deploy/helm/drawguess): `helm lint` + `helm template` per values file, and
#     the app images (defaults = the real images) and env with stub vs real images (stub
#     knobs only on the stub, I4 variables always)
#   - Grafana dashboards: valid JSON
# Projects are discovered, so a new service is linted as soon as it exists.
source "$(dirname "$0")/lib.sh"
source "$REPO_ROOT/scripts/projects.sh"
cd "$REPO_ROOT"
tmp_dir=$(mktemp -d)
trap 'rm -rf "$tmp_dir"' EXIT

info "== shellcheck"
require_tool shellcheck
shellcheck -x -P scripts scripts/*.sh
ok "shellcheck: $(find scripts -maxdepth 1 -name '*.sh' | wc -l) scripts clean"

info "== Makefile contract"
missing=0
while read -r s; do
  if [[ ! -x $s ]]; then fail "Makefile calls $s, which is missing or not executable"; missing=1; fi
done < <(grep -oE 'scripts/[A-Za-z0-9_-]+\.sh' Makefile | sort -u)
((missing == 0)) || exit 1
make -s help >/dev/null
ok "every script called by the Makefile exists; make help works"

mapfile -t nodes < <(node_projects)
for dir in "${nodes[@]}"; do
  info "== $dir (node)"
  npm_install "$dir"
  require_npm_script "$dir" lint
  (cd "$dir" && npm run --silent lint)
  ok "$dir: npm run lint"
done

mapfile -t pythons < <(python_projects)
for dir in "${pythons[@]}"; do
  info "== $dir (python)"
  (cd "$dir" && uv_run ruff check .)
  ok "$dir: ruff check"
done

chart=deploy/helm/drawguess
if [[ -f $chart/Chart.yaml ]]; then
  info "== helm chart $chart"
  require_tool helm
  shopt -s nullglob
  values=("$chart"/values-*.yaml)
  shopt -u nullglob
  # image.tag is required (make deploy passes the git SHA); any value renders the chart.
  # `helm template --api-versions` also renders the ServiceMonitors and PrometheusRule, as on
  # a cluster with monitoring (`helm lint` has no such flag).
  hc lint "$chart" --set image.tag=lint
  for v in "${values[@]}"; do
    hc lint "$chart" -f "$v" --set image.tag=lint
    hc template drawguess "$chart" -f "$v" --set image.tag=lint \
      --api-versions monitoring.coreos.com/v1/ServiceMonitor \
      --api-versions monitoring.coreos.com/v1/PrometheusRule >/dev/null
    ok "helm lint + template with $v"
  done
  # The defaults run the real images (IC2); switching a component to the stub (one line,
  # docs/team-plan.md) must add the stub's knobs, and both must give each service the
  # variables it reads (I4, phase-0.5-design §5). The real render uses the defaults, so it
  # also fails if a default is still (or again) the stub.
  render() { hc template drawguess "$chart" --set image.tag=lint "$@"; }
  render --set frontend.image.repository=drawguess/stub \
    --set gameServer.image.repository=drawguess/stub \
    --set aiInference.image.repository=drawguess/stub > "$tmp_dir/stub.yaml"
  render > "$tmp_dir/real.yaml"
  python3 - "$tmp_dir/stub.yaml" "$tmp_dir/real.yaml" <<'EOF' || die "chart: environment of the app Deployments is wrong (see above)"
import re, sys
def deployments(path):
    out = {}
    for doc in open(path).read().split("\n---\n"):
        m = re.search(r"^kind: Deployment\n.*?^  name: drawguess-([a-z-]+)$", doc, re.M | re.S)
        if m:
            image = re.search(r'^ +image: "?([^":]+):', doc, re.M)
            out[m.group(1)] = (image.group(1) if image else None,
                               set(re.findall(r"^ {12}- (?:\{name: |name: )([A-Z_]+)", doc, re.M)))
    return out
stub_d, real_d = deployments(sys.argv[1]), deployments(sys.argv[2])
stub = {c: e for c, (_, e) in stub_d.items()}
real = {c: e for c, (_, e) in real_d.items()}
common = {"PORT", "VERSION", "POD_NAME", "COMPONENT"}
need = {
    "frontend": common,
    "game-server": common | {"REDIS_URL", "PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD"},
    "ai-inference": common | {"REDIS_URL", "MODEL_PATH"},
}
bad = []
for comp, names in need.items():
    if real_d.get(comp, (None,))[0] != f"drawguess/{comp}":
        bad.append(f"{comp}: the chart default image is {real_d.get(comp, (None,))[0]}, not drawguess/{comp}")
    for label, rendered in (("stub", stub), ("real", real)):
        missing = names - rendered.get(comp, set())
        if missing:
            bad.append(f"{comp} ({label} image) lacks {sorted(missing)}")
    fake = {n for n in real.get(comp, set()) if n.startswith("FAKE_")}
    if fake:
        bad.append(f"{comp} (real image) still gets stub-only {sorted(fake)}")
if "FAKE_METRICS" not in stub.get("game-server", set()):
    bad.append("game-server (stub) lost FAKE_METRICS (dashboards and alert tests need it)")
for b in bad:
    print(f"FAIL {b}", file=sys.stderr)
sys.exit(1 if bad else 0)
EOF
  ok "app images: defaults are the real images; stub knobs only on the stub; both get MODEL_PATH / REDIS_URL / PG* (I4)"
  # ADR-011: a Deployment that an HPA scales has no `replicas` in its manifest, or every
  # `helm upgrade` and `helm rollback` sets the count back over the HPA's. KEDA's ScaledObject
  # (P2-6b) scales through an HPA of its own: rendered with KEDA's API (as on a cluster after
  # make keda) it must exist and its target too must render no replicas; without KEDA's API the
  # chart falls back to a fixed count. Both KEDA profiles render.
  keda_api=(--api-versions keda.sh/v1alpha1/ScaledObject)
  for v in "$chart"/values-*.yaml; do
    render -f "$v" "${keda_api[@]}" > "$tmp_dir/hpa.yaml"
    render -f "$v" "${keda_api[@]}" --set aiInference.keda.profile=idle > /dev/null || die "chart: the idle KEDA profile does not render with $v"
    grep -q '^kind: ScaledObject$' "$tmp_dir/hpa.yaml" || die "chart: no ScaledObject for ai-inference with KEDA's API and $v (P2-6b)"
    render -f "$v" > "$tmp_dir/nokeda.yaml"
    if grep -q '^kind: ScaledObject$' "$tmp_dir/nokeda.yaml"; then die "chart: a ScaledObject rendered without KEDA's API with $v (make deploy would fail before make keda)"; fi
    python3 - "$tmp_dir/hpa.yaml" <<'EOF' || die "chart: an HPA-managed Deployment renders replicas with $v (ADR-011)"
import re, sys
hpa, replicas = set(), {}
for doc in open(sys.argv[1]).read().split("\n---\n"):
    if re.search(r"^kind: (HorizontalPodAutoscaler|ScaledObject)$", doc, re.M):
        m = re.search(r"^  scaleTargetRef:\n(?:    .*\n)*?    name: (\S+)", doc, re.M)
        if m:
            hpa.add(m.group(1))
    elif re.search(r"^kind: Deployment$", doc, re.M):
        replicas[re.search(r"^  name: (\S+)$", doc, re.M).group(1)] = bool(re.search(r"^  replicas:", doc, re.M))
bad = sorted(n for n in hpa if replicas.get(n, False))
for n in bad:
    print(f"FAIL {n}: an HPA scales it, but the chart renders replicas", file=sys.stderr)
if not hpa:
    print("FAIL no HPA rendered", file=sys.stderr)
sys.exit(1 if bad or not hpa else 0)
EOF
  done
  ok "HPA- and KEDA-managed Deployments render no replicas: helm upgrade / rollback keep the autoscaler's count (ADR-011)"
else
  info "== helm chart: $chart/Chart.yaml not there yet (P2-1), skipped"
fi

# P3-2: alert rules are checked and unit-tested with promtool, from the same Prometheus
# image version that kube-prometheus-stack runs (keep in sync with deploy/monitoring).
PROMTOOL_IMAGE=quay.io/prometheus/prometheus:v3.16.0
rules=$chart/rules/drawguess.rules.yaml
rule_tests=deploy/monitoring/rules-tests/drawguess.rules.test.yaml
if [[ -f $rules ]]; then
  info "== alert rules (promtool)"
  require_tool docker
  promtool=(docker run --rm -v "$REPO_ROOT":/w:ro -w /w --entrypoint /bin/promtool "$PROMTOOL_IMAGE")
  "${promtool[@]}" check rules "$rules" >/dev/null
  "${promtool[@]}" test rules "$rule_tests" >/dev/null
  ok "promtool: rules valid, $(grep -c '^  - name:' "$rule_tests") rule test(s) pass"
fi

shopt -s nullglob
dashboards=(deploy/monitoring/dashboards/*.json)
shopt -u nullglob
for d in "${dashboards[@]}"; do
  python3 -m json.tool "$d" >/dev/null || die "invalid JSON: $d"
done
((${#dashboards[@]} == 0)) || ok "${#dashboards[@]} dashboard(s) are valid JSON"

info "lint: all checks passed"
