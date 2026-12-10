# shellcheck shell=bash
# Framework for scripts/demo-<n>.sh (P3-4). Source it, then:
#   demo_begin <n> "<title>" [--fresh] preflight (R4), context, result file setup; --fresh (demo 1)
#                                     expects DrawGuess NOT to be deployed yet
#   demo_metric <key> <value> [unit]  record a measured number
#   demo_check <name> <true|false> "<detail>"
#   demo_end                          print the summary, write the JSON, exit 0 iff all checks pass
# Helpers: now, elapsed, wait_for, deployments_ready, rebalance, probe_room/probe_start/probe_stop/probe_game,
#          sampler_start/sampler_stop, prom_start/prom_query.
#
# Official vs rehearsal (R4): a run is official only if `scripts/preflight.sh --measure`
# passes, it runs from a clean commit (no uncommitted tracked file, no -dirty image tag), and
# the wall clock was not stepped during it (clockDriftMs within 0.5 s).
# DEMO_UNOFFICIAL=1 runs anyway and marks the result unofficial (never use it for
# docs/goals.md). Results: results/demos/demo-<n>/<UTC time>-{official,unofficial}.json.
# Env: ENV=dev|prod (default dev), DEMO_UNOFFICIAL=1, DEMO_NODE=<node> (demos 7, 10).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
source "$REPO_ROOT/scripts/projects.sh"

DEMO_ENV=${ENV:-dev}
DEMO_NS="drawguess-$DEMO_ENV"
DEMO_TMP=$(mktemp -d)
DEMO_BG_PIDS=()
_demo_cleanup() {
  local pid
  # `|| true`: under set -e a failing command in the EXIT trap would become the exit code
  # (a helper that already finished made every passing demo exit 1).
  for pid in "${DEMO_BG_PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -rf "$DEMO_TMP"
}
trap _demo_cleanup EXIT

now() { date +%s.%N; }
elapsed() { printf '%.1f' "$(echo "$(now) - $1" | bc)"; } # seconds since $1, 1 decimal

# wait_for <timeout_s> <command...>: poll every 0.5 s until the command succeeds; 1 on timeout.
wait_for() {
  local timeout=$1 end
  shift
  end=$(( $(date +%s) + timeout ))
  until "$@"; do
    [ "$(date +%s)" -ge "$end" ] && return 1
    sleep 0.5
  done
}

# True when every Deployment in the namespace has readyReplicas == spec.replicas, and every
# HPA-managed one at least its minReplicas (ADR-011: a fresh install starts it at 1 pod).
deployments_ready() {
  # '|'-separated: readyReplicas is absent (not 0) at 0 replicas (ai-inference in KEDA's idle profile)
  kc -n "$DEMO_NS" get deploy -o jsonpath='{range .items[*]}{.status.readyReplicas}|{.spec.replicas}{"\n"}{end}' |
    awk -F'|' '$1 + 0 != $2 + 0 { bad = 1 } END { exit bad }' && hpa_minimums_ready "$DEMO_NS"
}

# Spread pods over the zones again (Kubernetes never moves pods back by itself).
rebalance() {
  local d
  kc -n "$DEMO_NS" rollout restart deploy >/dev/null
  for d in $(kc -n "$DEMO_NS" get deploy -o name); do
    kc -n "$DEMO_NS" rollout status "$d" --timeout=180s >/dev/null
  done
}

demo_begin() {
  DEMO_N=$1 DEMO_TITLE=$2
  DEMO_T0=$(now)
  DEMO_CLOCKS0=$(_clocks)
  DEMO_STAMP=$(date -u +%Y%m%dT%H%M%SZ)
  : > "$DEMO_TMP/metrics.tsv"
  : > "$DEMO_TMP/checks.tsv"
  info "=== demo $DEMO_N: $DEMO_TITLE  ($DEMO_NS)"

  k3d cluster get "$CLUSTER_NAME" >/dev/null 2>&1 || die "cluster $CLUSTER_NAME is not running: make cluster-up"
  if [[ ${3:-} != --fresh ]]; then
    kc -n "$DEMO_NS" get deploy drawguess-game-server >/dev/null 2>&1 || die "DrawGuess is not deployed in $DEMO_NS: make build deploy ENV=$DEMO_ENV"
  fi

  DEMO_OFFICIAL=true
  DEMO_PREFLIGHT=pass
  if ! "$REPO_ROOT/scripts/preflight.sh" --measure > "$DEMO_TMP/preflight.txt" 2>&1; then
    DEMO_PREFLIGHT=$(grep '^.*FAIL' "$DEMO_TMP/preflight.txt" | sed 's/\x1b\[[0-9;]*m//g; s/^FAIL //' | paste -sd ';' -)
    if [[ ${DEMO_UNOFFICIAL:-0} != 1 ]]; then
      cat "$DEMO_TMP/preflight.txt" >&2
      die "preflight --measure failed: numbers would not be trustworthy (R4). Fix it, or rehearse with DEMO_UNOFFICIAL=1"
    fi
    DEMO_OFFICIAL=false
    warn "UNOFFICIAL run (DEMO_UNOFFICIAL=1): $DEMO_PREFLIGHT"
  fi
  # A result counts only if it can be reproduced from the commit it records (fivefive55,
  # PR #3): no uncommitted change to tracked files, no app image with a -dirty tag running.
  DEMO_DIRTY=$(demo_dirty)
  if [[ -n $DEMO_DIRTY ]]; then
    if [[ ${DEMO_UNOFFICIAL:-0} != 1 ]]; then
      die "not a clean commit ($DEMO_DIRTY): commit, make build deploy, or rehearse with DEMO_UNOFFICIAL=1"
    fi
    DEMO_OFFICIAL=false
    warn "UNOFFICIAL run: $DEMO_DIRTY"
  fi
  DEMO_LOAD_START=$(cut -d' ' -f1 /proc/loadavg)
  demo_image
}
# _clocks: the wall clock and the monotonic clock, read together ("<wall s> <monotonic s>").
_clocks() { python3 -c 'import time; print(time.time(), time.monotonic())'; }
# demo_dirty: why this run is not from a clean commit ("" when it is).
demo_dirty() {
  local files images why=()
  files=$(git -C "$REPO_ROOT" status --porcelain --untracked-files=no | wc -l)
  images=$(kc -n "$DEMO_NS" get deploy -o jsonpath='{range .items[*]}{range .spec.template.spec.containers[*]}{.image}{"\n"}{end}{end}' 2>/dev/null |
    grep -c -- '-dirty' || true)
  ((files == 0)) || why+=("$files uncommitted tracked file(s)")
  ((images == 0)) || why+=("$images app image(s) with a -dirty tag")
  local IFS=';'
  echo "${why[*]}"
}
# The game-server image under test (empty until deployed: demo 1 calls it again after deploying).
demo_image() {
  DEMO_IMAGE=$(kc -n "$DEMO_NS" get deploy drawguess-game-server -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
}

demo_metric() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$DEMO_TMP/metrics.tsv"
  info "  $1 = $2 ${3:-}"
}

demo_check() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >> "$DEMO_TMP/checks.tsv"
  if [[ $2 == true ]]; then ok "$1 ${3:+($3)}"; else fail "$1 ${3:+($3)}"; fi
}

demo_end() {
  local load_end out
  load_end=$(cut -d' ' -f1 /proc/loadavg)
  # The demo's times come from the wall clock (now / elapsed, and the Kubernetes timestamps).
  # If it was stepped during the run (seen: WSL 2 steps it back ~1.44 s every ~30 s, fivefive55,
  # PR #4), they are off by the step, so such a run is not official. NTP's gradual slewing stays
  # far below 0.5 s over a demo (at most 0.18 s in 6 minutes at its 500 ppm limit).
  DEMO_CLOCK_DRIFT_MS=$(python3 -c "
w0, m0 = map(float, '$DEMO_CLOCKS0'.split()); w1, m1 = map(float, '$(_clocks)'.split())
print(round(((w1 - w0) - (m1 - m0)) * 1000))")
  if ((${DEMO_CLOCK_DRIFT_MS#-} > 500)); then
    DEMO_OFFICIAL=false
    warn "UNOFFICIAL run: the wall clock moved ${DEMO_CLOCK_DRIFT_MS} ms against the monotonic one during the demo (stepped)"
  fi
  mkdir -p "$REPO_ROOT/results/demos/demo-$DEMO_N"
  out="$REPO_ROOT/results/demos/demo-$DEMO_N/$DEMO_STAMP-$([[ $DEMO_OFFICIAL == true ]] && echo official || echo unofficial).json"
  python3 - "$DEMO_TMP" "$out" <<EOF
import json, sys, csv
tmp, out = sys.argv[1], sys.argv[2]
def rows(name):
    with open(f"{tmp}/{name}") as f:
        return [r for r in csv.reader(f, delimiter="\t") if r]
def num(v):
    try: return float(v) if "." in v else int(v)
    except ValueError: return v
result = {
    "demo": $DEMO_N, "title": "$DEMO_TITLE", "startedAt": "$DEMO_STAMP",
    "official": "$DEMO_OFFICIAL" == "true", "preflight": "$DEMO_PREFLIGHT", "dirty": "$DEMO_DIRTY",
    "clockDriftMs": $DEMO_CLOCK_DRIFT_MS,
    "namespace": "$DEMO_NS", "commit": "$(git_sha)", "image": "$DEMO_IMAGE",
    "hostLoad": {"start": float("$DEMO_LOAD_START"), "end": float("$load_end")},
    "durationS": round(float("$(elapsed "$DEMO_T0")"), 1),
    "metrics": {k: {"value": num(v), "unit": u} for k, v, u in rows("metrics.tsv")},
    "checks": [{"name": n, "pass": p == "true", "detail": d} for n, p, d in rows("checks.tsv")],
}
json.dump(result, open(out, "w"), indent=2)
EOF
  local failed
  failed=$(awk -F'\t' '$2 != "true"' "$DEMO_TMP/checks.tsv" | wc -l)
  info "=== demo $DEMO_N: $(( $(wc -l < "$DEMO_TMP/checks.tsv") - failed )) of $(wc -l < "$DEMO_TMP/checks.tsv") checks passed; host load $DEMO_LOAD_START -> $load_end; $([[ $DEMO_OFFICIAL == true ]] && echo official || echo UNOFFICIAL)"
  info "    result: ${out#"$REPO_ROOT"/}"
  ((failed == 0))
}

# --- player probe (tools/probe) ---------------------------------------------------------
# probe_room: the probe's room prefix for this run (rooms demo<n>-probe-<time>-<i>). The
# game-server keeps a match's seats for its roster until the match ends or has had nobody for
# 30 s, so fixed room names played by the previous demo could still be full (room_full).
probe_room() { echo "demo$DEMO_N-probe-$(date +%s)"; }
# probe_start <clients> <max seconds>: simulated players through the Ingress, in background.
probe_start() {
  require_tool node
  npm_install "$REPO_ROOT/tools/probe" >/dev/null
  local host=localhost
  [[ $DEMO_ENV == prod ]] && host=prod.localhost
  node "$REPO_ROOT/tools/probe/src/probe.js" --url "ws://$host:8080/ws" --clients "$1" --duration "$2" \
    --room "$(probe_room)" > "$DEMO_TMP/probe.json" 2> "$DEMO_TMP/probe.log" &
  DEMO_PROBE_PID=$!
  DEMO_BG_PIDS+=("$DEMO_PROBE_PID")
}
# probe_game <probe.json>: record what the server spoke, whether the players played and the
# rounds they saw (rounds_unended: seen starting, never ending; demo 4 checks it is 0), and
# check that the server accepted them (proto 2: no unsupported_protocol / room_full / bad_message).
probe_game() {
  local g server playing matches errors refused r_started r_ended r_state r_unended
  g=$(python3 - "$1" <<'EOF'
import json, sys
s = json.load(open(sys.argv[1]))
e = s.get("errors", {})
refused = sum(e.get(k, 0) for k in ("unsupported_protocol", "room_full", "bad_message"))
r = s.get("rounds") or {}
n = lambda k: "?" if r.get(k) is None else r[k]  # an old probe without round counts: "?", not 0
print(s.get("server", "?"), s.get("playingClients", 0), s.get("matchStarts", 0), ",".join(f"{k}:{v}" for k, v in e.items()) or "-", refused,
      n("started"), n("ended"), n("endedFromState"), n("unended"))
EOF
  ) || g="? 0 0 - ? ? ? ? ?" # unreadable probe output: refused "?" fails the check below
  read -r server playing matches errors refused r_started r_ended r_state r_unended <<< "$g"
  demo_metric probe_server "$server"
  demo_metric probe_playing_clients "$playing"
  demo_metric probe_match_starts "$matches"
  demo_metric probe_errors "$errors"
  demo_metric probe_rounds_started "$r_started"
  demo_metric probe_rounds_ended "$r_ended"
  demo_metric probe_rounds_ended_from_state "$r_state"
  demo_metric probe_rounds_unended "$r_unended"
  demo_check "players accepted by the server (protocol, room size)" "$([[ $refused == 0 && $server != none ]] && echo true || echo false)" "server $server, errors $errors"
}
# probe_stop: end the probe, record its numbers and the reconnect check (G2: < 5 s).
probe_stop() {
  # `|| true`: under set -e, a probe that already exited (kill) or exited non-zero (wait) would
  # end the demo here, before its numbers are recorded
  kill -TERM "$DEMO_PROBE_PID" 2>/dev/null || true
  wait "$DEMO_PROBE_PID" 2>/dev/null || true
  cp "$DEMO_TMP/probe.json" "$REPO_ROOT/results/demos/probe-last.json" 2>/dev/null || true
  local s
  s=$(python3 -c "
import json; s = json.load(open('$DEMO_TMP/probe.json'))
print(s['clients'], s['affectedClients'], s['outages'], s['unrecovered'], s['reconnectMs']['max'] or 0, s['reconnectMs']['p95'] or 0, s['gapMs']['max'] or 0, ','.join(f'{k}:{v}' for k, v in s['reasons'].items()) or '-')")
  read -r p_clients p_affected p_outages p_unrec p_max p_p95 p_gap p_reasons <<< "$s"
  probe_game "$DEMO_TMP/probe.json"
  demo_metric probe_clients "$p_clients"
  demo_metric probe_affected_clients "$p_affected"
  demo_metric probe_outages "$p_outages"
  demo_metric probe_outage_reasons "$p_reasons"
  demo_metric reconnect_max_ms "$p_max" ms
  demo_metric reconnect_p95_ms "$p_p95" ms
  demo_metric player_gap_max_ms "$p_gap" ms
  demo_check "every affected player reconnected" "$([[ $p_unrec == 0 ]] && echo true || echo false)" "$p_unrec unrecovered"
  demo_check "players reconnect < 5 s" "$([[ $p_max -lt 5000 ]] && echo true || echo false)" "max ${p_max} ms after detecting the failure"
}

# --- availability sampler ---------------------------------------------------------------
# sampler_start: record the minimum ready count per Deployment every 0.5 s.
sampler_start() {
  ( declare -A min=()
    while [ ! -e "$DEMO_TMP/sampler.stop" ]; do
      while read -r name ready; do
        ready=${ready:-0}
        if [[ -z ${min[$name]:-} || $ready -lt ${min[$name]} ]]; then min[$name]=$ready; fi
      done < <(kc -n "$DEMO_NS" get deploy -o jsonpath='{range .items[*]}{.metadata.name} {.status.readyReplicas}{"\n"}{end}')
      sleep 0.5
    done
    for name in "${!min[@]}"; do printf '%s %s\n' "$name" "${min[$name]}"; done > "$DEMO_TMP/sampler.txt"
  ) &
  DEMO_SAMPLER_PID=$!
  DEMO_BG_PIDS+=("$DEMO_SAMPLER_PID")
}
sampler_stop() { touch "$DEMO_TMP/sampler.stop"; wait "$DEMO_SAMPLER_PID" 2>/dev/null || true; }
sampler_min() { awk -v n="$1" '$1 == n { print $2 }' "$DEMO_TMP/sampler.txt"; } # sampler_min <deployment>

# --- Prometheus -------------------------------------------------------------------------
# prom_start: port-forward Prometheus for prom_query; 1 without monitoring. Run it in the
# demo's own shell, not inside $(...), so the EXIT trap gets the pid. kubectl itself is the
# background job: `kc ... &` would record the pid of a subshell, and killing that left
# kubectl running after the demo (seen: a forward still up 3 days later). It listens on a
# free port that kubectl picks, so a leftover forward or a parallel run cannot collide.
prom_start() {
  [[ -n ${DEMO_PROM_URL:-} ]] && return 0
  kc -n monitoring get svc kps-prometheus >/dev/null 2>&1 || return 1
  if [[ $BASHPID != "$$" ]]; then
    warn "prom_start in a subshell: its port-forward would outlive the demo; call prom_start first"
    return 1
  fi
  command kubectl --context "$KUBE_CONTEXT" -n monitoring port-forward --address 127.0.0.1 \
    svc/kps-prometheus :9090 > "$DEMO_TMP/prom-pf.log" 2>&1 &
  DEMO_BG_PIDS+=("$!")
  wait_for 20 grep -q '^Forwarding from 127' "$DEMO_TMP/prom-pf.log" || return 1
  DEMO_PROM_URL=http://127.0.0.1:$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) .*/\1/p' "$DEMO_TMP/prom-pf.log" | head -1)
  wait_for 20 curl -fs "$DEMO_PROM_URL/-/ready" >/dev/null || { DEMO_PROM_URL=; return 1; }
}
# prom_query '<PromQL>': first value of an instant query, or "none"; "unavailable" without
# monitoring. Inside $(...) it needs prom_start (or a prom_query) in the demo's shell first.
prom_query() {
  prom_start || { echo unavailable; return; }
  curl -s --get "$DEMO_PROM_URL/api/v1/query" --data-urlencode "query=$1" |
    python3 -c "import sys, json; r = json.load(sys.stdin)['data']['result']; print(r[0]['value'][1] if r else 'none')"
}
