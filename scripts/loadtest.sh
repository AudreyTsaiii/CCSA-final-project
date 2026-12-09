#!/usr/bin/env bash
# make loadtest PLAYERS=200: run loadtest/drawguess.js (k6) against the Ingress.
#   - Summary: loadtest/results/<UTC time>-<players>p.json (k6's full summary) and .txt.
#   - k6 runs on the same host as the cluster (R4): its CPU and memory use are reported.
#   - Rate limit (D2/D14): the test runs against the normal /ws limit. RATE_LIMIT_AVERAGE=N
#     raises it for this run only (helm upgrade --reuse-values, restored afterwards); say so
#     when presenting the numbers.
# Env: ENV=dev|prod, RAMP_S (30), HOLD_S (120), RATE_LIMIT_AVERAGE.
# Exit code: k6's (non-zero when a threshold failed: connect failures, 429s, round-trip p99).
source "$(dirname "$0")/lib.sh"
require_tool k6 helm kubectl

players=${1:-200}
[[ $players =~ ^[0-9]+$ ]] || die "PLAYERS must be a number, got: $players"
env=${ENV:-dev}
ns="drawguess-$env"
host=localhost
[[ $env == prod ]] && host=prod.localhost
ramp=${RAMP_S:-30}
hold=${HOLD_S:-120}

kc -n "$ns" get deploy drawguess-game-server >/dev/null 2>&1 || die "DrawGuess is not deployed in $ns"

restore_limit=""
if [[ -n ${RATE_LIMIT_AVERAGE:-} ]]; then
  read -r old_avg old_burst < <(hc get values drawguess -n "$ns" --all -o json |
    python3 -c 'import sys, json; r = json.load(sys.stdin)["ingress"]["rateLimit"]; print(r["average"], r["burst"])')
  hc upgrade drawguess "$REPO_ROOT/deploy/helm/drawguess" -n "$ns" --reuse-values \
    --set "ingress.rateLimit.average=$RATE_LIMIT_AVERAGE" --set "ingress.rateLimit.burst=$((RATE_LIMIT_AVERAGE * 2))" >/dev/null
  restore_limit="--set ingress.rateLimit.average=$old_avg --set ingress.rateLimit.burst=$old_burst"
  warn "rate limit raised for this run: average $old_avg -> $RATE_LIMIT_AVERAGE per k3d node (D14)"
  sleep 3 # Traefik picks up the Middleware change
fi

mkdir -p "$REPO_ROOT/loadtest/results"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out="$REPO_ROOT/loadtest/results/$stamp-${players}p"
info "k6: $players players (ramp ${ramp}s, hold ${hold}s) -> ws://$host:8080/ws"
rc=0
/usr/bin/time -f '%P %M' -o "$out.time" \
  k6 run --quiet -e "BASE_URL=ws://$host:8080/ws" -e "PLAYERS=$players" -e "RAMP_S=$ramp" -e "HOLD_S=$hold" \
  -e "ROOM_PREFIX=load-$(date +%s)" -e "SUMMARY_FILE=$out.json" "$REPO_ROOT/loadtest/drawguess.js" > "$out.txt" 2> "$out.log" || rc=$?

if [[ -n $restore_limit ]]; then
  # shellcheck disable=SC2086 # two --set arguments
  hc upgrade drawguess "$REPO_ROOT/deploy/helm/drawguess" -n "$ns" --reuse-values $restore_limit >/dev/null
  info "rate limit restored"
fi

read -r cpu_pct rss_kb < "$out.time"
echo "k6 used ${cpu_pct} of one CPU on average, max RSS $((rss_kb / 1024)) MB" >> "$out.txt"
cat "$out.txt"
info "summary: ${out#"$REPO_ROOT"/}.json"
((rc == 0)) || warn "k6 thresholds failed (exit $rc): see ${out#"$REPO_ROOT"/}.txt / .log"
exit "$rc"
