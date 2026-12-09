#!/usr/bin/env bash
# make demo-5: load test with HPA scale-out and scale-in (docs/demo-scenarios.md #5, G4).
# Runs `make loadtest PLAYERS=$PLAYERS` (default 200) and measures:
#   - game-server replicas: peak during the load (must exceed the HPA minimum) and the time
#     to scale back to the minimum after the load stops (metrics lag + D3 window);
#   - stroke fan-out p99 on the server side (Prometheus, G4: < 150 ms) and the client-side
#     round trip p99 (k6);
#   - k6 connect failures and HTTP 429s (must be 0, D2/D14), and k6's own CPU use (R4).
# Env: PLAYERS (200), RAMP_S (30), HOLD_S (120), RATE_LIMIT_AVERAGE, ENV, DEMO_UNOFFICIAL.
source "$(dirname "$0")/demo-lib.sh"

players=${PLAYERS:-200}
ramp=${RAMP_S:-30}
hold=${HOLD_S:-120}
demo_begin 5 "Load test: $players players, HPA scale-out and scale-in"

hpa_get() { kc -n "$DEMO_NS" get hpa drawguess-game-server -o jsonpath="$1"; }
hpa_min=$(hpa_get '{.spec.minReplicas}') || die "no HPA drawguess-game-server in $DEMO_NS (P2-6a)"
window=$(hpa_get '{.spec.behavior.scaleDown.stabilizationWindowSeconds}')
at_min() { [[ $(hpa_get '{.status.currentReplicas}') == "$hpa_min" ]]; }
if ! at_min; then
  info "waiting for game-server to be back at $hpa_min replicas before starting (up to 7 min)"
  wait_for 420 at_min || die "HPA is not at its minimum; a previous load is still being scaled in"
fi
prom_start || true # the port-forward, in this shell: later queries run inside $(...)

# Sample the HPA every 5 s while the load runs.
( peak=0 first=""
  start=$(date +%s)
  while [ ! -e "$DEMO_TMP/hpa.stop" ]; do
    cur=$(hpa_get '{.status.currentReplicas}')
    ((cur > peak)) && peak=$cur
    [[ -z $first && $cur -gt $hpa_min ]] && first=$(( $(date +%s) - start ))
    sleep 5
  done
  echo "$peak ${first:-none}" > "$DEMO_TMP/hpa.txt" ) &
DEMO_BG_PIDS+=($!)
hpa_sampler=$!

rc=0
ENV=$DEMO_ENV RAMP_S=$ramp HOLD_S=$hold "$REPO_ROOT/scripts/loadtest.sh" "$players" > "$DEMO_TMP/loadtest.out" 2>&1 || rc=$?
load_end=$(now)
touch "$DEMO_TMP/hpa.stop"
wait "$hpa_sampler" 2>/dev/null || true
read -r peak first_out < "$DEMO_TMP/hpa.txt"
sed 's/^/  k6: /' "$DEMO_TMP/loadtest.out" >&2

summary=$(sed -n 's/^summary: //p' "$DEMO_TMP/loadtest.out")
read -r k6_fail k6_429 k6_sessions k6_rtt99 k6_rate k6_refused k6_errors k6_codes < <(python3 -c "
import json, re; m = json.load(open('$REPO_ROOT/$summary'))['metrics']
v = lambda n, s: m.get(n, {}).get('values', {}).get(s, 0)
refused = sum(int(v('server_errors{code:%s}' % c, 'count')) for c in ('unsupported_protocol', 'room_full', 'bad_message'))
codes = ','.join('%s:%d' % (re.match(r'server_errors\{code:(\w+)\}', k).group(1), int(x['values']['count']))
                 for k, x in sorted(m.items()) if re.match(r'server_errors\{code:\w+\}', k) and x['values']['count'] > 0) or '-'
print(int(v('ws_connect_failed', 'count')), int(v('http_429', 'count')), int(v('ws_sessions', 'count')), round(v('stroke_rtt', 'p(99)'), 1), round(v('strokes_sent', 'rate')), refused, int(v('server_errors', 'count')), codes)")
k6_cpu=$(sed -n 's/^k6 used \([0-9]*\)%.*/\1/p' "$DEMO_TMP/loadtest.out")

# Server-side fan-out p99 over the ramp + hold, from Prometheus.
p99=$(prom_query "histogram_quantile(0.99, sum by (le) (increase(drawguess_stroke_fanout_seconds_bucket{namespace=\"$DEMO_NS\"}[$((ramp + hold))s])))")
p99_ms=$(awk -v v="$p99" 'BEGIN { if (v ~ /^[0-9.e+-]+$/) printf "%.1f", v * 1000; else print v }')

info "load stopped; waiting for scale-in to $hpa_min replicas (window ${window}s + metrics lag)"
if wait_for 420 at_min; then scaled_in=true; else scaled_in=false; fi
scale_in_s=$(elapsed "$load_end")

demo_metric players "$players"
demo_metric strokes_per_second "$k6_rate" /s
demo_metric ws_sessions "$k6_sessions"
demo_metric hpa_min "$hpa_min"
demo_metric hpa_peak_replicas "$peak"
demo_metric first_scale_out_seconds "$first_out" s
demo_metric fanout_p99_ms "$p99_ms" ms
demo_metric client_rtt_p99_ms "$k6_rtt99" ms
demo_metric scale_in_seconds "$scale_in_s" s
demo_metric scale_down_window_seconds "$window" s
demo_metric k6_cpu_percent "${k6_cpu:-?}" "% of one CPU"
demo_metric k6_server_errors "$k6_errors"
demo_metric k6_server_errors_by_code "$k6_codes"
demo_check "k6: no failed WebSocket connects" "$([[ $k6_fail == 0 ]] && echo true || echo false)" "$k6_fail failed of $k6_sessions"
demo_check "k6: no HTTP 429 (rate limit)" "$([[ $k6_429 == 0 ]] && echo true || echo false)" "$k6_429"
demo_check "k6: players accepted (protocol, room size)" "$([[ $k6_refused == 0 ]] && echo true || echo false)" "$k6_refused refused, $k6_errors server errors in all ($k6_codes)"
demo_check "HPA scaled out above its minimum" "$([[ $peak -gt $hpa_min ]] && echo true || echo false)" "peak $peak > min $hpa_min"
demo_check "stroke fan-out p99 < 150 ms" "$(awk -v v="$p99_ms" 'BEGIN { print (v ~ /^[0-9.]+$/ && v < 150) ? "true" : "false" }')" "${p99_ms} ms (server side)"
demo_check "scaled back in to the minimum" "$scaled_in" "${scale_in_s} s after the load stopped"
((rc == 0)) || warn "k6 thresholds failed (exit $rc); see the k6 lines above"
demo_end
