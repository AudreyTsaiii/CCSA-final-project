#!/usr/bin/env bash
# make demo-9: alerting (docs/demo-scenarios.md #9, G5): run scenario 3 (the AI outage,
# scripts/demo-3.sh, with all its checks) and watch the alert pipeline. Every second during the
# demo it records, from Prometheus and Alertmanager:
#   - the AI circuit as Prometheus sees it (max drawguess_ai_circuit_open in this namespace);
#   - the AIUnavailable alert's state in Prometheus (pending / firing);
#   - whether Alertmanager holds it (active).
# Measured from the scale-down: circuit open, pending, firing (target < 60 s, G5), in
# Alertmanager; and from the scale-up: circuit closed, alert resolved, gone from Alertmanager.
# The outage is held until the alert fired and reached Alertmanager (at most 90 s after the
# scale-down), so it always has a chance to fire. Needs: make monitoring (kube-prometheus-stack).
# Budget (rules/drawguess.rules.yaml, D7): circuit breaker 5 s + scrape 10 s + rule evaluation
# 10 s + `for: 30s` = 55 s worst case; C measured 45.2 s (median of 3, P3-2).
# Env: ENV, DEMO_UNOFFICIAL (demo-lib.sh).
AI_OUTAGE_DEMO=9
AI_OUTAGE_TITLE="Alerting: AIUnavailable during an AI outage"
DEMO3_OUTAGE_S=${DEMO3_OUTAGE_S:-30}
ALERT=AIUnavailable
FIRE_LIMIT_S=60  # G5
HOLD_MAX_S=90    # the longest the AI stays down waiting for the alert
RESOLVE_MAX_S=90 # how long to wait for the alert to resolve after the scale-up

# am_start: port-forward Alertmanager (like prom_start, demo-lib.sh): kubectl itself in the
# background, on a free port, in the demo's own shell so the EXIT trap stops it.
am_start() {
  [[ -n ${DEMO_AM_URL:-} ]] && return 0
  kc -n monitoring get svc kps-alertmanager >/dev/null 2>&1 || return 1
  command kubectl --context "$KUBE_CONTEXT" -n monitoring port-forward --address 127.0.0.1 \
    svc/kps-alertmanager :9093 > "$DEMO_TMP/am-pf.log" 2>&1 &
  DEMO_BG_PIDS+=("$!")
  wait_for 20 grep -q '^Forwarding from 127' "$DEMO_TMP/am-pf.log" || return 1
  DEMO_AM_URL=http://127.0.0.1:$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) .*/\1/p' "$DEMO_TMP/am-pf.log" | head -1)
  wait_for 20 curl -fs "$DEMO_AM_URL/-/ready" >/dev/null || { DEMO_AM_URL=; return 1; }
}

# alert_sample: "<circuit 0|1|?> <none|pending|firing> <am yes|no|?>" now.
alert_sample() {
  local circuit state am
  circuit=$(curl -s --max-time 2 --get "$DEMO_PROM_URL/api/v1/query" \
    --data-urlencode "query=max(drawguess_ai_circuit_open{namespace=\"$DEMO_NS\"})" |
    python3 -c 'import sys, json; r = json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "?")' 2>/dev/null) || circuit="?"
  state=$(curl -s --max-time 2 "$DEMO_PROM_URL/api/v1/alerts" | python3 -c '
import sys, json
a = [x["state"] for x in json.load(sys.stdin)["data"]["alerts"]
     if x["labels"].get("alertname") == sys.argv[1] and x["labels"].get("namespace") == sys.argv[2]]
print("firing" if "firing" in a else "pending" if "pending" in a else "none")' "$ALERT" "$DEMO_NS" 2>/dev/null) || state="?"
  am=$(curl -s --max-time 2 --get "$DEMO_AM_URL/api/v2/alerts" --data-urlencode active=true \
    --data-urlencode "filter=alertname=\"$ALERT\"" --data-urlencode "filter=namespace=\"$DEMO_NS\"" |
    python3 -c 'import sys, json; print("yes" if json.load(sys.stdin) else "no")' 2>/dev/null) || am="?"
  echo "${circuit:-?} ${state:-?} ${am:-?}"
}
_alert_clear() { [[ $(alert_sample) == "0 none no" ]]; }
_fired_and_held() { grep -q ' firing yes$' "$DEMO_TMP/alerts.log"; }
_resolved() { [[ $(tail -1 "$DEMO_TMP/alerts.log" | cut -d' ' -f3-) == "none no" ]]; }

# first_after <t> <field> <value...>: seconds from t to the first sample after t whose field
# (2 circuit, 3 state, 4 am) is one of the values, or "none".
first_after() {
  local t=$1 f=$2
  shift 2
  awk -v t="$t" -v f="$f" -v vs=" $* " '$1 >= t && index(vs, " " $f " ") { printf "%.1f", $1 - t; found = 1; exit }
    END { if (!found) print "none" }' "$DEMO_TMP/alerts.log"
}

ai_outage_hook() {
  case $1 in
    before)
      prom_start || die "Prometheus not reachable (monitoring namespace): make monitoring first"
      am_start || die "Alertmanager not reachable (svc kps-alertmanager): make monitoring first"
      kc -n "$DEMO_NS" get prometheusrule drawguess-alerts >/dev/null 2>&1 ||
        die "no PrometheusRule drawguess-alerts in $DEMO_NS: make deploy after make monitoring"
      # a run right after another outage (demo 3, 9) must not start with the alert still active
      wait_for 120 _alert_clear || die "$ALERT is still active or the circuit open before the outage: $(alert_sample)"
      : > "$DEMO_TMP/alerts.log"
      ( while [ ! -e "$DEMO_TMP/alerts.stop" ]; do
          echo "$(now) $(alert_sample)" >> "$DEMO_TMP/alerts.log"
          sleep 1
        done ) &
      DEMO_BG_PIDS+=("$!")
      ALERT_WATCH_PID=$!
      sleep 2 # a baseline sample or two
      ;;
    down) ALERT_T0=$t0 ;;
    hold)
      # hold the outage until the alert fired and Alertmanager holds it, at most HOLD_MAX_S
      local left
      left=$(python3 -c "print(max(0, int($HOLD_MAX_S - ($(now) - $ALERT_T0))))")
      wait_for "$left" _fired_and_held || warn "$ALERT not firing in Alertmanager ${HOLD_MAX_S} s after the scale-down"
      ;;
    up) ALERT_T1=$t1 ;;
    end)
      wait_for "$RESOLVE_MAX_S" _resolved || warn "$ALERT still active ${RESOLVE_MAX_S} s after the scale-up"
      touch "$DEMO_TMP/alerts.stop"
      wait "$ALERT_WATCH_PID" 2>/dev/null || true
      cp "$DEMO_TMP/alerts.log" "$REPO_ROOT/results/demos/alerts-last.log" 2>/dev/null || true
      local open pending firing am closed resolved am_gone samples
      open=$(first_after "$ALERT_T0" 2 1)
      pending=$(first_after "$ALERT_T0" 3 pending firing)
      firing=$(first_after "$ALERT_T0" 3 firing)
      am=$(first_after "$ALERT_T0" 4 yes)
      closed=$(first_after "$ALERT_T1" 2 0)
      resolved=$(first_after "$ALERT_T1" 3 none)
      am_gone=$(first_after "$ALERT_T1" 4 no)
      samples=$(wc -l < "$DEMO_TMP/alerts.log")
      demo_metric alert_samples "$samples"
      demo_metric circuit_open_in_prometheus_s "$open" s
      demo_metric alert_pending_s "$pending" s
      demo_metric alert_firing_s "$firing" s
      demo_metric alert_in_alertmanager_s "$am" s
      # The workers keep beating while they stop (preStop sleep, then SIGTERM): the AI is really
      # gone at the last heartbeat (demo 3's last_beat, epoch ms), a few seconds after the command.
      if [[ $firing != none && ${last_beat:-} =~ ^[0-9]+$ ]]; then
        demo_metric last_heartbeat_after_scale_down_s "$(python3 -c "print(round($last_beat / 1000 - $ALERT_T0, 1))")" s
        demo_metric alert_firing_after_last_heartbeat_s "$(python3 -c "print(round($ALERT_T0 + $firing - $last_beat / 1000, 1))")" s
      fi
      demo_metric circuit_closed_after_scale_up_s "$closed" s
      demo_metric alert_resolved_after_scale_up_s "$resolved" s
      demo_metric alertmanager_cleared_after_scale_up_s "$am_gone" s
      demo_check "$ALERT inactive before the outage" true "circuit 0, no alert in Prometheus or Alertmanager"
      demo_check "$ALERT fires < ${FIRE_LIMIT_S} s after the AI went down (G5)" \
        "$([[ $firing != none ]] && awk -v s="$firing" -v l="$FIRE_LIMIT_S" 'BEGIN { print (s < l) ? "true" : "false" }' || echo false)" \
        "firing ${firing} s after the scale-down (circuit open in Prometheus ${open} s, pending ${pending} s)"
      demo_check "$ALERT reached Alertmanager" "$([[ $am != none ]] && echo true || echo false)" "${am} s after the scale-down"
      demo_check "$ALERT resolved after the AI came back" "$([[ $resolved != none && $am_gone != none ]] && echo true || echo false)" \
        "resolved ${resolved} s, gone from Alertmanager ${am_gone} s after the scale-up (circuit closed ${closed} s)"
      ;;
  esac
}

source "$(dirname "$0")/demo-3.sh"
