#!/usr/bin/env bash
# make grafana: port-forward Grafana to http://localhost:3001 (127.0.0.1 only; R5: never
# through the Ingress) and print the login. Ctrl-C stops it.
source "$(dirname "$0")/lib.sh"
require_tool kubectl

user=$(kc -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-user}' 2>/dev/null | base64 -d) ||
  die "Grafana is not installed: make monitoring"
pw=$(kc -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d)
info "Grafana: http://localhost:3001  user: $user  password: $pw   (dashboard: DrawGuess)"
exec kubectl --context "$KUBE_CONTEXT" -n monitoring port-forward --address 127.0.0.1 svc/kps-grafana 3001:80
