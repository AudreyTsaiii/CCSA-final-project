#!/usr/bin/env bash
# Local dev dependencies (P0.5-5): Redis on 127.0.0.1:16379, PostgreSQL on 127.0.0.1:15432.
#   scripts/dev-deps.sh up     # make dev-deps       start (or keep) them and wait until healthy
#   scripts/dev-deps.sh down   # make dev-deps-down  remove them and their data volumes
#   scripts/dev-deps.sh env    # make dev-env        print the matching exports
# Only the compose project "drawguess-dev-deps" is touched (R5).
source "$(dirname "$0")/lib.sh"
require_tool docker

compose=(docker compose -f "$REPO_ROOT/deploy/dev/docker-compose.deps.yml")

print_env() {
  cat <<'EOF'
export REDIS_URL=redis://127.0.0.1:16379
export PGHOST=127.0.0.1 PGPORT=15432 PGDATABASE=drawguess PGUSER=drawguess PGPASSWORD=drawguess-dev
EOF
}

ours_running() { "${compose[@]}" ps --status running -q 2>/dev/null | grep -q .; }
port_in_use() { ss -Hltn "sport = :$1" 2>/dev/null | grep -q .; }

case ${1:-up} in
  up)
    if ! ours_running; then
      for port in 16379 15432; do
        port_in_use "$port" && die "port $port is already in use by something else (R3)"
      done
    fi
    "${compose[@]}" up -d --wait >/dev/null 2>&1 || { "${compose[@]}" ps; die "dev dependencies did not become healthy"; }
    ok "Redis on 127.0.0.1:16379, PostgreSQL on 127.0.0.1:15432 (healthy)"
    info "use them with:  eval \"\$(make -s dev-env)\""
    ;;
  down)
    "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1
    ok "dev dependencies and their volumes removed"
    ;;
  env)
    print_env
    ;;
  *)
    die "usage: dev-deps.sh up|down|env"
    ;;
esac
