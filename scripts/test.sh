#!/usr/bin/env bash
# make test: unit tests for every project, identical locally and in CI.
#   - Node projects (node_projects in scripts/projects.sh): `npm test`
#   - Python projects (python_projects in scripts/projects.sh, uv): `uv run pytest`
# Projects are discovered, so a new service is tested as soon as it exists. Every Node
# project is installed before any test runs: a test may start another project in-process
# (e.g. the frontend's tests run tools/mock-ws). With no projects yet this passes and says so.
#
# Tests that need Redis / PostgreSQL read REDIS_URL and PG* (`eval "$(make -s dev-env)"`
# after `make dev-deps`); CI provides both as service containers on the same ports.
source "$(dirname "$0")/lib.sh"
source "$REPO_ROOT/scripts/projects.sh"
cd "$REPO_ROOT"

count=0
mapfile -t nodes < <(node_projects)
for dir in "${nodes[@]}"; do
  npm_install "$dir"
  require_npm_script "$dir" test
done
for dir in "${nodes[@]}"; do
  info "== $dir (node)"
  (cd "$dir" && npm test --silent)
  ok "$dir: npm test"
  count=$((count + 1))
done

mapfile -t pythons < <(python_projects)
for dir in "${pythons[@]}"; do
  info "== $dir (python)"
  (cd "$dir" && uv_run pytest)
  ok "$dir: pytest"
  count=$((count + 1))
done

if ((count == 0)); then
  info "test: no service projects yet (added by P1 tasks); nothing to run"
else
  info "test: $count project(s) passed"
fi
