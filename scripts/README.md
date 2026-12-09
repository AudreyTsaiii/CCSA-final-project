# scripts

Implementations behind the Makefile targets in `AGENTS.md` §6 (cluster-up, build, deploy, demo-1 … demo-10, …). Tasks: P0-1, P3-4.

Conventions:

- Every script starts with `source "$(dirname "$0")/lib.sh"`. That gives `set -euo pipefail`, a root guard, `kc` / `hc` (kubectl / helm pinned to `k3d-drawguess`), `info` / `ok` / `warn` / `fail` / `die`, `git_sha`, and `not_implemented <target> <task>` (exit 2).
- A stub script ends with `not_implemented`; the roadmap task named in its header replaces it.
- `demo.sh <n>` dispatches to `demo-<n>.sh`. Each demo script sources `demo-lib.sh` and is built from `demo_begin` (runs `preflight.sh --measure`) → the action, with `probe_start/stop` (rooms of the run, `probe_room`), `sampler_start/stop` and `prom_start`/`prom_query` (call `prom_start` in the demo's shell before any `$(prom_query …)`) → `demo_metric` / `demo_check` → `demo_end`. `demo-7.sh` and `demo-10.sh` are the reference examples for the A and B demos.
- `stub-fake.sh <component> '<query>'` sets the stub's fake metrics on every pod of a component (KEDA and alert tests).
- `host-sysctl.sh` is the only script run as root (`make host-sysctl`); it does not source `lib.sh`.
- `lint.sh` / `test.sh` (`make lint` / `make test`, also what CI runs) discover service projects through `projects.sh`; see the convention in `AGENTS.md` §6. With no projects they pass and say so.
- Lint: `make lint` (includes `shellcheck -x -P scripts scripts/*.sh`) must be clean.
