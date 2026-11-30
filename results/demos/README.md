# Demo results

One JSON file per run of `make demo-<n>`, in `demo-<n>/<UTC time>-official.json` (written by `scripts/demo-lib.sh`):

- `official` / `preflight`: whether `scripts/preflight.sh --measure` passed (R4). Rehearsals with `DEMO_UNOFFICIAL=1` are written as `-unofficial.json` and git-ignored.
- `commit`, `image`, `namespace`, `hostLoad` (1-minute load average at start and end), `durationS`.
- `metrics`: the measured numbers (value + unit).
- `checks`: each success criterion from `docs/demo-scenarios.md`, with pass/fail and detail.

Only official runs on the measurement machine count for `docs/goals.md` (median of ≥ 3 runs, P3-5).
