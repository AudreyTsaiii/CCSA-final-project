# Demo results

One JSON file per run of `make demo-<n>`, in `demo-<n>/<UTC time>-official.json` (written by `scripts/demo-lib.sh`):

- `official` / `preflight` / `dirty`: a run is official only if `scripts/preflight.sh --measure` passed (R4) and it ran from a clean commit: no uncommitted change to tracked files, no app image with a `-dirty` tag (`dirty` says which, else empty). Otherwise the demo stops, unless `DEMO_UNOFFICIAL=1`. Those rehearsals are written as `-unofficial.json` and git-ignored.
- `clockDriftMs`: how far the wall clock moved against the monotonic clock during the run. Over 500 ms the clock was stepped, so the demo's times are off by the step; such a run is marked unofficial at its end. Seen on a WSL 2 host: ~1.44 s back every ~30 s. On the lab host: under 1 ms in 90 s.
- `commit`, `image`, `namespace`, `hostLoad` (1-minute load average at start and end), `durationS`.
- `metrics`: the measured numbers (value + unit).
- `checks`: each success criterion from `docs/demo-scenarios.md`, with pass/fail and detail.

Only official runs on the measurement machine count for `docs/goals.md` (median of ≥ 3 runs, P3-5).
