# loadtest

k6 load test of the game (P3-3) and the base of demo 5. Task owner: C.

```bash
make loadtest PLAYERS=200                    # normal /ws rate limit
RAMP_S=10 HOLD_S=60 make loadtest PLAYERS=50 # shorter run
RATE_LIMIT_AVERAGE=200 make loadtest PLAYERS=1000  # raise the limit for this run only (say so in the results)
make demo-5                                   # the same load plus HPA and latency checks
```

## What a virtual player does (`drawguess.js`)

- Rooms of 4, 5, 6, 4, 5, 6 … players (200 players → 40 rooms, the last one a single player who never starts a match, hence `matches started 199`), named `load-<time>-<n>`: `scripts/loadtest.sh` gives each run its own `ROOM_PREFIX`, because the game-server keeps a match's seats for 30 s and the previous run's rooms could still be full. Each player sends `join` with **proto 2** (I1, team mode) and keeps its `playerId` (a UUID) across reconnects.
- Lobby (`tools/probe/src/autopilot.js`, shared with the demo probe): every player presses ready; the room's host presses start once all connected players are ready, both teams have a player, and the room is full (or 5 s passed, for a short last room). After `match_end` they ready again. Against the stub (first message `hello`) there is no lobby.
- While the round is drawing (and the player has a team), it draws in bursts: 2 s at 10 strokes per second (5–15 points each), then a 3 s pause. Players are out of phase, so the average is ~4 strokes per second per player (~800/s for 200). No strokes between rounds. `too_large` (the canvas is full while the timer is paused, e.g. no AI) → `clear`.
- Every stroke carries a `cid`. Its echo (stub) or broadcast to the team (real game-server) gives the client-side **round trip**, `stroke_rtt`.
- `ping` gets a `pong` (the game-server closes a socket it has not heard from for 10 s). `reconnect` closes the socket, and the next k6 iteration reconnects after 0–500 ms.
- The script uses the legacy `k6/ws` module because it exposes the handshake status, so 429s (rate limit) are counted apart from other connect failures.

Thresholds (k6 exits non-zero when one fails): 0 connect failures, 0 HTTP 429, `stroke_rtt` p99 < 150 ms, and no `unsupported_protocol` / `room_full` / `bad_message` from the server (`server_errors`, tagged by code; the other codes have thresholds that always pass, only so the summary lists every code that happened, e.g. `server errors 2 (not_drawing 2)`; demo 5 records them as `k6_server_errors_by_code`). The summary also counts `matches_started`. G4's official latency is the **server-side** fan-out p99 from Prometheus, which demo 5 checks; `stroke_rtt` adds network and queueing.

## Results

`loadtest/results/<UTC time>-<players>p.json` (k6's full summary), `.txt` (the lines above plus k6's CPU and memory) and `.log`. These are git-ignored; demo 5 copies the key numbers into its committed result in `results/demos/demo-5/`.

## Caveats

- **Same host (R4)**: k6 shares the CPU with the cluster. The `.txt` reports its CPU use; run `make preflight-measure` first.
- **Rate limit (D2/D14)**: Traefik sees one source IP per k3d node, so the effective limit is about 4 × `ingress.rateLimit.average` new `/ws` requests per second for all players together. A 200-player ramp over 30 s opens ~7 per second, far below it.
- **Stub load is lighter than the real game**: the stub echoes each stroke to its sender only, while the real server fans it out to the whole room. `FAKE_WORK_US` (0.5 ms per message in the chart) stands in for that work, so the HPA has something to react to. Re-run at IC2 with the real game-server for the numbers that count.
