# game-server

Stateless WebSocket server (lane A): rooms, strokes with `seq`, round timer, scoring, AI snapshots and guesses. All room state is in Redis (I2), scores also go to PostgreSQL; a killed pod loses only its sockets. Protocol and shapes: `contracts/` (I1, I2); runtime contract: `contracts/services.md` (I4, I5). Tasks: P1-2 (done), P2-5a (done), P2-3, P2-4.

Stack (AGENTS.md §3): Node.js 24 + TypeScript (run directly with Node's type stripping; `npm run lint` type-checks with `tsc`), `ws`, `ioredis`, `pg`, `prom-client`, `ajv`.

## Run locally

```bash
make dev-deps && eval "$(make -s dev-env)"   # Redis 127.0.0.1:16379, PostgreSQL 127.0.0.1:15432 (R3)
cd services/game-server && npm ci
PORT=8081 node src/main.ts                     # ws://localhost:8081/ws
```

In a second terminal, an AI that guesses (tools/fake-ai):

```bash
eval "$(make -s dev-env)"
cd tools/fake-ai && npm ci && node src/main.js
```

Without any AI worker (no `ai:last_ok` heartbeat) the AI circuit is open and every round timer stays paused (P2-5a): drawing and chat work, rounds never time out. Run the fake AI to play full rounds.

Environment (chart-provided, `contracts/services.md`): `PORT`, `REDIS_URL` (required), `PGHOST` `PGPORT` `PGDATABASE` `PGUSER` `PGPASSWORD` (PostgreSQL is required: without `PGHOST` the server stays unready; `PG_DISABLED=1` runs without it, scores not stored), `SNAPSHOT_INTERVAL_MS` (1000), `POD_NAME`, `COMPONENT`, `VERSION`, `LOG_LEVEL`. Tests only: `KEY_PREFIX`, `ROUND_MS`, `BREAK_MS`, `STROKE_CAP`.

## How it works

| File | Role |
|---|---|
| `src/main.ts` | HTTP starts first: `/healthz` always, `/readyz` (Redis command + subscriber connections and PostgreSQL, checked every 2 s in the background; 503 until Redis is reached, retried every 2 s, and from SIGTERM on), `/metrics`, `/internal/rooms` (I5); upgrade on `/ws` once Redis is reached; SIGTERM |
| `src/game.ts` | Connections (join within 5 s, per-connection message order, limits counted at arrival, at most 50 queued messages, 16 KB frames), Pub/Sub fan-out (lenient: known types, unknown fields dropped, `ai_guess` only from `ai-inference/…`), the per-room owner loop (lease, timer, snapshots, judging `ai_guess`), ping every 2 s; a client silent for 10 s (no pong) is cut off and loses its seat |
| `src/store.ts` | Redis keys and the Lua scripts: join (8 seats, seat token), leave (only by the connection holding the seat), stroke and clear (cid dedupe + per-round cap + `INCR` + `RPUSH` + `PUBLISH` in one script, so list order = channel order = `seq`), round end / start (compare-and-set on round + phase, scoring; a guess at or after the deadline is a timeout, unless the round is paused or its timeout is held for the AI circuit (P2-5a)), snapshot enqueue (`SET ai:pending NX EX 5` + `XADD`), lease; presence refresh keeps every key of a room with connected players alive |
| `src/room.ts` | Pure rules: word choice, score `10 + whole seconds left`, case-insensitive guess match, timer actions |
| `src/ratelimit.ts` | Pure: 30 stroke/clear and 2 chat per second, 100 frames of any kind per second; 3 violations in 10 s close with 1008 |
| `src/contract.ts` | Lenient parsing of client and Pub/Sub messages (fixed type lists, `removeAdditional: true`), strict checks for the tests |
| `src/scores.ts` | `round_scores` table in PostgreSQL, written asynchronously after each round and retried for ~30 s; if PostgreSQL stays down longer, that round is missing there (no durable retry queue in P1-2) |

- Every room-wide message goes through the channel `room:{id}`, also back to the publishing pod: one path for one pod or many. Every joiner waits until the room's channel is subscribed. A client joining gets `state` (strokes after `lastSeq`, or all when `lastSeq` predates the current canvas); messages arriving while the state is built and sent are buffered, strokes it already has are not sent twice, and `round_start` / `round_end` the state already reflects are dropped. A join that fails releases its seat. Joins are refused (`reconnect`) while this pod's subscriber is down, and at most 4 joins build and send their state at once (a join waiting more than 3 s for its turn is asked to reconnect).
- A `state` that would exceed one 16 KB frame carries the first strokes, and its `seq` is the last of those, so a client that drops mid-replay reconnects from what it really has; the rest follow as `stroke` messages in `seq` order, written with back-pressure.
- The stroke cap (2000) counts every stroke accepted in the round; a clear does not reset it.
- `players` lists the connected players and up to 8 disconnected ones that have points; disconnected players with 0 points are forgotten at the end of a round, so the list stays small.
- A room nobody was in when its round ran out starts a fresh round for the next joiner (a drawing round only 6 s after its deadline, and never while paused; P2-5a below).
- Each connection remembers its round and phase: a `round_start` / `round_end` it already reflects, or an `ai_guess` for another round, is never sent to it, also after the join.
- Seats are renewed every 2 s with the time each client was last heard, and only by the connection holding the seat (token). A connection replaced by a newer connection of the same player is closed with 1000; one whose seat is gone (freed elsewhere, or expired while the room filled up to 8) is asked to reconnect (1012). Strokes, clears and chat are accepted only from the connection holding the seat (checked in the same Lua script: held by a newer connection closes with 1000; no token, or a seat that expired (not heard for 6 s), asks to reconnect, even when the room is not full), and a `cid` must start with the sender's `playerId`.
- Every frame is checked and rate-limited when it arrives; only accepted messages wait for Redis, and more than 50 waiting closes with 1013 (the server is overloaded). After the 3rd violation nothing more is accepted; messages accepted before are still handled (and echoed, 200 ms grace), then the socket closes with 1008.
- An `ai_guess` must have seen the canvas after the last clear and no later than the room's current `seq`; the round-end script checks this atomically, so a clear arriving just before cannot let a stale guess win. A player whose seat expired (shown offline) and who comes back is announced again in `players`.
- One pod per room holds the lease `room:{id}:owner` (`PX 3000`, renewed every 250 ms tick) and drives the timer; transitions are compare-and-set in Lua, so a second pod could not double-end a round.
- AI degradation (P2-5a, architecture §6): every pod reads `ai:last_ok` (and its TTL) every 100 ms. The circuit is open while the key is missing or its value has not changed for 5 s, measured on the pod's own clock (workers write a new timestamp every second; each new value is aged by the key's TTL, `EX 10`, as measured by Redis), so worker clock skew does not matter; ages are kept on the monotonic clock, because the wall clock can jump (WSL corrects it by about 1 s every 30 s, which made the circuit flap right after it opened). `drawguess_ai_circuit_open` is this pod's view. Until the first successful read the state is unknown (rooms are neither paused nor resumed); a failed read keeps the last state, and 5 s without a successful read opens the circuit (a non-string `ai:last_ok` counts as missing).
- The owner of each room follows the circuit: a Lua script sets `paused` / `pausedLeftMs` in the state hash and publishes `ai_status {available:false}` in one step (the flag makes it happen once, whichever pod owns the room); resuming sets `deadlineMs = now + pausedLeftMs` (at least 2 s in the drawing phase) and publishes `ai_status {available:true}`. Both phases pause: a paused drawing round never times out, and a paused break does not start the next round. A room that empties while paused keeps its round and canvas (and an empty drawing round is restarted by the next joiner only 6 s after its deadline, so an owner holding a timeout can still decide; a joiner within those 6 s gets the expired round, which then ends on timeout, or is paused if the circuit opens).
- No points lost to an outage: the frozen time is counted from when the AI was last seen alive (the seconds the circuit needed to notice are given back, capped at the phase length), and a round ends on timeout only when the circuit is closed and a heartbeat was seen at or after the deadline (normally within ~1 s); otherwise the timeout waits for the circuit's verdict, and a correct guess arriving after the deadline waits too (it is not kept: after a pause the same canvas goes to the AI again). A guess that still arrives while paused scores with the frozen time left (at least 10 points). On resume the AI gets the latest canvas: `snapSeq` goes back to `baseSeq` and a stale `ai:pending` is dropped, so it is enqueued again even if nobody drew, and a drawing round gets at least 2 s for that guess. No snapshots are enqueued while paused. `state` carries `paused` and the frozen `timeLeftMs`.
- Timing: `ai_status` follows about 5.1–5.4 s after the last heartbeat (its age comes from the key's TTL, read every 100 ms; the owner pauses its rooms at once, or at the next 250 ms tick if a tick of the room is running), while Redis answers normally and the room has an owner. A slow Redis (up to the 3 s command timeout) or a room whose owner pod just died (lease takeover, up to 3 s) adds to that.
- Copies for the image (its build context is this folder): `src/contracts/*.json` (from `contracts/`) and `src/words.txt` (from `services/ai-inference/categories.txt`). `npm run lint` fails if they differ: copy them again.

## Decisions taken provisionally (open questions of the P0.5-1 pull request)

- Replay larger than 16 KB: split into `state` + `stroke` messages (question 1).
- `lastSeq` older than the last clear or round start: the full canvas is sent (question 2); a client cannot tell a full from an incremental `state` yet.
- Disconnected players keep their score and are listed (`connected: false`) only if they have points, at most 8 of them; only connected players (heard within 6 s) take one of the 8 seats and score in `round_end` (question 3).
- A duplicate `cid` is dropped silently (question 4).
- `ai_guess` for another round, or outside the drawing phase, is ignored (question 6); an empty canvas is never enqueued.
- Only room-wide types go over Pub/Sub; each pod forwards its own messages too (question 7).
- `drawguess_rooms_active` is the global count (question 9).
- The newest join of a `playerId` wins: on the same pod the older connection is closed with 1000 at once and the seat moves to the new one (if the new join then fails, the player reconnects). On another pod the older connection can no longer free or renew the seat (seat token) and is closed with 1000 at its next presence refresh (within 2 s); closing it at once is P2-3.
- A Redis failure while handling a message sends `reconnect` and closes with 1012, so the client resends its outbox.

## Not done yet

Multi-replica verification and lease takeover timing (P2-3; pods can briefly disagree about the circuit, and the Lua writes do not re-check the lease, so a lease handover while the AI is down may send one extra pair of `ai_status`). On resume a stale `ai:pending` is dropped and the canvas enqueued again, so a snapshot still waiting from before the outage can be answered twice (the same `seq`; receivers tolerate a repeated guess; see open question 12 of the P0.5-1 PR). Also not done: the rest of graceful shutdown and `drawguess_rounds_interrupted_total` (P2-4, the counter is registered at 0). `ai_status` carries only `available`: a client keeps its own frozen countdown while paused and is corrected by the next `state` / `round_start` (open question 5 of the P0.5-1 PR). A join reads the whole stroke list of the room (at most 2000 strokes; 4 joins at once) and filters by `lastSeq` in the process; reading only the needed range is a later optimisation. A replay that takes more than 30 s is cut off. A pong refreshes the seat in Redis only at the next presence round (every 2 s); PostgreSQL and Redis ports come from `PGPORT` / `REDIS_URL` (set by `make dev-env` and the chart), without a check that they are given.

## Tests

`npm test`: 12 unit and contract tests always (also in CI); 29 integration tests against Redis and PostgreSQL when `REDIS_URL` is set (skipped otherwise; `REQUIRE_REDIS=1` makes a missing Redis a failure). They use a fresh key prefix (R3; refuse to run if it has keys) and a fresh PostgreSQL schema. After every test, every frame each test client received is checked against `contracts/` and the 16 KB limit; the Pub/Sub envelopes, strokes list items and `ai:snapshots` entries the server writes are checked against `ai-stream.schema.json`. The fake-AI tests import `tools/fake-ai` (run `npm ci` there first). The tests write their own `ai:last_ok` heartbeat every 500 ms (otherwise every timer would be paused); the P2-5a tests and the fake-AI tests switch it off (or stop it), and a failed heartbeat write fails the run.
