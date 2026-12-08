# game-server

Stateless WebSocket server (lane A): rooms with a lobby, team matches, strokes with `seq`, the round timer, AI snapshots and judging, scores. All room state is in Redis (I2), scores also go to PostgreSQL; a killed pod loses only its sockets. Protocol and shapes: `contracts/` (I1 proto 2, I2); runtime contract: `contracts/services.md` (I4, I5). Tasks: P1-2, P2-5a, team mode as revised by C on PR #2, P2-3, P2-4 (all done).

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

Without any AI worker (no `ai:last_ok` heartbeat) the AI circuit is open and every room is paused (P2-5a): drawing and chat work, rounds never time out. Run the fake AI to play full matches.

Environment (chart-provided, `contracts/services.md`): `PORT`, `REDIS_URL` (required), `PGHOST` `PGPORT` `PGDATABASE` `PGUSER` `PGPASSWORD` (PostgreSQL is required: without `PGHOST` the server stays unready; `PG_DISABLED=1` runs without it, scores not stored), `SNAPSHOT_INTERVAL_MS` (1000: how often each team's canvas may go to the AI), `POINTS_CAP` (30000 points per canvas, provisional), `POD_NAME`, `COMPONENT`, `VERSION`, `LOG_LEVEL`. Tuning (defaults are the design values): `LEASE_MS` (2000: the room owner lease), `STALL_MS` (4000, at least `LEASE_MS` + 500: D6, an owner gone longer than this interrupted the round). Tests only: `KEY_PREFIX`, `ROUND_MS` (35000), `AI_DELAY_MS` (5000), `BREAK_MS` (5000), `STROKE_CAP`, `ABANDONED_MS` (30000).

## The game (C's rules on PR #2)

- **Lobby.** A new room is a lobby (`phase: waiting`, round 0, no word). Players join with a team (the known team if it has room, else the smaller team, `a` on a tie; 8 per room, 4 per team), may switch team (`team`; `team_full` at 4; everyone is not ready again), and press `ready`. The host is the connected player who joined first (a player keeps their join time on reconnect, so the first host gets the host back); only the host may `start`, when every connected player is ready and each team has one (`not_host`, `not_ready`). `ready` / `start` / `team` outside the lobby: `match_in_progress`; they share the chat rate limit (2 per second).
- **Match.** At `start` the connected players become the roster: their seats are kept until the match ends (a roster member always gets back in, with its team); anyone else joining watches (`you.team` null, no canvas, cannot draw: `not_drawing`) while the roster and the connected others leave a seat (8 in all). 5 rounds of 35 s (the first `aiDelayMs` = 5 s before the AI guesses), 5 s breaks. After round 5: `round_end`, `players`, `match_end`, then the lobby again (nobody ready, connected watchers get teams, `players`). A match nobody is connected to for 30 s goes back to the lobby at the next join.
- **Drawing.** Everyone of a team draws on its canvas at any time in a drawing round, also while paused; strokes, clears and AI answers go to that team only. Caps per canvas: 2000 strokes, 30000 points (`too_large`; a clear empties the canvas and resets both).
- **AI.** From `aiDelayMs` into the round the room's owner sends each team's canvas to the AI about once per second (`SNAPSHOT_INTERVAL_MS`), only when it is not empty, changed since the last snapshot, and the team has no snapshot waiting: `SET ai:pending:{id}:{team} <seq> NX EX 5`, then `XADD ai:snapshots` with `seq` = the seq of the canvas' last change (unique across teams, so two snapshots never tie; the worker rasterizes the team's strokes with `seq <=` it).
- **Winning.** The AI's top guess equal to the word (trimmed, case-insensitive) wins the round for that team (+1). When both teams are right, the earlier canvas (smaller `seq`) wins: a correct answer waits while the other team has an earlier snapshot still waiting. At the deadline waiting snapshots are dropped (a correct answer that was waiting for them wins; else `timeout`, nobody scores). An answer about a canvas cleared since does not count. `players[].score` is the team's points in the match.

## How it works

| File | Role |
|---|---|
| `src/main.ts` | HTTP starts first: `/healthz` always, `/readyz` (Redis command + subscriber connections and PostgreSQL, checked every 2 s in the background; 503 until Redis is reached, retried every 2 s, and from SIGTERM on), `/metrics`, `/internal/rooms` (I5: `activeRooms`, `activeCanvases` = 2 x rooms playing a match); upgrade on `/ws` once Redis is reached; SIGTERM |
| `src/game.ts` | Connections (join within 5 s, per-connection message order, limits counted at arrival on the monotonic clock, at most 50 queued messages, 16 KB frames), Pub/Sub fan-out (lenient; team-only messages filtered by the team each pod learns from `players` messages), the per-room owner loop (lease, the round tick, P2-5a pause / resume), judging every `ai_guess` it receives, ping every 2 s |
| `src/store.ts` | Redis keys and the Lua scripts (below) |
| `src/room.ts` | Pure rules (team pick, host, start condition, settle, AI delay, timer actions, word choice); `test/rules.ts` holds the rule tables both room.ts and the Lua versions are tested against |
| `src/ratelimit.ts` | Pure: 30 stroke/clear and 2 chat (or lobby) messages per second, 100 frames of any kind per second; 3 violations in 10 s close with 1008 |
| `src/contract.ts` | Lenient parsing of client and Pub/Sub messages (fixed type lists, `removeAdditional: true`), strict checks for the tests |
| `src/scores.ts` | `round_scores` table in PostgreSQL, written asynchronously after each round by the pod whose script ended it, retried for ~30 s (idempotent) |

Every change that must stay consistent is one Lua script, so it does not matter which pod runs it:

- **JOIN** (seat, team or watching, abandoned match; publishes `players`), **LEAVE** (only by the connection holding the seat; publishes `players`), **RENEW** (presence every 2 s: seats renewed by the connections holding them; an expired seat is taken back only if the record still fits the phase, else the client joins again; publishes `players` when someone came back or the host / connected count changed, e.g. when the host's pod died; notes the room in `rooms:playing` during a match), **LOBBY** (team / ready / start), **PLAYERS** (the list and host for a `state`), **SNAPSHOT** (a joiner's team, state and canvas at one moment).
- **STROKE / CLEAR**: seat, duplicate `cid`, a drawing round and a team (read in Redis, never a pod's copy), caps, `INCR` + `RPUSH` + `PUBLISH` together, so list order = channel order = `seq`.
- **TICK** (the room's owner, every 250 ms, drawing rounds): give up a waiting snapshot whose key is gone for 1 s (never while paused), the deadline (held while the AI circuit has not decided, P2-5a), the next snapshots (a canvas given up goes again here), then settle. **JUDGE** (every pod that receives an `ai_guess`; idempotent): this round, before the deadline unless paused, a canvas the team has, releases the waiting snapshot (and its pending key while it holds that `seq`), settles. A round ends once, whichever pod's script ends it.
- **START** (the next round after the break), **PAUSE / RESUME** (P2-5a), **LEASE / RELEASE** (below).

Owner lease and interrupted rounds (P2-3, P2-4, D6):

- Every pod with a client in a room tries `room:{id}:owner` (PX `LEASE_MS` = 2 s) every tick (250 ms); the holder renews it and notes Redis `TIME` in `room:{id}:beat`. A dead owner is replaced within about 2.25 s by a pod that has a player there (logged as `owner takeover` with `gapMs`).
- A pod cannot count its own death, so the pod that takes a lease over decides, in the lease script: the round was **interrupted** if it is a drawing round, not paused (P2-5a), and the last owner's beat is older than `STALL_MS` (4 s = lease + 2 s). Once per round (`stalledAt` = the round's `startedAt`); two pods racing: one takes the lease and counts. A join to an abandoned match (nobody connected for 30 s) checks the same before going back to the lobby.
- The count goes to `stats:rounds_interrupted` (all pods together: what tests and demo 4 compare) and to `drawguess_rounds_interrupted_total` of the counting pod. A pod counting one before Prometheus first scraped it (a pod started after an outage) holds it back until that first scrape, so the series is seen at 0 first and `increase()` sees it.
- A pod shutting down gives its leases up **keeping** the beat, refreshed: players reconnecting at once (rolling update) are not an interruption; players back only after 4 s (every pod gone, e.g. a scale to 0) are. A room whose players all left deletes the beat: coming back later is not an interruption. Breaks, the lobby and paused rounds never count (no running round, or its time is frozen).
- SIGTERM (AGENTS.md rule 3), after the chart's 5 s `preStop` sleep: `/readyz` 503 and new sockets refused; every client gets `reconnect`, and what clients send from then on is ignored (their outbox resends it, D5); leases given up at once (beat kept); running ticks and judgements finish (at most 2 s); messages accepted before reach Redis (at most 2 s), also from a client that closed on `reconnect`; sockets closed with 1012 (terminated after 2 s); score writes in progress flushed (at most 3 s); HTTP closed (open requests cut after 1 s); Redis and PostgreSQL closed (at most 2 s each); exit 0. Logged as `shutdown complete` with its duration; a failure or more than 20 s exits with 1.
- A beat kept by a shutdown lasts as long as the room (2 h): a room left in a drawing round by a scale to 0 counts as interrupted when someone comes back, even much later. Demo 4 should use new rooms after the negative test (the counter is meant to rise once there).

More behaviour:

- Every room-wide message goes through the channel `room:{id}`, also back to the publishing pod: one path for one pod or many. A client joining gets `state` with its team's whole canvas (`lastSeq` does not shorten it) and its team as Redis has it at that moment; messages arriving while the state is built and sent are buffered and filtered by what the state already has. Joins are refused (`reconnect`) while this pod's subscriber is down; at most 4 joins build and send their state at once.
- A player not heard from (any frame, pong included) for 6 s loses the seat; a client silent for 10 s is cut off. More than 50 accepted messages waiting for Redis closes the connection with 1013 (overloaded). After the 3rd rate-limit violation in 10 s nothing more is accepted; what was accepted is still handled and echoed (200 ms grace), then 1008.
- `activeCanvases` counts a room from its `start` until it goes back to the lobby (presence refreshes it every 2 s); a room whose players all left mid-match drops out within 60 s.
- A `state` larger than one 16 KB frame carries the first strokes, and its `seq` is the last of those; the rest follow as `stroke` messages in `seq` order, written with back-pressure.
- The newest join of a `playerId` wins: the older connection is closed with **4001** (at once on the same pod, at its next presence refresh or write on another), and the client must not reconnect on 4001. A connection whose seat is gone is asked to reconnect (1012). A `cid` must start with the sender's `playerId`; a duplicate `cid` is dropped silently.
- AI degradation (P2-5a, architecture §6): every pod reads `ai:last_ok` (and its TTL) every 100 ms on the monotonic clock; the circuit is open while the key is missing or unchanged for 5 s. The owner of each room follows it: `paused` / `pausedLeftMs` and `ai_status` in one script, in every phase (in the lobby only the flag: a match started while paused starts frozen). Paused rounds never time out, paused breaks do not start the next round, no snapshots are sent, waiting snapshots are never given up (so an outage never lets the other team win on a canvas nobody judged); answers that still arrive are judged. The frozen time counts from when the AI was last seen alive. On resume a drawing round gets at least 2 s and both canvases are sent again. A joiner gets `ai_status false` right after its `state` when the room is paused.
- Copies for the image (its build context is this folder): `src/contracts/*.json` (from `contracts/`) and `src/words.txt` (from `services/ai-inference/categories.txt`). `npm run lint` fails if they differ: copy them again.

## Differences from C's text (to confirm with B and C)

- The snapshot `seq` is the seq of the canvas' last change, not the room's `seq` at snapshot time: both teams are snapshotted in the same tick, so the room seq would usually be equal and a both-correct round would tie. Taking the strokes with `seq <=` it gives the same canvas. B's worker must use `<=` (it uses `<`), and delete `ai:pending` only while it holds the entry's `seq` on every path (a late unconditional delete only costs a re-send after 1 s).
- "The earliest correct snapshot sent wins": a canvas changed but not yet snapshotted does not count.
- The caps (2000 strokes, 30000 points) count what is on the canvas now (a clear resets them), not the round's total.
- A match nobody is connected to for 30 s goes back to the lobby (roster deleted) at the next join; C's text keeps seats until the match ends.
- A canvas is sent to the AI again without a change when its answer got lost (1 s after the pending key disappeared) and after an AI outage; C's text sends only changed canvases.
- Every pod judges the `ai_guess` it receives (idempotent), not only the room's owner, so an answer is not lost when the owner changes.
- `players` carries `hostId` (clients cannot compute the host: they do not know join order).
- `contracts/` here is a provisional rewrite of proto 2 per C §2, pending B's version.

## Not done yet

Pods briefly disagreeing about the AI circuit after an owner change (a new owner that just started holds a deadline until it saw the AI heartbeat: a round can end ~3 s late). The frontend's outbox resend after a long outage must stay under the rate limit (see the drill below). An `ai_guess` arriving while the only pod subscribed to the room shuts down is dropped (the next owner sends the canvas again after 1 s). A pod killed right after ending a round may not have written its scores to PostgreSQL. D6 counts a round whose owner was gone, not a room whose Redis state was lost (that is a Redis failure, P2-1). A failed release (Redis error) keeps the beat: players back in the same round after 4 s would be counted. `ai_status` carries only `available` (the optional `timeLeftMs` of PR #1 Q5). A replay that takes more than 30 s is cut off; a join reads the whole canvas (at most 2000 strokes; 4 joins at once).

## Checks on a cluster (P2-3, P2-4)

`scripts/drill.ts` plays simulated proto-2 players against one or more URLs: one `kubectl port-forward` per pod puts teammates on different pods, and a connection that never opens moves to `--fallback` (e.g. the Ingress, when the pod a port-forward pointed at is gone). Players follow the client rules (backoff with jitter, 5 s silence = dead, `lastSeq`, an outbox confirmed by the echo or by a state, resent at 20 per second; everything in the outbox is resent, so the server's `cid` de-duplication is exercised). `--cut-every S` makes each player cut its own socket about every S seconds, 2 ms after sending a stroke. The JSON report (exit 1 if a check fails) checks: duplicates; missing (a stroke confirmed to its drawer that a teammate's canvas at the end of that round lacks); lost (unconfirmed at round_end though sent more than 1 s before); strokes drawn while disconnected and how many were confirmed (some must be, with cuts); every player has a checked canvas and learnt how every round it saw ended (except a round still running, or its current round while it was disconnected, when the drill stops); late rounds (> duration + 3 s); outages not recovered; any error code but `not_drawing`, any close code but 1006 / 1012. Breaking the server's `cid` check (tried once by hand) makes it report duplicates.

```bash
node scripts/drill.ts --url ws://127.0.0.1:18081/ws --url ws://127.0.0.1:18082/ws --url ws://127.0.0.1:18083/ws \
  --fallback ws://127.0.0.1:8080/ws --rooms 3 --players 4 --seconds 100 --cut-every 25 --out drill.json
```

The rounds need an AI heartbeat: run `tools/fake-ai` with `REDIS_URL` pointing at the cluster's Redis (port-forward); `P_CORRECT=0` keeps rounds at their full 35 s. Results of the runs are in `docs/roadmap.md` (P2-3, P2-4).

## Tests

`npm test`: unit and contract tests always (also in CI); integration tests against Redis and PostgreSQL when `REDIS_URL` is set (skipped otherwise; `REQUIRE_REDIS=1` makes a missing Redis a failure), including two pods sharing rooms and the fake AI end to end. They use a fresh key prefix (R3; refuse to run if it has keys) and a fresh PostgreSQL schema. After every test, every frame each test client received is checked against `contracts/` and the 16 KB limit; the Pub/Sub envelopes, strokes list items and `ai:snapshots` entries the server writes are checked against `ai-stream.schema.json`. The fake-AI tests import `tools/fake-ai` (run `npm ci` there first). The tests write their own `ai:last_ok` heartbeat every 500 ms (otherwise every room would be paused); the P2-5a tests and the fake-AI tests switch it off (or stop it). Durations are measured on the monotonic clock: the WSL wall clock jumps by about 1 s every 30 s.
