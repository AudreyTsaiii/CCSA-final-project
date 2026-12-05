# Phase 0.5 design: the interfaces between lanes A, B and C

**Status: agreed 2026-11-30** (decisions in §9). P0.5-1 turns sections 2–6 into machine-checkable files in `contracts/` (JSON Schemas + fixtures); from then on `contracts/` is the source of truth and `docs/architecture.md` §3–§4 summarize it. Game rules (§9) may change later through the normal change process.

Lanes: **A** game-server · **B** AI worker, training, frontend · **C** platform (`docs/team-plan.md`).

## 1. The five interfaces

```
              I1 WebSocket protocol                 I2 Redis keys, AI stream, Pub/Sub
  frontend (B) ─────────────────────▶ game-server (A) ◀──────────────────────────▶ AI worker (B)
  k6 load test (C) ─────────────────▶                                                   │
                                                                                         │ I3 model
                                         I4 runtime contract (env, port, probes,          ▼
                                            metrics, logs, image)              training (B) → model.onnx
                  every service (A, B) ◀────────────────────────────▶ chart, monitoring, demos (C)

                  I5 room count for KEDA: game-server (A) ──▶ ai-inference ScaledObject (B, C)
```

| # | Interface | Producer | Consumers | Fake for parallel work |
|---|---|---|---|---|
| I1 | WebSocket protocol | A | B (frontend), C (k6, demo probes) | `tools/mock-ws` (B) |
| I2 | Redis keys, `ai:snapshots` stream, `room:{id}` Pub/Sub | A and B | A, B | `tools/fake-ai` (A), local Redis (C) |
| I3 | ONNX model | B (training) | B (worker) | dummy `model.onnx` (B) |
| I4 | Service runtime contract | C (chart) | A, B | `services/stub` (C, done) |
| I5 | Active-room count | A | KEDA (B, C) | `services/stub` with `FAKE_METRICS` (C) |

Two rules apply to every interface:

- **Be lenient in what you accept.** Ignore unknown fields and unknown message types (log them at debug level), so a producer can add optional fields without breaking anyone.
- **Change only by agreement.** Adding an optional field is a pull request that the other lanes see. Removing or renaming a field, changing its meaning, or adding a required field also needs both other lanes' approval and a protocol version bump (I1 `proto`), together with updated fixtures and fakes.

## 2. I1 — WebSocket protocol (A ↔ B, C)

### Connection

- URL: `ws(s)://<host>/ws` (same origin as the page, so `ws://localhost:8080/ws`, `wss://…` behind TLS). No query parameters.
- Every frame is one JSON object with a `type` field. UTF-8 text frames only, at most **16 KB**.
- The client must send `join` within 5 s of opening, or the server closes the socket.
- Coordinates are normalized to `0..1` (x right, y down) on a square canvas. Stroke `width` is an integer `1–20` in pixels of a 512 × 512 reference canvas; clients scale it.

### Client → server

| type | fields | rules |
|---|---|---|
| `join` | `proto: 2`, `room`, `name`, `playerId`, `lastSeq?` | `room`: `[a-z0-9-]{1,32}`. `name`: 1–20 chars. `playerId`: a UUID the browser keeps in localStorage, so a reconnecting player keeps their score and team. `lastSeq` only on reconnect. The server assigns the team (§10). |
| `stroke` | `cid`, `points: [[x, y], …]`, `color`, `width` | `cid` = `"<playerId>:<n>"`, unique per player (D5). 1–256 points; a long drag is sent as several strokes, at most one every 50 ms. `color`: `#rrggbb`. Always lands on the sender's team's canvas; the client cannot pick another. |
| `clear` | `cid` | Clears the sender's team's canvas. |
| `chat` | `text` | 1–200 chars. Social only: the AI is the guesser. |
| `pong` | `t` | Reply to `ping` with the same `t`. |
| `pass` | `cid` | The current drawer is done; the next turn starts now (§10). Not for the last drawer (`cannot_pass`). |
| `submit` | `cid` | Ask the AI to guess the team's canvas now (§10). Only the relay's last drawer, during their turn (`not_your_turn`). Rejected while the previous submission waits, within 3 s of it, on an empty canvas or outside `drawing`. `cid` deduplicates a resend. |

### Server → client

| type | fields | when |
|---|---|---|
| `state` | `room`, `you: {playerId, team}`, `round`, `matchRound`, `matchRounds`, `word`, `phase` (`drawing` \| `between`), `timeLeftMs`, `paused`, `players`, `teamScores: {a, b}`, `strokes[]`, `seq`, `pendingSubmit`, `turn` | Reply to `join`. `pendingSubmit`: seq of the team's submission still waiting for the AI, or `null`. `turn`: the team's current turn (as in `turn`), or `null`. `strokes` holds the current round's strokes of the player's **own team's canvas** after `lastSeq`, or all of them on a fresh join. |
| `stroke` | `seq`, `team`, `cid`, `by` (playerId), `points`, `color`, `width` | Every accepted stroke, to the players of its team only, **including back to its sender** (that is the sender's acknowledgement). `team` = the canvas. |
| `clear` | `seq`, `team`, `cid`, `by` | Clears canvas `team`; to that team only. |
| `chat` | `by`, `name`, `text`, `ts` | |
| `players` | `players: [{playerId, name, team, score, connected}]` | When anyone joins, leaves or scores. At most 4 connected per team. |
| `round_start` | `round`, `matchRound`, `matchRounds`, `word`, `durationMs` | `durationMs` 20000. Each team then gets a `turn`. `matchRound` 1 starts a new match (`teamScores` back to 0). |
| `round_end` | `round`, `word`, `reason` (`guessed` \| `timeout`), `winner` (`a` \| `b` \| `null`), `teamScores: {a, b}`, `scores: [{playerId, name, score, delta}]` | `winner` is the team whose canvas the AI guessed first (+1 point); `null` exactly on `timeout` (nobody scores). |
| `turn` | `round`, `team`, `order`, `index`, `drawer`, `cause` (`round_start` \| `pass` \| `timeout` \| `left`), `durationMs`, `leftMs` | A relay turn starts; to that team only (§10). |
| `submitted` | `round`, `team`, `seq`, `cid`, `by` | A submission was accepted; to that team only. `seq` (from `room:{id}:seq`) orders submissions of both teams. |
| `ai_guess` | `round`, `team`, `seq`, `guesses: [{label, confidence}]` | The answer to submission `seq`, to that team only. Top 3, confidence `0..1`. Correct when `guesses[0].label` is the word. |
| `match_end` | `winner` (`a` \| `b` \| `null`), `teamScores` | After the last round of a match. `null` = tie, no extra round. |
| `ai_status` | `available` | `false` → show "AI is busy — timer paused"; the timer is paused (`state.paused`). |
| `ping` | `t` (server ms) | Every **2 s** (D15). |
| `reconnect` | `reason` | The server is shutting down: reconnect now (after the jitter below). |
| `error` | `code`, `message` | `bad_message`, `unsupported_protocol`, `not_joined`, `room_full` (8 players), `too_large`, `rate_limited`, `submit_pending`, `submit_too_soon`, `empty_canvas`, `not_drawing`, `not_your_turn`, `cannot_pass`. |

Close codes: `1000` normal · `1008` policy (repeated rate-limit violations) · `1012` restart (after `reconnect`) · `1013` overloaded, try later.

### Sequence numbers

- `seq` comes from `INCR room:{id}:seq`. It increases monotonically per room and **never resets**, not even between rounds.
- A client keeps the highest `seq` it has seen.
- On reconnect it sends `lastSeq`. If that is older than the current round's first stroke, the server sends the full current round instead.

### Client behaviour (B, and C's k6 virtual players)

1. **Outbox (D5)**: keep every sent `stroke`/`clear` until it comes back with a `seq` (matched by `cid`). After reconnecting and receiving `state`, resend the outbox in order. The server drops a `cid` it already has, so nothing is lost or duplicated.
2. **Dead connection (D15)**: no message for **5 s** (pings arrive every 2 s) means the connection is dead. Close it and reconnect. Give each connection attempt a **3 s** timeout.
3. **Backoff (D11)**: wait 250 ms × 2ⁿ, capped at 5 s, ±50 % random jitter, before each reconnect attempt. After `reconnect`, wait 0–500 ms (random) before the first attempt.
4. **Timer**: the server is authoritative. Count down locally from `timeLeftMs` and correct on every `state`, `round_start` and `ai_status`.

### Server rules (A)

- **Per-connection limits (D14)**: at most 30 `stroke`/`clear` per second and 2 `chat` per second. Over the limit, drop the message and reply `error rate_limited`; after 3 violations in 10 s, close with `1008`. Traefik cannot tell players apart on k3d, so this is the only per-player limit.
- **Caps (D10)**: at most 2000 strokes per canvas per round. Beyond that, reply `error too_large` and drop.
- Validate every message against the schema. Reply `error bad_message` for invalid ones; never crash on input.

## 3. I2 — Redis keys, AI stream and Pub/Sub (A ↔ B)

### Keys

| Key | Type | Written by | Read by | Content |
|---|---|---|---|---|
| `room:{id}:state` | hash | A | A | `round`, `word`, `phase`, `deadlineMs`, `paused`, `pausedLeftMs` |
| `room:{id}:strokes:{team}` | list | A | A, **B** | One list per canvas (`team` = `a` \| `b`). One JSON per stroke of the current round. Same fields as the I1 `stroke` message, without `type`. Emptied on that team's `clear` and at a new round. |
| `room:{id}:seq` | counter | A | A | Last stroke `seq` |
| `room:{id}:players` | hash | A | A | `playerId` → JSON `{name, score}` |
| `room:{id}:cids` | set | A | A | `cid`s seen this round (D5 dedup) |
| `room:{id}:owner` | string, `PX 2000` | A | A | Pod name holding the room's timer lease (P2-3) |
| `room:{id}:beat` | string, room TTL | A | A | Redis `TIME` ms of the owner's last renewal; a takeover after more than 4 s counts an interrupted round (D6, P2-4) |
| `stats:rounds_interrupted` | counter | A | A | Interrupted rounds, all pods together (D6, P2-4) |
| `rooms:active` | sorted set | A | A (I5) | room id, score = last activity ms |
| `ai:snapshots` | stream | A (`XADD`) | B (group `ai-workers`) | Work queue, see below |
| `ai:pending:{id}:{team}` | string, `EX 5` | A sets (`NX`) | B deletes | At most one pending snapshot per canvas |
| `ai:last_ok` | string, `EX 10` | B | A | Epoch ms of the last worker heartbeat |
| `ai:dead` | stream | B | humans | Dead-lettered snapshots (D10) |

All `room:{id}:*` keys get a 2 h TTL, refreshed on activity.

### `ai:snapshots` entries

- **A writes**, once per accepted `submit`: `XADD ai:snapshots MAXLEN ~ 10000 * room <id> team <a|b> round <n> seq <n> enqueuedAt <ms>` (`seq` = the submission's seq), only after `SET ai:pending:{id}:{team} 1 NX EX 5` succeeds. There are no periodic snapshots any more.
- **Consumer group**: whoever starts first runs `XGROUP CREATE ai:snapshots ai-workers $ MKSTREAM`; both sides ignore `BUSYGROUP`.
- **B processes** one entry:
  1. `XREADGROUP GROUP ai-workers <pod> COUNT 1 BLOCK 1000 STREAMS ai:snapshots >`.
  2. If the entry's `round` is not the room's current round, `XACK` and skip it (stale).
  3. `LRANGE room:{id}:strokes:{team} 0 -1`, keep the strokes with a `seq` smaller than the entry's, rasterize (I3), run the model.
  4. `PUBLISH room:{id}` the `ai_guess` envelope (below), with the entry's `team`.
  5. `XACK`, then `DEL ai:pending:{id}:{team}`.
- **Recovery (P2-5b)**: `XAUTOCLAIM` entries idle for more than 3 s. If an entry has been delivered more than twice (`XPENDING`), `XADD` it to `ai:dead` with a `reason`, `XACK` it and `DEL ai:pending:{id}:{team}` (D10).

### Heartbeat and circuit breaker

- Every worker refreshes `SET ai:last_ok <now ms> EX 10` **every second, also when idle**. Otherwise a quiet room would open the circuit.
- A treats the AI as available while `ai:last_ok` exists and is younger than **5 s**. When this changes, A broadcasts `ai_status` and pauses or resumes the room timers.

### Pub/Sub channel `room:{id}`

Every message is an envelope `{"origin": "<component>/<pod>", "msg": <I1 server message>}`. Each game-server pod forwards `msg` to its own clients in that room: `stroke`, `clear` and `ai_guess` only to the players of `msg.team`. Workers publish `ai_guess` this way. The owning game-server also compares the top guess `label` with the word (case-insensitive). The **earliest correct submission** (smallest `seq`) wins: if the other team has an earlier submission still waiting, it waits for that answer first. Then it ends the round with `round_end reason=guessed winner=<team>`.

## 4. I3 — Model contract (B internal: training ↔ worker)

- File: `model.onnx`, < 5 MB, loaded from `MODEL_PATH` (default `/app/model/model.onnx`). Published as a GitHub release asset, never a plain git blob. The worker image downloads it at build time.
- Input `input`: float32 `[N, 1, 28, 28]`, values `0..1`, **1 = ink** on a 0 background.
- Rasterization: training and worker share one function in `services/ai-inference/`. Scale the bounding box of all points to fit 28 × 28 keeping the aspect ratio, draw lines with the stroke's width scaled to the 28 px grid, anti-aliased.
- Output `logits`: float32 `[N, 50]` in **`categories.txt` order**. The worker applies softmax and publishes the top 3.
- The dummy model (P0.5-4) has the same names and shapes with random weights. The contract test is "loads; 28 × 28 in, 50 scores out"; the real model must pass it too.

## 5. I4 — Service runtime contract (A, B ↔ C)

Every service image must work inside the chart **unchanged**:

| Item | Contract |
|---|---|
| Image | `services/<name>/Dockerfile`, multi-stage. `make build` tags it `drawguess/<name>:<git sha>`. |
| User / filesystem | Numeric non-root **uid/gid 1000**, **read-only root filesystem**; only `/tmp` is writable. |
| Port | Listen on `PORT` (8080) on all interfaces. |
| `GET /healthz` | 200 while the process lives. Never checks dependencies. |
| `GET /readyz` | 200 only when dependencies are reachable (game-server: Redis + PostgreSQL; worker: Redis + model loaded; frontend: always). |
| `GET /metrics` | Prometheus text format (game-server, worker; not the frontend). |
| Shutdown | SIGTERM arrives **after** a 5 s `preStop` sleep; finish within 25 s. game-server: send `reconnect` to every client and stop accepting; worker: finish or release the current entry. |
| Logs | One JSON object per line on stdout: `ts`, `level`, `msg`, `pod` (= `POD_NAME`), `component`, `version`, plus `room` where relevant. |
| CPU work | Never block the main event loop (probes fail under load, P0-5). The worker sets ONNX Runtime `intra_op_num_threads=1` (D12). |

Environment the chart provides (add new names here first):

| Variable | Who | Value |
|---|---|---|
| `PORT` | all | `8080` |
| `VERSION` | all | image tag; show it in the UI for demo 4 |
| `POD_NAME`, `COMPONENT` | all | for logs |
| `LOG_LEVEL` | all | `info` |
| `REDIS_URL` | game-server, worker | `redis://drawguess-redis:6379` |
| `PGHOST` `PGPORT` `PGDATABASE` `PGUSER` `PGPASSWORD` | game-server | libpq names, read natively by `pg` |
| `SNAPSHOT_INTERVAL_MS` | game-server | `1000` |
| `MODEL_PATH` | worker | `/app/model/model.onnx` (to be added to the chart) |

Local development uses Redis on **16379** and PostgreSQL on **15432** (R3), so every service reads these variables, never hard-coded defaults.

Metrics (architecture §8): names as listed there. Histograms use the buckets **`0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5`**, which the stub and the dashboard already use. Labels: none beyond what Prometheus adds; never `room` (unbounded cardinality).

Frontend specifics: nginx (or similar) on 8080 as uid 1000 with a read-only root filesystem. Temp, cache and pid paths go under `/tmp`. `/healthz` and `/readyz` are served by nginx itself. The page connects to the same-origin `/ws`.

## 6. I5 — Active-room count for KEDA (A → B, C)

- game-server serves `GET /internal/rooms` on port 8080 → `{"activeRooms": <n>}`, where n is the number of rooms in `rooms:active` with activity in the last 60 s. The count is global (from Redis), so any pod answers the same.
- It is not reachable from outside: the Ingress sends only `/ws` to game-server.
- KEDA's `metrics-api` trigger (ADR-008, P2-6b) reads `activeRooms`. Until A implements it, the stub serves the same endpoint (P0.5-6); `POST /fake?rooms=N` sets the count for scaling tests.

## 7. Fakes and local services (what each lane delivers in Phase 0.5)

| Deliverable | Owner | Contract it fakes | How others use it |
|---|---|---|---|
| `contracts/` schemas + fixtures | A (all review) | I1, I2 messages, I4 metric names | contract tests in every service; `make lint` validates fixtures |
| `tools/mock-ws` | B | I1 server side: rooms, `seq`, replay, timer, fake `ai_guess`, `ping`, admin `POST /admin/reconnect` | frontend and k6 point at `ws://localhost:8090/ws` |
| `tools/fake-ai` | A | I2 worker side: group, `ai_guess`, `XACK`, heartbeat; modes `ok`, `slow`, `down` | game-server development against local Redis |
| dummy `model.onnx` | B | I3 | AI worker development |
| `make dev-deps` (P0.5-5) | C | local Redis 8 on `127.0.0.1:16379`, PostgreSQL 18 on `127.0.0.1:15432` (R3) | everyone's local runs and tests |
| `services/stub` | C (done; I5 endpoint: P0.5-6) | I4, I5 | chart, monitoring, demos, KEDA tests |

Contract tests: Node uses `ajv`, Python uses `jsonschema`. Each service validates every message it **sends** against `contracts/`, and replays the fixtures as input.

## 8. Changes against `docs/architecture.md` (to apply once agreed)

- `join` gains `proto` and `playerId`. The `/ws` URL loses its query parameters (everything is in `join`).
- `stroke` gains `cid`, and is echoed to its sender as the acknowledgement. New messages: `players`, `ping`/`pong`, `error`, `clear` with `seq`.
- `state.wordHint` becomes `word`, sent during the round (see decision 1). `timeLeft` becomes `timeLeftMs`.
- New Redis keys: `room:{id}:cids`, `rooms:active`. Defined formats: stream fields and the Pub/Sub envelope.
- New endpoint `GET /internal/rooms` (I5). New env `MODEL_PATH`.

## 9. Decisions (2026-11-30)

All proposals were accepted as they stand; game rules may be revisited later.

1. **Players see the word.** Players draw the word **for** the AI. `word` is in `state` and `round_start`.
2. **Scoring.** ~~When the AI guesses, every player connected at that moment gets `10 + seconds left`.~~ Replaced by team mode (§10). A timeout gives 0. There is no drawer role.
3. **Rounds.** ~~60 s~~ 20 s of drawing (team mode, §10), then 5 s between rounds; the break stays shorter than KEDA's cooldown (P2-6b).
4. **Room size.** 8 players; the 9th gets `error room_full`.
5. **Schema files.** A drafts `contracts/` from this document on day 1; B and C review; the fakes follow on day 2.

## 10. Team mode (proposed by B, 2026-12-02; needs A and C to approve)

Replaces decision 2 and bumps I1 to **`proto: 2`**. Shapes are in `contracts/`; this section holds the rules.

### Rules

| Rule | Detail |
|---|---|
| Same word, two canvases | One room, teams `a` and `b`. Every round both teams get the **same word** and each draws on **its own canvas**. |
| Relay | Inside a team, players draw **one after another**. At round start the server shuffles the team's connected players into `order` (1–4). Each draws once, for **at most** `20000 / order length` ms (4 players: 5 s; 3: about 6.7 s; 2: 10 s). Only the current `drawer` may `stroke` or `clear`; others watch and chat. A `turn` message starts each turn. |
| Pass early | A drawer who is done presses **Pass** (`pass`): the next turn starts at once. Saved time is not handed to the next drawer: the team simply goes faster, and the fastest correct submission wins. |
| Last drawer | The last drawer keeps the turn **until the round ends** (their `durationMs` is the time left in the round), so every second saved by early passes becomes time to fix the drawing and resubmit. They cannot pass. |
| Submit | The AI does **not** watch while a team draws. Only the **last drawer**, during their turn, presses **Submit** (`submit`); the AI then guesses the canvas as it was at that moment, once. |
| Wrong guess | The team sees the AI's top 3; the last drawer may keep drawing and submit again within their turn: one submission waiting at a time and at least **3 s** between two submissions. |
| Winner | The team whose **earliest correct submission** came first (smallest `seq`) wins the round, even if the other team's later submission got its answer sooner. Submissions made before the deadline are still judged after it. |
| Scoring | The round's winner gets **1 point** (`teamScores`). No correct submission in time: nobody scores (`winner: null`). |
| Match | **5 rounds** per match (`matchRound` 1–5, `matchRounds` 5). After the 5th `round_end` the server sends `match_end`: more points wins; equal points is a **tie** (`winner: null`), no extra round. The next round starts a new match with `teamScores` at 0. `round` keeps counting room-wide and never resets. |
| Time | **20 s** per round (`durationMs` 20000), 5 s between rounds. The categories are easy QuickDraw doodles, drawn in under 20 s there too. The length is a server setting, not part of the contract. |
| Hidden | A team never sees the other team's canvas, submissions or guesses: `stroke`, `clear`, `submitted`, `ai_guess` and `state.strokes` go to the drawer's team only. Only the score is shared. |
| Canvas choice | `stroke`, `clear` and `submit` always act on the sender's own team's canvas, and only on their turn. |
| AI down | The timer pauses as before (`ai_status`). A waiting submission stays in the queue and is judged when the AI is back, so no point is lost; the team cannot submit again until then. |
| AI load | One inference per submission instead of one per second per room: much lighter. Load tests (P3-3) and the KEDA demos (5, 6) need virtual players that submit often enough to build a queue. |
| Limits | 8 players per room, at most 4 connected per team; 2000 strokes per canvas per round; `seq` stays one counter per room (strokes, clears and submissions), so `lastSeq` replay is unchanged. |

### Open questions (proposed answers; confirm or change)

| # | Question | Proposed |
|---|---|---|
| T1 | How are teams assigned? | The server puts a new player in the team with fewer connected players (`a` on a tie). A reconnecting `playerId` keeps its team. No switching. |
| T2 | Personal scores | Kept: `players[].score` = rounds won by the player's team while they were connected. |
| T3 | Uneven teams (3 vs 4, someone leaves) | No rebalancing; T1 fills the smaller team first. A canvas with no strokes is never sent to the AI. |
| T4 | Someone joins mid-match | They join the current match in their assigned team. |
| T5 | Break after `match_end` | 10 s instead of 5 s, so players can read the result. |
| T6 | The drawer disconnects during their turn | The next turn starts at once (`cause: left`). If the last drawer is gone, the turn passes back to the previous drawer still connected, who becomes the submitter. |
| T7 | Someone joins mid-round | They are not in this round's `order` (`state.turn` is `null` for them) and join the next round's shuffle. |

### What changes (once approved)

- `contracts/`: done in this proposal (schemas, fixtures, `validate.mjs`, tests).
- A: game-server (teams, per-team fan-out, relay turns, `submit` and judging order, matches), `tools/fake-ai` (`team`, strokes before `seq`), `docs/architecture.md` §2–§4, `AGENTS.md` §1.
- B: `tools/mock-ws`, frontend (P1-4: relay turns, Pass and Submit buttons, result panel), AI worker (P1-3: per-team keys, strokes before `seq`), demo 3.
- C: k6 virtual players (`proto: 2`, both teams draw and submit), KEDA threshold and load numbers (demos 5, 6).
