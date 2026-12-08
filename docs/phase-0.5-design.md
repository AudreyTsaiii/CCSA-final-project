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
| `stroke` | `cid`, `points: [[x, y], …]`, `color`, `width` | `cid` = `"<playerId>:<n>"`, unique per player (D5). 1–256 points; a long drag is sent as several strokes, at most one every 50 ms. `color`: `#rrggbb`. Always lands on the sender's team's canvas; the client cannot pick another. Every player of the team may draw at any time of the `drawing` phase (also while paused); otherwise `not_drawing` (lobby, break, watcher). |
| `clear` | `cid` | Clears the sender's team's canvas. |
| `chat` | `text` | 1–200 chars. Social only: the AI is the guesser. |
| `pong` | `t` | Reply to `ping` with the same `t`. |
| `ready` | `ready: boolean` | Lobby only (§10), else `match_in_progress`. Counts against the chat rate limit. |
| `start` | | Lobby only, host only (`not_host`): starts the match when every connected player is ready and each team has at least one (`not_ready`). Counts against the chat rate limit. |
| `team` | `team: "a" \| "b"` | Lobby only: switch team (`team_full` at 4). Everyone's `ready` goes back to `false`. Counts against the chat rate limit. |

### Server → client

| type | fields | when |
|---|---|---|
| `state` | `room`, `you: {playerId, team}`, `hostId`, `round`, `matchRound`, `matchRounds`, `word`, `phase` (`waiting` \| `drawing` \| `between`), `timeLeftMs`, `aiDelayMs`, `paused`, `players`, `teamScores: {a, b}`, `strokes[]`, `seq` | Reply to `join`. `waiting` = the lobby: no `word`, `round` = the last round played (0 in a new room). `you.team` is `null` for a watcher (joined during a match). `strokes` is always the **whole** current canvas of the player's **own team** (empty in the lobby and for a watcher); a canvas larger than one 16 KB frame continues in `stroke` messages right after the `state` (merge by `seq`). |
| `stroke` | `seq`, `team`, `cid`, `by` (playerId), `points`, `color`, `width` | Every accepted stroke, to the players of its team only, **including back to its sender** (that is the sender's acknowledgement). `team` = the canvas. |
| `clear` | `seq`, `team`, `cid`, `by` | Clears canvas `team`; to that team only. |
| `chat` | `by`, `name`, `text`, `ts` | |
| `players` | `players: [{playerId, name, team, score, ready, connected}]`, `hostId` | When anyone joins, leaves, changes team, presses ready or scores, and when the host changes. At most 4 connected per team; `team` `null` = watcher. |
| `round_start` | `round`, `matchRound`, `matchRounds`, `word`, `durationMs`, `aiDelayMs` | `durationMs` 35000, including the first `aiDelayMs` (5000) in which the AI does not guess. `matchRound` 1 starts a new match (`teamScores` back to 0). |
| `round_end` | `round`, `word`, `reason` (`guessed` \| `timeout`), `winner` (`a` \| `b` \| `null`), `teamScores: {a, b}`, `scores: [{playerId, name, score, delta}]` | `winner` is the team whose canvas the AI got right first by `seq` (+1 point); `null` exactly on `timeout` (nobody scores). `scores`: the match's roster. |
| `ai_guess` | `round`, `team`, `seq`, `guesses: [{label, confidence}]` | The answer to one snapshot of canvas `team` (the canvas up to `seq`), to that team only. About one per second while the canvas changes. Top 3, confidence `0..1`. Correct when `guesses[0].label` is the word. |
| `match_end` | `winner` (`a` \| `b` \| `null`), `teamScores` | After the last round of a match. `null` = tie, no extra round. The room is then back in the lobby. |
| `ai_status` | `available` | `false` → show "AI is busy — timer paused"; the timer is paused (`state.paused`). |
| `ping` | `t` (server ms) | Every **2 s** (D15). |
| `reconnect` | `reason` | The server is shutting down: reconnect now (after the jitter below). |
| `error` | `code`, `message` | `bad_message`, `unsupported_protocol`, `not_joined`, `room_full` (8 players), `too_large`, `rate_limited`, `not_drawing`, `not_host`, `not_ready`, `team_full`, `match_in_progress`. |

Close codes: `1000` normal · `1008` policy (repeated rate-limit violations) · `1012` restart (after `reconnect`) · `1013` overloaded, try later · `4001` a newer connection of the same player took the seat (another tab): do not reconnect.

### Sequence numbers

- `seq` comes from `INCR room:{id}:seq`. It increases monotonically per room and **never resets**, not even between rounds.
- A client keeps the highest `seq` it has seen.
- On reconnect it sends `lastSeq`. In team mode `state` always carries the whole canvas of the player's team anyway: a partial replay could not reveal a `clear` made while away, since both teams share `seq`.

### Client behaviour (B, and C's k6 virtual players)

1. **Outbox (D5)**: keep every sent `stroke`/`clear` until it comes back with a `seq` (matched by `cid`). After reconnecting and receiving `state`, resend the outbox in order, **at most 20 per second** (the server allows 30; a long outage leaves more than that). The server drops a `cid` it already has, so nothing is lost or duplicated. Empty the outbox when a new round starts.
2. **Dead connection (D15)**: no message for **5 s** (pings arrive every 2 s) means the connection is dead. Close it and reconnect. Give each connection attempt a **3 s** timeout.
3. **Backoff (D11)**: wait 250 ms × 2ⁿ, capped at 5 s, ±50 % random jitter, before each reconnect attempt. After `reconnect`, wait 0–500 ms (random) before the first attempt.
4. **Timer**: the server is authoritative. Count down locally from `timeLeftMs` and correct on every `state`, `round_start` and `ai_status`.

### Server rules (A)

- **Per-connection limits (D14)**: at most 30 `stroke`/`clear` per second and 2 `chat` per second. Over the limit, drop the message and reply `error rate_limited`; after 3 violations in 10 s, close with `1008`. Traefik cannot tell players apart on k3d, so this is the only per-player limit.
- **Caps (D10)**: at most 2000 strokes and `POINTS_CAP` points (30000 for now) on a canvas, counted from its last `clear`. Beyond that, reply `error too_large` and drop. The points cap bounds the worker's inference time.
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
| `ai:pending:{id}:{team}` | string, `EX 5` | A sets (`NX`), value = the entry's `seq` | B deletes (compare and delete) | At most one pending snapshot per canvas |
| `room:{id}:roster` | hash | A | A | `playerId` → team of the running match; written at `start`, deleted at `match_end` |
| `ai:last_ok` | string, `EX 10` | B | A | Epoch ms of the last worker heartbeat |
| `ai:dead` | stream | B | humans | Dead-lettered snapshots (D10) |

All `room:{id}:*` keys get a 2 h TTL, refreshed on activity.

### `ai:snapshots` entries

- **A writes**, from `aiDelayMs` into the round, about **once per second per team**: `XADD ai:snapshots MAXLEN ~ 10000 * room <id> team <a|b> round <n> seq <n> enqueuedAt <ms>`, only after `SET ai:pending:{id}:{team} <seq> NX EX 5` succeeds. `seq` = the seq of that canvas' last change (stroke or clear), so the two teams' snapshots of one tick never share a number. No snapshot when the canvas is empty or has not changed since the last one. If the pending key is gone for more than 1 s without an `ai_guess` (worker died, dead-lettered, expired), A sends the same canvas again.
- **Consumer group**: whoever starts first runs `XGROUP CREATE ai:snapshots ai-workers $ MKSTREAM`; both sides ignore `BUSYGROUP`.
- **B processes** one entry:
  1. `XREADGROUP GROUP ai-workers <pod> COUNT 1 BLOCK 1000 STREAMS ai:snapshots >`.
  2. If the entry's `round` is not the room's current round, `XACK` and skip it (stale).
  3. `LRANGE room:{id}:strokes:{team} 0 -1`, keep the strokes with `seq <=` the entry's. If none are left (a `clear` came after the snapshot), `XACK` and release the pending key without publishing. Otherwise rasterize (I3) and run the model.
  4. `PUBLISH room:{id}` the `ai_guess` envelope (below), with the entry's `team` and `seq`.
  5. `XACK`, then release `ai:pending:{id}:{team}`: delete it **only while it still holds the entry's `seq`** (compare and delete in one Lua script), on every path (answered, stale, empty, dead-lettered), so a late worker never deletes a newer snapshot's key.
- **Recovery (P2-5b)**: `XAUTOCLAIM` entries idle for more than 3 s. If an entry has been delivered more than twice (`XPENDING`), `XADD` it to `ai:dead` with a `reason`, `XACK` it and release the pending key (D10).

### Heartbeat and circuit breaker

- Every worker refreshes `SET ai:last_ok <now ms> EX 10` **every second, also when idle**. Otherwise a quiet room would open the circuit.
- A treats the AI as available while `ai:last_ok` exists and is younger than **5 s**. When this changes, A broadcasts `ai_status` and pauses or resumes the room timers.

### Pub/Sub channel `room:{id}`

Every message is an envelope `{"origin": "<component>/<pod>", "msg": <I1 server message>}`. Each game-server pod forwards `msg` to its own clients in that room: `stroke`, `clear` and `ai_guess` only to the players of `msg.team`. Workers publish `ai_guess` this way. Every game-server pod that receives it compares the top guess `label` with the word (case-insensitive), idempotently, so no answer is lost when the room's owner changes. The **earliest correct snapshot** (smallest `seq`) wins: if the other team has an earlier snapshot still waiting, the pods wait for that answer first. Then the round ends with `round_end reason=guessed winner=<team>`.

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
| `MODEL_PATH` | worker | `/app/model/model.onnx` (chart: `aiInference.env`) |

Local development uses Redis on **16379** and PostgreSQL on **15432** (R3), so every service reads these variables, never hard-coded defaults.

Metrics (architecture §8): names as listed there. Histograms use the buckets **`0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5`**, which the stub and the dashboard already use. Labels: none beyond what Prometheus adds; never `room` (unbounded cardinality).

Frontend specifics: nginx (or similar) on 8080 as uid 1000 with a read-only root filesystem. Temp, cache and pid paths go under `/tmp`. `/healthz` and `/readyz` are served by nginx itself. The page connects to the same-origin `/ws`.

## 6. I5 — Active-room and active-canvas count for KEDA (A → B, C)

- game-server serves `GET /internal/rooms` on port 8080 → `{"activeRooms": <n>, "activeCanvases": <m>}` (`contracts/services.schema.json#/$defs/internalRooms` once team mode lands). n = rooms in `rooms:active` with activity in the last 60 s. m = 2 × the rooms playing a match (from `start` until back in the lobby; lobbies do not count; a room whose players all left mid-match drops out within 60 s). Both are global (from Redis), so any pod answers the same.
- It is not reachable from outside: the Ingress sends only `/ws` to game-server.
- KEDA's `metrics-api` trigger (ADR-008, P2-6b) reads `activeCanvases` (team mode: one snapshot per canvas per second). Until the real game-server is deployed, the stub serves the same endpoint (P0.5-6): `POST /fake?rooms=N` sets n (and m = 2n), `canvases=N` sets m alone.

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
3. **Rounds.** ~~60 s~~ 35 s of drawing (team mode, §10), then 5 s between rounds; the break stays shorter than KEDA's cooldown (P2-6b).
4. **Room size.** 8 players; the 9th gets `error room_full`.
5. **Schema files.** A drafts `contracts/` from this document on day 1; B and C review; the fakes follow on day 2.

## 10. Team mode (proposed by B 2026-12-02, revised by C 2026-12-05, game-server done by A)

Replaces decision 2 and bumps I1 to **`proto: 2`**. Shapes are in `contracts/`; this section holds the rules. B's first version (a relay with `pass` and `submit`) was replaced by C's revision: the whole team draws at once and the AI guesses every second, which keeps the load the HPA and KEDA demos (5, 6) need.

### Rules

| Rule | Detail |
|---|---|
| Lobby | A room with no match running is a **lobby** (`phase: waiting`): players join freely. A new player goes to the team with fewer players (`a` on a tie), not ready. |
| Switching team | Only in the lobby (`team`); a team of 4 refuses (`team_full`). Any switch sets everyone's `ready` back to `false`. |
| Ready and start | Everyone may press **Ready** (`ready`) or take it back. The **host** is the connected player who joined first; when they leave, the next one takes over (a returning host gets it back). The host can **start** (`start`) only when each team has at least one player and every connected player is ready; round 1 starts at once. |
| Roster | The players connected at `start` are the match's roster (`room:{id}:roster`), fixed for the whole match. Their seats stay reserved, so a reconnect always gets back in; someone who never comes back leaves their team one player short. |
| Watchers | Someone who joins during a match sees the scores but cannot draw (`you.team: null`, strokes refused with `not_drawing`). They get a team when the room is back in the lobby. |
| Same word, two canvases | Both teams draw the **same word**, each on **its own canvas**. A team never sees the other team's canvas or AI guesses: `stroke`, `clear`, `ai_guess` and `state.strokes` go to that team only. Only the score is shared. Reconnecting keeps one's team. |
| Who draws | Every connected player of a team may draw at any time (`stroke`, `clear` act on the own team's canvas only). No turns. |
| Round time | **35 s** (`durationMs` 35000), including the first **5 s** (`aiDelayMs` 5000) in which the AI does not guess, so the team can start drawing. |
| AI guesses | From second 5 on, the room's game-server sends one snapshot of each team's canvas **about every second**, unless the canvas is empty or unchanged since the last one, and at most one per team waits at a time. Every `ai_guess` (top 3) goes to that team, so they watch the AI's guess change as they draw. |
| Winner | The team whose canvas the AI gets right (top 1 = the word) wins the round, **+1 point**. If both are right, the smaller snapshot `seq` wins: when the other team has an earlier snapshot still waiting, its answer is awaited first. |
| Time out | No correct answer by second 35: `round_end reason=timeout winner=null`, nobody scores. Snapshots still waiting are dropped; but a team already right that was only waiting for the other team's earlier snapshot wins. |
| Breaks | 5 s between rounds. After `match_end` the room goes back to the lobby: results shown, everyone not ready, the host starts the next match. |
| Match | **5 rounds** per match (`matchRound` 1–5), `teamScores`, `match_end`; equal points is a **tie** (`winner: null`). `round` keeps counting room-wide. A match with nobody connected for 30 s goes back to the lobby. |
| Personal score | `players[].score` = rounds won by the player's team in this match (0 for watchers and in the lobby). |
| AI down | As before: `ai_status {available: false}`, the timer pauses, everyone keeps drawing. Waiting snapshots are not given up; when the AI is back, the timer resumes and both canvases are sent again. |
| Limits | 8 players per room including watchers, at most 4 per team; 2000 strokes and `POINTS_CAP` points per canvas since its last `clear`; per-connection rate limits unchanged (`ready`, `start`, `team` count as chat). `seq` stays one counter per room. |

One match, as a load test runs it (the AI never gets it right, so every round runs to the end):

```
lobby: join, switch, ready -> host presses start (roster fixed)
  round 1: 0 s --draw only-- 5 s ---- draw + AI every second (both teams) ---- 35 s --break-- 40 s
  rounds 2-5: the same (no break after round 5)
match_end -> back in the lobby, results shown, nobody ready
```

AI load per playing room: 2 snapshots per second for 30 s of every 40 s, so **1.5 per second** (the solo design had 0.92). `/internal/rooms` reports `activeCanvases` = 2 x the rooms playing a match for KEDA (I5).

### What changes

- `contracts/`: done (schemas, fixtures, `validate.mjs`, tests).
- A: game-server (teams, per-team fan-out, lobby, roster, snapshots every second, judging by `seq`, matches, points cap), `tools/fake-ai` (`team`, compare and delete), `docs/architecture.md` §2–§4, `AGENTS.md` §1.
- B: `tools/mock-ws`, frontend (lobby, whole team draws, live AI guesses, AI countdown, watcher screen, outbox resent at 20 per second), AI worker (`seq <=`, empty canvas, compare and delete), Dockerfiles for frontend and worker (P1-5), demo 3.
- C: k6 virtual players and probe (`proto: 2`, ready and start), KEDA on `activeCanvases` (ADR-008), load numbers (demos 5, 6), dashboard room count.
