# mock-ws (P0.5-2)

A mock game-server that speaks the I1 WebSocket protocol (`docs/phase-0.5-design.md` §2, `contracts/ws-protocol.schema.json`) from memory: no Redis, PostgreSQL or AI. Develop the frontend (P1-4) and load tests against it until the real game-server is ready, then point them at the real one; the protocol is the same.

```bash
cd tools/mock-ws
npm ci
npm start            # ws://127.0.0.1:8090/ws, admin on http://127.0.0.1:8090
npm test
```

## What it does

Proto 2, team mode as revised by C (`docs/phase-0.5-design.md` §10).

| Protocol part | Mock behaviour |
|---|---|
| `join` | Within 5 s of opening, or closed with `1008`. Rooms are created on first join, as a **lobby** (`phase: waiting`, no `word`). In the lobby a new player joins the team with fewer connected players (`a` on a tie); a returning `playerId` keeps its team. During a match a roster player gets their seat back; anyone else **watches** (`you.team: null`). 8 seats per room (an absent roster player's seat stays reserved), 4 per team; otherwise `error room_full`. A newer connection of a `playerId` takes the seat: the older socket is closed with `4001`. Reply: `state` (the **whole** own canvas, whatever `lastSeq` says; `hostId`, `aiDelayMs`, `teamScores`), then `players` to the room. |
| Large canvas | When the `state` would exceed 16 KB it carries the first strokes (`seq` = the last of them) and the rest follows as `stroke` messages. |
| Lobby | `ready` sets the player's ready flag; `team` switches team (`team_full` at 4) and sets everyone back to not ready; `start` (the host only: `not_host`) needs both teams and everyone connected ready (`not_ready`). The host is the connected player who joined first. During a match all three get `match_in_progress`. They count against the chat rate limit. |
| Match | `start` fixes the roster and starts round 1. `MATCH_ROUNDS` (5) rounds of `ROUND_MS` (35 s) with `BETWEEN_MS` (5 s) breaks; after the last `round_end`, `players` and `match_end` (more points wins, a tie is `winner: null`) the room is back in the lobby: nobody ready, watchers get a team, the host starts the next match. A match nobody is connected to for 30 s goes back to the lobby. |
| `stroke` / `clear` | Any roster player of the team, at any time of the drawing phase (also while paused); otherwise `not_drawing` (lobby, break, watcher). Per-room `seq` (never resets), sent to the **sender's team only**, including the sender (the acknowledgement). A `cid` seen before in the round is dropped silently (outbox resend). At most 2000 strokes and 30 000 points per canvas since its last `clear` (`too_large`). |
| Snapshots and fake AI (`ai_guess`) | From `AI_DELAY_MS` (5 s) into the round, every `SNAPSHOT_MS` (1 s) each team's canvas is snapshotted when it is not empty and changed since the last snapshot, with `seq` = its last change, one waiting per team. The fake AI answers after `AI_ANSWER_MS`, to that team only; right with probability `P_CORRECT` (top guess = the word). |
| Winner | The earliest correct snapshot (smallest `seq`) wins, even if a later one was answered first: the round waits for an earlier snapshot still due. Time up: the earliest correct answer so far wins, otherwise `round_end` `timeout`, `winner: null`; waiting snapshots are dropped. The winner gets 1 point in `teamScores`; `players[].score` is the team's points in this match. |
| `chat` | To the whole room (watchers included), with `ts`. |
| `ai_status` | Only through the admin endpoint below: `false` pauses the round timer (`state.paused`) and the snapshots; a waiting snapshot is answered when the AI is back. Late joiners get `ai_status` after `state`. |
| `ping` | Every 2 s per connection. `pong` is accepted and ignored. |
| Limits (D14) | 30 `stroke`/`clear` and 2 `chat`/`ready`/`start`/`team` per second per connection: `error rate_limited`; the 3rd violation within 10 s closes with `1008`. Frames over 16 KB: `error too_large`. Invalid messages: `error bad_message`; `proto` other than 2: `error unsupported_protocol`; anything before `join`: `error not_joined`. Unknown fields are dropped and unknown types ignored (lenient receiver, `contracts/README.md`). |

Every message the mock sends is validated against the contract; a violation is logged and fails the tests. Rooms nobody is connected to are dropped after 60 s.

## Admin endpoints (simulate operations)

| Request | Effect |
|---|---|
| `POST /admin/reconnect` | Sends `{"type":"reconnect"}` to every client and closes them with `1012`, as a game-server pod does on SIGTERM. Rooms survive, so clients resume with `lastSeq`. |
| `POST /admin/ai?available=false` / `true` | AI outage: `ai_status` to every room, round timers pause / resume. |
| `POST /admin/start?room=<id>` | Starts the room's match now, ready or not, even with one team empty (handy with a single browser tab). |
| `POST /admin/guess?room=<id>&team=a\|b` | That team's waiting snapshot (or its next one) is answered right. |
| `GET /admin/state` | Rooms, rounds, words, timers, scores, host, roster, each canvas's size and waiting snapshot, players (JSON). |
| `GET /healthz`, `GET /readyz` | 200. |

```bash
curl -X POST http://127.0.0.1:8090/admin/reconnect
curl -X POST 'http://127.0.0.1:8090/admin/ai?available=false'
curl -X POST 'http://127.0.0.1:8090/admin/start?room=demo-1'
curl -X POST 'http://127.0.0.1:8090/admin/guess?room=demo-1&team=a'
curl http://127.0.0.1:8090/admin/state
```

It listens on `127.0.0.1` by default: the admin endpoints have no authentication.

## Try it with wscat

```bash
npx wscat -c ws://127.0.0.1:8090/ws
> {"type":"join","proto":2,"room":"demo-1","name":"Alice","playerId":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21"}
> {"type":"ready","ready":true}
```

Alice is first in the room, so she is team `a` and the host. A second `wscat` joins team `b` and sends `ready` too; then Alice sends `{"type":"start"}` and both get `round_start`. Alice's strokes (`{"type":"stroke","cid":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21:1","points":[[0.1,0.1],[0.9,0.9]],"color":"#ff0000","width":4}`) reach team `a` only (hidden canvases); from second 5 her team gets an `ai_guess` about every second while the canvas changes.

## Configuration

| Variable | Default | |
|---|---|---|
| `HOST` | `127.0.0.1` | `0.0.0.0` to reach it from another machine |
| `PORT` | `8090` | |
| `ROUND_MS` | `35000` | drawing time per round, `aiDelayMs` included |
| `AI_DELAY_MS` | `5000` | no snapshot before this much of the round |
| `SNAPSHOT_MS` | `1000` | snapshot interval per canvas |
| `AI_ANSWER_MS` | `300` | fake AI answer time per snapshot |
| `P_CORRECT` | `0.05` | probability that an answer is right (about 30 answers per canvas and round) |
| `BETWEEN_MS` | `5000` | break between rounds |
| `MATCH_ROUNDS` | `5` | rounds per match |

Logs are JSON lines on stdout. Not part of the Helm chart or any image: a development tool only.
