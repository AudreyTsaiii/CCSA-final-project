# mock-ws (P0.5-2)

A mock game-server that speaks the I1 WebSocket protocol (`docs/phase-0.5-design.md` §2, `contracts/ws-protocol.schema.json`) from memory: no Redis, PostgreSQL or AI. Develop the frontend (P1-4) and load tests against it until the real game-server is ready, then point them at the real one; the protocol is the same.

```bash
cd tools/mock-ws
npm ci
npm start            # ws://127.0.0.1:8090/ws, admin on http://127.0.0.1:8090
npm test
```

## What it does

Proto 2, team mode (`docs/phase-0.5-design.md` §10).

| Protocol part | Mock behaviour |
|---|---|
| `join` | Within 5 s of opening, or closed with `1008`. Rooms are created on first join. A new player joins the team with fewer connected players (`a` on a tie); a returning `playerId` keeps its team (T1). 4 connected per team, 8 per room; otherwise `error room_full`. The newest join of a `playerId` wins (the older socket is closed with `1000`). Reply: `state` (own team's canvas, `turn`, `pendingSubmit`, `teamScores`), then `players` to the room. |
| `lastSeq` replay | `state.strokes` = the own canvas's strokes of this round after `lastSeq`; all of them on a fresh join or when `lastSeq` is older than the round. Over 16 KB: `state` with no strokes, then one `stroke` each. |
| Relay (`turn`) | At round start each team's connected players are shuffled into `order`; a `turn` goes to that team at every turn. A turn lasts at most `ROUND_MS / team size`; the last drawer keeps the turn until the round ends. A player who joins mid-round waits for the next round (T7), except when their team has nobody drawing: then they start a relay of one at once (so the first player in a room can draw). A drawer disconnected for 3 s has left (T6): the next turn starts (`cause: left`); if the last drawer left, they leave the order and the previous drawer becomes the submitter. A shorter blip (e.g. `/admin/reconnect`) keeps the turn. |
| `stroke` / `clear` | Only the current drawer (`not_your_turn`), only while drawing (`not_drawing`). Per-room `seq` (never resets), sent to the **drawer's team only**, including the sender (the acknowledgement). A `cid` seen before is dropped silently (outbox resend). At most 2000 strokes per canvas (`too_large`). |
| `pass` | The drawer's next teammate starts now (`cause: pass`); the last drawer gets `cannot_pass`. |
| `submit` | Only the last drawer. Refused with `submit_pending` (an answer is still due), `submit_too_soon` (< 3 s after the previous one), `empty_canvas`. Accepted: `seq` + 1, `submitted` to the team. |
| Fake AI (`ai_guess`) | Answers each submission after `AI_DELAY_MS`, to that team only, `seq` = the submission's; right with probability `P_CORRECT` (top guess = the word). |
| Winner | The earliest correct submission (smallest `seq`) wins, even if a later one was answered first; the round waits for earlier answers still due. Time up: no more drawing, submissions already made are still judged, then `round_end` (`timeout`, `winner: null` if none was right). The winner gets 1 point in `teamScores`; its connected players +1 `score`. |
| Match | `MATCH_ROUNDS` (5) rounds, then `match_end` (more points wins, a tie is `winner: null`), a `MATCH_BREAK_MS` break, and a new match at 0 : 0. |
| `chat` | To the whole room, with `ts`. |
| `ai_status` | Only through the admin endpoint below: `false` pauses the round timer and the turn timers (`state.paused`); a waiting submission is answered when the AI is back. Late joiners get `ai_status` after `state`. |
| `ping` | Every 2 s per connection. `pong` is accepted and ignored. |
| Limits (D14) | 30 `stroke`/`clear` and 2 `chat` per second per connection: `error rate_limited`; the 3rd violation within 10 s closes with `1008`. Frames over 16 KB: `error too_large`. Invalid messages: `error bad_message`; `proto` other than 2: `error unsupported_protocol`; anything before `join`: `error not_joined`. Unknown fields are dropped and unknown types ignored (lenient receiver, `contracts/README.md`). |

Every message the mock sends is validated against the contract; a violation is logged and fails the tests. Rooms nobody is connected to are dropped after 60 s.

## Admin endpoints (simulate operations)

| Request | Effect |
|---|---|
| `POST /admin/reconnect` | Sends `{"type":"reconnect"}` to every client and closes them with `1012`, as a game-server pod does on SIGTERM. Rooms survive, so clients resume with `lastSeq`. |
| `POST /admin/ai?available=false` / `true` | AI outage: `ai_status` to every room, round timers pause / resume. |
| `POST /admin/guess?room=<id>&team=a\|b` | That team's waiting submission (or its next one) is answered right at once. |
| `GET /admin/state` | Rooms, rounds, words, timers, scores, each team's canvas size, waiting submission and turn, players (JSON). |
| `GET /healthz`, `GET /readyz` | 200. |

```bash
curl -X POST http://127.0.0.1:8090/admin/reconnect
curl -X POST 'http://127.0.0.1:8090/admin/ai?available=false'
curl -X POST 'http://127.0.0.1:8090/admin/guess?room=demo-1&team=a'
curl http://127.0.0.1:8090/admin/state
```

It listens on `127.0.0.1` by default: the admin endpoints have no authentication.

## Try it with wscat

```bash
npx wscat -c ws://127.0.0.1:8090/ws
> {"type":"join","proto":2,"room":"demo-1","name":"Alice","playerId":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21"}
> {"type":"stroke","cid":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21:1","points":[[0.1,0.1],[0.9,0.9]],"color":"#ff0000","width":4}
> {"type":"submit","cid":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21:2"}
```

Alice is first in the room, so she is team `a` and draws at once (`turn`). A second `wscat` joins team `b` and does **not** see her stroke (hidden canvases); a third (team `a` again) does, with its `seq`.

## Configuration

| Variable | Default | |
|---|---|---|
| `HOST` | `127.0.0.1` | `0.0.0.0` to reach it from another machine |
| `PORT` | `8090` | |
| `ROUND_MS` | `20000` | drawing time per round |
| `BETWEEN_MS` | `5000` | break between rounds |
| `MATCH_BREAK_MS` | `10000` | break after `match_end` (T5) |
| `MATCH_ROUNDS` | `5` | rounds per match |
| `AI_DELAY_MS` | `600` | fake AI answer time per submission |
| `P_CORRECT` | `0.4` | probability that an answer is right |

Logs are JSON lines on stdout. Not part of the Helm chart or any image: a development tool only.
