# mock-ws (P0.5-2)

A mock game-server that speaks the I1 WebSocket protocol (`docs/phase-0.5-design.md` §2, `contracts/ws-protocol.schema.json`) from memory: no Redis, PostgreSQL or AI. Develop the frontend (P1-4) and load tests against it until the real game-server is ready, then point them at the real one; the protocol is the same.

```bash
cd tools/mock-ws
npm ci
npm start            # ws://127.0.0.1:8090/ws, admin on http://127.0.0.1:8090
npm test
```

## What it does

| Protocol part | Mock behaviour |
|---|---|
| `join` | Within 5 s of opening, or closed with `1008`. Rooms are created on first join; 8 connected players, the 9th gets `error room_full`. The newest join of a `playerId` wins (the older socket is closed with `1000`). Reply: `state`, then `players` to the room. |
| `lastSeq` replay | `state.strokes` = the current round's strokes after `lastSeq`; all of them on a fresh join or when `lastSeq` is older than the round. A replay larger than 16 KB is sent as `state` with no strokes followed by one `stroke` message each. |
| `stroke` / `clear` | Per-room `seq` (never resets), echoed to everyone **including the sender** (the acknowledgement). A `cid` seen before is dropped silently (outbox resend). At most 2000 strokes per round (`error too_large`). |
| `chat` | Broadcast with `ts`. |
| Rounds | 60 s of drawing, 5 s between rounds, a random word from `services/ai-inference/categories.txt`. |
| `ai_guess` | Every 3 s per room while something is drawn: top 3, best first; right with probability `P_CORRECT`. A right guess ends the round (`reason: guessed`) and gives every connected player `10 + seconds left`. |
| `ai_status` | Only through the admin endpoint below: `false` pauses the round timer (`state.paused`), drawing and chat continue. Late joiners get `ai_status` after `state`. |
| `ping` | Every 2 s per connection. `pong` is accepted and ignored. |
| Limits (D14) | 30 `stroke`/`clear` and 2 `chat` per second per connection: `error rate_limited`; the 3rd violation within 10 s closes with `1008`. Frames over 16 KB: `error too_large`. Invalid messages: `error bad_message`; `proto` other than 1: `error unsupported_protocol`; anything before `join`: `error not_joined`. Unknown fields are dropped and unknown types ignored (lenient receiver, `contracts/README.md`). |

Every message the mock sends is validated against the contract; a violation is logged and fails the tests. Rooms nobody is connected to are dropped after 60 s.

## Admin endpoints (simulate operations)

| Request | Effect |
|---|---|
| `POST /admin/reconnect` | Sends `{"type":"reconnect"}` to every client and closes them with `1012`, as a game-server pod does on SIGTERM. Rooms survive, so clients resume with `lastSeq`. |
| `POST /admin/ai?available=false` / `true` | AI outage: `ai_status` to every room, round timers pause / resume. |
| `POST /admin/guess?room=<id>` | The next guess in that room is right: ends the round now. |
| `GET /admin/state` | Rooms, rounds, words, timers, players (JSON). |
| `GET /healthz`, `GET /readyz` | 200. |

```bash
curl -X POST http://127.0.0.1:8090/admin/reconnect
curl -X POST 'http://127.0.0.1:8090/admin/ai?available=false'
curl -X POST 'http://127.0.0.1:8090/admin/guess?room=demo-1'
curl http://127.0.0.1:8090/admin/state
```

It listens on `127.0.0.1` by default: the admin endpoints have no authentication.

## Try it with wscat

```bash
npx wscat -c ws://127.0.0.1:8090/ws
> {"type":"join","proto":1,"room":"demo-1","name":"Alice","playerId":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21"}
> {"type":"stroke","cid":"0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21:1","points":[[0.1,0.1],[0.9,0.9]],"color":"#ff0000","width":4}
```

A second `wscat` joining `demo-1` with another `playerId` sees Alice's stroke (with its `seq`), and Alice gets it back too.

## Configuration

| Variable | Default | |
|---|---|---|
| `HOST` | `127.0.0.1` | `0.0.0.0` to reach it from another machine |
| `PORT` | `8090` | |
| `ROUND_MS` | `60000` | drawing time |
| `BETWEEN_MS` | `5000` | break between rounds |
| `GUESS_MS` | `3000` | fake guess interval per room |
| `P_CORRECT` | `0.1` | probability that a guess is right |

Logs are JSON lines on stdout. Not part of the Helm chart or any image: a development tool only.
