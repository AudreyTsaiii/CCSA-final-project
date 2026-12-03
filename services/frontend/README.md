# frontend

DrawGuess web client (P1-4): a shared HTML5 canvas (mouse, touch, pen via Pointer Events), the I1 WebSocket client (`contracts/ws-protocol.schema.json`, proto 1), AI guesses panel, round timer, scores, chat and the "AI is busy — timer paused" banner.

Stack: TypeScript + Vite, no framework. Built to static files (`dist/`), served by nginx as uid 1000 in P1-5.

## Run it

```bash
nvm use                                  # Node 24
(cd ../../tools/mock-ws && npm ci && npm start)   # mock game server on 127.0.0.1:8090
npm ci && npm run dev                    # http://127.0.0.1:5173/?room=demo-1
```

Open the link in two browsers (or one normal and one private window, so each gets its own `playerId`) and draw. Vite proxies `/ws` to the mock; `WS_TARGET=ws://127.0.0.1:8081 npm run dev` points it at the Compose game server instead. `?ws=ws://host:port/ws` overrides the socket URL for one page.

Mock admin knobs to try: `curl -XPOST 127.0.0.1:8090/admin/reconnect` (pod shutdown), `curl -XPOST '127.0.0.1:8090/admin/ai?available=false'` (banner, timer pause), `curl -XPOST '127.0.0.1:8090/admin/guess?room=demo-1'` (correct guess ends the round).

## How it behaves

| Concern | What the client does | Code |
|---|---|---|
| Identity | `playerId` = UUID in `localStorage`; name in `localStorage`; room from `?room=` (a dialog asks when missing) | `main.ts` |
| Strokes | A drag is sent as strokes of at most 256 points, one every 50 ms at most; chunks share their end point so lines have no gaps. Points are normalized 0..1 (4 decimals); `width` is pixels on the 512 px reference canvas | `strokeBuilder.ts` |
| No lost strokes (D5) | Every stroke and clear goes into an **outbox** with a `cid` (`<playerId>:<n>`, n starts at `Date.now()` so a reload never reuses one) and is painted at once. It leaves only when the server echoes its `cid`. After each reconnect the outbox is resent in order; the server drops duplicates. A duplicate gets no echo, so an echo also settles every entry sent before it on the same connection | `outbox.ts`, `client.ts` |
| Replay | Reconnect sends `join` with `lastSeq`. A missing seq in the replay means a clear happened while away (proto 1: every seq is a stroke or a clear), so strokes before it are dropped | `board.ts` |
| Reconnect (D11) | Backoff 250 ms × 2 per attempt, cap 5 s, ±50 % jitter; reset after a successful `state`. A `reconnect` message reconnects at once (first delay) | `backoff.ts` |
| Dead sockets (D15) | No server message (the server pings every 2 s) for 5 s = dead: reconnect. A connection not open after 3 s is abandoned | `client.ts` |
| Timer | Counts down locally from the server's `timeLeftMs` / `durationMs`; pauses on `ai_status` `available: false`; red under 10 s | `countdown.ts` |
| Lenient receiver | Unknown message types and bad JSON are ignored | `protocol.ts` |

## Tests

`npm test` (also run by `make test`): unit tests, plus integration tests that start `tools/mock-ws` in-process (`test/ensure-mock-deps.mjs` installs its packages if missing) and drive two `GameClient`s: drawing together, AI guess and round end, strokes drawn during a forced reconnect appearing once, a silently dead socket found by the heartbeat, a clear missed while away, connection timeouts with backoff. Every client message type is validated against the contract schema. `npm run lint` type-checks; `npm run build` type-checks and builds `dist/`.

## Known limit

`state` carries strokes but not the seq of the last clear. The client infers a clear from a gap in the replayed seqs; when the mock splits a large replay (over 16 KB) into `state` plus `stroke` messages, that inference would wrongly drop old strokes. A `clearSeq` field in `state` would remove the guesswork (to raise with lane A).
