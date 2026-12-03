# frontend

DrawGuess web client (P1-4), **team mode** (proto 2, `docs/phase-0.5-design.md` §10): two teams draw the same word on hidden canvases in a relay, the last drawer submits to the AI, the earliest right team wins the round, 5 rounds per match. HTML5 canvas (mouse, touch, pen via Pointer Events), the I1 WebSocket client (`contracts/ws-protocol.schema.json`), scoreboard, relay strip, Pass / Submit button, AI result, players, chat and the "AI is busy — timer paused" banner. Layout follows the design mockup (dark, lime accent, Team A pink, Team B blue).

Stack: TypeScript + Vite, no framework. Built to static files (`dist/`), served by nginx as uid 1000 in P1-5.

## Run it

```bash
nvm use                                  # Node 24
(cd ../../tools/mock-ws && npm ci && npm start)   # mock game server on 127.0.0.1:8090
npm ci && npm run dev                    # http://127.0.0.1:5173/?room=demo-1
```

Open the link in several browsers (normal and private windows, or different browsers, so each gets its own `playerId`): players alternate between Team A and Team B. The first player of each team draws at once; a full relay starts with the next round. Vite proxies `/ws` to the mock; `WS_TARGET=ws://127.0.0.1:8081 npm run dev` points it at the Compose game server instead. `?ws=ws://host:port/ws` overrides the socket URL for one page.

Mock admin knobs to try: `curl -XPOST 127.0.0.1:8090/admin/reconnect` (pod shutdown), `curl -XPOST '127.0.0.1:8090/admin/ai?available=false'` (banner, timer pause), `curl -XPOST '127.0.0.1:8090/admin/guess?room=demo-1&team=a'` (that team's submission is answered right). `P_CORRECT=0 npm start` in the mock makes every other answer wrong.

## How it behaves

| Concern | What the client does | Code |
|---|---|---|
| Identity | `playerId` = UUID in `localStorage`; name in `localStorage`; room from `?room=` (a dialog asks when missing) | `main.ts` |
| Strokes | A drag is sent as strokes of at most 256 points, one every 50 ms at most; chunks share their end point so lines have no gaps. Points are normalized 0..1 (4 decimals); `width` is pixels on the 512 px reference canvas | `strokeBuilder.ts` |
| No lost strokes (D5) | Every stroke and clear goes into an **outbox** with a `cid` (`<playerId>:<n>`, n starts at `Date.now()` so a reload never reuses one) and is painted at once. It leaves only when the server echoes its `cid`. After each reconnect the outbox is resent in order; the server drops duplicates. A duplicate gets no echo, so an echo also settles every entry sent before it on the same connection | `outbox.ts`, `client.ts` |
| Replay | A reconnect joins with `lastSeq: 0`: the server sends the whole own canvas and the board is rebuilt (`seq` is shared by both teams' strokes and submissions, so a partial replay cannot reveal a clear made while away). It still counts as a reconnect on the server | `client.ts` |
| Turns | `turn` / `state.turn` say who draws; tools and the canvas are locked otherwise. The drawer's button is **Pass** (not for the last drawer), the last drawer's is **Submit** (disabled while an answer is due, for 3 s after a submission, on an empty canvas). Unsent strokes are dropped when the turn moves on; a `not_your_turn` error drops the outbox | `client.ts`, `relay.ts` |
| Reconnect (D11) | Backoff 250 ms × 2 per attempt, cap 5 s, ±50 % jitter; reset after a successful `state`. A `reconnect` message reconnects at once (first delay) | `backoff.ts` |
| Dead sockets (D15) | No server message (the server pings every 2 s) for 5 s = dead: reconnect. A connection not open after 3 s is abandoned | `client.ts` |
| Timer | Round and turn clocks count down locally from the server's `timeLeftMs` / `durationMs` / `leftMs`; both pause on `ai_status` `available: false`; red under 5 s | `countdown.ts` |
| Lenient receiver | Unknown message types and bad JSON are ignored | `protocol.ts` |

## Tests

`npm test` (also run by `make test`): unit tests (outbox, board, stroke chunking, backoff, clocks, the relay strip and button logic, every client message type against the contract), plus integration tests that start `tools/mock-ws` in-process (`test/ensure-mock-deps.mjs` installs its packages if missing) and drive `GameClient`s: teammates share a canvas the other team never sees, a relay with pass, submit, a wrong and a right answer winning the round, strokes drawn during a forced reconnect appearing once, a silently dead socket found by the heartbeat, a clear missed while away, connection timeouts with backoff. `npm run lint` type-checks; `npm run build` type-checks and builds `dist/`.
