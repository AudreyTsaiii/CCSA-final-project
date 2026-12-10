# frontend

DrawGuess web client (P1-4), **team mode** as revised by C (proto 2, `docs/phase-0.5-design.md` §10): a lobby where players press Ready, switch team and the host starts the match; then two teams draw the same word on hidden canvases, everyone of a team at once, while the AI guesses each canvas about every second from second 5; the earliest right team wins the round, 5 rounds per match, then back to the lobby. HTML5 canvas (mouse, touch, pen via Pointer Events), the I1 WebSocket client (`contracts/ws-protocol.schema.json`), scoreboard, lobby buttons, live AI guesses with a countdown until the AI starts, players (host, ready, watching), chat, a watcher screen for players who come during a match, and the "AI is busy — timer paused" banner. Layout follows the design mockup (dark, lime accent, Team A pink, Team B blue).

Stack: TypeScript + Vite, no framework. Built to static files (`dist/`), served by nginx as uid 1000 in P1-5.

## Run it

```bash
nvm use                                  # Node 24
(cd ../../tools/mock-ws && npm ci && npm start)   # mock game server on 127.0.0.1:8090
npm ci && npm run dev                    # http://127.0.0.1:5173/?room=demo-1
```

Open the link in several browsers (normal and private windows, or different browsers, so each gets its own `playerId`): players alternate between Team A and Team B; the first one is the host. Everyone presses **Ready**, then the host presses **Start match**. Alone, `curl -XPOST '127.0.0.1:8090/admin/start?room=demo-1'` starts the match anyway. Vite proxies `/ws` to the mock; `WS_TARGET=ws://127.0.0.1:8081 npm run dev` points it at the Compose game server instead. `?ws=ws://host:port/ws` overrides the socket URL for one page.

Mock admin knobs to try: `curl -XPOST 127.0.0.1:8090/admin/reconnect` (pod shutdown), `curl -XPOST '127.0.0.1:8090/admin/ai?available=false'` (banner, timer pause), `curl -XPOST '127.0.0.1:8090/admin/guess?room=demo-1&team=a'` (that team's next snapshot is answered right). `P_CORRECT=0 npm start` in the mock makes every other answer wrong.

## How it behaves

| Concern | What the client does | Code |
|---|---|---|
| Identity | `playerId` = UUID in `localStorage`; name in `localStorage`; room from `?room=` (a dialog asks when missing) | `main.ts` |
| Strokes | A drag is sent as strokes of at most 256 points, one every 50 ms at most; chunks share their end point so lines have no gaps. Points are normalized 0..1 (4 decimals); `width` is pixels on the 512 px reference canvas | `strokeBuilder.ts` |
| No lost strokes (D5) | Every stroke and clear goes into an **outbox** with a `cid` (`<playerId>:<n>`, n starts at `Date.now()` so a reload never reuses one) and is painted at once. It leaves only when the server echoes its `cid`. After each reconnect the outbox is resent in order, **at most 20 per second** (the server allows 30 and closes the connection after repeated `rate_limited`; a 13 s outage at 2.5 strokes per second already holds more); the server drops duplicates. A duplicate gets no echo, so an echo also settles every entry sent before it on the same connection. The outbox is emptied at a new round and on `not_drawing` | `outbox.ts`, `client.ts` |
| Replay | `state` always carries the whole own canvas (a larger one continues in `stroke` messages, merged by `seq`) and the board is rebuilt from it. A reconnect still sends `lastSeq: 0` so the server counts it as one | `client.ts` |
| Lobby | `ready`, `team` and `start` are sent at once, never queued. The buttons follow `players` (who is ready, the host, team sizes): **Switch to Team X** (not to a team of 4), **Ready / Not ready**, and for the host **Start match** (enabled when both teams have a player and everyone connected is ready). The own team is followed from `players` too (a switch, a watcher getting a team at `match_end`) | `client.ts`, `lobby.ts` |
| Drawing | Every player of a team draws at any time of the round, also while the timer is paused. A player who comes during a match watches (`team: null`): no tools, an empty canvas, scores visible | `client.ts`, `main.ts` |
| AI guesses | Before `aiDelayMs` the AI panel counts down ("the AI starts guessing in 3 s"); then every `ai_guess` replaces the top 3 shown ("The AI thinks it is a dog · keep drawing") | `lobby.ts`, `main.ts` |
| Another tab (4001) | Close code 4001 means a newer tab of the same player took the seat: this page stops reconnecting and says so | `client.ts` |
| Reconnect (D11) | Backoff 250 ms × 2 per attempt, cap 5 s, ±50 % jitter; reset after a successful `state`. A `reconnect` message reconnects at once (first delay) | `backoff.ts` |
| Dead sockets (D15) | No server message (the server pings every 2 s) for 5 s = dead: reconnect. A connection not open after 3 s is abandoned | `client.ts` |
| Timer | The round clock counts down locally from the server's `timeLeftMs` / `durationMs`; it pauses on `ai_status` `available: false`; red under 5 s | `countdown.ts` |
| Lenient receiver | Unknown message types and bad JSON are ignored | `protocol.ts` |

## Tests

`npm test` (also run by `make test`): unit tests (outbox, board, stroke chunking, backoff, clocks, the lobby buttons and the AI countdown, every client message type against the contract), plus integration tests that start `tools/mock-ws` in-process (`test/ensure-mock-deps.mjs` installs its packages if missing) and drive `GameClient`s: the lobby (teams, host, `not_ready`, `not_host`, start), teammates drawing together on a canvas the other team never sees, AI answers about every second and a right one winning the round, a watcher getting a team back in the lobby, strokes drawn during a forced reconnect appearing once, 45 strokes after an outage resent at 20 per second without `rate_limited`, a silently dead socket found by the heartbeat, a clear missed while away, another tab taking the seat (4001), connection timeouts with backoff. `npm run lint` type-checks; `npm run build` type-checks and builds `dist/`.

## Image (P1-5)

`Dockerfile` builds the bundle with Vite and serves `dist/` with nginx 1.30 on port 8080 as uid 1000; `nginx.conf` keeps the pid and temp files in `/tmp`, so the read-only root filesystem works. `/healthz` and `/readyz` always answer 200, assets under `/assets/` are cached for a year (hashed names) and `index.html` is never cached, so a rollout is picked up on the next page load. Access logs are JSON lines on stdout (without `pod` / `version`: nginx cannot read them from the environment without a module). `/ws` is not proxied: the Ingress sends it to game-server.

**Version in the UI (demo 4).** At start the container writes its `VERSION` (the image tag, kept to tag characters) to `/tmp/version.json`, served as `GET /version.json` (`{"version":"a9321c3"}`, not cached). The top bar shows it next to the connection status (`v a9321c3`), read at load, after every reconnect and every 10 s, and highlights it for 5 s when it changes: during a rolling update the new tag appears without a reload (every image shares one tag). Without `/version.json` (Vite dev server, mock) nothing is shown. It is the frontend pod's version; the game-server does not send its own (I1 has no such field).

```bash
docker build -t drawguess/frontend:test services/frontend
docker run --rm --read-only --tmpfs /tmp -u 1000:1000 -p 127.0.0.1:18080:8080 drawguess/frontend:test
```
