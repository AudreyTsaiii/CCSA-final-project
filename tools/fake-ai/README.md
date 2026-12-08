# tools/fake-ai — fake AI worker (P0.5-3, lane A)

Speaks the worker side of I2 (`docs/phase-0.5-design.md` §3, `contracts/ai-stream.schema.json`) without a model, so the game-server (P1-2, P2-5a) can be developed and tested before the real worker (P1-3) exists.

For each entry it reads from `ai:snapshots` (consumer group `ai-workers`):

1. Reads only the contract's fields (`room`, `team`, `round`, `seq`, `enqueuedAt`; proto 2: one entry per submission of a team; unknown extra fields are ignored, as a lenient receiver should) and checks them against `snapshotEntry`; an invalid entry is logged and `XACK`ed (never crashes).
2. Reads `round` and `word` from `room:{id}:state`. If `round` is not the entry's round (or the room has no state) the entry is stale: `XACK`, no guess (design §3 step 2). `ai:pending:{id}:{team}` is not deleted for a stale entry (§3 says only `XACK`); it expires by itself within 5 s.
3. Builds `ai_guess`: the top 3, best first; with probability `P_CORRECT` the top guess is the secret word, otherwise none of the three is. Wrong labels come from the game's word list `services/ai-inference/categories.txt` (read by `src/labels.js`; the fake runs from the repository checkout).
4. Validates the envelope `{"origin":"ai-inference/<POD_NAME>","msg":{…}}` against `aiGuessEnvelope`, `PUBLISH`es it on `room:{id}`, `XACK`s, then deletes `ai:pending:{id}:{team}` only while it still holds the entry's `seq` (compare and delete: a late answer never removes a newer snapshot's key). The `ai_guess` carries the entry's `team` and `seq` (the snapshot it answers); the fake never looks at the strokes.

Independently, every second it refreshes `SET ai:last_ok <epoch ms> EX 10`, also when idle.

Delivery is at least once: if `XACK` fails after `PUBLISH` (connection dropped, timeout), the entry stays pending and the same `ai_guess` (same `round` and `seq`) can be published again on the retry, so receivers must tolerate a repeated guess. Setting the current mode again changes nothing.

Reading the secret word from `room:{id}:state` is something only this fake does; the real worker never knows the word.

## Modes

| `MODE` | Behaviour |
|---|---|
| `ok` (default) | answer each snapshot at once |
| `slow` | wait `AI_DELAY_MS` before publishing; the heartbeat keeps running. Only an entry of the current round is delayed (a stale one is skipped at once); changing the mode cuts the delay short. After the delay it checks again: if the mode is now `down`, nothing is published and the entry stays pending; if the room's round changed, the entry is stale. |
| `down` | like a dead worker: no heartbeat (`ai:last_ok` expires 10 s after the last refresh, so the game-server's circuit opens after 5 s) and no reading; entries wait in the stream, `ai:pending` expires by itself (`EX 5`). Back in `ok`/`slow`, the backlog is answered (stale rounds are skipped). |

## Run

```bash
make dev-deps                    # local Redis on 127.0.0.1:16379 (R3)
eval "$(make -s dev-env)"        # sets REDIS_URL
cd tools/fake-ai && npm ci
MODE=ok P_CORRECT=0.5 node src/main.js
```

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_URL` | (required) | e.g. `redis://127.0.0.1:16379` |
| `MODE` | `ok` | `ok`, `slow`, `down` |
| `P_CORRECT` | `0.3` | probability that the top guess is the secret word (0..1) |
| `AI_DELAY_MS` | `2000` | delay in `slow` mode |
| `POD_NAME` | `fake-ai-<pid>` | consumer name and Pub/Sub `origin` (`ai-inference/<POD_NAME>`) |
| `KEY_PREFIX` | empty | prepended to every key and channel; for tests only |

Logs are JSON lines on stdout (`ts`, `level`, `msg`, `pod`, `component: fake-ai`, `version`); a repeating error (Redis unreachable) is logged once until it changes or recovers.

- SIGTERM / SIGINT: stop reading, finish the entry in progress (a `slow` delay is cut short and that entry left pending), exit 0 within 3 s at most (connections are dropped if Redis does not answer). A second signal exits at once (130). Verified with Redis stopped: exit 0 within 20 ms.
- To simulate a crash, kill it (`SIGKILL`). Entries it had read stay pending and are re-read by the next run **with the same `POD_NAME`**; the default name contains the process id, so set `POD_NAME` explicitly for that.
- Redis restarts or a dropped connection: ioredis reconnects. Commands fail fast instead of being queued or resent (a command in flight when the connection drops is rejected; every reply, blocking reads included, has a 3 s deadline via `commandTimeout`; `blockingTimeout` is deliberately not used, because in ioredis 6 it resolves a timed-out read with `null`, indistinguishable from "no new entries"). After every reconnect and after any failed read (a timeout too) the worker first re-reads its own pending entries, walking them with a cursor so one failing entry does not block the others; a delivery whose reply was lost is therefore not skipped. Tested with `CLIENT KILL` on the reader connection (while blocked, and with an entry pending whose reply was lost) and with a read whose reply is replaced by a timeout error while the connection stays open; mutation checks confirmed both tests fail without the re-read. If the stream and consumer group are gone (restart without data, `make dev-deps-down`), it gets `NOGROUP` and recreates the group. Whenever reading fails, for any reason, the heartbeat pauses until a read succeeds, so the worker never looks available while it cannot consume.

## In tests (in-process)

```js
import { startFakeAi } from '../../tools/fake-ai/src/fake-ai.js';
const ai = startFakeAi({ redisUrl, keyPrefix, mode: 'ok', pCorrect: 1 });
await ai.ready;          // group created, first heartbeat written: XADD after this
ai.setMode('down');      // e.g. P2-5a: the circuit must open within 6 s
ai.setMode('ok');
await ai.stop();
```

If the consumer group does not exist yet, it is created at `$`, so entries added before `ready` are not seen; if it already exists (e.g. the game-server created it), the group keeps its read position. Use a unique `keyPrefix` per test run (R3).

## Tests

`npm test`:

- **Unit tests** (always, also in CI): guess generation (`P_CORRECT` 0 / 1 / 0.3, three distinct labels, best first, sum ≤ 1), every envelope passes `contracts/`, the contract fixtures' snapshot entries, configuration checks.
- **Redis integration tests** (only with `REDIS_URL`; skipped otherwise, `REQUIRE_REDIS=1` makes a missing Redis a failure). They prove the acceptance criteria: an enqueued snapshot produces a valid `ai_guess` within 1 s (measured ~3 ms locally); in `down` mode `ai:last_ok` expires (~10 s), nothing is published while down, and the waiting snapshot is answered after recovery. Also: heartbeat TTL, an entry with an unknown extra field, stale and invalid entries, `slow` mode (delay, round change, `down` and `ok` during the delay, setting `slow` again, stale entries skipped at once), the group recreated after the stream is deleted, the reader connection killed while blocked, a lost reply after a reconnect and after a timeout, `stop()` during a delay and before `ready`. Every key is under a fresh `t-<uuid>:` prefix; the test refuses to run if that prefix has keys, and deletes only its own keys and only after that check passed.

CI has no Redis, so CI runs only the unit tests; run the integration tests locally before a pull request.
