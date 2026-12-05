# contracts/ — the interfaces between lanes

Machine-checkable versions of `docs/phase-0.5-design.md` §2–§6 (P0.5-1). For message and value **shapes** these files are the source of truth; `docs/architecture.md` §3–§4 summarize them. **Behaviour** that a schema cannot express stays in the design doc §2–§3 and is just as binding: the 16 KB frame limit, `join` within 5 s, close codes, per-connection rate limits and caps, `seq` and replay rules, the outbox and backoff, consumer group, `XAUTOCLAIM` and dead-lettering, TTLs.

| File | Interface | What it holds |
|---|---|---|
| `ws-protocol.schema.json` | I1 | Every WebSocket message, both directions: `#/$defs/c2s_<type>` (client → server), `#/$defs/s2c_<type>` (server → client); `clientMessage` / `serverMessage` are `oneOf` entry points; shared shapes (`strokeRecord`, `playerInfo`, `cid`, …) |
| `ai-stream.schema.json` | I2 | Redis values shared by A and B: `ai:snapshots` and `ai:dead` entries, `room:{id}:strokes:{team}` item, field `round` of `room:{id}:state`, `ai:pending:{id}:{team}`, `ai:last_ok`, the `room:{id}` Pub/Sub envelope (`aiGuessEnvelope`: what a worker publishes) |
| `services.schema.json` | I4, I5 | `GET /internal/rooms` response, the JSON log line |
| `metrics.json` | I4 | Metric names, types, owning service, histogram buckets |
| `model.md` | I3 | ONNX model input/output |
| `services.md` | I4, I5 | Env, port, probes, shutdown, logs, metrics per service |
| `fixtures/*.jsonl` | all | Example sessions and boundary values; every line valid |
| `fixtures/invalid/*.jsonl` | all | One mistake per line, explained in `why`; every line must be rejected with the error named in `expect` |
| `fixtures/lenient/*.jsonl` | all | What a receiver must tolerate: unknown fields (rejected as sent, accepted once dropped) and unknown types (`"expect": "ignored"`) |

## Rules

- **Strict for senders.** Every object in the schemas lists all its fields (`additionalProperties: false`, except the log line). A service validates every message it **sends** against its definition, so a typo such as `colour` fails its own tests.
- **Lenient for receivers.** A receiver checks that `type` is one of the known names (a fixed list, never a JSON pointer built from input), picks `c2s_<type>` / `s2c_<type>`, drops unknown fields and validates the rest. Unknown `type`s are ignored and logged at debug level. With ajv, drop unknown fields with `removeAdditional: true` (only objects declared `additionalProperties: false`), **never `'all'`**: `'all'` also strips inside the player list's `contains` check and leaves players as `{connected}`. Do not strip through a `oneOf` (`clientMessage`, `serverMessage`, the envelope's `msg`): ajv strips fields while trying the branches that do not match. In Python, read only the fields you know.
- **`join`: check `proto` first.** `proto` is `const 2` (team mode, `docs/phase-0.5-design.md` §10), so a `join` with another `proto` fails the schema; the server answers it with `error unsupported_protocol` (not `bad_message`) before validating the rest.
- **Ids are compared as exact strings.** `playerId` and the UUID in `cid` are lowercase (as `crypto.randomUUID()` produces); `cid` counters have no leading zeros. Nothing normalizes them.
- **Pub/Sub.** Workers publish only `ai_guess`, and only workers publish `ai_guess` (`origin` `ai-inference/<pod>`, enforced by `pubsubEnvelope` itself); game-server pods publish with `origin` `game-server/<pod>`.
- **`ai_guess` is best first.** `guesses` holds exactly the top 3 in non-increasing `confidence`; the game-server compares `guesses[0].label` with the word (every pod that receives it, idempotently) (the validator checks the order in the fixtures).
- **Redis values are as stored.** Stream entry fields and hash fields are strings, so numbers are decimal strings without leading zeros (`"round": "3"`). JSON stored in Redis (the strokes list) is described as parsed.
- **Python and `$`.** Python's `re` (used by `jsonschema`) lets `$` match before a trailing newline, so `"demo-1\n"` passes `^[a-z0-9-]{1,32}$` in Python but not in ajv. Python consumers reject a trailing `\n` in every string that has a pattern (`room`, `playerId`, `cid`, `color`, decimal strings, `origin`, log `ts`; `fixtures/invalid/boundaries.jsonl` has the case).
- **Client rules (I1, proto 2).**
  - `state` always carries the whole canvas of the player's team; when it does not fit one 16 KB frame it is followed by `stroke` messages: merge by `seq` (`state.seq` is then the last stroke in the state).
  - A `cid` the server has already seen in the round is dropped without an answer. A client knows a stroke was handled from its echo, from the echo of a later stroke of the same connection (one connection's messages are handled in order: an earlier one with no echo was a duplicate or refused), or from the next `state` (replay). It resends its unconfirmed outbox after a reconnect, and empties it when a new round starts (the server forgets the round's cids, so an old stroke would land on the new canvas).
  - The player's own team can change in the lobby (switch, a watcher getting a team at `match_end`): clients follow `players` messages for it, also right after `state`.
  - Close code 4001: a newer connection of the same player took the seat (another tab); do not reconnect, show "open in another tab".
- **Worker rules (I2).** An `ai:snapshots` entry's `seq` is the seq of the team canvas' last change: rasterize the team's strokes with `seq <=` it. `ai:pending:{id}:{team}` holds that `seq`; delete it only while it still holds that value (compare and delete), on every path (answered, stale, empty canvas, dead-lettered).
- **Change only by agreement** (`docs/team-plan.md`): any change here needs the two lanes other than the proposer's to approve. Removing or renaming a field, changing its meaning or adding a required field also bumps I1 `proto`. A change updates the schema, the fixtures and the affected fakes together.
- Keys only lane A reads and writes (`room:{id}:players`, `:seq`, `:cids`, `:owner`, `:beat`, `:conn`, `:token`, `:roster`, `rooms:active`, `rooms:playing`, `stats:rounds_interrupted`, and `room:{id}:state` except its `round` field) stay in the design doc §3; they are not a cross-lane contract.

## Fixture format

One JSON object per line. `ch` says which channel the example is on:

| `ch` | Other fields | Checked against |
|---|---|---|
| `ws` | `dir`: `c2s` \| `s2c`, `msg` | `ws-protocol.schema.json#/$defs/<dir>_<msg.type>` and `clientMessage` / `serverMessage` |
| `pubsub` | `channel`: `room:<id>`, `msg` (the envelope) | `ai-stream.schema.json#/$defs/pubsubEnvelope`, plus `aiGuessEnvelope` when `origin` is a worker or `msg.type` is `ai_guess` |
| `stream` | `key`: `ai:snapshots` \| `ai:dead`, `fields` | `snapshotEntry` / `deadEntry` |
| `redis` | `key`: `room:<id>:strokes:<team>` \| `room:<id>:state` with `field` `round` \| `ai:pending:<id>:<team>` \| `ai:last_ok`, `value` | `strokeListItem` / `stateRound` / `pendingValue` / `lastOkValue` |
| `http` | `key`: `GET /internal/rooms`, `value` | `services.schema.json#/$defs/internalRooms` |
| `log` | `value` | `services.schema.json#/$defs/logLine` |

Invalid lines add `why` and `expect`: `"<ajv keyword> <instancePath> [<property>]"` of an error the line must produce (the property for `required` and `additionalProperties`), so each line fails for its stated reason and not by accident.

Services replay `fixtures/*.jsonl` (not the subfolders) as input in their own contract tests: ajv (Node, `ajv/dist/2020.js`) or `jsonschema` (Python, `Draft202012Validator`), with the three schema files registered by their `$id`.

## Checks

`npm run lint` (`node validate.mjs`, run by `make lint` and CI) compiles the schemas in ajv strict mode, checks every fixture as above (WebSocket examples also fit in one 16 KB frame), requires at least one valid example of every message type, both entry points and every shared shape, checks `metrics.json` and that `services.md` lists the same metric names, and rejects stray files in `fixtures/`. `npm test` proves the validator fails on broken fixtures and schemas, and checks the size caps (256 points, 2000 strokes per canvas, and in `state`, which carries only the player's team canvas) at their boundaries.
