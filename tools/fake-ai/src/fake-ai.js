// Fake AI worker (P0.5-3): the worker side of I2 (docs/phase-0.5-design.md §3) without a
// model. For game-server development (P1-2, P2-5a) until the real worker (P1-3) exists.
//
//   ok    answer each snapshot at once
//   slow  wait delayMs before publishing; the heartbeat keeps running
//   down  stop the heartbeat AND stop reading, like a dead worker: ai:last_ok expires
//         after 10 s, entries wait in the stream, ai:pending expires by itself (EX 5)
//
// keyPrefix is prepended to every key and Pub/Sub channel (tests use a unique prefix, R3);
// it is empty in normal use, so the names are exactly the contract's.
import Redis from 'ioredis';
import { makeGuesses } from './guess.js';
import { checkGuessEnvelope, checkSnapshotEntry } from './contract.js';

const ENTRY_FIELDS = ['room', 'team', 'round', 'seq', 'enqueuedAt']; // proto 2: one entry per snapshot of a team's canvas
// DEL ai:pending only while it holds the entry's seq (compare and delete)
const DEL_IF_MINE = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0`;
export const MODES = ['ok', 'slow', 'down'];
export const MAX_DELAY_MS = 600_000; // well below Node's timer limit (2^31-1 ms)
const GROUP = 'ai-workers';
const HEARTBEAT_MS = 1000; // design §3: every second, also when idle
const HEARTBEAT_TTL_S = 10; // design §3: SET ai:last_ok <ms> EX 10
const RETRY_PENDING_MS = 2000; // re-read own pending entries this long after a failure
const STOP_DEADLINE_MS = 3000; // stop() never takes longer (well under the 25 s shutdown budget)
const BLOCK_MS = 1000; // XREADGROUP BLOCK
const COMMAND_TIMEOUT_MS = BLOCK_MS + 2000; // any reply, including a blocked read, within this
const POD = /^[A-Za-z0-9._-]+$/;

// Lenient receiver (contracts/README.md): take only the contract's fields of a stream
// entry, check them, and convert round/seq. Returns { entry } or { error }.
export function readEntry(flat) {
  const raw = {};
  for (let i = 0; i + 1 < flat.length; i += 2) raw[flat[i]] = flat[i + 1];
  const fields = Object.fromEntries(ENTRY_FIELDS.filter((f) => f in raw).map((f) => [f, raw[f]]));
  const bad = checkSnapshotEntry(fields);
  if (bad) return { error: bad };
  const round = Number(fields.round);
  const seq = Number(fields.seq);
  if (!Number.isSafeInteger(round) || !Number.isSafeInteger(seq)) return { error: 'round/seq too large' };
  return { entry: { ...fields, roundNumber: round, seqNumber: seq } };
}

export function startFakeAi({
  redisUrl,
  keyPrefix = '',
  mode = 'ok',
  pCorrect = 0.3,
  delayMs = 2000,
  pod = `fake-ai-${process.pid}`,
  rng = Math.random,
  log = () => {},
  // For tests only: build the two connections (role "reader" or "cmd").
  redisFactory = (role, options) => new Redis(redisUrl, options),
} = {}) {
  if (!redisUrl) throw new Error('redisUrl is required');
  if (!MODES.includes(mode)) throw new Error(`mode must be one of ${MODES.join(', ')}`);
  if (typeof pCorrect !== 'number' || !Number.isFinite(pCorrect) || pCorrect < 0 || pCorrect > 1) {
    throw new Error('pCorrect must be a number between 0 and 1');
  }
  if (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > MAX_DELAY_MS) {
    throw new Error(`delayMs must be an integer between 0 and ${MAX_DELAY_MS}`);
  }
  if (!POD.test(pod)) throw new Error(`pod must match ${POD}`);

  const k = (name) => keyPrefix + name;
  const STREAM = k('ai:snapshots');
  const origin = `ai-inference/${pod}`;
  // Two connections: XREADGROUP BLOCK holds one, so the heartbeat must not wait behind it.
  // Commands fail fast instead of being queued or resent across a reconnect: a command in
  // flight when the connection drops is rejected (maxRetriesPerRequest 0), nothing is queued
  // while disconnected, and every reply has a deadline. Without this a blocked XREADGROUP
  // could stay unresolved forever after a quick reconnect (seen with CLIENT KILL). The
  // loop then re-reads its own pending entries (ID 0), so a reply lost in the disconnect is
  // not skipped, and the worker itself decides whether to retry a write.
  const failFast = { lazyConnect: true, maxRetriesPerRequest: 0, enableOfflineQueue: false, autoResendUnfulfilledCommands: false, commandTimeout: COMMAND_TIMEOUT_MS };
  // Not blockingTimeout: in ioredis 6 it resolves a timed-out blocking read with null (looks like
  // "no new entries", so no rescan); commandTimeout rejects it, which triggers the rescan.
  const reader = redisFactory('reader', { ...failFast, connectionName: `${pod}:reader` });
  const cmd = redisFactory('cmd', { ...failFast, connectionName: `${pod}:cmd` });

  // Log a repeating error once until it changes or things recover (no log flood while
  // Redis is down: ioredis reconnects on its own).
  const lastError = {};
  function logOnce(key, msg, e) {
    if (lastError[key] === e.message) return;
    lastError[key] = e.message;
    log('warn', msg, { error: e.message });
  }
  const recovered = (key, msg) => {
    if (lastError[key]) log('info', msg);
    delete lastError[key];
  };
  for (const [name, conn] of [['reader', reader], ['cmd', cmd]]) {
    conn.on('error', (e) => logOnce(`conn-${name}`, `redis connection error (${name})`, e));
    conn.on('ready', () => recovered(`conn-${name}`, `redis connection ready (${name})`));
  }
  reader.on('ready', () => {
    rescan(); // after every (re)connect: own pending entries first
  });

  let current = mode;
  let running = true;
  let heartbeat;
  let groupOk = false; // false until the consumer group is known to exist
  // The heartbeat runs only while reading works: a worker that cannot consume must not
  // look available, whatever the reason (NOGROUP, lost reader connection, ...).
  let readOk = true;
  // Entries delivered to this consumer but not acknowledged are re-read with ID 0: at
  // start (left by an earlier run with the same pod), after down, after a failure.
  let ownPending = true;
  let pendingFrom = '0'; // cursor while scanning own pending entries
  let retryPendingAt = 0;
  // Each rescan gets a new generation; only a read issued by the current scan may move the
  // cursor or end the scan (a '>' read in flight when setMode rescans must not cancel it).
  let scanGen = 0;
  function rescan() {
    ownPending = true;
    pendingFrom = '0';
    scanGen++;
  }
  const stats = { processed: 0, published: 0, stale: 0, invalid: 0, delayed: 0 };

  // A delay that stop() can cut short.
  let wake = () => {};
  const sleep = (ms) =>
    !running
      ? Promise.resolve()
      : new Promise((resolve) => {
      const t = setTimeout(done, ms);
      function done() {
        clearTimeout(t);
        wake = () => {};
        resolve();
      }
      wake = done;
    });

  async function ensureGroup() {
    try {
      await cmd.xgroup('CREATE', STREAM, GROUP, '$', 'MKSTREAM');
      log('info', 'consumer group created', { stream: STREAM, group: GROUP });
    } catch (e) {
      if (!String(e.message).includes('BUSYGROUP')) throw e;
    }
    groupOk = true;
  }

  async function beat() {
    // No heartbeat while down, or while the group is missing: a worker that cannot
    // consume must not look available (the circuit should open).
    if (current === 'down' || !running || !groupOk || !readOk) return;
    try {
      await cmd.set(k('ai:last_ok'), String(Date.now()), 'EX', HEARTBEAT_TTL_S);
      recovered('beat', 'heartbeat recovered');
    } catch (e) {
      logOnce('beat', 'heartbeat failed', e);
    }
  }

  // Returns false when the entry must stay pending (re-read later), true when it is done.
  async function handle(id, flat) {
    const { entry: fields, error } = readEntry(flat);
    if (error) {
      // Never crash on input: acknowledge it so it is not redelivered forever.
      stats.invalid++;
      log('error', 'invalid snapshot entry, acknowledged and skipped', { id, error });
      await cmd.xack(STREAM, GROUP, id);
      return true;
    }
    const round = fields.roundNumber;
    const seq = fields.seqNumber;
    const room = fields.room;
    const team = fields.team; // the guess goes back to that team's canvas (I2, proto 2)
    const stateKey = k(`room:${room}:state`);
    // A dead or stopping worker publishes nothing: after every await, leave the entry
    // pending if the mode turned down or stop() was called.
    const gone = () => current === 'down' || !running;
    let [roomRound, word] = await cmd.hmget(stateKey, 'round', 'word');
    if (gone()) return false;
    if (current === 'slow' && roomRound === fields.round) {
      // only a current entry is delayed; a stale one is skipped at once (below)
      stats.delayed++; // (tests use it to know the delay has started)
      await sleep(delayMs);
      if (gone()) return false;
      [roomRound, word] = await cmd.hmget(stateKey, 'round', 'word'); // the round may have moved on
      if (gone()) return false;
    }
    if (roomRound !== fields.round) {
      // design §3 step 2: not the room's current round (or no state) -> XACK and skip.
      // ai:pending is not deleted here (§3 says XACK only; it expires by itself, EX 5).
      stats.stale++;
      log('info', 'stale snapshot skipped', { room, id, entryRound: fields.round, roomRound });
      await cmd.xack(STREAM, GROUP, id);
      return true;
    }
    const envelope = { origin, msg: { type: 'ai_guess', round, team, seq, guesses: makeGuesses({ word, pCorrect, rng }) } };
    const wrong = checkGuessEnvelope(envelope);
    if (wrong) {
      log('error', 'built an ai_guess that breaks the contract; not published', { room, id, error: wrong });
    } else {
      // design §3 steps 4-5: PUBLISH, XACK, then DEL ai:pending:{id}:{team}
      await cmd.publish(k(`room:${room}`), JSON.stringify(envelope));
      stats.published++;
    }
    await cmd.xack(STREAM, GROUP, id);
    // only while the key still holds this entry's seq (the request id): a late answer never
    // deletes the key of a newer snapshot (contracts pendingValue)
    await cmd.eval(DEL_IF_MINE, 1, k(`ai:pending:${room}:${team}`), fields.seq);
    stats.processed++;
    return true;
  }

  async function loop() {
    while (running) {
      if (current === 'down') {
        await sleep(200);
        continue;
      }
      if (!ownPending && retryPendingAt && Date.now() >= retryPendingAt) {
        rescan();
        retryPendingAt = 0;
      }
      // This read belongs to a pending scan (gen) or reads new entries ('>').
      const scanning = ownPending;
      const gen = scanGen;
      const from = scanning ? pendingFrom : '>';
      let res;
      try {
        if (!groupOk) await ensureGroup();
        res = await reader.xreadgroup('GROUP', GROUP, pod, 'COUNT', 1, ...(scanning ? [] : ['BLOCK', BLOCK_MS]), 'STREAMS', STREAM, from);
        recovered('read', 'reading recovered');
        if (!readOk) {
          readOk = true;
          beat();
        }
      } catch (e) {
        if (!running) break;
        readOk = false; // no heartbeat until a read succeeds again
        // Any failed read (timeout, dropped connection, ...) may have been delivered by Redis
        // with the reply lost: re-read own pending entries before new ones.
        rescan();
        if (String(e.message).includes('NOGROUP')) {
          // Redis lost the group (restart without data, dev-deps-down): recreate it (I2).
          groupOk = false;
        }
        logOnce('read', 'XREADGROUP failed', e);
        await sleep(500);
        continue;
      }
      const entries = res?.[0]?.[1] ?? [];
      const sameScan = scanning && gen === scanGen; // no rescan started while reading
      if (sameScan && entries.length === 0) {
        ownPending = false; // own backlog scanned to the end
        pendingFrom = '0';
      }
      for (const [id, flat] of entries) {
        // Walk own pending entries with a cursor: an entry that keeps failing does not
        // block the ones after it; failed ones are retried on the next scan.
        if (sameScan && gen === scanGen) pendingFrom = id;
        if (current === 'down' || !running) {
          // Read while turning down (XREADGROUP was already blocked): a dead worker would
          // not answer it. It stays pending and is re-read after recovery (setMode rescans).
          continue;
        }
        try {
          if (flat === null) {
            await cmd.xack(STREAM, GROUP, id); // trimmed (MAXLEN) while pending: nothing to answer
          } else if (!(await handle(id, flat))) {
            rescan(); // left pending (down / stop during handling): re-read it later, whatever the scan state
          }
        } catch (e) {
          // Left unacknowledged; retried after a pause (the real worker uses XAUTOCLAIM, P2-5b).
          log('error', 'processing failed, entry left pending', { id, error: e.message });
          // keep the earliest retry time, so a repeatedly failing entry cannot postpone it
          if (!retryPendingAt) retryPendingAt = Date.now() + RETRY_PENDING_MS;
        }
      }
    }
  }

  let loopDone = Promise.resolve();
  const ready = (async () => {
    try {
      await reader.connect();
      await cmd.connect();
      await ensureGroup();
    } catch (e) {
      running = false;
      reader.disconnect();
      cmd.disconnect();
      throw e;
    }
    if (!running) return; // stop() was called while starting
    await beat();
    if (!running) return; // ... or during the first heartbeat
    heartbeat = setInterval(beat, HEARTBEAT_MS);
    loopDone = loop().catch((e) => log('error', 'read loop ended', { error: e.message }));
    log('info', 'fake AI started', { mode: current, pCorrect, delayMs, origin });
  })();

  return {
    ready,
    stats,
    get mode() {
      return current;
    },
    setMode(m) {
      if (!MODES.includes(m)) throw new Error(`mode must be one of ${MODES.join(', ')}`);
      if (m === current) return; // setting the same mode again changes nothing
      log('info', 'mode changed', { from: current, to: m });
      current = m;
      wake(); // cut a slow delay short: the entry is then handled under the new mode
      if (m !== 'down') {
        rescan();
        beat();
      }
    },
    // Stop reading and heartbeating. An entry being processed is finished, except that a
    // slow-mode delay is cut short and that entry is left pending (re-read on next start).
    // Bounded: if Redis hangs (connected but not answering), the connections are dropped
    // after STOP_DEADLINE_MS in total.
    async stop() {
      running = false;
      wake();
      const deadline = Date.now() + STOP_DEADLINE_MS;
      const within = (p) => Promise.race([p, new Promise((r) => setTimeout(r, Math.max(0, deadline - Date.now())).unref())]);
      await within(ready.catch(() => {}));
      clearInterval(heartbeat);
      wake();
      reader.disconnect(); // interrupts a blocked XREADGROUP
      await within(loopDone);
      const quit = await within(cmd.quit().then(() => true, () => false));
      if (quit !== true) cmd.disconnect();
    },
  };
}
