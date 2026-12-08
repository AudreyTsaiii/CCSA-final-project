// Integration tests against a real Redis: they prove the acceptance criteria (P0.5-3).
// They run when REDIS_URL is set (`make dev-deps; eval "$(make -s dev-env)"`) and are
// skipped otherwise (CI has no Redis); REQUIRE_REDIS=1 turns the skip into a failure.
// R3: every key uses a fresh prefix t-<uuid>:, the test refuses to start if that prefix
// already has keys, and deletes only keys under it (and only if it checked it was empty).
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { startFakeAi } from '../src/fake-ai.js';
import { checkGuessEnvelope } from '../src/contract.js';

const url = process.env.REDIS_URL;
if (!url && process.env.REQUIRE_REDIS === '1') throw new Error('REQUIRE_REDIS=1 but REDIS_URL is not set');
const skip = url ? false : 'REDIS_URL not set (run `make dev-deps` and `eval "$(make -s dev-env)"`)';

const prefix = `t-${randomUUID()}:`;
const POD = `t${randomUUID().slice(0, 8)}`; // consumer and connection names unique to this run
const k = (name) => prefix + name;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let redis;
let sub;
let ownsPrefix = false; // set only after checking the prefix was empty

// host:port only: never print credentials from REDIS_URL
const where = () => {
  try {
    const u = new URL(url);
    return `${u.hostname}:${u.port || 6379}`;
  } catch {
    return 'REDIS_URL';
  }
};

async function keysUnderPrefix() {
  const keys = [];
  let cursor = '0';
  do {
    const [next, batch] = await redis.scan(cursor, 'MATCH', `${prefix}*`, 'COUNT', 1000);
    cursor = next;
    keys.push(...batch);
  } while (cursor !== '0');
  return keys;
}

before(async () => {
  if (skip) return;
  const quiet = { maxRetriesPerRequest: 1, lazyConnect: true, retryStrategy: () => null };
  redis = new Redis(url, quiet);
  sub = new Redis(url, quiet);
  redis.on('error', () => {});
  sub.on('error', () => {});
  try {
    await redis.connect();
    await sub.connect();
  } catch (e) {
    throw new Error(`cannot reach Redis at ${where()} (${e.code ?? 'error'}); run \`make dev-deps\``);
  }
  assert.deepEqual(await keysUnderPrefix(), [], `refusing to run: keys already exist under ${prefix}`);
  ownsPrefix = true;
});

after(async () => {
  if (ownsPrefix && redis.status === 'ready') {
    const keys = await keysUnderPrefix();
    if (keys.length) await redis.del(...keys);
  }
  redis?.disconnect();
  sub?.disconnect();
});

// Subscribe to a room's channel. next(ms) resolves with the next envelope or null on
// timeout; received counts everything delivered; close() unsubscribes.
async function listen(room) {
  const channel = k(`room:${room}`);
  const queue = [];
  const waiters = [];
  const box = { received: 0 };
  const onMessage = (ch, text) => {
    if (ch !== channel) return;
    box.received++;
    const w = waiters.shift();
    if (w) w(JSON.parse(text));
    else queue.push(JSON.parse(text));
  };
  sub.on('message', onMessage);
  await sub.subscribe(channel);
  box.next = (timeoutMs) =>
    queue.length
      ? Promise.resolve(queue.shift())
      : new Promise((resolve) => {
          const t = setTimeout(() => {
            waiters.splice(waiters.indexOf(done), 1);
            resolve(null);
          }, timeoutMs);
          const done = (m) => {
            clearTimeout(t);
            resolve(m);
          };
          waiters.push(done);
        });
  box.close = async () => {
    sub.off('message', onMessage);
    await sub.unsubscribe(channel);
  };
  return box;
}

// What lane A's game-server does for a room: state, pending flag, then the stream entry.
// stateRound differs from round to make the entry stale; extra adds fields to the entry.
// proto 2: one entry per snapshot of a team's canvas; the pending key holds its seq (request id).
async function enqueue(room, round, seq, { word = 'cat', stateRound = round, extra = [], team = 'a' } = {}) {
  await redis.hset(k(`room:${room}:state`), 'round', String(stateRound), 'word', word);
  await redis.set(k(`ai:pending:${room}:${team}`), String(seq), 'EX', 5);
  return redis.xadd(k('ai:snapshots'), '*', 'room', room, 'team', team, 'round', String(round), 'seq', String(seq), 'enqueuedAt', String(Date.now()), ...extra);
}

const pendingCount = async () => Number((await redis.xpending(k('ai:snapshots'), 'ai-workers'))[0]);

// Poll until cond() is true or timeoutMs passes; returns the last value of cond().
async function eventually(cond, timeoutMs = 1000) {
  const t0 = Date.now();
  let v = await cond();
  while (!v && Date.now() - t0 < timeoutMs) {
    await sleep(25);
    v = await cond();
  }
  return v;
}

function start(opts) {
  return startFakeAi({ redisUrl: url, keyPrefix: prefix, pod: POD, ...opts });
}

// Run one test body with a room listener (subscribed first, so nothing published right
// after start is missed) and a started fake AI; both cleaned up even if the body fails.
async function withAi(opts, room, body) {
  const l = await listen(room);
  try {
    const ai = start(opts);
    try {
      await ai.ready;
      await body(ai, l);
    } finally {
      await ai.stop();
    }
  } finally {
    await l.close();
  }
}

// Wait until this test's consumer holds exactly n delivered, unacknowledged entries.
const delivered = (n) => eventually(async () => (await pendingCount()) === n, 3000);

test('acceptance: an enqueued snapshot produces a valid ai_guess within 1 s', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r1', async (ai, l) => {
    const t0 = performance.now();
    await enqueue('r1', 1, 7);
    const env = await l.next(1000);
    const ms = performance.now() - t0;
    assert.ok(env, 'no ai_guess within 1 s');
    assert.equal(checkGuessEnvelope(env), null);
    assert.deepEqual([env.msg.round, env.msg.team, env.msg.seq, env.msg.guesses[0].label], [1, 'a', 7, 'cat']);
    assert.ok(ms < 1000, `${ms} ms`);
    // then XACKed and the team's coalescing flag cleared (design §3 steps 4-5)
    assert.ok(await eventually(async () => (await pendingCount()) === 0 && !(await redis.exists(k('ai:pending:r1:a')))));
    console.log(`# enqueue -> ai_guess: ${ms.toFixed(1)} ms`);
  }));

test('team b: the guess goes to team b and only its pending flag is cleared (proto 2)', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r2b', async (ai, l) => {
    await redis.set(k('ai:pending:r2b:a'), '1', 'EX', 5); // team a waits for its own answer
    await enqueue('r2b', 1, 9, { team: 'b' });
    const env = await l.next(1000);
    assert.ok(env, 'no ai_guess');
    assert.equal(checkGuessEnvelope(env), null);
    assert.deepEqual([env.msg.team, env.msg.seq], ['b', 9]);
    assert.ok(await eventually(async () => !(await redis.exists(k('ai:pending:r2b:b')))));
    assert.equal(await redis.exists(k('ai:pending:r2b:a')), 1, "team a's flag must not be touched");
  }));

test('a late answer does not delete the pending key of a newer snapshot (compare and delete)', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r2c', async (ai, l) => {
    await enqueue('r2c', 1, 5);
    await redis.set(k('ai:pending:r2c:a'), '8', 'EX', 5); // meanwhile a newer snapshot (seq 8) holds the key
    const env = await l.next(1000);
    assert.equal(env?.msg.seq, 5);
    await eventually(async () => (await pendingCount()) === 0);
    await sleep(100);
    assert.equal(await redis.get(k('ai:pending:r2c:a')), '8');
  }));

test('an entry with an unknown extra field is still answered (lenient receiver)', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r6', async (ai, l) => {
    await enqueue('r6', 1, 2, { extra: ['traceId', 'abc'] });
    const env = await l.next(1000);
    assert.ok(env, 'not answered');
    assert.equal(env.msg.seq, 2);
  }));

test('heartbeat: ai:last_ok is fresh epoch ms with a 10 s TTL', { skip }, () =>
  withAi({}, 'r0', async () => {
    const v = Number(await redis.get(k('ai:last_ok')));
    assert.ok(Date.now() - v < 1500, `last_ok is ${Date.now() - v} ms old`);
    const ttl = await redis.ttl(k('ai:last_ok'));
    assert.ok(ttl > 8 && ttl <= 10, `ttl ${ttl}`);
  }));

test('a stale snapshot (not the current round) is acknowledged and not answered', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r2', async (ai, l) => {
    await enqueue('r2', 1, 3, { stateRound: 2 }); // the round moved on before the worker read it
    assert.equal(await l.next(800), null);
    assert.equal(ai.stats.stale, 1);
    assert.equal(await pendingCount(), 0);
  }));

test('an entry that breaks the contract is acknowledged, not answered, and does not crash the worker', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r3', async (ai, l) => {
    await redis.xadd(k('ai:snapshots'), '*', 'room', 'R3!', 'round', 'x');
    await enqueue('r3', 1, 1);
    assert.ok(await l.next(1000), 'the next valid entry is still answered');
    assert.equal(ai.stats.invalid, 1);
    assert.ok(await eventually(async () => (await pendingCount()) === 0));
  }));

test('slow mode: the guess comes after AI_DELAY_MS, the heartbeat keeps running', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 1500 }, 'r4', async (ai, l) => {
    await enqueue('r4', 1, 1);
    const t0 = performance.now(); // after XADD returned: the delay starts later
    assert.equal(await l.next(1000), null, 'answered too early');
    assert.ok(await l.next(2000), 'no answer after the delay');
    assert.ok(performance.now() - t0 >= 1400);
    assert.ok(Date.now() - Number(await redis.get(k('ai:last_ok'))) < 1500, 'heartbeat stopped in slow mode');
  }));

test('slow mode: a round change during the delay makes the entry stale', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 800, pCorrect: 1 }, 'r7', async (ai, l) => {
    await enqueue('r7', 1, 1);
    assert.ok(await delivered(1), 'the worker did not pick up the entry'); // now in its delay
    await redis.hset(k('room:r7:state'), 'round', '2');
    assert.equal(await l.next(1500), null, 'a guess for the old round was published');
    assert.equal(ai.stats.stale, 1);
  }));

test('slow mode: switching to ok during a long delay answers at once', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 60_000, pCorrect: 1 }, 'r13', async (ai, l) => {
    await enqueue('r13', 1, 2);
    assert.ok(await eventually(() => ai.stats.delayed === 1, 3000), 'the delay did not start');
    ai.setMode('ok');
    const env = await l.next(1000);
    assert.ok(env, 'still waiting for the old delay');
    assert.equal(env.msg.seq, 2);
  }));

test('slow mode: setting slow again does not cut the delay short', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 1500, pCorrect: 1 }, 'r14', async (ai, l) => {
    const t0 = performance.now(); // the delay starts after this
    await enqueue('r14', 1, 3);
    assert.ok(await eventually(() => ai.stats.delayed === 1, 3000), 'the delay did not start');
    ai.setMode('slow');
    assert.ok(await l.next(3000), 'no answer after the delay');
    assert.ok(performance.now() - t0 >= 1450, `answered after ${performance.now() - t0} ms: the delay was cut short`);
  }));

test('slow mode: a stale entry is skipped at once, not after the delay', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 60_000 }, 'r11', async (ai) => {
    await enqueue('r11', 1, 1, { stateRound: 2 });
    assert.ok(await eventually(() => ai.stats.stale === 1, 1000), 'the stale entry waited for the delay');
  }));

test('slow mode: turning down during the delay publishes nothing; the entry is answered after recovery', { skip }, () =>
  withAi({ mode: 'slow', delayMs: 800, pCorrect: 1 }, 'r8', async (ai, l) => {
    await enqueue('r8', 1, 4);
    assert.ok(await delivered(1), 'the worker did not pick up the entry'); // now in its delay
    ai.setMode('down');
    assert.equal(await l.next(1500), null, 'published while down');
    assert.equal(await pendingCount(), 1);
    ai.setMode('ok');
    const env = await l.next(1500);
    assert.ok(env, 'not answered after recovery');
    assert.equal(env.msg.seq, 4);
  }));

test('acceptance: in down mode ai:last_ok expires and snapshots wait; back to ok they are answered', { skip }, async () => {
  await redis.del(k('ai:last_ok')); // so the heartbeat checked below is this worker's (our own key, R3)
  await withAi({ pCorrect: 1 }, 'r5', async (ai, l) => {
    // the heartbeat exists before going down (so its disappearance means something)
    assert.ok(Date.now() - Number(await redis.get(k('ai:last_ok'))) < 1500, 'no fresh heartbeat before down');
    assert.ok((await redis.ttl(k('ai:last_ok'))) > 8, 'heartbeat TTL is not ~10 s');
    ai.setMode('down');
    const id = await enqueue('r5', 1, 9);
    // ai:last_ok was refreshed at most ~1 s before down, with EX 10: gone within ~11 s
    const t0 = Date.now();
    assert.ok(await eventually(async () => !(await redis.exists(k('ai:last_ok'))), 12_000), 'ai:last_ok did not expire');
    console.log(`# down: ai:last_ok gone ${((Date.now() - t0) / 1000).toFixed(1)} s after switching`);
    assert.equal(l.received, 0, 'a guess was published while down');
    // Waiting: either not delivered yet, or delivered to the read that was already blocked
    // when the mode turned down and left pending (unacknowledged).
    const group = await redis.xinfo('GROUPS', k('ai:snapshots'));
    const lastDelivered = group[0][group[0].indexOf('last-delivered-id') + 1];
    const before = (a, b) => {
      const [am, an] = a.split('-').map(BigInt);
      const [bm, bn] = b.split('-').map(BigInt);
      return am < bm || (am === bm && an < bn);
    };
    assert.ok(before(lastDelivered, id) || (await pendingCount()) === 1, `entry ${id} is neither waiting nor pending`);
    ai.setMode('ok');
    const env = await l.next(1500);
    assert.ok(env, 'the waiting snapshot was not answered after recovery');
    assert.equal(env.msg.seq, 9);
    assert.ok(await redis.exists(k('ai:last_ok')), 'heartbeat did not resume');
    assert.ok(await eventually(async () => (await pendingCount()) === 0));
  });
});

test('Redis losing the stream and group (restart without data): the worker recreates the group', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r9', async (ai, l) => {
    await redis.del(k('ai:snapshots')); // drops the consumer group with it
    // wait until the worker noticed (NOGROUP) and recreated the group
    assert.ok(await eventually(async () => (await redis.exists(k('ai:snapshots'))) === 1, 5000), 'group not recreated');
    await enqueue('r9', 1, 3);
    const env = await l.next(1500);
    assert.ok(env, 'not answered after the group was recreated');
    assert.equal(env.msg.seq, 3);
  }));

test('the reader connection is killed while blocked: the worker reconnects and keeps answering', { skip }, () =>
  withAi({ pCorrect: 1 }, 'r12', async (ai, l) => {
    for (let i = 0; i < 3; i++) {
      await sleep(300); // the reader is now blocked in XREADGROUP ... BLOCK 1000
      const clients = String(await redis.client('LIST')).split('\n');
      const line = clients.find((c) => c.split(' ').includes(`name=${POD}:reader`));
      assert.ok(line, 'reader connection not found');
      await redis.client('KILL', 'ID', line.match(/\bid=(\d+)/)[1]);
      await enqueue('r12', 1, 10 + i);
      const env = await l.next(3000);
      assert.ok(env, `no answer after the reader connection was killed (attempt ${i + 1})`);
      assert.equal(env.msg.seq, 10 + i);
    }
  }));

test('a delivery whose reply was lost is answered after the reader reconnects', { skip }, async () => {
  // Make an entry pending for this worker's consumer without the worker having seen it
  // (what a lost XREADGROUP reply leaves behind): another consumer reads it first, and
  // once the worker is idle on new entries, XCLAIM moves it to the worker's consumer.
  await redis.hset(k('room:r15:state'), 'round', '1', 'word', 'cat');
  await redis.xgroup('CREATE', k('ai:snapshots'), 'ai-workers', '$', 'MKSTREAM').catch(() => {});
  const id = await redis.xadd(k('ai:snapshots'), '*', 'room', 'r15', 'team', 'a', 'round', '1', 'seq', '8', 'enqueuedAt', String(Date.now()));
  await redis.xreadgroup('GROUP', 'ai-workers', `${POD}-other`, 'COUNT', 1, 'STREAMS', k('ai:snapshots'), '>');
  await withAi({ pCorrect: 1 }, 'r15', async (ai, l) => {
    await sleep(300); // own pending scanned (empty), now blocked on new entries
    await redis.xclaim(k('ai:snapshots'), 'ai-workers', POD, 0, id);
    assert.equal(await l.next(1500), null, 'answered without a reconnect (the test setup is wrong)');
    const line = String(await redis.client('LIST')).split('\n').find((c) => c.split(' ').includes(`name=${POD}:reader`));
    assert.ok(line, 'reader connection not found');
    await redis.client('KILL', 'ID', line.match(/\bid=(\d+)/)[1]);
    const env = await l.next(3000);
    assert.ok(env, 'the pending entry was not re-read after the reconnect');
    assert.equal(env.msg.seq, 8);
    assert.ok(await eventually(async () => (await pendingCount()) === 0));
  });
});

test('a read that times out after Redis delivered the entry (no disconnect): the entry is re-read and answered', { skip }, async () => {
  // The real XREADGROUP runs (Redis delivers the entry to this consumer), but the worker
  // gets a timeout error instead of the reply, once, with the connection left open.
  let dropped = 0;
  const redisFactory = (role, options) => {
    const r = new Redis(url, options);
    if (role === 'reader') {
      const real = r.xreadgroup.bind(r);
      r.xreadgroup = async (...args) => {
        const res = await real(...args);
        if (dropped === 0 && args.at(-1) === '>' && res) {
          dropped++;
          throw new Error('Command timed out');
        }
        return res;
      };
    }
    return r;
  };
  await withAi({ pCorrect: 1, redisFactory }, 'r16', async (ai, l) => {
    await enqueue('r16', 1, 6);
    const env = await l.next(3000);
    assert.equal(dropped, 1, 'the reply was not dropped (test setup)');
    assert.ok(env, 'the delivered entry was not re-read after the timed-out read');
    assert.equal(env.msg.seq, 6);
    assert.ok(await eventually(async () => (await pendingCount()) === 0));
  });
});

test('stop() during a slow delay returns quickly and leaves the entry pending', { skip }, async () => {
  const l = await listen('r10');
  const ai = start({ mode: 'slow', delayMs: 60_000 });
  try {
    await ai.ready;
    await enqueue('r10', 1, 1);
    assert.ok(await delivered(1), 'the worker did not pick up the entry'); // now in its delay
    const t0 = performance.now();
    await ai.stop();
    assert.ok(performance.now() - t0 < 2500, `stop took ${performance.now() - t0} ms`);
    assert.equal(l.received, 0);
    assert.equal(await pendingCount(), 1);
  } finally {
    await ai.stop(); // a second stop() is harmless; this one covers a failed assertion
    await l.close();
  }
  // the next run with the same pod name re-reads it (own pending, ID 0)
  await withAi({ pCorrect: 1 }, 'r10', async (ai2, l2) => {
    const env = await l2.next(1500);
    assert.ok(env, 'the pending entry was not re-read');
    assert.equal(env.msg.seq, 1);
  });
});

test('stop() right after start (before ready) leaves no timer or connection behind', { skip }, async () => {
  const ai = start({});
  await ai.stop();
  // if a heartbeat timer were left running, node --test would never finish this file
  assert.equal(ai.stats.processed, 0);
});
