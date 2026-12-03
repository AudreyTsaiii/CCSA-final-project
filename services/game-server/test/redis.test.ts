// Integration tests against real Redis (and PostgreSQL for the scores test). They run when
// REDIS_URL is set (`make dev-deps; eval "$(make -s dev-env)"`) and are skipped otherwise (CI
// has no Redis); REQUIRE_REDIS=1 turns the skip into a failure.
// R3: every Redis key and channel is under a fresh prefix t-<uuid>: (the test refuses to run if
// it has keys and deletes only its own); the PostgreSQL test uses its own fresh schema.
import { test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { Redis } from 'ioredis';
import { WebSocket } from 'ws';
import pg from 'pg';
import { startServer } from '../src/main.ts';
import { checkServer, checkShared, MAX_FRAME_BYTES } from '../src/contract.ts';
import type { Config } from '../src/config.ts';
import type { Log } from '../src/logger.ts';

const url = process.env.REDIS_URL;
if (!url && process.env.REQUIRE_REDIS === '1') throw new Error('REQUIRE_REDIS=1 but REDIS_URL is not set');
const skip = url ? false : 'REDIS_URL not set (run `make dev-deps` and `eval "$(make -s dev-env)"`)';

const prefix = `t-${randomUUID()}:`;
const POD = `t${randomUUID().slice(0, 8)}`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
// The wall clock can jump (WSL corrects it by ~1 s every ~30 s). Durations in the P2-5a tests use
// the monotonic clock; waits for a server deadline (wall clock, stored in Redis) poll the wall
// clock, and bounds on frozen times allow for one jump.
const mono = () => performance.now();
async function untilWall(t: number) {
  while (Date.now() < t) await sleep(Math.min(50, Math.max(1, t - Date.now())));
}
let redis: Redis;
let ownsPrefix = false;
const serverErrors: string[] = [];
const serverTrace: string[] = []; // the server's recent log lines, shown by some failure messages
const quietLog: Log = (level, msg, fields) => {
  if (level === 'error') serverErrors.push(`${msg} ${JSON.stringify(fields ?? {})}`);
  serverTrace.push(`${Date.now() % 100_000} ${level} ${msg}`);
  if (serverTrace.length > 30) serverTrace.shift();
};

async function keysUnderPrefix() {
  const keys: string[] = [];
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
  redis = new Redis(url!, { lazyConnect: true, maxRetriesPerRequest: 1, retryStrategy: () => null });
  redis.on('error', () => {});
  try {
    await redis.connect();
  } catch (e) {
    const u = new URL(url!);
    throw new Error(`cannot reach Redis at ${u.hostname}:${u.port || 6379} (${(e as { code?: string }).code ?? 'error'}); run \`make dev-deps\``);
  }
  assert.deepEqual(await keysUnderPrefix(), [], `refusing to run: keys already exist under ${prefix}`);
  ownsPrefix = true;
  // A worker heartbeat (I2 ai:last_ok) for the tests that are not about the AI circuit: without
  // one every room timer would be paused (P2-5a). The circuit tests switch it off.
  const beat = () => {
    if (heartbeat.on) redis.set(`${prefix}ai:last_ok`, String(Date.now()), 'EX', 10).catch((e: Error) => heartbeat.errors.push(e.message));
  };
  beat();
  heartbeat.timer = setInterval(beat, 500);
});
const heartbeat: { on: boolean; timer?: NodeJS.Timeout; errors: string[] } = { on: true, errors: [] };
// Waits until a fake AI wrote its first heartbeat (the test heartbeat must be off).
async function waitForFakeBeat() {
  for (let i = 0; !(await redis.get(`${prefix}ai:last_ok`)); i++) {
    if (i > 60) throw new Error('the fake AI wrote no heartbeat');
    await sleep(50);
  }
}
// Switch the test heartbeat off and remove the key (the AI is gone at once), or back on.
async function setHeartbeat(on: boolean) {
  heartbeat.on = on;
  if (on) await redis.set(`${prefix}ai:last_ok`, String(Date.now()), 'EX', 10);
  else await redis.del(`${prefix}ai:last_ok`);
}

after(async () => {
  clearInterval(heartbeat.timer);
  if (ownsPrefix && redis.status === 'ready') {
    const keys = await keysUnderPrefix();
    if (keys.length) await redis.del(...keys);
  }
  redis?.disconnect();
  assert.deepEqual(serverErrors, [], 'the server logged errors');
  assert.deepEqual(heartbeat.errors, [], 'the test heartbeat (ai:last_ok) could not be written');
});

function config(over: Partial<Config> = {}): Config {
  return {
    port: 0,
    redisUrl: url!,
    pgEnabled: false,
    pgConfigured: false,
    snapshotIntervalMs: 200,
    pod: POD,
    component: 'game-server',
    version: 'test',
    logLevel: 'error',
    keyPrefix: prefix,
    roundMs: 60_000,
    breakMs: 5000,
    strokeCap: 2000,
    ...over,
  };
}

async function withServer(over: Partial<Config>, body: (srv: Awaited<ReturnType<typeof startServer>>) => Promise<void>) {
  const srv = await startServer(config(over), quietLog);
  try {
    await srv.initialized;
    await body(srv);
  } finally {
    await srv.stop();
  }
}

// Every client of a test is checked after it: each frame <= 16 KB and valid per contracts/.
const clients: { problems: string[] }[] = [];
afterEach(() => {
  const problems = clients.flatMap((c) => c.problems);
  clients.length = 0;
  assert.deepEqual(problems, [], 'a client received a frame that breaks the contract');
});

type Msg = { type: string; [k: string]: unknown };
// A test client: answers ping with pong (unless silent), records every frame.
async function client(port: number, opts: { silent?: boolean } = {}) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
  const got: Msg[] = [];
  const problems: string[] = [];
  let closed: { code: number; reason: string } | null = null;
  ws.on('message', (data: Buffer) => {
    if (data.length > MAX_FRAME_BYTES) problems.push(`frame of ${data.length} bytes`);
    const m = JSON.parse(data.toString()) as Msg;
    const bad = checkServer(m);
    if (bad) problems.push(`${m.type}: ${bad}`);
    got.push(m);
    if (m.type === 'ping' && !opts.silent && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type: 'pong', t: m.t }));
  });
  ws.on('close', (code: number, reason: Buffer) => {
    closed = { code, reason: reason.toString() };
  });
  await new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', reject);
  });
  const c = {
    ws,
    got,
    problems,
    closed: () => closed,
    send: (m: object) => ws.send(JSON.stringify(m)),
    async waitFor(pred: (m: Msg) => boolean, ms = 2000, from = 0): Promise<Msg> {
      const t0 = Date.now();
      for (;;) {
        const m = got.slice(from).find(pred);
        if (m) return m;
        if (Date.now() - t0 > ms) throw new Error(`timed out; got ${got.map((x) => x.type).join(',')}`);
        await sleep(10);
      }
    },
    async join(room: string, playerId: string, name: string, lastSeq?: number) {
      const n = got.length;
      c.send({ type: 'join', proto: 2, room, name, playerId, ...(lastSeq !== undefined ? { lastSeq } : {}) });
      return c.waitFor((m) => m.type === 'state' || m.type === 'error', 3000, n);
    },
    close: () => ws.close(),
  };
  clients.push(c);
  return c;
}

// Records every Pub/Sub envelope published under this run's prefix.
async function watchEnvelopes() {
  const sub = new Redis(url!, { lazyConnect: true, maxRetriesPerRequest: 1, retryStrategy: () => null });
  sub.on('error', () => {});
  const seen: unknown[] = [];
  try {
    await sub.connect();
    sub.on('pmessage', (_p: string, _ch: string, text: string) => seen.push(JSON.parse(text)));
    await sub.psubscribe(`${prefix}room:*`);
  } catch (e) {
    sub.disconnect();
    throw e;
  }
  return { seen, close: () => sub.disconnect() };
}

const pid = () => randomUUID();
const stroke = (playerId: string, n: number, points: [number, number][] = [[0.1, 0.2], [0.3, 0.4]]) => ({ type: 'stroke', cid: `${playerId}:${n}`, points, color: '#000000', width: 3 });

// Team mode: players 1 and 3 of a room are team a, player 2 is team b (T1); the first player of a
// team that has nobody drawing gets a relay of one (the mock's convenience), so they may draw.
test('acceptance (team mode): strokes go to the drawer\'s team only; seq is shared', { skip }, () =>
  withServer({}, async (srv) => {
    const a1 = await client(srv.port);
    const b1 = await client(srv.port);
    const a2 = await client(srv.port);
    const pa1 = pid();
    const pb1 = pid();
    const pa2 = pid();
    const s1 = await a1.join('two', pa1, 'Alice');
    assert.equal(s1.type, 'state');
    assert.deepEqual([s1.round, s1.matchRound, s1.matchRounds, s1.phase, (s1.strokes as unknown[]).length, s1.you], [1, 1, 5, 'drawing', 0, { playerId: pa1, team: 'a' }]);
    assert.deepEqual([(s1.turn as { drawer: string }).drawer, (s1.turn as { order: string[] }).order], [pa1, [pa1]]);
    assert.deepEqual([s1.teamScores, s1.pendingSubmit], [{ a: 0, b: 0 }, null]);
    const s2 = await b1.join('two', pb1, 'Bob');
    assert.deepEqual(s2.you, { playerId: pb1, team: 'b' });
    assert.equal((s2.turn as { drawer: string }).drawer, pb1); // team b had nobody drawing
    const s3 = await a2.join('two', pa2, 'Carol');
    assert.deepEqual([s3.you, s3.turn], [{ playerId: pa2, team: 'a' }, null]); // T7: not in this round's order
    // the joiner's own relay is in its state: no extra turn message (the other team's turn is hidden)
    await sleep(200);
    assert.deepEqual(a1.got.filter((m) => m.type === 'turn'), [], 'a1 got a turn message besides its state');
    assert.deepEqual(b1.got.filter((m) => m.type === 'turn'), [], 'b1 got a turn message besides its state');
    a1.send(stroke(pa1, 1));
    const g1 = await a1.waitFor((m) => m.type === 'stroke');
    const g3 = await a2.waitFor((m) => m.type === 'stroke');
    assert.deepEqual([g1.seq, g1.by, g1.cid, g1.team], [g3.seq, pa1, `${pa1}:1`, 'a']);
    b1.send(stroke(pb1, 1));
    const gb = await b1.waitFor((m) => m.type === 'stroke');
    assert.deepEqual([gb.team, gb.seq], ['b', (g1.seq as number) + 1]); // one seq per room
    await sleep(300);
    assert.deepEqual(b1.got.filter((m) => m.type === 'stroke' && m.team === 'a'), [], 'team b saw team a\'s canvas');
    assert.deepEqual([...a1.got, ...a2.got].filter((m) => m.type === 'stroke' && m.team === 'b'), [], 'team a saw team b\'s canvas');
    const players = await a1.waitFor((m) => m.type === 'players' && (m.players as unknown[]).length === 3);
    const list = players.players as { playerId: string; team: string; connected: boolean }[];
    assert.ok(list.every((p) => p.connected));
    assert.deepEqual(Object.fromEntries(list.map((p) => [p.playerId, p.team])), { [pa1]: 'a', [pb1]: 'b', [pa2]: 'a' });
    // a reconnect replays only the own team's canvas
    const again = await client(srv.port);
    const s4 = await again.join('two', pa2, 'Carol', 0);
    assert.deepEqual((s4.strokes as { team: string }[]).map((s) => s.team), ['a']);
    for (const c of [a1, b1, again]) c.close();
  }));
const seatsIn = (room: string) => redis.zcard(`${prefix}room:${room}:conn`);
async function untilSeats(room: string, n: number) {
  for (let i = 0; (await seatsIn(room)) !== n; i++) {
    if (i > 60) throw new Error(`room ${room} did not reach ${n} seats`);
    await sleep(50);
  }
}

test('team mode: clear, ai_guess, submitted and turn reach only their team; a repeated ai_guess is sent once', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const b = await client(srv.port);
    const pa = pid();
    const pb = pid();
    await a.join('hide', pa, 'A');
    await b.join('hide', pb, 'B');
    a.send({ type: 'clear', cid: `${pa}:1` });
    await a.waitFor((m) => m.type === 'clear' && m.team === 'a');
    const ch = `${prefix}room:hide`;
    const guesses = [{ label: 'x', confidence: 0.5 }, { label: 'y', confidence: 0.3 }, { label: 'z', confidence: 0.1 }];
    const pub = (origin: string, msg: object) => redis.publish(ch, JSON.stringify({ origin, msg }));
    for (const team of ['a', 'b'] as const) {
      const drawer = team === 'a' ? pa : pb;
      await pub('ai-inference/w1', { type: 'ai_guess', round: 1, team, seq: 100, guesses });
      await pub('ai-inference/w1', { type: 'ai_guess', round: 1, team, seq: 100, guesses }); // the same answer again
      await pub('game-server/other', { type: 'submitted', round: 1, team, seq: 101, cid: `${drawer}:9`, by: drawer });
      await pub('game-server/other', { type: 'turn', round: 1, team, order: [drawer], index: 0, drawer, cause: 'pass', durationMs: 1000, leftMs: 1000 });
    }
    await a.waitFor((m) => m.type === 'turn' && m.cause === 'pass');
    await b.waitFor((m) => m.type === 'turn' && m.cause === 'pass');
    await sleep(200);
    for (const [c, team] of [[a, 'a'], [b, 'b']] as const) {
      const got = c.got.filter((m) => ['clear', 'ai_guess', 'submitted', 'turn'].includes(m.type));
      assert.ok(got.every((m) => m.team === team), `${team} got another team's message: ${JSON.stringify(got)}`);
      assert.equal(got.filter((m) => m.type === 'ai_guess').length, 1, `${team}: the repeated ai_guess must be sent once`);
      assert.equal(got.filter((m) => m.type === 'submitted').length, 1);
    }
    assert.equal(b.got.filter((m) => m.type === 'clear').length, 0);
    a.close();
    b.close();
  }));

test('team mode joins: a reconnect keeps its team (T1), a full known team gives room_full, an empty room past its deadline starts a fresh round', { skip }, () =>
  withServer({ roundMs: 1500, breakMs: 300 }, async (srv) => {
    // six players: a b a b a b
    const ids = Array.from({ length: 6 }, () => pid());
    const cs = [];
    for (const [i, id] of ids.entries()) {
      const c = await client(srv.port);
      const s = await c.join('teams', id, `P${i}`);
      assert.equal((s.you as { team: string }).team, i % 2 === 0 ? 'a' : 'b', `player ${i}`);
      cs.push(c);
    }
    // two of team a leave: a has 1, b has 3; a b player who reconnects stays in b
    cs[0]!.close();
    cs[2]!.close();
    cs[5]!.close();
    await untilSeats('teams', 3);
    const back = await client(srv.port);
    assert.equal(((await back.join('teams', ids[5]!, 'P5')).you as { team: string }).team, 'b');
    // fill team a to 4 (a new player goes to the smaller team), then the first player of a comes back: full
    const fill: Awaited<ReturnType<typeof client>>[] = [];
    for (let i = 0; i < 3; i++) {
      const c = await client(srv.port);
      assert.equal(((await c.join('teams', pid(), `N${i}`)).you as { team: string }).team, 'a');
      fill.push(c);
    }
    const again = await client(srv.port);
    const r = await again.join('teams', ids[0]!, 'P0');
    assert.deepEqual([r.type, r.code], ['error', 'room_full']); // team a is full, b has room: never switched
    for (const c of [cs[1]!, cs[3]!, cs[4]!, back, ...fill, again]) c.close();
    await untilSeats('teams', 0);
    // nobody drives the timer now; past the deadline the next joiner gets a fresh round
    const [r0, deadline] = await redis.hmget(`${prefix}room:teams:state`, 'round', 'deadlineMs');
    await untilWall(Number(deadline) + 100);
    const late = await client(srv.port);
    const s = await late.join('teams', pid(), 'Late');
    assert.deepEqual([s.round, s.phase, (s.strokes as unknown[]).length], [Number(r0) + 1, 'drawing', 0]);
    assert.equal((s.turn as { order: string[] }).order.length, 1); // its own relay of one
    late.close();
  }));
test('what the server writes to Redis matches I2: envelopes, strokes list items', { skip }, () =>
  withServer({}, async (srv) => {
    const watch = await watchEnvelopes();
    try {
      const a = await client(srv.port);
      const pa = pid();
      await a.join('i2', pa, 'A');
      a.send(stroke(pa, 1));
      a.send({ type: 'chat', text: 'hello' });
      a.send({ type: 'clear', cid: `${pa}:2` });
      a.send(stroke(pa, 3));
      await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:3`);
      await a.waitFor((m) => m.type === 'chat');
      const items = await redis.lrange(`${prefix}room:i2:strokes:a`, 0, -1);
      assert.equal(items.length, 1);
      for (const it of items) assert.equal(checkShared('strokeListItem', JSON.parse(it)), null);
      await sleep(100);
      assert.ok(watch.seen.length >= 5, `${watch.seen.length} envelopes`);
      for (const env of watch.seen) assert.equal(checkShared('pubsubEnvelope', env), null, JSON.stringify(env));
      a.close();
    } finally {
      watch.close();
    }
  }));

test('chat is broadcast with the sender; more than 2 chat messages per second are rate_limited', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const b = await client(srv.port);
    const pa = pid();
    await a.join('chat', pa, 'Alice');
    await b.join('chat', pid(), 'Bob');
    a.send({ type: 'chat', text: 'one' });
    a.send({ type: 'chat', text: 'two' });
    a.send({ type: 'chat', text: 'three' });
    const got = await b.waitFor((m) => m.type === 'chat' && m.text === 'two');
    assert.deepEqual([got.by, got.name], [pa, 'Alice']);
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'rate_limited');
    await sleep(200);
    assert.equal(b.got.filter((m) => m.type === 'chat').length, 2);
    a.close();
    b.close();
  }));

test('two players joining a new room at the same moment: one per team, each draws and sees only its canvas', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const b = await client(srv.port);
    const pa = pid();
    const pb = pid();
    const [sa, sb] = await Promise.all([a.join('race', pa, 'A'), b.join('race', pb, 'B')]);
    const ta = (sa.you as { team: string }).team;
    const tb = (sb.you as { team: string }).team;
    assert.deepEqual([ta, tb].sort(), ['a', 'b']);
    a.send(stroke(pa, 1));
    b.send(stroke(pb, 1));
    for (const [c, team] of [[a, ta], [b, tb]] as const) await c.waitFor((m) => m.type === 'stroke' && m.team === team, 2000);
    await sleep(300);
    for (const [c, team] of [[a, ta], [b, tb]] as const) assert.deepEqual(c.got.filter((m) => m.type === 'stroke').map((m) => m.team), [team]);
    a.close();
    b.close();
  }));

test('Pub/Sub input: guesses only from workers and only for the current round; junk is ignored', { skip: skip || 'team mode: rewritten in stage 4 (submit, judge, round end)' }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    const st = await a.join('pub', pa, 'A');
    a.send(stroke(pa, 1)); // seq 1: the guesses below saw it
    await a.waitFor((m) => m.type === 'stroke');
    const ch = `${prefix}room:pub`;
    const guess = (round: number) => ({ type: 'ai_guess', round, seq: 1, guesses: [{ label: st.word, confidence: 0.9 }, { label: 'x', confidence: 0.05 }, { label: 'y', confidence: 0.01 }] });
    await redis.publish(ch, 'null');
    await redis.publish(ch, '[1,2]');
    await redis.publish(ch, JSON.stringify({ origin: 'game-server/someone', msg: guess(1) })); // not a worker
    await redis.publish(ch, JSON.stringify({ origin: 'ai-inference/w1', msg: guess(99) })); // another round
    await redis.publish(ch, JSON.stringify({ origin: 'ai-inference/w1', msg: { type: 'chat', by: pid(), name: 'x', text: 'x', ts: 1 } })); // a worker chatting (valid message, wrong origin)
    await redis.publish(ch, JSON.stringify({ origin: 'nope', msg: { type: 'ai_status', available: true } })); // bad origin
    await sleep(600);
    assert.deepEqual(a.got.filter((m) => ['ai_guess', 'round_end', 'chat', 'ai_status'].includes(m.type)), []);
    await redis.publish(ch, JSON.stringify({ origin: 'ai-inference/w1', msg: { ...guess(1), model: 'v2' } })); // valid, extra field
    const g = await a.waitFor((m) => m.type === 'ai_guess', 2000);
    assert.equal('model' in g, false);
    const end = await a.waitFor((m) => m.type === 'round_end', 2000);
    assert.equal(end.reason, 'guessed');
    a.close();
  }));

test('the same player joining again: the new connection wins, the old one is closed with 1000', { skip }, () =>
  withServer({}, async (srv) => {
    const p = pid();
    const old = await client(srv.port);
    const teamB = await client(srv.port);
    const other = await client(srv.port);
    await old.join('twice', p, 'A'); // team a, drawing
    await teamB.join('twice', pid(), 'X'); // team b
    await other.join('twice', pid(), 'B'); // team a, watching
    const fresh = await client(srv.port);
    assert.equal((await fresh.join('twice', p, 'A')).type, 'state');
    await old.waitFor(() => old.closed() !== null, 2000);
    assert.equal(old.closed()?.code, 1000);
    fresh.send(stroke(p, 1));
    const got = await other.waitFor((m) => m.type === 'stroke');
    assert.equal(got.by, p);
    await sleep(2500); // a presence refresh later: the new connection keeps its seat
    assert.equal(fresh.closed(), null);
    const n = other.got.length;
    fresh.send(stroke(p, 2)); // still a seated player that can draw
    await other.waitFor((m) => m.type === 'stroke' && m.cid === `${p}:2`, 2000, n);
    fresh.close();
    other.close();
    teamB.close();
  }));

test('lastSeq beyond the room seq (an older incarnation of the room) gets the full canvas', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('newer', pa, 'A');
    a.send(stroke(pa, 1));
    const s = await a.waitFor((m) => m.type === 'stroke');
    a.close();
    const b = await client(srv.port);
    const st = await b.join('newer', pa, 'A', (s.seq as number) + 100);
    assert.deepEqual((st.strokes as { seq: number }[]).map((x) => x.seq), [s.seq]);
    b.close();
  }));

test('the stroke cap counts the strokes on a canvas (team mode, as the mock): a clear empties it', { skip }, () =>
  withServer({ strokeCap: 3 }, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('cap', pa, 'A');
    for (let i = 1; i <= 3; i++) a.send(stroke(pa, i));
    a.send(stroke(pa, 4));
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'too_large');
    a.send({ type: 'clear', cid: `${pa}:5` });
    await a.waitFor((m) => m.type === 'clear');
    const n = a.got.length;
    a.send(stroke(pa, 6));
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:6`, 2000, n);
    assert.deepEqual(a.got.slice(n).filter((m) => m.type === 'error'), []);
    a.close();
  }));

test('a client that stops answering pings is cut off and loses its seat (D15)', { skip }, () =>
  withServer({}, async (srv) => {
    const quiet = await client(srv.port, { silent: true });
    const a = await client(srv.port);
    const pq = pid();
    await quiet.join('silent', pq, 'Q');
    await a.join('silent', pid(), 'A');
    await quiet.waitFor(() => quiet.closed() !== null, 16_000);
    // it no longer holds a seat: listed as disconnected, or (0 points) not listed at all
    const players = await a.waitFor((m) => m.type === 'players' && !(m.players as { playerId: string; connected: boolean }[]).some((p) => p.playerId === pq && p.connected), 3000);
    assert.ok(players);
    assert.ok(quiet.closed()!.code !== 1000, 'the silent client was closed normally instead of cut off');
    a.close();
  }));

test('join replays the canvas; lastSeq gets only newer strokes; a clear resets the canvas', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('replay', pa, 'A');
    for (let i = 1; i <= 3; i++) a.send(stroke(pa, i));
    const third = await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:3`);
    const seq2 = (third.seq as number) - 1;
    a.close();
    const b = await client(srv.port);
    const full = await b.join('replay', pa, 'A');
    assert.equal((full.strokes as unknown[]).length, 3);
    b.close();
    const c = await client(srv.port);
    const part = await c.join('replay', pa, 'A', seq2);
    assert.deepEqual((part.strokes as { seq: number }[]).map((s) => s.seq), [third.seq]);
    c.send({ type: 'clear', cid: `${pa}:4` });
    const cleared = await c.waitFor((m) => m.type === 'clear');
    c.send(stroke(pa, 5));
    await c.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:5`);
    c.close();
    const d = await client(srv.port);
    const afterClear = await d.join('replay', pa, 'A', seq2); // lastSeq from before the clear: full canvas
    assert.deepEqual((afterClear.strokes as { cid: string }[]).map((s) => s.cid), [`${pa}:5`]);
    assert.ok((afterClear.seq as number) > (cleared.seq as number));
    assert.deepEqual([...a.problems, ...b.problems, ...c.problems, ...d.problems], []);
    d.close();
  }));

test('a stroke with a cid already seen is dropped (D5), and a resent outbox is not duplicated', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('dup', pa, 'A');
    a.send(stroke(pa, 1));
    a.send(stroke(pa, 1));
    a.send(stroke(pa, 2));
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:2`);
    await sleep(200);
    assert.equal(a.got.filter((m) => m.type === 'stroke').length, 2);
    a.close();
  }));

test('strokes sent right after join (before its state) wait for the join; another player\'s cid is refused', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    a.send({ type: 'join', proto: 2, room: 'early', name: 'A', playerId: pa });
    a.send(stroke(pa, 1)); // a resent outbox right behind the join
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:1`);
    assert.deepEqual(a.got.filter((m) => m.type === 'error'), []);
    a.send(stroke(pid(), 7)); // someone else's cid
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'bad_message');
    assert.equal(await redis.llen(`${prefix}room:early:strokes:a`), 1);
    a.close();
  }));

test('a connection whose seat is gone cannot draw, clear or chat: reconnect; one replaced elsewhere is closed with 1000', { skip }, () =>
  withServer({}, async (srv) => {
    const [a, b, c, d, e] = await Promise.all([client(srv.port), client(srv.port), client(srv.port), client(srv.port), client(srv.port)]);
    const [pa, pb, pc, pd, pe] = [pid(), pid(), pid(), pid(), pid()];
    await a.join('gone', pa, 'A');
    await b.join('gone', pb, 'B');
    await c.join('gone', pc, 'C');
    await d.join('gone', pd, 'D');
    await e.join('gone', pe, 'E');
    await redis
      .multi()
      .hdel(`${prefix}room:gone:token`, pa, pb, pc) // e.g. freed by another pod
      .hset(`${prefix}room:gone:token`, pd, 'a-newer-connection-elsewhere')
      .zrem(`${prefix}room:gone:conn`, pe) // its seat expired (token still there)
      .exec();
    e.send(stroke(pe, 1)); // first: a presence refresh would list it again
    a.send(stroke(pa, 1));
    b.send({ type: 'chat', text: 'hi' });
    c.send({ type: 'clear', cid: `${pc}:1` });
    d.send(stroke(pd, 1));
    for (const x of [a, b, c, e]) {
      await x.waitFor((m) => m.type === 'reconnect');
      await x.waitFor(() => x.closed() !== null);
      assert.equal(x.closed()?.code, 1012);
    }
    await d.waitFor(() => d.closed() !== null);
    assert.equal(d.closed()?.code, 1000);
    assert.equal(d.got.some((m) => m.type === 'reconnect'), false);
    assert.equal(await redis.get(`${prefix}room:gone:seq`), '0'); // nothing was accepted
    assert.deepEqual([a, b, c, d, e].flatMap((x) => x.got).filter((m) => ['chat', 'stroke', 'clear'].includes(m.type)), []);
  }));

test('a guess that saw the canvas before the last clear cannot end the round (checked atomically)', { skip: skip || 'team mode: rewritten in stage 4 (submit, judge, round end)' }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('clr', pa, 'A');
    a.send(stroke(pa, 1));
    a.send({ type: 'clear', cid: `${pa}:2` });
    const cleared = await a.waitFor((m) => m.type === 'clear');
    const seq = cleared.seq as number;
    assert.equal(await srv.store.endRound('clr', 1, 'guessed', Date.now(), 5000, seq - 1), null);
    assert.equal(await srv.store.endRound('clr', 1, 'guessed', Date.now(), 5000, seq), null);
    a.send(stroke(pa, 3));
    const after = await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:3`);
    assert.equal(await srv.store.endRound('clr', 1, 'guessed', Date.now(), 5000, (after.seq as number) + 1), null); // beyond the room seq
    const r =await srv.store.endRound('clr', 1, 'guessed', Date.now(), 5000, after.seq as number);
    assert.equal(r?.msg.reason, 'guessed');
    a.close();
  }));

test('a player forgotten at a round end but still connected is listed again at once', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('relist', pa, 'A');
    await a.waitFor((m) => m.type === 'players');
    const n = a.got.length;
    await redis.hdel(`${prefix}room:relist:players`, pa);
    const p = await a.waitFor((m) => m.type === 'players' && (m.players as { playerId: string }[]).some((x) => x.playerId === pa), 5000, n);
    assert.ok(p);
    a.close();
  }));

test('errors: not joined, protocol, bad message, unknown type ignored, room full', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    a.send({ type: 'chat', text: 'hi' });
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'not_joined');
    let n = a.got.length;
    a.send({ type: 'join', proto: 1, room: 'e', name: 'A', playerId: pid() }); // proto 1 clients are refused
    assert.equal((await a.waitFor((m) => m.type === 'error', 2000, n)).code, 'unsupported_protocol');
    n = a.got.length;
    a.ws.send('{not json');
    assert.equal((await a.waitFor((m) => m.type === 'error', 2000, n)).code, 'bad_message');
    n = a.got.length;
    a.send({ type: 'dance' });
    await sleep(200);
    assert.equal(a.got.length, n, 'an unknown type got an answer');
    a.close();
    const clients = [];
    for (let i = 0; i < 8; i++) {
      const c = await client(srv.port);
      assert.equal((await c.join('full', pid(), `p${i}`)).type, 'state');
      clients.push(c);
    }
    const ninth = await client(srv.port);
    const r = await ninth.join('full', pid(), 'p9');
    assert.deepEqual([r.type, r.code], ['error', 'room_full']);
    for (const c of [...clients, ninth]) c.close();
  }));

test('rate limit: over 30 strokes/s is rate_limited; the 3rd violation in 10 s closes with 1008', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('rl', pa, 'A');
    for (let i = 1; i <= 33; i++) a.send(stroke(pa, i));
    await a.waitFor(() => a.closed() !== null, 3000).catch(() => {});
    assert.equal(a.got.filter((m) => m.type === 'error' && m.code === 'rate_limited').length, 3);
    assert.equal(a.closed()?.code, 1008);
    assert.equal(await redis.llen(`${prefix}room:rl:strokes:a`), 30); // the accepted ones were still handled
  }));

test('a client that does not join within 5 s is closed with 1008', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    await sleep(5300);
    assert.equal(a.closed()?.code, 1008);
  }));

test('round timer: the round ends on timeout and the next one starts after the break with a new word', { skip: skip || 'team mode: rewritten in stage 4 (submit, judge, round end)' }, () =>
  withServer({ roundMs: 1500, breakMs: 500 }, async (srv) => {
    const a = await client(srv.port);
    const st = await a.join('timer', pid(), 'A');
    const end = await a.waitFor((m) => m.type === 'round_end', 3000);
    assert.deepEqual([end.round, end.reason, end.word], [1, 'timeout', st.word]);
    assert.equal((end.scores as { delta: number }[])[0]?.delta, 0);
    const next = await a.waitFor((m) => m.type === 'round_start', 2000);
    assert.equal(next.round, 2);
    assert.notEqual(next.word, st.word);
    assert.deepEqual(a.problems, []);
    a.close();
  }));

test('with the fake AI: a snapshot is enqueued, its correct guess ends the round, everyone scores 10 + seconds left', { skip: skip || 'team mode: rewritten in stage 4 (submit, judge, round end)' }, async () => {
  // imported here, not at the top: CI installs each project separately and skips this file
  const fakeAi = '../../../tools/fake-ai/src/fake-ai.js';
  const { startFakeAi } = (await import(fakeAi)) as {
    startFakeAi: (o: object) => { ready: Promise<void>; stop: () => Promise<void> };
  };
  await setHeartbeat(false); // the fake AI's own heartbeat must keep the circuit closed
  const ai = startFakeAi({ redisUrl: url, keyPrefix: prefix, pCorrect: 1, pod: `${POD}-ai` });
  await ai.ready;
  try {
    await waitForFakeBeat();
    await withServer({}, async (srv) => {
      const a = await client(srv.port);
      const b = await client(srv.port);
      const pa = pid();
      await a.join('ai', pa, 'A');
      await b.join('ai', pid(), 'B');
      a.send(stroke(pa, 1));
      const guess = await a.waitFor((m) => m.type === 'ai_guess', 3000);
      const end = await a.waitFor((m) => m.type === 'round_end', 3000);
      assert.equal(end.reason, 'guessed');
      const scores = end.scores as { delta: number; score: number }[];
      assert.equal(scores.length, 2);
      assert.ok(scores.every((s) => s.delta >= 10 + 55 && s.delta <= 70 && s.score === s.delta), JSON.stringify(scores));
      assert.equal((guess.guesses as { label: string }[])[0]?.label, end.word);
      const players = await b.waitFor((m) => m.type === 'players' && (m.players as { score: number }[]).every((p) => p.score > 0), 2000);
      assert.equal((players.players as unknown[]).length, 2);
      const entries = await redis.xrange(`${prefix}ai:snapshots`, '-', '+');
      const mine = entries.map(([, f]) => Object.fromEntries(Array.from({ length: f.length / 2 }, (_, i) => [f[2 * i], f[2 * i + 1]]))).filter((e) => e.room === 'ai');
      assert.ok(mine.length >= 1);
      for (const e of mine) assert.equal(checkShared('snapshotEntry', e), null, JSON.stringify(e));
      a.close();
      b.close();
    });
  } finally {
    await ai.stop();
    await setHeartbeat(true);
  }
});

test('P2-5a acceptance: fake AI down -> ai_status false within 6 s, timer paused, drawing and chat work; back -> resumes, AI guesses the latest canvas', { skip: skip || 'team mode: rewritten in stage 5 (AI outage with teams)' }, async () => {
  const fakeAi = '../../../tools/fake-ai/src/fake-ai.js';
  const { startFakeAi } = (await import(fakeAi)) as {
    startFakeAi: (o: object) => { ready: Promise<void>; stop: () => Promise<void>; setMode: (m: string) => void };
  };
  await setHeartbeat(false); // only the fake AI's heartbeat counts here
  const ai = startFakeAi({ redisUrl: url, keyPrefix: prefix, pCorrect: 0, pod: `${POD}-ai` });
  let env: Awaited<ReturnType<typeof watchEnvelopes>> | undefined;
  try {
    await ai.ready;
    env = await watchEnvelopes();
    await waitForFakeBeat();
    await withServer({ roundMs: 8000, breakMs: 500 }, async (srv) => {
      const a = await client(srv.port);
      const b = await client(srv.port);
      const pa = pid();
      const st = await a.join('degrade', pa, 'A');
      const deadline = Date.now() + (st.timeLeftMs as number); // when the round would have ended (wall clock, like the server)
      await b.join('degrade', pid(), 'B');
      assert.equal(st.paused, false);
      a.send(stroke(pa, 1));
      await a.waitFor((m) => m.type === 'ai_guess', 3000); // the AI works
      const down = Date.now();
      const downMono = mono();
      ai.setMode('down');
      const off = a.got.length;
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 7000, off);
      const openedAfter = mono() - downMono;
      assert.ok(openedAfter < 6000, `ai_status false after ${openedAfter} ms`);
      await b.waitFor((m) => m.type === 'ai_status' && m.available === false, 1000);
      const metrics = await (await fetch(`http://127.0.0.1:${srv.port}/metrics`)).text();
      assert.match(metrics, /^drawguess_ai_circuit_open 1$/m);
      // a joiner sees the paused timer; the seconds the circuit needed to notice were given back
      const c = await client(srv.port);
      const s1 = await c.join('degrade', pid(), 'C');
      assert.equal(s1.paused, true);
      const left = s1.timeLeftMs as number;
      assert.ok(left >= deadline - down - 1600 && left <= deadline - down + 2500, `frozen ${left} ms; ${deadline - down} ms were left when the AI stopped`);
      const entries = async () => (await redis.xrange(`${prefix}ai:snapshots`, '-', '+')).filter(([, f]) => f[1] === 'degrade').length;
      const queued = await entries();
      // drawing and chat keep working
      a.send(stroke(pa, 2));
      await b.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:2`, 2000);
      a.send({ type: 'chat', text: 'still here' });
      await b.waitFor((m) => m.type === 'chat' && m.text === 'still here', 2000);
      // past the original deadline: no round_end, the time left did not move, no snapshot queued
      await untilWall(deadline + 1000);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), []);
      const d = await client(srv.port);
      const s2 = await d.join('degrade', pid(), 'D');
      assert.deepEqual([s2.paused, s2.timeLeftMs], [true, left]);
      assert.deepEqual(a.got.slice(off).filter((m) => m.type === 'ai_guess'), [], 'no guesses while the AI is down');
      assert.equal(await entries(), queued, `no snapshots are enqueued while paused: ${JSON.stringify((await redis.xrange(`${prefix}ai:snapshots`, '-', '+')).filter(([, f]) => f[1] === 'degrade'))}, paused at seq ${s1.seq as number}`);
      // back: resumed with the same time left; the AI then guesses the latest canvas
      ai.setMode('ok');
      const on = a.got.length;
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 3000, on);
      const resumed = mono();
      const g = await a.waitFor((m) => m.type === 'ai_guess', 4000, on);
      assert.equal(g.seq, s2.seq, 'the guess after recovery saw the canvas drawn during the outage');
      const end = await a.waitFor((m) => m.type === 'round_end', left + 3000, on);
      assert.equal(end.reason, 'timeout');
      assert.ok(mono() - resumed >= left - 1600, `round ended ${mono() - resumed} ms after resuming, ${left} ms were left`);
      for (const x of [a, b, c, d]) x.close();
    });
    // one ai_status per change for the room, each a valid I2 envelope from this game-server
    const statuses = env!.seen.filter((e) => (e as { msg?: { type?: string } }).msg?.type === 'ai_status');
    assert.deepEqual(statuses.map((e) => (e as { msg: { available: boolean } }).msg.available), [false, true]);
    for (const e of statuses) assert.equal(checkShared('pubsubEnvelope', e), null, JSON.stringify(e));
  } finally {
    env?.close();
    await ai.stop();
    await setHeartbeat(true);
  }
});

test('P2-5a: a timeout waits while the heartbeat is late; the pause gives the time back; a paused room survives an empty moment; an unchanged canvas is sent again', { skip: skip || 'team mode: rewritten in stage 5 (AI outage with teams)' }, async () => {
  try {
    await withServer({ roundMs: 3000, breakMs: 500 }, async (srv) => {
      const a = await client(srv.port);
      const pa = pid();
      const st = await a.join('late', pa, 'A');
      const deadline = Date.now() + (st.timeLeftMs as number);
      a.send(stroke(pa, 1));
      const s = await a.waitFor((m) => m.type === 'stroke');
      // let the stroke's snapshot be enqueued while the AI is fine; stopping the heartbeat ~1.5 s
      // into the 3 s round keeps the circuit (open ~5 s after the last beat) clear of the checks
      // just after the deadline, even when a wall-clock jump stretches the wait for it
      await sleep(1500);
      heartbeat.on = false; // the worker "dies" (its last heartbeat stays in Redis for up to 10 s)
      const died = Date.now();
      // after the deadline, before the circuit opens: a correct guess does not end the round either
      await untilWall(deadline + 1000); // > one wall-clock jump past the server's deadline
      assert.deepEqual(a.got.filter((m) => m.type === 'ai_status'), [], 'the circuit opened too early for this check');
      const guesses = [{ label: st.word, confidence: 0.9 }, { label: 'x', confidence: 0.05 }, { label: 'y', confidence: 0.01 }];
      await redis.publish(`${prefix}room:late`, JSON.stringify({ origin: 'ai-inference/w1', msg: { type: 'ai_guess', round: 1, seq: s.seq, guesses } }));
      await a.waitFor((m) => m.type === 'ai_guess', 1000);
      await sleep(300);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), [], `a late guess while the timeout is held must wait for the circuit; got ${JSON.stringify(a.got.filter((m) => m.type !== 'ping').map((m) => [m.type, m.available ?? m.reason ?? m.seq ?? '']))}, died ${died - (deadline - (st.timeLeftMs as number))} ms after the state, deadline ${st.timeLeftMs as number}; now ${Date.now() % 100_000}; server: ${serverTrace.join(" | ")}`);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 7000);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), [], 'the deadline passed during detection, but the timeout waited');
      const b = await client(srv.port);
      const s1 = await b.join('late', pid(), 'B');
      assert.equal(s1.paused, true);
      assert.ok((s1.timeLeftMs as number) >= deadline - died - 1600, `frozen ${s1.timeLeftMs as number} ms, ${deadline - died} ms were left when the AI stopped`);
      // everyone leaves and comes back while paused, more than 6 s after the stale deadlineMs:
      // same round, same canvas
      await untilWall(deadline + 6500);
      a.close();
      b.close();
      for (let i = 0; (await redis.zcard(`${prefix}room:late:conn`)) > 0; i++) {
        if (i > 60) throw new Error('the seats were not freed');
        await sleep(50);
      }
      const c = await client(srv.port);
      const s2 = await c.join('late', pid(), 'C');
      assert.deepEqual([s2.round, s2.paused, s2.timeLeftMs, (s2.strokes as unknown[]).length], [1, true, s1.timeLeftMs, 1]);
      // back: the canvas (unchanged since before the outage) is enqueued again
      const before = (await redis.xrange(`${prefix}ai:snapshots`, '-', '+')).filter(([, f]) => f[1] === 'late').length;
      // a pending flag left by a job the dead worker never finished must not block it
      await redis.set(`${prefix}ai:pending:late`, '1', 'EX', 5);
      await setHeartbeat(true);
      await c.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      await sleep(600);
      const after = (await redis.xrange(`${prefix}ai:snapshots`, '-', '+')).filter(([, f]) => f[1] === 'late');
      assert.equal(after.length, before + 1, 'the latest canvas was enqueued again after the outage');
      assert.equal(after[after.length - 1]![1][5], String(s.seq));
      await c.waitFor((m) => m.type === 'round_end' && m.reason === 'timeout', (s1.timeLeftMs as number) + 3000);
      c.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('P2-5a: while paused a correct guess scores with the frozen time left, and the break waits for the AI', { skip: skip || 'team mode: rewritten in stage 5 (AI outage with teams)' }, async () => {
  await setHeartbeat(false);
  try {
    await withServer({ roundMs: 30_000, breakMs: 300 }, async (srv) => {
      const a = await client(srv.port);
      const pa = pid();
      const st = await a.join('frozen', pa, 'A');
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 2000); // no heartbeat at all: open at once
      a.send(stroke(pa, 1));
      const s = await a.waitFor((m) => m.type === 'stroke');
      await sleep(2500); // frozen: still ~30 s left
      const ch = `${prefix}room:frozen`;
      const guesses = [{ label: st.word, confidence: 0.9 }, { label: 'x', confidence: 0.05 }, { label: 'y', confidence: 0.01 }];
      await redis.publish(ch, JSON.stringify({ origin: 'ai-inference/w1', msg: { type: 'ai_guess', round: 1, seq: s.seq, guesses } }));
      const end = await a.waitFor((m) => m.type === 'round_end', 2000);
      assert.equal(end.reason, 'guessed');
      const delta = (end.scores as { delta: number }[])[0]?.delta ?? 0;
      assert.ok(delta >= 10 + 28, `delta ${delta}: the paused seconds must not count`);
      await sleep(1000); // the 300 ms break is paused too
      assert.deepEqual(a.got.filter((m) => m.type === 'round_start'), []);
      await setHeartbeat(true);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      const next = await a.waitFor((m) => m.type === 'round_start', 2000);
      assert.equal(next.round, 2);
      a.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('P2-5a: an ai:last_ok that is not a string counts as no heartbeat (circuit open)', { skip }, async () => {
  await setHeartbeat(false);
  try {
    await redis.hset(`${prefix}ai:last_ok`, 'x', '1');
    await withServer({}, async (srv) => {
      const a = await client(srv.port);
      await a.join('wrongtype', pid(), 'A');
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 2000);
      await redis.del(`${prefix}ai:last_ok`);
      await setHeartbeat(true);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      a.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('a replay larger than one 16 KB frame is split into state + stroke messages', { skip }, () =>
  withServer({}, async (srv) => {
    const a = await client(srv.port);
    const pa = pid();
    await a.join('big', pa, 'A');
    const points = Array.from({ length: 200 }, (_, i): [number, number] => [i / 200, 0.123456789]);
    for (let i = 1; i <= 25; i++) {
      a.send(stroke(pa, i, points));
      await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:${i}`); // stay under the rate limit
    }
    a.close();
    const b = await client(srv.port);
    const st = await b.join('big', pa, 'A');
    const inState = (st.strokes as { seq: number }[]).length;
    assert.ok(inState > 0 && inState < 25, `${inState} strokes in state`);
    // state.seq is the last stroke it carries, so a client dropping mid-replay reconnects from there
    assert.equal(st.seq, (st.strokes as { seq: number }[])[inState - 1]!.seq);
    await b.waitFor(() => b.got.filter((m) => m.type === 'stroke').length === 25 - inState, 2000);
    const seqs = [...(st.strokes as { seq: number }[]), ...(b.got.filter((m) => m.type === 'stroke') as unknown as { seq: number }[])].map((s) => s.seq);
    assert.deepEqual(seqs, [...seqs].sort((x, y) => x - y));
    assert.equal(new Set(seqs).size, 25);
    b.close();
    // reconnecting with state.seq as lastSeq gets exactly the strokes after the state
    const c = await client(srv.port);
    const again = await c.join('big', pa, 'A', st.seq as number);
    await c.waitFor(() => (again.strokes as unknown[]).length + c.got.filter((m) => m.type === 'stroke').length === 25 - inState, 2000);
    c.close();
  }));

test('HTTP: healthz, readyz, metrics names, /internal/rooms; ping every 2 s', { skip }, () =>
  withServer({}, async (srv) => {
    const get = (p: string) => fetch(`http://127.0.0.1:${srv.port}${p}`);
    assert.equal((await get('/healthz')).status, 200);
    assert.equal((await get('/readyz')).status, 200);
    const a = await client(srv.port);
    const pa = pid();
    await a.join('http', pa, 'A');
    a.send(stroke(pa, 1));
    await a.waitFor((m) => m.type === 'stroke');
    const rooms = (await (await get('/internal/rooms')).json()) as { activeRooms: number };
    assert.ok(rooms.activeRooms >= 1, JSON.stringify(rooms));
    const text = await (await get('/metrics')).text();
    for (const n of ['drawguess_ws_connections', 'drawguess_rooms_active', 'drawguess_stroke_fanout_seconds_bucket', 'drawguess_reconnects_total', 'drawguess_rounds_interrupted_total', 'drawguess_ai_circuit_open']) {
      assert.ok(text.includes(n), `missing ${n}`);
    }
    assert.ok(text.includes('le="0.15"'), 'histogram buckets are not the contract ones');
    const count = Number(/^drawguess_stroke_fanout_seconds_count (\d+)/m.exec(text)?.[1] ?? 0);
    assert.ok(count >= 1, 'the fan-out histogram recorded no stroke');
    const ping = await a.waitFor((m) => m.type === 'ping', 2500);
    assert.equal(typeof ping.t, 'number');
    assert.equal((await get('/nope')).status, 404);
    a.close();
  }));

test('shutdown: every client, joined or not, gets reconnect and is closed with 1012', { skip }, async () => {
  const srv = await startServer(config(), quietLog);
  await srv.initialized;
  const a = await client(srv.port);
  await a.join('bye', pid(), 'A');
  const lurker = await client(srv.port); // connected, not joined yet
  const stopping = srv.stop();
  for (const c of [a, lurker]) {
    assert.equal(typeof (await c.waitFor((m) => m.type === 'reconnect', 2000)).reason, 'string');
  }
  await stopping;
  for (const c of [a, lurker]) {
    await c.waitFor(() => c.closed() !== null, 2000).catch(() => {});
    assert.equal(c.closed()?.code, 1012);
  }
});

test('Redis unreachable at start: /healthz answers, /readyz is 503, no WebSocket', { skip }, async () => {
  const srv = await startServer(config({ redisUrl: 'redis://127.0.0.1:1' }), () => {});
  try {
    const get = (p: string) => fetch(`http://127.0.0.1:${srv.port}${p}`);
    assert.equal((await get('/healthz')).status, 200);
    assert.equal((await get('/readyz')).status, 503);
    await assert.rejects(client(srv.port));
  } finally {
    await srv.stop();
  }
});

test('scores of a finished round are written to PostgreSQL (own schema)', { skip: skip || 'team mode: rewritten in stage 4 (round end)' || (!process.env.PGHOST && 'PGHOST not set') }, async () => {
  const schema = `t_${randomUUID().replaceAll('-', '')}`;
  const admin = new pg.Client();
  await admin.connect();
  await admin.query(`CREATE SCHEMA ${schema}`);
  const before = process.env.PGOPTIONS;
  process.env.PGOPTIONS = `-c search_path=${schema}`;
  try {
    await withServer({ pgEnabled: true, pgConfigured: true, roundMs: 1200, breakMs: 60_000 }, async (srv) => {
      const a = await client(srv.port);
      await a.join('pg', pid(), 'Alice');
      await a.waitFor((m) => m.type === 'round_end', 3000);
      let rows: { name: string; reason: string }[] = [];
      for (let i = 0; i < 50 && rows.length === 0; i++) {
        await sleep(100);
        rows = (await admin.query(`SELECT name, reason FROM ${schema}.round_scores`).catch(() => ({ rows: [] }))).rows;
      }
      assert.deepEqual(rows, [{ name: 'Alice', reason: 'timeout' }]);
      a.close();
    });
  } finally {
    if (before === undefined) delete process.env.PGOPTIONS;
    else process.env.PGOPTIONS = before;
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.end();
  }
});
