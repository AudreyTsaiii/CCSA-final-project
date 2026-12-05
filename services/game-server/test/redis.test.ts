// Integration tests against real Redis (and PostgreSQL for the scores test). They run when
// REDIS_URL is set (`make dev-deps; eval "$(make -s dev-env)"`) and are skipped otherwise (CI
// has no Redis); REQUIRE_REDIS=1 turns the skip into a failure.
// R3: every Redis key and channel is under a fresh prefix t-<uuid>: (the test refuses to run if
// it has keys and deletes only its own); the PostgreSQL test uses its own fresh schema.
import { test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import net, { type AddressInfo } from 'node:net';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { Redis } from 'ioredis';
import { WebSocket } from 'ws';
import pg from 'pg';
import { startServer } from '../src/main.ts';
import { createStore } from '../src/store.ts';
import { checkServer, checkShared, MAX_FRAME_BYTES } from '../src/contract.ts';
import type { Config } from '../src/config.ts';
import type { Log } from '../src/logger.ts';
import { PICK_TEAM } from './rules.ts';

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
    aiDelayMs: 5000,
    breakMs: 5000,
    strokeCap: 2000,
    pointsCap: 30_000,
    abandonedMs: 30_000,
    leaseMs: 2000,
    stallMs: 4000,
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
    playerId: '',
    async join(room: string, playerId: string, name: string, lastSeq?: number) {
      c.playerId = playerId;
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

type Client = Awaited<ReturnType<typeof client>>;
type Listed = { playerId: string; team: string | null; ready: boolean; connected: boolean; score: number };
const listed = (m: Msg) => m.players as Listed[];
// Everyone presses ready, then the host (named by the players list) starts: a match is running
// when this returns (the round_start each client got).
async function startMatch(cs: Client[]) {
  const ns = cs.map((c) => c.got.length);
  for (const c of cs) c.send({ type: 'ready', ready: true });
  const all = await cs[0]!.waitFor((m) => m.type === 'players' && listed(m).filter((p) => p.connected).length === cs.length && listed(m).every((p) => p.ready), 3000, ns[0]);
  const host = cs.find((c) => c.playerId === all.hostId);
  if (!host) throw new Error(`the host ${String(all.hostId)} is not among the clients`);
  host.send({ type: 'start' });
  return Promise.all(cs.map((c, i) => c.waitFor((m) => m.type === 'round_start', 3000, ns[i])));
}
// A running match in a new room: n players join in this order (teams a, b, a, b, ...) on the
// given pod(s), then start.
async function playing(ports: number | number[], room: string, n = 2) {
  const cs: Client[] = [];
  const ids: string[] = [];
  const states: Msg[] = [];
  for (let i = 0; i < n; i++) {
    const c = await client(Array.isArray(ports) ? ports[i % ports.length]! : ports);
    const id = pid();
    states.push(await c.join(room, id, `P${i}`));
    cs.push(c);
    ids.push(id);
  }
  const starts = await startMatch(cs);
  return { cs, ids, states, start: starts[0]! };
}

// Team mode: players 1 and 3 of a room are team a, player 2 is team b (T1); the room starts in the
// lobby, the host (first to join) starts the match; everyone of a team draws on its canvas.
test('acceptance (team mode): lobby, start, strokes go to the drawer\'s team only; seq is shared', { skip }, () =>
  withServer({}, async (srv) => {
    const a1 = await client(srv.port);
    const b1 = await client(srv.port);
    const a2 = await client(srv.port);
    const pa1 = pid();
    const pb1 = pid();
    const pa2 = pid();
    const s1 = await a1.join('two', pa1, 'Alice');
    assert.equal(s1.type, 'state');
    assert.deepEqual([s1.round, s1.matchRound, s1.matchRounds, s1.phase, 'word' in s1, s1.timeLeftMs, (s1.strokes as unknown[]).length], [0, 1, 5, 'waiting', false, 0, 0]);
    assert.deepEqual([s1.you, s1.teamScores, s1.hostId, s1.aiDelayMs], [{ playerId: pa1, team: 'a' }, { a: 0, b: 0 }, pa1, 5000]);
    const s2 = await b1.join('two', pb1, 'Bob');
    assert.deepEqual([s2.you, s2.hostId], [{ playerId: pb1, team: 'b' }, pa1]);
    const s3 = await a2.join('two', pa2, 'Carol');
    assert.deepEqual(s3.you, { playerId: pa2, team: 'a' });
    a1.send(stroke(pa1, 0)); // nothing to draw in the lobby
    assert.equal((await a1.waitFor((m) => m.type === 'error')).code, 'not_drawing');
    const players = await a1.waitFor((m) => m.type === 'players' && listed(m).length === 3);
    assert.ok(listed(players).every((p) => p.connected && !p.ready && p.score === 0));
    assert.deepEqual(listed(players).map((p) => [p.playerId, p.team]), [[pa1, 'a'], [pb1, 'b'], [pa2, 'a']]); // oldest join first
    assert.equal(players.hostId, pa1);
    const [start] = await startMatch([a1, b1, a2]);
    assert.deepEqual([start!.round, start!.matchRound, start!.durationMs, start!.aiDelayMs], [1, 1, 60_000, 5000]);
    a2.send(stroke(pa2, 1)); // the whole team draws
    await a1.waitFor((m) => m.type === 'stroke' && m.by === pa2);
    const n1 = a1.got.length;
    const n3 = a2.got.length;
    a1.send(stroke(pa1, 1));
    const g1 = await a1.waitFor((m) => m.type === 'stroke' && m.by === pa1, 2000, n1);
    const g3 = await a2.waitFor((m) => m.type === 'stroke' && m.by === pa1, 2000, n3);
    assert.deepEqual([g1.seq, g1.by, g1.cid, g1.team], [g3.seq, pa1, `${pa1}:1`, 'a']);
    b1.send(stroke(pb1, 1));
    const gb = await b1.waitFor((m) => m.type === 'stroke');
    assert.deepEqual([gb.team, gb.seq], ['b', (g1.seq as number) + 1]); // one seq per room
    await sleep(300);
    assert.deepEqual(b1.got.filter((m) => m.type === 'stroke' && m.team === 'a'), [], 'team b saw team a\'s canvas');
    assert.deepEqual([...a1.got, ...a2.got].filter((m) => m.type === 'stroke' && m.team === 'b'), [], 'team a saw team b\'s canvas');
    // a reconnect replays only the own team's canvas, all of it whatever lastSeq says (PR #1 Q2)
    const again = await client(srv.port);
    const s4 = await again.join('two', pa2, 'Carol', g1.seq as number);
    assert.deepEqual([s4.phase, s4.you, s4.word], ['drawing', { playerId: pa2, team: 'a' }, start!.word]);
    assert.deepEqual((s4.strokes as { team: string; by: string }[]).map((s) => [s.team, s.by]), [['a', pa2], ['a', pa1]]);
    for (const c of [a1, b1, again]) c.close();
  }));
const seatsIn = (room: string) => redis.zcard(`${prefix}room:${room}:conn`);
async function untilSeats(room: string, n: number) {
  for (let i = 0; (await seatsIn(room)) !== n; i++) {
    if (i > 60) throw new Error(`room ${room} did not reach ${n} seats`);
    await sleep(50);
  }
}

test('team mode: clear and ai_guess reach only their team; a repeated ai_guess is sent once', { skip }, () =>
  withServer({}, async (srv) => {
    const { cs: [a, b], ids: [pa] } = await playing(srv.port, 'hide');
    a!.send({ type: 'clear', cid: `${pa}:1` });
    await a!.waitFor((m) => m.type === 'clear' && m.team === 'a');
    const ch = `${prefix}room:hide`;
    const guesses = [{ label: 'x', confidence: 0.5 }, { label: 'y', confidence: 0.3 }, { label: 'z', confidence: 0.1 }];
    const pub = (origin: string, msg: object) => redis.publish(ch, JSON.stringify({ origin, msg }));
    for (const team of ['a', 'b'] as const) {
      await pub('ai-inference/w1', { type: 'ai_guess', round: 1, team, seq: 100, guesses });
      await pub('ai-inference/w1', { type: 'ai_guess', round: 1, team, seq: 100, guesses }); // the same answer again
      await pub('ai-inference/w1', { type: 'ai_guess', round: 1, team, seq: 101, guesses }); // a newer canvas
    }
    await a!.waitFor((m) => m.type === 'ai_guess' && m.seq === 101);
    await b!.waitFor((m) => m.type === 'ai_guess' && m.seq === 101);
    await sleep(200);
    for (const [c, team] of [[a!, 'a'], [b!, 'b']] as const) {
      const got = c.got.filter((m) => ['clear', 'ai_guess'].includes(m.type));
      assert.ok(got.every((m) => m.team === team), `${team} got another team's message: ${JSON.stringify(got)}`);
      assert.deepEqual(got.filter((m) => m.type === 'ai_guess').map((m) => m.seq), [100, 101], `${team}: the repeated ai_guess must be sent once`);
    }
    assert.equal(b!.got.filter((m) => m.type === 'clear').length, 0);
    a!.close();
    b!.close();
  }));

test('two pods: each team on its own pod; strokes, clears and guesses never reach the other team, also while joining', { skip }, () =>
  withServer({}, (srv1) =>
    withServer({ pod: `${POD}-2` }, async (srv2) => {
      // a (pod 1), b (pod 2), a2 (pod 2), b2 (pod 1)
      const { cs, ids } = await playing([srv1.port, srv2.port], 'pods', 4);
      const [a, b, a2first, b2] = cs as [Client, Client, Client, Client];
      const [pa, pb, pa2] = ids as [string, string, string];
      // team a keeps drawing while its second player reconnects on pod 2 (join backlog)
      let drawing = true;
      const drawer = (async () => {
        for (let i = 1; drawing && i < 200; i++) {
          a.send(stroke(pa, i));
          await sleep(40);
        }
      })();
      await a.waitFor((m) => m.type === 'stroke');
      a2first.close();
      const a2 = await client(srv2.port);
      const s2 = await a2.join('pods', pa2, 'A2');
      assert.deepEqual(s2.you, { playerId: pa2, team: 'a' });
      await sleep(300);
      drawing = false;
      await drawer;
      b.send(stroke(pb, 1));
      b.send({ type: 'clear', cid: `${pb}:2` });
      const guesses = [{ label: 'x', confidence: 0.5 }, { label: 'y', confidence: 0.3 }, { label: 'z', confidence: 0.1 }];
      for (const team of ['a', 'b']) await redis.publish(`${prefix}room:pods`, JSON.stringify({ origin: 'ai-inference/w1', msg: { type: 'ai_guess', round: 1, team, seq: 10_000, guesses } }));
      for (const c of [a, a2, b, b2]) await c.waitFor((m) => m.type === 'ai_guess', 2000);
      await b2.waitFor((m) => m.type === 'clear', 2000);
      await sleep(200);
      for (const [c, team] of [[a, 'a'], [a2, 'a'], [a2first, 'a'], [b, 'b'], [b2, 'b']] as const) {
        const got = [...c.got, ...(((c.got.find((m) => m.type === 'state')?.strokes as Msg[] | undefined) ?? []))];
        const foreign = got.filter((m) => ['stroke', 'clear', 'ai_guess'].includes(m.type ?? 'stroke') && 'team' in m && m.team !== team);
        assert.deepEqual(foreign, [], `a ${team} player got the other team's messages`);
      }
      // the team-a joiner on pod 2 has every stroke of its canvas exactly once (state + live)
      const seen = [...((s2.strokes as { seq: number }[]) ?? []), ...(a2.got.filter((m) => m.type === 'stroke') as unknown as { seq: number }[])].map((s) => s.seq);
      assert.equal(new Set(seen).size, seen.length, 'a stroke reached the joiner twice');
      assert.equal(seen.length, await redis.llen(`${prefix}room:pods:strokes:a`));
      for (const c of [a, b, a2, b2]) c.close();
    })));

test('the Lua team pick follows the PICK_TEAM table', { skip }, () =>
  withServer({}, async (srv) => {
    for (const [i, c] of PICK_TEAM.entries()) {
      const room = `pick-${i}`;
      const now = Date.now();
      const m = redis.multi();
      for (const team of ['a', 'b'] as const) {
        for (let n = 0; n < c.others[team]; n++) {
          const id = pid();
          m.zadd(`${prefix}room:${room}:conn`, now, id);
          m.hset(`${prefix}room:${room}:players`, id, JSON.stringify({ name: 'x', team, ready: false, since: now }));
        }
      }
      const me = pid();
      if (c.known) m.hset(`${prefix}room:${room}:players`, me, JSON.stringify({ name: 'me', team: c.known, ready: false, since: now }));
      await m.exec();
      const r = await srv.store.join(room, me, 'me', 'tok', now);
      assert.deepEqual(r, c.want ? { result: 'ok', team: c.want, interrupted: false } : { result: 'full' }, c.why);
    }
  }));

test('lobby joins: a reconnect keeps its team (T1) unless it is full, the 9th gets room_full', { skip }, () =>
  withServer({}, async (srv) => {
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
    // fill team a to 4 (a new player goes to the smaller team), then the first player of a comes back: team b
    const fill: Client[] = [];
    for (let i = 0; i < 3; i++) {
      const c = await client(srv.port);
      assert.equal(((await c.join('teams', pid(), `N${i}`)).you as { team: string }).team, 'a');
      fill.push(c);
    }
    const again = await client(srv.port);
    const r = await again.join('teams', ids[0]!, 'P0');
    assert.deepEqual([r.type, (r.you as { team: string }).team], ['state', 'b']); // its team a is full: switched to b (pickTeam)
    // the host is the connected player who joined first: P0 joined first and keeps that (since is kept)
    assert.equal(r.hostId, ids[0]);
    const ninth = await client(srv.port);
    assert.deepEqual((await ninth.join('teams', pid(), 'Nine')).code, 'room_full');
    for (const c of [cs[1]!, cs[3]!, cs[4]!, back, ...fill, again, ninth]) c.close();
  }));

test('lobby: team switch (team_full, everyone not ready again), ready, start only by the host when all are ready; not in a match', { skip }, () =>
  withServer({}, async (srv) => {
    const [h, x, y] = [await client(srv.port), await client(srv.port), await client(srv.port)];
    const [ph, px, py] = [pid(), pid(), pid()];
    await h.join('lobby', ph, 'H'); // a
    await x.join('lobby', px, 'X'); // b
    await y.join('lobby', py, 'Y'); // a
    const err = async (c: Client, msg: object) => {
      await sleep(1100); // ready / start / team share the chat limit (2 per second)
      const n = c.got.length;
      c.send(msg);
      return (await c.waitFor((m) => m.type === 'error', 2000, n)).code;
    };
    const lastPlayers = (c: Client) => [...c.got].reverse().find((m) => m.type === 'players')!;
    const settled = async (pred: (l: Listed[]) => boolean) => {
      for (let i = 0; !pred(listed(lastPlayers(h))); i++) {
        if (i > 100) throw new Error(`players never settled: ${JSON.stringify(lastPlayers(h))}`);
        await sleep(20);
      }
    };
    assert.equal(await err(h, { type: 'start' }), 'not_ready'); // nobody ready
    // y switches to a: everyone ready but team b has only x; then x moves to a: b is empty
    await sleep(1100);
    y.send({ type: 'ready', ready: true });
    await sleep(1100);
    y.send({ type: 'ready', ready: false }); // cancelled
    await settled((l) => l.find((p) => p.playerId === py)?.ready === false);
    await sleep(1100);
    h.send({ type: 'ready', ready: true });
    x.send({ type: 'ready', ready: true });
    await settled((l) => l.filter((p) => p.ready).length === 2);
    assert.equal(await err(h, { type: 'start' }), 'not_ready'); // y is not ready
    assert.equal(await err(x, { type: 'start' }), 'not_host');
    // y moves to b: everyone is not ready again
    y.send({ type: 'team', team: 'b' });
    await settled((l) => l.find((p) => p.playerId === py)?.team === 'b' && l.every((p) => !p.ready));
    // a fourth and fifth player fill b? b has x and y; two more go to a (the smaller team) - switch them to b until b is full
    const more: Client[] = [];
    for (let i = 0; i < 3; i++) {
      const c = await client(srv.port);
      await c.join('lobby', pid(), `M${i}`);
      more.push(c);
    }
    // a: h + 2 new, b: x, y + 1 new (smaller team first): now move one a player to b -> b has 4
    const ma = more.filter((c) => (c.got.find((m) => m.type === 'state')!.you as { team: string }).team === 'a');
    ma[0]!.send({ type: 'team', team: 'b' });
    await settled((l) => l.filter((p) => p.team === 'b').length === 4);
    assert.equal(await err(ma[1]!, { type: 'team', team: 'b' }), 'team_full');
    // everyone ready -> the host starts; then lobby messages are refused
    const all = [h, x, y, ...more];
    await sleep(1100);
    const starts = await startMatch(all);
    assert.ok(starts.every((s) => s.matchRound === 1 && s.round === 1));
    const roster = await redis.hgetall(`${prefix}room:lobby:roster`);
    assert.equal(Object.keys(roster).length, 6);
    await sleep(1100); // the host's ready and start used this second's chat allowance
    assert.equal(await err(h, { type: 'ready', ready: false }), 'match_in_progress');
    assert.equal(await err(x, { type: 'team', team: 'a' }), 'match_in_progress');
    assert.equal(await err(h, { type: 'start' }), 'match_in_progress');
    // the host leaves: the next oldest join is the host
    h.close();
    const p = await x.waitFor((m) => m.type === 'players' && m.hostId === px, 3000);
    assert.equal(listed(p).find((q) => q.playerId === ph)?.connected, false); // a roster member stays listed
    for (const c of [x, y, ...more]) c.close();
  }));

test('a match keeps the roster\'s seats; latecomers watch (no team, no canvas, cannot draw); match_end -> lobby, watchers get teams', { skip }, () =>
  withServer({ roundMs: 2000, breakMs: 100 }, async (srv) => {
    const { cs: [a, b], ids: [pa, pb] } = await playing(srv.port, 'roster', 2);
    a!.send(stroke(pa!, 1));
    await a!.waitFor((m) => m.type === 'stroke');
    // b drops out; six watchers fill the room up to the roster's reserved seats (2 + 6 = 8)
    b!.close();
    await untilSeats('roster', 1);
    const watchers: Client[] = [];
    for (let i = 0; i < 6; i++) {
      const w = await client(srv.port);
      const s = await w.join('roster', pid(), `W${i}`);
      assert.deepEqual([s.type, (s.you as { team: unknown }).team, (s.strokes as unknown[]).length], ['state', null, 0], `watcher ${i}`);
      watchers.push(w);
    }
    const full = await client(srv.port);
    assert.equal((await full.join('roster', pid(), 'X')).code, 'room_full'); // b's seat is kept
    const back = await client(srv.port);
    const sb = await back.join('roster', pb!, 'P1');
    assert.deepEqual([sb.type, (sb.you as { team: string }).team], ['state', 'b']);
    // a watcher cannot draw, and sees no canvas
    const w0 = watchers[0]!;
    const wid = (w0.got.find((m) => m.type === 'state')!.you as { playerId: string }).playerId;
    w0.send(stroke(wid, 1));
    assert.equal((await w0.waitFor((m) => m.type === 'error')).code, 'not_drawing');
    // the match runs out (5 timeouts): lobby again, watchers get teams (4 per team), nobody ready
    const end = await a!.waitFor((m) => m.type === 'match_end', 20_000);
    const i = a!.got.indexOf(end);
    const lobby = await a!.waitFor((m) => m.type === 'players' && listed(m).every((p) => p.team !== null), 2000, i);
    assert.deepEqual([listed(lobby).filter((p) => p.team === 'a').length, listed(lobby).filter((p) => p.team === 'b').length], [4, 4]);
    assert.ok(listed(lobby).every((p) => !p.ready && p.score === 0 && p.connected));
    assert.equal(await redis.exists(`${prefix}room:roster:roster`), 0);
    const late = await client(srv.port);
    assert.equal((await late.join('roster', pid(), 'L')).code, 'room_full'); // 8 connected
    const ws = await watchers[1]!.waitFor((m) => m.type === 'players' && listed(m).every((p) => p.team !== null), 2000);
    assert.ok(ws);
    for (const c of [a!, back, ...watchers, full, late]) c.close();
  }));

test('a seat that expired is taken back only if the record still fits: roster member yes, a lobby player who missed the start and a watcher who missed the match end join again', { skip }, () =>
  withServer({ roundMs: 3000, breakMs: 100 }, async (srv) => {
    const { cs: [a, b], ids: [pa] } = await playing(srv.port, 'relist2', 2);
    // a roster member's seat expires: presence gives it back (not ready), it can still draw
    await redis.zrem(`${prefix}room:relist2:conn`, pa!);
    await a!.waitFor((m) => m.type === 'players' && listed(m).some((p) => p.playerId === pa && p.connected), 5000, a!.got.length);
    assert.equal(a!.closed(), null);
    // a lobby record with a team that is not on the roster (missed the start): asked to join again
    // (x joins as a watcher to hold a seat token, then its record is made stale)
    const x = await client(srv.port);
    const px = pid();
    const sx = await x.join('relist2', px, 'X');
    assert.equal((sx.you as { team: unknown }).team, null);
    await redis.multi().zrem(`${prefix}room:relist2:conn`, px).hset(`${prefix}room:relist2:players`, px, JSON.stringify({ name: 'X', team: 'a', ready: true, since: 1 })).exec();
    await x.waitFor((m) => m.type === 'reconnect', 5000);
    const again = await client(srv.port);
    const s2 = await again.join('relist2', px, 'X');
    assert.equal((s2.you as { team: unknown }).team, null); // a watcher, not team a
    // a watcher whose seat expired over the match end (to_lobby gave teams to connected players
    // only): back in the lobby without a team it joins again and gets one
    await a!.waitFor((m) => m.type === 'match_end', 25_000);
    await redis.multi().zrem(`${prefix}room:relist2:conn`, px).hset(`${prefix}room:relist2:players`, px, JSON.stringify({ name: 'X', team: '', ready: false, since: 2 })).exec();
    await again.waitFor((m) => m.type === 'reconnect', 5000);
    const back = await client(srv.port);
    const s3 = await back.join('relist2', px, 'X');
    assert.deepEqual([s3.phase, (s3.you as { team: string }).team], ['waiting', 'a']);
    for (const c of [a!, b!, back]) c.close();
  }));

test('a match nobody is connected to for abandonedMs goes back to the lobby at the next join', { skip }, () =>
  withServer({ abandonedMs: 500 }, async (srv) => {
    const { cs, ids } = await playing(srv.port, 'gone-match', 2);
    for (const c of cs) c.close();
    await untilSeats('gone-match', 0);
    await sleep(2000); // > abandonedMs even if the wall clock jumps back ~1 s
    const c = await client(srv.port);
    const s = await c.join('gone-match', ids[1]!, 'P1');
    assert.deepEqual([s.phase, s.round, 'word' in s, (s.you as { team: string }).team], ['waiting', 1, false, 'b']);
    assert.equal(await redis.exists(`${prefix}room:gone-match:roster`), 0);
    c.close();
  }));

test('the host\'s pod dies: when its seat expires, the players list names the new host', { skip }, () =>
  withServer({}, async (srv1) => {
    const srv2 = await startServer(config({ pod: `${POD}-dead` }), quietLog);
    await srv2.initialized;
    const host = await client(srv2.port);
    const other = await client(srv1.port);
    const ph = pid();
    const po = pid();
    await host.join('hostgone', ph, 'H');
    assert.equal((await other.join('hostgone', po, 'O')).hostId, ph);
    await srv2.stop(); // no leave: the seat expires after 6 s
    const p = await other.waitFor((m) => m.type === 'players' && m.hostId === po, 12_000);
    assert.deepEqual(listed(p).map((q) => q.playerId), [po]);
    other.close();
  }));

test('what the server writes to Redis matches I2: envelopes, strokes list items', { skip }, () =>
  withServer({}, async (srv) => {
    const watch = await watchEnvelopes();
    try {
      const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'i2');
      const a = a0!;
      const pa = pa0!;
      await sleep(1100); // ready and start used this second's chat allowance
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
    await startMatch([a, b]);
    a.send(stroke(pa, 1));
    b.send(stroke(pb, 1));
    for (const [c, team] of [[a, ta], [b, tb]] as const) await c.waitFor((m) => m.type === 'stroke' && m.team === team, 2000);
    await sleep(300);
    for (const [c, team] of [[a, ta], [b, tb]] as const) assert.deepEqual(c.got.filter((m) => m.type === 'stroke').map((m) => m.team), [team]);
    a.close();
    b.close();
  }));

// The snapshot entries of a room in ai:snapshots, oldest first.
async function snapshotsOf(room: string) {
  const entries = await redis.xrange(`${prefix}ai:snapshots`, '-', '+');
  return entries
    .map(([, f]) => Object.fromEntries(Array.from({ length: f.length / 2 }, (_, i) => [f[2 * i]!, f[2 * i + 1]!])) as Record<string, string>)
    .filter((e) => e.room === room);
}
async function untilSnapshot(room: string, team: string, seq: number, ms = 3000) {
  const t0 = mono();
  for (;;) {
    if ((await snapshotsOf(room)).some((e) => e.team === team && Number(e.seq) === seq)) return;
    if (mono() - t0 > ms) throw new Error(`no snapshot of team ${team} at seq ${seq}: ${JSON.stringify(await snapshotsOf(room))}`);
    await sleep(25);
  }
}
const guessMsg = (round: number, team: string, seq: number, label: string) => ({
  type: 'ai_guess',
  round,
  team,
  seq,
  guesses: [{ label, confidence: 0.9 }, { label: 'x', confidence: 0.05 }, { label: 'y', confidence: 0.01 }],
});
const publishGuess = (room: string, msg: object, origin = 'ai-inference/w1') => redis.publish(`${prefix}room:${room}`, JSON.stringify({ origin, msg }));

test('Pub/Sub input: guesses only from workers, for this round and a canvas the team has; junk is ignored; a correct one wins the round', { skip }, () =>
  withServer({ aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
    const { cs: [a0, b0], ids: [pa, pb], start } = await playing(srv.port, 'pub');
    const [a, b] = [a0!, b0!];
    const word = start.word as string;
    a.send(stroke(pa!, 1));
    const s = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
    const ch = `${prefix}room:pub`;
    await redis.publish(ch, 'null');
    await redis.publish(ch, '[1,2]');
    await publishGuess('pub', guessMsg(1, 'a', s, word), 'game-server/someone'); // not a worker
    await publishGuess('pub', guessMsg(99, 'a', s, word)); // another round
    await publishGuess('pub', { ...guessMsg(1, 'a', s + 50, word), model: 'v2' }); // a canvas the team does not have yet (shown, not judged); extra field
    await publishGuess('pub', guessMsg(1, 'b', s, word)); // team b has no stroke at s
    await publishGuess('pub', { type: 'chat', by: pid(), name: 'x', text: 'x', ts: 1 }); // a worker chatting
    await redis.publish(ch, JSON.stringify({ origin: 'nope', msg: { type: 'ai_status', available: true } })); // bad origin
    const g = await a.waitFor((m) => m.type === 'ai_guess' && m.seq === s + 50, 2000);
    assert.equal('model' in g, false); // the lenient reader dropped it
    await sleep(600);
    assert.deepEqual([...a.got, ...b.got].filter((m) => ['round_end', 'chat', 'ai_status'].includes(m.type)), []);
    assert.deepEqual(b.got.filter((m) => m.type === 'ai_guess' && m.team === 'a'), []); // team a's guesses are not b's
    // the right answer (trimmed, any case) about the canvas a has: a wins (not shown again: older than the one shown)
    await publishGuess('pub', guessMsg(1, 'a', s, ` ${word.toUpperCase()} `));
    const end = await b.waitFor((m) => m.type === 'round_end', 2000);
    assert.deepEqual([end.reason, end.winner, end.teamScores], ['guessed', 'a', { a: 1, b: 0 }]);
    assert.deepEqual(end.scores, [{ playerId: pa, name: 'P0', score: 1, delta: 1 }, { playerId: pb, name: 'P1', score: 0, delta: 0 }]);
    const players = await b.waitFor((m) => m.type === 'players' && listed(m).some((p) => p.score === 1), 2000);
    assert.deepEqual(listed(players).map((p) => p.score), [1, 0]);
  }));

test('the earliest correct canvas wins: a later correct answer waits for the other team\'s earlier snapshot', { skip }, () =>
  withServer({ aiDelayMs: 0, snapshotIntervalMs: 200, breakMs: 300 }, async (srv) => {
    const { cs: [a0, b0], ids: [pa0, pb0], start } = await playing(srv.port, 'first');
    const [a, b, pa, pb] = [a0!, b0!, pa0!, pb0!];
    for (const [round, word, answerFirst] of [[1, start.word as string, 'b'], [2, '', 'b']] as const) {
      const w = round === 1 ? word : ((await a.waitFor((m) => m.type === 'round_start' && m.round === 2, 3000)).word as string);
      const n = a.got.length;
      a.send(stroke(pa, round * 10));
      const sa = (await a.waitFor((m) => m.type === 'stroke', 2000, n)).seq as number;
      await untilSnapshot('first', 'a', sa);
      const nb = b.got.length;
      b.send(stroke(pb, round * 10));
      const sb = (await b.waitFor((m) => m.type === 'stroke', 2000, nb)).seq as number;
      await untilSnapshot('first', 'b', sb);
      assert.ok(sa < sb);
      // b answered correctly first, but a's earlier snapshot is still waiting: no result yet
      await publishGuess('first', guessMsg(round, answerFirst, sb, w));
      await sleep(400);
      assert.equal(a.got.filter((m) => m.type === 'round_end' && m.round === round).length, 0, `round ${round} ended before a's answer`);
      if (round === 1) {
        await publishGuess('first', guessMsg(round, 'a', sa, 'not it')); // a was wrong: b wins
        const end = await a.waitFor((m) => m.type === 'round_end' && m.round === 1, 2000);
        assert.deepEqual([end.winner, end.teamScores], ['b', { a: 0, b: 1 }]);
      } else {
        await publishGuess('first', guessMsg(round, 'a', sa, w)); // a was right too, with the earlier canvas: a wins
        const end = await a.waitFor((m) => m.type === 'round_end' && m.round === 2, 2000);
        assert.deepEqual([end.winner, end.teamScores], ['a', { a: 1, b: 1 }]);
      }
    }
    // the pending keys hold the snapshot seq (contracts pendingValue) and are gone after the round
    assert.equal(await redis.exists(`${prefix}ai:pending:first:a`, `${prefix}ai:pending:first:b`), 0);
  }));

test('snapshots: not before aiDelayMs, not of an empty or unchanged canvas, one waiting per team, valid entries; a lost answer -> the canvas is sent again', { skip }, () =>
  withServer({ aiDelayMs: 1000, snapshotIntervalMs: 300 }, async (srv) => {
    const { cs: [a0], ids: [pa0], start } = await playing(srv.port, 'snaps');
    const [a, pa] = [a0!, pa0!];
    const t0 = mono();
    a.send(stroke(pa, 1));
    const s1 = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
    await untilSnapshot('snaps', 'a', s1, 3000);
    assert.ok(mono() - t0 >= 700, `a snapshot ${mono() - t0} ms into the round (aiDelayMs 1000; the server's wall clock may jump)`);
    assert.equal(await redis.get(`${prefix}ai:pending:snaps:a`), String(s1)); // the request id
    // while it waits, a new stroke does not send a second snapshot
    a.send(stroke(pa, 2));
    const s2 = (await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:2`)).seq as number;
    await sleep(700);
    assert.deepEqual((await snapshotsOf('snaps')).map((e) => Number(e.seq)), [s1]);
    // the answer comes (wrong): the newer canvas goes next
    await publishGuess('snaps', guessMsg(1, 'a', s1, 'nope'));
    await untilSnapshot('snaps', 'a', s2);
    // an unchanged canvas is not sent again, even when nothing waits
    await publishGuess('snaps', guessMsg(1, 'a', s2, 'nope'));
    await sleep(800);
    assert.deepEqual((await snapshotsOf('snaps')).map((e) => Number(e.seq)), [s1, s2]);
    // team b never drew: no snapshot of its empty canvas
    assert.ok((await snapshotsOf('snaps')).every((e) => e.team === 'a'));
    for (const e of await snapshotsOf('snaps')) {
      assert.equal(checkShared('snapshotEntry', e), null, JSON.stringify(e));
      assert.equal(e.round, String(start.round));
    }
    // a lost answer: the key disappears without an ai_guess -> after the grace the canvas is sent again
    a.send(stroke(pa, 3));
    const s3 = (await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:3`)).seq as number;
    await untilSnapshot('snaps', 'a', s3);
    await redis.del(`${prefix}ai:pending:snaps:a`);
    const t1 = mono();
    for (let i = 0; (await snapshotsOf('snaps')).filter((e) => Number(e.seq) === s3).length < 2; i++) {
      if (i > 120) throw new Error('the canvas was not sent again');
      await sleep(25);
    }
    assert.ok(mono() - t1 >= 700, `sent again after ${mono() - t1} ms (grace 1000 ms; the server's wall clock may jump)`);
  }));

test('at the deadline waiting snapshots are dropped: a correct answer that waited for them wins; without one it is a timeout', { skip }, () =>
  withServer({ aiDelayMs: 0, snapshotIntervalMs: 200, roundMs: 2500, breakMs: 300 }, async (srv) => {
    const { cs: [a0, b0], ids: [pa0, pb0], start } = await playing(srv.port, 'dead');
    const [a, b, pa, pb] = [a0!, b0!, pa0!, pb0!];
    a.send(stroke(pa, 1));
    const sa = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
    await untilSnapshot('dead', 'a', sa);
    b.send(stroke(pb, 1));
    const sb = (await b.waitFor((m) => m.type === 'stroke')).seq as number;
    await untilSnapshot('dead', 'b', sb);
    await publishGuess('dead', guessMsg(1, 'b', sb, start.word as string)); // waits for a's earlier snapshot, which never gets an answer
    const end = await a.waitFor((m) => m.type === 'round_end', 4000);
    assert.deepEqual([end.reason, end.winner], ['guessed', 'b']);
    // round 2: a draws, its snapshot gets no answer in time -> timeout, nobody scores
    const r2 = await a.waitFor((m) => m.type === 'round_start' && m.round === 2, 3000);
    const n2 = a.got.length;
    a.send(stroke(pa, 2));
    const sa2 = (await a.waitFor((m) => m.type === 'stroke', 2000, n2)).seq as number;
    await untilSnapshot('dead', 'a', sa2);
    const end2 = await a.waitFor((m) => m.type === 'round_end' && m.round === 2, 5000);
    assert.deepEqual([end2.reason, end2.winner, end2.teamScores], ['timeout', null, { a: 0, b: 1 }]);
    // the right answer to that snapshot, arriving after the deadline, is ignored
    const n = a.got.length;
    await publishGuess('dead', guessMsg(2, 'a', sa2, r2.word as string));
    await sleep(300);
    assert.equal(a.got.slice(n).filter((m) => m.type === 'round_end').length, 0);
    assert.deepEqual(JSON.parse((await redis.hget(`${prefix}room:dead:state`, 'scoreA'))!), 0);
  }));

test('the same player joining again: the new connection wins, the old one is closed with 4001', { skip }, () =>
  withServer({}, async (srv) => {
    const p = pid();
    const old = await client(srv.port);
    const teamB = await client(srv.port);
    const other = await client(srv.port);
    await old.join('twice', p, 'A'); // team a
    await teamB.join('twice', pid(), 'X'); // team b
    await other.join('twice', pid(), 'B'); // team a
    await startMatch([old, teamB, other]);
    const fresh = await client(srv.port);
    assert.equal((await fresh.join('twice', p, 'A')).type, 'state');
    await old.waitFor(() => old.closed() !== null, 2000);
    assert.equal(old.closed()?.code, 4001);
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
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'newer');
    const a = a0!;
    const pa = pa0!;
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
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'cap');
    const a = a0!;
    const pa = pa0!;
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

test('join replays the whole canvas, also with lastSeq (PR #1 Q2); a clear resets the canvas', { skip }, () =>
  withServer({}, async (srv) => {
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'replay');
    const a = a0!;
    const pa = pa0!;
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
    assert.deepEqual((part.strokes as { seq: number }[]).map((s) => s.seq), [seq2 - 1, seq2, third.seq]);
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
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'dup');
    const a = a0!;
    const pa = pa0!;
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
    const { cs: [first], ids: [pa0] } = await playing(srv.port, 'early');
    const pa = pa0!;
    first!.close();
    await untilSeats('early', 1);
    const a = await client(srv.port);
    a.send({ type: 'join', proto: 2, room: 'early', name: 'A', playerId: pa });
    a.send(stroke(pa, 1)); // a resent outbox right behind the join
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:1`);
    assert.deepEqual(a.got.filter((m) => m.type === 'error'), []);
    a.send(stroke(pid(), 7)); // someone else's cid
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'bad_message');
    assert.equal(await redis.llen(`${prefix}room:early:strokes:a`), 1);
    a.close();
  }));

test('a connection whose seat is gone cannot draw, clear or chat: reconnect; one replaced elsewhere is closed with 4001', { skip }, () =>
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
    assert.equal(d.closed()?.code, 4001);
    assert.equal(d.got.some((m) => m.type === 'reconnect'), false);
    assert.equal(await redis.get(`${prefix}room:gone:seq`), '0'); // nothing was accepted
    assert.deepEqual([a, b, c, d, e].flatMap((x) => x.got).filter((m) => ['chat', 'stroke', 'clear'].includes(m.type)), []);
  }));

test('a correct answer about a canvas cleared since does not count (checked atomically with the clear)', { skip }, () =>
  withServer({ aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
    const { cs: [a0], ids: [pa0], start } = await playing(srv.port, 'clr');
    const [a, pa] = [a0!, pa0!];
    a.send(stroke(pa, 1));
    const s = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
    await untilSnapshot('clr', 'a', s);
    a.send({ type: 'clear', cid: `${pa}:2` });
    await a.waitFor((m) => m.type === 'clear');
    await publishGuess('clr', guessMsg(1, 'a', s, start.word as string));
    await a.waitFor((m) => m.type === 'ai_guess', 1000); // shown to the team
    await sleep(400);
    assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), []);
    // the answer released the waiting snapshot all the same
    assert.equal(await redis.hget(`${prefix}room:clr:state`, 'pend_a'), '');
  }));

test('a connected player whose record was lost (Redis data loss) is asked to join again', { skip }, () =>
  withServer({}, async (srv) => {
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'relist');
    const a = a0!;
    const pa = pa0!;
    await a.waitFor((m) => m.type === 'players');
    await redis.hdel(`${prefix}room:relist:players`, pa);
    await a.waitFor((m) => m.type === 'reconnect', 5000);
    await a.waitFor(() => a.closed() !== null, 2000);
    assert.equal(a.closed()?.code, 1012);
  }));

test('the points cap counts the points on a canvas (PR #1 Q12): a clear starts again from 0', { skip }, () =>
  withServer({ pointsCap: 5 }, async (srv) => {
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'pts');
    const a = a0!;
    const pa = pa0!;
    const three: [number, number][] = [[0.1, 0.1], [0.2, 0.2], [0.3, 0.3]];
    a.send(stroke(pa, 1, three));
    a.send(stroke(pa, 2, three)); // 6 > 5
    const err = await a.waitFor((m) => m.type === 'error');
    assert.deepEqual([err.code, err.message], ['too_large', 'at most 5 points per canvas']);
    a.send(stroke(pa, 3, [[0.5, 0.5], [0.6, 0.6]])); // exactly 5
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:3`);
    a.send({ type: 'clear', cid: `${pa}:4` });
    await a.waitFor((m) => m.type === 'clear');
    const n = a.got.length;
    a.send(stroke(pa, 5, three));
    await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:5`, 2000, n);
    assert.equal(await redis.hget(`${prefix}room:pts:state`, 'pts_a'), '3');
    a.close();
  }));

test('strokes and clears outside a running round (break, lobby) are refused with not_drawing; lobby messages during a match with match_in_progress', { skip }, () =>
  withServer({ roundMs: 1000, breakMs: 60_000 }, async (srv) => {
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'nd');
    const a = a0!;
    const pa = pa0!;
    await a.waitFor((m) => m.type === 'round_end', 3000);
    a.send(stroke(pa, 1));
    assert.equal((await a.waitFor((m) => m.type === 'error')).code, 'not_drawing');
    let n = a.got.length;
    a.send({ type: 'clear', cid: `${pa}:2` });
    assert.equal((await a.waitFor((m) => m.type === 'error', 2000, n)).code, 'not_drawing');
    n = a.got.length;
    await sleep(1100); // ready and start used the chat allowance
    a.send({ type: 'ready', ready: true });
    assert.equal((await a.waitFor((m) => m.type === 'error', 2000, n)).code, 'match_in_progress');
    assert.equal(await redis.get(`${prefix}room:nd:seq`), '0');
    // a fresh room is a lobby: nothing to draw
    const l = await client(srv.port);
    const pl = pid();
    await l.join('nd-lobby', pl, 'L');
    l.send(stroke(pl, 1));
    assert.equal((await l.waitFor((m) => m.type === 'error')).code, 'not_drawing');
    l.close();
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
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'rl');
    const a = a0!;
    const pa = pa0!;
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

test('round timer: the round ends on timeout (nobody wins) and the next one starts after the break with a new word', { skip }, () =>
  withServer({ roundMs: 1500, breakMs: 500 }, async (srv) => {
    const { cs: [a0], ids: [pa, pb], start: st } = await playing(srv.port, 'timer');
    const a = a0!;
    const end = await a.waitFor((m) => m.type === 'round_end', 3000);
    assert.deepEqual([end.round, end.reason, end.word, end.winner, end.teamScores], [1, 'timeout', st.word, null, { a: 0, b: 0 }]);
    assert.deepEqual(end.scores, [{ playerId: pa, name: 'P0', score: 0, delta: 0 }, { playerId: pb, name: 'P1', score: 0, delta: 0 }]);
    const next = await a.waitFor((m) => m.type === 'round_start' && m.round === 2, 2000);
    assert.deepEqual([next.round, next.matchRound, next.durationMs, next.aiDelayMs], [2, 2, 1500, 5000]);
    assert.notEqual(next.word, st.word);
    assert.deepEqual(a.problems, []);
    a.close();
  }));

test('with the fake AI: each team\'s canvas is guessed, the earliest correct canvas wins the round', { skip }, async () => {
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
    await withServer({ aiDelayMs: 300, snapshotIntervalMs: 200 }, async (srv) => {
      const { cs: [a0, b0], ids: [pa, pb] } = await playing(srv.port, 'ai');
      const [a, b] = [a0!, b0!];
      a.send(stroke(pa!, 1));
      b.send(stroke(pb!, 1));
      const sa = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
      const sb = (await b.waitFor((m) => m.type === 'stroke')).seq as number;
      const end = await a.waitFor((m) => m.type === 'round_end', 3000);
      const first = sa < sb ? 'a' : 'b';
      assert.deepEqual([end.reason, end.winner], ['guessed', first]); // both canvases are right: the earlier one wins
      const guess = await (first === 'a' ? a : b).waitFor((m) => m.type === 'ai_guess', 1000);
      assert.deepEqual([guess.team, (guess.guesses as { label: string }[])[0]?.label], [first, end.word]);
      const mine = await snapshotsOf('ai');
      assert.ok(mine.length >= 1);
      for (const e of mine) assert.equal(checkShared('snapshotEntry', e), null, JSON.stringify(e));
      // (the fake's compare-and-delete of ai:pending is tested in tools/fake-ai)
      a.close();
      b.close();
    });
  } finally {
    await ai.stop();
    await setHeartbeat(true);
  }
});

test('P2-5a acceptance: fake AI down -> ai_status false within 6 s, timer paused, drawing and chat work; back -> resumes, AI guesses the latest canvas', { skip }, async () => {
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
    await withServer({ roundMs: 8000, breakMs: 500, aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
      const { cs: [a0, b0], ids: [pa0] } = await playing(srv.port, 'degrade');
      const deadline = Date.now() + 8000; // when the round would have ended (wall clock, like the server)
      const [a, b, pa] = [a0!, b0!, pa0!];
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
      await c.waitFor((m) => m.type === 'ai_status' && m.available === false, 1000); // told right after its state
      const left = s1.timeLeftMs as number;
      assert.ok(left >= deadline - down - 1600 && left <= deadline - down + 2500, `frozen ${left} ms; ${deadline - down} ms were left when the AI stopped`);
      const queued = (await snapshotsOf('degrade')).length;
      // drawing and chat keep working
      a.send(stroke(pa, 2));
      const latest = (await a.waitFor((m) => m.type === 'stroke' && m.cid === `${pa}:2`, 2000)) as Msg; // (team b never sees a's canvas)
      assert.equal(latest.team, 'a');
      await sleep(1100); // the lobby messages of the start used this second's chat allowance
      a.send({ type: 'chat', text: 'still here' });
      await b.waitFor((m) => m.type === 'chat' && m.text === 'still here', 2000);
      // past the original deadline: no round_end, the time left did not move, no snapshot queued
      await untilWall(deadline + 1000);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), []);
      const d = await client(srv.port);
      const s2 = await d.join('degrade', pid(), 'D');
      assert.deepEqual([s2.paused, s2.timeLeftMs], [true, left]);
      assert.deepEqual(a.got.slice(off).filter((m) => m.type === 'ai_guess'), [], 'no guesses while the AI is down');
      assert.equal((await snapshotsOf('degrade')).length, queued, 'no snapshots are enqueued while paused');
      // back: resumed with the same time left; the AI then guesses the latest canvas
      ai.setMode('ok');
      const on = a.got.length;
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 3000, on);
      const resumed = mono();
      const g = await a.waitFor((m) => m.type === 'ai_guess', 4000, on);
      assert.equal(g.seq, latest.seq, 'the guess after recovery saw the canvas drawn during the outage');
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

test('P2-5a: a timeout waits while the heartbeat is late; the pause gives the time back; a paused room survives an empty moment; an unchanged canvas is sent again', { skip }, async () => {
  try {
    await withServer({ roundMs: 3000, breakMs: 500, aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
      const { cs: [a0, b0], ids: [pa0, pb0], start } = await playing(srv.port, 'late');
      const deadline = Date.now() + 3000;
      const [a, b, pa, pb] = [a0!, b0!, pa0!, pb0!];
      a.send(stroke(pa, 1));
      const s = await a.waitFor((m) => m.type === 'stroke');
      // let the stroke's snapshot be enqueued while the AI is fine; stopping the heartbeat ~1.5 s
      // into the 3 s round keeps the circuit (open ~5 s after the last beat) clear of the checks
      // just after the deadline, even when a wall-clock jump stretches the wait for it
      await untilSnapshot('late', 'a', s.seq as number);
      await sleep(1300);
      heartbeat.on = false; // the worker "dies" (its last heartbeat stays in Redis for up to 10 s)
      const died = Date.now();
      // after the deadline, before the circuit opens: a correct guess does not end the round either
      await untilWall(deadline + 1000); // > one wall-clock jump past the server's deadline
      assert.deepEqual(a.got.filter((m) => m.type === 'ai_status'), [], 'the circuit opened too early for this check');
      await publishGuess('late', guessMsg(1, 'a', s.seq as number, start.word as string));
      await a.waitFor((m) => m.type === 'ai_guess', 1000);
      await sleep(300);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), [], `a late guess while the timeout is held must wait for the circuit; server: ${serverTrace.join(' | ')}`);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 7000);
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), [], 'the deadline passed during detection, but the timeout waited');
      const w = await client(srv.port);
      const s1 = await w.join('late', pid(), 'W');
      assert.equal(s1.paused, true);
      assert.ok((s1.timeLeftMs as number) >= deadline - died - 1600, `frozen ${s1.timeLeftMs as number} ms, ${deadline - died} ms were left when the AI stopped`);
      // everyone leaves and comes back while paused, more than 6 s after the stale deadlineMs:
      // same round, same canvas
      await untilWall(deadline + 6500);
      for (const x of [a, b, w]) x.close();
      await untilSeats('late', 0);
      const c = await client(srv.port);
      const s2 = await c.join('late', pa, 'P0');
      assert.deepEqual([s2.round, s2.paused, s2.timeLeftMs, (s2.strokes as unknown[]).length], [1, true, s1.timeLeftMs, 1]);
      const cb = await client(srv.port);
      await cb.join('late', pb, 'P1');
      // back: the canvas (unchanged since before the outage) is enqueued again
      const before = (await snapshotsOf('late')).length;
      // a pending key left by a job the dead worker never finished must not block it
      await redis.set(`${prefix}ai:pending:late:a`, '1', 'EX', 5);
      await setHeartbeat(true);
      await c.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      await sleep(600);
      const after = await snapshotsOf('late');
      assert.equal(after.length, before + 1, 'the latest canvas was enqueued again after the outage');
      assert.equal(after[after.length - 1]!.seq, String(s.seq));
      await c.waitFor((m) => m.type === 'round_end' && m.reason === 'timeout', (s1.timeLeftMs as number) + 3000);
      c.close();
      cb.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('P2-5a: while paused a correct guess still wins the round, and the break waits for the AI', { skip }, async () => {
  await setHeartbeat(false);
  try {
    await withServer({ roundMs: 30_000, breakMs: 300, aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
      const { cs: [a0, b0], ids: [pa0], start } = await playing(srv.port, 'frozen');
      const [a, b, pa] = [a0!, b0!, pa0!];
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 2000); // no heartbeat at all: open at once
      a.send(stroke(pa, 1));
      const s = await a.waitFor((m) => m.type === 'stroke');
      await sleep(1000);
      assert.deepEqual(await snapshotsOf('frozen'), [], 'no snapshots while paused');
      await publishGuess('frozen', guessMsg(start.round as number, 'a', s.seq as number, start.word as string));
      const end = await b.waitFor((m) => m.type === 'round_end', 2000);
      assert.deepEqual([end.reason, end.winner], ['guessed', 'a']);
      await sleep(1000); // the 300 ms break is paused too
      assert.deepEqual(a.got.filter((m) => m.type === 'round_start' && m.round === 2), []);
      await setHeartbeat(true);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      const next = await a.waitFor((m) => m.type === 'round_start' && m.round === 2, 2000);
      assert.equal(next.matchRound, 2);
      a.close();
      b.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('P2-5a: a match started while the AI is down starts frozen; the lobby follows the AI status too', { skip }, async () => {
  await setHeartbeat(false);
  try {
    await withServer({ roundMs: 5000 }, async (srv) => {
      const a = await client(srv.port);
      const b = await client(srv.port);
      await a.join('lobby-down', pid(), 'A');
      await b.join('lobby-down', pid(), 'B');
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 2000);
      for (let i = 0; (await redis.hget(`${prefix}room:lobby-down:state`, 'paused')) !== '1'; i++) {
        if (i > 60) throw new Error('the lobby was not paused');
        await sleep(50);
      }
      const late = await client(srv.port);
      await late.join('lobby-down', pid(), 'L');
      await late.waitFor((m) => m.type === 'ai_status' && m.available === false, 1000); // the room is paused: told after its state
      const [st] = await startMatch([a, b, late]);
      assert.ok(st);
      const w = await client(srv.port);
      const s = await w.join('lobby-down', pid(), 'W');
      assert.deepEqual([s.phase, s.paused, s.timeLeftMs], ['drawing', true, 5000]);
      await setHeartbeat(true);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 2000);
      for (const c of [a, b, late, w]) c.close();
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('P2-5a: an earlier snapshot left unanswered by an outage keeps its chance: no win on it while paused, sent again on resume', { skip }, async () => {
  try {
    await withServer({ roundMs: 30_000, aiDelayMs: 0, snapshotIntervalMs: 200 }, async (srv) => {
      const { cs: [a0, b0], ids: [pa0, pb0], start } = await playing(srv.port, 'outage');
      const [a, b, pa, pb] = [a0!, b0!, pa0!, pb0!];
      const word = start.word as string;
      a.send(stroke(pa, 1));
      const sa = (await a.waitFor((m) => m.type === 'stroke')).seq as number;
      await untilSnapshot('outage', 'a', sa);
      b.send(stroke(pb, 1));
      const sb = (await b.waitFor((m) => m.type === 'stroke')).seq as number;
      await untilSnapshot('outage', 'b', sb);
      await publishGuess('outage', guessMsg(1, 'b', sb, word)); // b is right, a's earlier canvas is waiting
      await setHeartbeat(false); // the AI dies before answering a
      await a.waitFor((m) => m.type === 'ai_status' && m.available === false, 3000);
      await sleep(7000); // a's ai:pending key expires (EX 5) while paused
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), [], 'b won on a snapshot nobody judged');
      const before = (await snapshotsOf('outage')).filter((e) => e.team === 'a').length;
      await setHeartbeat(true);
      await a.waitFor((m) => m.type === 'ai_status' && m.available === true, 3000);
      for (let i = 0; (await snapshotsOf('outage')).filter((e) => e.team === 'a').length === before; i++) {
        if (i > 80) throw new Error("a's canvas was not sent again");
        await sleep(25);
      }
      assert.deepEqual(a.got.filter((m) => m.type === 'round_end'), []);
      await publishGuess('outage', guessMsg(1, 'a', sa, word)); // a's earlier canvas was right too: a wins
      const end = await b.waitFor((m) => m.type === 'round_end', 2000);
      assert.deepEqual([end.reason, end.winner], ['guessed', 'a']);
    });
  } finally {
    await setHeartbeat(true);
  }
});

test('two pods with the fake AI: both pods judge every ai_guess, the round still ends once (one round_end, +1 once)', { skip }, async () => {
  const fakeAi = '../../../tools/fake-ai/src/fake-ai.js';
  const { startFakeAi } = (await import(fakeAi)) as {
    startFakeAi: (o: object) => { ready: Promise<void>; stop: () => Promise<void> };
  };
  await setHeartbeat(false);
  const ai = startFakeAi({ redisUrl: url, keyPrefix: prefix, pCorrect: 1, pod: `${POD}-ai2` });
  await ai.ready;
  try {
    await waitForFakeBeat();
    await withServer({ aiDelayMs: 300, snapshotIntervalMs: 200, breakMs: 60_000 }, (srv1) =>
      withServer({ pod: `${POD}-2`, aiDelayMs: 300, snapshotIntervalMs: 200, breakMs: 60_000 }, async (srv2) => {
        // a (pod 1), b (pod 2), a2 (pod 2), b2 (pod 1): each team on both pods
        const watch = await watchEnvelopes();
        try {
          const { cs, ids } = await playing([srv1.port, srv2.port, srv2.port, srv1.port], 'two-pods', 4);
          cs[0]!.send(stroke(ids[0]!, 1));
          const end = await cs[1]!.waitFor((m) => m.type === 'round_end', 4000);
          assert.deepEqual([end.reason, end.winner, end.teamScores], ['guessed', 'a', { a: 1, b: 0 }]);
          await sleep(500); // any duplicate would have been published by now
          const ends = watch.seen.filter((e) => (e as { msg?: { type?: string } }).msg?.type === 'round_end');
          assert.equal(ends.length, 1, 'round_end published once on the channel');
          assert.deepEqual(await redis.hmget(`${prefix}room:two-pods:state`, 'scoreA', 'scoreB', 'phase'), ['1', '0', 'between']);
          const teamOf = new Map([[ids[0], 'a'], [ids[1], 'b'], [ids[2], 'a'], [ids[3], 'b']]);
          for (const sc of end.scores as { playerId: string; delta: number }[]) assert.equal(sc.delta, teamOf.get(sc.playerId) === 'a' ? 1 : 0, sc.playerId);
          for (const c of cs) assert.equal(c.got.filter((m) => m.type === 'round_end').length, 1);
          for (const c of cs) c.close();
        } finally {
          watch.close();
        }
      }),
    );
  } finally {
    await ai.stop();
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
      for (let i = 0; (await redis.hget(`${prefix}room:wrongtype:state`, 'paused')) !== '1'; i++) {
        if (i > 60) throw new Error('the room was not paused');
        await sleep(50);
      }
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
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'big');
    const a = a0!;
    const pa = pa0!;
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
    // reconnecting with state.seq as lastSeq gets the whole canvas again (PR #1 Q2)
    const c = await client(srv.port);
    const again = await c.join('big', pa, 'A', st.seq as number);
    await c.waitFor(() => (again.strokes as unknown[]).length + c.got.filter((m) => m.type === 'stroke').length === 25, 2000);
    c.close();
  }));

test('HTTP: healthz, readyz, metrics names, /internal/rooms; ping every 2 s', { skip }, () =>
  withServer({}, async (srv) => {
    const get = (p: string) => fetch(`http://127.0.0.1:${srv.port}${p}`);
    assert.equal((await get('/healthz')).status, 200);
    assert.equal((await get('/readyz')).status, 200);
    const { cs: [a0], ids: [pa0] } = await playing(srv.port, 'http');
    const a = a0!;
    const pa = pa0!;
    a.send(stroke(pa, 1));
    await a.waitFor((m) => m.type === 'stroke');
    const rooms = (await (await get('/internal/rooms')).json()) as { activeRooms: number; activeCanvases: number };
    assert.ok(rooms.activeRooms >= 1, JSON.stringify(rooms));
    assert.deepEqual(Object.keys(rooms).sort(), ['activeCanvases', 'activeRooms']); // contracts services.schema.json internalRooms
    assert.ok(Number.isInteger(rooms.activeCanvases) && rooms.activeCanvases >= 0);
    // the match is counted (2 canvases) from its start; a lobby is not
    assert.ok(await redis.zscore(`${prefix}rooms:playing`, 'http'));
    assert.ok(rooms.activeCanvases >= 2 && rooms.activeCanvases % 2 === 0, JSON.stringify(rooms));
    const lobby = await client(srv.port);
    await lobby.join('http-lobby', pid(), 'L');
    await sleep(2200); // a presence refresh
    assert.equal(await redis.zscore(`${prefix}rooms:playing`, 'http-lobby'), null);
    lobby.close();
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

// ---- P2-3 / P2-4: owner takeover, interrupted rounds (D6) ----------------------------------
const interruptedTotal = async () => Number((await redis.get(`${prefix}stats:rounds_interrupted`)) ?? 0);
const ownerOf = (room: string) => redis.get(`${prefix}room:${room}:owner`);
async function untilOwner(room: string, pod: string, ms = 5000) {
  const t0 = mono();
  while ((await ownerOf(room)) !== pod) {
    if (mono() - t0 > ms) throw new Error(`the owner of ${room} is ${await ownerOf(room)}, not ${pod}`);
    await sleep(20);
  }
  return mono() - t0;
}
async function rejoin(port: number, room: string, ids: string[]) {
  const cs: Client[] = [];
  for (const [i, id] of ids.entries()) {
    const c = await client(port);
    await c.join(room, id, `P${i}`);
    cs.push(c);
  }
  return cs;
}
async function freePort(): Promise<number> {
  const srv = net.createServer();
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', () => r()));
  const { port } = srv.address() as AddressInfo;
  await new Promise((r) => srv.close(r));
  return port;
}
// A game-server in its own process, so a test can kill it hard (SIGKILL: no shutdown, no release).
async function podProcess(pod: string) {
  const port = await freePort();
  const child = spawn(process.execPath, ['src/main.ts'], {
    cwd: fileURLToPath(new URL('..', import.meta.url)),
    env: { ...process.env, REDIS_URL: url!, KEY_PREFIX: prefix, PORT: String(port), POD_NAME: pod, PG_DISABLED: '1', LOG_LEVEL: 'error', ROUND_MS: '60000' },
    stdio: ['ignore', 'ignore', 'inherit'],
  });
  const kill = () =>
    new Promise<void>((resolve) => {
      if (child.exitCode !== null || child.signalCode !== null) return resolve();
      child.once('exit', () => resolve());
      child.kill('SIGKILL');
    });
  for (let i = 0; !(await fetch(`http://127.0.0.1:${port}/readyz`).then((r) => r.ok, () => false)); i++) {
    if (i > 100 || child.exitCode !== null) {
      await kill();
      throw new Error('the pod process did not get ready');
    }
    await sleep(100);
  }
  return { port, kill };
}
const metricOf = async (port: number) => Number(/^drawguess_rounds_interrupted_total (\d+)/m.exec(await (await fetch(`http://127.0.0.1:${port}/metrics`)).text())?.[1]);

test('P2-3: the room owner killed (no shutdown): a pod with a player there takes the timer over within 3 s, not an interrupted round', { skip }, async () => {
  const dead = await podProcess(`${POD}-k1`);
  try {
    await withServer({}, async (srv) => {
      const { cs } = await playing(dead.port, 'kill-owner', 2);
      await untilOwner('kill-owner', `${POD}-k1`);
      const watcher = await client(srv.port);
      await watcher.join('kill-owner', pid(), 'W'); // this pod now tries the lease every tick
      const before = await interruptedTotal();
      await dead.kill();
      const took = await untilOwner('kill-owner', POD);
      // the lease expires on the Redis host's wall clock: a WSL clock jump back (~1.3 s) right then
      // could stretch this once; the acceptance itself is measured on k3d
      assert.ok(took < 3000, `the timer was taken over after ${Math.round(took)} ms`);
      await sleep(300);
      assert.equal(await interruptedTotal(), before); // gone about leaseMs, below STALL_MS
      watcher.close();
      for (const c of cs) c.close();
    });
  } finally {
    await dead.kill();
  }
});

test('D6: the owner killed with every player on it, back after STALL_MS on another pod: interrupted once (Redis, and the metric seen at 0 first)', { skip }, async () => {
  const dead = await podProcess(`${POD}-k2`);
  try {
    await withServer({}, async (srv) => {
      const { cs, ids } = await playing(dead.port, 'kill-all', 2);
      await untilOwner('kill-all', `${POD}-k2`);
      const before = await interruptedTotal();
      await dead.kill();
      for (const c of cs) c.close();
      await sleep(6500); // > STALL_MS (4 s), also if the clock jumps back ~1.3 s
      const back = await rejoin(srv.port, 'kill-all', ids);
      await untilOwner('kill-all', POD);
      assert.equal(await interruptedTotal(), before + 1);
      for (let i = 0; !serverTrace.some((l) => l.endsWith('warn round interrupted')); i++) {
        if (i > 100) throw new Error('the pod did not log the interrupted round');
        await sleep(20); // the pod has handled the lease reply (and held the count back)
      }
      assert.equal(await metricOf(srv.port), 0); // first scrape of this pod: held back
      assert.equal(await metricOf(srv.port), 1);
      // the same round never counts twice: its owner gone again for long
      await redis.multi().del(`${prefix}room:kill-all:owner`).set(`${prefix}room:kill-all:beat`, '1').exec();
      await untilOwner('kill-all', POD);
      await sleep(300);
      assert.equal(await interruptedTotal(), before + 1);
      for (const c of back) c.close();
    });
  } finally {
    await dead.kill();
  }
});

test('D6: a pod shutting down hands its rooms over (players back at once: not interrupted; back after STALL_MS: interrupted); players who left are not', { skip }, () =>
  withServer({}, async (srv) => {
    const srv2 = await startServer(config({ pod: `${POD}-sd` }), quietLog);
    let stopped = false;
    try {
    await srv2.initialized;
    const quick = await playing(srv2.port, 'sd-quick', 2);
    const slow = await playing(srv2.port, 'sd-slow', 2);
    const left = await playing(srv.port, 'sd-left', 2);
    await untilOwner('sd-quick', `${POD}-sd`);
    await untilOwner('sd-slow', `${POD}-sd`);
    await untilOwner('sd-left', POD);
    const before = await interruptedTotal();
    stopped = true;
    await srv2.stop();
    for (const c of left.cs) c.close();
    const q = await rejoin(srv.port, 'sd-quick', quick.ids);
    await untilOwner('sd-quick', POD);
    await untilSeats('sd-left', 0);
    await sleep(6500); // > STALL_MS
    const sl = await rejoin(srv.port, 'sd-slow', slow.ids); // as after a scale to 0
    const l = await rejoin(srv.port, 'sd-left', left.ids);
    await untilOwner('sd-slow', POD);
    await untilOwner('sd-left', POD);
    await sleep(300);
    assert.equal(await interruptedTotal(), before + 1);
    const stalled = async (room: string) => {
      const [startedAt, stalledAt] = await redis.hmget(`${prefix}room:${room}:state`, 'startedAt', 'stalledAt');
      return stalledAt === startedAt;
    };
    assert.deepEqual([await stalled('sd-quick'), await stalled('sd-slow'), await stalled('sd-left')], [false, true, false]);
    for (const c of [...q, ...sl, ...l]) c.close();
    } finally {
      if (!stopped) await srv2.stop();
    }
  }));

test('shutdown is bounded: a half-sent HTTP request does not hold it up', { skip }, async () => {
  const srv = await startServer(config(), quietLog);
  await srv.initialized;
  const sock = net.connect(srv.port, '127.0.0.1');
  sock.on('error', () => {});
  await new Promise<void>((r) => sock.once('connect', () => r()));
  sock.write('GET /healthz HTTP/1.1\r\nHost: x\r\n'); // headers never finished
  await sleep(100);
  const t0 = mono();
  await srv.stop();
  const ms = mono() - t0;
  sock.destroy();
  assert.ok(ms < 4000, `stop took ${Math.round(ms)} ms`);
});

test('D6 rules in Lua: a drawing round, not paused, beat older than STALL_MS, once per round; two pods racing: one counts; releases; an abandoned match', { skip }, () =>
  withServer({}, async (srv) => {
    const room = 'stall-rules';
    const { cs } = await playing(srv.port, room, 2);
    for (const c of cs) c.close();
    await untilSeats(room, 0);
    for (let i = 0; (await ownerOf(room)) !== null; i++) {
      if (i > 100) throw new Error('the room was not let go');
      await sleep(20);
    }
    const st = `${prefix}room:${room}:state`;
    const beatKey = `${prefix}room:${room}:beat`;
    const ownerKey = `${prefix}room:${room}:owner`;
    assert.equal(await redis.exists(beatKey), 0); // the room emptied: the beat is gone
    const opts = { redisUrl: url!, keyPrefix: prefix, staleMs: 6000, strokeCap: 2000, pointsCap: 30_000, aiDelayMs: 5000, abandonedMs: 30_000, leaseMs: 2000, stallMs: 4000 };
    const x1 = createStore({ ...opts, pod: 'x1' });
    const x2 = createStore({ ...opts, pod: 'x2' });
    x1.cmd.on('error', () => {});
    x2.cmd.on('error', () => {});
    await x1.connect();
    await x2.connect();
    try {
      const redisNow = async () => {
        const [sec, usec] = await redis.time();
        return Number(sec) * 1000 + Math.floor(Number(usec) / 1000);
      };
      const old = async () => String((await redisNow()) - 10_000);
      const setUp = async (fields: Record<string, string>, beat: string | null) => {
        if (Object.keys(fields).length) await redis.hset(st, fields);
        const m = redis.multi().del(ownerKey);
        if (beat === null) m.del(beatKey);
        else m.set(beatKey, beat);
        await m.exec();
      };
      const counts = async (fields: Record<string, string>, beat: string | null) => {
        await setUp(fields, beat);
        const r = await x1.lease(room);
        assert.ok(r.held && r.takenOver);
        return r.interrupted;
      };
      const before = await interruptedTotal();
      assert.equal(await counts({ phase: 'between' }, await old()), false);
      assert.equal(await counts({ phase: 'waiting' }, await old()), false);
      assert.equal(await counts({ phase: 'drawing', paused: '1' }, await old()), false);
      assert.equal(await counts({ paused: '0' }, null), false); // no beat: the room was left
      assert.equal(await counts({}, String((await redisNow()) - 1000)), false); // a short gap
      assert.equal(await interruptedTotal(), before);
      // two pods racing for it: one takes it and counts
      await setUp({}, await old());
      const rs = await Promise.all([x1.lease(room), x2.lease(room)]);
      assert.deepEqual(rs.map((r) => r.held).sort(), [false, true]);
      assert.equal(rs.filter((r) => r.interrupted).length, 1);
      assert.equal(await interruptedTotal(), before + 1);
      assert.equal(await counts({}, await old()), false); // once per round
      assert.equal(await counts({ startedAt: '1001' }, await old()), true); // another round can
      // releases: only by the holder; shutting down keeps the beat (refreshed), a room left deletes it
      await setUp({}, '1');
      await x1.lease(room);
      await x2.release(room, false);
      assert.equal(await ownerOf(room), 'x1');
      await x1.release(room, true);
      assert.equal(await ownerOf(room), null);
      assert.ok((await redisNow()) - Number(await redis.get(beatKey)) < 2000);
      await x1.lease(room);
      await x1.release(room, false);
      assert.equal(await redis.exists(beatKey), 0);
      // ... unless players are still connected (to another pod)
      await x1.lease(room);
      await redis.zadd(`${prefix}room:${room}:conn`, Date.now(), 'elsewhere');
      await x1.release(room, false);
      assert.equal(await redis.exists(beatKey), 1);
      await redis.zrem(`${prefix}room:${room}:conn`, 'elsewhere');
      // a pod whose players left without holding the lease, nobody holding it: the beat goes if
      // nobody is connected, else it stays as it is
      await redis.multi().del(ownerKey).set(beatKey, '5').exec();
      await redis.zadd(`${prefix}room:${room}:conn`, Date.now(), 'elsewhere');
      await x2.release(room, false);
      assert.equal(await redis.get(beatKey), '5');
      await redis.zrem(`${prefix}room:${room}:conn`, 'elsewhere');
      await x2.release(room, false);
      assert.equal(await redis.exists(beatKey), 0);
      // a join to an abandoned match (by a store that does not tick): its round counts if its
      // owner died while it was played
      await setUp({ startedAt: '1002', lastSeen: '0' }, await old());
      const j = await x1.join(room, pid(), 'Z', 'tok', Date.now());
      assert.deepEqual(j.result === 'ok' && j.interrupted, true);
      assert.equal(await redis.hget(st, 'phase'), 'waiting');
      assert.equal(await interruptedTotal(), before + 3);
    } finally {
      await x1.quit();
      await x2.quit();
    }
  }));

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

test('a match is 5 rounds: the last round_end is followed by players, then match_end; then the lobby, until the host starts again', { skip }, () =>
  withServer({ roundMs: 400, breakMs: 100 }, async (srv) => {
    const { cs } = await playing(srv.port, 'match');
    const a = cs[0]!;
    const me = await a.waitFor((m) => m.type === 'match_end', 6000);
    assert.deepEqual([me.winner, me.teamScores], [null, { a: 0, b: 0 }]); // nobody guessed: a tie
    const msgs = a.got.filter((m) => m.type !== 'ping'); // a ping may fall between them
    const i = msgs.indexOf(me);
    assert.deepEqual([msgs[i - 2]?.type, msgs[i - 2]?.round, msgs[i - 1]?.type], ['round_end', 5, 'players']);
    assert.equal(a.got.filter((m) => m.type === 'round_end').length, 5);
    assert.deepEqual(listed(msgs[i + 1]!).map((p) => [p.score, p.ready]), [[0, false], [0, false]]); // the lobby
    assert.equal(await redis.zscore(`${prefix}rooms:playing`, 'match'), null); // no longer counted in activeCanvases
    await sleep(800); // longer than a break: no round starts by itself
    assert.equal(a.got.filter((m) => m.type === 'round_start').length, 5);
    const late = await client(srv.port);
    const st = await late.join('match', pid(), 'L');
    assert.deepEqual([st.phase, st.round, 'word' in st, (st.you as { team: string }).team], ['waiting', 5, false, 'a']);
    const starts = await startMatch([...cs, late]);
    assert.deepEqual([starts[0]!.round, starts[0]!.matchRound], [6, 1]);
    for (const c of [...cs, late]) c.close();
  }));

test('scores of a finished round are written to PostgreSQL (own schema)', { skip: skip || (!process.env.PGHOST && 'PGHOST not set') }, async () => {
  const schema = `t_${randomUUID().replaceAll('-', '')}`;
  const admin = new pg.Client();
  await admin.connect();
  await admin.query(`CREATE SCHEMA ${schema}`);
  const before = process.env.PGOPTIONS;
  process.env.PGOPTIONS = `-c search_path=${schema}`;
  try {
    await withServer({ pgEnabled: true, pgConfigured: true, roundMs: 1200, breakMs: 60_000 }, async (srv) => {
      const a = await client(srv.port);
      const b = await client(srv.port);
      await a.join('pg', pid(), 'Alice');
      await b.join('pg', pid(), 'Bob');
      await startMatch([a, b]);
      await a.waitFor((m) => m.type === 'round_end', 3000);
      let rows: { name: string; reason: string }[] = [];
      for (let i = 0; i < 50 && rows.length < 2; i++) {
        await sleep(100);
        rows = (await admin.query(`SELECT name, reason FROM ${schema}.round_scores ORDER BY name`).catch(() => ({ rows: [] }))).rows;
      }
      assert.deepEqual(rows, [{ name: 'Alice', reason: 'timeout' }, { name: 'Bob', reason: 'timeout' }]);
      a.close();
      b.close();
    });
  } finally {
    if (before === undefined) delete process.env.PGOPTIONS;
    else process.env.PGOPTIONS = before;
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.end();
  }
});
