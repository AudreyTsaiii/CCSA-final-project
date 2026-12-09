import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import net from 'node:net';
import { backoffMs, newRounds, roomOf, runClient, summarize, trackRounds, unendedRounds, RULES } from '../src/probe.js';
import { startFakeGame } from '../fixtures/fake-game.js';

const STUB = new URL('../../../services/stub/src/server.js', import.meta.url).pathname;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function freePort() {
  const srv = net.createServer().listen(0, '127.0.0.1');
  await once(srv, 'listening');
  const { port } = srv.address();
  srv.close();
  return port;
}

// Start the stub (an echoing WebSocket server) on a fixed port.
async function startStub(port) {
  const proc = spawn(process.execPath, [STUB], {
    env: { ...process.env, PORT: String(port), SHUTDOWN_DELAY_MS: '300' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  await new Promise((resolve) => proc.stdout.on('data', (d) => { if (String(d).includes('"listening"')) resolve(); }));
  return proc;
}
const stopStub = async (proc) => { if (proc.exitCode === null) { proc.kill('SIGTERM'); await once(proc, 'exit'); } };

// A TCP proxy that can "freeze": existing connections stay open but carry no data,
// like a path through a dead k3d node (D15). New connections pass normally.
async function startProxy(targetPort) {
  const pairs = new Set();
  let frozen = false;
  const server = net.createServer((client) => {
    const upstream = net.connect(targetPort, '127.0.0.1');
    const pair = { client, upstream, frozen: false };
    pairs.add(pair);
    client.on('data', (d) => { if (!pair.frozen) upstream.write(d); });
    upstream.on('data', (d) => { if (!pair.frozen) client.write(d); });
    const end = () => { client.destroy(); upstream.destroy(); pairs.delete(pair); };
    client.on('close', end); upstream.on('close', end); client.on('error', end); upstream.on('error', end);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    port: server.address().port,
    freezeExisting() { frozen = true; for (const p of pairs) p.frozen = true; },
    close() { for (const p of pairs) { p.client.destroy(); p.upstream.destroy(); } server.close(); },
    get frozen() { return frozen; },
  };
}

test('backoff grows x2 from 250 ms, caps at 5 s, with +-50 % jitter', () => {
  assert.equal(backoffMs(0, () => 0.5), 250);
  assert.equal(backoffMs(3, () => 0.5), 2000);
  assert.equal(backoffMs(10, () => 0.5), RULES.backoffCapMs);
  assert.equal(backoffMs(0, () => 0), 125);
  assert.equal(backoffMs(0, () => 0.999), 375); // 250 x 1.499, rounded
});

test('rooms: clients fill rooms of roomSize in order; the last room may be short', () => {
  assert.deepEqual(roomOf(0, 30, 'p', 6), { room: 'p-0', roomSize: 6 });
  assert.deepEqual(roomOf(29, 30, 'p', 6), { room: 'p-4', roomSize: 6 });
  assert.deepEqual(roomOf(7, 10, 'p', 6), { room: 'p-1', roomSize: 4 });
});

// Run n clients in rooms of roomSize against a server, as main() does.
async function runAll(url, n, roomSize, ms) {
  const endAt = Date.now() + ms;
  const results = await Promise.all(Array.from({ length: n }, (_, index) =>
    runClient({ url, ...roomOf(index, n, 'r', roomSize), index, endAt })));
  return summarize(results, { url, clients: n, duration: ms / 1000, rooms: Math.ceil(n / roomSize) });
}

test('proto 2 game server: every room readies, its host starts, everyone draws and gets strokes back', async (t) => {
  const game = await startFakeGame();
  t.after(() => game.close());
  const s = await runAll(game.url, 7, 4, 3500); // rooms of 4 and 3
  assert.equal(s.server, 'game');
  assert.equal(s.outages, 0);
  assert.deepEqual(s.errors, {});
  assert.equal(s.matchStarts, 7, 'each player saw its match start');
  assert.equal(s.playingClients, 7);
  assert.ok(s.strokes.sent >= 7 && s.strokes.acked === s.strokes.sent, JSON.stringify(s.strokes));
  for (const [id, room] of game.rooms) assert.equal(room.phase, 'drawing', id);
  const types = new Set(game.received.map((m) => m.type));
  assert.deepEqual([...types].sort(), ['join', 'pong', 'ready', 'start', 'stroke']);
  assert.ok(game.received.filter((m) => m.type === 'join').every((m) => m.proto === 2));
  assert.equal(game.received.filter((m) => m.type === 'start').length, 2, 'one start per room');
});

test('rounds: round_end or the state after a reconnect ends a round; the running one is not missing', () => {
  const r = newRounds();
  const feed = (m) => trackRounds(r, m);
  feed({ type: 'round_start', round: 1 });
  feed({ type: 'round_end', round: 1 });
  feed({ type: 'round_start', round: 2 });
  // away while round 2 ended; back during round 3: the state says round 2 is over.
  feed({ type: 'state', round: 3, phase: 'drawing' });
  assert.deepEqual([...r.ended].sort(), [1, 2]);
  assert.equal(r.endedFromState, 1);
  assert.deepEqual(unendedRounds(r), [], 'round 3 is still drawing: not missing');
  feed({ type: 'round_start', round: 4 }); // round 3's round_end never came
  assert.deepEqual(unendedRounds(r), [], 'round 3 was never seen starting by this player');
  feed({ type: 'round_start', round: 5 }); // round 4 had no round_end
  assert.deepEqual(unendedRounds(r), [4]);
  // Same round, back between rounds: it ended.
  const q = newRounds();
  trackRounds(q, { type: 'round_start', round: 7 });
  trackRounds(q, { type: 'state', round: 7, phase: 'between' });
  assert.deepEqual(unendedRounds(q), []);
  assert.equal(q.endedFromState, 1);
});

test('rounds: the state after a reconnect ends only the round running at the disconnect', () => {
  const r = newRounds();
  const feed = (m) => trackRounds(r, m);
  feed({ type: 'round_start', round: 1 });
  feed({ type: 'round_start', round: 2 }); // connected, but round 1's round_end never came (D6)
  // away while round 2 ended; back during round 4
  feed({ type: 'state', round: 4, phase: 'drawing' });
  assert.equal(r.endedFromState, 1, 'only round 2, the one running when the player went away');
  assert.deepEqual(unendedRounds(r), [1], 'round 1 was missed while connected: not ended by a later state');
  // a second reconnect within the same round settles nothing
  feed({ type: 'state', round: 4, phase: 'drawing' });
  assert.equal(r.endedFromState, 1);
});

test('proto 2 game server with whole matches: every round seen starting is seen ending', async (t) => {
  const game = await startFakeGame({ roundMs: 400, betweenMs: 100, matchRounds: 3 });
  t.after(() => game.close());
  const s = await runAll(game.url, 4, 4, 5000);
  assert.deepEqual(s.errors, {});
  assert.ok(s.matchStarts >= 8, `two matches or more per player: ${s.matchStarts}`);
  assert.ok(s.rounds.started >= 24 && s.rounds.ended >= s.rounds.started - 4, JSON.stringify(s.rounds));
  assert.equal(s.rounds.unended, 0, JSON.stringify(s.rounds.unendedDetail));
});

test('a round_end that never comes is reported (D6 from the client side)', async (t) => {
  const game = await startFakeGame({ roundMs: 400, betweenMs: 100, matchRounds: 3, skipEndOf: 2 });
  t.after(() => game.close());
  const s = await runAll(game.url, 4, 4, 2500);
  assert.equal(s.rounds.unended, 4, JSON.stringify(s.rounds));
  assert.deepEqual([...new Set(s.rounds.unendedDetail.map((d) => d.round))], [2]);
});

test('a server that only speaks another proto: the errors show in the summary', async (t) => {
  const game = await startFakeGame({ proto: 1 });
  t.after(() => game.close());
  const s = await runAll(game.url, 2, 2, 1500);
  assert.equal(s.playingClients, 0);
  assert.equal(s.errors.unsupported_protocol, 2);
});

test('steady connection: no outages', async (t) => {
  const port = await freePort();
  const stub = await startStub(port);
  t.after(() => stopStub(stub));
  const endAt = Date.now() + 3000;
  const results = await Promise.all([0, 1, 2].map((index) => runClient({ url: `ws://127.0.0.1:${port}/ws`, room: 'r', index, endAt })));
  const s = summarize(results, { url: 'x', clients: 3, duration: 3 });
  assert.equal(s.outages, 0);
  assert.equal(s.server, 'stub');
  assert.equal(s.playingClients, 3, 'the stub echoes strokes right away');
});

test('graceful restart: clients follow `reconnect` and are back quickly', async (t) => {
  const port = await freePort();
  let stub = await startStub(port);
  t.after(() => stopStub(stub));
  const endAt = Date.now() + 8000;
  const running = Promise.all([0, 1, 2].map((index) => runClient({ url: `ws://127.0.0.1:${port}/ws`, room: 'r', index, endAt })));
  await sleep(1500);
  await stopStub(stub); // stub sends {"type":"reconnect"} to every client, then exits
  stub = await startStub(port);
  const s = summarize(await running, { url: 'x', clients: 3, duration: 8 });
  assert.equal(s.affectedClients, 3);
  assert.equal(s.unrecovered, 0);
  assert.ok(s.reasons['server-reconnect'] >= 3, JSON.stringify(s.reasons));
  assert.ok(s.reconnectMs.max < 3000, `max reconnect ${s.reconnectMs.max} ms`);
});

test('silent path (D15): detected after ~5 s of silence, then reconnected', async (t) => {
  const port = await freePort();
  const stub = await startStub(port);
  const proxy = await startProxy(port);
  t.after(async () => { proxy.close(); await stopStub(stub); });
  const endAt = Date.now() + 11000;
  const running = Promise.all([0, 1].map((index) => runClient({ url: `ws://127.0.0.1:${proxy.port}/ws`, room: 'r', index, endAt })));
  await sleep(2000);
  proxy.freezeExisting();
  const s = summarize(await running, { url: 'x', clients: 2, duration: 11 });
  assert.equal(s.affectedClients, 2);
  assert.equal(s.reasons.silent, 2, JSON.stringify(s.reasons));
  for (const o of s.detail) {
    const silentFor = o.detectedAt - o.lastMessageAt;
    assert.ok(silentFor >= RULES.silenceMs - 1100 && silentFor <= RULES.silenceMs + 1500, `detected after ${silentFor} ms of silence`);
    assert.ok(o.reconnectMs !== null && o.reconnectMs < 2000, `reconnect ${o.reconnectMs} ms`);
  }
});

test('CLI: SIGTERM ends the run early and still prints the summary', async (t) => {
  const port = await freePort();
  const stub = await startStub(port);
  t.after(() => stopStub(stub));
  const cli = new URL('../src/probe.js', import.meta.url).pathname;
  const proc = spawn(process.execPath, [cli, '--url', `ws://127.0.0.1:${port}/ws`, '--clients', '4', '--duration', '120'], { stdio: ['ignore', 'pipe', 'ignore'] });
  let out = '';
  proc.stdout.on('data', (d) => { out += d; });
  await sleep(2000);
  const t0 = Date.now();
  proc.kill('SIGTERM');
  const [code] = await once(proc, 'exit');
  assert.equal(code, 0);
  assert.ok(Date.now() - t0 < 2000, 'stopped promptly');
  const s = JSON.parse(out);
  assert.equal(s.clients, 4);
  assert.equal(s.outages, 0);
});
