// P1-4 acceptance against tools/mock-ws (team mode as revised by C, proto 2), in-process: the
// lobby (ready, switch, the host starts), teammates draw together on a hidden canvas, the AI
// answers every second, a correct answer ends the round, watchers, strokes drawn while
// disconnected appear once and are resent within the server's rate limit.
import { afterEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createMockServer } from '../../../tools/mock-ws/src/server.js';
import { GameClient, type ClientOptions } from '../src/client.ts';
import type { ServerMsg } from '../src/protocol.ts';

type Mock = ReturnType<typeof createMockServer>;
const servers: Mock[] = [];
const clients: GameClient[] = [];

afterEach(async () => {
  for (const c of clients.splice(0)) c.close();
  for (const s of servers.splice(0)) await s.stop();
});

async function mock(opts: Record<string, unknown> = {}): Promise<Mock> {
  const s = createMockServer({
    port: 0, log: () => {}, pCorrect: 0, aiDelayMs: 0, snapshotMs: 30, aiAnswerMs: 20, roundMs: 10_000, ...opts,
  });
  await s.start();
  servers.push(s);
  return s;
}

type Player = ReturnType<typeof player>;
function player(server: Mock, name: string, extra: Partial<ClientOptions> = {}) {
  const msgs: ServerMsg[] = [];
  const c = new GameClient({
    url: server.url, room: 'demo-1', name, playerId: randomUUID(),
    random: () => 1, onMessage: (m) => msgs.push(m), ...extra,
  });
  clients.push(c);
  return {
    c, msgs,
    errors: () => msgs.filter((m) => m.type === 'error'),
    has: (type: ServerMsg['type'], pred: (m: never) => boolean = () => true) =>
      msgs.some((m) => m.type === type && pred(m as never)),
  };
}

async function until(pred: () => boolean, ms = 3000, what = 'condition'): Promise<void> {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) throw new Error(`timeout waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

/** Joins in order: teams alternate a, b, a, b; the first is the host. */
async function joinAll(...ps: Player[]): Promise<void> {
  for (const p of ps) {
    p.c.start();
    await until(() => p.c.joined, 3000, 'join');
  }
}

/** Everyone presses ready, the host (the first) starts: round 1 of a match. */
async function startMatch(...ps: Player[]): Promise<void> {
  await joinAll(...ps);
  for (const p of ps) assert.equal(p.c.ready(true), true);
  await until(() => ps.every((p) => p.has('players', (m: { players: { ready: boolean }[] }) =>
    m.players.length === ps.length && m.players.every((x) => x.ready))), 3000, 'all ready');
  assert.equal(ps[0].c.isHost, true);
  assert.equal(ps[0].c.startMatch(), true);
  await until(() => ps.every((p) => p.c.phase === 'drawing'), 3000, 'round 1');
}

const line = (y: number) => ({ points: [[0.1, y], [0.9, y]] as [number, number][], color: '#141416', width: 4 });
const cidsOn = (c: GameClient) => c.board.strokes.map((s) => s.cid);

describe('P1-4 client against the mock server (team mode)', () => {
  test('lobby: teams alternate, the first is the host, only the host starts once everyone is ready', async () => {
    const s = await mock({ chatsPerSec: 100 }); // ready and start count as chat
    const [a1, b1, a2] = [player(s, 'Alice'), player(s, 'Bob'), player(s, 'Chen')];
    await joinAll(a1, b1, a2);
    assert.deepEqual([a1.c.team, b1.c.team, a2.c.team], ['a', 'b', 'a']);
    assert.deepEqual([a1.c.phase, a1.c.canDraw, a1.c.isHost, b1.c.hostId], ['waiting', false, true, a1.c.playerId]);
    assert.equal(a2.c.switchTeam('b'), true);
    await until(() => a2.c.team === 'b', 3000, 'switch');
    a1.c.ready(true);
    await until(() => a1.has('players', (m: { players: { ready: boolean }[] }) => m.players.some((x) => x.ready)), 3000, 'ready');
    a1.c.startMatch();
    await until(() => a1.errors().some((e) => e.type === 'error' && e.code === 'not_ready'), 3000, 'not_ready');
    b1.c.ready(true);
    a2.c.ready(true);
    b1.c.startMatch();
    await until(() => b1.errors().some((e) => e.type === 'error' && e.code === 'not_host'), 3000, 'not_host');
    await until(() => a1.has('players', (m: { players: { ready: boolean }[] }) => m.players.every((x) => x.ready)), 3000, 'all ready');
    a1.c.startMatch();
    await until(() => [a1, b1, a2].every((p) => p.c.phase === 'drawing' && p.c.canDraw), 3000, 'match');
    assert.deepEqual(s.violations, []);
  });

  test('teammates draw together on a canvas the other team never sees', async () => {
    const s = await mock();
    const [a1, b1, a2] = [player(s, 'Alice'), player(s, 'Bob'), player(s, 'Chen')];
    await startMatch(a1, b1, a2);
    a1.c.stroke(line(0.2));
    a2.c.stroke(line(0.6));
    await until(() => a1.c.board.strokes.length === 2 && a2.c.board.strokes.length === 2
      && a1.c.outbox.size === 0 && a2.c.outbox.size === 0, 3000, 'strokes');
    assert.deepEqual(cidsOn(a1.c), cidsOn(a2.c));
    a2.c.clear();
    await until(() => a1.c.board.strokes.length === 0, 3000, 'clear');
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(b1.c.board.strokes.length, 0);
    assert.equal(b1.has('stroke'), false, 'team b never sees team a\'s canvas');
    assert.deepEqual([...a1.errors(), ...b1.errors(), ...a2.errors()], []);
  });

  test('the AI answers about every second while the canvas changes; a right answer wins the round', async () => {
    const s = await mock({ betweenMs: 100 });
    const [a, b] = [player(s, 'Alice'), player(s, 'Bob')];
    await startMatch(a, b);
    a.c.stroke(line(0.5));
    await until(() => a.has('ai_guess'), 3000, 'first guess');
    const g = a.msgs.find((m) => m.type === 'ai_guess');
    assert.ok(g && g.type === 'ai_guess' && g.team === 'a' && g.guesses.length === 3);
    assert.equal(b.has('ai_guess'), false, 'b drew nothing: no snapshot, and a\'s guesses are hidden');
    s.forceGuess('demo-1', 'a');
    a.c.stroke(line(0.7));
    await until(() => a.has('round_end'), 3000, 'round_end');
    const end = a.msgs.find((m) => m.type === 'round_end');
    assert.ok(end && end.type === 'round_end' && end.winner === 'a' && end.teamScores.a === 1);
    assert.deepEqual([...a.errors(), ...b.errors()], []);
  });

  test('a player who comes during a match watches, then gets a team back in the lobby', async () => {
    const s = await mock({ roundMs: 300, matchRounds: 1 });
    const [a, b] = [player(s, 'Alice'), player(s, 'Bob')];
    await startMatch(a, b);
    const w = player(s, 'Wen');
    await joinAll(w);
    assert.deepEqual([w.c.team, w.c.phase, w.c.canDraw], [null, 'drawing', false]);
    await until(() => w.has('match_end') && w.c.team !== null, 3000, 'back in the lobby');
    assert.deepEqual([w.c.phase, a.c.phase], ['waiting', 'waiting']);
  });

  test('after the mock asks to reconnect, strokes drawn while disconnected appear once', async () => {
    const s = await mock();
    const [a, b, a2] = [player(s, 'Alice'), player(s, 'Bob'), player(s, 'Chen')];
    await startMatch(a, b, a2);
    a.c.stroke(line(0.1));
    await until(() => a2.c.board.strokes.length === 1, 3000, 'first stroke');

    s.reconnectAll('test: pod going away');
    await until(() => a.c.status === 'reconnecting', 3000, 'disconnect');
    a.c.stroke(line(0.3)); // drawn while offline: queued
    a.c.stroke(line(0.5));
    assert.equal(a.c.outbox.size, 2);
    assert.equal(a.c.board.view(a.c.outbox.entries()).length, 3, 'painted locally at once');

    await until(() => a2.c.board.strokes.length === 3 && a.c.outbox.size === 0, 5000, 'resend');
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(new Set(cidsOn(a2.c)).size, 3, 'no duplicates');
    assert.deepEqual(cidsOn(a.c), cidsOn(a2.c));
    assert.deepEqual(a.errors(), []);
  });

  test('a long outage: the outbox is resent at 20 per second, under the server\'s limit of 30', async () => {
    const s = await mock({ roundMs: 30_000 });
    const [a, b, a2] = [player(s, 'Alice'), player(s, 'Bob'), player(s, 'Chen')];
    await startMatch(a, b, a2);
    s.reconnectAll('test: long outage');
    await until(() => a.c.status === 'reconnecting', 3000, 'disconnect');
    for (let i = 0; i < 45; i += 1) a.c.stroke(line(i / 50));
    const t0 = Date.now();
    await until(() => a.c.status === 'connected', 5000, 'reconnect');
    await until(() => a2.c.board.strokes.length === 45 && a.c.outbox.size === 0, 8000, 'resend');
    assert.ok(Date.now() - t0 >= 1900, 'three batches of at most 20');
    assert.deepEqual(a.errors(), [], 'never rate_limited');
    assert.equal(new Set(cidsOn(a2.c)).size, 45);
  });

  test('a silently dead socket is detected by the heartbeat and nothing is lost', async () => {
    const s = await mock({ pingMs: 100 });
    const [a, b, a2] = [player(s, 'Alice', { heartbeatMs: 400 }), player(s, 'Bob'), player(s, 'Chen')];
    await startMatch(a, b, a2);
    a.c.simulateSilentDeath(); // the server still gets what we send, we hear nothing back
    a.c.stroke(line(0.5)); // its echo is lost
    await until(() => a.c.status === 'reconnecting', 3000, 'heartbeat timeout');
    await until(() => a.c.status === 'connected' && a.c.outbox.size === 0, 5000, 'reconnect');
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(a2.c.board.strokes.length, 1);
    assert.deepEqual(cidsOn(a.c), cidsOn(a2.c));
  });

  test('a clear made while a teammate was away is applied (the whole canvas on reconnect)', async () => {
    const s = await mock();
    const [a, b, a2] = [player(s, 'Alice'), player(s, 'Bob'), player(s, 'Chen', { heartbeatMs: 400 })];
    await startMatch(a, b, a2);
    a.c.stroke(line(0.2));
    b.c.stroke(line(0.4)); // the other team's seq numbers interleave
    await until(() => a2.c.board.strokes.length === 1, 3000, 'stroke');
    a2.c.simulateSilentDeath();
    a.c.clear();
    a.c.stroke(line(0.7));
    await until(() => a.c.board.strokes.length === 1 && a.c.outbox.size === 0, 3000, 'clear + stroke');
    await until(() => a2.c.status === 'connected' && a2.c.board.strokes.length === 1
      && a2.c.board.strokes[0].cid === a.c.board.strokes[0].cid, 5000, 'replay');
  });

  test('another tab of the same player takes the seat (4001): this one stops reconnecting', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    await joinAll(a);
    const again = player(s, 'Alice', { playerId: a.c.playerId });
    await joinAll(again);
    await until(() => a.c.status === 'replaced', 3000, 'replaced');
    await new Promise((r) => setTimeout(r, 600));
    assert.equal(a.c.status, 'replaced');
    assert.equal(again.c.status, 'connected');
  });

  test('a connection attempt that never opens is retried with backoff', async () => {
    const attempts: number[] = [];
    const s = await mock();
    let n = 0;
    const a = player(s, 'Alice', {
      connectTimeoutMs: 100,
      random: () => 0.5,
      createSocket: (url) => {
        attempts.push(Date.now());
        n += 1;
        // first two attempts go to a black hole (never open), then the real server
        return new WebSocket(n <= 2 ? 'ws://10.255.255.1:9/ws' : url) as never;
      },
    });
    a.c.start();
    await until(() => a.c.joined, 5000, 'join after retries');
    assert.equal(attempts.length, 3);
    assert.ok(attempts[2] - attempts[1] >= attempts[1] - attempts[0] - 20, 'delay grows');
  });
});
