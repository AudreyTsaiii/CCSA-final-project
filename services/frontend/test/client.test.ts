// P1-4 acceptance against tools/mock-ws (team mode, proto 2), in-process: teammates draw
// together on a hidden canvas, the relay passes, the last drawer submits, the AI answers, a
// correct answer ends the round, strokes drawn while disconnected appear once.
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
  const s = createMockServer({ port: 0, log: () => {}, pCorrect: 0, aiDelayMs: 30, submitGapMs: 0, ...opts });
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

/** Joins in order: teams alternate a, b, a, b (T1). */
async function joinAll(...ps: Player[]): Promise<void> {
  for (const p of ps) {
    p.c.start();
    await until(() => p.c.joined, 3000, 'join');
  }
}

const line = (y: number) => ({ points: [[0.1, y], [0.9, y]] as [number, number][], color: '#141416', width: 4 });
const cidsOn = (c: GameClient) => c.board.strokes.map((s) => s.cid);

describe('P1-4 client against the mock server (team mode)', () => {
  test('teammates share a canvas the other team never sees; only the drawer draws', async () => {
    const s = await mock();
    const a1 = player(s, 'Alice');
    const b1 = player(s, 'Bob');
    const a2 = player(s, 'Chen');
    await joinAll(a1, b1, a2);
    assert.deepEqual([a1.c.team, b1.c.team, a2.c.team], ['a', 'b', 'a']);
    await until(() => a1.c.myTurn, 3000, 'Alice drawing');
    assert.equal(a2.c.myTurn, false);
    a1.c.stroke(line(0.2));
    a1.c.stroke(line(0.6));
    await until(() => a2.c.board.strokes.length === 2 && a1.c.outbox.size === 0, 3000, 'strokes');
    assert.deepEqual(cidsOn(a1.c), cidsOn(a2.c));
    a1.c.clear();
    await until(() => a2.c.board.strokes.length === 0, 3000, 'clear');
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(b1.c.board.strokes.length, 0);
    assert.equal(b1.has('stroke'), false, 'team b never sees team a\'s canvas');
    assert.deepEqual([...a1.errors(), ...b1.errors(), ...a2.errors()], []);
    assert.deepEqual(s.violations, []);
  });

  test('relay: pass, the last drawer submits, AI answers, a right answer wins the round', async () => {
    const s2 = await mock({ roundMs: 10_000, betweenMs: 100 });
    const qs = [player(s2, 'Alice'), player(s2, 'Bob'), player(s2, 'Chen'), player(s2, 'Dana')];
    await joinAll(...qs);
    // round 1 started before anyone joined: Alice and Bob draw alone; wait for a fresh round
    s2.forceGuess('demo-1', 'a');
    const first = qs[0];
    first.c.stroke(line(0.5));
    await until(() => first.c.board.strokes.length === 1, 3000, 'stroke');
    assert.ok(first.c.lastDrawer, 'a relay of one: Alice is the last drawer');
    assert.equal(first.c.submit(), true);
    await until(() => first.has('round_end'), 3000, 'round_end');
    const end = first.msgs.find((m) => m.type === 'round_end');
    assert.ok(end && end.type === 'round_end' && end.winner === 'a' && end.teamScores.a === 1);
    assert.ok(first.has('submitted') && first.has('ai_guess'));
    // round 2: both teams have 2 players, shuffled
    await until(() => qs.every((p) => p.c.turn?.round === 2), 8000, 'round 2 turns');
    const team = qs.filter((p) => p.c.team === 'a');
    const d0 = team.find((p) => p.c.myTurn)!;
    const d1 = team.find((p) => p !== d0)!;
    assert.equal(d0.c.turn!.order.length, 2);
    assert.equal(d0.c.submit(), false, 'the first drawer cannot submit');
    d0.c.stroke(line(0.3));
    await until(() => d1.c.board.strokes.length === 1, 3000, 'first leg stroke');
    assert.equal(d0.c.pass(), true);
    await until(() => d1.c.myTurn && d1.c.lastDrawer, 3000, 'pass');
    assert.equal(d1.c.turn!.cause, 'pass');
    d1.c.stroke(line(0.7));
    await until(() => d1.c.board.strokes.length === 2, 3000, 'second leg stroke');
    assert.equal(d1.c.submit(), true);
    await until(() => d1.has('ai_guess', (m: { round: number }) => m.round === 2), 3000, 'wrong answer');
    s2.forceGuess('demo-1', 'a');
    d1.c.submit();
    await until(() => d0.has('round_end', (m: { round: number; winner: string }) => m.round === 2 && m.winner === 'a'), 3000, 'win');
    assert.deepEqual(qs.flatMap((p) => p.errors()), []);
  });

  test('after the mock asks to reconnect, strokes drawn while disconnected appear once', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    const b = player(s, 'Bob');
    const a2 = player(s, 'Chen');
    await joinAll(a, b, a2);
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
    assert.ok(a.c.myTurn, 'a short blip keeps the turn');
    assert.deepEqual(a.errors(), []);
  });

  test('a silently dead socket is detected by the heartbeat and nothing is lost', async () => {
    const s = await mock({ pingMs: 100 });
    const a = player(s, 'Alice', { heartbeatMs: 400 });
    const b = player(s, 'Bob');
    const a2 = player(s, 'Chen');
    await joinAll(a, b, a2);
    a.c.simulateSilentDeath(); // the server still gets what we send, we hear nothing back
    a.c.stroke(line(0.5)); // its echo is lost
    await until(() => a.c.status === 'reconnecting', 3000, 'heartbeat timeout');
    await until(() => a.c.status === 'connected' && a.c.outbox.size === 0, 5000, 'reconnect');
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(a2.c.board.strokes.length, 1);
    assert.deepEqual(cidsOn(a.c), cidsOn(a2.c));
  });

  test('a clear made while a teammate was away is applied (full replay on reconnect)', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    const b = player(s, 'Bob');
    const a2 = player(s, 'Chen', { heartbeatMs: 400 });
    await joinAll(a, b, a2);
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
