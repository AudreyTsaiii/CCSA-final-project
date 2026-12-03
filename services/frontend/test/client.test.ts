// P1-4 acceptance against tools/mock-ws, in-process: two clients draw together, AI guesses
// arrive, a correct guess ends the round, strokes drawn while disconnected appear once.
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
  const s = createMockServer({ port: 0, log: () => {}, guessEveryMs: 60_000, ...opts });
  await s.start();
  servers.push(s);
  return s;
}

function player(server: Mock, name: string, extra: Partial<ClientOptions> = {}) {
  const msgs: ServerMsg[] = [];
  const c = new GameClient({
    url: server.url, room: 'demo-1', name, playerId: randomUUID(),
    random: () => 1, onMessage: (m) => msgs.push(m), ...extra,
  });
  clients.push(c);
  return { c, msgs, errors: () => msgs.filter((m) => m.type === 'error') };
}

async function until(pred: () => boolean, ms = 3000, what = 'condition'): Promise<void> {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) throw new Error(`timeout waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

const line = (y: number) => ({ points: [[0.1, y], [0.9, y]] as [number, number][], color: '#141416', width: 4 });
const cidsOn = (c: GameClient) => c.board.strokes.map((s) => s.cid);

describe('P1-4 client against the mock server', () => {
  test('two players draw together and see the same strokes in the same order', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    const b = player(s, 'Bob');
    a.c.start();
    b.c.start();
    await until(() => a.c.joined && b.c.joined, 3000, 'join');
    a.c.stroke(line(0.2));
    b.c.stroke(line(0.4));
    a.c.stroke(line(0.6));
    await until(() => a.c.board.strokes.length === 3 && b.c.board.strokes.length === 3, 3000, 'strokes');
    assert.deepEqual(cidsOn(a.c), cidsOn(b.c));
    assert.equal(a.c.outbox.size, 0);
    a.c.clear();
    await until(() => b.c.board.strokes.length === 0, 3000, 'clear');
    assert.deepEqual([...a.errors(), ...b.errors()], []);
    assert.deepEqual(s.violations, []);
  });

  test('AI guesses arrive and a correct guess ends the round', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    a.c.start();
    await until(() => a.c.joined, 3000, 'join');
    a.c.stroke(line(0.5));
    await until(() => a.c.board.strokes.length === 1, 3000, 'stroke');
    assert.equal(s.forceGuess('demo-1'), true);
    await until(() => a.msgs.some((m) => m.type === 'round_end'), 3000, 'round_end');
    const guess = a.msgs.find((m) => m.type === 'ai_guess');
    const end = a.msgs.find((m) => m.type === 'round_end');
    assert.ok(guess && guess.type === 'ai_guess' && guess.guesses.length > 0);
    assert.ok(end && end.type === 'round_end' && end.reason === 'guessed');
  });

  test('after the mock asks to reconnect, strokes drawn while disconnected appear once', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    const b = player(s, 'Bob');
    a.c.start();
    b.c.start();
    await until(() => a.c.joined && b.c.joined, 3000, 'join');
    a.c.stroke(line(0.1));
    await until(() => b.c.board.strokes.length === 1, 3000, 'first stroke');

    s.reconnectAll('test: pod going away');
    await until(() => a.c.status === 'reconnecting', 3000, 'disconnect');
    a.c.stroke(line(0.3)); // drawn while offline: queued
    a.c.stroke(line(0.5));
    assert.equal(a.c.outbox.size, 2);
    assert.equal(a.c.board.view(a.c.outbox.entries()).length, 3, 'painted locally at once');

    await until(() => b.c.board.strokes.length === 3 && a.c.outbox.size === 0, 5000, 'resend');
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(new Set(cidsOn(b.c)).size, 3, 'no duplicates');
    assert.deepEqual(cidsOn(a.c), cidsOn(b.c));
    assert.deepEqual(s.rooms.get('demo-1').strokes.length, 3);
  });

  test('a silently dead socket is detected by the heartbeat and nothing is lost', async () => {
    const s = await mock({ pingMs: 100 });
    const a = player(s, 'Alice', { heartbeatMs: 400 });
    const b = player(s, 'Bob');
    a.c.start();
    b.c.start();
    await until(() => a.c.joined && b.c.joined, 3000, 'join');
    a.c.simulateSilentDeath(); // the server still gets what we send, we hear nothing back
    a.c.stroke(line(0.5)); // its echo is lost
    await until(() => a.c.status === 'reconnecting', 3000, 'heartbeat timeout');
    await until(() => a.c.status === 'connected' && a.c.outbox.size === 0, 5000, 'reconnect');
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(b.c.board.strokes.length, 1);
    assert.deepEqual(cidsOn(a.c), cidsOn(b.c));
  });

  test('a clear made while a player was away is applied on replay', async () => {
    const s = await mock();
    const a = player(s, 'Alice');
    const b = player(s, 'Bob', { heartbeatMs: 400 });
    a.c.start();
    b.c.start();
    await until(() => a.c.joined && b.c.joined, 3000, 'join');
    a.c.stroke(line(0.2));
    await until(() => b.c.board.strokes.length === 1, 3000, 'stroke');
    b.c.simulateSilentDeath();
    a.c.clear();
    a.c.stroke(line(0.7));
    await until(() => b.c.status === 'connected' && b.c.board.strokes.length === 1 && b.c.lastSeq === 3, 5000, 'replay');
    assert.deepEqual(cidsOn(b.c), cidsOn(a.c));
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
