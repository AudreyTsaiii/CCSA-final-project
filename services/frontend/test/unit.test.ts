import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { BACKOFF, backoffDelay } from '../src/backoff.ts';
import { Board } from '../src/board.ts';
import { Countdown, formatClock } from '../src/countdown.ts';
import { CidSource, Outbox } from '../src/outbox.ts';
import { aiCountdown, lobby, roundVerdict } from '../src/lobby.ts';
import { MAX_POINTS, PROTO, isCorrect, parseServerMessage, type PlayerInfo, type StrokeRecord } from '../src/protocol.ts';
import { CHUNK_MS, StrokeBuilder, normalize } from '../src/strokeBuilder.ts';
import { fetchVersion, parseVersion } from '../src/version.ts';

const schema = JSON.parse(readFileSync(new URL('../../../contracts/ws-protocol.schema.json', import.meta.url), 'utf8'));
const ajv = new Ajv2020({ strict: true, allErrors: true });
ajv.addSchema(schema);
function valid(def: string, msg: unknown): void {
  const v = ajv.getSchema(`${schema.$id}#/$defs/${def}`);
  assert.ok(v, def);
  assert.ok(v(msg), `${def}: ${ajv.errorsText(v.errors)}`);
}

const ME = randomUUID();
const rec = (seq: number, by = ME, cid = `${by}:${seq}`): StrokeRecord => ({
  seq, team: 'a', cid, by, points: [[0.1, 0.1]], color: '#141416', width: 4,
});

describe('backoff (D11)', () => {
  test('doubles from 250 ms, caps at 5 s, jitters ±50 %', () => {
    assert.equal(backoffDelay(0, () => 0.5), 250);
    assert.equal(backoffDelay(1, () => 0.5), 500);
    assert.equal(backoffDelay(4, () => 0.5), 4000);
    assert.equal(backoffDelay(10, () => 0.5), BACKOFF.capMs);
    assert.equal(backoffDelay(0, () => 0), 125);
    assert.equal(backoffDelay(10, () => 1), 7500);
  });
  test('spreads clients out', () => {
    const delays = new Set(Array.from({ length: 50 }, () => backoffDelay(3)));
    assert.ok(delays.size > 10);
  });
});

describe('cid and outbox (D5)', () => {
  test('cids match the contract and never repeat', () => {
    const src = new CidSource(ME);
    const a = src.next();
    const b = src.next();
    assert.notEqual(a, b);
    valid('cid', a);
  });

  test('ack removes the entry and earlier entries sent on the same connection', () => {
    const box = new Outbox();
    const src = new CidSource(ME, 0);
    const [c1, c2, c3, c4] = [src.next(), src.next(), src.next(), src.next()];
    box.add({ type: 'clear', cid: c1 }, 0).sentOn = 1; // a duplicate the server dropped
    box.add({ type: 'stroke', cid: c2, points: [[0, 0]], color: '#000000', width: 1 }, 0).sentOn = 2;
    box.add({ type: 'stroke', cid: c3, points: [[0, 0]], color: '#000000', width: 1 }, 0).sentOn = 2;
    box.add({ type: 'stroke', cid: c4, points: [[0, 0]], color: '#000000', width: 1 }, 0);
    assert.equal(box.ack(c3), true);
    assert.deepEqual(box.entries().map((e) => e.msg.cid), [c1, c4]);
    assert.equal(box.ack(c3), false);
  });
});

describe('board', () => {
  test('keeps seq order, ignores duplicates, clear removes older strokes', () => {
    const b = new Board();
    b.add(rec(3));
    b.add(rec(1));
    assert.equal(b.add(rec(3)), false);
    assert.deepEqual(b.strokes.map((s) => s.seq), [1, 3]);
    b.clear(4);
    b.add(rec(5));
    assert.deepEqual(b.strokes.map((s) => s.seq), [5]);
  });

  test('view paints pending strokes on top; a pending clear hides what it saw', () => {
    const b = new Board();
    b.reset([rec(1), rec(2)]);
    const box = new Outbox();
    const pending = { type: 'stroke' as const, cid: `${ME}:9`, points: [[0.5, 0.5]] as [number, number][], color: '#E63946', width: 2 };
    box.add(pending, 2);
    assert.equal(b.view(box.entries()).length, 3);
    box.add({ type: 'clear', cid: `${ME}:10` }, 2);
    b.add(rec(3, randomUUID())); // someone else drew after our clear was queued
    assert.deepEqual(b.view(box.entries()).map((s) => (s as StrokeRecord).seq), [3]);
  });
});

describe('stroke builder', () => {
  test('a tap is one single-point stroke', () => {
    const sb = new StrokeBuilder();
    sb.begin([0.2, 0.2], 0);
    assert.deepEqual(sb.end(10), [[0.2, 0.2]]);
    assert.equal(sb.active, false);
  });

  test('a drag is split every 50 ms, chunks overlap by one point', () => {
    const sb = new StrokeBuilder();
    sb.begin([0, 0], 0);
    assert.equal(sb.move([0.1, 0], 10), null);
    const first = sb.move([0.2, 0], CHUNK_MS);
    assert.deepEqual(first, [[0, 0], [0.1, 0], [0.2, 0]]);
    sb.move([0.3, 0], 60);
    assert.deepEqual(sb.end(70), [[0.2, 0], [0.3, 0]]);
  });

  test('no chunk exceeds 256 points', () => {
    const sb = new StrokeBuilder();
    sb.begin([0, 0], 0);
    let chunk = null;
    for (let i = 1; i < 400 && !chunk; i += 1) chunk = sb.move([i / 1000, 0], 0);
    assert.equal(chunk?.length, MAX_POINTS);
  });

  test('normalize clamps and rounds', () => {
    assert.deepEqual(normalize(-5, 1000, 500, 500), [0, 1]);
    assert.deepEqual(normalize(100, 50, 300, 300), [0.3333, 0.1667]);
  });
});

describe('countdown', () => {
  test('counts down, pauses and resumes', () => {
    const c = new Countdown();
    c.set(10_000, false, 0);
    assert.equal(c.left(3_000), 7_000);
    c.pause(3_000);
    assert.equal(c.left(9_000), 7_000);
    c.resume(9_000);
    assert.equal(c.left(10_000), 6_000);
    assert.equal(c.left(99_000), 0);
    assert.equal(formatClock(6_000), '0:06');
    assert.equal(formatClock(59_001), '1:00');
  });
});

describe('protocol', () => {
  test('client messages this app builds match the contract', () => {
    valid('c2s_join', { type: 'join', proto: PROTO, room: 'demo-1', name: 'Alice', playerId: ME });
    valid('c2s_join', { type: 'join', proto: PROTO, room: 'demo-1', name: 'Alice', playerId: ME, lastSeq: 7 });
    const sb = new StrokeBuilder();
    sb.begin(normalize(10, 10, 512, 512), 0);
    sb.move(normalize(20, 30, 512, 512), 5);
    valid('c2s_stroke', { type: 'stroke', cid: new CidSource(ME).next(), points: sb.end(10), color: '#E63946', width: 20 });
    valid('c2s_clear', { type: 'clear', cid: new CidSource(ME).next() });
    valid('c2s_chat', { type: 'chat', text: 'hi' });
    valid('c2s_pong', { type: 'pong', t: Date.now() });
    valid('c2s_ready', { type: 'ready', ready: true });
    valid('c2s_start', { type: 'start' });
    valid('c2s_team', { type: 'team', team: 'b' });
  });

  test('lenient receiver: unknown types and bad JSON are ignored', () => {
    assert.equal(parseServerMessage('{"type":"future_thing"}'), null);
    assert.equal(parseServerMessage('not json'), null);
    assert.equal(parseServerMessage('{"type":"ping","t":1,"extra":true}')?.type, 'ping');
  });
});

const [P1, P2, P3] = [randomUUID(), randomUUID(), randomUUID()];
const pl = (playerId: string, team: 'a' | 'b' | null, ready = false, connected = true): PlayerInfo => ({
  playerId, name: playerId === ME ? 'Alice' : 'Bob', team, score: 0, ready, connected,
});

describe('lobby', () => {
  test('the host can start once both teams have players and everyone connected is ready', () => {
    const players = [pl(ME, 'a', true), pl(P1, 'b', false), pl(P2, 'b', false, false)];
    const v = lobby({ players, hostId: ME, me: ME, connected: true });
    assert.deepEqual([v.isHost, v.ready, v.readyLabel, v.canStart], [true, true, 'Not ready', false]);
    assert.equal(v.hint, 'waiting for 1 player to get ready');
    players[1] = pl(P1, 'b', true);
    const go = lobby({ players, hostId: ME, me: ME, connected: true });
    assert.deepEqual([go.canStart, go.hint], [true, 'everyone is ready · start when you like']);
    const other = lobby({ players, hostId: ME, me: P1, connected: true });
    assert.deepEqual([other.isHost, other.canStart], [false, false]);
    assert.equal(other.hint, 'everyone is ready · waiting for Alice to start');
    assert.equal(lobby({ players, hostId: ME, me: ME, connected: false }).canStart, false);
  });

  test('one team empty: no start; switching only to a team with room', () => {
    const alone = lobby({ players: [pl(ME, 'a', true)], hostId: ME, me: ME, connected: true });
    assert.equal(alone.canStart, false);
    assert.match(alone.hint, /each team needs at least one player/);
    assert.deepEqual([alone.switchTo, alone.switchLabel], ['b', 'Switch to Team B']);
    const full = [pl(ME, 'a'), pl(P1, 'b'), pl(P2, 'b'), pl(P3, 'b'), pl(randomUUID(), 'b')];
    const v = lobby({ players: full, hostId: ME, me: ME, connected: true });
    assert.deepEqual([v.switchTo, v.switchLabel], [null, 'Team B is full']);
    assert.equal(lobby({ players: [pl(ME, null)], hostId: ME, me: ME, connected: true }).switchTo, null);
  });

  test('the AI countdown during the first seconds of a round', () => {
    assert.equal(aiCountdown(0, 5000), 'the AI starts guessing in 5 s');
    assert.equal(aiCountdown(3200, 5000), 'the AI starts guessing in 2 s');
    assert.equal(aiCountdown(5000, 5000), 'the AI guesses every second');
  });

  test('the AI panel says the round is over, never "keep drawing"', () => {
    assert.equal(roundVerdict('a', 'a'), 'Round over · your team scores!');
    assert.equal(roundVerdict('a', 'b'), 'Round over · Team A got it first');
    assert.equal(roundVerdict('b', null), 'Round over · Team B got it first');
    assert.equal(roundVerdict(null, 'a'), 'Round over · nobody got it');
  });

  test('a guess is right when the top label is the word, case-insensitive', () => {
    assert.equal(isCorrect([{ label: 'Cat', confidence: 0.6 }], 'cat'), true);
    assert.equal(isCorrect([{ label: 'dog', confidence: 0.6 }, { label: 'cat', confidence: 0.3 }], 'cat'), false);
  });
});

describe('release version (demo 4)', () => {
  test('parseVersion accepts image tags only', () => {
    assert.equal(parseVersion({ version: 'a9321c3' }), 'a9321c3');
    assert.equal(parseVersion({ version: ' a9321c3-u1765400000 ' }), 'a9321c3-u1765400000');
    assert.equal(parseVersion({ version: 'a9321c3-dirty-0f3c2b1a' }), 'a9321c3-dirty-0f3c2b1a');
    for (const bad of [null, 'a9321c3', {}, { version: '' }, { version: 7 }, { version: '<b>x</b>' }, { version: 'x'.repeat(65) }]) {
      assert.equal(parseVersion(bad), null, JSON.stringify(bad));
    }
  });
  test('fetchVersion reads /version.json without the cache, null when it is missing or broken', async () => {
    const seen: { url: string; cache?: RequestCache }[] = [];
    const ok = (async (url: string, init?: RequestInit) => {
      seen.push({ url, cache: init?.cache });
      return new Response(JSON.stringify({ version: 'a9321c3' }), { status: 200 });
    }) as typeof fetch;
    assert.equal(await fetchVersion(ok), 'a9321c3');
    assert.deepEqual(seen, [{ url: '/version.json', cache: 'no-store' }]);
    const missing = (async () => new Response('not found', { status: 404 })) as typeof fetch;
    assert.equal(await fetchVersion(missing), null);
    const html = (async () => new Response('<!doctype html>', { status: 200 })) as typeof fetch;
    assert.equal(await fetchVersion(html), null);
    const down = (async () => { throw new TypeError('network'); }) as typeof fetch;
    assert.equal(await fetchVersion(down), null);
  });
});
