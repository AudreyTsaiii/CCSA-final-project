import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { BACKOFF, backoffDelay } from '../src/backoff.ts';
import { Board } from '../src/board.ts';
import { Countdown, formatClock } from '../src/countdown.ts';
import { CidSource, Outbox } from '../src/outbox.ts';
import { MAX_POINTS, PROTO, parseServerMessage, type StrokeRecord } from '../src/protocol.ts';
import { CHUNK_MS, StrokeBuilder, normalize } from '../src/strokeBuilder.ts';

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
  seq, cid, by, points: [[0.1, 0.1]], color: '#141416', width: 4,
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

  test('a replay with a gap means a clear happened while away', () => {
    const b = new Board();
    b.reset([rec(1), rec(2)]);
    b.applyReplay(2, 5, [rec(4), rec(5)]); // seq 3 was a clear
    assert.deepEqual(b.strokes.map((s) => s.seq), [4, 5]);
    b.applyReplay(5, 7, [rec(6), rec(7)]); // no gap: just appended
    assert.deepEqual(b.strokes.map((s) => s.seq), [4, 5, 6, 7]);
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
  });

  test('lenient receiver: unknown types and bad JSON are ignored', () => {
    assert.equal(parseServerMessage('{"type":"future_thing"}'), null);
    assert.equal(parseServerMessage('not json'), null);
    assert.equal(parseServerMessage('{"type":"ping","t":1,"extra":true}')?.type, 'ping');
  });
});
