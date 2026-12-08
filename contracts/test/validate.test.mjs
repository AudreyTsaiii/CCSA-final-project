// The acceptance criterion of P0.5-1: the validator passes on the real contracts and
// FAILS when a fixture or schema is broken. Each case copies contracts/ to a temp dir,
// breaks one thing and runs validate.mjs on the copy.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync, appendFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = join(dirname(fileURLToPath(import.meta.url)), '..');
const validator = join(here, 'validate.mjs');
const P = '0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21';

function run(dir) {
  return spawnSync(process.execPath, [validator, dir], { encoding: 'utf8' });
}

function withCopy(change) {
  const tmp = mkdtempSync(join(tmpdir(), 'contracts-'));
  try {
    cpSync(here, tmp, { recursive: true, filter: (src) => !src.includes('node_modules') });
    change(tmp);
    return run(tmp);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

const editFile = (dir, rel, fn) => writeFileSync(join(dir, rel), fn(readFileSync(join(dir, rel), 'utf8')));
const addLine = (dir, rel, obj) => appendFileSync(join(dir, rel), `${typeof obj === 'string' ? obj : JSON.stringify(obj)}\n`);

test('the contracts as committed are valid', () => {
  const r = run(here);
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /contracts: \d+ valid, \d+ invalid/);
});

test('an invalid line in a valid fixture fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/session-basic.jsonl', { ch: 'ws', dir: 'c2s', msg: { type: 'stroke', cid: 'x', points: [], color: 'red', width: 0 } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /session-basic\.jsonl:\d+: should be valid/);
});

test('a line that is not JSON, or not an object, fails', () => {
  const r = withCopy((d) => {
    addLine(d, 'fixtures/errors.jsonl', '{not json');
    addLine(d, 'fixtures/errors.jsonl', 'null');
  });
  assert.equal(r.status, 1);
  assert.match(r.stderr, /not JSON/);
  assert.match(r.stderr, /must be a JSON object/);
});

test('an unknown message type in a valid fixture fails', () => {
  const r = withCopy((d) => addLine(d, 'fixtures/errors.jsonl', { ch: 'ws', dir: 's2c', msg: { type: 'hello' } }));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /no schema definition .*s2c_hello/);
});

test('a misspelt fixture field fails instead of validating undefined', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'typo in the fixture', expect: 'type ', ch: 'http', key: 'GET /internal/rooms', valu: { activeRooms: 1 } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /missing "value"/);
});

test('a non-string channel or key fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/ai-pipeline.jsonl', { ch: 'pubsub', channel: ['room:demo-1'], msg: { origin: 'game-server/p', msg: { type: 'ai_status', available: true } } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /bad channel/);
});

test('an "invalid" fixture that actually passes fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'oops, this one is fine', expect: 'type /t', ch: 'ws', dir: 'c2s', msg: { type: 'pong', t: 1 } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /should be INVALID/);
});

test('an invalid fixture rejected for another reason than its expect fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'width 0', expect: 'minimum /width', ch: 'ws', dir: 'c2s', msg: { type: 'stroke', cid: `${P}:1`, points: [[0.1, 0.2]], color: 'red', width: 4 } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /rejected, but not for "minimum \/width"/);
});

test('an invalid fixture without expect, or a required error without its property, fails', () => {
  const r = withCopy((d) => {
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'no expect', ch: 'ws', dir: 'c2s', msg: { type: 'pong' } });
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'no property', expect: 'required ', ch: 'ws', dir: 'c2s', msg: { type: 'pong' } });
  });
  assert.equal(r.status, 1);
  assert.match(r.stderr, /needs "expect"/);
  assert.match(r.stderr, /must name the property/);
});

test('a message type without any valid example fails coverage', () => {
  const r = withCopy((d) =>
    editFile(d, 'fixtures/session-basic.jsonl', (s) => s.split('\n').filter((l) => !l.includes('"type":"pong"')).join('\n')),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /coverage: no valid fixture for .*c2s_pong/);
});

test('removing a branch from a direction entry point fails', () => {
  const r = withCopy((d) =>
    editFile(d, 'ws-protocol.schema.json', (s) => s.replace('{ "$ref": "#/$defs/c2s_pong" }', '{ "$ref": "#/$defs/c2s_chat" }')),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /clientMessage/);
});

test('an ai_guess published by a game-server fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/ai-pipeline.jsonl', {
      ch: 'pubsub',
      channel: 'room:demo-1',
      msg: { origin: 'game-server/p', msg: { type: 'ai_guess', round: 1, team: 'a', seq: 1, guesses: [{ label: 'a', confidence: 0.1 }, { label: 'b', confidence: 0.1 }, { label: 'c', confidence: 0.1 }] } },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /aiGuessEnvelope/);
});

test('a schema change that breaks the fixtures fails', () => {
  const r = withCopy((d) => editFile(d, 'ws-protocol.schema.json', (s) => s.replace('"maximum": 20', '"maximum": 10')));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /should be valid/);
});

test('a schema that does not compile fails', () => {
  const r = withCopy((d) => editFile(d, 'ai-stream.schema.json', (s) => s.replace('"type": "object"', '"type": "objekt"')));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /schemas do not compile/);
});

test('wrong histogram buckets, an empty metric list, or services.md out of sync fail', () => {
  let r = withCopy((d) => editFile(d, 'metrics.json', (s) => s.replace('0.15, ', '')));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /histogramBuckets/);
  r = withCopy((d) => editFile(d, 'metrics.json', (s) => JSON.stringify({ ...JSON.parse(s), metrics: [] })));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /non-empty/);
  r = withCopy((d) => editFile(d, 'services.md', (s) => s.replace('`drawguess_reconnects_total`, ', '')));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /the game-server row does not list drawguess_reconnects_total/);
});

test('a metric with the wrong type or service fails', () => {
  let r = withCopy((d) =>
    editFile(d, 'metrics.json', (s) => s.replace('"name": "drawguess_stroke_fanout_seconds", "type": "histogram"', '"name": "drawguess_stroke_fanout_seconds", "type": "gauge"')),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /only histograms, end in _seconds/);
  r = withCopy((d) =>
    editFile(d, 'metrics.json', (s) => s.replace('"name": "drawguess_ws_connections", "type": "gauge", "service": "game-server"', '"name": "drawguess_ws_connections", "type": "gauge", "service": "ai-inference"')),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /row (does not list|lists) drawguess_ws_connections/);
});

test('expect is matched against the definition picked by type, not other oneOf branches', () => {
  // An empty chat also fails the join branch of clientMessage with "required proto".
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/ws.jsonl', { why: 'empty chat', expect: 'required  proto', ch: 'ws', dir: 'c2s', msg: { type: 'chat', text: '' } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /rejected, but not for "required  proto"/);
});

test('a malformed line cannot hide behind "expect": "ignored"', () => {
  const r = withCopy((d) => {
    addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'null msg', expect: 'ignored', ch: 'ws', dir: 's2c', msg: null });
    addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'no type', expect: 'ignored', ch: 'ws', dir: 's2c', msg: { x: 1 } });
    addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'no origin', expect: 'ignored', ch: 'pubsub', channel: 'room:demo-1', msg: { msg: { type: 'hint' } } });
  });
  assert.equal(r.status, 1);
  assert.equal((r.stderr.match(/malformed: /g) ?? []).length, 3);
});

test("receivers strip with removeAdditional: true; 'all' would lose player data", async () => {
  // Regression: 'all' also strips inside playerList's `contains`, leaving players as {connected}.
  const { default: Ajv2020 } = await import('ajv/dist/2020.js');
  const strip = (mode) => {
    const ajv = new Ajv2020({ strict: true, allErrors: true, removeAdditional: mode });
    for (const f of ['ws-protocol.schema.json', 'ai-stream.schema.json', 'services.schema.json']) {
      ajv.addSchema(JSON.parse(readFileSync(join(here, f), 'utf8')));
    }
    const msg = { type: 'players', hostId: P, players: [{ playerId: P, name: 'A', team: 'a', score: 1, connected: true, ready: false, avatar: 'x' }] };
    ajv.getSchema('https://drawguess.local/contracts/ws-protocol.schema.json#/$defs/s2c_players')(msg);
    return msg.players[0];
  };
  assert.deepEqual(strip(true), { playerId: P, name: 'A', team: 'a', score: 1, connected: true, ready: false });
  assert.deepEqual(strip('all'), { connected: true });
  assert.match(readFileSync(validator, 'utf8'), /makeAjv\(\{ removeAdditional: true \}\)/);
});

test('Pub/Sub expect is matched against the envelope and the inner message chosen by type', () => {
  // ai_status with a wrong type also fails the ping branch with "required /msg t".
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/redis-and-services.jsonl', {
      why: 'available as a string',
      expect: 'required /msg t',
      ch: 'pubsub',
      channel: 'room:demo-1',
      msg: { origin: 'game-server/p', msg: { type: 'ai_status', available: 'no' } },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /rejected, but not for "required \/msg t"/);
});

test('"oneOf /msg" only counts for an unknown type; a known type must fail its own definition', () => {
  // ping without t is a known server type: the reason is "required /msg t", not "oneOf /msg".
  const r = withCopy((d) =>
    addLine(d, 'fixtures/invalid/redis-and-services.jsonl', {
      why: 'ping without t',
      expect: 'oneOf /msg',
      ch: 'pubsub',
      channel: 'room:demo-1',
      msg: { origin: 'game-server/p', msg: { type: 'ping' } },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /rejected, but not for "oneOf \/msg"/);
});

test('a direction entry point looser than the type definition is caught by the negative examples', () => {
  const r = withCopy((d) =>
    editFile(d, 'ws-protocol.schema.json', (s) =>
      s.replace('{ "$ref": "#/$defs/c2s_chat" }', '{ "type": "object", "properties": { "type": { "const": "chat" } }, "required": ["type"] }'),
    ),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /clientMessage accepts it, though c2s_chat rejects it/);
});

test('loosening aiGuessEnvelope is caught by the worker negative example', () => {
  const r = withCopy((d) =>
    editFile(d, 'ai-stream.schema.json', (s) =>
      s.replace('"msg": { "$ref": "ws-protocol.schema.json#/$defs/s2c_ai_guess" }', '"msg": { "$ref": "ws-protocol.schema.json#/$defs/serverMessage" }'),
    ),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /aiGuessEnvelope accepts it/);
});

test('a Pub/Sub lenient line without an inner msg is reported, not a crash', () => {
  const r = withCopy((d) => addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'no msg', ch: 'pubsub', channel: 'room:demo-1', msg: { origin: 'game-server/p' } }));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /malformed: the envelope is an object with a msg/);
  assert.doesNotMatch(r.stderr, /TypeError/);
});

test('a lenient ai_guess out of order fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/lenient/unknown-fields.jsonl', {
      why: 'extra field, wrong order',
      ch: 'ws',
      dir: 's2c',
      msg: { type: 'ai_guess', round: 1, team: 'a', seq: 1, guesses: [{ label: 'a', confidence: 0.1 }, { label: 'b', confidence: 0.5 }, { label: 'c', confidence: 0 }], model: 'v2' },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /best first/);
});

test('a log ts that is not a real date fails', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/services.jsonl', { ch: 'log', value: { ts: '2026-02-30T12:00:00.000Z', level: 'info', msg: 'x', pod: 'p', component: 'game-server', version: 'v' } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /not a real date and time/);
});

test('removing an architecture §8 metric from both metrics.json and services.md fails', () => {
  const r = withCopy((d) => {
    editFile(d, 'metrics.json', (s) => {
      const m = JSON.parse(s);
      m.metrics = m.metrics.filter((x) => x.name !== 'drawguess_ai_queue_pending');
      return JSON.stringify(m);
    });
    editFile(d, 'services.md', (s) => s.replace(', `drawguess_ai_queue_pending`', ''));
  });
  assert.equal(r.status, 1);
  assert.match(r.stderr, /missing drawguess_ai_queue_pending/);
});

test('guesses out of order fail', () => {
  const r = withCopy((d) =>
    addLine(d, 'fixtures/session-basic.jsonl', {
      ch: 'ws',
      dir: 's2c',
      msg: { type: 'ai_guess', round: 1, team: 'a', seq: 1, guesses: [{ label: 'a', confidence: 0.1 }, { label: 'b', confidence: 0.5 }, { label: 'c', confidence: 0 }] },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /best first/);
});

// A chat message padded to an exact serialized size (UTF-8 bytes of the JSON).
function chatOfBytes(n) {
  const base = { type: 'chat', by: P, name: 'Alice', text: '', ts: 1, pad: '' };
  const fixed = Buffer.byteLength(JSON.stringify(base));
  return { ...base, text: 'x', pad: 'y'.repeat(n - fixed - 1) };
}

test('the 16 KB frame limit is exact: 16384 bytes pass, 16385 fail (also for lenient lines)', () => {
  assert.equal(Buffer.byteLength(JSON.stringify(chatOfBytes(16384))), 16384);
  const ok = withCopy((d) => addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'at the limit', ch: 'ws', dir: 's2c', msg: chatOfBytes(16384) }));
  assert.equal(ok.status, 0, ok.stderr);
  const bad = withCopy((d) => addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'one byte over', ch: 'ws', dir: 's2c', msg: chatOfBytes(16385) }));
  assert.equal(bad.status, 1);
  assert.match(bad.stderr, /malformed: 16385 bytes: larger than one 16384-byte WebSocket frame/);
});

test('stray files, empty invalid/ or lenient/ folders fail', () => {
  let r = withCopy((d) => writeFileSync(join(d, 'fixtures/notes.txt'), 'x'));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /unexpected file/);
  r = withCopy((d) => {
    for (const f of ['ws.jsonl', 'boundaries.jsonl', 'redis-and-services.jsonl']) writeFileSync(join(d, 'fixtures/invalid', f), '');
  });
  assert.equal(r.status, 1);
  assert.match(r.stderr, /no invalid fixtures/);
});

test('lenient fixtures: no unknown field, or an unknown type not marked ignored, fails', () => {
  let r = withCopy((d) =>
    addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'nothing extra', ch: 'ws', dir: 'c2s', msg: { type: 'pong', t: 1 } }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /strict validation should reject it/);
  r = withCopy((d) => addLine(d, 'fixtures/lenient/unknown-fields.jsonl', { why: 'new type', ch: 'ws', dir: 'c2s', msg: { type: 'wave' } }));
  assert.equal(r.status, 1);
  assert.match(r.stderr, /mark the line "expect": "ignored"/);
});

test('a WebSocket example larger than one 16 KB frame fails', () => {
  const points = Array.from({ length: 256 }, () => [0.123456789012345, 0.987654321098765]);
  const strokes = Array.from({ length: 4 }, (_, i) => ({ seq: i + 1, team: 'a', cid: `${P}:${i}`, by: P, points, color: '#000000', width: 4 }));
  const r = withCopy((d) =>
    addLine(d, 'fixtures/session-basic.jsonl', {
      ch: 'ws',
      dir: 's2c',
      msg: { type: 'state', room: 'demo-1', you: { playerId: P, team: 'a' }, round: 1, matchRound: 1, matchRounds: 5, word: 'cat', phase: 'drawing', timeLeftMs: 1, paused: false, players: [], teamScores: { a: 0, b: 0 }, strokes, seq: 4, aiDelayMs: 5000, hostId: P },
    }),
  );
  assert.equal(r.status, 1);
  assert.match(r.stderr, /larger than one 16384-byte WebSocket frame/);
});

// Size caps checked directly against the schema (too large for readable fixtures).
test('size caps: 256 points and 2000 strokes are the limits', async () => {
  const { default: Ajv2020 } = await import('ajv/dist/2020.js');
  const ajv = new Ajv2020({ strict: true, allErrors: true });
  for (const f of ['ws-protocol.schema.json', 'ai-stream.schema.json', 'services.schema.json']) {
    ajv.addSchema(JSON.parse(readFileSync(join(here, f), 'utf8')));
  }
  const def = (n) => ajv.getSchema(`https://drawguess.local/contracts/ws-protocol.schema.json#/$defs/${n}`);
  const stroke = (n) => ({ type: 'stroke', cid: `${P}:1`, points: Array.from({ length: n }, () => [0.5, 0.5]), color: '#000000', width: 4 });
  assert.equal(def('c2s_stroke')(stroke(256)), true);
  assert.equal(def('c2s_stroke')(stroke(257)), false);
  const rec = { seq: 1, team: 'a', cid: `${P}:1`, by: P, points: [[0.5, 0.5]], color: '#000000', width: 4 };
  const state = (n) => ({ type: 'state', room: 'demo-1', you: { playerId: P, team: 'a' }, round: 1, matchRound: 1, matchRounds: 5, word: 'cat', phase: 'drawing', timeLeftMs: 1, paused: false, players: [], teamScores: { a: 0, b: 0 }, strokes: Array(n).fill(rec), seq: n, aiDelayMs: 5000, hostId: P });
  assert.equal(def('s2c_state')(state(2000)), true);
  assert.equal(def('s2c_state')(state(2001)), false);
});

test('length limits added by the contracts sit at their boundaries', async () => {
  const { default: Ajv2020 } = await import('ajv/dist/2020.js');
  const ajv = new Ajv2020({ strict: true, allErrors: true });
  for (const f of ['ws-protocol.schema.json', 'ai-stream.schema.json', 'services.schema.json']) {
    ajv.addSchema(JSON.parse(readFileSync(join(here, f), 'utf8')));
  }
  const v = (file, name, value) => ajv.getSchema(`https://drawguess.local/contracts/${file}#/$defs/${name}`)(value);
  const s = (n) => 'a'.repeat(n);
  const pair = (file, name, make, max) => {
    assert.equal(v(file, name, make(max)), true, `${name} at ${max}`);
    assert.equal(v(file, name, make(max + 1)), false, `${name} at ${max + 1}`);
  };
  pair('ws-protocol.schema.json', 's2c_round_start', (n) => ({ type: 'round_start', round: 1, matchRound: 1, matchRounds: 5, word: s(n), durationMs: 1, aiDelayMs: 5000 }), 64);
  const g = (n) => ({ type: 'ai_guess', round: 1, team: 'a', seq: 1, guesses: [{ label: s(n), confidence: 1 }, { label: 'b', confidence: 0 }, { label: 'c', confidence: 0 }] });
  pair('ws-protocol.schema.json', 's2c_ai_guess', g, 64);
  pair('ws-protocol.schema.json', 's2c_reconnect', (n) => ({ type: 'reconnect', reason: s(n) }), 200);
  pair('ws-protocol.schema.json', 's2c_error', (n) => ({ type: 'error', code: 'bad_message', message: s(n) }), 200);
  pair('ws-protocol.schema.json', 's2c_chat', (n) => ({ type: 'chat', by: P, name: 'A', text: s(n), ts: 1 }), 200);
  pair('ai-stream.schema.json', 'deadEntry', (n) => ({ room: 'r', team: 'a', round: '1', seq: '1', enqueuedAt: '1', reason: s(n) }), 200);
  pair('ws-protocol.schema.json', 'c2s_clear', (n) => ({ type: 'clear', cid: `${P}:${'1'.repeat(n)}` }), 15);
  assert.equal(v('ws-protocol.schema.json', 'c2s_clear', { type: 'clear', cid: `${P}:0` }), true);
});
