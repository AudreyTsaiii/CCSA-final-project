// Unit tests without Redis (these run in CI): guess generation, contract conformance,
// configuration checks.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { makeGuesses, confidences } from '../src/guess.js';
import { LABELS } from '../src/labels.js';
import { checkGuessEnvelope, checkSnapshotEntry } from '../src/contract.js';
import { startFakeAi, readEntry } from '../src/fake-ai.js';

// Deterministic pseudo-random numbers (mulberry32), so the tests are repeatable.
function seeded(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const envelope = (guesses) => ({ origin: 'ai-inference/fake-ai-1', msg: { type: 'ai_guess', round: 3, team: 'a', seq: 42, guesses } });

test('P_CORRECT=1: the secret word is always the top guess', () => {
  const rng = seeded(1);
  for (let i = 0; i < 200; i++) {
    const g = makeGuesses({ word: 'cat', pCorrect: 1, rng });
    assert.equal(g[0].label, 'cat');
    assert.equal(g.filter((x) => x.label === 'cat').length, 1);
  }
});

test('P_CORRECT=0, or no word: the secret word is never guessed', () => {
  const rng = seeded(2);
  for (let i = 0; i < 200; i++) {
    assert.ok(!makeGuesses({ word: 'cat', pCorrect: 0, rng }).some((x) => x.label === 'cat'));
    assert.equal(makeGuesses({ word: null, pCorrect: 1, rng }).length, 3);
  }
});

test('P_CORRECT=0.3 hits the word about 30 % of the time', () => {
  const rng = seeded(3);
  let hits = 0;
  for (let i = 0; i < 5000; i++) if (makeGuesses({ word: 'cat', pCorrect: 0.3, rng })[0].label === 'cat') hits++;
  assert.ok(hits > 1350 && hits < 1650, `hits=${hits}`);
});

test('every guess list is 3 distinct labels, best first, and passes the contract', () => {
  const rng = seeded(4);
  for (let i = 0; i < 2000; i++) {
    const word = i % 3 === 0 ? 'a-word-not-in-the-list' : LABELS[i % LABELS.length];
    const g = makeGuesses({ word, pCorrect: 0.5, rng });
    assert.equal(g.length, 3);
    assert.equal(new Set(g.map((x) => x.label)).size, 3);
    for (let j = 1; j < 3; j++) assert.ok(g[j - 1].confidence >= g[j].confidence);
    assert.ok(g.reduce((s, x) => s + x.confidence, 0) <= 1);
    assert.equal(checkGuessEnvelope(envelope(g)), null);
  }
});

test('confidences stay in 0..1 even for extreme random values', () => {
  for (const r of [0, 0.999999]) {
    const c = confidences(() => r);
    assert.ok(c.every((x) => x >= 0 && x <= 1), String(c));
    assert.ok(c[0] >= c[1] && c[1] >= c[2]);
  }
});

test('the envelope check rejects what the worker must never send', () => {
  const g = makeGuesses({ word: 'cat', pCorrect: 1, rng: seeded(5) });
  assert.notEqual(checkGuessEnvelope({ ...envelope(g), origin: 'game-server/p' }), null);
  assert.notEqual(checkGuessEnvelope(envelope(g.slice(0, 2))), null);
  assert.notEqual(checkGuessEnvelope(envelope(g).msg), null); // bare message, no envelope
});

test('snapshot entries from the contract fixtures are read as the contract says', () => {
  const dir = new URL('../../../contracts/fixtures/', import.meta.url);
  const lines = (sub) =>
    readdirSync(new URL(sub, dir))
      .filter((f) => f.endsWith('.jsonl'))
      .flatMap((f) => readFileSync(new URL(sub + f, dir), 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)))
      .filter((l) => l.ch === 'stream' && l.key === 'ai:snapshots');
  const valid = lines('');
  const invalid = lines('invalid/');
  assert.ok(valid.length > 0 && invalid.length > 0);
  for (const l of valid) assert.equal(checkSnapshotEntry(l.fields), null);
  for (const l of invalid) assert.notEqual(checkSnapshotEntry(l.fields), null, l.why);
});

test('P_CORRECT=0 never guesses the word, whatever its case (the game-server compares case-insensitively)', () => {
  const rng = seeded(6);
  for (let i = 0; i < 500; i++) {
    const g = makeGuesses({ word: 'Cat', pCorrect: 0, rng });
    assert.ok(!g.some((x) => x.label.toLowerCase() === 'cat'), JSON.stringify(g));
  }
});

test('stream entries are read leniently: unknown fields ignored (contract lenient fixture)', () => {
  const lenient = readFileSync(new URL('../../../contracts/fixtures/lenient/unknown-fields.jsonl', import.meta.url), 'utf8')
    .split('\n')
    .filter(Boolean)
    .map((l) => JSON.parse(l))
    .filter((l) => l.ch === 'stream' && l.key === 'ai:snapshots');
  assert.ok(lenient.length > 0);
  for (const l of lenient) {
    const flat = Object.entries(l.fields).flat();
    const { entry, error } = readEntry(flat);
    assert.equal(error, undefined, l.why);
    assert.equal(entry.room, l.fields.room);
    assert.equal(entry.seqNumber, Number(l.fields.seq));
  }
  assert.match(readEntry(['room', 'demo-1', 'team', 'a', 'round', '1', 'seq', '99999999999999999999', 'enqueuedAt', '1']).error, /too large/);
  assert.ok(readEntry(['room', 'R!', 'round', '1']).error);
  // a proto 1 entry (no team) is invalid: acknowledged and skipped, never answered
  assert.ok(readEntry(['room', 'demo-1', 'round', '1', 'seq', '5', 'enqueuedAt', '1']).error);
  assert.ok(readEntry(['room', 'demo-1', 'team', 'c', 'round', '1', 'seq', '5', 'enqueuedAt', '1']).error);
  assert.equal(readEntry(['room', 'demo-1', 'team', 'b', 'round', '1', 'seq', '5', 'enqueuedAt', '1']).entry.team, 'b');
});

test('bad configuration is refused before connecting', () => {
  assert.throws(() => startFakeAi({}), /redisUrl/);
  const url = 'redis://127.0.0.1:1';
  assert.throws(() => startFakeAi({ redisUrl: url, mode: 'fast' }), /mode/);
  for (const pCorrect of [2, -0.1, null, true, '0.5', NaN]) {
    assert.throws(() => startFakeAi({ redisUrl: url, pCorrect }), /pCorrect/, String(pCorrect));
  }
  assert.throws(() => startFakeAi({ redisUrl: url, delayMs: -1 }), /delayMs/);
  assert.throws(() => startFakeAi({ redisUrl: url, delayMs: 600_001 }), /delayMs/);
  assert.throws(() => startFakeAi({ redisUrl: url, pod: 'a/b' }), /pod/);
});
