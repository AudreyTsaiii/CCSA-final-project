// Unit and contract tests without Redis (these run in CI).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { parseClient, checkServer, readServer, MAX_FRAME_BYTES } from '../src/contract.ts';
import { createLimiter } from '../src/ratelimit.ts';
import { due, guessScore, isCorrectGuess, loadWords, pickWord, timeLeftMs } from '../src/room.ts';
import { loadConfig } from '../src/config.ts';
import { createLogger } from '../src/logger.ts';
import { seqOf } from '../src/game.ts';

const fixtures = new URL('../../../contracts/fixtures/', import.meta.url);
type Line = { ch: string; dir?: string; msg?: { type: string }; why?: string; expect?: string };
const lines = (sub: string): Line[] =>
  readdirSync(new URL(sub, fixtures))
    .filter((f) => f.endsWith('.jsonl'))
    .flatMap((f) => readFileSync(new URL(sub + f, fixtures), 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l) as Line));

test('contract: every valid client message in the fixtures is accepted', () => {
  const c2s = lines('').filter((l) => l.ch === 'ws' && l.dir === 'c2s');
  assert.ok(c2s.length > 5);
  for (const l of c2s) {
    const r = parseClient(JSON.stringify(l.msg));
    assert.equal(r.ok, true, JSON.stringify(l.msg));
  }
});

test('contract: invalid client messages in the fixtures are rejected (only extra fields are dropped instead)', () => {
  const bad = lines('invalid/').filter((l) => l.ch === 'ws' && l.dir === 'c2s');
  assert.ok(bad.length > 5);
  for (const l of bad) {
    const r = parseClient(JSON.stringify(l.msg));
    const extra = l.expect?.startsWith('additionalProperties ');
    if (extra) {
      // a sender must not send it, but a lenient receiver accepts it without the field
      const field = l.expect!.split(' ')[2]!;
      assert.equal(r.ok, true, l.why);
      if (r.ok) assert.ok(!(field in r.msg), `${field} was kept`);
      continue;
    }
    assert.equal(r.ok, false, l.why);
    if (!r.ok && !r.ignore) assert.ok(['bad_message', 'unsupported_protocol'].includes(r.code), `${l.why}: ${r.code}`);
  }
});

test('contract: lenient receiver drops unknown fields and ignores unknown types', () => {
  for (const l of lines('lenient/').filter((x) => x.ch === 'ws' && x.dir === 'c2s')) {
    const r = parseClient(JSON.stringify(l.msg));
    if (l.expect === 'ignored') assert.equal(r.ok === false && r.ignore === true, true, l.why);
    else {
      assert.equal(r.ok, true, l.why);
      if (r.ok) assert.ok(!('pressure' in r.msg), 'unknown field kept');
    }
  }
});

test('contract: the server messages in the fixtures pass the strict check used by the tests', () => {
  for (const l of lines('').filter((x) => x.ch === 'ws' && x.dir === 's2c')) assert.equal(checkServer(l.msg!), null, JSON.stringify(l.msg));
});

test('contract: Pub/Sub messages are read leniently (fixtures replayed as input)', () => {
  type PubSubLine = Line & { msg?: { origin: string; msg: { type: string; [k: string]: unknown } } };
  for (const l of lines('').filter((x) => x.ch === 'pubsub') as PubSubLine[]) {
    const m = readServer(l.msg!.msg);
    assert.ok(m, JSON.stringify(l.msg));
    assert.equal(checkServer(m), null);
  }
  for (const l of lines('lenient/').filter((x) => x.ch === 'pubsub') as PubSubLine[]) {
    const m = readServer(l.msg!.msg);
    if (l.expect === 'ignored') assert.equal(m, null, l.why);
    else {
      assert.ok(m, l.why);
      assert.equal(checkServer(m), null, `unknown fields kept: ${JSON.stringify(m)}`);
    }
  }
  assert.equal(readServer(null), null);
  assert.equal(readServer({ type: 'ping', t: 1 }), null); // per-connection types never come over Pub/Sub
});

test('parseClient: protocol version, JSON, size and type errors', () => {
  const join = { type: 'join', proto: 1, room: 'r1', name: 'A', playerId: '0b5e4a1c-1f2d-4c3b-9a8e-7d6c5b4a3f21' };
  const code = (text: string) => {
    const r = parseClient(text);
    return r.ok ? 'ok' : r.ignore ? 'ignored' : r.code;
  };
  assert.equal(code(JSON.stringify(join)), 'ok');
  assert.equal(code(JSON.stringify({ ...join, proto: 2 })), 'unsupported_protocol');
  assert.equal(code(JSON.stringify({ ...join, proto: undefined })), 'unsupported_protocol');
  assert.equal(code('{not json'), 'bad_message');
  assert.equal(code('[1]'), 'bad_message');
  assert.equal(code('{"type":5}'), 'bad_message');
  assert.equal(code('{"type":"dance"}'), 'ignored');
  assert.equal(code(JSON.stringify({ type: 'chat', text: 'x'.repeat(MAX_FRAME_BYTES) })), 'too_large');
  assert.equal(code(JSON.stringify({ type: 'chat', text: '' })), 'bad_message');
});

test('rate limit: 30 draw / s and 2 chat / s; the 3rd violation within 10 s closes', () => {
  const limit = createLimiter();
  for (let i = 0; i < 30; i++) assert.equal(limit('draw', 1000), 'ok');
  assert.equal(limit('draw', 1000), 'limited');
  assert.equal(limit('draw', 1999), 'limited');
  assert.equal(limit('draw', 2000), 'ok'); // the first 30 left the window
  const chat = createLimiter();
  assert.equal(chat('chat', 0), 'ok');
  assert.equal(chat('chat', 10), 'ok');
  assert.equal(chat('chat', 20), 'limited');
  assert.equal(chat('chat', 30), 'limited');
  assert.equal(chat('chat', 40), 'close');
  const slow = createLimiter();
  slow('chat', 0);
  slow('chat', 0);
  assert.equal(slow('chat', 0), 'limited');
  assert.equal(slow('chat', 0), 'limited');
  assert.equal(slow('chat', 11_000), 'ok'); // a new window, earlier violations expired
  slow('chat', 11_000);
  assert.equal(slow('chat', 11_000), 'limited');
  const frames = createLimiter();
  for (let i = 0; i < 100; i++) assert.equal(frames('frame', 5), 'ok');
  assert.equal(frames('frame', 5), 'limited'); // any frame, even an invalid one, counts
});

test('room rules: score, guess match, timer actions, word choice', () => {
  assert.equal(guessScore(61_000, 30_000), 10 + 31);
  assert.equal(guessScore(1000, 5000), 10); // never negative
  assert.equal(isCorrectGuess(' Cat ', 'cat'), true);
  assert.equal(isCorrectGuess('dog', 'cat'), false);
  assert.equal(due({ round: 1, phase: 'drawing', deadlineMs: 100 }, 99), null);
  assert.equal(due({ round: 1, phase: 'drawing', deadlineMs: 100 }, 100), 'end');
  assert.equal(due({ round: 1, phase: 'between', deadlineMs: 100 }, 150), 'start');
  assert.equal(timeLeftMs({ round: 1, phase: 'drawing', deadlineMs: 100 }, 150), 0);
  const words = loadWords();
  assert.equal(words.length, 50);
  assert.ok(words.includes('ice cream'));
  for (let i = 0; i < 200; i++) assert.notEqual(pickWord(words, 'cat'), 'cat');
  assert.equal(pickWord(['a', 'b'], 'a', () => 0.99), 'b');
});

test('config: REDIS_URL required, integers checked, no default hosts', () => {
  assert.throws(() => loadConfig({}), /REDIS_URL/);
  const cfg = loadConfig({ REDIS_URL: 'redis://127.0.0.1:16379', POD_NAME: 'p1' });
  assert.equal(cfg.port, 8080);
  assert.equal(cfg.roundMs, 60_000);
  assert.equal(cfg.breakMs, 5000);
  assert.deepEqual([cfg.pgEnabled, cfg.pgConfigured], [true, false]); // required, so unready without PGHOST
  assert.equal(loadConfig({ REDIS_URL: 'x', PG_DISABLED: '1' }).pgEnabled, false);
  assert.throws(() => loadConfig({ REDIS_URL: 'x', SNAPSHOT_INTERVAL_MS: 'fast' }), /SNAPSHOT_INTERVAL_MS/);
  assert.throws(() => loadConfig({ REDIS_URL: 'x', POD_NAME: 'a/b' }), /POD_NAME/);
});

test('log lines match the contract log line', () => {
  const out: string[] = [];
  const log = createLogger({ pod: 'p1', component: 'game-server', version: 'v1', level: 'info' }, (s) => out.push(s));
  log('debug', 'hidden');
  log('info', 'hello', { room: 'r1' });
  assert.equal(out.length, 1);
  const line = JSON.parse(out[0]!) as Record<string, string>;
  assert.deepEqual([line.level, line.msg, line.pod, line.component, line.version, line.room], ['info', 'hello', 'p1', 'game-server', 'v1', 'r1']);
  assert.equal(new Date(line.ts!).toISOString(), line.ts);
});

test('seqOf reads the seq of a stored stroke', () => {
  assert.equal(seqOf('{"seq":42,"cid":"x"}'), 42);
  assert.equal(seqOf('garbage'), 0);
});
