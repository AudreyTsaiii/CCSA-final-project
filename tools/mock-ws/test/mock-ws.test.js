import { afterEach, beforeEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { checkServerMessage, parseClientMessage } from '../src/contract.js';
import { createMockServer } from '../src/server.js';

const silent = () => {};
const servers = [];
const clients = [];

async function startServer(opts = {}) {
  const s = createMockServer({ port: 0, log: silent, guessEveryMs: 60_000, ...opts });
  await s.start();
  servers.push(s);
  return s;
}

// A test client that records every message and checks it against the contract.
function connect(server) {
  const ws = new WebSocket(server.url);
  const c = {
    ws, msgs: [], invalid: [], playerId: randomUUID(), n: 0, closed: null,
    send: (m) => ws.send(JSON.stringify(m)),
    of: (type) => c.msgs.filter((m) => m.type === type),
    waitFor(pred, ms = 2000) {
      return new Promise((resolve, reject) => {
        const t0 = Date.now();
        const tick = () => {
          const hit = c.msgs.find(pred);
          if (hit) return resolve(hit);
          if (Date.now() - t0 > ms) return reject(new Error('timeout waiting for message'));
          setTimeout(tick, 5);
        };
        tick();
      });
    },
    join(room = 'demo-1', extra = {}) {
      c.send({ type: 'join', proto: 1, room, name: 'P', playerId: c.playerId, ...extra });
      return c.waitFor((m) => m.type === 'state');
    },
    stroke(points = [[0.1, 0.2], [0.3, 0.4]]) {
      const cid = `${c.playerId}:${(c.n += 1)}`;
      c.send({ type: 'stroke', cid, points, color: '#112233', width: 4 });
      return cid;
    },
  };
  ws.on('message', (data) => {
    const m = JSON.parse(data.toString());
    const err = checkServerMessage(m);
    if (err) c.invalid.push(err);
    c.msgs.push(m);
  });
  ws.on('close', (code) => { c.closed = code; });
  clients.push(c);
  return new Promise((resolve) => ws.on('open', () => resolve(c)));
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

afterEach(async () => {
  for (const c of clients) assert.deepEqual(c.invalid, [], 'a received message broke the contract');
  for (const s of servers) assert.deepEqual(s.violations, [], 'the server sent an invalid message');
  for (const c of clients.splice(0)) c.ws.terminate();
  for (const s of servers.splice(0)) await s.stop();
});

describe('contract parsing', () => {
  test('lenient receiver: unknown fields dropped, unknown types ignored', () => {
    const r = parseClientMessage(JSON.stringify({ type: 'chat', text: 'hi', extra: 1 }));
    assert.deepEqual(r.msg, { type: 'chat', text: 'hi' });
    assert.deepEqual(parseClientMessage('{"type":"dance"}'), { ignore: true });
    assert.equal(parseClientMessage('nope').code, 'bad_message');
    assert.equal(parseClientMessage('{"type":"join","proto":2}').code, 'unsupported_protocol');
  });
});

describe('mock-ws', () => {
  let s;
  beforeEach(async () => { s = await startServer(); });

  test('two clients in one room see each other\'s strokes, sender gets the echo', async () => {
    const a = await connect(s);
    const b = await connect(s);
    const st = await a.join();
    assert.equal(st.round, 1);
    assert.equal(st.phase, 'drawing');
    await b.join();
    const cid = a.stroke();
    const atB = await b.waitFor((m) => m.type === 'stroke' && m.cid === cid);
    const atA = await a.waitFor((m) => m.type === 'stroke' && m.cid === cid);
    assert.equal(atB.seq, 1);
    assert.equal(atA.by, a.playerId);
    const cid2 = b.stroke();
    assert.equal((await a.waitFor((m) => m.cid === cid2)).seq, 2);
  });

  test('state replays the strokes after lastSeq; a stale lastSeq gets the whole round', async () => {
    const a = await connect(s);
    await a.join();
    for (let i = 0; i < 3; i++) a.stroke();
    await a.waitFor((m) => m.type === 'stroke' && m.seq === 3);
    const b = await connect(s);
    assert.deepEqual((await b.join('demo-1', { lastSeq: 1 })).strokes.map((x) => x.seq), [2, 3]);
    const c = await connect(s);
    assert.equal((await c.join()).strokes.length, 3);
  });

  test('a duplicate cid is dropped (outbox resend after reconnect)', async () => {
    const a = await connect(s);
    await a.join();
    const cid = a.stroke();
    await a.waitFor((m) => m.cid === cid);
    a.send({ type: 'stroke', cid, points: [[0.5, 0.5]], color: '#000000', width: 2 });
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke' && m.seq === 2);
    assert.equal(a.of('stroke').filter((m) => m.cid === cid).length, 1);
  });

  test('clear bumps seq and empties the replay', async () => {
    const a = await connect(s);
    await a.join();
    a.stroke();
    a.send({ type: 'clear', cid: `${a.playerId}:99` });
    assert.equal((await a.waitFor((m) => m.type === 'clear')).seq, 2);
    const b = await connect(s);
    const st = await b.join();
    assert.equal(st.strokes.length, 0);
    assert.equal(st.seq, 2);
  });

  test('POST /admin/reconnect sends reconnect and closes with 1012; rejoin resumes', async () => {
    const a = await connect(s);
    await a.join();
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    const res = await fetch(`${s.httpUrl}/admin/reconnect`, { method: 'POST' });
    assert.deepEqual(await res.json(), { clients: 1 });
    await a.waitFor((m) => m.type === 'reconnect');
    await sleep(50);
    assert.equal(a.closed, 1012);
    const again = await connect(s);
    again.playerId = a.playerId;
    const st = await again.join('demo-1', { lastSeq: 1 });
    assert.equal(st.strokes.length, 0); // nothing new since seq 1
    assert.equal(st.seq, 1);
  });

  test('errors: not_joined, bad_message, unsupported_protocol, too_large', async () => {
    const a = await connect(s);
    a.send({ type: 'chat', text: 'hi' });
    await a.waitFor((m) => m.code === 'not_joined');
    a.send({ type: 'join', proto: 1, room: 'BAD ROOM', name: 'x', playerId: a.playerId });
    await a.waitFor((m) => m.code === 'bad_message');
    a.send({ type: 'join', proto: 2, room: 'r', name: 'x', playerId: a.playerId });
    await a.waitFor((m) => m.code === 'unsupported_protocol');
    a.ws.send('x'.repeat(17 * 1024));
    await a.waitFor((m) => m.code === 'too_large');
  });

  test('the 9th player gets room_full', async () => {
    for (let i = 0; i < 8; i++) await (await connect(s)).join('full');
    const ninth = await connect(s);
    ninth.send({ type: 'join', proto: 1, room: 'full', name: 'N', playerId: ninth.playerId });
    await ninth.waitFor((m) => m.code === 'room_full');
  });

  test('rate limit: error rate_limited, then close 1008 after 3 violations', async () => {
    const a = await connect(s);
    await a.join();
    a.send({ type: 'chat', text: '1' });
    a.send({ type: 'chat', text: '2' });
    a.send({ type: 'chat', text: '3' });
    await a.waitFor((m) => m.code === 'rate_limited');
    a.send({ type: 'chat', text: '4' });
    a.send({ type: 'chat', text: '5' });
    await sleep(100);
    assert.equal(a.closed, 1008);
  });

  test('admin AI outage pauses the timer and sends ai_status to clients', async () => {
    const a = await connect(s);
    await a.join();
    await fetch(`${s.httpUrl}/admin/ai?available=false`, { method: 'POST' });
    await a.waitFor((m) => m.type === 'ai_status' && m.available === false);
    const b = await connect(s);
    const st = await b.join();
    assert.equal(st.paused, true);
    await b.waitFor((m) => m.type === 'ai_status' && m.available === false); // late joiner told too
    const left = st.timeLeftMs;
    await sleep(120);
    assert.equal((await (await connect(s)).join()).timeLeftMs, left); // frozen
    await fetch(`${s.httpUrl}/admin/ai?available=true`, { method: 'POST' });
    await a.waitFor((m) => m.type === 'ai_status' && m.available === true);
  });
});

describe('rounds and guesses', () => {
  test('a correct guess ends the round and scores 10 + seconds left for connected players', async () => {
    const s = await startServer({ betweenMs: 100 });
    const a = await connect(s);
    const b = await connect(s);
    const st = await a.join();
    await b.join();
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    const res = await fetch(`${s.httpUrl}/admin/guess?room=demo-1`, { method: 'POST' });
    assert.deepEqual(await res.json(), { guessed: true });
    const guess = await a.waitFor((m) => m.type === 'ai_guess');
    assert.equal(guess.guesses[0].label, st.word);
    const end = await b.waitFor((m) => m.type === 'round_end');
    assert.equal(end.reason, 'guessed');
    assert.ok(end.scores.every((x) => x.delta >= 10 && x.score === x.delta));
    const next = await a.waitFor((m) => m.type === 'round_start');
    assert.equal(next.round, 2);
  });

  test('timeout ends the round, then a break, then the next round', async () => {
    const s = await startServer({ roundMs: 150, betweenMs: 100 });
    const a = await connect(s);
    await a.join();
    const end = await a.waitFor((m) => m.type === 'round_end');
    assert.equal(end.reason, 'timeout');
    assert.ok(end.scores.every((x) => x.delta === 0));
    assert.equal((await a.waitFor((m) => m.type === 'round_start')).round, 2);
  });

  test('periodic guesses only once something is drawn; pings every pingMs', async () => {
    const s = await startServer({ guessEveryMs: 50, pCorrect: 0, pingMs: 50 });
    const a = await connect(s);
    await a.join();
    await sleep(150);
    assert.equal(a.of('ai_guess').length, 0);
    a.stroke();
    const g = await a.waitFor((m) => m.type === 'ai_guess');
    assert.equal(g.guesses.length, 3);
    assert.ok(g.guesses[0].confidence >= g.guesses[1].confidence);
    assert.ok(a.of('ping').length >= 2);
  });

  test('no join within joinTimeoutMs closes the socket', async () => {
    const s = await startServer({ joinTimeoutMs: 50 });
    const a = await connect(s);
    await sleep(150);
    assert.equal(a.closed, 1008);
  });
});

