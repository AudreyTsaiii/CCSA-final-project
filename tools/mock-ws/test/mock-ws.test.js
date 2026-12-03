import { afterEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { checkServerMessage, parseClientMessage } from '../src/contract.js';
import { createMockServer } from '../src/server.js';

const silent = () => {};
const servers = [];
const clients = [];

async function startServer(opts = {}) {
  const s = createMockServer({ port: 0, log: silent, pCorrect: 0, aiDelayMs: 20, submitGapMs: 0, ...opts });
  await s.start();
  servers.push(s);
  return s;
}

let cidBase = 0; // a reconnected client must not reuse its old cids (they would be dropped)

// A test client that records every message and checks it against the contract.
function connect(server, playerId = randomUUID()) {
  const ws = new WebSocket(server.url);
  const c = {
    ws, msgs: [], invalid: [], playerId, n: (cidBase += 1000), closed: null, team: null,
    send: (m) => ws.send(JSON.stringify(m)),
    of: (type) => c.msgs.filter((m) => m.type === type),
    cid: () => `${c.playerId}:${(c.n += 1)}`,
    waitFor(pred, ms = 3000) {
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
    async join(room = 'demo-1', extra = {}) {
      c.send({ type: 'join', proto: 2, room, name: 'P', playerId: c.playerId, ...extra });
      const st = await c.waitFor((m) => m.type === 'state');
      c.team = st.you.team;
      return st;
    },
    stroke(points = [[0.1, 0.2], [0.3, 0.4]]) {
      const cid = c.cid();
      c.send({ type: 'stroke', cid, points, color: '#112233', width: 4 });
      return cid;
    },
    pass() { c.send({ type: 'pass', cid: c.cid() }); },
    submit() { c.send({ type: 'submit', cid: c.cid() }); },
    turnAfter(round, pred = () => true) {
      return c.waitFor((m) => m.type === 'turn' && m.round === round && pred(m));
    },
    lastTurn() { return c.of('turn').at(-1); },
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

/** Players joined in order a, b, a, b, ... (T1); waits for the next round so all are in the relay. */
async function teamsInNewRound(s, n, room = 'demo-1') {
  const ps = [];
  for (let i = 0; i < n; i += 1) {
    const p = await connect(s);
    await p.join(room);
    ps.push(p);
  }
  const start = await ps[0].waitFor((m) => m.type === 'round_start' && m.round >= 2, 5000);
  return { ps, round: start.round, a: ps.filter((p) => p.team === 'a'), b: ps.filter((p) => p.team === 'b') };
}

/** The player of `team` who is drawing now, per the latest turn message. */
function drawerOf(players, round) {
  const t = players[0].of('turn').filter((m) => m.round === round).at(-1);
  return players.find((p) => p.playerId === t.drawer);
}

afterEach(async () => {
  for (const c of clients) assert.deepEqual(c.invalid, [], 'a received message broke the contract');
  for (const s of servers) assert.deepEqual(s.violations, [], 'the server sent an invalid message');
  for (const c of clients.splice(0)) c.ws.terminate();
  for (const s of servers.splice(0)) await s.stop();
});

describe('contract parsing', () => {
  test('lenient receiver: unknown fields dropped, unknown types ignored, proto 2 only', () => {
    const r = parseClientMessage(JSON.stringify({ type: 'chat', text: 'hi', extra: 1 }));
    assert.deepEqual(r.msg, { type: 'chat', text: 'hi' });
    assert.deepEqual(parseClientMessage('{"type":"dance"}'), { ignore: true });
    assert.equal(parseClientMessage('nope').code, 'bad_message');
    assert.equal(parseClientMessage('{"type":"join","proto":1}').code, 'unsupported_protocol');
  });
});

describe('teams and hidden canvases', () => {
  test('players alternate between teams; a reconnecting player keeps the team', async () => {
    const s = await startServer();
    const p = [];
    for (let i = 0; i < 3; i += 1) p.push(await connect(s));
    const teams = [];
    for (const c of p) teams.push((await c.join()).you.team);
    assert.deepEqual(teams, ['a', 'b', 'a']);
    const players = p[2].of('players').at(-1).players;
    assert.deepEqual(players.map((x) => x.team).sort(), ['a', 'a', 'b']);
    p[1].ws.close();
    await sleep(50);
    const again = await connect(s, p[1].playerId);
    assert.equal((await again.join()).you.team, 'b');
  });

  test('strokes reach the drawer\'s team only; others may not draw', async () => {
    const s = await startServer();
    const a1 = await connect(s);
    const st = await a1.join(); // first in the room: a relay of one, drawing at once
    assert.equal(st.turn, null);
    const t = await a1.turnAfter(1);
    assert.deepEqual([t.drawer, t.index, t.cause, t.order.length], [a1.playerId, 0, 'round_start', 1]);
    const b1 = await connect(s);
    await b1.join();
    const a2 = await connect(s);
    const st2 = await a2.join();
    assert.equal(st2.turn, null); // T7: joined mid-round, not in this round's order
    const cid = a1.stroke();
    const seen = await a2.waitFor((m) => m.type === 'stroke' && m.cid === cid);
    assert.equal(seen.team, 'a');
    assert.equal((await a1.waitFor((m) => m.cid === cid)).seq, 1);
    await sleep(50);
    assert.equal(b1.of('stroke').length, 0, 'team b never sees team a\'s canvas');
    a2.stroke();
    await a2.waitFor((m) => m.code === 'not_your_turn');
  });

  test('state replays only the own canvas after lastSeq; clear empties it', async () => {
    const s = await startServer();
    const a = await connect(s);
    await a.join();
    const b = await connect(s);
    await b.join();
    for (let i = 0; i < 3; i += 1) a.stroke();
    b.stroke();
    await a.waitFor((m) => m.type === 'stroke' && m.seq === 3);
    await b.waitFor((m) => m.type === 'stroke' && m.seq === 4);
    const a2 = await connect(s, a.playerId);
    assert.deepEqual((await a2.join('demo-1', { lastSeq: 1 })).strokes.map((x) => x.seq), [2, 3]);
    const b2 = await connect(s, b.playerId);
    assert.deepEqual((await b2.join()).strokes.map((x) => x.seq), [4]);
    a2.send({ type: 'clear', cid: a2.cid() });
    const clr = await a2.waitFor((m) => m.type === 'clear');
    assert.deepEqual([clr.seq, clr.team], [5, 'a']);
    const a3 = await connect(s, a.playerId);
    const st = await a3.join();
    assert.deepEqual([st.strokes.length, st.seq], [0, 5]);
  });

  test('a duplicate cid is dropped silently (outbox resend after reconnect)', async () => {
    const s = await startServer();
    const a = await connect(s);
    await a.join();
    const cid = a.stroke();
    await a.waitFor((m) => m.cid === cid);
    a.send({ type: 'stroke', cid, points: [[0.5, 0.5]], color: '#000000', width: 2 });
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke' && m.seq === 2);
    assert.equal(a.of('stroke').filter((m) => m.cid === cid).length, 1);
    assert.equal(a.of('error').length, 0);
  });
});

describe('relay turns', () => {
  test('order shuffled at round start; a turn times out after roundMs / size; last keeps the rest', async () => {
    const s = await startServer({ roundMs: 600, betweenMs: 30 });
    const { a, round } = await teamsInNewRound(s, 4);
    const first = await a[0].turnAfter(round, (m) => m.index === 0);
    assert.equal(first.order.length, 2);
    assert.equal(first.cause, 'round_start');
    assert.equal(first.durationMs, 300);
    const second = await a[0].turnAfter(round, (m) => m.index === 1);
    assert.equal(second.cause, 'timeout');
    assert.equal(second.drawer, first.order[1]);
    assert.ok(second.durationMs <= 300 && second.durationMs > 200, `last drawer gets the rest: ${second.durationMs}`);
  });

  test('pass starts the next turn at once; the last drawer cannot pass; others not at all', async () => {
    const s = await startServer({ roundMs: 4000, betweenMs: 30 });
    const { a, b, round } = await teamsInNewRound(s, 4, 'relay');
    void b;
    await a[0].turnAfter(round);
    const d0 = drawerOf(a, round);
    const other = a.find((p) => p !== d0);
    other.pass();
    await other.waitFor((m) => m.code === 'not_your_turn');
    d0.pass();
    const t = await a[0].turnAfter(round, (m) => m.index === 1);
    assert.equal(t.cause, 'pass');
    assert.equal(t.drawer, other.playerId);
    assert.ok(t.durationMs > 3000, 'saved time goes to the last drawer');
    other.pass();
    await other.waitFor((m) => m.code === 'cannot_pass');
  });

  test('a drawer gone for leftGraceMs is skipped; a gone last drawer hands submitting back', async () => {
    const s = await startServer({ roundMs: 4000, betweenMs: 30, leftGraceMs: 80 });
    const { a, round } = await teamsInNewRound(s, 4, 'leave');
    await a[0].turnAfter(round);
    const d0 = drawerOf(a, round);
    const last = a.find((p) => p !== d0);
    last.ws.close();
    await sleep(150); // gone for good, but not drawing yet
    d0.pass(); // the next drawer has left: they leave the order, d0 is now the last drawer
    const t = await d0.turnAfter(round, (m) => m.cause === 'left');
    assert.deepEqual([t.order, t.index, t.drawer], [[d0.playerId], 0, d0.playerId]);
    d0.stroke();
    d0.submit();
    await d0.waitFor((m) => m.type === 'submitted');
  });

  test('a reconnect blip shorter than leftGraceMs keeps the turn', async () => {
    const s = await startServer({ roundMs: 4000, leftGraceMs: 300 });
    const a = await connect(s);
    await a.join();
    await a.turnAfter(1);
    await fetch(`${s.httpUrl}/admin/reconnect`, { method: 'POST' });
    await sleep(50);
    const back = await connect(s, a.playerId);
    const st = await back.join('demo-1', { lastSeq: 0 });
    assert.equal(st.turn.drawer, a.playerId);
    await sleep(400);
    assert.equal(back.of('turn').length, 0, 'no new turn after the grace period');
    back.stroke();
    await back.waitFor((m) => m.type === 'stroke');
  });
});

describe('submissions and the winner', () => {
  test('only the last drawer submits; checks; submitted and ai_guess go to the team only', async () => {
    const s = await startServer({ submitGapMs: 300, aiDelayMs: 50 });
    const a = await connect(s);
    await a.join();
    const b = await connect(s);
    await b.join();
    a.submit();
    await a.waitFor((m) => m.code === 'empty_canvas');
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    a.submit();
    const sub = await a.waitFor((m) => m.type === 'submitted');
    assert.deepEqual([sub.team, sub.seq, sub.by], ['a', 2, a.playerId]);
    a.submit();
    await a.waitFor((m) => m.code === 'submit_pending');
    const g = await a.waitFor((m) => m.type === 'ai_guess');
    assert.deepEqual([g.team, g.seq, g.guesses.length], ['a', 2, 3]);
    a.submit();
    await a.waitFor((m) => m.code === 'submit_too_soon');
    await sleep(50);
    assert.equal(b.of('submitted').length + b.of('ai_guess').length, 0, 'hidden from team b');
    const st = await (await connect(s, a.playerId)).join();
    assert.equal(st.pendingSubmit, null);
  });

  test('the earliest correct submission wins, even if a later one is answered first', async () => {
    const s = await startServer({ aiDelayMs: 300, betweenMs: 5000 });
    const a = await connect(s);
    await a.join();
    const b = await connect(s);
    await b.join();
    a.stroke();
    b.stroke();
    await b.waitFor((m) => m.type === 'stroke');
    await a.waitFor((m) => m.type === 'stroke');
    a.submit();
    await a.waitFor((m) => m.type === 'submitted');
    b.submit();
    await b.waitFor((m) => m.type === 'submitted');
    s.forceGuess('demo-1', 'b'); // b's later submission is answered (right) at once
    await b.waitFor((m) => m.type === 'ai_guess');
    await sleep(50);
    assert.equal(a.of('round_end').length, 0, 'waits for team a\'s earlier submission');
    s.forceGuess('demo-1', 'a'); // ... which is right too: a wins
    const end = await b.waitFor((m) => m.type === 'round_end');
    assert.deepEqual([end.reason, end.winner, end.teamScores], ['guessed', 'a', { a: 1, b: 0 }]);
    const mine = end.scores.find((x) => x.playerId === a.playerId);
    const theirs = end.scores.find((x) => x.playerId === b.playerId);
    assert.deepEqual([mine.delta, theirs.delta], [1, 0]);
  });

  test('a later right answer wins when the earlier one is wrong', async () => {
    const s = await startServer({ aiDelayMs: 200 });
    const a = await connect(s);
    await a.join();
    const b = await connect(s);
    await b.join();
    a.stroke();
    b.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    await b.waitFor((m) => m.type === 'stroke');
    a.submit();
    await a.waitFor((m) => m.type === 'submitted');
    b.submit();
    await b.waitFor((m) => m.type === 'submitted');
    s.forceGuess('demo-1', 'b');
    const end = await a.waitFor((m) => m.type === 'round_end'); // a answered wrong after 200 ms
    assert.deepEqual([end.winner, end.teamScores], ['b', { a: 0, b: 1 }]);
  });

  test('time up: nobody scores; a submission made in time is still judged after the deadline', async () => {
    const s = await startServer({ roundMs: 200, betweenMs: 50, aiDelayMs: 300 });
    const a = await connect(s);
    await a.join();
    const end1 = await a.waitFor((m) => m.type === 'round_end' && m.round === 1);
    assert.deepEqual([end1.reason, end1.winner], ['timeout', null]);
    await a.turnAfter(2);
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    a.submit();
    await a.waitFor((m) => m.type === 'submitted');
    s.forceGuess('demo-1', 'a');
    const end2 = await a.waitFor((m) => m.type === 'round_end' && m.round === 2, 2000);
    assert.deepEqual([end2.reason, end2.winner], ['guessed', 'a']);
  });

  test('match_end after matchRounds rounds; a tie has no winner; the next match starts at 0:0', async () => {
    const s = await startServer({ roundMs: 150, betweenMs: 30, matchBreakMs: 60, matchRounds: 2 });
    const a = await connect(s);
    const st = await a.join();
    assert.deepEqual([st.matchRound, st.matchRounds, st.teamScores], [1, 2, { a: 0, b: 0 }]);
    const r2 = await a.waitFor((m) => m.type === 'round_start' && m.round === 2);
    assert.equal(r2.matchRound, 2);
    const end = await a.waitFor((m) => m.type === 'match_end');
    assert.deepEqual([end.winner, end.teamScores], [null, { a: 0, b: 0 }]);
    const r3 = await a.waitFor((m) => m.type === 'round_start' && m.round === 3);
    assert.equal(r3.matchRound, 1);
  });
});

describe('AI outage and admin', () => {
  test('AI down: timer and turns pause, the submission waits and is judged when the AI is back', async () => {
    const s = await startServer({ roundMs: 5000 });
    const a = await connect(s);
    await a.join();
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    await fetch(`${s.httpUrl}/admin/ai?available=false`, { method: 'POST' });
    await a.waitFor((m) => m.type === 'ai_status' && m.available === false);
    a.submit();
    await a.waitFor((m) => m.type === 'submitted');
    const late = await connect(s);
    const st = await late.join();
    assert.equal(st.paused, true);
    await late.waitFor((m) => m.type === 'ai_status' && m.available === false);
    await sleep(120);
    const again = await connect(s, a.playerId);
    const st2 = await again.join();
    assert.equal(st2.timeLeftMs, st.timeLeftMs, 'frozen');
    assert.equal(st2.turn.leftMs, st2.timeLeftMs);
    assert.equal(st2.pendingSubmit, 2);
    assert.equal(again.of('ai_guess').length, 0);
    await fetch(`${s.httpUrl}/admin/ai?available=true`, { method: 'POST' });
    await again.waitFor((m) => m.type === 'ai_guess' && m.seq === 2);
  });

  test('POST /admin/reconnect sends reconnect and closes with 1012; admin guess and state', async () => {
    const s = await startServer({ aiDelayMs: 5000 });
    const a = await connect(s);
    await a.join();
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    a.submit();
    await a.waitFor((m) => m.type === 'submitted');
    const forced = await fetch(`${s.httpUrl}/admin/guess?room=demo-1&team=a`, { method: 'POST' });
    assert.deepEqual(await forced.json(), { forced: true });
    await a.waitFor((m) => m.type === 'round_end' && m.winner === 'a');
    const state = await (await fetch(`${s.httpUrl}/admin/state`)).json();
    assert.deepEqual(state.rooms[0].teamScores, { a: 1, b: 0 });
    const res = await fetch(`${s.httpUrl}/admin/reconnect`, { method: 'POST' });
    assert.deepEqual(await res.json(), { clients: 1 });
    await a.waitFor((m) => m.type === 'reconnect');
    await sleep(50);
    assert.equal(a.closed, 1012);
  });
});

describe('limits and errors', () => {
  test('errors: not_joined, bad_message, unsupported_protocol, too_large', async () => {
    const s = await startServer();
    const a = await connect(s);
    a.send({ type: 'chat', text: 'hi' });
    await a.waitFor((m) => m.code === 'not_joined');
    a.send({ type: 'join', proto: 2, room: 'BAD ROOM', name: 'x', playerId: a.playerId });
    await a.waitFor((m) => m.code === 'bad_message');
    a.send({ type: 'join', proto: 1, room: 'r', name: 'x', playerId: a.playerId });
    await a.waitFor((m) => m.code === 'unsupported_protocol');
    a.ws.send('x'.repeat(17 * 1024));
    await a.waitFor((m) => m.code === 'too_large');
  });

  test('8 players fill both teams; the 9th gets room_full', async () => {
    const s = await startServer();
    const teams = [];
    for (let i = 0; i < 8; i += 1) teams.push((await (await connect(s)).join('full')).you.team);
    assert.deepEqual(teams.filter((t) => t === 'a').length, 4);
    const ninth = await connect(s);
    ninth.send({ type: 'join', proto: 2, room: 'full', name: 'N', playerId: ninth.playerId });
    await ninth.waitFor((m) => m.code === 'room_full');
  });

  test('rate limit: error rate_limited, then close 1008 after 3 violations', async () => {
    const s = await startServer();
    const a = await connect(s);
    await a.join();
    for (const text of ['1', '2', '3']) a.send({ type: 'chat', text });
    await a.waitFor((m) => m.code === 'rate_limited');
    a.send({ type: 'chat', text: '4' });
    a.send({ type: 'chat', text: '5' });
    await sleep(100);
    assert.equal(a.closed, 1008);
  });

  test('no join within joinTimeoutMs closes the socket; pings every pingMs', async () => {
    const s = await startServer({ joinTimeoutMs: 100, pingMs: 20 });
    const a = await connect(s);
    await sleep(150);
    assert.equal(a.closed, 1008);
    assert.ok(a.of('ping').length >= 2);
  });
});
