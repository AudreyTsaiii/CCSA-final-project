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
  const s = createMockServer({
    port: 0, log: silent, pCorrect: 0, aiDelayMs: 0, snapshotMs: 20, aiAnswerMs: 20, ...opts,
  });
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
    ready(v = true) { c.send({ type: 'ready', ready: v }); },
    lastPlayers() { return c.of('players').at(-1); },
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

/** n players join (teams a, b, a, b, ...), all press ready, the first (the host) starts. */
async function match(s, n = 2, room = 'demo-1') {
  const ps = [];
  for (let i = 0; i < n; i += 1) {
    const p = await connect(s);
    await p.join(room);
    ps.push(p);
  }
  for (const p of ps) p.ready();
  await ps[0].waitFor((m) => m.type === 'players' && m.players.filter((x) => x.ready).length === n);
  ps[0].send({ type: 'start' });
  const start = await ps[0].waitFor((m) => m.type === 'round_start');
  return { ps, round: start.round, a: ps.filter((p) => p.team === 'a'), b: ps.filter((p) => p.team === 'b') };
}


afterEach(async () => {
  for (const c of clients) assert.deepEqual(c.invalid, [], 'a received message broke the contract');
  for (const s of servers) assert.deepEqual(s.violations, [], 'the server sent an invalid message');
  for (const c of clients.splice(0)) c.ws.terminate();
  for (const s of servers.splice(0)) await s.stop();
});

const post = (s, path) => fetch(`${s.httpUrl}${path}`, { method: 'POST' }).then((r) => r.json());

describe('contract parsing', () => {
  test('lenient receiver: unknown fields dropped, unknown types ignored, proto 2 only', () => {
    const r = parseClientMessage(JSON.stringify({ type: 'chat', text: 'hi', extra: 1 }));
    assert.deepEqual(r.msg, { type: 'chat', text: 'hi' });
    assert.deepEqual(parseClientMessage('{"type":"dance"}'), { ignore: true });
    assert.deepEqual(parseClientMessage('{"type":"submit","cid":"x"}'), { ignore: true });
    assert.equal(parseClientMessage('nope').code, 'bad_message');
    assert.equal(parseClientMessage('{"type":"join","proto":1}').code, 'unsupported_protocol');
  });
});

describe('lobby', () => {
  test('a new room is a lobby; players alternate teams; the first is the host; a returning player keeps the team', async () => {
    const s = await startServer();
    const p = [];
    for (let i = 0; i < 3; i += 1) p.push(await connect(s));
    const st = await p[0].join();
    assert.deepEqual([st.phase, st.round, st.matchRound, st.timeLeftMs, 'word' in st], ['waiting', 0, 1, 0, false]);
    assert.equal(st.hostId, p[0].playerId);
    const teams = [st.you.team];
    for (const c of p.slice(1)) teams.push((await c.join()).you.team);
    assert.deepEqual(teams, ['a', 'b', 'a']);
    const list = p[2].lastPlayers();
    assert.equal(list.hostId, p[0].playerId);
    assert.deepEqual(list.players.map((x) => [x.team, x.ready]).sort(), [['a', false], ['a', false], ['b', false]]);
    p[1].ws.close();
    await sleep(50);
    const again = await connect(s, p[1].playerId);
    assert.equal((await again.join()).you.team, 'b');
  });

  test('switching team resets everyone\'s ready; a team of 4 is full', async () => {
    const s = await startServer();
    const ps = [];
    for (let i = 0; i < 5; i += 1) {
      ps.push(await connect(s));
      await ps[i].join();
    }
    ps[0].ready();
    await ps[0].waitFor((m) => m.type === 'players' && m.players.some((x) => x.ready));
    ps[1].send({ type: 'team', team: 'a' }); // b -> a: a now has 4 (players 0, 1, 2, 4)
    const after = await ps[0].waitFor((m) => m.type === 'players' && m.players.find((x) => x.playerId === ps[1].playerId)?.team === 'a');
    assert.ok(after.players.every((x) => !x.ready), 'ready back to false');
    ps[3].send({ type: 'team', team: 'a' });
    await ps[3].waitFor((m) => m.code === 'team_full');
  });

  test('start: host only, everyone ready, both teams; then the match runs and the lobby messages are refused', async () => {
    const s = await startServer({ roundMs: 5000, chatsPerSec: 100 });
    const a = await connect(s);
    await a.join();
    a.ready();
    await a.waitFor((m) => m.type === 'players' && m.players[0].ready);
    a.send({ type: 'start' });
    await a.waitFor((m) => m.code === 'not_ready' && /each team/.test(m.message));
    const b = await connect(s);
    await b.join();
    b.send({ type: 'start' });
    await b.waitFor((m) => m.code === 'not_host');
    a.send({ type: 'start' });
    await a.waitFor((m) => m.code === 'not_ready' && /ready/.test(m.message));
    b.ready();
    await a.waitFor((m) => m.type === 'players' && m.players.every((x) => x.ready));
    a.send({ type: 'start' });
    const rs = await b.waitFor((m) => m.type === 'round_start');
    assert.deepEqual([rs.round, rs.matchRound, rs.durationMs, rs.aiDelayMs], [1, 1, 5000, 0]);
    const list = await b.waitFor((m) => m.type === 'players' && m.players.every((x) => !x.ready));
    assert.deepEqual(list.players.map((x) => x.score), [0, 0]);
    for (const msg of [{ type: 'ready', ready: true }, { type: 'team', team: 'b' }]) b.send(msg);
    await b.waitFor((m) => m.code === 'match_in_progress');
    const st = await (await connect(s, a.playerId)).join();
    assert.deepEqual([st.phase, typeof st.word], ['drawing', 'string']);
  });

  test('the host passes to the next player who joined, and comes back with the first one', async () => {
    const s = await startServer();
    const a = await connect(s);
    await a.join();
    const b = await connect(s);
    await b.join();
    a.ws.close();
    const next = await b.waitFor((m) => m.type === 'players' && m.hostId === b.playerId);
    assert.equal(next.players.length, 1);
    const back = await connect(s, a.playerId);
    assert.equal((await back.join()).hostId, a.playerId);
  });
});

describe('drawing together on hidden canvases', () => {
  test('every player of a team draws; strokes reach that team only; nobody draws in the lobby', async () => {
    const s = await startServer({ roundMs: 5000 });
    const lobby = await connect(s);
    await lobby.join('quiet');
    lobby.stroke();
    await lobby.waitFor((m) => m.code === 'not_drawing');
    const { a, b } = await match(s, 4);
    const c1 = a[0].stroke();
    const c2 = a[1].stroke();
    const seen = await a[1].waitFor((m) => m.type === 'stroke' && m.cid === c1);
    assert.equal(seen.team, 'a');
    await a[0].waitFor((m) => m.type === 'stroke' && m.cid === c2);
    b[0].stroke();
    await b[1].waitFor((m) => m.type === 'stroke');
    await sleep(50);
    assert.ok(b[0].of('stroke').every((m) => m.team === 'b'), 'team b never sees team a\'s canvas');
    assert.ok(a[0].of('stroke').every((m) => m.team === 'a'));
  });

  test('a player who joins during the match watches: team null, no canvas, may not draw', async () => {
    const s = await startServer({ roundMs: 5000 });
    const { a } = await match(s, 2);
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke');
    const w = await connect(s);
    const st = await w.join();
    assert.deepEqual([st.you.team, st.strokes, st.phase], [null, [], 'drawing']);
    w.stroke();
    await w.waitFor((m) => m.code === 'not_drawing');
    const list = w.lastPlayers().players;
    assert.equal(list.find((x) => x.playerId === w.playerId).team, null);
  });

  test('state always carries the whole own canvas (lastSeq or not); clear empties it', async () => {
    const s = await startServer({ roundMs: 5000 });
    const { a, b } = await match(s, 2);
    for (let i = 0; i < 3; i += 1) a[0].stroke();
    b[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke' && m.seq === 3);
    await b[0].waitFor((m) => m.type === 'stroke' && m.seq === 4);
    const a2 = await connect(s, a[0].playerId);
    assert.deepEqual((await a2.join('demo-1', { lastSeq: 2 })).strokes.map((x) => x.seq), [1, 2, 3]);
    assert.equal(a[0].closed, 4001, 'the older connection was replaced');
    const b2 = await connect(s, b[0].playerId);
    assert.deepEqual((await b2.join()).strokes.map((x) => x.seq), [4]);
    a2.send({ type: 'clear', cid: a2.cid() });
    const clr = await a2.waitFor((m) => m.type === 'clear');
    assert.deepEqual([clr.seq, clr.team], [5, 'a']);
    const st = await (await connect(s, a[0].playerId)).join();
    assert.deepEqual([st.strokes.length, st.seq], [0, 5]);
  });

  test('a canvas over one 16 KB frame: state with the first strokes, then stroke messages', async () => {
    const s = await startServer({ roundMs: 5000, strokesPerSec: 1000 });
    const { a } = await match(s, 2);
    const pts = Array.from({ length: 256 }, (_, i) => [i / 256, 0.5]);
    for (let i = 0; i < 20; i += 1) a[0].stroke(pts);
    await a[0].waitFor((m) => m.type === 'stroke' && m.seq === 20);
    const back = await connect(s, a[0].playerId);
    const st = await back.join();
    assert.ok(st.strokes.length > 0 && st.strokes.length < 20);
    assert.equal(st.seq, st.strokes.at(-1).seq);
    await back.waitFor((m) => m.type === 'stroke' && m.seq === 20);
    assert.equal(st.strokes.length + back.of('stroke').length, 20);
  });

  test('a duplicate cid is dropped silently; caps on strokes and points', async () => {
    const s = await startServer({ roundMs: 5000, maxPoints: 5 });
    const { a } = await match(s, 2);
    const cid = a[0].stroke();
    await a[0].waitFor((m) => m.cid === cid);
    a[0].send({ type: 'stroke', cid, points: [[0.5, 0.5]], color: '#000000', width: 2 });
    a[0].stroke(); // points 4 of 5
    await a[0].waitFor((m) => m.type === 'stroke' && m.seq === 2);
    assert.equal(a[0].of('stroke').filter((m) => m.cid === cid).length, 1);
    assert.equal(a[0].of('error').length, 0);
    a[0].stroke();
    await a[0].waitFor((m) => m.code === 'too_large');
    a[0].send({ type: 'clear', cid: a[0].cid() }); // a clear starts again from 0
    await a[0].waitFor((m) => m.type === 'clear');
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke' && m.seq === 4);
  });
});

describe('snapshots and the winner', () => {
  test('no AI before aiDelayMs; then one snapshot per changed canvas; ai_guess to that team, seq = last change', async () => {
    const s = await startServer({ roundMs: 5000, aiDelayMs: 300 });
    const { a, b } = await match(s, 2);
    a[0].stroke();
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke' && m.seq === 2);
    await sleep(200);
    assert.equal(a[0].of('ai_guess').length, 0, 'not before aiDelayMs');
    const g = await a[0].waitFor((m) => m.type === 'ai_guess');
    assert.deepEqual([g.team, g.seq, g.guesses.length], ['a', 2, 3]);
    await sleep(200);
    assert.equal(a[0].of('ai_guess').length, 1, 'an unchanged canvas is not sent again');
    assert.equal(b[0].of('ai_guess').length, 0, 'an empty canvas is never sent; team b sees nothing of a');
    a[0].stroke();
    const g2 = await a[0].waitFor((m) => m.type === 'ai_guess' && m.seq === 3);
    assert.equal(g2.team, 'a');
  });

  test('the earliest correct snapshot wins, even if a later one is answered first', async () => {
    const s = await startServer({ roundMs: 5000, aiAnswerMs: 60_000 });
    const { a, b } = await match(s, 2);
    a[0].stroke(); // seq 1
    await a[0].waitFor((m) => m.type === 'stroke');
    b[0].stroke(); // seq 2
    await b[0].waitFor((m) => m.type === 'stroke');
    await sleep(80); // both snapshots taken
    s.forceGuess('demo-1', 'b');
    await b[0].waitFor((m) => m.type === 'ai_guess');
    await sleep(50);
    assert.equal(a[0].of('round_end').length, 0, 'waits for team a\'s earlier snapshot');
    s.forceGuess('demo-1', 'a');
    const end = await b[0].waitFor((m) => m.type === 'round_end');
    assert.deepEqual([end.reason, end.winner, end.teamScores], ['guessed', 'a', { a: 1, b: 0 }]);
    const mine = end.scores.find((x) => x.playerId === a[0].playerId);
    const theirs = end.scores.find((x) => x.playerId === b[0].playerId);
    assert.deepEqual([mine.score, mine.delta, theirs.score, theirs.delta], [1, 1, 0, 0]);
  });

  test('a later right answer wins when the earlier one is wrong', async () => {
    const s = await startServer({ roundMs: 5000, aiAnswerMs: 200 });
    const { a, b } = await match(s, 2);
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke');
    b[0].stroke();
    await b[0].waitFor((m) => m.type === 'stroke');
    await sleep(80);
    s.forceGuess('demo-1', 'b');
    const end = await a[0].waitFor((m) => m.type === 'round_end'); // a answered wrong after 200 ms
    assert.deepEqual([end.winner, end.teamScores], ['b', { a: 0, b: 1 }]);
  });

  test('time up: nobody scores; a team already right but waiting on an earlier snapshot wins', async () => {
    const s = await startServer({ roundMs: 300, betweenMs: 50, aiAnswerMs: 60_000 });
    const { a, b } = await match(s, 2);
    const end1 = await a[0].waitFor((m) => m.type === 'round_end' && m.round === 1);
    assert.deepEqual([end1.reason, end1.winner], ['timeout', null]);
    await a[0].waitFor((m) => m.type === 'round_start' && m.round === 2);
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke');
    b[0].stroke();
    await b[0].waitFor((m) => m.type === 'stroke');
    await sleep(80);
    s.forceGuess('demo-1', 'b'); // right, but a's earlier snapshot never gets an answer
    const end2 = await a[0].waitFor((m) => m.type === 'round_end' && m.round === 2, 2000);
    assert.deepEqual([end2.reason, end2.winner], ['guessed', 'b']);
  });

  test('match_end after matchRounds rounds (a tie has no winner), then back in the lobby', async () => {
    const s = await startServer({ roundMs: 150, betweenMs: 30, matchRounds: 2 });
    const { a, b } = await match(s, 2);
    const w = await connect(s);
    await w.join(); // watcher
    const r2 = await a[0].waitFor((m) => m.type === 'round_start' && m.round === 2);
    assert.equal(r2.matchRound, 2);
    const end = await a[0].waitFor((m) => m.type === 'match_end');
    assert.deepEqual([end.winner, end.teamScores], [null, { a: 0, b: 0 }]);
    const lobby = await w.waitFor((m) => m.type === 'players' && m.players.find((x) => x.playerId === w.playerId).team !== null);
    assert.ok(lobby.players.every((x) => !x.ready && x.score === 0));
    await sleep(300);
    assert.equal(b[0].of('round_start').length, 2, 'the next match waits for the host');
    const st = await (await connect(s, b[0].playerId)).join();
    assert.deepEqual([st.phase, st.round, st.matchRound], ['waiting', 2, 1]);
  });
});

describe('AI outage and admin', () => {
  test('AI down: the timer pauses and no snapshot is sent; the waiting one is answered when the AI is back', async () => {
    const s = await startServer({ roundMs: 5000, aiAnswerMs: 150 });
    const { a } = await match(s, 2);
    a[0].stroke();
    await a[0].waitFor((m) => m.type === 'stroke');
    await sleep(50); // the snapshot is taken, its answer due in 150 ms
    s.setAiAvailable(false);
    await a[0].waitFor((m) => m.type === 'ai_status' && m.available === false);
    a[0].stroke();
    const late = await connect(s);
    const st = await late.join();
    assert.equal(st.paused, true);
    await late.waitFor((m) => m.type === 'ai_status' && m.available === false);
    await sleep(250);
    const st2 = await (await connect(s)).join();
    assert.equal(st2.timeLeftMs, st.timeLeftMs, 'frozen');
    assert.equal(a[0].of('ai_guess').length, 0);
    s.setAiAvailable(true);
    const g = await a[0].waitFor((m) => m.type === 'ai_guess');
    assert.equal(g.seq, 1);
    await a[0].waitFor((m) => m.type === 'ai_guess' && m.seq === 2);
  });

  test('admin: start, guess, state, reconnect (1012)', async () => {
    const s = await startServer({ aiAnswerMs: 60_000 });
    const a = await connect(s);
    await a.join();
    assert.deepEqual(await post(s, '/admin/start?room=demo-1'), { started: true });
    await a.waitFor((m) => m.type === 'round_start');
    a.stroke();
    await a.waitFor((m) => m.type === 'stroke');
    await sleep(80);
    assert.deepEqual(await post(s, '/admin/guess?room=demo-1&team=a'), { forced: true });
    await a.waitFor((m) => m.type === 'round_end' && m.winner === 'a');
    const state = await (await fetch(`${s.httpUrl}/admin/state`)).json();
    assert.deepEqual([state.rooms[0].teamScores, state.rooms[0].roster], [{ a: 1, b: 0 }, { [a.playerId]: 'a' }]);
    assert.deepEqual(await post(s, '/admin/reconnect'), { clients: 1 });
    await a.waitFor((m) => m.type === 'reconnect');
    await sleep(50);
    assert.equal(a.closed, 1012);
  });

  test('a match nobody is connected to goes back to the lobby', async () => {
    const s = await startServer({ roundMs: 5000, abandonMs: 100 });
    const { ps } = await match(s, 2);
    for (const p of ps) p.ws.close();
    await sleep(350);
    const st = await (await connect(s, ps[0].playerId)).join();
    assert.equal(st.phase, 'waiting');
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

  test('8 players fill both teams; the 9th gets room_full; seats of an absent roster player stay reserved', async () => {
    const s = await startServer({ roundMs: 5000 });
    const { ps } = await match(s, 8, 'full');
    assert.equal(ps.filter((p) => p.team === 'a').length, 4);
    ps[7].ws.close();
    await sleep(50);
    const ninth = await connect(s);
    ninth.send({ type: 'join', proto: 2, room: 'full', name: 'N', playerId: ninth.playerId });
    await ninth.waitFor((m) => m.code === 'room_full');
    const back = await connect(s, ps[7].playerId);
    assert.equal((await back.join('full')).you.team, ps[7].team);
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
