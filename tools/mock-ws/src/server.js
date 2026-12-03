// Mock game-server (P0.5-2): speaks the I1 WebSocket protocol, proto 2 = team mode
// (docs/phase-0.5-design.md §2 and §10, contracts/ws-protocol.schema.json) from memory, with no
// Redis, PostgreSQL or AI. For frontend development (P1-4) and load tests until the real
// game-server is ready.
//
// Team mode: one room, teams a and b (a new player joins the smaller team, T1), same word, one
// hidden canvas per team. Inside a team players draw in a shuffled relay: each turn lasts at most
// roundMs / team size, a drawer may pass early, the last drawer keeps the turn until the round
// ends and is the only one who may submit. A submission is judged by a fake AI after aiDelayMs
// (right with probability pCorrect); the team with the earliest correct submission (by seq) wins
// the round and 1 point. 5 rounds per match, then match_end. seq is one counter per room;
// strokes, clears, submissions and AI answers go to the sender's team only.
// Admin endpoints simulate a pod shutdown (`reconnect`), an AI outage and a right answer.
// Every message it sends is validated against the contract.
import http from 'node:http';
import { readFileSync } from 'node:fs';
import { WebSocketServer } from 'ws';
import { checkServerMessage, parseClientMessage } from './contract.js';

export const WORDS = readFileSync(
  new URL('../../../services/ai-inference/categories.txt', import.meta.url), 'utf8',
).split('\n').map((w) => w.trim()).filter(Boolean);

export const TEAMS = ['a', 'b'];

export const DEFAULTS = {
  host: '127.0.0.1',
  port: 8090,
  roundMs: 20_000,
  betweenMs: 5_000,
  matchBreakMs: 10_000, // T5
  matchRounds: 5,
  pingMs: 2_000,
  joinTimeoutMs: 5_000,
  aiDelayMs: 600, // fake AI answer time per submission
  pCorrect: 0.4,
  submitGapMs: 3_000,
  leftGraceMs: 3_000, // a drawer disconnected this long has left (T6); a reconnect blip is not
  maxPlayers: 8,
  maxPerTeam: 4,
  maxStrokes: 2_000,
  maxFrameBytes: 16 * 1024,
  strokesPerSec: 30,
  chatsPerSec: 2,
  violationsToClose: 3,
  violationWindowMs: 10_000,
  roomIdleMs: 60_000,
  words: WORDS,
  random: Math.random,
  log: (obj) => process.stdout.write(`${JSON.stringify({ ts: new Date().toISOString(), ...obj })}\n`),
};

export function createMockServer(options = {}) {
  const o = { ...DEFAULTS, ...options };
  const rooms = new Map(); // id -> room
  const conns = new Set(); // every open socket's state
  const violations = []; // contract violations of messages we sent (should stay empty)
  let aiAvailable = true;
  let httpServer;
  let wss;
  let janitor;

  // ---------- sending ----------
  function send(c, msg) {
    const err = checkServerMessage(msg);
    if (err) {
      violations.push(err);
      o.log({ level: 'error', msg: 'contract violation in sent message', error: err });
    }
    if (c.ws.readyState === c.ws.OPEN) c.ws.send(JSON.stringify(msg));
  }
  const connected = (room) => [...conns].filter((c) => c.room === room);
  const broadcast = (room, msg) => connected(room).forEach((c) => send(c, msg));
  const toTeam = (room, team, msg) => connected(room).filter((c) => c.team === team).forEach((c) => send(c, msg));
  const error = (c, code, message) => send(c, { type: 'error', code, message: message.slice(0, 200) });

  // ---------- rooms ----------
  function newTeam() {
    return {
      strokes: [], firstSeq: 1, // canvas
      turn: null, // { order, index, cause, endsAt, pausedLeftMs, timer }
      pending: null, // { seq, cid, by, timer }
      lastSubmitAt: 0,
      forceCorrect: false,
    };
  }

  function getRoom(id) {
    let room = rooms.get(id);
    if (!room) {
      room = {
        id, seq: 0, round: 0, matchRound: 0, word: o.words[0], phase: 'between', endsAt: Date.now(),
        pausedLeftMs: null, closed: false, cids: new Set(), teamScores: { a: 0, b: 0 },
        teams: { a: newTeam(), b: newTeam() }, results: [], // this round's judged submissions
        players: new Map(), timer: null, idleSince: null, leftTimers: new Map(),
      };
      rooms.set(id, room);
      startRound(room);
    }
    return room;
  }

  const isConnected = (room, playerId) => connected(room).some((c) => c.playerId === playerId);
  const connectedIn = (room, team) => [...room.players].filter(([id, p]) => p.team === team && isConnected(room, id));

  function playerList(room) {
    const list = [];
    for (const [playerId, p] of room.players) {
      const on = isConnected(room, playerId);
      if (on || p.score > 0) list.push({ playerId, name: p.name, team: p.team, score: p.score, connected: on });
    }
    return list;
  }

  function timeLeftMs(room) {
    if (room.pausedLeftMs !== null) return room.pausedLeftMs;
    return Math.max(0, room.endsAt - Date.now());
  }

  function setPhaseTimer(room, ms, fn) {
    clearTimeout(room.timer);
    room.endsAt = Date.now() + ms;
    room.timer = setTimeout(fn, ms);
  }

  // ---------- relay turns ----------
  const turnMs = (room, t) => (t.index === t.order.length - 1 ? timeLeftMs(room) : Math.floor(o.roundMs / t.order.length));
  const turnLeft = (t) => (t.pausedLeftMs !== null ? t.pausedLeftMs : Math.max(0, t.endsAt - Date.now()));

  function turnInfo(room, team) {
    const t = room.teams[team].turn;
    if (!t) return null;
    return {
      round: room.round, team, order: [...t.order], index: t.index, drawer: t.order[t.index],
      cause: t.cause, durationMs: t.durationMs, leftMs: turnLeft(t),
    };
  }

  /** Start turn `index` of the team's relay; skips drawers who have left (T6). */
  function startTurn(room, team, index, cause) {
    const t = room.teams[team].turn;
    clearTimeout(t.timer);
    // A drawer gone for good is skipped; if it is the last one, they leave the order so the
    // previous connected drawer becomes the last drawer (the submitter).
    while (index < t.order.length && hasLeft(room, t.order[index])) {
      cause = 'left';
      if (index === t.order.length - 1) {
        t.order.splice(index, 1);
        index = t.order.length - 1;
        if (index < 0) break;
        if (!hasLeft(room, t.order[index])) break;
      } else {
        index += 1;
      }
    }
    if (t.order.length === 0 || index < 0) {
      room.teams[team].turn = null; // nobody left to draw for this team this round
      return;
    }
    t.index = index;
    t.cause = cause;
    t.durationMs = turnMs(room, t);
    t.pausedLeftMs = null;
    t.endsAt = Date.now() + t.durationMs;
    const last = index === t.order.length - 1;
    if (!last) t.timer = setTimeout(() => startTurn(room, team, t.index + 1, 'timeout'), t.durationMs);
    if (room.pausedLeftMs !== null) pauseTurn(t);
    toTeam(room, team, { type: 'turn', ...turnInfo(room, team) });
  }

  function pauseTurn(t) {
    if (!t || t.pausedLeftMs !== null) return;
    t.pausedLeftMs = turnLeft(t);
    clearTimeout(t.timer);
  }

  function resumeTurn(room, team) {
    const t = room.teams[team].turn;
    if (!t || t.pausedLeftMs === null) return;
    const left = t.pausedLeftMs;
    t.pausedLeftMs = null;
    t.endsAt = Date.now() + left;
    if (t.index < t.order.length - 1) t.timer = setTimeout(() => startTurn(room, team, t.index + 1, 'timeout'), left);
  }

  const isDrawer = (room, c) => {
    const t = room.teams[c.team].turn;
    return Boolean(t) && t.order[t.index] === c.playerId;
  };
  const isLastDrawer = (room, c) => {
    const t = room.teams[c.team].turn;
    return isDrawer(room, c) && t.index === t.order.length - 1;
  };

  // A player counts as gone once disconnected for leftGraceMs (a reconnect blip is not leaving).
  const hasLeft = (room, playerId) => !isConnected(room, playerId) && !room.leftTimers.has(playerId);

  function onPlayerGone(room, playerId) {
    clearTimeout(room.leftTimers.get(playerId));
    room.leftTimers.set(playerId, setTimeout(() => {
      room.leftTimers.delete(playerId);
      if (isConnected(room, playerId) || room.phase !== 'drawing') return;
      const team = room.players.get(playerId)?.team;
      const t = team && room.teams[team].turn;
      if (t && t.order[t.index] === playerId) startTurn(room, team, t.index, 'left');
    }, o.leftGraceMs));
  }

  // ---------- rounds ----------
  function startRound(room) {
    room.round += 1;
    if (room.matchRound >= o.matchRounds || room.matchRound === 0) {
      room.matchRound = 1; // a new match
      room.teamScores = { a: 0, b: 0 };
    } else {
      room.matchRound += 1;
    }
    const others = o.words.filter((w) => w !== room.word);
    room.word = others[Math.floor(o.random() * others.length)] ?? o.words[0];
    room.phase = 'drawing';
    room.closed = false;
    room.results = [];
    room.pausedLeftMs = null;
    setPhaseTimer(room, o.roundMs, () => onDeadline(room));
    for (const team of TEAMS) {
      const tm = room.teams[team];
      clearTimeout(tm.turn?.timer);
      clearTimeout(tm.pending?.timer);
      tm.strokes = [];
      tm.firstSeq = room.seq + 1;
      tm.pending = null;
      tm.lastSubmitAt = 0;
      tm.forceCorrect = false;
      const order = shuffle(connectedIn(room, team).map(([id]) => id)).slice(0, o.maxPerTeam);
      tm.turn = order.length ? { order, index: 0, cause: 'round_start', endsAt: 0, pausedLeftMs: null, timer: null } : null;
    }
    if (!aiAvailable) {
      room.pausedLeftMs = o.roundMs;
      clearTimeout(room.timer);
    }
    broadcast(room, {
      type: 'round_start', round: room.round, matchRound: room.matchRound, matchRounds: o.matchRounds,
      word: room.word, durationMs: o.roundMs,
    });
    for (const team of TEAMS) if (room.teams[team].turn) startTurn(room, team, 0, 'round_start');
    o.log({ level: 'info', msg: 'round start', room: room.id, round: room.round, matchRound: room.matchRound, word: room.word });
  }

  function shuffle(list) {
    const a = [...list];
    for (let i = a.length - 1; i > 0; i -= 1) {
      const j = Math.floor(o.random() * (i + 1));
      [a[i], a[j]] = [a[j], a[i]];
    }
    return a;
  }

  /** Time is up: no more drawing; submissions still waiting are judged, then the round ends. */
  function onDeadline(room) {
    if (room.phase !== 'drawing') return;
    room.closed = true;
    for (const team of TEAMS) clearTimeout(room.teams[team].turn?.timer);
    settle(room);
  }

  /**
   * The winner is the team of the earliest correct submission (smallest seq). A correct answer
   * ends the round only when no earlier submission is still waiting for its answer.
   */
  function settle(room) {
    if (room.phase !== 'drawing') return;
    const waiting = TEAMS.map((t) => room.teams[t].pending).filter(Boolean);
    const correct = room.results.filter((r) => r.correct).sort((x, y) => x.seq - y.seq)[0];
    if (correct && !waiting.some((p) => p.seq < correct.seq)) return endRound(room, 'guessed', correct.team);
    if (room.closed && waiting.length === 0) endRound(room, 'timeout', null);
  }

  function endRound(room, reason, winner) {
    if (room.phase !== 'drawing') return;
    room.phase = 'between';
    room.pausedLeftMs = null;
    for (const team of TEAMS) {
      const tm = room.teams[team];
      clearTimeout(tm.turn?.timer);
      clearTimeout(tm.pending?.timer);
      tm.pending = null;
      tm.turn = null;
    }
    if (winner) room.teamScores[winner] += 1;
    const scores = [];
    for (const [playerId, p] of room.players) {
      const delta = winner && p.team === winner && isConnected(room, playerId) ? 1 : 0;
      p.score += delta;
      if (isConnected(room, playerId) || p.score > 0) scores.push({ playerId, name: p.name, score: p.score, delta });
    }
    const matchOver = room.matchRound >= o.matchRounds;
    setPhaseTimer(room, matchOver ? o.matchBreakMs : o.betweenMs, () => startRound(room));
    broadcast(room, {
      type: 'round_end', round: room.round, word: room.word, reason, winner,
      teamScores: { ...room.teamScores }, scores,
    });
    if (winner) broadcast(room, { type: 'players', players: playerList(room) });
    if (matchOver) {
      const { a, b } = room.teamScores;
      broadcast(room, { type: 'match_end', winner: a > b ? 'a' : b > a ? 'b' : null, teamScores: { a, b } });
    }
    o.log({ level: 'info', msg: 'round end', room: room.id, round: room.round, reason, winner });
  }

  // ---------- the fake AI ----------
  function guessFor(room, correct) {
    const pool = o.words.filter((w) => w !== room.word);
    const labels = [];
    if (correct) labels.push(room.word);
    while (labels.length < 3) {
      const w = pool[Math.floor(o.random() * pool.length)];
      if (!labels.includes(w)) labels.push(w);
    }
    const c1 = 0.4 + 0.5 * o.random();
    const c2 = (1 - c1) * (0.3 + 0.4 * o.random());
    const c3 = (1 - c1 - c2) * o.random();
    const round = (x) => Math.round(x * 1000) / 1000;
    return labels.map((label, i) => ({ label, confidence: round([c1, c2, c3][i]) }));
  }

  function scheduleAnswer(room, team, delay = o.aiDelayMs) {
    const p = room.teams[team].pending;
    if (!p || !aiAvailable) return; // judged when the AI is back (setAiAvailable)
    clearTimeout(p.timer);
    p.timer = setTimeout(() => answer(room, team), delay);
  }

  function answer(room, team) {
    const tm = room.teams[team];
    const p = tm.pending;
    if (!p || room.phase !== 'drawing' || !aiAvailable) return;
    const correct = tm.forceCorrect || o.random() < o.pCorrect;
    tm.forceCorrect = false;
    tm.pending = null;
    room.results.push({ team, seq: p.seq, correct });
    toTeam(room, team, { type: 'ai_guess', round: room.round, team, seq: p.seq, guesses: guessFor(room, correct) });
    settle(room);
  }

  /** Admin/test: the team's waiting submission (or its next one) is answered right. */
  function forceGuess(roomId, team = 'a') {
    const room = rooms.get(roomId);
    if (!room || room.phase !== 'drawing' || !TEAMS.includes(team)) return false;
    room.teams[team].forceCorrect = true;
    if (room.teams[team].pending) scheduleAnswer(room, team, 0);
    return true;
  }

  function setAiAvailable(available) {
    if (available === aiAvailable) return;
    aiAvailable = available;
    for (const room of rooms.values()) {
      if (room.phase === 'drawing' && !room.closed) {
        if (available && room.pausedLeftMs !== null) {
          const left = room.pausedLeftMs;
          room.pausedLeftMs = null;
          setPhaseTimer(room, left, () => onDeadline(room));
          for (const team of TEAMS) resumeTurn(room, team);
        } else if (!available && room.pausedLeftMs === null) {
          room.pausedLeftMs = timeLeftMs(room);
          clearTimeout(room.timer);
          for (const team of TEAMS) pauseTurn(room.teams[team].turn);
        }
      }
      if (available) for (const team of TEAMS) scheduleAnswer(room, team);
      broadcast(room, { type: 'ai_status', available });
    }
    o.log({ level: 'info', msg: 'ai status', available });
  }

  function dropRoom(room) {
    clearTimeout(room.timer);
    for (const team of TEAMS) {
      clearTimeout(room.teams[team].turn?.timer);
      clearTimeout(room.teams[team].pending?.timer);
    }
    for (const t of room.leftTimers.values()) clearTimeout(t);
    rooms.delete(room.id);
  }

  // ---------- per-connection limits (D14) ----------
  function allowed(c, kind) {
    const now = Date.now();
    const limit = kind === 'chat' ? o.chatsPerSec : o.strokesPerSec;
    const hits = (c.hits[kind] = c.hits[kind].filter((t) => now - t < 1000));
    if (hits.length < limit) {
      hits.push(now);
      return true;
    }
    c.violations = c.violations.filter((t) => now - t < o.violationWindowMs);
    c.violations.push(now);
    if (c.violations.length >= o.violationsToClose) {
      c.ws.close(1008, 'rate limit');
    } else {
      error(c, 'rate_limited', `at most ${limit} ${kind} messages per second`);
    }
    return false;
  }

  // ---------- message handlers ----------
  function pickTeam(room, playerId) {
    const known = room.players.get(playerId)?.team; // T1: a reconnecting player keeps the team
    const count = (t) => connectedIn(room, t).filter(([id]) => id !== playerId).length;
    if (known) return count(known) < o.maxPerTeam ? known : null;
    const [a, b] = [count('a'), count('b')];
    if (a >= o.maxPerTeam && b >= o.maxPerTeam) return null;
    if (a >= o.maxPerTeam) return 'b';
    if (b >= o.maxPerTeam) return 'a';
    return b < a ? 'b' : 'a';
  }

  function onJoin(c, msg) {
    if (c.room) return error(c, 'bad_message', 'already joined');
    const room = getRoom(msg.room);
    const others = playerList(room).filter((p) => p.connected && p.playerId !== msg.playerId);
    const team = others.length >= o.maxPlayers ? null : pickTeam(room, msg.playerId);
    if (!team) {
      error(c, 'room_full', `room ${room.id} is full (${o.maxPlayers} players, ${o.maxPerTeam} per team)`);
      c.ws.close(1000, 'room full');
      return;
    }
    for (const old of connected(room).filter((x) => x.playerId === msg.playerId)) {
      old.room = null; // newest join of a playerId wins
      old.ws.close(1000, 'joined elsewhere');
    }
    clearTimeout(c.joinTimer);
    clearTimeout(room.leftTimers.get(msg.playerId));
    room.leftTimers.delete(msg.playerId);
    c.room = room;
    c.playerId = msg.playerId;
    c.name = msg.name;
    c.team = team;
    room.idleSince = null;
    const p = room.players.get(msg.playerId) ?? { name: msg.name, score: 0, team };
    p.name = msg.name;
    p.team = team;
    room.players.set(msg.playerId, p);

    const canvas = room.teams[team];
    const fresh = msg.lastSeq === undefined || msg.lastSeq < canvas.firstSeq - 1;
    const strokes = fresh ? canvas.strokes : canvas.strokes.filter((s) => s.seq > msg.lastSeq);
    const turn = turnInfo(room, team);
    const state = {
      type: 'state', room: room.id, you: { playerId: msg.playerId, team }, round: room.round,
      matchRound: room.matchRound, matchRounds: o.matchRounds, word: room.word, phase: room.phase,
      timeLeftMs: timeLeftMs(room), paused: room.pausedLeftMs !== null, players: playerList(room),
      teamScores: { ...room.teamScores }, strokes, seq: room.seq,
      pendingSubmit: canvas.pending?.seq ?? null,
      turn: turn && turn.order.includes(msg.playerId) ? turn : null, // T7
    };
    if (Buffer.byteLength(JSON.stringify(state)) <= o.maxFrameBytes) {
      send(c, state);
    } else { // replay too big for one frame: state first, then the strokes one by one
      send(c, { ...state, strokes: [] });
      for (const s of strokes) send(c, { type: 'stroke', ...s });
    }
    if (!aiAvailable) send(c, { type: 'ai_status', available: false });
    broadcast(room, { type: 'players', players: playerList(room) });
    // Mock convenience beyond T7: a player whose team has nobody drawing this round starts a
    // relay of one at once (otherwise the first player in a room would wait a whole round).
    if (room.phase === 'drawing' && !room.closed && !canvas.turn) {
      canvas.turn = { order: [msg.playerId], index: 0, cause: 'round_start', endsAt: 0, pausedLeftMs: null, timer: null };
      startTurn(room, team, 0, 'round_start');
    }
    o.log({ level: 'info', msg: 'join', room: room.id, team, playerId: msg.playerId, lastSeq: msg.lastSeq ?? null });
  }

  /** Common checks for stroke, clear, pass, submit; returns false (after an error) if refused. */
  function mayAct(c, msg, { last = false } = {}) {
    const room = c.room;
    if (room.cids.has(msg.cid)) return false; // duplicate (outbox resend): dropped silently
    if (room.phase !== 'drawing' || room.closed) return error(c, 'not_drawing', 'the round is over'), false;
    if (!isDrawer(room, c)) return error(c, 'not_your_turn', 'wait for your turn'), false;
    if (last && !isLastDrawer(room, c)) return error(c, 'not_your_turn', 'only the last drawer submits'), false;
    return true;
  }

  function onStroke(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke') || !mayAct(c, msg)) return;
    const canvas = room.teams[c.team];
    if (canvas.strokes.length >= o.maxStrokes) return error(c, 'too_large', `at most ${o.maxStrokes} strokes per canvas`);
    room.cids.add(msg.cid);
    room.seq += 1;
    const record = {
      seq: room.seq, team: c.team, cid: msg.cid, by: c.playerId, points: msg.points, color: msg.color, width: msg.width,
    };
    canvas.strokes.push(record);
    toTeam(room, c.team, { type: 'stroke', ...record });
  }

  function onClear(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke') || !mayAct(c, msg)) return;
    room.cids.add(msg.cid);
    room.seq += 1;
    room.teams[c.team].strokes = [];
    toTeam(room, c.team, { type: 'clear', seq: room.seq, team: c.team, cid: msg.cid, by: c.playerId });
  }

  function onPass(c, msg) {
    const room = c.room;
    if (!mayAct(c, msg)) return;
    if (isLastDrawer(room, c)) return error(c, 'cannot_pass', 'you are the last drawer: submit instead');
    room.cids.add(msg.cid);
    const t = room.teams[c.team].turn;
    startTurn(room, c.team, t.index + 1, 'pass');
  }

  function onSubmit(c, msg) {
    const room = c.room;
    if (!mayAct(c, msg, { last: true })) return;
    const tm = room.teams[c.team];
    if (tm.pending) return error(c, 'submit_pending', 'wait for the AI to answer your last submission');
    if (Date.now() - tm.lastSubmitAt < o.submitGapMs) return error(c, 'submit_too_soon', `at least ${o.submitGapMs / 1000} s between submissions`);
    if (tm.strokes.length === 0) return error(c, 'empty_canvas', 'draw something first');
    room.cids.add(msg.cid);
    room.seq += 1;
    tm.pending = { seq: room.seq, cid: msg.cid, by: c.playerId, timer: null };
    tm.lastSubmitAt = Date.now();
    toTeam(room, c.team, { type: 'submitted', round: room.round, team: c.team, seq: room.seq, cid: msg.cid, by: c.playerId });
    scheduleAnswer(room, c.team);
  }

  function onChat(c, msg) {
    if (!allowed(c, 'chat')) return;
    broadcast(c.room, { type: 'chat', by: c.playerId, name: c.name, text: msg.text, ts: Date.now() });
  }

  const HANDLERS = { stroke: onStroke, clear: onClear, pass: onPass, submit: onSubmit, chat: onChat };

  function onMessage(c, data, isBinary) {
    if (isBinary) return error(c, 'bad_message', 'text frames only');
    if (data.length > o.maxFrameBytes) return error(c, 'too_large', `frames are at most ${o.maxFrameBytes} bytes`);
    const parsed = parseClientMessage(data.toString('utf8'));
    if (parsed.ignore) return;
    if (parsed.error) return error(c, parsed.code, parsed.error);
    const { msg } = parsed;
    if (msg.type === 'join') return onJoin(c, msg);
    if (!c.room) return error(c, 'not_joined', 'send join first');
    HANDLERS[msg.type]?.(c, msg); // pong: nothing to do
  }

  function onConnection(ws) {
    const c = { ws, room: null, playerId: null, name: null, team: null, hits: { stroke: [], chat: [] }, violations: [] };
    conns.add(c);
    c.joinTimer = setTimeout(() => !c.room && ws.close(1008, 'join timeout'), o.joinTimeoutMs);
    c.pingTimer = setInterval(() => send(c, { type: 'ping', t: Date.now() }), o.pingMs);
    ws.on('message', (data, isBinary) => {
      try {
        onMessage(c, data, isBinary);
      } catch (e) { // never crash on input
        o.log({ level: 'error', msg: 'handler failed', error: String(e) });
      }
    });
    ws.on('close', () => {
      clearTimeout(c.joinTimer);
      clearInterval(c.pingTimer);
      conns.delete(c);
      const room = c.room;
      if (!room) return;
      // The player record stays (T1: a reconnecting player keeps the team); the list shows
      // only connected players and those who scored.
      if (!isConnected(room, c.playerId)) onPlayerGone(room, c.playerId);
      if (connected(room).length === 0) room.idleSince = Date.now();
      broadcast(room, { type: 'players', players: playerList(room) });
    });
  }

  // ---------- admin (simulate a pod shutdown, an AI outage, a right answer) ----------
  function reconnectAll(reason = 'mock: admin reconnect') {
    const all = [...conns];
    for (const c of all) {
      send(c, { type: 'reconnect', reason });
      c.ws.close(1012, 'restart');
    }
    o.log({ level: 'info', msg: 'reconnect sent', clients: all.length });
    return all.length;
  }

  function summary() {
    return [...rooms.values()].map((r) => ({
      room: r.id, round: r.round, matchRound: r.matchRound, word: r.word, phase: r.phase,
      timeLeftMs: timeLeftMs(r), paused: r.pausedLeftMs !== null, seq: r.seq, teamScores: r.teamScores,
      teams: Object.fromEntries(TEAMS.map((t) => [t, {
        strokes: r.teams[t].strokes.length, pendingSubmit: r.teams[t].pending?.seq ?? null, turn: turnInfo(r, t),
      }])),
      players: playerList(r),
    }));
  }

  function json(res, status, body) {
    res.writeHead(status, { 'content-type': 'application/json' });
    res.end(`${JSON.stringify(body)}\n`);
  }

  function onRequest(req, res) {
    const url = new URL(req.url, 'http://mock');
    const route = `${req.method} ${url.pathname}`;
    if (route === 'GET /healthz' || route === 'GET /readyz') return json(res, 200, { ok: true });
    if (route === 'GET /admin/state') return json(res, 200, { aiAvailable, rooms: summary() });
    if (route === 'POST /admin/reconnect') return json(res, 200, { clients: reconnectAll() });
    if (route === 'POST /admin/ai') {
      const v = url.searchParams.get('available');
      if (v !== 'true' && v !== 'false') return json(res, 400, { error: 'available=true|false' });
      setAiAvailable(v === 'true');
      return json(res, 200, { aiAvailable });
    }
    if (route === 'POST /admin/guess') {
      const id = url.searchParams.get('room') ?? '';
      if (!rooms.has(id)) return json(res, 404, { error: 'no such room' });
      return json(res, 200, { forced: forceGuess(id, url.searchParams.get('team') ?? 'a') });
    }
    return json(res, 404, { error: 'not found' });
  }

  return {
    get port() { return httpServer?.address()?.port; },
    get url() { return `ws://${o.host}:${this.port}/ws`; },
    get httpUrl() { return `http://${o.host}:${this.port}`; },
    violations,
    rooms,
    reconnectAll,
    setAiAvailable,
    forceGuess,
    start() {
      httpServer = http.createServer(onRequest);
      wss = new WebSocketServer({ noServer: true, maxPayload: 4 * o.maxFrameBytes });
      httpServer.on('upgrade', (req, socket, head) => {
        if (new URL(req.url, 'http://mock').pathname !== '/ws') return socket.destroy();
        wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws));
      });
      janitor = setInterval(() => {
        for (const room of rooms.values()) {
          if (room.idleSince && Date.now() - room.idleSince > o.roomIdleMs) dropRoom(room);
        }
      }, Math.min(o.roomIdleMs, 10_000));
      return new Promise((resolve) => httpServer.listen(o.port, o.host, () => resolve(this)));
    },
    async stop() {
      clearInterval(janitor);
      for (const room of [...rooms.values()]) dropRoom(room);
      for (const c of conns) c.ws.terminate();
      await new Promise((resolve) => wss.close(() => httpServer.close(() => resolve())));
    },
  };
}
