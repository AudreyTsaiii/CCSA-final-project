// Mock game-server (P0.5-2): speaks the I1 WebSocket protocol, proto 2 = team mode
// (docs/phase-0.5-design.md §2 and §10, contracts/ws-protocol.schema.json) from memory, with no
// Redis, PostgreSQL or AI. For frontend development (P1-4) and load tests until the real
// game-server is ready.
//
// Team mode as revised by C: a room with no match running is a lobby (phase waiting). Players
// switch team, press ready, and the host (the connected player who joined first) starts a match;
// the players connected then are the roster, and later arrivals watch (team null). Both teams
// draw the same word, each on its own hidden canvas, everyone of a team at once. From aiDelayMs
// into the round the mock takes a snapshot of each changed canvas every snapshotMs; a fake AI
// answers it after aiAnswerMs (right with probability pCorrect). The earliest correct snapshot
// (by seq) wins the round and 1 point. 5 rounds per match, then match_end and back to the lobby.
// Admin endpoints simulate a pod shutdown (`reconnect`), an AI outage, a right answer and a
// forced start. Every message it sends is validated against the contract.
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
  roundMs: 35_000,
  aiDelayMs: 5_000, // the AI does not guess before this much of the round
  snapshotMs: 1_000, // one snapshot per changed canvas this often
  aiAnswerMs: 300, // fake inference time
  pCorrect: 0.05, // per answer; about 30 answers per canvas and round
  betweenMs: 5_000,
  matchRounds: 5,
  pingMs: 2_000,
  joinTimeoutMs: 5_000,
  maxPlayers: 8,
  maxPerTeam: 4,
  maxStrokes: 2_000,
  maxPoints: 30_000, // POINTS_CAP: points on a canvas since its last clear
  maxFrameBytes: 16 * 1024,
  strokesPerSec: 30,
  chatsPerSec: 2,
  violationsToClose: 3,
  violationWindowMs: 10_000,
  roomIdleMs: 60_000,
  abandonMs: 30_000, // a match nobody is connected to goes back to the lobby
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
  let joins = 0; // join order, for the host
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
  const teamOf = (room, playerId) => room.players.get(playerId)?.team ?? null;
  const broadcast = (room, msg) => connected(room).forEach((c) => send(c, msg));
  const toTeam = (room, team, msg) => connected(room).filter((c) => teamOf(room, c.playerId) === team).forEach((c) => send(c, msg));
  const error = (c, code, message) => send(c, { type: 'error', code, message: message.slice(0, 200) });

  // ---------- rooms and players ----------
  const newCanvas = () => ({
    strokes: [], points: 0, lastChange: 0, lastSnap: 0, // lastChange = seq of the last stroke or clear
    pending: null, // { seq, timer }: the snapshot waiting for the fake AI
    forceCorrect: false,
  });

  function getRoom(id) {
    let room = rooms.get(id);
    if (!room) {
      room = {
        id, seq: 0, round: 0, matchRound: 1, word: null, phase: 'waiting', endsAt: 0,
        pausedLeftMs: null, cids: new Set(), teamScores: { a: 0, b: 0 }, roster: null,
        canvases: { a: newCanvas(), b: newCanvas() }, results: [], // this round's answered snapshots
        players: new Map(), // playerId -> { name, team, ready, joinedAt }
        timer: null, ticker: null, idleSince: null,
      };
      rooms.set(id, room);
    }
    return room;
  }

  const isConnected = (room, playerId) => connected(room).some((c) => c.playerId === playerId);
  const inMatch = (room) => room.phase !== 'waiting';
  const connectedIn = (room, team, except = null) => [...room.players]
    .filter(([id, p]) => id !== except && p.team === team && isConnected(room, id)).length;

  /** The connected player who joined first (a reconnecting player keeps their join time). */
  function hostId(room) {
    let best = null;
    for (const [id, p] of room.players) {
      if (isConnected(room, id) && (!best || p.joinedAt < room.players.get(best).joinedAt)) best = id;
    }
    return best;
  }

  /** Listed: connected players, and during a match also the roster's disconnected players. */
  function playerList(room) {
    const list = [];
    for (const [playerId, p] of room.players) {
      const on = isConnected(room, playerId);
      const rostered = inMatch(room) && room.roster.has(playerId);
      if (!on && !rostered) continue;
      const score = rostered ? room.teamScores[p.team] : 0;
      list.push({ playerId, name: p.name, team: p.team, score, ready: !inMatch(room) && p.ready, connected: on });
    }
    return list;
  }
  const sendPlayers = (room) => broadcast(room, { type: 'players', players: playerList(room), hostId: hostId(room) });

  function timeLeftMs(room) {
    if (room.phase === 'waiting') return 0;
    if (room.pausedLeftMs !== null) return room.pausedLeftMs;
    return Math.max(0, room.endsAt - Date.now());
  }

  function setPhaseTimer(room, ms, fn) {
    clearTimeout(room.timer);
    room.endsAt = Date.now() + ms;
    room.timer = setTimeout(fn, ms);
  }

  /** Lobby team for a player: their last team if it has room, else the smaller team (a on a tie). */
  function pickTeam(room, playerId) {
    const known = room.players.get(playerId)?.team;
    const n = { a: connectedIn(room, 'a', playerId), b: connectedIn(room, 'b', playerId) };
    const free = (t) => n[t] < o.maxPerTeam;
    if (known && free(known)) return known;
    if (!free('a') && !free('b')) return null;
    if (!free('a')) return 'b';
    if (!free('b')) return 'a';
    return n.b < n.a ? 'b' : 'a';
  }

  // ---------- match and rounds ----------
  function startMatch(room) {
    room.roster = new Map();
    for (const c of connected(room)) room.roster.set(c.playerId, teamOf(room, c.playerId));
    for (const p of room.players.values()) p.ready = false;
    room.teamScores = { a: 0, b: 0 };
    room.matchRound = 0;
    o.log({ level: 'info', msg: 'match start', room: room.id, roster: room.roster.size });
    startRound(room);
    sendPlayers(room); // nobody ready any more
  }

  function startRound(room) {
    room.round += 1;
    room.matchRound += 1;
    const others = o.words.filter((w) => w !== room.word);
    room.word = others[Math.floor(o.random() * others.length)] ?? o.words[0];
    room.phase = 'drawing';
    room.cids = new Set();
    room.results = [];
    room.pausedLeftMs = null;
    for (const team of TEAMS) {
      clearTimeout(room.canvases[team].pending?.timer);
      room.canvases[team] = newCanvas();
    }
    setPhaseTimer(room, o.roundMs, () => onDeadline(room));
    if (!aiAvailable) {
      room.pausedLeftMs = o.roundMs;
      clearTimeout(room.timer);
    }
    clearInterval(room.ticker);
    room.ticker = setInterval(() => snapshotTick(room), o.snapshotMs);
    broadcast(room, {
      type: 'round_start', round: room.round, matchRound: room.matchRound, matchRounds: o.matchRounds,
      word: room.word, durationMs: o.roundMs, aiDelayMs: o.aiDelayMs,
    });
    o.log({ level: 'info', msg: 'round start', room: room.id, round: room.round, matchRound: room.matchRound, word: room.word });
  }

  const earliestCorrect = (room) => room.results.filter((r) => r.correct).sort((x, y) => x.seq - y.seq)[0];

  /** Time is up: the earliest correct answer so far wins; snapshots still waiting are dropped. */
  function onDeadline(room) {
    if (room.phase !== 'drawing') return;
    const correct = earliestCorrect(room);
    endRound(room, correct ? 'guessed' : 'timeout', correct?.team ?? null);
  }

  /** A correct answer ends the round once no earlier snapshot is still waiting. */
  function settle(room) {
    if (room.phase !== 'drawing') return;
    const correct = earliestCorrect(room);
    if (!correct) return;
    const earlier = TEAMS.some((t) => room.canvases[t].pending && room.canvases[t].pending.seq < correct.seq);
    if (!earlier) endRound(room, 'guessed', correct.team);
  }

  function endRound(room, reason, winner) {
    if (room.phase !== 'drawing') return;
    room.phase = 'between';
    room.pausedLeftMs = null;
    clearInterval(room.ticker);
    for (const team of TEAMS) {
      clearTimeout(room.canvases[team].pending?.timer);
      room.canvases[team].pending = null;
    }
    if (winner) room.teamScores[winner] += 1;
    const scores = [...room.roster].map(([playerId, team]) => ({
      playerId, name: room.players.get(playerId).name, score: room.teamScores[team], delta: winner === team ? 1 : 0,
    }));
    broadcast(room, {
      type: 'round_end', round: room.round, word: room.word, reason, winner,
      teamScores: { ...room.teamScores }, scores,
    });
    sendPlayers(room);
    o.log({ level: 'info', msg: 'round end', room: room.id, round: room.round, reason, winner });
    if (room.matchRound >= o.matchRounds) {
      const { a, b } = room.teamScores;
      broadcast(room, { type: 'match_end', winner: a > b ? 'a' : b > a ? 'b' : null, teamScores: { a, b } });
      return toLobby(room);
    }
    setPhaseTimer(room, o.betweenMs, () => startRound(room));
  }

  /** Back in the lobby: no roster, nobody ready, watchers get a team. */
  function toLobby(room) {
    clearTimeout(room.timer);
    clearInterval(room.ticker);
    for (const team of TEAMS) clearTimeout(room.canvases[team].pending?.timer);
    room.phase = 'waiting';
    room.roster = null;
    room.matchRound = 1;
    room.pausedLeftMs = null;
    room.canvases = { a: newCanvas(), b: newCanvas() };
    for (const p of room.players.values()) p.ready = false;
    for (const c of connected(room)) {
      const p = room.players.get(c.playerId);
      if (p.team === null) p.team = pickTeam(room, c.playerId);
    }
    sendPlayers(room);
    o.log({ level: 'info', msg: 'back in the lobby', room: room.id });
  }

  // ---------- snapshots and the fake AI ----------
  function snapshotTick(room) {
    if (room.phase !== 'drawing' || !aiAvailable || room.pausedLeftMs !== null) return;
    if (o.roundMs - timeLeftMs(room) < o.aiDelayMs) return;
    for (const team of TEAMS) {
      const cv = room.canvases[team];
      if (cv.pending || cv.strokes.length === 0 || cv.lastChange === cv.lastSnap) continue;
      cv.lastSnap = cv.lastChange;
      cv.pending = { seq: cv.lastChange, timer: null };
      scheduleAnswer(room, team);
    }
  }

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

  function scheduleAnswer(room, team, delay = o.aiAnswerMs) {
    const p = room.canvases[team].pending;
    if (!p || !aiAvailable) return; // answered when the AI is back (setAiAvailable)
    clearTimeout(p.timer);
    p.timer = setTimeout(() => answer(room, team), delay);
  }

  function answer(room, team) {
    const cv = room.canvases[team];
    const p = cv.pending;
    if (!p || room.phase !== 'drawing' || !aiAvailable) return;
    const correct = cv.forceCorrect || o.random() < o.pCorrect;
    cv.forceCorrect = false;
    cv.pending = null;
    room.results.push({ team, seq: p.seq, correct });
    toTeam(room, team, { type: 'ai_guess', round: room.round, team, seq: p.seq, guesses: guessFor(room, correct) });
    settle(room);
  }

  /** Admin/test: the team's waiting snapshot (or its next one) is answered right. */
  function forceGuess(roomId, team = 'a') {
    const room = rooms.get(roomId);
    if (!room || room.phase !== 'drawing' || !TEAMS.includes(team)) return false;
    const cv = room.canvases[team];
    cv.forceCorrect = true;
    if (cv.pending) scheduleAnswer(room, team, 0);
    return true;
  }

  function setAiAvailable(available) {
    if (available === aiAvailable) return;
    aiAvailable = available;
    for (const room of rooms.values()) {
      if (room.phase === 'drawing') {
        if (available && room.pausedLeftMs !== null) {
          const left = room.pausedLeftMs;
          room.pausedLeftMs = null;
          setPhaseTimer(room, left, () => onDeadline(room));
        } else if (!available && room.pausedLeftMs === null) {
          room.pausedLeftMs = timeLeftMs(room);
          clearTimeout(room.timer);
        }
      }
      if (available) for (const team of TEAMS) scheduleAnswer(room, team); // waiting snapshots are not given up
      broadcast(room, { type: 'ai_status', available });
    }
    o.log({ level: 'info', msg: 'ai status', available });
  }

  function dropRoom(room) {
    clearTimeout(room.timer);
    clearInterval(room.ticker);
    for (const team of TEAMS) clearTimeout(room.canvases[team].pending?.timer);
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
  function onJoin(c, msg) {
    if (c.room) return error(c, 'bad_message', 'already joined');
    const room = getRoom(msg.room);
    const rostered = inMatch(room) && room.roster.has(msg.playerId);
    // Seats taken: connected players and, during a match, the roster's absent players.
    const taken = new Set(connected(room).map((x) => x.playerId));
    if (inMatch(room)) for (const id of room.roster.keys()) taken.add(id);
    taken.delete(msg.playerId);
    let team = null; // a watcher during a match
    if (rostered) team = room.roster.get(msg.playerId);
    else if (!inMatch(room)) team = pickTeam(room, msg.playerId);
    if ((!rostered && taken.size >= o.maxPlayers) || (!inMatch(room) && !team)) {
      error(c, 'room_full', `room ${room.id} is full (${o.maxPlayers} players, ${o.maxPerTeam} per team)`);
      c.ws.close(1000, 'room full');
      return;
    }
    for (const old of connected(room).filter((x) => x.playerId === msg.playerId)) {
      old.room = null; // the newest connection of a playerId takes the seat
      old.ws.close(4001, 'replaced by a newer connection');
    }
    clearTimeout(c.joinTimer);
    c.room = room;
    c.playerId = msg.playerId;
    c.name = msg.name;
    room.idleSince = null;
    const p = room.players.get(msg.playerId) ?? { name: msg.name, team, ready: false, joinedAt: (joins += 1) };
    p.name = msg.name;
    p.team = team;
    room.players.set(msg.playerId, p);

    const strokes = team && inMatch(room) ? room.canvases[team].strokes : []; // always the whole canvas
    const waiting = room.phase === 'waiting';
    const state = {
      type: 'state', room: room.id, you: { playerId: msg.playerId, team }, hostId: hostId(room),
      round: room.round, matchRound: room.matchRound, matchRounds: o.matchRounds,
      ...(waiting ? {} : { word: room.word }), phase: room.phase,
      timeLeftMs: timeLeftMs(room), aiDelayMs: o.aiDelayMs, paused: room.pausedLeftMs !== null,
      players: playerList(room), teamScores: { ...room.teamScores }, strokes, seq: room.seq,
    };
    if (Buffer.byteLength(JSON.stringify(state)) <= o.maxFrameBytes) {
      send(c, state);
    } else { // the canvas does not fit one frame: state with the first strokes, then the rest
      let n = strokes.length;
      while (n > 0 && Buffer.byteLength(JSON.stringify({ ...state, strokes: strokes.slice(0, n) })) > o.maxFrameBytes) n = Math.floor(n / 2);
      send(c, { ...state, strokes: strokes.slice(0, n), seq: n ? strokes[n - 1].seq : 0 });
      for (const s of strokes.slice(n)) send(c, { type: 'stroke', ...s });
    }
    if (!aiAvailable) send(c, { type: 'ai_status', available: false });
    sendPlayers(room);
    o.log({ level: 'info', msg: 'join', room: room.id, team, playerId: msg.playerId, lastSeq: msg.lastSeq ?? null });
  }

  /** Common checks for stroke and clear; returns the canvas team, or null (after an error) if refused. */
  function drawingTeam(c, msg) {
    const room = c.room;
    if (room.cids.has(msg.cid)) return null; // duplicate (outbox resend): dropped silently
    if (room.phase !== 'drawing') return error(c, 'not_drawing', 'the round is not running'), null;
    if (!room.roster.has(c.playerId)) return error(c, 'not_drawing', 'you are watching this match'), null;
    return room.roster.get(c.playerId);
  }

  function onStroke(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke')) return;
    const team = drawingTeam(c, msg);
    if (!team) return;
    const cv = room.canvases[team];
    if (cv.strokes.length >= o.maxStrokes) return error(c, 'too_large', `at most ${o.maxStrokes} strokes on a canvas`);
    if (cv.points + msg.points.length > o.maxPoints) return error(c, 'too_large', `at most ${o.maxPoints} points on a canvas`);
    room.cids.add(msg.cid);
    room.seq += 1;
    const record = {
      seq: room.seq, team, cid: msg.cid, by: c.playerId, points: msg.points, color: msg.color, width: msg.width,
    };
    cv.strokes.push(record);
    cv.points += msg.points.length;
    cv.lastChange = room.seq;
    toTeam(room, team, { type: 'stroke', ...record });
  }

  function onClear(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke')) return;
    const team = drawingTeam(c, msg);
    if (!team) return;
    room.cids.add(msg.cid);
    room.seq += 1;
    const cv = room.canvases[team];
    cv.strokes = [];
    cv.points = 0;
    cv.lastChange = room.seq;
    toTeam(room, team, { type: 'clear', seq: room.seq, team, cid: msg.cid, by: c.playerId });
  }

  /** ready, start, team: lobby only, counted as chat. */
  function lobbyOnly(c) {
    if (!allowed(c, 'chat')) return false;
    if (inMatch(c.room)) return error(c, 'match_in_progress', 'wait for the current match to end'), false;
    return true;
  }

  function onReady(c, msg) {
    if (!lobbyOnly(c)) return;
    c.room.players.get(c.playerId).ready = msg.ready;
    sendPlayers(c.room);
  }

  function onTeam(c, msg) {
    if (!lobbyOnly(c)) return;
    const room = c.room;
    const p = room.players.get(c.playerId);
    if (p.team === msg.team) return;
    if (connectedIn(room, msg.team, c.playerId) >= o.maxPerTeam) return error(c, 'team_full', `team ${msg.team} already has ${o.maxPerTeam} players`);
    p.team = msg.team;
    for (const q of room.players.values()) q.ready = false;
    sendPlayers(room);
  }

  /** null when the room may start, else why not. */
  function startProblem(room) {
    const on = connected(room).map((x) => room.players.get(x.playerId));
    if (TEAMS.some((t) => !on.some((p) => p.team === t))) return 'each team needs at least one player';
    if (on.some((p) => !p.ready)) return 'every player must be ready';
    return null;
  }

  function onStart(c) {
    if (!lobbyOnly(c)) return;
    const room = c.room;
    if (hostId(room) !== c.playerId) return error(c, 'not_host', 'only the host can start the match');
    const problem = startProblem(room);
    if (problem) return error(c, 'not_ready', problem);
    startMatch(room);
  }

  function onChat(c, msg) {
    if (!allowed(c, 'chat')) return;
    broadcast(c.room, { type: 'chat', by: c.playerId, name: c.name, text: msg.text, ts: Date.now() });
  }

  const HANDLERS = { stroke: onStroke, clear: onClear, chat: onChat, ready: onReady, team: onTeam, start: onStart };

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
    const c = { ws, room: null, playerId: null, name: null, hits: { stroke: [], chat: [] }, violations: [] };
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
      // The player record stays: a reconnecting player keeps their team, join time and seat.
      if (connected(room).length === 0) room.idleSince = Date.now();
      sendPlayers(room);
    });
  }

  // ---------- admin (simulate a pod shutdown, an AI outage, a right answer, a start) ----------
  function reconnectAll(reason = 'mock: admin reconnect') {
    const all = [...conns];
    for (const c of all) {
      send(c, { type: 'reconnect', reason });
      c.ws.close(1012, 'restart');
    }
    o.log({ level: 'info', msg: 'reconnect sent', clients: all.length });
    return all.length;
  }

  /** Admin/test: start the room's match now, ready or not (needs one connected player). */
  function forceStart(roomId) {
    const room = rooms.get(roomId);
    if (!room || inMatch(room) || connected(room).length === 0) return false;
    startMatch(room);
    return true;
  }

  function summary() {
    return [...rooms.values()].map((r) => ({
      room: r.id, round: r.round, matchRound: r.matchRound, word: r.word, phase: r.phase,
      timeLeftMs: timeLeftMs(r), paused: r.pausedLeftMs !== null, seq: r.seq, teamScores: r.teamScores,
      hostId: hostId(r), roster: r.roster ? Object.fromEntries(r.roster) : null,
      canvases: Object.fromEntries(TEAMS.map((t) => [t, {
        strokes: r.canvases[t].strokes.length, points: r.canvases[t].points, pendingSnapshot: r.canvases[t].pending?.seq ?? null,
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
    if (route === 'POST /admin/guess' || route === 'POST /admin/start') {
      const id = url.searchParams.get('room') ?? '';
      if (!rooms.has(id)) return json(res, 404, { error: 'no such room' });
      if (route === 'POST /admin/start') return json(res, 200, { started: forceStart(id) });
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
    forceStart,
    start() {
      httpServer = http.createServer(onRequest);
      wss = new WebSocketServer({ noServer: true, maxPayload: 4 * o.maxFrameBytes });
      httpServer.on('upgrade', (req, socket, head) => {
        if (new URL(req.url, 'http://mock').pathname !== '/ws') return socket.destroy();
        wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws));
      });
      janitor = setInterval(() => {
        for (const room of [...rooms.values()]) {
          if (!room.idleSince) continue;
          const idle = Date.now() - room.idleSince;
          if (idle > o.roomIdleMs) dropRoom(room);
          else if (inMatch(room) && idle > o.abandonMs) toLobby(room);
        }
      }, Math.min(o.abandonMs, o.roomIdleMs, 10_000));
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
