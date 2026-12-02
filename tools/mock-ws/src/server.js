// Mock game-server (P0.5-2): speaks the I1 WebSocket protocol (docs/phase-0.5-design.md §2,
// contracts/ws-protocol.schema.json) from memory, with no Redis, PostgreSQL or AI. For frontend
// development (P1-4) and load tests until the real game-server is ready.
//
// What it does: rooms of up to 8 players; strokes and clears get a per-room `seq` that never
// resets and are echoed to everyone, the sender included (the acknowledgement); duplicate `cid`s
// are dropped; `join` with `lastSeq` replays the current round's strokes after it; 60 s rounds
// with 5 s breaks; a fake `ai_guess` every few seconds that is sometimes right (round_end
// "guessed", 10 + seconds left for every connected player); `ping` every 2 s; the per-connection
// limits and caps of §2. Admin endpoints simulate a pod shutdown (`reconnect`) and an AI outage.
// Every message it sends is validated against the contract.
import http from 'node:http';
import { readFileSync } from 'node:fs';
import { WebSocketServer } from 'ws';
import { checkServerMessage, parseClientMessage } from './contract.js';

export const WORDS = readFileSync(
  new URL('../../../services/ai-inference/categories.txt', import.meta.url), 'utf8',
).split('\n').map((w) => w.trim()).filter(Boolean);

export const DEFAULTS = {
  host: '127.0.0.1',
  port: 8090,
  roundMs: 60_000,
  betweenMs: 5_000,
  pingMs: 2_000,
  joinTimeoutMs: 5_000,
  guessEveryMs: 3_000,
  pCorrect: 0.1,
  maxPlayers: 8,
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
  const error = (c, code, message) => send(c, { type: 'error', code, message: message.slice(0, 200) });

  // ---------- rooms ----------
  function getRoom(id) {
    let room = rooms.get(id);
    if (!room) {
      room = {
        id, seq: 0, round: 0, word: o.words[0], phase: 'between', endsAt: Date.now(),
        pausedLeftMs: null, strokes: [], cids: new Set(), firstSeq: 1,
        players: new Map(), timer: null, guessTimer: null, idleSince: null,
      };
      rooms.set(id, room);
      startRound(room);
      room.guessTimer = setInterval(() => maybeGuess(room), o.guessEveryMs);
    }
    return room;
  }

  function isConnected(room, playerId) {
    return connected(room).some((c) => c.playerId === playerId);
  }

  function playerList(room) {
    const list = [];
    for (const [playerId, p] of room.players) {
      const on = isConnected(room, playerId);
      if (on || p.score > 0) list.push({ playerId, name: p.name, score: p.score, connected: on });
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

  function startRound(room) {
    room.round += 1;
    const others = o.words.filter((w) => w !== room.word);
    room.word = others[Math.floor(o.random() * others.length)] ?? o.words[0];
    room.phase = 'drawing';
    room.strokes = [];
    room.firstSeq = room.seq + 1;
    room.pausedLeftMs = null;
    setPhaseTimer(room, o.roundMs, () => endRound(room, 'timeout'));
    if (!aiAvailable) pause(room);
    broadcast(room, { type: 'round_start', round: room.round, word: room.word, durationMs: o.roundMs });
    o.log({ level: 'info', msg: 'round start', room: room.id, round: room.round, word: room.word });
  }

  function endRound(room, reason) {
    if (room.phase !== 'drawing') return;
    const bonus = reason === 'guessed' ? 10 + Math.floor(timeLeftMs(room) / 1000) : 0;
    const scores = [];
    for (const [playerId, p] of room.players) {
      const delta = bonus && isConnected(room, playerId) ? bonus : 0;
      p.score += delta;
      if (isConnected(room, playerId) || p.score > 0) {
        scores.push({ playerId, name: p.name, score: p.score, delta });
      }
    }
    room.phase = 'between';
    room.pausedLeftMs = null;
    setPhaseTimer(room, o.betweenMs, () => startRound(room));
    broadcast(room, { type: 'round_end', round: room.round, word: room.word, reason, scores });
    if (bonus) broadcast(room, { type: 'players', players: playerList(room) });
    o.log({ level: 'info', msg: 'round end', room: room.id, round: room.round, reason });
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

  function maybeGuess(room, forceCorrect = false) {
    if (room.phase !== 'drawing' || !aiAvailable || room.pausedLeftMs !== null) return false;
    if (!forceCorrect && room.strokes.length === 0) return false; // an empty canvas is never guessed
    const correct = forceCorrect || o.random() < o.pCorrect;
    broadcast(room, { type: 'ai_guess', round: room.round, seq: room.seq, guesses: guessFor(room, correct) });
    if (correct) endRound(room, 'guessed');
    return true;
  }

  function pause(room) {
    if (room.phase !== 'drawing' || room.pausedLeftMs !== null) return;
    room.pausedLeftMs = timeLeftMs(room);
    clearTimeout(room.timer);
  }

  function resume(room) {
    if (room.pausedLeftMs === null) return;
    const left = room.pausedLeftMs;
    room.pausedLeftMs = null;
    setPhaseTimer(room, left, () => endRound(room, 'timeout'));
  }

  function setAiAvailable(available) {
    if (available === aiAvailable) return;
    aiAvailable = available;
    for (const room of rooms.values()) {
      if (available) resume(room);
      else pause(room);
      broadcast(room, { type: 'ai_status', available });
    }
    o.log({ level: 'info', msg: 'ai status', available });
  }

  function dropRoom(room) {
    clearTimeout(room.timer);
    clearInterval(room.guessTimer);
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
    const others = playerList(room).filter((p) => p.connected && p.playerId !== msg.playerId);
    if (others.length >= o.maxPlayers) {
      error(c, 'room_full', `room ${room.id} has ${o.maxPlayers} players`);
      c.ws.close(1000, 'room full');
      return;
    }
    for (const old of connected(room).filter((x) => x.playerId === msg.playerId)) {
      old.room = null; // newest join of a playerId wins
      old.ws.close(1000, 'joined elsewhere');
    }
    clearTimeout(c.joinTimer);
    c.room = room;
    c.playerId = msg.playerId;
    c.name = msg.name;
    room.idleSince = null;
    const p = room.players.get(msg.playerId) ?? { name: msg.name, score: 0 };
    p.name = msg.name;
    room.players.set(msg.playerId, p);

    const fresh = msg.lastSeq === undefined || msg.lastSeq < room.firstSeq - 1;
    const strokes = fresh ? room.strokes : room.strokes.filter((s) => s.seq > msg.lastSeq);
    const state = {
      type: 'state', room: room.id, you: { playerId: msg.playerId }, round: room.round,
      word: room.word, phase: room.phase, timeLeftMs: timeLeftMs(room),
      paused: room.pausedLeftMs !== null, players: playerList(room), strokes, seq: room.seq,
    };
    if (Buffer.byteLength(JSON.stringify(state)) <= o.maxFrameBytes) {
      send(c, state);
    } else { // replay too big for one frame: state first, then the strokes one by one
      send(c, { ...state, strokes: [] });
      for (const s of strokes) send(c, { type: 'stroke', ...s });
    }
    if (!aiAvailable) send(c, { type: 'ai_status', available: false });
    broadcast(room, { type: 'players', players: playerList(room) });
    o.log({ level: 'info', msg: 'join', room: room.id, playerId: msg.playerId, lastSeq: msg.lastSeq ?? null });
  }

  function onStroke(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke')) return;
    if (room.cids.has(msg.cid)) return; // duplicate (outbox resend): dropped silently
    if (room.strokes.length >= o.maxStrokes) return error(c, 'too_large', `at most ${o.maxStrokes} strokes per round`);
    room.cids.add(msg.cid);
    room.seq += 1;
    const record = { seq: room.seq, cid: msg.cid, by: c.playerId, points: msg.points, color: msg.color, width: msg.width };
    room.strokes.push(record);
    broadcast(room, { type: 'stroke', ...record });
  }

  function onClear(c, msg) {
    const room = c.room;
    if (!allowed(c, 'stroke')) return;
    if (room.cids.has(msg.cid)) return;
    room.cids.add(msg.cid);
    room.seq += 1;
    room.strokes = [];
    broadcast(room, { type: 'clear', seq: room.seq, cid: msg.cid, by: c.playerId });
  }

  function onChat(c, msg) {
    if (!allowed(c, 'chat')) return;
    broadcast(c.room, { type: 'chat', by: c.playerId, name: c.name, text: msg.text, ts: Date.now() });
  }

  function onMessage(c, data, isBinary) {
    if (isBinary) return error(c, 'bad_message', 'text frames only');
    if (data.length > o.maxFrameBytes) return error(c, 'too_large', `frames are at most ${o.maxFrameBytes} bytes`);
    const parsed = parseClientMessage(data.toString('utf8'));
    if (parsed.ignore) return;
    if (parsed.error) return error(c, parsed.code, parsed.error);
    const { msg } = parsed;
    if (msg.type === 'join') return onJoin(c, msg);
    if (!c.room) return error(c, 'not_joined', 'send join first');
    if (msg.type === 'stroke') return onStroke(c, msg);
    if (msg.type === 'clear') return onClear(c, msg);
    if (msg.type === 'chat') return onChat(c, msg);
    // pong: nothing to do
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
      if (!isConnected(room, c.playerId) && room.players.get(c.playerId)?.score === 0) {
        room.players.delete(c.playerId);
      }
      if (connected(room).length === 0) room.idleSince = Date.now();
      broadcast(room, { type: 'players', players: playerList(room) });
    });
  }

  // ---------- admin (simulate a pod shutdown, an AI outage, a right guess) ----------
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
      room: r.id, round: r.round, word: r.word, phase: r.phase, timeLeftMs: timeLeftMs(r),
      paused: r.pausedLeftMs !== null, seq: r.seq, strokes: r.strokes.length, players: playerList(r),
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
      const room = rooms.get(url.searchParams.get('room') ?? '');
      if (!room) return json(res, 404, { error: 'no such room' });
      return json(res, 200, { guessed: maybeGuess(room, true) });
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
    forceGuess: (id) => maybeGuess(rooms.get(id), true),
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
