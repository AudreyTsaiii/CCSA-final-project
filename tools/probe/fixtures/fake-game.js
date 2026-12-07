// A minimal proto 2 game server for the probe's tests: lobby, teams, host, ready/start, one
// endless drawing round, strokes sent back to the sender's team, pings. Only the parts the
// probe relies on; the real rules are the game-server's (contracts/ws-protocol.schema.json).
import { once } from 'node:events';
import { WebSocketServer } from 'ws';

const MAX_PLAYERS = 8;

export async function startFakeGame({ pingMs = 500, proto = 2 } = {}) {
  const rooms = new Map(); // id -> { phase, hostOrder: [], players: Map(playerId -> {team, ready, ws, joinedAt}), seq }
  const received = []; // every client frame, parsed
  const wss = new WebSocketServer({ host: '127.0.0.1', port: 0, path: '/ws' });
  await once(wss, 'listening');

  const send = (ws, m) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(m)); };
  const connected = (room) => [...room.players.entries()].filter(([, p]) => p.ws);
  const list = (room) => connected(room).map(([playerId, p]) => ({ playerId, name: p.name, team: p.team, score: 0, ready: p.ready, connected: true }));
  const hostOf = (room) => connected(room).sort((x, y) => x[1].joinedAt - y[1].joinedAt)[0]?.[0] ?? null;
  const broadcastPlayers = (room) => {
    const m = { type: 'players', players: list(room), hostId: hostOf(room) };
    for (const [, p] of connected(room)) send(p.ws, m);
  };
  const error = (ws, code) => send(ws, { type: 'error', code, message: code });

  wss.on('connection', (ws) => {
    let me = null; // { room, id }
    const ping = setInterval(() => send(ws, { type: 'ping', t: Date.now() }), pingMs);
    ws.on('close', () => {
      clearInterval(ping);
      if (!me) return;
      const room = rooms.get(me.room);
      const p = room.players.get(me.id);
      if (p.ws === ws) { p.ws = null; broadcastPlayers(room); }
    });
    ws.on('message', (data) => {
      const msg = JSON.parse(String(data));
      received.push(msg);
      if (msg.type === 'pong') return;
      if (msg.type === 'join') {
        if (msg.proto !== proto) return error(ws, 'unsupported_protocol');
        if (!rooms.has(msg.room)) rooms.set(msg.room, { phase: 'waiting', players: new Map(), seq: 0 });
        const room = rooms.get(msg.room);
        let p = room.players.get(msg.playerId);
        if (!p) {
          if (connected(room).length >= MAX_PLAYERS) return error(ws, 'room_full');
          const count = (t) => connected(room).filter(([, q]) => q.team === t).length;
          const team = room.phase === 'waiting' ? (count('b') < count('a') ? 'b' : 'a') : null;
          p = { name: msg.name, team, ready: false, joinedAt: Date.now() };
          room.players.set(msg.playerId, p);
        }
        p.ws = ws;
        me = { room: msg.room, id: msg.playerId };
        send(ws, { type: 'state', room: msg.room, you: { playerId: msg.playerId, team: p.team }, hostId: hostOf(room), round: 0, matchRound: 1, matchRounds: 5, phase: room.phase, timeLeftMs: 0, aiDelayMs: 5000, paused: false, players: list(room), teamScores: { a: 0, b: 0 }, strokes: [], seq: room.seq });
        return broadcastPlayers(room);
      }
      if (!me) return error(ws, 'not_joined');
      const room = rooms.get(me.room);
      const p = room.players.get(me.id);
      if (msg.type === 'ready') {
        if (room.phase !== 'waiting') return error(ws, 'match_in_progress');
        p.ready = msg.ready;
        return broadcastPlayers(room);
      }
      if (msg.type === 'start') {
        if (room.phase !== 'waiting') return error(ws, 'match_in_progress');
        if (hostOf(room) !== me.id) return error(ws, 'not_host');
        const c = connected(room).map(([, q]) => q);
        if (!c.every((q) => q.ready) || !c.some((q) => q.team === 'a') || !c.some((q) => q.team === 'b')) return error(ws, 'not_ready');
        room.phase = 'drawing';
        for (const q of c) q.ready = false;
        for (const q of c) send(q.ws, { type: 'round_start', round: 1, matchRound: 1, matchRounds: 5, word: 'cat', durationMs: 35000, aiDelayMs: 5000 });
        return broadcastPlayers(room);
      }
      if (msg.type === 'stroke') {
        if (room.phase !== 'drawing' || !p.team) return error(ws, 'not_drawing');
        room.seq += 1;
        const out = { type: 'stroke', seq: room.seq, team: p.team, cid: msg.cid, by: me.id, points: msg.points, color: msg.color, width: msg.width };
        for (const [, q] of connected(room)) if (q.team === p.team) send(q.ws, out);
        return undefined;
      }
      return error(ws, 'bad_message');
    });
  });

  return {
    url: `ws://127.0.0.1:${wss.address().port}/ws`,
    rooms,
    received,
    async close() {
      for (const c of wss.clients) c.terminate();
      await new Promise((r) => wss.close(r));
    },
  };
}
