#!/usr/bin/env node
// Player probe for demo scripts (P3-4): N WebSocket clients that follow the client rules of
// docs/phase-0.5-design.md §2 and measure every outage they live through.
//   - I1 proto 2 (src/autopilot.js): join, answer pings, ready in the lobby, the room's host
//     starts the match; rooms of --room-size players (<prefix>-0, <prefix>-1, ...);
//   - a small `stroke` every second while the round is drawing (the stub echoes it, the real
//     game-server sends it back to the team); any received message proves the path is alive;
//   - 5 s without a message = dead connection (D15); 3 s timeout per connection attempt;
//   - reconnect with backoff 250 ms x 2^n, capped at 5 s, +-50 % jitter (D11); after a
//     server `reconnect` message, wait 0-500 ms first.
// Usage: node src/probe.js --url ws://127.0.0.1:8080/ws --clients 30 --duration 60 [--room demo-probe --room-size 6]
// Prints one JSON summary on stdout; progress goes to stderr.
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createPlayer, ROOM_SIZE } from './autopilot.js';

export const RULES = { silenceMs: 5000, connectTimeoutMs: 3000, strokeEveryMs: 1000, backoffBaseMs: 250, backoffCapMs: 5000 };

export function backoffMs(attempt, random = Math.random) {
  const base = Math.min(RULES.backoffCapMs, RULES.backoffBaseMs * 2 ** attempt);
  return Math.round(base * (0.5 + random())); // +-50 %
}

function parseArgs(argv) {
  const opts = { url: 'ws://127.0.0.1:8080/ws', clients: 30, duration: 60, room: 'demo-probe', roomSize: ROOM_SIZE };
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i].replace(/^--/, '').replace(/-([a-z])/g, (_, c) => c.toUpperCase());
    opts[key] = ['clients', 'duration', 'roomSize'].includes(key) ? Number(argv[i + 1]) : argv[i + 1];
  }
  return opts;
}

// Client i of n -> its room and how many players that room gets (the last one may be short).
export function roomOf(index, clients, prefix, roomSize) {
  const r = Math.floor(index / roomSize);
  return { room: `${prefix}-${r}`, roomSize: Math.min(roomSize, clients - r * roomSize) };
}

// Rounds as one player sees them (demo 4, D6: every round_start has a round_end). Kept across
// the player's reconnects. A round ends with round_end, or, for a player who was away when it
// ended, with the state it gets back (a later round, or the same round no longer drawing):
// counted apart as endedFromState. Only the round that was running when the player went away
// (`current`) can end unseen like that; an older round without its round_end was missed while
// connected and stays unended. The round still drawing when the probe stops is not missing.
export function newRounds() {
  return { started: new Set(), ended: new Set(), endedFromState: 0, current: null };
}
export function trackRounds(r, msg) {
  if (msg.type === 'round_start') { r.started.add(msg.round); r.current = msg.round; }
  else if (msg.type === 'round_end') { r.ended.add(msg.round); r.current = null; }
  else if (msg.type === 'match_end') r.current = null;
  else if (msg.type === 'state' && Number.isInteger(msg.round)) {
    const n = r.current;
    if (n !== null && r.started.has(n) && !r.ended.has(n) && (n < msg.round || (n === msg.round && msg.phase !== 'drawing'))) {
      r.ended.add(n);
      r.endedFromState += 1;
    }
    r.current = msg.phase === 'drawing' ? msg.round : null;
  }
}
export function unendedRounds(r) {
  return [...r.started].filter((n) => !r.ended.has(n) && n !== r.current);
}

// One simulated player. Resolves with its outages and game counters when `endAt` passes or
// `signal` aborts.
export function runClient({ url, room, roomSize = ROOM_SIZE, index, endAt, signal, log = () => {} }) {
  return new Promise((resolveClient) => {
    const playerId = randomUUID();
    const outages = [];
    let attempt = 0;
    let seq = 0;
    let lastMessageAt = null; // last message of the connection that just died
    let outage = null; // {detectedAt, lastMessageAt, attempts, reason}
    let finished = false;
    const game = { server: null, strokesSent: 0, strokesAcked: 0, roundStarts: 0, matchStarts: 0, errors: {}, rounds: newRounds() };
    const nextCid = () => `${playerId}:${++seq}`;

    const finish = () => {
      if (finished) return;
      finished = true;
      if (outage) outages.push({ ...outage, recoveredAt: null, reconnectMs: null, gapMs: null });
      resolveClient({ index, outages, game });
    };
    const stopTimer = setTimeout(finish, Math.max(0, endAt - Date.now()));
    signal?.addEventListener('abort', finish, { once: true });

    function connect() {
      if (finished) return;
      const ws = new WebSocket(url, { handshakeTimeout: RULES.connectTimeoutMs });
      let lastAt = Date.now();
      let gotMessage = false;
      let closedReason = null;
      const connectTimer = setTimeout(() => { closedReason = 'connect-timeout'; ws.terminate(); }, RULES.connectTimeoutMs);
      let strokeTimer = null;
      let watchdog = null;
      const player = createPlayer({ playerId, nextCid, roomSize });
      const send = (m) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(m)); };

      ws.on('open', () => {
        send(player.join(room, `probe-${index}`));
        strokeTimer = setInterval(() => {
          if (ws.readyState !== WebSocket.OPEN || !player.canDraw()) return;
          game.strokesSent += 1;
          send({ type: 'stroke', cid: nextCid(), points: [[Math.random(), Math.random()]], color: '#000000', width: 4 });
        }, RULES.strokeEveryMs);
        watchdog = setInterval(() => {
          if (Date.now() - lastAt > RULES.silenceMs) { closedReason = 'silent'; ws.terminate(); }
        }, 250);
      });
      ws.on('message', (data) => {
        lastAt = Date.now();
        if (!gotMessage) {
          gotMessage = true;
          clearTimeout(connectTimer);
          attempt = 0;
          if (outage) {
            outages.push({ ...outage, recoveredAt: lastAt, reconnectMs: lastAt - outage.detectedAt, gapMs: lastAt - outage.lastMessageAt });
            log(`client ${index}: back after ${lastAt - outage.detectedAt} ms (${outage.reason})`);
            outage = null;
          }
        }
        let msg = null;
        try { msg = JSON.parse(data.toString()); } catch { /* not JSON: still proves liveness */ }
        if (!msg) return;
        for (const reply of player.onMessage(msg, lastAt)) send(reply);
        game.server ??= player.state.server;
        if (msg.type === 'stroke' && typeof msg.cid === 'string' && msg.cid.startsWith(`${playerId}:`)) game.strokesAcked += 1;
        if (msg.type === 'round_start') { game.roundStarts += 1; if (msg.matchRound === 1) game.matchStarts += 1; }
        trackRounds(game.rounds, msg);
        if (msg.type === 'error') {
          game.errors[msg.code] = (game.errors[msg.code] || 0) + 1;
          if (game.errors[msg.code] === 1) log(`client ${index}: error ${msg.code}: ${msg.message}`);
        }
        if (msg.type === 'reconnect') { closedReason = 'server-reconnect'; ws.close(); }
      });
      ws.on('error', () => { if (!closedReason) closedReason = 'error'; });
      ws.on('close', () => {
        clearTimeout(connectTimer);
        clearInterval(strokeTimer);
        clearInterval(watchdog);
        if (finished) return;
        const now = Date.now();
        if (gotMessage) lastMessageAt = lastAt;
        if (!outage) {
          // Silent death is detected only when the watchdog fires; everything else now.
          outage = { detectedAt: now, lastMessageAt: lastMessageAt ?? now, attempts: 0, reason: closedReason ?? 'closed' };
        }
        outage.attempts += 1;
        const delay = closedReason === 'server-reconnect' && gotMessage ? Math.round(Math.random() * 500) : backoffMs(attempt++);
        setTimeout(connect, delay);
      });
    }

    connect();
    // Keep the timer from holding the process open after everything else ends.
    stopTimer.unref?.();
  });
}

export function summarize(results, opts) {
  const outages = results.flatMap((r) => r.outages.map((o) => ({ client: r.index, ...o })));
  const recovered = outages.filter((o) => o.reconnectMs !== null);
  const sorted = recovered.map((o) => o.reconnectMs).sort((a, b) => a - b);
  const pct = (p) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)] : null);
  const reasons = {};
  for (const o of outages) reasons[o.reason] = (reasons[o.reason] || 0) + 1;
  const games = results.map((r) => r.game ?? { errors: {} });
  const errors = {};
  for (const g of games) for (const [code, n] of Object.entries(g.errors)) errors[code] = (errors[code] || 0) + n;
  const sum = (k) => games.reduce((n, g) => n + (g[k] ?? 0), 0);
  return {
    url: opts.url, clients: opts.clients, durationS: opts.duration,
    // What the server spoke (stub = echo, game = proto 2 game-server), and whether the players
    // got to play: matches started, strokes drawn and sent back, error codes received.
    server: [...new Set(games.map((g) => g.server ?? 'none'))].sort().join(','),
    rooms: opts.rooms ?? null,
    playingClients: games.filter((g) => g.strokesAcked > 0).length,
    strokes: { sent: sum('strokesSent'), acked: sum('strokesAcked') },
    roundStarts: sum('roundStarts'), matchStarts: sum('matchStarts'),
    // Per player: rounds seen starting, seen ending (round_end or the state after a reconnect),
    // and seen starting but never ending (not counting the one still drawing at the stop).
    rounds: {
      started: games.reduce((n, g) => n + (g.rounds?.started.size ?? 0), 0),
      ended: games.reduce((n, g) => n + (g.rounds ? [...g.rounds.started].filter((x) => g.rounds.ended.has(x)).length : 0), 0),
      endedFromState: games.reduce((n, g) => n + (g.rounds?.endedFromState ?? 0), 0),
      unended: games.reduce((n, g) => n + (g.rounds ? unendedRounds(g.rounds).length : 0), 0),
      unendedDetail: results.flatMap((r) => (r.game?.rounds ? unendedRounds(r.game.rounds).map((round) => ({ client: r.index, round })) : [])),
    },
    errors,
    affectedClients: new Set(outages.map((o) => o.client)).size,
    outages: outages.length, unrecovered: outages.length - recovered.length, reasons,
    reconnectMs: { p50: pct(50), p95: pct(95), max: sorted.at(-1) ?? null },
    gapMs: { max: recovered.reduce((m, o) => Math.max(m, o.gapMs), 0) || null },
    detail: outages,
  };
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const endAt = Date.now() + opts.duration * 1000;
  const log = (m) => process.stderr.write(`${m}\n`);
  // SIGTERM/SIGINT end the run early and still print the summary (demo scripts stop the
  // probe once the scenario is over). --duration is then only an upper bound.
  const ac = new AbortController();
  process.on('SIGTERM', () => ac.abort());
  process.on('SIGINT', () => ac.abort());
  const clients = Array.from({ length: opts.clients }, (_, index) =>
    runClient({ url: opts.url, ...roomOf(index, opts.clients, opts.room, opts.roomSize), index, endAt, signal: ac.signal, log }));
  const summary = summarize(await Promise.all(clients), { ...opts, rooms: Math.ceil(opts.clients / opts.roomSize) });
  process.stdout.write(`${JSON.stringify(summary)}\n`);
  process.exit(0);
}

if (import.meta.url === `file://${process.argv[1]}`) main();
