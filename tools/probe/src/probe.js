#!/usr/bin/env node
// Player probe for demo scripts (P3-4): N WebSocket clients that follow the client rules of
// docs/phase-0.5-design.md §2 and measure every outage they live through.
//   - send `join`, then a small `stroke` every second (the stub echoes it, the real
//     game-server acknowledges it), so any received message proves the path is alive;
//   - 5 s without a message = dead connection (D15); 3 s timeout per connection attempt;
//   - reconnect with backoff 250 ms x 2^n, capped at 5 s, +-50 % jitter (D11); after a
//     server `reconnect` message, wait 0-500 ms first.
// Usage: node src/probe.js --url ws://127.0.0.1:8080/ws --clients 30 --duration 60
// Prints one JSON summary on stdout; progress goes to stderr.
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';

export const RULES = { silenceMs: 5000, connectTimeoutMs: 3000, strokeEveryMs: 1000, backoffBaseMs: 250, backoffCapMs: 5000 };

export function backoffMs(attempt, random = Math.random) {
  const base = Math.min(RULES.backoffCapMs, RULES.backoffBaseMs * 2 ** attempt);
  return Math.round(base * (0.5 + random())); // +-50 %
}

function parseArgs(argv) {
  const opts = { url: 'ws://127.0.0.1:8080/ws', clients: 30, duration: 60, room: 'demo-probe' };
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i].replace(/^--/, '');
    opts[key] = ['clients', 'duration'].includes(key) ? Number(argv[i + 1]) : argv[i + 1];
  }
  return opts;
}

// One simulated player. Resolves with its outages when `endAt` passes or `signal` aborts.
export function runClient({ url, room, index, endAt, signal, log = () => {} }) {
  return new Promise((resolveClient) => {
    const playerId = randomUUID();
    const outages = [];
    let attempt = 0;
    let seq = 0;
    let lastMessageAt = null; // last message of the connection that just died
    let outage = null; // {detectedAt, lastMessageAt, attempts, reason}
    let finished = false;

    const finish = () => {
      if (finished) return;
      finished = true;
      if (outage) outages.push({ ...outage, recoveredAt: null, reconnectMs: null, gapMs: null });
      resolveClient({ index, outages });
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

      ws.on('open', () => {
        ws.send(JSON.stringify({ type: 'join', proto: 1, room, name: `probe-${index}`, playerId }));
        strokeTimer = setInterval(() => {
          if (ws.readyState !== WebSocket.OPEN) return;
          seq += 1;
          ws.send(JSON.stringify({ type: 'stroke', cid: `${playerId}:${seq}`, points: [[Math.random(), Math.random()]], color: '#000000', width: 4 }));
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
        if (msg && msg.type === 'reconnect') { closedReason = 'server-reconnect'; ws.close(); }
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
  return {
    url: opts.url, clients: opts.clients, durationS: opts.duration,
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
  const clients = Array.from({ length: opts.clients }, (_, index) => runClient({ url: opts.url, room: opts.room, index, endAt, signal: ac.signal, log }));
  const summary = summarize(await Promise.all(clients), opts);
  process.stdout.write(`${JSON.stringify(summary)}\n`);
  process.exit(0);
}

if (import.meta.url === `file://${process.argv[1]}`) main();
