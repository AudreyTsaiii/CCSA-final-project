// Stub service: behaves like a DrawGuess service from Kubernetes' point of view
// (probes, metrics, WebSocket, graceful shutdown) with no game logic. Used as a
// placeholder image until the real services exist, and as the bad release in demo 8.
// Configuration (env): see services/stub/README.md.
import http from 'node:http';
import os from 'node:os';
import { Worker } from 'node:worker_threads';
import { WebSocketServer } from 'ws';

// /burn spins in a worker thread: blocking the main event loop would starve the
// probes, and Kubernetes would mark the pod unready or restart it (seen in k3d).
const BURN_WORKER = `
  const { workerData, parentPort } = require('node:worker_threads');
  const until = Date.now() + workerData;
  while (Date.now() < until);
  parentPort.postMessage(workerData);
`;
const MAX_CONCURRENT_BURNS = 4;
let activeBurns = 0;

const env = process.env;
const int = (v, d) => (v === undefined || v === '' ? d : Number.parseInt(v, 10));

const cfg = {
  port: int(env.PORT, 8080),
  component: env.COMPONENT ?? 'generic',
  version: env.VERSION ?? 'dev',
  readyDelayMs: int(env.READY_DELAY_MS, 0),
  failReady: env.FAIL_READY === '1',
  crashAfterMs: int(env.CRASH_AFTER_MS, 0),
  shutdownDelayMs: int(env.SHUTDOWN_DELAY_MS, 2000),
  // Synthetic, moving metric values so dashboards and alerts can be built before the
  // real services exist; POST /fake sets the AI circuit and queue gauges.
  fakeMetrics: env.FAKE_METRICS === '1',
  // Busy CPU per received WebSocket message, on the main thread like a real server's
  // parse/validate/Redis/fan-out work, so a load test can drive the HPA (P3-3). 0 = off.
  fakeWorkUs: int(env.FAKE_WORK_US, 0),
};
const pod = os.hostname();
const startedAt = Date.now();
let shuttingDown = false;
const clients = new Set();
const requests = new Map(); // path -> count

// AGENTS.md rule 9: one JSON object per line on stdout.
function log(level, msg, fields = {}) {
  const line = { ts: new Date().toISOString(), level, msg, pod, component: cfg.component, version: cfg.version, ...fields };
  process.stdout.write(`${JSON.stringify(line)}\n`);
}

function readiness() {
  if (shuttingDown) return { ready: false, reason: 'shutting down' };
  if (cfg.failReady) return { ready: false, reason: 'FAIL_READY=1' };
  const left = cfg.readyDelayMs - (Date.now() - startedAt);
  if (left > 0) return { ready: false, reason: `starting, ready in ${left} ms` };
  return { ready: true };
}

// The docs/architecture.md §8 metric names, so dashboards, ServiceMonitors and alert
// rules can be built before the real services exist. Histogram buckets are part of the
// contract: 0.15 s is a boundary so "fan-out p99 < 150 ms" (G4) reads exactly.
const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5];
function newHistogram() {
  return { counts: new Array(BUCKETS.length).fill(0), sum: 0, count: 0 };
}
function observe(h, seconds) {
  for (let i = 0; i < BUCKETS.length; i++) if (seconds <= BUCKETS[i]) h.counts[i] += 1;
  h.sum += seconds;
  h.count += 1;
}
const fanout = newHistogram(); // observed on every echoed WebSocket message
const inference = newHistogram(); // synthetic, FAKE_METRICS only
const fake = { circuitOpen: 0, queuePending: 0, processed: 0, reconnects: 0, rooms: null, canvases: null, fanoutMs: null };

// I5 (docs/phase-0.5-design.md §6): active rooms. A /fake?rooms=N override wins; otherwise
// one room per 4 connected sockets with FAKE_METRICS, else 0.
function activeRooms() {
  if (fake.rooms !== null) return fake.rooms;
  return cfg.fakeMetrics ? Math.ceil(clients.size / 4) : 0;
}
// I5 activeCanvases (team mode, ADR-008: what KEDA scales ai-inference on): 2 x the rooms
// playing a match. The stub has no lobby, so every active room counts; /fake?canvases=N wins.
function activeCanvases() {
  return fake.canvases !== null ? fake.canvases : 2 * activeRooms();
}

if (cfg.fakeMetrics && cfg.component === 'ai-inference') {
  // About 10 snapshots/s at 15-45 ms each.
  setInterval(() => {
    for (let i = 0; i < 10; i++) observe(inference, 0.015 + Math.random() * 0.03);
    fake.processed += 10;
  }, 1000).unref();
}

const histogramLines = (name, help, h) => [
  `# HELP ${name} ${help}`,
  `# TYPE ${name} histogram`,
  ...BUCKETS.map((le, i) => `${name}_bucket{le="${le}"} ${h.counts[i]}`),
  `${name}_bucket{le="+Inf"} ${h.count}`,
  `${name}_sum ${h.sum}`,
  `${name}_count ${h.count}`,
];
const gauge = (name, help, value = 0) => [`# HELP ${name} ${help}`, `# TYPE ${name} gauge`, `${name} ${value}`];
const counter = (name, help, value = 0) => [`# HELP ${name} ${help}`, `# TYPE ${name} counter`, `${name} ${value}`];

function metrics() {
  const lines = [
    '# HELP drawguess_stub_info Stub service identity (value is always 1).',
    '# TYPE drawguess_stub_info gauge',
    `drawguess_stub_info{component="${cfg.component}",version="${cfg.version}"} 1`,
    '# HELP drawguess_stub_http_requests_total HTTP requests served by path.',
    '# TYPE drawguess_stub_http_requests_total counter',
    ...[...requests].map(([path, n]) => `drawguess_stub_http_requests_total{path="${path}"} ${n}`),
  ];
  if (cfg.component === 'game-server') {
    // FAKE_METRICS: one room per 4 connected sockets.
    const rooms = activeRooms();
    lines.push(
      ...gauge('drawguess_ws_connections', 'Open WebSocket connections.', clients.size),
      ...gauge('drawguess_rooms_active', 'Active rooms (stub: connections / 4 with FAKE_METRICS, else 0).', rooms),
      ...histogramLines('drawguess_stroke_fanout_seconds', 'Receive-to-forward latency of echoed messages.', fanout),
      ...counter('drawguess_reconnects_total', 'Client reconnects (stub: settable via /fake).', fake.reconnects),
      ...counter('drawguess_rounds_interrupted_total', 'Interrupted rounds (stub: always 0).'),
      ...gauge('drawguess_ai_circuit_open', 'AI circuit breaker open (stub: settable via /fake).', fake.circuitOpen),
    );
  } else if (cfg.component === 'ai-inference') {
    lines.push(
      ...histogramLines('drawguess_ai_inference_seconds', 'Inference latency (stub: synthetic with FAKE_METRICS).', inference),
      ...counter('drawguess_ai_snapshots_processed_total', 'Snapshots processed (stub: synthetic with FAKE_METRICS).', fake.processed),
      ...gauge('drawguess_ai_queue_pending', 'AI queue backlog (stub: settable via /fake).', fake.queuePending),
    );
  }
  return `${lines.join('\n')}\n`;
}

function send(res, status, body, type = 'application/json') {
  res.writeHead(status, { 'content-type': type });
  res.end(type === 'application/json' ? JSON.stringify(body) : body);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://stub');
  requests.set(url.pathname, (requests.get(url.pathname) ?? 0) + 1);
  switch (url.pathname) {
    case '/healthz':
      return send(res, 200, 'ok\n', 'text/plain');
    case '/readyz': {
      const r = readiness();
      return send(res, r.ready ? 200 : 503, r);
    }
    case '/metrics':
      return send(res, 200, metrics(), 'text/plain; version=0.0.4');
    case '/burn': {
      // Burn CPU to drive HPA without a load test. Capped at 5 s and 4 at a time.
      const ms = Math.min(Math.max(int(url.searchParams.get('ms') ?? undefined, 100), 0), 5000);
      if (activeBurns >= MAX_CONCURRENT_BURNS) return send(res, 429, { error: 'too many concurrent burns', pod });
      activeBurns += 1;
      const worker = new Worker(BURN_WORKER, { eval: true, workerData: ms });
      worker.once('message', () => send(res, 200, { burnedMs: ms, pod }));
      worker.once('error', (err) => send(res, 500, { error: String(err) }));
      worker.once('exit', () => { activeBurns -= 1; });
      return undefined;
    }
    case '/internal/rooms':
      // I5: what KEDA's metrics-api trigger reads. Only the game-server serves it.
      if (cfg.component !== 'game-server') return send(res, 404, { error: 'not found' });
      return send(res, 200, { activeRooms: activeRooms(), activeCanvases: activeCanvases() });
    case '/fake': {
      // FAKE_METRICS only: POST /fake?circuit=1&queue=30&reconnects=5 sets gauges/adds to counters.
      if (!cfg.fakeMetrics) return send(res, 404, { error: 'FAKE_METRICS is off' });
      if (req.method !== 'POST') return send(res, 405, { error: 'use POST' });
      const q = url.searchParams;
      if (q.has('circuit')) fake.circuitOpen = q.get('circuit') === '1' ? 1 : 0;
      if (q.has('queue')) fake.queuePending = Math.max(0, int(q.get('queue'), 0));
      if (q.has('reconnects')) fake.reconnects += Math.max(0, int(q.get('reconnects'), 0));
      // rooms=N overrides the active-room count (I5, KEDA tests); rooms=auto goes back to connections / 4.
      if (q.has('rooms')) fake.rooms = q.get('rooms') === 'auto' ? null : Math.max(0, int(q.get('rooms'), 0));
      // canvases=N overrides activeCanvases (rooms in a lobby, i.e. fewer than 2 x rooms); auto = 2 x rooms.
      if (q.has('canvases')) fake.canvases = q.get('canvases') === 'auto' ? null : Math.max(0, int(q.get('canvases'), 0));
      // fanoutMs=N records every echoed message as N ms of fan-out latency (HighFanoutLatency tests).
      if (q.has('fanoutMs')) fake.fanoutMs = q.get('fanoutMs') === 'auto' ? null : Math.max(0, int(q.get('fanoutMs'), 0));
      log('info', 'fake metrics set', { ...fake });
      return send(res, 200, { pod, ...fake });
    }
    case '/':
      return send(res, 200, { component: cfg.component, version: cfg.version, pod, ...readiness() });
    default:
      return send(res, 404, { error: 'not found' });
  }
});

// WebSocket echo on /ws: first message is {"type":"hello"}, then every message is echoed.
const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  const { pathname } = new URL(req.url, 'http://stub');
  if (pathname !== '/ws' || shuttingDown) {
    socket.end('HTTP/1.1 503 Service Unavailable\r\n\r\n');
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    clients.add(ws);
    ws.on('close', () => clients.delete(ws));
    ws.on('message', (data, isBinary) => {
      const t0 = process.hrtime.bigint();
      if (cfg.fakeWorkUs > 0) {
        const until = t0 + BigInt(cfg.fakeWorkUs) * 1000n;
        while (process.hrtime.bigint() < until);
      }
      ws.send(data, { binary: isBinary }, () => {
        const measured = Number(process.hrtime.bigint() - t0) / 1e9;
        observe(fanout, fake.fanoutMs !== null ? fake.fanoutMs / 1000 : measured);
      });
    });
    ws.send(JSON.stringify({ type: 'hello', pod, version: cfg.version }));
  });
});

// AGENTS.md rule 3: on SIGTERM stop being ready, tell clients to reconnect, keep
// serving probes for SHUTDOWN_DELAY_MS (so the endpoint is removed first), then exit.
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log('info', 'shutdown started', { signal, clients: clients.size, drainMs: cfg.shutdownDelayMs });
  for (const ws of clients) {
    ws.send(JSON.stringify({ type: 'reconnect', reason: 'shutdown' }));
    ws.close(1012, 'service restart');
  }
  setTimeout(() => {
    server.close(() => {
      log('info', 'shutdown complete');
      process.exit(0);
    });
    server.closeAllConnections();
  }, cfg.shutdownDelayMs).unref();
  // Hard stop well before terminationGracePeriodSeconds (30 s).
  setTimeout(() => process.exit(0), 25_000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

if (cfg.crashAfterMs > 0) {
  setTimeout(() => {
    log('error', 'crashing on purpose', { crashAfterMs: cfg.crashAfterMs });
    process.exit(1);
  }, cfg.crashAfterMs);
}

server.listen(cfg.port, () => {
  // Actual port last: with PORT=0 the OS picks one, and cfg.port would say 0.
  log('info', 'listening', { ...cfg, port: server.address().port });
});
