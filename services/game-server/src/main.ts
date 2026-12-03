// game-server entry point: HTTP probes and metrics (I4), /internal/rooms (I5), WebSocket on /ws (I1).
// HTTP starts first: /healthz answers while the process lives, /readyz is 503 until Redis (and
// PostgreSQL) are reachable; dependencies are retried in the background, never fatal.
import http from 'node:http';
import { realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { loadConfig, type Config } from './config.ts';
import { createLogger, type Log } from './logger.ts';
import { createMetrics } from './metrics.ts';
import { createStore } from './store.ts';
import { createScores } from './scores.ts';
import { createGame } from './game.ts';
import { loadWords, CONNECTED_TTL_MS } from './room.ts';

const READY_CHECK_MS = 2000;
const INIT_RETRY_MS = 2000;

export async function startServer(cfg: Config, log: Log) {
  const metrics = createMetrics();
  const store = createStore({ redisUrl: cfg.redisUrl, keyPrefix: cfg.keyPrefix, pod: cfg.pod, staleMs: CONNECTED_TTL_MS, strokeCap: cfg.strokeCap, pointsCap: cfg.pointsCap, aiDelayMs: cfg.aiDelayMs, abandonedMs: cfg.abandonedMs });
  store.cmd.on('error', (e: Error) => log('warn', 'redis error', { error: e.message }));
  store.sub.on('error', (e: Error) => log('warn', 'redis subscriber error', { error: e.message }));
  const pgMissing = cfg.pgEnabled && !cfg.pgConfigured;
  const scores = cfg.pgEnabled && cfg.pgConfigured ? createScores(log) : null;
  if (pgMissing) log('error', 'PGHOST is not set: staying unready (set PG_DISABLED=1 to run without PostgreSQL)');
  else if (!scores) log('warn', 'PG_DISABLED=1: scores are not stored and /readyz ignores PostgreSQL');
  const game = createGame({ cfg, store, log, metrics, words: loadWords(), scores });

  let initialized = false; // Redis connected, consumer group exists, game loops running
  let ready = false;
  let stopping = false;
  // /readyz: Redis (command and subscriber connections) and PostgreSQL when configured,
  // checked in the background so a probe never waits on them; not ready from SIGTERM on.
  async function checkReady() {
    try {
      const ok = initialized && !pgMissing && (await store.ping()) && (scores ? await scores.ping() : true);
      if (ok !== ready) log('info', ok ? 'ready' : 'not ready');
      ready = ok;
    } catch (e) {
      if (ready) log('warn', 'not ready', { error: (e as Error).message });
      ready = false;
    }
  }

  const server = http.createServer((req, res) => {
    const path = (req.url ?? '/').split('?')[0];
    const reply = (code: number, body: string, type = 'text/plain') => {
      res.writeHead(code, { 'content-type': type });
      res.end(body);
    };
    if (path === '/healthz') return reply(200, 'ok\n');
    if (path === '/readyz') return ready && !stopping ? reply(200, 'ready\n') : reply(503, 'not ready\n');
    if (path === '/metrics') {
      metrics.registry.metrics().then(
        (text) => reply(200, text, metrics.registry.contentType),
        () => reply(500, 'metrics failed\n'),
      );
      return;
    }
    if (path === '/internal/rooms') {
      const now = Date.now();
      Promise.all([store.activeRooms(now), store.activeCanvases(now)]).then(
        ([activeRooms, activeCanvases]) => reply(200, JSON.stringify({ activeRooms, activeCanvases }), 'application/json'),
        () => reply(503, JSON.stringify({ error: 'redis unavailable' }), 'application/json'),
      );
      return;
    }
    reply(404, 'not found\n');
  });
  server.on('upgrade', (req, socket, head) => {
    if ((req.url ?? '').split('?')[0] !== '/ws' || !initialized || stopping) {
      socket.destroy();
      return;
    }
    game.handleUpgrade(req, socket, head);
  });
  await new Promise<void>((resolve) => server.listen(cfg.port, resolve));
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : cfg.port;
  log('info', 'listening', { port });

  // Connect to Redis, retrying until it works (or we stop).
  let initTimer: NodeJS.Timeout | undefined;
  let cancelInit = () => {};
  const initialized$ = new Promise<void>((resolve) => {
    const attempt = async () => {
      if (stopping) return resolve();
      try {
        await store.connect();
        if (stopping) return resolve(); // stop() was called while connecting
        initialized = true;
        game.start();
        await checkReady();
        resolve();
      } catch (e) {
        if (stopping) return resolve();
        log('warn', 'cannot reach Redis yet; retrying', { error: (e as Error).message });
        initTimer = setTimeout(attempt, INIT_RETRY_MS);
      }
    };
    cancelInit = resolve;
    void attempt();
  });
  const readyTimer = setInterval(checkReady, READY_CHECK_MS);

  return {
    port,
    game,
    store,
    initialized: initialized$,
    async stop() {
      stopping = true;
      clearInterval(readyTimer);
      clearTimeout(initTimer);
      cancelInit(); // `initialized` settles even if Redis was never reached
      await game.shutdown();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await store.quit();
      await scores?.end();
    },
  };
}

// Run as a program (not when imported by the tests).
const entry = process.argv[1] ? pathToFileURL(realpathSync(process.argv[1])).href : '';
if (import.meta.url === entry) {
  let cfg: Config;
  try {
    cfg = loadConfig();
  } catch (e) {
    process.stdout.write(`${JSON.stringify({ ts: new Date().toISOString(), level: 'error', msg: (e as Error).message, pod: process.env.POD_NAME ?? 'unknown', component: 'game-server', version: process.env.VERSION ?? 'dev' })}\n`);
    process.exit(1);
  }
  const log = createLogger({ pod: cfg.pod, component: cfg.component, version: cfg.version, level: cfg.logLevel });
  const srv = await startServer(cfg, log);
  let stopping = false;
  for (const sig of ['SIGTERM', 'SIGINT'] as const) {
    process.on(sig, () => {
      if (stopping) process.exit(130);
      stopping = true;
      log('info', `${sig}: shutting down`);
      const force = setTimeout(() => process.exit(0), 20_000); // within the 25 s budget
      force.unref();
      srv.stop().finally(() => process.exit(0));
    });
  }
}
