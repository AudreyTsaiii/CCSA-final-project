#!/usr/bin/env node
// CLI for the fake AI worker. Configuration (env):
//   REDIS_URL   required, e.g. redis://127.0.0.1:16379 (`eval "$(make -s dev-env)"`)
//   MODE        ok (default) | slow | down
//   P_CORRECT   probability that the top guess is the secret word, 0..1 (default 0.3)
//   AI_DELAY_MS delay before publishing in slow mode (default 2000)
//   POD_NAME    worker name: consumer name and Pub/Sub origin ai-inference/<POD_NAME>
//   KEY_PREFIX  prefix for every key and channel (default empty; for tests)
// SIGTERM / SIGINT: stop reading, finish the entry in progress, exit.
import { startFakeAi } from './fake-ai.js';

const env = process.env;
const pod = env.POD_NAME || `fake-ai-${process.pid}`;
const version = env.VERSION || 'dev';

function log(level, msg, fields = {}) {
  const line = { ts: new Date().toISOString(), level, msg, pod, component: 'fake-ai', version, ...fields };
  process.stdout.write(`${JSON.stringify(line)}\n`);
}

function num(name, fallback, pattern) {
  const v = env[name];
  if (v === undefined || v === '') return fallback;
  if (!pattern.test(v)) {
    log('error', `${name} is not a valid number: ${JSON.stringify(v)}`);
    process.exit(2);
  }
  return Number(v);
}

let ai;
try {
  ai = startFakeAi({
    redisUrl: env.REDIS_URL,
    keyPrefix: env.KEY_PREFIX ?? '',
    mode: env.MODE || 'ok',
    pCorrect: num('P_CORRECT', 0.3, /^(0(\.\d+)?|1(\.0+)?|\.\d+)$/),
    delayMs: num('AI_DELAY_MS', 2000, /^\d{1,9}$/),
    pod,
    log,
  });
} catch (e) {
  log('error', `cannot start: ${e.message}`);
  process.exit(1);
}

// Registered before waiting for Redis, so a signal during start-up also exits cleanly.
let stopping = false;
for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    if (stopping) process.exit(130); // a second signal: leave now
    stopping = true;
    log('info', `${sig}: stopping`, { ...ai.stats });
    try {
      await ai.stop();
    } catch (e) {
      log('warn', `stop: ${e.message}`);
    } finally {
      process.exit(0);
    }
  });
}

try {
  await ai.ready;
} catch (e) {
  if (!stopping) {
    log('error', `cannot start: ${e.message}`);
    process.exit(1);
  }
}
