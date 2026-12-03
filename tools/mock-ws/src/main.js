#!/usr/bin/env node
// Start the mock game-server. Configuration via environment variables (README.md).
import { createMockServer } from './server.js';

const num = (name, fallback) => (process.env[name] === undefined ? fallback : Number(process.env[name]));

const server = createMockServer({
  host: process.env.HOST ?? '127.0.0.1',
  port: num('PORT', 8090),
  roundMs: num('ROUND_MS', 20_000),
  betweenMs: num('BETWEEN_MS', 5_000),
  matchBreakMs: num('MATCH_BREAK_MS', 10_000),
  matchRounds: num('MATCH_ROUNDS', 5),
  aiDelayMs: num('AI_DELAY_MS', 600),
  pCorrect: num('P_CORRECT', 0.4),
});

await server.start();
process.stdout.write(`${JSON.stringify({
  ts: new Date().toISOString(), level: 'info', msg: 'mock-ws listening',
  ws: server.url, admin: server.httpUrl,
})}\n`);

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, async () => {
    server.reconnectAll('mock: shutting down');
    await server.stop();
    process.exit(0);
  });
}
