#!/usr/bin/env node
// Start the mock game-server. Configuration via environment variables (README.md).
import { createMockServer } from './server.js';

const num = (name, fallback) => (process.env[name] === undefined ? fallback : Number(process.env[name]));

const server = createMockServer({
  host: process.env.HOST ?? '127.0.0.1',
  port: num('PORT', 8090),
  roundMs: num('ROUND_MS', 35_000),
  aiDelayMs: num('AI_DELAY_MS', 5_000),
  snapshotMs: num('SNAPSHOT_MS', 1_000),
  aiAnswerMs: num('AI_ANSWER_MS', 300),
  pCorrect: num('P_CORRECT', 0.05),
  betweenMs: num('BETWEEN_MS', 5_000),
  matchRounds: num('MATCH_ROUNDS', 5),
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
