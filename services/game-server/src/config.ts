// Configuration from the environment only (contracts/services.md). No hard-coded hosts or
// ports: local runs get REDIS_URL / PG* from `make dev-env` (Redis 16379, PostgreSQL 15432).
import os from 'node:os';
import { ABANDONED_MS, MAX_POINTS, MAX_STROKES } from './room.ts';

export type Config = {
  port: number;
  redisUrl: string;
  // Scores in PostgreSQL (pg reads PG* itself). Required unless PG_DISABLED=1 (local runs or
  // tests without PostgreSQL): without PGHOST the server then stays unready (503).
  pgEnabled: boolean;
  pgConfigured: boolean;
  snapshotIntervalMs: number;
  pod: string;
  component: string;
  version: string;
  logLevel: string;
  keyPrefix: string; // tests only: prepended to every key and channel (R3)
  roundMs: number; // team mode (C's rules on PR #2): 35 s, the first aiDelayMs included; overridable for tests only
  aiDelayMs: number; // the AI guesses from 5 s into a round on; overridable for tests only
  breakMs: number; // design §9: 5 s; overridable for tests only
  strokeCap: number; // D10: 2000 strokes per canvas; overridable for tests only
  pointsCap: number; // points per canvas (bounds the worker's raster time, PR #1 Q12); provisional
  abandonedMs: number; // a match nobody is connected to this long goes back to the lobby; overridable for tests only
  leaseMs: number; // the room owner lease (renewed every 250 ms): a dead owner is replaced within it (P2-3: < 3 s)
  stallMs: number; // D6: a round whose owner was gone longer than this was interrupted (leaseMs + 2 s)
};

function int(env: NodeJS.ProcessEnv, name: string, fallback: number, min: number, max: number): number {
  const v = env[name];
  if (v === undefined || v === '') return fallback;
  if (!/^\d+$/.test(v)) throw new Error(`${name} must be an integer, got ${JSON.stringify(v)}`);
  const n = Number(v);
  if (n < min || n > max) throw new Error(`${name} must be between ${min} and ${max}`);
  return n;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  if (!env.REDIS_URL) throw new Error('REDIS_URL is required (e.g. eval "$(make -s dev-env)")');
  const pod = env.POD_NAME || os.hostname();
  if (!/^[A-Za-z0-9._-]+$/.test(pod)) throw new Error('POD_NAME must match [A-Za-z0-9._-]+');
  const leaseMs = int(env, 'LEASE_MS', 2000, 500, 60_000);
  const stallMs = int(env, 'STALL_MS', 4000, 500, 600_000);
  // an ordinary takeover after a dead owner takes about leaseMs: that alone is no interruption (D6)
  if (stallMs < leaseMs + 500) throw new Error('STALL_MS must be at least LEASE_MS + 500');
  return {
    port: int(env, 'PORT', 8080, 0, 65535),
    redisUrl: env.REDIS_URL,
    pgEnabled: env.PG_DISABLED !== '1',
    pgConfigured: Boolean(env.PGHOST),
    snapshotIntervalMs: int(env, 'SNAPSHOT_INTERVAL_MS', 1000, 100, 60_000),
    pod,
    component: env.COMPONENT || 'game-server',
    version: env.VERSION || 'dev',
    logLevel: env.LOG_LEVEL || 'info',
    keyPrefix: env.KEY_PREFIX ?? '',
    roundMs: int(env, 'ROUND_MS', 35_000, 1000, 600_000),
    aiDelayMs: int(env, 'AI_DELAY_MS', 5000, 0, 600_000),
    breakMs: int(env, 'BREAK_MS', 5000, 100, 60_000),
    strokeCap: int(env, 'STROKE_CAP', MAX_STROKES, 1, MAX_STROKES),
    pointsCap: int(env, 'POINTS_CAP', MAX_POINTS, 1, 1_000_000),
    abandonedMs: int(env, 'ABANDONED_MS', ABANDONED_MS, 0, 3_600_000),
    leaseMs,
    stallMs,
  };
}
