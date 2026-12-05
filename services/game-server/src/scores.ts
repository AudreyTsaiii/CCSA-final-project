// Scores in PostgreSQL (architecture §1: players, rounds, scores). Redis is authoritative
// during play; each finished round is written here asynchronously, and a failure is only
// logged (it never blocks a round). pg reads PGHOST PGPORT PGDATABASE PGUSER PGPASSWORD.
import pg from 'pg';
import type { Log } from './logger.ts';
import type { RoundEnd } from './store.ts';

const SCHEMA = `CREATE TABLE IF NOT EXISTS round_scores (
  room text NOT NULL,
  round integer NOT NULL,
  round_started_ms bigint NOT NULL,
  player_id text NOT NULL,
  name text NOT NULL,
  delta integer NOT NULL,
  score integer NOT NULL,
  reason text NOT NULL,
  ended_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (room, round_started_ms, player_id)
)`;

export function createScores(log: Log) {
  const pool = new pg.Pool({ max: 2, connectionTimeoutMillis: 2000, idleTimeoutMillis: 30_000 });
  pool.on('error', (e) => log('warn', 'postgres pool error', { error: e.message }));
  let ready: Promise<void> | null = null;
  const writing = new Set<Promise<void>>(); // writes not finished yet (flushed at shutdown)
  const ensureSchema = () => {
    ready ??= pool.query(SCHEMA).then(
      () => undefined,
      (e: Error) => {
        ready = null; // retry next time
        throw e;
      },
    );
    return ready;
  };
  return {
    async ping(): Promise<boolean> {
      await pool.query('SELECT 1');
      return true;
    },
    // Fire and forget; idempotent (same round written twice is ignored). Retried a few times
    // (about 30 s in all); if PostgreSQL stays down longer, the round is missing there (the
    // live scores in Redis are unaffected). A durable retry queue is not part of P1-2.
    record(room: string, startedAt: number, end: RoundEnd) {
      if (end.scores.length === 0) return;
      const write = async () => {
        await ensureSchema();
        const values: unknown[] = [];
        const rows = end.scores.map((s, i) => {
          // PostgreSQL text cannot hold U+0000, which I1 allows in names
          values.push(room, end.round, startedAt, s.playerId, s.name.replaceAll('\u0000', '�'), s.delta, s.score, end.reason);
          const b = i * 8;
          return `($${b + 1},$${b + 2},$${b + 3},$${b + 4},$${b + 5},$${b + 6},$${b + 7},$${b + 8})`;
        });
        await pool.query(`INSERT INTO round_scores (room, round, round_started_ms, player_id, name, delta, score, reason) VALUES ${rows.join(',')} ON CONFLICT DO NOTHING`, values);
      };
      const job = (async () => {
        for (const wait of [0, 2000, 8000, 20_000]) {
          if (wait) await new Promise((r) => setTimeout(r, wait).unref());
          try {
            await write();
            return;
          } catch (e) {
            log('warn', 'writing scores failed', { room, round: end.round, error: (e as Error).message, retryIn: wait });
          }
        }
        log('error', 'scores of a round were not stored', { room, round: end.round });
      })();
      writing.add(job);
      void job.finally(() => writing.delete(job));
    },
    // Shutdown (P2-4): waits up to ms for the writes in progress; returns how many are left.
    async flush(ms: number): Promise<number> {
      if (writing.size === 0) return 0;
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([Promise.allSettled([...writing]), new Promise((r) => (timer = setTimeout(r, ms)))]);
      clearTimeout(timer);
      if (writing.size > 0) log('warn', 'shutdown: score writes still pending', { left: writing.size });
      return writing.size;
    },
    async end() {
      // a query stuck in PostgreSQL would hold pool.end(): at most 2 s (shutdown)
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([pool.end().catch(() => {}), new Promise((r) => (timer = setTimeout(r, 2000)))]);
      clearTimeout(timer);
    },
  };
}
export type Scores = ReturnType<typeof createScores>;
