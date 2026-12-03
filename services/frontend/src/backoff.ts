/**
 * Reconnect delay (D11): 250 ms base, doubled per failed attempt, capped at 5 s, then
 * ±50 % random jitter, so the clients of a dead pod do not all hit the survivors at once.
 * attempt 0 is the first retry.
 */
export const BACKOFF = { baseMs: 250, factor: 2, capMs: 5_000, jitter: 0.5 } as const;

export function backoffDelay(attempt: number, random: () => number = Math.random): number {
  const raw = Math.min(BACKOFF.capMs, BACKOFF.baseMs * BACKOFF.factor ** Math.max(0, attempt));
  const spread = 1 + BACKOFF.jitter * (2 * random() - 1);
  return Math.round(raw * spread);
}
