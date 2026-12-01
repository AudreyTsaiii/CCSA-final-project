// Per-connection limits (design §2, D14): at most 30 stroke/clear per second and 2 chat per
// second. Over the limit the message is dropped (rate_limited); 3 violations within 10 s close
// the connection with 1008. Every frame of any kind (also invalid ones) also counts against a
// general cap of 100 per second, so junk cannot be sent without limit. Sliding one-second
// windows; pure: the caller passes the arrival time.
export type Kind = 'draw' | 'chat' | 'frame';
export type Verdict = 'ok' | 'limited' | 'close';

export type LimitOptions = { drawPerSec: number; chatPerSec: number; framesPerSec: number; maxViolations: number; violationWindowMs: number };
export const DEFAULT_LIMITS: LimitOptions = { drawPerSec: 30, chatPerSec: 2, framesPerSec: 100, maxViolations: 3, violationWindowMs: 10_000 };

export function createLimiter(opts: LimitOptions = DEFAULT_LIMITS) {
  const sent: Record<Kind, number[]> = { draw: [], chat: [], frame: [] };
  const max: Record<Kind, number> = { draw: opts.drawPerSec, chat: opts.chatPerSec, frame: opts.framesPerSec };
  let violations: number[] = [];
  return (kind: Kind, nowMs: number): Verdict => {
    const window = sent[kind];
    while (window.length > 0 && window[0]! <= nowMs - 1000) window.shift();
    if (window.length < max[kind]) {
      window.push(nowMs);
      return 'ok';
    }
    violations = violations.filter((t) => t > nowMs - opts.violationWindowMs);
    violations.push(nowMs);
    return violations.length >= opts.maxViolations ? 'close' : 'limited';
  };
}
