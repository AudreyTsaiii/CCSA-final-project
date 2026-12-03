/**
 * Round timer. The server is authoritative: the client counts down locally from the last
 * timeLeftMs and is corrected on every state, round_start and ai_status (design doc §2).
 */
export class Countdown {
  #leftMs = 0;
  #at = 0;
  #paused = true;

  set(leftMs: number, paused: boolean, now: number): void {
    this.#leftMs = Math.max(0, leftMs);
    this.#at = now;
    this.#paused = paused;
  }

  pause(now: number): void {
    if (this.#paused) return;
    this.#leftMs = this.left(now);
    this.#at = now;
    this.#paused = true;
  }

  resume(now: number): void {
    if (!this.#paused) return;
    this.#at = now;
    this.#paused = false;
  }

  get paused(): boolean {
    return this.#paused;
  }

  left(now: number): number {
    if (this.#paused) return this.#leftMs;
    return Math.max(0, this.#leftMs - (now - this.#at));
  }
}

export function formatClock(ms: number): string {
  const s = Math.ceil(ms / 1000);
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
}
