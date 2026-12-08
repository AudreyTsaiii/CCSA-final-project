import { MAX_POINTS, type Point } from './protocol.ts';

export const CHUNK_MS = 50;

/** Round to 4 decimals (0.1 px on a 1000 px canvas) and clamp to the 0..1 canvas. */
export function normalize(x: number, y: number, width: number, height: number): Point {
  const clamp = (v: number) => Math.min(1, Math.max(0, v));
  const round = (v: number) => Math.round(v * 10_000) / 10_000;
  return [round(clamp(x / width)), round(clamp(y / height))];
}

/**
 * Turns one pointer drag into protocol strokes: a long drag is sent as several strokes,
 * at most one every 50 ms and at most 256 points each (docs/phase-0.5-design.md §2).
 * Each chunk after the first starts with the previous chunk's last point, so the line has
 * no gaps.
 */
export class StrokeBuilder {
  #points: Point[] = [];
  #lastFlush = 0;

  begin(p: Point, now: number): void {
    this.#points = [p];
    this.#lastFlush = now;
  }

  get active(): boolean {
    return this.#points.length > 0;
  }

  /** Points drawn but not sent yet (for the local preview). */
  get pending(): readonly Point[] {
    return this.#points;
  }

  /** Adds a point; returns a chunk to send now, or null. */
  move(p: Point, now: number): Point[] | null {
    if (!this.active) return null;
    const last = this.#points[this.#points.length - 1];
    if (last[0] === p[0] && last[1] === p[1]) return null;
    this.#points.push(p);
    const full = this.#points.length >= MAX_POINTS;
    if (full || (now - this.#lastFlush >= CHUNK_MS && this.#points.length >= 2)) return this.#flush(now);
    return null;
  }

  /** Ends the drag; returns the last chunk (a single point for a tap), or null. */
  end(now: number): Point[] | null {
    if (!this.active) return null;
    const chunk = this.#points.length > 1 || !this.#sentAny ? this.#flush(now) : null;
    this.#points = [];
    this.#sentAny = false;
    return chunk;
  }

  #sentAny = false;

  #flush(now: number): Point[] {
    const chunk = this.#points;
    this.#points = [chunk[chunk.length - 1]];
    this.#lastFlush = now;
    this.#sentAny = true;
    return chunk;
  }
}
