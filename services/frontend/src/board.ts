import type { OutboxEntry } from './outbox.ts';
import type { StrokeFields, StrokeRecord } from './protocol.ts';

/** The strokes of the current round the server has confirmed (they have a seq). */
export class Board {
  #strokes: StrokeRecord[] = [];

  reset(strokes: readonly StrokeRecord[]): void {
    this.#strokes = [];
    for (const s of strokes) this.add(s);
  }

  /** Adds a confirmed stroke; a seq already on the board is ignored. Returns true if added. */
  add(s: StrokeRecord): boolean {
    let i = this.#strokes.length;
    while (i > 0 && this.#strokes[i - 1].seq > s.seq) i -= 1;
    if (i > 0 && this.#strokes[i - 1].seq === s.seq) return false;
    this.#strokes.splice(i, 0, s);
    return true;
  }

  /** A clear with this seq removes every stroke before it. */
  clear(seq: number): void {
    this.#strokes = this.#strokes.filter((s) => s.seq > seq);
  }

  get strokes(): readonly StrokeRecord[] {
    return this.#strokes;
  }

  /**
   * After a replay (join with lastSeq) the server sends strokes but not clears. In proto 1
   * every seq is a stroke or a clear, so a seq in (lastSeq, seq] missing from the replay
   * means a clear happened while we were away; the newest missing seq is that clear.
   */
  applyReplay(lastSeq: number, seq: number, replay: readonly StrokeRecord[]): void {
    const have = new Set(replay.map((s) => s.seq));
    for (let n = seq; n > lastSeq; n -= 1) {
      if (!have.has(n)) {
        this.clear(n);
        break;
      }
    }
    for (const s of replay) this.add(s);
  }

  /** What to paint: confirmed strokes, then the strokes still in the outbox. */
  view(pending: readonly OutboxEntry[]): StrokeFields[] {
    let hideUpTo = 0;
    let from = 0;
    pending.forEach((e, i) => {
      if (e.msg.type === 'clear') {
        hideUpTo = Math.max(hideUpTo, e.baseSeq);
        from = i + 1;
      }
    });
    const out: StrokeFields[] = this.#strokes.filter((s) => s.seq > hideUpTo);
    for (const e of pending.slice(from)) if (e.msg.type === 'stroke') out.push(e.msg);
    return out;
  }
}
