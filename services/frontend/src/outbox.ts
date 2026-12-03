import type { OutboxMsg } from './protocol.ts';

export interface OutboxEntry {
  msg: OutboxMsg;
  /** Highest seq the client had seen when the entry was made (a pending clear hides strokes up to it). */
  baseSeq: number;
  /** Connection the entry was last sent on, or null if not sent yet. */
  sentOn: number | null;
}

/**
 * Strokes and clears the server has not acknowledged yet (D5). An entry leaves when the
 * server echoes its cid; after every reconnect the whole outbox is resent in order and the
 * server drops cids it already has, so nothing is lost or duplicated.
 *
 * A dropped duplicate gets no echo. The server handles one connection's messages in order,
 * so an echo for cid X also settles every entry sent before X on the same connection.
 */
export class Outbox {
  #items = new Map<string, OutboxEntry>();

  add(msg: OutboxMsg, baseSeq: number): OutboxEntry {
    const entry = { msg, baseSeq, sentOn: null };
    this.#items.set(msg.cid, entry);
    return entry;
  }

  /** Returns true if cid was waiting. */
  ack(cid: string): boolean {
    const entry = this.#items.get(cid);
    if (!entry) return false;
    if (entry.sentOn !== null) {
      for (const [k, e] of this.#items) {
        if (k === cid) break;
        if (e.sentOn === entry.sentOn) this.#items.delete(k);
      }
    }
    this.#items.delete(cid);
    return true;
  }

  entries(): OutboxEntry[] {
    return [...this.#items.values()];
  }

  get size(): number {
    return this.#items.size;
  }

  clear(): void {
    this.#items.clear();
  }
}

/**
 * cid = "<playerId>:<n>". n starts at the current time in ms, so a reloaded page never
 * reuses a cid the server has already seen (it would be dropped as a duplicate).
 */
export class CidSource {
  #playerId: string;
  #n: number;

  constructor(playerId: string, start: number = Date.now()) {
    this.#playerId = playerId;
    this.#n = Math.floor(start);
  }

  next(): string {
    this.#n += 1;
    return `${this.#playerId}:${this.#n}`;
  }
}
