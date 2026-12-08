import { backoffDelay } from './backoff.ts';
import { Board } from './board.ts';
import { CidSource, Outbox } from './outbox.ts';
import {
  CLOSE_REPLACED, PROTO, RESEND_PER_SEC, parseServerMessage,
  type ClientMsg, type JoinMsg, type OutboxMsg, type Phase, type ServerMsg, type StrokeFields, type Team,
} from './protocol.ts';

/** replaced: another tab of the same player took the seat (close code 4001); no reconnect. */
export type Status = 'connecting' | 'connected' | 'reconnecting' | 'closed' | 'replaced';

/** The part of the browser WebSocket this client uses (Node 24 has the same global). */
export interface SocketLike {
  readonly readyState: number;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onclose: ((ev: { code?: number }) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  send(data: string): void;
  close(): void;
}

export interface ClientOptions {
  url: string;
  room: string;
  name: string;
  playerId: string;
  createSocket?: (url: string) => SocketLike;
  random?: () => number;
  /** No server message for this long = dead connection (D15). */
  heartbeatMs?: number;
  /** A connection attempt that is not open by then is abandoned (D15). */
  connectTimeoutMs?: number;
  /** At most this many strokes and clears per second (the server refuses more than 30). */
  sendPerSec?: number;
  onMessage?: (msg: ServerMsg) => void;
  onStatus?: (status: Status) => void;
  /** The board or the outbox changed: repaint. */
  onBoard?: () => void;
  log?: (event: string, data?: Record<string, unknown>) => void;
}

const OPEN = 1;

/**
 * One player's connection to the game server: join, the outbox of unacknowledged strokes
 * (D5), replay on reconnect, reconnect with backoff and jitter (D11), the heartbeat watchdog
 * (D15), and the room's phase, host and the player's team (team mode, proto 2). It reconnects
 * until close(), or until another tab of the same player takes the seat (close code 4001).
 *
 * Replay: the server's state always carries the whole own canvas, and the board is rebuilt from
 * it. The outbox is resent in order after every reconnect, at most sendPerSec (20) per second:
 * after a long outage it holds more than the server's 30 per second, and going over gets the
 * connection closed (1008).
 */
export class GameClient {
  readonly board = new Board();
  readonly outbox = new Outbox();
  #o: Required<Omit<ClientOptions, 'onMessage' | 'onStatus' | 'onBoard' | 'log'>> & ClientOptions;
  #cids: CidSource;
  #ws: SocketLike | null = null;
  #conn = 0;
  #joined = false;
  #closed = false;
  #attempt = 0;
  #status: Status = 'connecting';
  #round: number | null = null;
  #lastSeq = 0;
  #team: Team | null = null;
  #hostId: string | null = null;
  #phase: Phase = 'waiting';
  #everJoined = false;
  #sentAt: number[] = []; // send times of strokes and clears in the last second
  #pumpTimer: ReturnType<typeof setTimeout> | null = null;
  #retryTimer: ReturnType<typeof setTimeout> | null = null;
  #connectTimer: ReturnType<typeof setTimeout> | null = null;
  #heartbeatTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: ClientOptions) {
    this.#o = {
      createSocket: (url) => new WebSocket(url) as unknown as SocketLike,
      random: Math.random,
      heartbeatMs: 5_000,
      connectTimeoutMs: 3_000,
      sendPerSec: RESEND_PER_SEC,
      ...options,
    };
    this.#cids = new CidSource(options.playerId);
  }

  get status(): Status {
    return this.#status;
  }

  get joined(): boolean {
    return this.#joined;
  }

  get lastSeq(): number {
    return this.#lastSeq;
  }

  get playerId(): string {
    return this.#o.playerId;
  }

  get team(): Team | null {
    return this.#team;
  }

  get hostId(): string | null {
    return this.#hostId;
  }

  get isHost(): boolean {
    return this.#hostId === this.#o.playerId;
  }

  get phase(): Phase {
    return this.#phase;
  }

  /** In a round, with a team (not watching): the player may stroke and clear. */
  get canDraw(): boolean {
    return this.#joined && this.#phase === 'drawing' && this.#team !== null;
  }

  start(): this {
    this.#connect();
    return this;
  }

  close(): void {
    this.#closed = true;
    this.#clearTimers();
    this.#drop();
    this.#setStatus('closed');
  }

  /** Draws locally at once; sent now if connected, else when back (D5). */
  stroke(fields: StrokeFields): void {
    this.#enqueue({ type: 'stroke', cid: this.#cids.next(), ...fields });
  }

  clear(): void {
    this.#enqueue({ type: 'clear', cid: this.#cids.next() });
  }

  /** Chat is not queued: a line typed while offline is dropped. Returns true if sent. */
  chat(text: string): boolean {
    return this.#send({ type: 'chat', text });
  }

  /** Lobby: ready or not. Not queued: sent now or never (returns false). */
  ready(ready: boolean): boolean {
    return this.#send({ type: 'ready', ready });
  }

  /** Lobby, host only: start the match. Not queued. */
  startMatch(): boolean {
    return this.#send({ type: 'start' });
  }

  /** Lobby: switch to the other team. Not queued. */
  switchTeam(team: Team): boolean {
    return this.#send({ type: 'team', team });
  }

  /** Test hook: the socket dies without a close frame (a node stop, D15). */
  simulateSilentDeath(): void {
    const ws = this.#ws;
    if (!ws) return;
    ws.onmessage = null;
    ws.onclose = null;
    ws.onerror = null;
  }

  #enqueue(msg: OutboxMsg): void {
    this.outbox.add(msg, this.#lastSeq);
    this.#pump();
    this.#o.onBoard?.();
  }

  /**
   * Sends the outbox entries not sent on this connection, in order, at most sendPerSec in any
   * second; the rest wait for a timer. Order matters: an echo settles the earlier entries sent
   * on the same connection (Outbox.ack).
   */
  #pump(): void {
    if (this.#pumpTimer || !this.#joined) return;
    const now = Date.now();
    this.#sentAt = this.#sentAt.filter((t) => now - t < 1000);
    for (const e of this.outbox.entries()) {
      if (e.sentOn === this.#conn) continue;
      if (this.#sentAt.length >= this.#o.sendPerSec) {
        this.#pumpTimer = setTimeout(() => {
          this.#pumpTimer = null;
          this.#pump();
        }, 1000 - (now - this.#sentAt[0]) + 1);
        return;
      }
      if (!this.#send(e.msg)) return;
      e.sentOn = this.#conn;
      this.#sentAt.push(now);
    }
  }

  #send(msg: ClientMsg): boolean {
    if (!this.#ws || this.#ws.readyState !== OPEN) return false;
    if (msg.type !== 'join' && !this.#joined) return false;
    this.#ws.send(JSON.stringify(msg));
    return true;
  }

  #connect(): void {
    if (this.#closed) return;
    this.#setStatus(this.#everJoined ? 'reconnecting' : 'connecting');
    const conn = ++this.#conn;
    let ws: SocketLike;
    try {
      ws = this.#o.createSocket(this.#o.url);
    } catch {
      this.#scheduleRetry();
      return;
    }
    this.#ws = ws;
    this.#connectTimer = setTimeout(() => {
      this.#o.log?.('connect_timeout', { conn });
      this.#lost();
    }, this.#o.connectTimeoutMs);
    ws.onopen = () => {
      if (conn !== this.#conn) return;
      this.#clear('connect');
      this.#armHeartbeat();
      const join: JoinMsg = {
        type: 'join', proto: PROTO, room: this.#o.room, name: this.#o.name, playerId: this.#o.playerId,
      };
      if (this.#everJoined) join.lastSeq = 0; // a reconnect: the whole own canvas, see above
      this.#send(join);
    };
    ws.onmessage = (ev) => {
      if (conn !== this.#conn) return;
      this.#armHeartbeat();
      if (typeof ev.data !== 'string') return;
      const msg = parseServerMessage(ev.data);
      if (msg) this.#handle(msg);
    };
    ws.onclose = (ev) => {
      if (conn !== this.#conn) return;
      if (ev?.code === CLOSE_REPLACED) {
        // Another tab of this player took the seat: reconnecting would take it back and forth.
        this.#o.log?.('replaced');
        this.#closed = true;
        this.#clearTimers();
        this.#drop();
        this.#setStatus('replaced');
        return;
      }
      this.#lost();
    };
    ws.onerror = () => {
      if (conn === this.#conn) this.#lost();
    };
  }

  #handle(msg: ServerMsg): void {
    let repaint = false;
    switch (msg.type) {
      case 'state': {
        const sameRound = this.#everJoined && this.#round === msg.round;
        this.board.reset(msg.strokes); // a larger canvas follows as stroke messages
        if (!sameRound && this.#round !== null) this.outbox.clear(); // last round's strokes
        this.#round = msg.round;
        this.#lastSeq = msg.seq;
        this.#team = msg.you.team;
        this.#hostId = msg.hostId;
        this.#phase = msg.phase;
        if (msg.phase !== 'drawing' || msg.you.team === null) this.outbox.clear(); // would be refused
        for (const s of msg.strokes) if (s.by === this.#o.playerId) this.outbox.ack(s.cid);
        this.#joined = true;
        this.#everJoined = true;
        this.#attempt = 0;
        this.#sentAt = [];
        this.#setStatus('connected');
        this.#pump();
        repaint = true;
        break;
      }
      case 'players': {
        // The own team changes in the lobby (a switch, a watcher getting a team at match_end).
        const me = msg.players.find((p) => p.playerId === this.#o.playerId);
        if (me) this.#team = me.team;
        this.#hostId = msg.hostId;
        break;
      }
      case 'stroke':
        this.#lastSeq = Math.max(this.#lastSeq, msg.seq);
        this.board.add(msg);
        if (msg.by === this.#o.playerId) this.outbox.ack(msg.cid);
        repaint = true;
        break;
      case 'clear':
        this.#lastSeq = Math.max(this.#lastSeq, msg.seq);
        this.board.clear(msg.seq);
        if (msg.by === this.#o.playerId) this.outbox.ack(msg.cid);
        repaint = true;
        break;
      case 'round_start':
        this.#round = msg.round;
        this.#phase = 'drawing';
        this.board.reset([]);
        this.outbox.clear(); // the server forgot the last round's cids
        repaint = true;
        break;
      case 'round_end':
        this.#phase = 'between';
        break;
      case 'match_end':
        this.#phase = 'waiting'; // back in the lobby
        break;
      case 'error':
        // A stroke sent just as the round ended is refused; it would stay painted until the
        // next round, so drop everything waiting.
        if (msg.code === 'not_drawing') {
          this.outbox.clear();
          repaint = true;
        }
        break;
      case 'ping':
        this.#send({ type: 'pong', t: msg.t });
        break;
      case 'reconnect':
        // Graceful shutdown of the pod: go now (first retry delay), with jitter.
        this.#o.log?.('reconnect_requested', { reason: msg.reason });
        this.#attempt = 0;
        this.#lost();
        break;
      default:
        break;
    }
    this.#o.onMessage?.(msg);
    if (repaint) this.#o.onBoard?.();
  }

  #lost(): void {
    this.#drop();
    this.#scheduleRetry();
  }

  #drop(): void {
    this.#clear('connect');
    this.#clear('heartbeat');
    if (this.#pumpTimer) {
      clearTimeout(this.#pumpTimer);
      this.#pumpTimer = null;
    }
    this.#joined = false;
    const ws = this.#ws;
    this.#ws = null;
    this.#conn += 1; // events of the old socket are ignored from now on
    if (ws) {
      ws.onopen = ws.onmessage = ws.onclose = ws.onerror = null;
      try {
        ws.close();
      } catch {
        // already closing
      }
    }
  }

  #scheduleRetry(): void {
    if (this.#closed || this.#retryTimer) return;
    this.#setStatus(this.#everJoined ? 'reconnecting' : 'connecting');
    const delay = backoffDelay(this.#attempt, this.#o.random);
    this.#attempt += 1;
    this.#o.log?.('retry', { delay, attempt: this.#attempt });
    this.#retryTimer = setTimeout(() => {
      this.#retryTimer = null;
      this.#connect();
    }, delay);
  }

  #armHeartbeat(): void {
    this.#clear('heartbeat');
    this.#heartbeatTimer = setTimeout(() => {
      this.#o.log?.('heartbeat_timeout');
      this.#lost();
    }, this.#o.heartbeatMs);
  }

  #clear(which: 'connect' | 'heartbeat'): void {
    if (which === 'connect' && this.#connectTimer) {
      clearTimeout(this.#connectTimer);
      this.#connectTimer = null;
    }
    if (which === 'heartbeat' && this.#heartbeatTimer) {
      clearTimeout(this.#heartbeatTimer);
      this.#heartbeatTimer = null;
    }
  }

  #clearTimers(): void {
    this.#clear('connect');
    this.#clear('heartbeat');
    if (this.#retryTimer) {
      clearTimeout(this.#retryTimer);
      this.#retryTimer = null;
    }
  }

  #setStatus(s: Status): void {
    if (s === this.#status) return;
    this.#status = s;
    this.#o.onStatus?.(s);
  }
}
