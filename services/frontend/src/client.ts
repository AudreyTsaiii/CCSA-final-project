import { backoffDelay } from './backoff.ts';
import { Board } from './board.ts';
import { CidSource, Outbox } from './outbox.ts';
import {
  PROTO, parseServerMessage,
  type ClientMsg, type JoinMsg, type OutboxMsg, type ServerMsg, type StrokeFields, type Team,
  type TurnInfo,
} from './protocol.ts';

export type Status = 'connecting' | 'connected' | 'reconnecting' | 'closed';

/** The part of the browser WebSocket this client uses (Node 24 has the same global). */
export interface SocketLike {
  readonly readyState: number;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onclose: ((ev: unknown) => void) | null;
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
 * (D15), and the player's relay turn (team mode, proto 2). It reconnects until close().
 *
 * Replay: a reconnect joins with lastSeq 0, so the server sends the whole own canvas and the
 * board is rebuilt from it. (seq is shared by both teams' strokes and submissions, so a gap
 * in a partial replay cannot tell whether a clear happened while away.)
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
  #turn: TurnInfo | null = null;
  #everJoined = false;
  #retryTimer: ReturnType<typeof setTimeout> | null = null;
  #connectTimer: ReturnType<typeof setTimeout> | null = null;
  #heartbeatTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: ClientOptions) {
    this.#o = {
      createSocket: (url) => new WebSocket(url) as unknown as SocketLike,
      random: Math.random,
      heartbeatMs: 5_000,
      connectTimeoutMs: 3_000,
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

  /** The own team's current relay turn, or null (between rounds, or not in this round's order). */
  get turn(): TurnInfo | null {
    return this.#turn;
  }

  get myTurn(): boolean {
    return this.#turn?.drawer === this.#o.playerId;
  }

  get lastDrawer(): boolean {
    const t = this.#turn;
    return this.myTurn && t !== null && t.index === t.order.length - 1;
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

  /** Hand the turn to the next teammate (not for the last drawer). Returns true if sent. */
  pass(): boolean {
    if (!this.myTurn || this.lastDrawer) return false;
    return this.#send({ type: 'pass', cid: this.#cids.next() });
  }

  /** Ask the AI to guess the team's canvas (last drawer only). Not queued: sent now or never. */
  submit(): boolean {
    if (!this.lastDrawer) return false;
    return this.#send({ type: 'submit', cid: this.#cids.next() });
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
    const entry = this.outbox.add(msg, this.#lastSeq);
    if (this.#joined && this.#send(msg)) entry.sentOn = this.#conn;
    this.#o.onBoard?.();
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
    ws.onclose = () => {
      if (conn === this.#conn) this.#lost();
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
        this.board.reset(msg.strokes); // a larger replay follows as stroke messages
        if (!sameRound && this.#round !== null) this.outbox.clear(); // last round's strokes
        this.#round = msg.round;
        this.#lastSeq = msg.seq;
        this.#team = msg.you.team;
        this.#turn = msg.turn;
        if (!this.myTurn) this.outbox.clear(); // the turn moved on while away: they would be refused
        for (const s of msg.strokes) if (s.by === this.#o.playerId) this.outbox.ack(s.cid);
        this.#joined = true;
        this.#everJoined = true;
        this.#attempt = 0;
        this.#setStatus('connected');
        for (const e of this.outbox.entries()) {
          if (this.#send(e.msg)) e.sentOn = this.#conn;
        }
        repaint = true;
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
        this.#turn = null; // each team's first turn follows
        this.board.reset([]);
        this.outbox.clear();
        repaint = true;
        break;
      case 'round_end':
        this.#turn = null;
        break;
      case 'turn':
        this.#turn = msg;
        if (!this.myTurn) this.#dropUnsent();
        repaint = true;
        break;
      case 'error':
        // A stroke sent just as the turn ended is refused; it would stay painted until the
        // round ends, so drop everything waiting.
        if (msg.code === 'not_your_turn' || msg.code === 'not_drawing') {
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

  /** Strokes not sent yet can no longer be drawn by us; sent ones still get their echo. */
  #dropUnsent(): void {
    for (const e of this.outbox.entries()) if (e.sentOn === null) this.outbox.ack(e.msg.cid);
  }

  #lost(): void {
    this.#drop();
    this.#scheduleRetry();
  }

  #drop(): void {
    this.#clear('connect');
    this.#clear('heartbeat');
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
