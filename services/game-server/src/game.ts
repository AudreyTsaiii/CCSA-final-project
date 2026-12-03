// WebSocket side of I1 and the per-pod room loops.
//   - Every room-wide message goes through Redis Pub/Sub (room:{id}), also back to the pod
//     that published it, so one path serves one pod or many (P2-3 verifies multi-replica).
//   - Each pod drives the timer of rooms it holds the lease for (room:{id}:owner): ends rounds,
//     starts the next one, enqueues AI snapshots, and judges ai_guess. While the AI circuit is
//     open (no worker heartbeat in ai:last_ok for 5 s) it pauses those timers (P2-5a).
//   - Nothing about a room lives only in this process: a killed pod loses only its sockets.
import { performance } from 'node:perf_hooks';
import { randomUUID } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocketServer, WebSocket } from 'ws';
import { parseClient, readServer, MAX_FRAME_BYTES, type ClientMessage, type Join } from './contract.ts';
import { createLimiter } from './ratelimit.ts';
import { AI_STALE_MS, CONNECTED_TTL_MS, MATCH_ROUNDS, aiOpen as circuitOpen, due, observeAi, pickWord, timeLeftMs, type AiView, type Team } from './room.ts';
import type { Config } from './config.ts';
import type { Log } from './logger.ts';
import type { Metrics } from './metrics.ts';
import type { Scores } from './scores.ts';
import { turnInfo, type RoomState, type Store } from './store.ts';

const JOIN_TIMEOUT_MS = 5000; // I1: join within 5 s of opening
const PING_MS = 2000; // D15
const SILENT_CLOSE_MS = 10_000; // nothing heard (no pong either) for this long: the path is dead
const TICK_MS = 250;
const MIN_RESUME_MS = 2000; // a resumed drawing round has at least this long, so the AI sees the latest canvas once
// ai:last_ok is read this often; a change of the circuit runs the owned rooms' ticks at once, so
// ai_status follows about 5.1-5.2 s after the last heartbeat (seen <= 100 ms after it was written)
const AI_CHECK_MS = 100;
const MAX_BUFFERED = 1 << 20; // a live client this far behind is closed with 1013
const MAX_BACKLOG_BYTES = 1 << 20; // live messages buffered during a join; beyond: reconnect
const REPLAY_BATCH = 20; // replayed frames sent per write callback (back-pressure)
const REPLAY_STALL_MS = 10_000; // a replay write not done in this time: the client stopped reading
const MAX_QUEUED = 50; // accepted messages of one connection waiting for Redis (beyond: 1013)
const MAX_REPLAYS = 4; // joins building and sending their state at once (bounds the memory)
const REPLAY_WAIT_MS = 3000; // a join waiting longer for its turn is asked to reconnect
const REPLAY_TOTAL_MS = 30_000; // a whole replay taking longer: the client reads too slowly, cut off
const RATE_CLOSE_GRACE_MS = 200; // after the last accepted message, time for its echo before 1008
const SHUTDOWN_CLOSE_MS = 2000; // after reconnect + close, sockets still open are terminated
const ORIGIN = /^[a-z][a-z0-9-]*\/[A-Za-z0-9._-]+$/; // I2 envelope origin <component>/<pod>

class ReplayBusy extends Error {
  constructor() {
    super('too many joins at once');
  }
}

type Joined = { room: string; playerId: string; name: string; team: Team };
type Conn = {
  ws: WebSocket;
  token: string; // identifies this connection's seat in Redis (room:{id}:token)
  joined: Joined | null;
  joining: boolean;
  joinQueued: boolean; // a join was accepted and has not finished: later messages wait for it
  rateClosed: boolean; // the 3rd rate-limit violation: closing with 1008 once the queue is done
  seat: Joined | null; // the seat it holds in Redis (from store.join on, also while joining)
  backlog: string[]; // room messages that arrived while the state was being built and sent
  backlogBytes: number;
  sentSeq: number; // highest stroke/clear seq this client has
  stateSeq: number; // the seq of its state (submitted messages up to it are already reflected)
  guessSeq: number; // highest ai_guess seq sent (a repeated or stale answer is not forwarded)
  team: Team | null; // from store.join on (team mode: stroke, clear, ai_guess, submitted, turn go to one team)
  stateTurn: string; // the team's relay when its state was read (JSON, before T7), to compare after the join
  turnsSent: number; // live turn messages sent (resendTurn must not send an older one after a newer)
  turnDirty: boolean; // a turn message arrived while joining (not buffered: re-read after the flush)
  round: number; // the round and phase this client is in (from its state, then round_start/end)
  phase: 'drawing' | 'between';
  limit: ReturnType<typeof createLimiter>;
  queue: Promise<void>; // messages of one connection are handled in order
  queued: number;
  lastHeard: number; // ms of the last frame received (any type, pong included)
  joinTimer: NodeJS.Timeout | undefined;
};
type ServerMsg = { type: string; seq?: number; round?: number; cid?: string; team?: Team; guesses?: { label: string; confidence: number }[] };
// Team-only messages (design §10 Hidden): only the players of msg.team get them.
const TEAM_ONLY = new Set(['stroke', 'clear', 'ai_guess', 'submitted', 'turn']);
// subscribed: confirmed on the subscriber connection of generation `epoch` (a reconnect of the
// subscriber starts a new generation, and joiners then wait for a fresh confirmation).
type RoomEntry = { conns: Set<Conn>; subscribed: Promise<void>; epoch: number };

export function createGame(deps: { cfg: Config; store: Store; log: Log; metrics: Metrics; words: string[]; scores: Scores | null; now?: () => number }) {
  const { cfg, store, log, metrics, words, scores } = deps;
  const now = deps.now ?? Date.now;
  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024, perMessageDeflate: false });
  const rooms = new Map<string, RoomEntry>(); // rooms with clients on this pod
  const byPlayer = new Map<string, Conn>(); // room\nplayerId -> its newest connection on this pod
  const owned = new Set<string>(); // rooms this pod holds the lease for
  const busy = new Set<string>(); // rooms whose tick is running
  const strokeStart = new Map<string, number>(); // room\ncid -> receive time, for the fan-out histogram
  const timers: NodeJS.Timeout[] = [];
  let shuttingDown = false;
  let subReadyOnce = false;
  let subEpoch = 0;
  // P2-5a circuit breaker, this pod's view of ai:last_ok. The rooms this pod owns follow it
  // (paused while open). null = not known yet (no successful read since start): rooms are then
  // neither paused nor resumed, and timeouts wait. A failed read keeps the last state.
  let aiOpen: boolean | null = null;
  let aiView: AiView = null;
  // Ages are measured on the monotonic clock (the wall clock can jump; room.ts observeAi) and
  // turned into wall time only to compare with the deadlines stored in Redis.
  const mono = () => performance.now();
  let aiAliveMono: number | null = null; // monotonic time of the newest heartbeat write seen (kept when the key expires)
  let aiAliveWall = 0; // the same in wall time, converted once when it was seen (a later jump does not move it)
  let aiReadMono = 0; // last successful read; after 5 s of failed reads the circuit opens
  const aiAliveAt = () => aiAliveWall;
  // A timeout is held (not ended) unless the circuit is closed and a heartbeat was seen at or
  // after the deadline: the AI was alive for the whole round, or the circuit will pause it.
  const holding = (deadlineMs: number) => aiOpen !== false || aiAliveAt() < deadlineMs;
  // At most MAX_REPLAYS joins hold a room snapshot (up to 2000 strokes) at once; others wait.
  let replays = 0;
  const replayWaiters: (() => void)[] = [];
  // Waiting is bounded: a joiner gets no pings meanwhile, so after REPLAY_WAIT_MS it is told to reconnect.
  const replaySlot = () =>
    new Promise<void>((resolve, reject) => {
      if (replays < MAX_REPLAYS) {
        replays++;
        return resolve();
      }
      const waiter = () => {
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(() => {
        const i = replayWaiters.indexOf(waiter);
        if (i >= 0) replayWaiters.splice(i, 1);
        reject(new ReplayBusy());
      }, REPLAY_WAIT_MS);
      replayWaiters.push(waiter);
    });
  const releaseReplay = () => {
    const next = replayWaiters.shift();
    if (next) next(); // the slot passes on
    else replays--;
  };

  // A repeating failure (Redis down) is logged once until it changes or recovers.
  const lastError = new Map<string, string>();
  function logOnce(key: string, msg: string, e: Error) {
    if (lastError.get(key) === e.message) return;
    lastError.set(key, e.message);
    log('warn', msg, { error: e.message });
  }
  const recovered = (key: string) => {
    if (lastError.delete(key)) log('info', `${key}: recovered`);
  };

  function armJoinTimer(conn: Conn) {
    clearTimeout(conn.joinTimer);
    conn.joinTimer = setTimeout(() => {
      if (!conn.joined && !conn.joining) conn.ws.close(1008, 'join within 5 s');
    }, JOIN_TIMEOUT_MS);
  }

  // Returns true when the frame was handed to the socket.
  function send(conn: Conn, text: string): boolean {
    if (conn.ws.readyState !== WebSocket.OPEN) return false;
    if (conn.ws.bufferedAmount > MAX_BUFFERED) {
      conn.ws.close(1013, 'too far behind');
      return false;
    }
    conn.ws.send(text);
    return true;
  }
  // Resolves when the socket has written the frame; rejects if it could not, or if the client
  // stopped reading for REPLAY_STALL_MS (the socket is then terminated).
  const sendAndWait = (conn: Conn, text: string) =>
    new Promise<void>((resolve, reject) => {
      if (conn.ws.readyState !== WebSocket.OPEN) return reject(new Error('socket closed'));
      const stall = setTimeout(() => {
        conn.ws.terminate();
        reject(new Error('client stopped reading'));
      }, REPLAY_STALL_MS);
      conn.ws.send(text, (err) => {
        clearTimeout(stall);
        if (err) reject(err);
        else resolve();
      });
    });
  const sendMsg = (conn: Conn, msg: object) => send(conn, JSON.stringify(msg));
  const sendError = (conn: Conn, code: string, message: string) => sendMsg(conn, { type: 'error', code, message: message.slice(0, 200) });
  function dropForReplay(c: Conn, reason: string) {
    if (c.ws.readyState !== WebSocket.OPEN) return;
    sendMsg(c, { type: 'reconnect', reason });
    c.ws.close(1012, 'reconnect');
  }

  async function publishPlayers(room: string) {
    await store.publish(room, { type: 'players', players: await store.players(room, now()) });
  }

  // ---- Pub/Sub fan-out ------------------------------------------------------------------
  // Whether a joined client should get this message, given what it already has.
  function wanted(conn: Conn, msg: ServerMsg): boolean {
    if (TEAM_ONLY.has(msg.type) && msg.team !== conn.team) return false; // the other team's canvas is hidden
    if ((msg.type === 'stroke' || msg.type === 'clear') && typeof msg.seq === 'number') return msg.seq > conn.sentSeq;
    if (msg.type === 'round_start') return (msg.round ?? 0) > conn.round;
    if (msg.type === 'round_end') return (msg.round ?? 0) > conn.round || (msg.round === conn.round && conn.phase === 'drawing');
    if (msg.type === 'turn') return msg.round === conn.round && conn.phase === 'drawing';
    if (msg.type === 'submitted') return msg.round === conn.round && conn.phase === 'drawing' && (msg.seq ?? 0) > conn.stateSeq;
    // one answer per submission: a repeated or older answer would clear the client's newer pending one
    if (msg.type === 'ai_guess') return msg.round === conn.round && conn.phase === 'drawing' && (msg.seq ?? 0) > conn.guessSeq;
    return true;
  }
  function note(conn: Conn, msg: ServerMsg) {
    if ((msg.type === 'stroke' || msg.type === 'clear') && typeof msg.seq === 'number') conn.sentSeq = msg.seq;
    if (msg.type === 'ai_guess' && typeof msg.seq === 'number') conn.guessSeq = msg.seq;
    if (msg.type === 'round_start') {
      conn.round = msg.round ?? conn.round;
      conn.phase = 'drawing';
    }
    if (msg.type === 'round_end') {
      conn.round = msg.round ?? conn.round;
      conn.phase = 'between';
    }
  }
  // Returns true only when the message was handed to this client's socket now.
  function deliver(conn: Conn, msg: ServerMsg, text: string): boolean {
    if (conn.joining) {
      if (conn.ws.readyState !== WebSocket.OPEN) return false;
      // the other team's messages are never for this client: not buffered (they would only fill the backlog)
      if (conn.team && TEAM_ONLY.has(msg.type) && msg.team !== conn.team) return false;
      // a turn has no order key (its index can go back when a drawer leaves): not buffered; the
      // team's turn is read again after the backlog (join)
      if (msg.type === 'turn') {
        conn.turnDirty = true;
        return false;
      }
      const bytes = Buffer.byteLength(text);
      if (conn.backlogBytes + bytes > MAX_BACKLOG_BYTES) {
        conn.backlog = [];
        conn.backlogBytes = 0;
        dropForReplay(conn, 'too much happened while joining');
        return false;
      }
      conn.backlog.push(text);
      conn.backlogBytes += bytes;
      return false;
    }
    if (!conn.joined || !wanted(conn, msg)) return false;
    note(conn, msg);
    if (msg.type === 'turn') conn.turnsSent++;
    return send(conn, text);
  }

  store.sub.on('message', (channel: string, raw: string) => {
    const room = store.roomOfChannel(channel);
    if (room === null) return;
    let env: unknown;
    try {
      env = JSON.parse(raw);
    } catch {
      log('warn', 'unreadable Pub/Sub message', { room });
      return;
    }
    if (env === null || typeof env !== 'object' || Array.isArray(env)) return;
    const { origin, msg: rawMsg } = env as { origin?: unknown; msg?: unknown };
    // Lenient receiver: a valid origin, known room-wide types only, unknown fields dropped;
    // workers publish only ai_guess and only workers publish ai_guess (I2).
    if (typeof origin !== 'string' || !ORIGIN.test(origin)) return;
    const msg = readServer(rawMsg) as ServerMsg | null;
    if (!msg) {
      log('debug', 'Pub/Sub message ignored (unknown type or invalid)', { room });
      return;
    }
    if ((msg.type === 'ai_guess') !== origin.startsWith('ai-inference/')) return;
    if (msg.type === 'ai_guess') onGuess(room, msg).catch((e: Error) => log('error', 'judging ai_guess failed', { room, error: e.message }));
    const entry = rooms.get(room);
    if (!entry) return;
    const text = JSON.stringify(msg);
    let sent = 0;
    for (const c of entry.conns) if (deliver(c, msg, text)) sent++;
    if (msg.type === 'stroke' && typeof msg.cid === 'string') {
      const key = `${room}\n${msg.cid}`;
      const t0 = strokeStart.get(key);
      if (t0 !== undefined) {
        strokeStart.delete(key);
        if (sent > 0) metrics.strokeFanout.observe((performance.now() - t0) / 1000);
      }
    }
  });
  // The subscriber dropped: this pod's clients miss room messages from now on, so they are
  // asked to reconnect at once (to a pod that has its event stream, or here once it is back).
  store.sub.on('close', () => {
    subEpoch++; // every room's subscription must be confirmed again
    if (!subReadyOnce || shuttingDown) return;
    for (const entry of rooms.values()) for (const c of entry.conns) dropForReplay(c, 'server lost its event stream');
  });
  store.sub.on('ready', () => {
    // After a reconnect of the subscriber, messages published meanwhile are lost for this
    // pod's clients: make them reconnect and replay from lastSeq.
    if (!subReadyOnce) {
      subReadyOnce = true;
      return;
    }
    log('warn', 'event stream reconnected; asking clients to reconnect');
    for (const entry of rooms.values()) for (const c of entry.conns) dropForReplay(c, 'server lost its event stream');
  });

  // ---- connection handling ---------------------------------------------------------------
  wss.on('connection', (ws: WebSocket) => {
    const conn: Conn = {
      ws,
      token: randomUUID(),
      joined: null,
      joining: false,
      joinQueued: false,
      rateClosed: false,
      seat: null,
      backlog: [],
      backlogBytes: 0,
      sentSeq: 0,
      stateSeq: 0,
      guessSeq: 0,
      team: null,
      stateTurn: 'null',
      turnDirty: false,
      turnsSent: 0,
      round: 0,
      phase: 'drawing',
      limit: createLimiter(),
      queue: Promise.resolve(),
      queued: 0,
      lastHeard: now(),
      joinTimer: undefined,
    };
    armJoinTimer(conn);
    metrics.wsConnections.inc();
    ws.on('message', (data: Buffer, isBinary: boolean) => {
      const arrived = now();
      conn.lastHeard = arrived;
      // D14: every frame is checked and rate-limited at its arrival time, so only accepted
      // messages wait in the queue, and a full queue means Redis is slow (1013), not a flood.
      if (conn.rateClosed) return; // closing: nothing more is accepted
      const limited = (kind: 'frame' | 'draw' | 'chat', message: string) => {
        const verdict = conn.limit(kind, arrived);
        if (verdict === 'close') {
          // messages accepted before are still handled, then the socket closes with 1008
          conn.rateClosed = true;
          sendError(conn, 'rate_limited', 'too many messages');
          conn.queue = conn.queue
            .then(() => new Promise((r) => setTimeout(r, RATE_CLOSE_GRACE_MS))) // echoes come over Pub/Sub
            .then(() => ws.close(1008, 'rate limit'));
        } else if (verdict === 'limited') sendError(conn, 'rate_limited', message);
        return verdict !== 'ok';
      };
      if (limited('frame', 'at most 100 messages per second')) return;
      if (isBinary) return sendError(conn, 'bad_message', 'text frames only');
      if (data.length > MAX_FRAME_BYTES) return sendError(conn, 'too_large', `frames are at most ${MAX_FRAME_BYTES} bytes`);
      const parsed = parseClient(data.toString('utf8'));
      if (!parsed.ok) {
        if (parsed.ignore) return log('debug', 'unknown message type ignored', { type: parsed.type });
        return sendError(conn, parsed.code, parsed.message);
      }
      const msg = parsed.msg;
      if (msg.type === 'join') conn.joinQueued = true;
      else {
        if (!conn.joined && !conn.joinQueued) return sendError(conn, 'not_joined', 'send join first');
        if (msg.type === 'pong') return;
        if (msg.type === 'chat' ? limited('chat', 'at most 2 chat messages per second') : limited('draw', 'at most 30 strokes per second')) return;
      }
      if (conn.queued >= MAX_QUEUED) {
        ws.close(1013, 'server busy'); // overloaded (e.g. Redis slow), not the client's fault
        return;
      }
      conn.queued++;
      conn.queue = conn.queue
        .then(async () => {
          await onMessage(conn, msg, arrived);
        })
        .catch((e: Error) => {
          // a Redis failure: the client reconnects and resends its outbox (D5), nothing is lost
          log('error', 'handling a message failed', { room: conn.joined?.room, error: e.message });
          dropForReplay(conn, 'server error');
        })
        .finally(() => {
          conn.queued--;
        });
    });
    ws.on('close', () => {
      clearTimeout(conn.joinTimer);
      metrics.wsConnections.dec();
      conn.queue = conn.queue.then(() => onClose(conn)).catch((e: Error) => log('warn', 'cleanup failed', { error: e.message }));
    });
    ws.on('error', (e: Error) => log('debug', 'socket error', { error: e.message }));
  });

  // Handles one accepted message (checked and rate-limited on arrival), in arrival order.
  async function onMessage(conn: Conn, msg: ClientMessage, arrived: number) {
    if (conn.ws.readyState !== WebSocket.OPEN) return;
    if (msg.type === 'join') {
      try {
        if (conn.joined || conn.joining) return sendError(conn, 'bad_message', 'already joined');
        return await join(conn, msg);
      } finally {
        conn.joinQueued = false;
      }
    }
    const j = conn.joined;
    if (!j) return sendError(conn, 'not_joined', 'send join first'); // its join failed
    if (msg.type === 'pong') return;
    // Redis checks that this connection still holds the seat (else: join again).
    if (msg.type === 'chat') {
      seatLost(conn, await store.chat(j.room, j.playerId, conn.token, { type: 'chat', by: j.playerId, name: j.name, text: msg.text, ts: now() }));
      return;
    }
    // stroke / clear / pass / submit: `by` is the connection's player; the cid is stored as sent
    // (D5) and must be this player's, so nobody can take another player's cid and get theirs dropped
    if (!msg.cid.startsWith(`${j.playerId}:`)) return sendError(conn, 'bad_message', 'cid must start with your playerId');
    if (msg.type === 'pass' || msg.type === 'submit') return sendError(conn, 'not_your_turn', 'relay turns are not implemented yet'); // stages 3-4
    if (msg.type === 'stroke') strokeStart.set(`${j.room}\n${msg.cid}`, performance.now() - (now() - arrived));
    // always the sender's own team's canvas (design §10 Canvas choice)
    const rest =
      msg.type === 'stroke'
        ? JSON.stringify({ cid: msg.cid, team: j.team, by: j.playerId, points: msg.points, color: msg.color, width: msg.width }).slice(1)
        : JSON.stringify({ cid: msg.cid, team: j.team, by: j.playerId }).slice(1);
    const seq =
      msg.type === 'stroke'
        ? await store.addStroke(j.room, j.team, j.playerId, conn.token, msg.cid, rest, now())
        : await store.clear(j.room, j.team, j.playerId, conn.token, msg.cid, rest, now());
    if (seq <= 0 && msg.type === 'stroke') strokeStart.delete(`${j.room}\n${msg.cid}`);
    if (seq === -1) return sendError(conn, 'too_large', `at most ${cfg.strokeCap} strokes per canvas`);
    if (seq === -2) return dropForReplay(conn, 'room state expired');
    seatLost(conn, seq);
    // seq 0: a cid already seen this round, dropped (design §2)
  }
  // -3: the seat is gone (join again); -4: a newer connection of the player has it (1000)
  function seatLost(conn: Conn, code: number) {
    if (code === -3) dropForReplay(conn, 'seat lost; join again');
    else if (code === -4) conn.ws.close(1000, 'replaced by a newer connection');
  }

  function roomEntry(room: string): RoomEntry {
    const subscribe = () => store.sub.subscribe(store.keys.channel(room)).then(() => undefined);
    let entry = rooms.get(room);
    if (!entry) {
      const fresh: RoomEntry = { conns: new Set(), subscribed: subscribe(), epoch: subEpoch };
      fresh.subscribed.catch(() => {
        if (rooms.get(room) === fresh) rooms.delete(room); // the next join subscribes again
      });
      rooms.set(room, fresh);
      entry = fresh;
    } else if (entry.epoch !== subEpoch) {
      // subscribed before the subscriber reconnected: SUBSCRIBE again (harmless if ioredis
      // already resubscribed) so its reply confirms the channel on the current connection
      const again: RoomEntry = entry;
      again.epoch = subEpoch;
      again.subscribed = subscribe();
      again.subscribed.catch(() => {
        again.epoch = -1; // the next join tries again
      });
    }
    return entry;
  }

  async function join(conn: Conn, msg: Join) {
    const { room, playerId, name } = msg;
    // Without the event stream this pod cannot keep a client in sync: try another pod (or later).
    if (store.sub.status !== 'ready') return dropForReplay(conn, 'server lost its event stream');
    conn.joining = true;
    clearTimeout(conn.joinTimer); // a valid join arrived in time; the replay may take longer
    const key = `${room}\n${playerId}`;
    // The newest join of a player wins at once: its older connection on this pod is closed now
    // (the seat moves to this connection in store.join). If this join then fails, the player
    // simply reconnects; nothing is handed back.
    const previous = byPlayer.get(key);
    if (previous && previous !== conn) previous.ws.close(1000, 'replaced by a newer connection');
    byPlayer.set(key, conn);
    const entry = roomEntry(room);
    entry.conns.add(conn); // live messages are buffered from now on, so none falls between state and live
    let joinSent = false; // store.join was sent: it may have taken the seat even if its reply was lost
    const undo = async () => {
      entry.conns.delete(conn);
      conn.joining = false;
      conn.joined = null;
      conn.backlog = [];
      conn.backlogBytes = 0;
      if (byPlayer.get(key) === conn) byPlayer.delete(key);
      // frees the seat only if this connection holds it (the token decides), then tells the room
      if (joinSent && (await store.leave(room, playerId, conn.token, now()).catch(() => false))) await publishPlayers(room).catch(() => {});
      conn.seat = null;
      // not awaited: it waits for the room's subscription, which may be what failed
      void forgetRoomIfEmpty(room).catch(() => {});
    };
    let slot = false;
    try {
      // every joiner waits until the room's channel is subscribed (bounded: the subscriber may be down)
      let subTimer: NodeJS.Timeout | undefined;
      await Promise.race([
        entry.subscribed,
        new Promise<never>((_, reject) => {
          subTimer = setTimeout(() => reject(new Error('subscribing to the room timed out')), JOIN_TIMEOUT_MS);
        }),
      ]).finally(() => clearTimeout(subTimer));
      if (byPlayer.get(key) !== conn || conn.ws.readyState !== WebSocket.OPEN) {
        await undo(); // a newer connection of the player came (and closed this one), or the client left
        return;
      }
      joinSent = true;
      const result = await store.join(room, playerId, name, conn.token, now(), twoWords(null), cfg.roundMs, aiOpen === true);
      if (result.result === 'full') {
        await undo();
        armJoinTimer(conn); // may still join another room
        return sendError(conn, 'room_full', `room ${room} is full (8 players, 4 per team)`);
      }
      const team = result.team;
      conn.team = team;
      conn.seat = { room, playerId, name, team };
      await replaySlot();
      slot = true;
      if (conn.ws.readyState !== WebSocket.OPEN) throw new Error('socket closed while waiting to join');
      const [snap, players] = await Promise.all([store.snapshotForJoin(room, team), store.players(room, now())]);
      if (!snap.state) throw new Error('room state missing right after join');
      const cut = setTimeout(() => conn.ws.terminate(), REPLAY_TOTAL_MS); // frees the slot in time
      try {
        await sendState(conn, room, playerId, team, snap.state, snap.seq, snap.strokes, players, msg.lastSeq);
        // as the mock: the AI is down -> tell the joiner right after its state
        if (aiOpen === true) sendMsg(conn, { type: 'ai_status', available: false });
      } finally {
        clearTimeout(cut);
      }
      slot = false;
      releaseReplay();
      if (conn.ws.readyState !== WebSocket.OPEN) throw new Error('socket closed during the join');
      if (byPlayer.get(key) !== conn) {
        // a newer connection of the same player took over meanwhile (and closed this one)
        await undo();
        return;
      }
      conn.joined = { room, playerId, name, team };
      conn.lastHeard = now(); // it was busy reading the replay, not silent
      conn.sentSeq = snap.seq;
      conn.stateSeq = snap.seq;
      conn.guessSeq = snap.state.pending[team] ? snap.state.pending[team].seq - 1 : snap.seq;
      conn.round = snap.state.round;
      conn.phase = snap.state.phase;
      if (msg.lastSeq !== undefined) metrics.reconnects.inc();
      await flushBacklog(conn);
      conn.lastHeard = now(); // the backlog may have taken a while too
      conn.joining = false;
      const late = conn.backlog; // arrived while the backlog was being written
      conn.backlog = [];
      conn.backlogBytes = 0;
      for (const text of late) deliver(conn, JSON.parse(text) as ServerMsg, text);
      if (conn.turnDirty) await resendTurn(conn, room, team);
      await publishPlayers(room);
      log('info', 'player joined', { room, playerId, lastSeq: msg.lastSeq ?? null });
    } catch (e) {
      if (slot) releaseReplay();
      await undo();
      if (conn.ws.readyState !== WebSocket.OPEN) {
        // the client went away (or stopped reading) during the join: normal, not a server error
        log('debug', 'join abandoned by the client', { room, error: (e as Error).message });
        return;
      }
      if (e instanceof ReplayBusy) {
        log('warn', 'join refused: too many joins at once', { room });
        return dropForReplay(conn, 'server busy');
      }
      throw e;
    }
  }

  // The `state` reply: strokes after lastSeq when lastSeq lies within the current canvas
  // (baseSeq..seq), otherwise all of them (fresh join, lastSeq from before the round start or
  // last clear, or from an older incarnation of the room; open question 2 of the P0.5-1 PR).
  // One frame is at most 16 KB (I1): what does not fit follows as stroke messages, sent with
  // back-pressure, and state.seq is then the last stroke in the state, so a client that drops
  // mid-replay reconnects from what it really has (open question 1).
  // Team mode: only the player's own team's canvas (strokes, base) and turn / pending submission.
  async function sendState(conn: Conn, room: string, playerId: string, team: Team, st: RoomState, seq: number, strokes: string[], players: object[], lastSeq?: number) {
    const base = st.base[team];
    const from = lastSeq !== undefined && lastSeq >= base && lastSeq <= seq ? lastSeq : -1;
    const items = strokes.filter((s) => seqOf(s) > from);
    const n = now();
    const drawing = st.phase === 'drawing';
    const relay = drawing ? st.turn[team] : null;
    // T7: a player who is not in this round's order gets no turn (they play from the next round)
    const turn = relay && relay.order.includes(playerId) ? turnInfo(st.round, team, relay, n) : null;
    // the team's relay as read (before T7), for resendTurn's comparison
    conn.stateTurn = JSON.stringify(relay ? { ...turnInfo(st.round, team, relay, n), leftMs: 0 } : null);
    const fields = {
      type: 'state',
      room,
      you: { playerId, team },
      round: st.round,
      matchRound: st.matchRound,
      matchRounds: MATCH_ROUNDS,
      word: st.word,
      phase: st.phase,
      timeLeftMs: timeLeftMs(st, n),
      paused: st.paused && drawing, // a frozen drawing round (P2-5a; the break is never frozen)
      players,
      teamScores: st.teamScores,
      pendingSubmit: drawing ? (st.pending[team]?.seq ?? null) : null,
      turn,
    };
    const head = `${JSON.stringify(fields).slice(0, -1)},"strokes":[`;
    let budget = MAX_FRAME_BYTES - Buffer.byteLength(head) - Buffer.byteLength(`],"seq":${seq}}`);
    const inState: string[] = [];
    let i = 0;
    for (; i < items.length; i++) {
      const size = Buffer.byteLength(items[i]!) + (inState.length ? 1 : 0);
      if (size > budget) break;
      budget -= size;
      inState.push(items[i]!);
    }
    const split = i < items.length;
    const stateSeq = !split ? seq : inState.length ? seqOf(inState[inState.length - 1]!) : Math.max(0, from === -1 ? base : from);
    await sendAndWait(conn, `${head}${inState.join(',')}],"seq":${stateSeq}}`);
    for (let n = 0; i < items.length; i++, n++) {
      const text = `{"type":"stroke",${items[i]!.slice(1)}`;
      if (n % REPLAY_BATCH === REPLAY_BATCH - 1 || i === items.length - 1) await sendAndWait(conn, text);
      else if (conn.ws.readyState === WebSocket.OPEN) conn.ws.send(text);
      else throw new Error('socket closed during the replay');
    }
  }

  // A turn changed while the player was joining (turn messages are not buffered): send the team's
  // current turn if it differs from the one in the state.
  async function resendTurn(conn: Conn, room: string, team: Team) {
    conn.turnDirty = false;
    const sent = conn.turnsSent;
    const st = await store.state(room);
    if (conn.turnsSent !== sent) return; // a live turn went out meanwhile: it is newer than what was read
    const relay = st && st.phase === 'drawing' && st.round === conn.round ? st.turn[team] : null;
    if (!relay) return;
    const info = turnInfo(st!.round, team, relay, now());
    if (JSON.stringify({ ...info, leftMs: 0 }) !== conn.stateTurn) send(conn, JSON.stringify({ type: 'turn', ...info }));
  }
  // Two different words for a new round (the store takes the one that is not the current word).
  function twoWords(previous: string | null): [string, string] {
    const w1 = pickWord(words, previous);
    return [w1, pickWord(words, w1)];
  }
  // Messages buffered while joining, filtered by what the state already has (seq for strokes
  // and clears, round/phase for round messages and guesses), written with back-pressure.
  async function flushBacklog(conn: Conn) {
    while (conn.backlog.length > 0) {
      const batch = conn.backlog.splice(0, REPLAY_BATCH);
      conn.backlogBytes = conn.backlog.reduce((n, t) => n + Buffer.byteLength(t), 0);
      let last: string | null = null;
      for (const text of batch) {
        const m = JSON.parse(text) as ServerMsg;
        if (!wanted(conn, m)) continue;
        note(conn, m);
        if (last !== null && conn.ws.readyState === WebSocket.OPEN) conn.ws.send(last);
        last = text;
      }
      if (last !== null) await sendAndWait(conn, last);
    }
  }

  async function onClose(conn: Conn) {
    const j = conn.joined;
    if (!j) return;
    rooms.get(j.room)?.conns.delete(conn);
    const key = `${j.room}\n${j.playerId}`;
    if (byPlayer.get(key) === conn) byPlayer.delete(key);
    try {
      // frees the seat only if this connection still holds it (not after a reconnect elsewhere)
      if (!shuttingDown && (await store.leave(j.room, j.playerId, conn.token, now()))) await publishPlayers(j.room);
    } finally {
      await forgetRoomIfEmpty(j.room);
    }
  }

  async function forgetRoomIfEmpty(room: string) {
    const entry = rooms.get(room);
    if (!entry || entry.conns.size > 0) return;
    rooms.delete(room);
    await entry.subscribed.catch(() => {});
    if (rooms.has(room)) return; // joined again meanwhile: keep the channel and the lease
    await store.sub.unsubscribe(store.keys.channel(room)).catch(() => {});
    if (owned.delete(room)) await store.release(room).catch(() => {});
  }

  // ---- room owner: timer, snapshots, guesses ----------------------------------------------
  async function tick(room: string) {
    const entry = rooms.get(room);
    if (!entry || entry.conns.size === 0) return forgetRoomIfEmpty(room);
    if (!(await store.lease(room))) {
      owned.delete(room);
      return;
    }
    if (!rooms.has(room) || shuttingDown) {
      owned.delete(room); // the room was left (or we stop) while the lease was being renewed
      await store.release(room);
      return;
    }
    owned.add(room);
    const t = await store.timer(room);
    if (!t) return;
    const n = now();
    if (aiOpen !== null && aiOpen !== t.paused) {
      // P2-5a: pause or resume with the AI circuit; the script publishes the room's ai_status
      const done = aiOpen ? await store.pause(room, n, aiAliveAt() || n, cfg.roundMs, cfg.breakMs) : await store.resume(room, n, MIN_RESUME_MS);
      if (done) log('info', aiOpen ? 'timer paused: AI unavailable' : 'timer resumed: AI available', { room, round: t.round });
      return;
    }
    const action = due({ round: t.round, phase: t.phase === 'between' ? 'between' : 'drawing', deadlineMs: t.deadlineMs, paused: t.paused }, n);
    // The AI may have died before the deadline (no heartbeat seen since): the timeout waits for
    // the circuit; if it opens, the pause gives back the time since the AI was last seen.
    if (action === 'end' && holding(t.deadlineMs)) return;
    if (action === 'end') {
      const r = await store.endRound(room, t.round, 'timeout', n, cfg.breakMs);
      if (r) {
        scores?.record(room, r.startedAt, r.msg);
        await publishPlayers(room);
        log('info', 'round ended', { room, round: t.round, reason: 'timeout' });
      }
    } else if (action === 'start') {
      // a round that starts while the AI is down starts frozen (mock startRound)
      const r = await store.startRound(room, t.round, twoWords(t.word), n, cfg.roundMs, aiOpen === true);
      if (r) log('info', 'round started', { room, round: r });
    }
    // team mode: no periodic snapshots (one per submission, stage 4)
  }

  // Team mode: judging submissions (JUDGE on any pod, earliest correct submission wins) is
  // stage 4; until then a guess is only forwarded to its team.
  async function onGuess(_room: string, _msg: ServerMsg) {}
  // Every 2 s: pings first (never delayed by Redis: I1 clients count 5 s of silence as dead),
  // then the seats of all rooms renewed in parallel.
  async function presence() {
    const n = now();
    const ping = JSON.stringify({ type: 'ping', t: n });
    const work: Promise<void>[] = [];
    for (const [room, entry] of rooms) {
      const heard: { playerId: string; token: string; lastHeard: number; name: string; team: Team }[] = [];
      for (const c of entry.conns) {
        if (!c.seat || c.ws.readyState !== WebSocket.OPEN) continue; // a closed one is not renewed
        if (c.joining) {
          // busy receiving its state: it holds its seat, it is not silent
          heard.push({ ...c.seat, token: c.token, lastHeard: n });
          continue;
        }
        if (n - c.lastHeard > SILENT_CLOSE_MS) {
          c.ws.terminate(); // D15: a silent path; the close handler frees the seat
          continue;
        }
        send(c, ping);
        if (n - c.lastHeard <= CONNECTED_TTL_MS) heard.push({ ...c.seat, token: c.token, lastHeard: c.lastHeard });
      }
      work.push(
        store.renew(room, heard, n).then(async ({ replaced, lost, relisted }) => {
          recovered('presence');
          for (const c of entry.conns) {
            if (replaced.has(c.token)) c.ws.close(1000, 'replaced by a newer connection');
            else if (lost.has(c.token)) dropForReplay(c, 'seat lost; join again');
          }
          if (relisted) await publishPlayers(room); // a player forgotten at a round end is back
        }),
      );
    }
    const results = await Promise.allSettled(work);
    for (const r of results) if (r.status === 'rejected') logOnce('presence', 'refreshing presence failed', r.reason as Error);
    const old = performance.now() - 60_000;
    for (const [key, t0] of strokeStart) if (t0 < old) strokeStart.delete(key);
  }

  // P2-5a: open while ai:last_ok is missing or has not changed for 5 s (design §3; room.ts).
  async function checkAi() {
    // ages count from when the read was sent (Redis measured the TTL after that): a slow reply
    // makes a heartbeat look older, never younger
    const m0 = mono();
    const w0 = now();
    const { value, pttlMs } = await store.aiLastOk();
    const m = mono();
    aiReadMono = m;
    aiView = observeAi(aiView, value, m0, pttlMs, w0);
    if (aiView && (aiAliveMono === null || aiView.seenAt > aiAliveMono)) {
      aiAliveMono = aiView.seenAt;
      aiAliveWall = w0 - Math.ceil(m0 - aiView.seenAt);
    }
    recovered('ai');
    setCircuit(circuitOpen(aiView, m));
  }
  function setCircuit(open: boolean) {
    if (open === aiOpen) return;
    aiOpen = open;
    metrics.aiCircuitOpen.set(open ? 1 : 0);
    log(open ? 'warn' : 'info', open ? 'AI circuit open: no worker heartbeat for 5 s, pausing timers' : 'AI circuit closed: resuming timers');
    for (const room of owned) runTick(room); // pause / resume now, not at the next tick
  }

  function runTick(room: string) {
    if (busy.has(room) || shuttingDown) return;
    busy.add(room);
    tick(room)
      .then(() => recovered('tick'))
      .catch((e: Error) => logOnce('tick', 'room tick failed', e))
      .finally(() => busy.delete(room));
  }

  function start() {
    let checking = false;
    aiReadMono = mono();
    const ai = () => {
      if (checking) {
        // a read still hanging (up to the 3 s command timeout) counts as failing
        if (mono() - aiReadMono >= AI_STALE_MS && aiOpen !== true) {
          aiView = null;
          setCircuit(true);
        }
        return;
      }
      checking = true;
      checkAi()
        .catch((e: Error) => {
          logOnce('ai', 'reading ai:last_ok failed', e);
          // nothing readable for 5 s: treat the AI as gone (the rooms pause as usual)
          if (mono() - aiReadMono >= AI_STALE_MS) {
            aiView = null;
            setCircuit(true);
          }
        })
        .finally(() => {
          checking = false;
        });
    };
    ai();
    timers.push(
      setInterval(ai, AI_CHECK_MS),
      setInterval(() => {
        for (const room of rooms.keys()) runTick(room);
      }, TICK_MS),
      setInterval(() => {
        presence().catch((e: Error) => logOnce('presence', 'presence failed', e));
      }, PING_MS),
      setInterval(() => {
        const n = now();
        store
          .activeRooms(n)
          .then((count) => metrics.roomsActive.set(count))
          .then(() => store.pruneActive(n))
          .catch(() => {});
      }, 5000),
    );
  }

  return {
    wss,
    start,
    handleUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer) {
      if (shuttingDown) {
        socket.destroy();
        return;
      }
      wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
    },
    // Minimal SIGTERM part of AGENTS.md rule 3 (P2-4 completes it): every client, joined or
    // not, is told to reconnect and closed with 1012; leases are given up.
    async shutdown() {
      shuttingDown = true;
      for (const t of timers) clearInterval(t);
      for (const ws of wss.clients) {
        if (ws.readyState !== WebSocket.OPEN) continue;
        ws.send(JSON.stringify({ type: 'reconnect', reason: 'server shutting down' }));
        ws.close(1012, 'reconnect');
      }
      while (busy.size > 0) await new Promise((r) => setTimeout(r, 20));
      await Promise.allSettled([...owned].map((room) => store.release(room)));
      owned.clear();
      const closing = new Promise<void>((resolve) => wss.close(() => resolve()));
      const force = setTimeout(() => {
        for (const ws of wss.clients) ws.terminate();
      }, SHUTDOWN_CLOSE_MS);
      await closing;
      clearTimeout(force);
    },
    stats: () => ({ rooms: rooms.size, owned: owned.size, connections: wss.clients.size }),
  };
}

// Stroke list items start with {"seq":N, (written by the store's Lua).
export function seqOf(item: string): number {
  const m = /^\{"seq":(\d+),/.exec(item);
  return m ? Number(m[1]) : 0;
}
