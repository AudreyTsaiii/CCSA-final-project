// drill: simulated proto-2 players for the P2-3 / P2-4 checks on a cluster (lane A).
// Rooms of `--players` players (teams a, b alternate) spread over the given URLs round-robin, so
// teammates sit on different pods when every URL reaches one pod (kubectl port-forward). Players
// follow the client rules of contracts/README.md (I1): reconnect with backoff 250 ms x2 up to 5 s
// +-50 % (D11), a connection silent for 5 s is dead (D15), lastSeq on rejoin, an outbox of strokes
// confirmed by their echo or by a state that holds them, the rest resent with the same cid (D5;
// paced at 20 per second, under the server's 30 strokes/s), 4001 = replaced, do not reconnect.
// A connection that never opened moves to --fallback if given (e.g. the Ingress, when the pod a
// port-forward pointed at is gone), else to the next URL. The host starts a match when everyone is
// ready, and again after match_end.
//
// Checks (all count for the exit code: 1 if any fails):
//   - duplicates: a cid seen with two different seqs, or the same stroke delivered twice live,
//     by one player in one round;
//   - missing: a stroke confirmed to its drawer in a round, that a teammate's view of that round
//     lacks. A view is the canvas a player holds when round_end arrives, or the canvas of a state
//     received in the break after that round (a player who was away at the end);
//   - lost: a stroke still unconfirmed when its drawer got round_end, sent (or resent) more than
//     1 s before (the drawer was connected: it should have got in);
//   - offline: strokes drawn while disconnected, and how many were confirmed later; with
//     --cut-every there must be some, and some confirmed;
//   - coverage: every player has at least one view checked;
//   - ends: every player that saw a round_start learnt how the round ended (its round_end, or a
//     later state), unless the round was still running, or was the player's current one while it
//     was disconnected, when the drill stopped; a round that took
//     longer than its duration + 3 s is late, on both clocks: the monotonic one and the wall clock
//     the server's deadlines use (a VM whose wall clock is stepped back now and then, as WSL 2 can
//     be, makes a round look longer on the monotonic clock only);
//   - outages: every connection lost (cut, closed with a code, a reconnect message first, silent)
//     and the time to the next state; one not recovered (begun more than 6 s before the end) fails;
//   - errors: any error code but not_drawing (strokes in flight when a round ends) fails, and so
//     does a close code other than 1006 (a cut, a dead path), 1012 (reconnect), 4001 (replaced,
//     counted as an error).
// --cut-every S: each player cuts its own socket about every S s, 2 ms after sending a stroke (a
// forced disconnect), and keeps drawing into its outbox for --cut-ms before reconnecting.
//
// node scripts/drill.ts --url ws://127.0.0.1:18081/ws --url ws://127.0.0.1:18082/ws \
//   [--fallback ws://127.0.0.1:8080/ws] --rooms 4 --players 4 --seconds 90 \
//   [--cut-every 20 --cut-ms 1500] [--out result.json]
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { performance } from 'node:perf_hooks';
import { parseArgs } from 'node:util';
import { WebSocket } from 'ws';

const { values: opt } = parseArgs({
  options: {
    url: { type: 'string', multiple: true },
    fallback: { type: 'string' },
    rooms: { type: 'string', default: '4' },
    players: { type: 'string', default: '4' },
    seconds: { type: 'string', default: '60' },
    'stroke-ms': { type: 'string', default: '400' },
    'cut-every': { type: 'string', default: '0' },
    'cut-ms': { type: 'string', default: '1500' },
    prefix: { type: 'string', default: `drill-${randomUUID().slice(0, 6)}` },
    out: { type: 'string' },
  },
});
const urls = opt.url ?? ['ws://localhost:8080/ws'];
const ROOMS = Number(opt.rooms);
const PER_ROOM = Number(opt.players);
const SECONDS = Number(opt.seconds);
const STROKE_MS = Number(opt['stroke-ms']);
const CUT_EVERY_MS = Number(opt['cut-every']) * 1000;
const CUT_MS = Number(opt['cut-ms']);
const SILENT_MS = 5000;
const CONNECT_TIMEOUT_MS = 3000;
const LATE_MS = 3000;
const RESEND_MS = 50;
const IN_FLIGHT_MS = 1000;
const EXPECTED_ERRORS = ['not_drawing']; // strokes in flight when a round ends; any other error code fails

const mono = () => performance.now();
const t0 = mono();
const at = () => Math.round(mono() - t0);
type Msg = { type: string; [k: string]: unknown };
type Outage = { player: string; room: string; at: number; how: string; code?: number; reconnectMsg: boolean; toStateMs?: number; via?: string };
type Pending = { msg: Msg; sentAt: number | null; offline: boolean }; // sentAt: last (re)send

const outages: Outage[] = [];
// room/round, first player's view; *Wall: the same on the wall clock
const rounds = new Map<string, { started: number; startedWall: number; durationMs: number; ended: boolean; endedAfterMs?: number; endedAfterWallMs?: number }>();
const views = new Map<string, Map<string, { team: string; cids: Set<string>; from: string }>>(); // room/round -> player -> canvas
const confirmed = new Map<string, Map<string, Set<string>>>(); // room/round -> team -> cids confirmed to their drawer
const dups: { player: string; room: string; round: number; cid: string; how: string }[] = [];
const lost: { player: string; room: string; round: number; count: number }[] = [];
const errors: Record<string, number> = {};
const unexpectedCloses: Record<number, number> = {}; // close codes other than 1006 (cut, dead path), 1012 (reconnect), 4001 (counted as replaced)
const stats = { offlineDrawn: 0, offlineConfirmed: 0, droppedWhileAway: 0, cutAtRoundEnd: 0, resentKnown: 0 }; // resentKnown: resent though the state had it (must be dropped)
let stopping = false;

function backoff(attempt: number) {
  return Math.min(5000, 250 * 2 ** attempt) * (0.5 + Math.random());
}
const add = <K, V>(m: Map<K, V>, k: K, make: () => V) => {
  let v = m.get(k);
  if (v === undefined) m.set(k, (v = make()));
  return v;
};

class Player {
  id = randomUUID();
  readonly room: string;
  readonly name: string;
  url: string;
  team: string | null = null;
  round = 0;
  phase = 'waiting';
  lastSeq: number | undefined;
  seen = new Map<string, number>(); // cid -> seq, this round's canvas
  outbox = new Map<string, Pending>(); // own strokes not confirmed yet
  started = new Set<number>(); // rounds whose round_start this player saw
  told = new Set<number>(); // rounds whose end this player learnt (round_end or a later state)
  n = 0;
  ws: WebSocket | null = null;
  joined = false; // got a state on the current connection
  opened = false;
  attempt = 0;
  lastHeard = 0;
  outage: Outage | null = null;
  gotReconnect = false;
  cutting = false;
  isHost = false;
  ready = false;
  resends: NodeJS.Timeout[] = [];
  trace: string[] = []; // the last events, reported for a player that fails a check
  // a state received in a break: its view is taken once the canvas is complete (a state over one
  // 16 KB frame carries the first strokes, the rest follow as stroke messages), i.e. at the next
  // round_start, the next state, or the end of the drill
  pendingView: { round: number; from: string } | null = null;
  constructor(room: string, name: string, url: string) {
    this.room = room;
    this.name = name;
    this.url = url;
  }

  connect() {
    if (stopping) return;
    const ws = new WebSocket(this.url);
    this.ws = ws;
    this.opened = false;
    this.joined = false;
    this.gotReconnect = false;
    const timeout = setTimeout(() => ws.terminate(), CONNECT_TIMEOUT_MS);
    ws.on('open', () => {
      this.opened = true;
      clearTimeout(timeout);
      this.lastHeard = mono();
      ws.send(JSON.stringify({ type: 'join', proto: 2, room: this.room, name: this.name, playerId: this.id, ...(this.lastSeq !== undefined ? { lastSeq: this.lastSeq } : {}) }));
    });
    ws.on('message', (data: Buffer) => {
      this.lastHeard = mono();
      this.onMessage(JSON.parse(data.toString()) as Msg);
    });
    ws.on('close', (code: number) => {
      clearTimeout(timeout);
      if (this.ws !== ws) return;
      this.ws = null;
      this.joined = false;
      this.cancelResends();
      this.pendingView = null; // maybe incomplete (a split state); the next state in the break makes a new one
      for (const p of this.outbox.values()) p.sentAt = null; // to be resent on the next connection
      if (stopping) return;
      if (code !== 1006 && code !== 1012 && code !== 4001) unexpectedCloses[code] = (unexpectedCloses[code] ?? 0) + 1;
      if (code === 4001) {
        errors.replaced = (errors.replaced ?? 0) + 1;
        this.outage ??= { player: this.id, room: this.room, at: at(), how: 'replaced', code, reconnectMsg: false };
        return;
      }
      this.outage ??= { player: this.id, room: this.room, at: at(), how: this.cutting ? 'cut' : 'closed', code, reconnectMsg: this.gotReconnect };
      this.trace.push(`${at()} closed ${code}`);
      if (!this.opened) this.url = opt.fallback ?? urls[(urls.indexOf(this.url) + 1) % urls.length]!;
      const wait = this.cutting ? CUT_MS : backoff(this.attempt++);
      this.cutting = false;
      setTimeout(() => this.connect(), wait);
    });
    ws.on('error', () => {});
  }

  onMessage(m: Msg) {
    if (m.type !== 'ping' && m.type !== 'stroke' && m.type !== 'ai_guess') {
      this.trace.push(`${at()} ${m.type} r${String(m.round ?? '')} ${String(m.phase ?? '')}`);
      if (this.trace.length > 40) this.trace.shift();
    }
    switch (m.type) {
      case 'ping':
        return this.send({ type: 'pong', t: m.t });
      case 'reconnect':
        this.gotReconnect = true;
        return;
      case 'state':
        return this.onState(m);
      case 'stroke': {
        const cid = m.cid as string;
        const seq = m.seq as number;
        this.lastSeq = Math.max(this.lastSeq ?? 0, seq);
        if (this.seen.get(cid) === seq) dups.push({ player: this.id, room: this.room, round: this.round, cid, how: 'delivered twice' });
        this.see(cid, seq);
        this.confirm(cid);
        return;
      }
      case 'round_start': {
        this.flushView();
        this.endRound('away'); // a round_end we did not get (should not happen on an open socket)
        this.round = m.round as number;
        this.phase = 'drawing';
        this.seen.clear();
        this.started.add(this.round);
        add(rounds, `${this.room}/${this.round}`, () => ({ started: mono(), startedWall: Date.now(), durationMs: m.durationMs as number, ended: false }));
        return;
      }
      case 'round_end': {
        const r = m.round as number;
        const key = `${this.room}/${r}`;
        const info = rounds.get(key);
        if (info && !info.ended) {
          info.ended = true;
          info.endedAfterMs = Math.round(mono() - info.started);
          info.endedAfterWallMs = Date.now() - info.startedWall;
        }
        this.told.add(r);
        this.view(r, 'round_end');
        this.endRound('connected');
        this.phase = 'between';
        return;
      }
      case 'match_end':
        this.phase = 'waiting';
        this.ready = false;
        return;
      case 'players':
        this.isHost = m.hostId === this.id;
        if (this.phase === 'waiting') {
          const ps = m.players as { playerId: string; ready: boolean; connected: boolean }[];
          const me = ps.find((p) => p.playerId === this.id);
          if (me && !me.ready) this.sendReady();
          const on = ps.filter((p) => p.connected);
          if (this.isHost && on.length === PER_ROOM && on.every((p) => p.ready)) this.send({ type: 'start' });
        }
        return;
      case 'error':
        errors[m.code as string] = (errors[m.code as string] ?? 0) + 1;
        return;
    }
  }

  onState(m: Msg) {
    this.flushView();
    this.attempt = 0;
    this.joined = true;
    if (this.outage) {
      this.outage.toStateMs = at() - this.outage.at;
      this.outage.via = this.url;
      outages.push(this.outage);
      this.outage = null;
    }
    const round = m.round as number;
    const phase = m.phase as string;
    this.team = (m.you as { team: string | null }).team ?? null;
    this.isHost = m.hostId === this.id;
    this.ready = false;
    // the round we were drawing in ended while we were away: what the state holds was received
    for (const r of this.started) if (r < round || (r === round && phase !== 'drawing')) this.told.add(r);
    if (round !== this.round) this.endRound('away'); // drawn for a round that ended while away
    this.round = round;
    this.phase = phase;
    this.seen.clear(); // the state carries the whole canvas
    // everything in the outbox now is resent below, also what this state confirms: the server must
    // drop a cid it already has (D5), or the teammates see that stroke twice (a duplicate)
    const resend = phase === 'drawing' ? [...this.outbox.values()] : [];
    for (const s of m.strokes as { cid: string; seq: number }[]) {
      if (this.seen.has(s.cid)) dups.push({ player: this.id, room: this.room, round, cid: s.cid, how: 'twice in a state' });
      this.see(s.cid, s.seq);
      this.confirm(s.cid); // received by the server: its echo was lost with the old connection (D5)
    }
    this.lastSeq = m.seq as number;
    if (phase === 'between') this.pendingView = { round, from: `state (${(m.strokes as unknown[]).length} strokes, seq ${String(m.seq)}) and what followed` }; // away at the round end: the canvas it ended with
    if (phase !== 'drawing') this.endRound('away');
    // D5: resend, paced (a long outage fills the outbox)
    this.cancelResends();
    const ws = this.ws;
    resend.forEach((p, i) =>
      this.resends.push(
        setTimeout(() => {
          if (this.ws !== ws || this.round !== round || !this.send(p.msg)) return;
          p.sentAt = mono();
          if (!this.outbox.has(p.msg.cid as string)) stats.resentKnown++;
        }, i * RESEND_MS),
      ),
    );
    if (phase === 'waiting') this.sendReady();
  }

  confirm(cid: string) {
    const p = this.outbox.get(cid);
    if (!p) return;
    this.outbox.delete(cid);
    if (p.offline) stats.offlineConfirmed++;
    add(add(confirmed, `${this.room}/${this.round}`, () => new Map()), this.team ?? '', () => new Set()).add(cid);
  }
  // The round is over for this player: strokes still in the outbox will never get in.
  endRound(how: 'connected' | 'away') {
    if (this.outbox.size === 0) return;
    const now = mono();
    let n = 0;
    for (const p of this.outbox.values()) {
      if (how === 'away') stats.droppedWhileAway++;
      else if (p.sentAt !== null && now - p.sentAt > IN_FLIGHT_MS) n++;
      else stats.cutAtRoundEnd++;
    }
    if (n) lost.push({ player: this.id, room: this.room, round: this.round, count: n });
    this.outbox.clear();
    this.cancelResends();
  }
  flushView() {
    if (this.pendingView) this.view(this.pendingView.round, this.pendingView.from);
    this.pendingView = null;
  }
  view(round: number, from: string) {
    const byPlayer = add(views, `${this.room}/${round}`, () => new Map());
    if (!byPlayer.has(this.id) && this.team) byPlayer.set(this.id, { team: this.team, cids: new Set(this.seen.keys()), from: `${from} at ${at()} ms, lastSeq ${this.lastSeq}` });
  }
  see(cid: string, seq: number) {
    const had = this.seen.get(cid);
    if (had !== undefined && had !== seq) dups.push({ player: this.id, room: this.room, round: this.round, cid, how: 'two seqs' });
    this.seen.set(cid, seq);
  }
  cancelResends() {
    for (const t of this.resends) clearTimeout(t);
    this.resends = [];
  }
  sendReady() {
    if (this.ready) return;
    this.ready = true;
    this.send({ type: 'ready', ready: true });
  }
  send(m: object): boolean {
    if (this.ws?.readyState !== WebSocket.OPEN) return false;
    this.ws.send(JSON.stringify(m));
    return true;
  }
  draw() {
    if (this.phase !== 'drawing' || !this.team) return;
    const x = Math.random();
    const y = Math.random();
    const msg = { type: 'stroke', cid: `${this.id}:${++this.n}`, points: [[x, y], [Math.min(1, x + 0.05), Math.min(1, y + 0.05)]], color: '#000000', width: 3 };
    const offline = !this.joined || this.ws?.readyState !== WebSocket.OPEN;
    if (offline) stats.offlineDrawn++;
    this.outbox.set(msg.cid, { msg, sentAt: !offline && this.send(msg) ? mono() : null, offline });
  }
  check() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    if (mono() - this.lastHeard > SILENT_MS) {
      this.outage ??= { player: this.id, room: this.room, at: at(), how: 'silent', reconnectMsg: false };
      this.ws.terminate(); // D15
    }
  }
  // A forced disconnect right after a stroke went out: the server usually gets it but its echo is
  // lost with the socket, the case D5 is about (the stroke is resent and must be dropped).
  cut() {
    const ws = this.ws;
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    this.cutting = true;
    this.draw();
    setTimeout(() => ws.terminate(), 2);
  }
}

// --seconds is the upper bound: SIGTERM / SIGINT (a demo script whose scenario is over) stop the
// drill early, also while the players are still joining, and it still checks and reports.
let stopEarly = () => {};
const stopped = new Promise<void>((res) => (stopEarly = res));
process.once('SIGTERM', () => stopEarly());
process.once('SIGINT', () => stopEarly());

const players: Player[] = [];
for (let r = 0; r < ROOMS; r++) {
  for (let i = 0; i < PER_ROOM; i++) players.push(new Player(`${opt.prefix}-${r}`, `P${i}`, urls[(r + i) % urls.length]!));
}
// join one by one per room, so the teams alternate a, b, a, b
for (let i = 0; i < PER_ROOM; i++) {
  for (let r = 0; r < ROOMS; r++) players[r * PER_ROOM + i]!.connect();
  await Promise.race([stopped, new Promise((res) => setTimeout(res, 300))]);
}
const timers = [setInterval(() => players.forEach((p) => p.draw()), STROKE_MS), setInterval(() => players.forEach((p) => p.check()), 500)];
if (CUT_EVERY_MS > 0) {
  timers.push(
    setInterval(() => {
      for (const p of players) if (Math.random() < 1000 / CUT_EVERY_MS) p.cut();
    }, 1000),
  );
}
await Promise.race([stopped, new Promise((res) => setTimeout(res, SECONDS * 1000))]);
const ranMs = at(); // since the first join
stopping = true;
for (const t of timers) clearInterval(t);
for (const p of players) {
  p.cancelResends();
  p.ws?.close();
}

// ---- report ----
for (const p of players) p.flushView();
const missing: { room: string; round: number; player: string; count: number; of: number; viewFrom: string; viewSize: number; sample: string[] }[] = [];
let viewsChecked = 0;
const viewsPerPlayer = new Map<string, number>();
for (const [key, byPlayer] of views) {
  const room = key.slice(0, key.lastIndexOf('/'));
  const round = Number(key.slice(key.lastIndexOf('/') + 1));
  for (const [who, v] of byPlayer) {
    viewsChecked++;
    viewsPerPlayer.set(who, (viewsPerPlayer.get(who) ?? 0) + 1);
    const want = confirmed.get(key)?.get(v.team) ?? new Set<string>();
    const gone = [...want].filter((cid) => !v.cids.has(cid));
    if (gone.length) missing.push({ room, round, player: who, count: gone.length, of: want.size, viewFrom: v.from, viewSize: v.cids.size, sample: gone.slice(0, 3) });
  }
}
const now = mono();
const nowWall = Date.now();
const stillRunning = (key: string) => {
  const r = rounds.get(key);
  return r !== undefined && !r.ended && Math.min(now - r.started, nowWall - r.startedWall) <= r.durationMs + LATE_MS; // both clocks, as for late
};
const unended: string[] = [];
const late: { round: string; ms: number; wallMs: number }[] = [];
let wallShortMax = 0; // how much shorter a round was on the wall clock than on the monotonic one (clock steps)
for (const [key, r] of rounds) {
  if (!r.ended && !stillRunning(key)) unended.push(key);
  if (!r.ended) continue;
  wallShortMax = Math.max(wallShortMax, r.endedAfterMs! - r.endedAfterWallMs!);
  if (Math.min(r.endedAfterMs!, r.endedAfterWallMs!) > r.durationMs + LATE_MS) late.push({ round: key, ms: r.endedAfterMs!, wallMs: r.endedAfterWallMs! });
}
const notTold: { player: string; round: number }[] = [];
// a player still disconnected when the drill stopped has had no chance to learn how its current
// round ended (an outage left open for more than 6 s fails as notRecovered)
for (const p of players) {
  for (const r of p.started) if (!p.told.has(r) && !stillRunning(`${p.room}/${r}`) && !(p.outage && r === p.round)) notTold.push({ player: p.id, round: r });
}
const notRecovered = players.filter((p) => p.outage && p.outage.at < ranMs - 6000);
const noView = players.filter((p) => p.team && !viewsPerPlayer.get(p.id));
const toState = outages.map((o) => o.toStateMs!).sort((a, b) => a - b);
const kind = (o: Outage) => `${o.how}${o.code ? `:${o.code}` : ''}${o.reconnectMsg ? '+reconnect' : ''}`;
const checks = {
  duplicates: dups.length,
  missing: missing.reduce((n, m) => n + m.count, 0),
  lost: lost.reduce((n, l) => n + l.count, 0),
  unended: unended.length,
  notTold: notTold.length,
  late: late.length,
  notRecovered: notRecovered.length,
  playersWithoutView: noView.length,
  unexpectedErrors: Object.entries(errors).reduce((n, [e, v]) => n + (EXPECTED_ERRORS.includes(e) ? 0 : v), 0),
  unexpectedCloses: Object.values(unexpectedCloses).reduce((n, v) => n + v, 0),
  offlineUnproven: CUT_EVERY_MS > 0 && stats.offlineConfirmed === 0 ? 1 : 0,
};
const report = {
  urls,
  fallback: opt.fallback ?? null,
  rooms: ROOMS,
  players: players.length,
  seconds: Math.round(ranMs / 100) / 10,
  roundsSeen: rounds.size,
  roundsEnded: [...rounds.values()].filter((r) => r.ended).length,
  roundWallShortMaxMs: wallShortMax, // > ~100 ms: the wall clock was stepped back during a round
  strokesConfirmed: [...confirmed.values()].reduce((n, m) => n + [...m.values()].reduce((k, s) => k + s.size, 0), 0),
  views: { checked: viewsChecked, players: viewsPerPlayer.size },
  offline: stats,
  outages: outages.length,
  reconnectToStateMs: { max: toState.length ? toState[toState.length - 1] : null, p50: toState.length ? toState[Math.floor(toState.length / 2)] : null },
  outageKinds: outages.reduce<Record<string, number>>((m, o) => ((m[kind(o)] = (m[kind(o)] ?? 0) + 1), m), {}),
  recoveredVia: outages.reduce<Record<string, number>>((m, o) => ((m[o.via!] = (m[o.via!] ?? 0) + 1), m), {}),
  errors,
  unexpectedCloses,
  checks,
  ok: Object.values(checks).every((v) => v === 0) && rounds.size > 0,
  details: {
    dups: dups.slice(0, 20),
    missing: missing.slice(0, 20),
    lost: lost.slice(0, 20),
    unended,
    notTold: notTold.slice(0, 20),
    traces: Object.fromEntries([...new Set([...notTold.map((n) => n.player), ...lost.map((l) => l.player), ...missing.map((m) => m.player)])].slice(0, 5).map((id) => [id.slice(0, 8), players.find((p) => p.id === id)!.trace])),
    late,
    notRecovered: notRecovered.map((p) => p.outage),
    outagesPerPlayer: Object.fromEntries(players.map((p) => [p.id.slice(0, 8), outages.filter((o) => o.player === p.id).map((o) => `${kind(o)} ${o.toStateMs}ms`)])),
  },
};
const text = `${JSON.stringify(report, null, 2)}\n`;
if (opt.out) writeFileSync(opt.out, text);
process.stdout.write(text, () => process.exit(report.ok ? 0 : 1));
