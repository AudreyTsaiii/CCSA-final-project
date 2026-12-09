// DrawGuess load test (P3-3, demo 5). Rooms of 4-6 virtual players draw together over
// WebSocket, following the I1 protocol, proto 2 (contracts/ws-protocol.schema.json):
//   join -> lobby (ready; the room's host starts the match; tools/probe/src/autopilot.js,
//   shared with the probe) -> while the round is drawing, strokes in bursts (2 s at
//   10 strokes/s, 3 s pause; ~4 strokes/s per player on average) -> each stroke is
//   acknowledged by its echo (stub) or by the broadcast to its team (real game-server),
//   matched by `cid`, which gives the client-side round trip.
// Uses the legacy k6/ws module because it exposes the handshake status, so 429s from the
// Ingress rate limit (D2/D14) are counted separately from other failures.
//
// Run through `make loadtest PLAYERS=200` (scripts/loadtest.sh). Env:
//   BASE_URL (ws://localhost:8080/ws), PLAYERS (200), RAMP_S (30), HOLD_S (120), SUMMARY_FILE,
//   ROOM_PREFIX (load; scripts/loadtest.sh gives each run its own, load-<time>: the game-server
//   keeps a match's seats for 30 s, so the previous run's rooms could still be full).
import ws from 'k6/ws';
import { Counter, Trend } from 'k6/metrics';
import { sleep } from 'k6';
import { createPlayer, uuid } from '../tools/probe/src/autopilot.js';

const BASE_URL = __ENV.BASE_URL || 'ws://localhost:8080/ws';
const PLAYERS = Number(__ENV.PLAYERS || 200);
const RAMP_S = Number(__ENV.RAMP_S || 30);
const HOLD_S = Number(__ENV.HOLD_S || 120);
const ROOM_PREFIX = __ENV.ROOM_PREFIX || 'load';
const DRAW_MS = 2000;
const PAUSE_MS = 3000;
const STROKE_EVERY_MS = 100;

const connectFailed = new Counter('ws_connect_failed');
const rateLimited = new Counter('http_429');
const reconnects = new Counter('ws_reconnects');
const strokesSent = new Counter('strokes_sent');
const strokesAcked = new Counter('strokes_acked');
const strokeRtt = new Trend('stroke_rtt', true);
const matchStarts = new Counter('matches_started');
const serverErrors = new Counter('server_errors'); // tagged with the error code
// contracts/ws-protocol.schema.json error codes besides the three that fail the run.
const OTHER_ERROR_CODES = ['not_joined', 'too_large', 'rate_limited', 'not_drawing', 'not_host', 'not_ready', 'team_full', 'match_in_progress'];

export const options = {
  scenarios: {
    players: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: `${RAMP_S}s`, target: PLAYERS },
        { duration: `${HOLD_S}s`, target: PLAYERS },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    ws_connect_failed: ['count==0'],
    http_429: ['count==0'],
    // Client-side round trip incl. network and queueing; G4's target is the server-side
    // fan-out p99 (Prometheus), checked by demo 5.
    stroke_rtt: ['p(99)<150'],
    // Wrong protocol or a refused join means the numbers measure nothing.
    'server_errors{code:unsupported_protocol}': ['count==0'],
    'server_errors{code:room_full}': ['count==0'],
    'server_errors{code:bad_message}': ['count==0'],
    // The other codes may happen in a race now and then (a stroke in flight when the round
    // ends: not_drawing); these always pass and are here so the summary lists each code.
    ...Object.fromEntries(OTHER_ERROR_CODES.map((c) => [`server_errors{code:${c}}`, ['count>=0']])),
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

// Rooms of 4, 5, 6, 4, 5, 6 ... players: VU n (1-based) -> its room and its size (the last
// room may be short; the host then starts after the autopilot's grace period).
function roomOf(vu) {
  const sizes = [4, 5, 6];
  let first = 1;
  for (let r = 0; ; r++) {
    const size = sizes[r % 3];
    if (vu < first + size) return { room: `${ROOM_PREFIX}-${r}`, size: Math.min(size, PLAYERS - first + 1) };
    first += size;
  }
}

// One player per VU, kept across reconnects (same team and seat in a running match).
const playerId = uuid();
let session = 0;
let n = 0; // client ids: <playerId>:<n>, unique across the VU's sessions (D5)
const nextCid = () => `${playerId}:${++n}`;

export default function () {
  session += 1;
  if (session > 1) {
    reconnects.add(1);
    sleep(Math.random() * 0.5); // 0-500 ms after a `reconnect` or a drop
  }
  const { room, size } = roomOf(__VU);
  const pending = {}; // cid -> send time
  const player = createPlayer({ playerId, nextCid, roomSize: size });

  const res = ws.connect(BASE_URL, {}, (socket) => {
    socket.on('open', () => {
      socket.send(JSON.stringify(player.join(room, `p${__VU}`)));
      const offset = Math.random() * (DRAW_MS + PAUSE_MS); // players are not in lockstep
      const start = Date.now();
      socket.setInterval(() => {
        const phase = (Date.now() - start + offset) % (DRAW_MS + PAUSE_MS);
        if (phase >= DRAW_MS || !player.canDraw()) return;
        const cid = nextCid();
        const points = [];
        for (let i = 0; i < 5 + (n % 11); i++) points.push([Math.random(), Math.random()]);
        pending[cid] = Date.now();
        socket.send(JSON.stringify({ type: 'stroke', cid, points, color: '#1f77b4', width: 4 }));
        strokesSent.add(1);
      }, STROKE_EVERY_MS);
    });
    socket.on('message', (data) => {
      let msg;
      try { msg = JSON.parse(data); } catch (e) { return; }
      const replies = player.onMessage(msg);
      for (let i = 0; i < replies.length; i++) socket.send(JSON.stringify(replies[i]));
      if (msg.type === 'stroke' && msg.cid && pending[msg.cid] !== undefined) {
        strokeRtt.add(Date.now() - pending[msg.cid]);
        strokesAcked.add(1);
        delete pending[msg.cid];
      } else if (msg.type === 'round_start' && msg.matchRound === 1) {
        matchStarts.add(1);
      } else if (msg.type === 'error') {
        serverErrors.add(1, { code: String(msg.code) });
      } else if (msg.type === 'reconnect') {
        socket.close(); // the next iteration reconnects
      }
    });
    // Stay until the end of the test; k6 ends the VU on ramp-down.
    socket.setTimeout(() => socket.close(), (RAMP_S + HOLD_S + 15) * 1000);
  });

  if (!res || res.status !== 101) {
    connectFailed.add(1);
    if (res && res.status === 429) rateLimited.add(1);
    sleep(1);
  }
}

// " (code n, ...)" for the codes that happened, from the per-code submetrics above.
function byCode(data) {
  const seen = Object.keys(data.metrics)
    .map((k) => [k.match(/^server_errors\{code:([a-z_]+)\}$/), data.metrics[k].values.count])
    .filter(([match, n]) => match && n > 0)
    .map(([match, n]) => `${match[1]} ${n}`);
  return seen.length ? ` (${seen.join(', ')})` : '';
}

export function handleSummary(data) {
  const m = (name, stat) => (data.metrics[name] && data.metrics[name].values[stat]) || 0;
  const lines = [
    `players ${PLAYERS} (ramp ${RAMP_S}s, hold ${HOLD_S}s) against ${BASE_URL}`,
    `ws sessions ${m('ws_sessions', 'count')}, connect failures ${m('ws_connect_failed', 'count')}, HTTP 429 ${m('http_429', 'count')}, reconnects ${m('ws_reconnects', 'count')}`,
    `strokes sent ${m('strokes_sent', 'count')}, acknowledged ${m('strokes_acked', 'count')} (${m('strokes_sent', 'rate').toFixed(0)}/s)`,
    `matches started ${m('matches_started', 'count')} (one per room and player), server errors ${m('server_errors', 'count')}${byCode(data)}`,
    `stroke round trip ms: p50 ${m('stroke_rtt', 'p(50)').toFixed(1)}, p95 ${m('stroke_rtt', 'p(95)').toFixed(1)}, p99 ${m('stroke_rtt', 'p(99)').toFixed(1)}, max ${m('stroke_rtt', 'max').toFixed(1)}`,
  ];
  const out = { stdout: `${lines.join('\n')}\n` };
  if (__ENV.SUMMARY_FILE) out[__ENV.SUMMARY_FILE] = JSON.stringify(data, null, 2);
  return out;
}
