// What a simulated player does besides drawing, shared by the probe (Node) and the k6 load
// test (loadtest/drawguess.js imports this file): I1 proto 2 (contracts/ws-protocol.schema.json,
// team mode with a lobby). Plain JavaScript without imports, so both runtimes load it.
//   - join with proto 2; the server assigns the team;
//   - answer every ping (the server closes a socket it has not heard from for 10 s);
//   - in the lobby: press ready; the host presses start once every connected player is ready,
//     both teams have a player, and the room has its expected players (or START_GRACE_MS
//     passed since the lobby opened, so a short room still plays). A `players` message that
//     takes this player's ready away (the server resets everyone's when the match starts, just
//     before round_start, and when someone switches team) holds the next ready for RESEND_MS:
//     at a start the round_start follows at once and a ready would only earn match_in_progress;
//     after a team switch the next message (a ping within 2 s) sends it;
//   - draw only while the round is drawing and the player has a team (a player who joins
//     during a match watches until the next one); after `too_large` (the canvas is full while
//     the timer is paused) clear the team's canvas;
//   - the stub (first message `hello`) echoes everything and has no rounds: draw at once.
// The caller sends what onMessage returns, and draws while canDraw() is true. nextCid() gives
// the player's next client id (D5: unique per player, also across reconnects; strokes and
// clears share the counter).

export const PROTO = 2;
export const ROOM_SIZE = 6; // players per room the probe aims for (3 v 3); the server's limit is 8
export const RESEND_MS = 1000; // ready / start / clear at most once per second (chat rate limit)
export const START_GRACE_MS = 5000;

// UUID v4 (the contract's playerId pattern). Math.random is enough for test players.
export function uuid(random = Math.random) {
  const hex = (n) => Array.from({ length: n }, () => Math.floor(random() * 16).toString(16)).join('');
  return `${hex(8)}-${hex(4)}-4${hex(3)}-${(8 + Math.floor(random() * 4)).toString(16)}${hex(3)}-${hex(12)}`;
}

export function createPlayer({ playerId, nextCid, roomSize = ROOM_SIZE, now = Date.now() }) {
  const s = {
    server: null, // 'stub' | 'game' once the first message tells
    phase: null, // waiting | drawing | between
    team: null,
    hostId: null,
    players: [],
    lobbySince: now,
    lastReadyAt: -Infinity,
    readyHoldUntil: -Infinity,
    lastStartAt: -Infinity,
    lastClearAt: -Infinity,
    clears: 0,
    roundStarts: 0,
    matchStarts: 0,
    errors: {},
  };

  function lobby(t) {
    const out = [];
    if (s.phase !== 'waiting') return out;
    const me = s.players.find((p) => p.playerId === playerId);
    if (me && !me.ready && t >= s.readyHoldUntil && t - s.lastReadyAt >= RESEND_MS) {
      s.lastReadyAt = t;
      out.push({ type: 'ready', ready: true });
    }
    if (s.hostId === playerId && t - s.lastStartAt >= RESEND_MS) {
      const connected = s.players.filter((p) => p.connected);
      const allReady = connected.length > 0 && connected.every((p) => p.ready);
      const bothTeams = connected.some((p) => p.team === 'a') && connected.some((p) => p.team === 'b');
      const full = connected.length >= roomSize || t - s.lobbySince >= START_GRACE_MS;
      if (allReady && bothTeams && full) {
        s.lastStartAt = t;
        out.push({ type: 'start' });
      }
    }
    return out;
  }

  function setPlayers(players, t) {
    const before = s.players.find((p) => p.playerId === playerId);
    s.players = players;
    const me = players.find((p) => p.playerId === playerId);
    if (me) s.team = me.team;
    if (s.phase === 'waiting' && before && before.ready && me && !me.ready) s.readyHoldUntil = t + RESEND_MS;
  }

  return {
    state: s,
    join(room, name) {
      return { type: 'join', proto: PROTO, room, name, playerId };
    },
    canDraw() {
      return s.server === 'stub' || (s.phase === 'drawing' && s.team !== null);
    },
    // Returns the messages to send in reply (possibly none).
    onMessage(msg, t = Date.now()) {
      const out = [];
      if (!msg || typeof msg.type !== 'string') return out;
      if (s.server === null) s.server = msg.type === 'hello' ? 'stub' : 'game';
      switch (msg.type) {
        case 'ping':
          out.push({ type: 'pong', t: msg.t });
          break;
        case 'state':
          s.phase = msg.phase;
          s.team = msg.you ? msg.you.team : null;
          s.hostId = msg.hostId;
          s.players = msg.players || [];
          if (s.phase === 'waiting') s.lobbySince = t;
          break;
        case 'players':
          s.hostId = msg.hostId;
          setPlayers(msg.players || [], t);
          break;
        case 'round_start':
          if (msg.matchRound === 1) s.matchStarts += 1;
          s.phase = 'drawing';
          s.roundStarts += 1;
          break;
        case 'round_end':
          s.phase = 'between';
          break;
        case 'match_end':
          // Back in the lobby: nobody is ready any more (the server's players message came
          // just before, still listing the last ready state).
          s.phase = 'waiting';
          s.lobbySince = t;
          s.readyHoldUntil = -Infinity; // a real lobby: ready again right away
          s.players = s.players.map((p) => ({ ...p, ready: false }));
          break;
        case 'error':
          s.errors[msg.code] = (s.errors[msg.code] || 0) + 1;
          if (msg.code === 'too_large' && s.phase === 'drawing' && t - s.lastClearAt >= RESEND_MS) {
            s.lastClearAt = t;
            s.clears += 1;
            out.push({ type: 'clear', cid: nextCid() });
          }
          break;
        default:
      }
      return out.concat(lobby(t));
    },
  };
}
