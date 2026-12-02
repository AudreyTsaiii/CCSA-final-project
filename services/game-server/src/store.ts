// Room state in Redis (I2, design §3). Every change that must stay consistent is one Lua
// script: seq INCR + list append + PUBLISH happen together, so the list order, the channel
// order and seq agree; round transitions compare-and-set on (round, phase), so it does not
// matter which pod runs them (the owner lease only avoids duplicate work).
//
// Keys (all under keyPrefix, which is empty outside tests; R3):
//   room:{id}:state    hash  round word phase deadlineMs paused pausedLeftMs baseSeq snapSeq startedAt strokeCount
//   room:{id}:strokes  list  one JSON per stroke since the round start / last clear (strokeRecord)
//   room:{id}:seq      counter, never reset while the room exists
//   room:{id}:players  hash  playerId -> {"name","score"}
//   room:{id}:conn     zset  playerId -> last seen ms (lane A only: who is connected)
//   room:{id}:token    hash  playerId -> token of the connection that holds the seat (lane A only)
//   room:{id}:cids     set   cids seen this round (D5)
//   room:{id}:owner    string PX 3000, the pod driving the timer
//   rooms:active       zset  room -> last activity ms (I5)
//   ai:pending:{id}, ai:snapshots, ai:last_ok (I2; ai:last_ok is only read)
// All room keys expire after 2 h without activity; a room with connected players is kept
// alive by the presence refresh (every 2 s), even when nobody draws.
import { Redis, type RedisOptions } from 'ioredis';
import { MAX_PLAYERS } from './room.ts';

export const ROOM_TTL_S = 2 * 60 * 60; // design §3: 2 h, refreshed on activity
const LEASE_MS = 3000;
const MAX_LISTED_OFFLINE = 8; // disconnected players listed (best scores first), to bound `players`

// Fail fast instead of queueing or resending across a reconnect (lesson from tools/fake-ai):
// a command in flight when the connection drops is rejected, every reply has a deadline.
export const FAIL_FAST: RedisOptions = { lazyConnect: true, maxRetriesPerRequest: 0, enableOfflineQueue: false, autoResendUnfulfilledCommands: false, commandTimeout: 3000 };

// Refresh the TTL of every key of a room (Lua helper, KEYS of the room passed as ARGV list).
const EXPIRE_ALL = `
local function expire_room(keys, ttl)
  for _, key in ipairs(keys) do redis.call('EXPIRE', key, ttl) end
end
`;

// Start (or restart) a round in the state hash; returns the new seq base.
const NEW_ROUND = `
local function new_round(state, seqkey, strokes, cids, r, word, now, roundMs)
  local seq = redis.call('GET', seqkey) or '0'
  redis.call('DEL', strokes, cids)
  redis.call('HSET', state, 'round', r, 'word', word, 'phase', 'drawing', 'deadlineMs', now + roundMs,
    'paused', 0, 'pausedLeftMs', 0, 'baseSeq', seq, 'snapSeq', seq, 'startedAt', now, 'strokeCount', 0)
end
`;

// KEYS state players conn seq active strokes cids token ; ARGV playerId name now staleMs
// maxPlayers word roundMs ttl room token
const LUA_JOIN = `${EXPIRE_ALL}${NEW_ROUND}
local now = tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - tonumber(ARGV[4]))
local present = redis.call('ZSCORE', KEYS[3], ARGV[1])
local online = redis.call('ZCARD', KEYS[3])
if (not present) and online >= tonumber(ARGV[5]) then return 'full' end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('SETNX', KEYS[4], 0)
  new_round(KEYS[1], KEYS[4], KEYS[6], KEYS[7], 1, ARGV[6], now, tonumber(ARGV[7]))
elseif online == 0 and redis.call('HGET', KEYS[1], 'paused') ~= '1'
  and tonumber(redis.call('HGET', KEYS[1], 'deadlineMs') or '0') + (redis.call('HGET', KEYS[1], 'phase') == 'drawing' and 6000 or 0) < now then
  -- nobody drove the timer while the room was empty: start a fresh round. Not while paused
  -- (deadlineMs is stale, the paused round goes on when the AI is back), and a drawing round
  -- not within 6 s after its deadline (an owner may be holding the timeout until the AI
  -- circuit decides, P2-5a)
  local r = tonumber(redis.call('HGET', KEYS[1], 'round') or '0') + 1
  new_round(KEYS[1], KEYS[4], KEYS[6], KEYS[7], r, ARGV[6], now, tonumber(ARGV[7]))
end
redis.call('ZADD', KEYS[3], now, ARGV[1])
redis.call('HSET', KEYS[8], ARGV[1], ARGV[10])
local p = redis.call('HGET', KEYS[2], ARGV[1])
local score = 0
if p then score = tonumber(cjson.decode(p).score) or 0 end
redis.call('HSET', KEYS[2], ARGV[1], cjson.encode({name = ARGV[2], score = score}))
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[6], KEYS[7], KEYS[8]}, ARGV[8])
redis.call('ZADD', KEYS[5], now, ARGV[9])
return 'ok'
`;

// Presence refresh for one room (every 2 s). A connection keeps its seat only while its
// token still holds it, and a seat that expired is taken again only if one is free; the score
// is the time the client was last heard. A player forgotten at a round end (0 points, silent
// for a moment) is listed again. KEYS conn token players ; ARGV now staleMs maxPlayers, then
// (playerId, token, lastHeardMs, name) quadruples. Returns 'r:<token>' for a connection whose
// seat a newer connection of the same player took (replaced), 'l:<token>' for one whose seat
// is gone (no token: freed elsewhere or data lost) or expired while the room filled up (lost),
// and 'n:<playerId>' for a player listed again (the caller then publishes 'players').
const LUA_RENEW = `
local now = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
local out = {}
for i = 4, #ARGV, 4 do
  local id, tok, heard, name = ARGV[i], ARGV[i + 1], ARGV[i + 2], ARGV[i + 3]
  local cur = redis.call('HGET', KEYS[2], id)
  if not cur then
    table.insert(out, 'l:' .. tok)
  elseif cur ~= tok then
    table.insert(out, 'r:' .. tok)
  elseif (not redis.call('ZSCORE', KEYS[1], id)) and redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then
    table.insert(out, 'l:' .. tok)
  else
    -- back after its seat expired (shown offline meanwhile), or forgotten at a round end: relist
    local back = not redis.call('ZSCORE', KEYS[1], id)
    redis.call('ZADD', KEYS[1], heard, id)
    if redis.call('HEXISTS', KEYS[3], id) == 0 then
      redis.call('HSET', KEYS[3], id, cjson.encode({name = name, score = 0}))
      back = true
    end
    if back then table.insert(out, 'n:' .. id) end
  end
end
return out
`;

// Leave: only the connection that still holds the seat frees it.
// KEYS conn token ; ARGV playerId token
const LUA_LEAVE = `
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
return 1
`;

// Only the connection that holds the seat may draw or chat: 0 when it does, -3 when the seat is
// gone (no token: freed elsewhere; the client is told to join again), -4 when a newer
// connection of the same player holds it (closed with 1000, like LUA_RENEW's 'r:').
// A player no longer in the conn zset (silent for > 6 s, possibly replaced by a 9th player)
// has lost the seat too, even if its token is still there.
const SEAT = `
local function seat(tokens, conn, id, tok)
  local cur = redis.call('HGET', tokens, id)
  if not cur then return -3 end
  if cur ~= tok then return -4 end
  if not redis.call('ZSCORE', conn, id) then return -3 end
  return 0
end
`;

// KEYS seq strokes cids active state token conn ; ARGV cid rest max channel origin ttl now room
// playerId token. rest = the stroke JSON after its opening brace, starting with "cid": and
// ending with }. The cap counts strokes accepted this round (D10), not the current canvas, so
// a clear does not reset it.
const LUA_STROKE = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[5]) == 0 then return -2 end
local held = seat(KEYS[6], KEYS[7], ARGV[9], ARGV[10])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[3], ARGV[1]) == 1 then return 0 end
if tonumber(redis.call('HGET', KEYS[5], 'strokeCount') or '0') >= tonumber(ARGV[3]) then return -1 end
local seq = redis.call('INCR', KEYS[1])
redis.call('RPUSH', KEYS[2], '{"seq":' .. seq .. ',' .. ARGV[2])
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('HINCRBY', KEYS[5], 'strokeCount', 1)
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[5]}, ARGV[6])
redis.call('ZADD', KEYS[4], ARGV[7], ARGV[8])
redis.call('PUBLISH', ARGV[4], '{"origin":' .. ARGV[5] .. ',"msg":{"type":"stroke","seq":' .. seq .. ',' .. ARGV[2] .. '}')
return seq
`;

// KEYS seq strokes cids active state token conn ; ARGV cid rest channel origin ttl now room playerId token
const LUA_CLEAR = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[5]) == 0 then return -2 end
local held = seat(KEYS[6], KEYS[7], ARGV[8], ARGV[9])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[3], ARGV[1]) == 1 then return 0 end
local seq = redis.call('INCR', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('HSET', KEYS[5], 'baseSeq', seq)
expire_room({KEYS[1], KEYS[3], KEYS[5]}, ARGV[5])
redis.call('ZADD', KEYS[4], ARGV[6], ARGV[7])
redis.call('PUBLISH', ARGV[3], '{"origin":' .. ARGV[4] .. ',"msg":{"type":"clear","seq":' .. seq .. ',' .. ARGV[2] .. '}')
return seq
`;

// KEYS token conn ; ARGV playerId token channel envelope. Publishes a chat line of a seated player.
const LUA_CHAT = `${SEAT}
local held = seat(KEYS[1], KEYS[2], ARGV[1], ARGV[2])
if held ~= 0 then return held end
redis.call('PUBLISH', ARGV[3], ARGV[4])
return 1
`;

// End a drawing round. KEYS state players conn seq ; ARGV round now reason breakMs staleMs
// channel origin ttl guessSeq. A guess that saw the canvas from before the last clear
// (guessSeq <= baseSeq, checked here so a clear cannot slip in between) is ignored; a guess
// at or after the deadline counts as a timeout. Disconnected
// players with no points are forgotten. Returns {round_end JSON, startedAt}, or false when
// the round is not (any more) this round in the drawing phase, or for a timeout before the
// deadline or while paused. While paused (P2-5a) the time left is the frozen pausedLeftMs: a
// guess scores with it, and the break that follows stays paused too.
const LUA_END = `${EXPIRE_ALL}
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'deadlineMs', 'word', 'startedAt', 'baseSeq', 'paused', 'pausedLeftMs')
if st[1] ~= ARGV[1] or st[2] ~= 'drawing' then return false end
if ARGV[3] == 'guessed' then
  local g = tonumber(ARGV[9])
  if g <= tonumber(st[6] or '0') or g > tonumber(redis.call('GET', KEYS[4]) or '0') then return false end
end
local now = tonumber(ARGV[2])
local reason = ARGV[3]
local paused = st[7] == '1'
local left = tonumber(st[3]) - now
if paused then left = tonumber(st[8] or '0') end
if reason == 'timeout' and (paused or left > 0) then return false end
-- while paused the round cannot run out: a correct guess counts even with 0 ms frozen. While
-- the owner holds the timeout (ARGV[10] = '1': the AI circuit has not decided yet), a guess
-- after the deadline does not end the round either: the circuit decides first.
if reason == 'guessed' and left <= 0 and not paused then
  if ARGV[10] == '1' then return false end
  reason = 'timeout'
end
if left < 0 then left = 0 end
local delta = 0
if reason == 'guessed' then delta = 10 + math.floor(left / 1000) end
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - tonumber(ARGV[5]))
local connected = {}
for _, id in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do connected[id] = true end
local parts = {}
local all = redis.call('HGETALL', KEYS[2])
for i = 1, #all, 2 do
  local id = all[i]
  local p = cjson.decode(all[i + 1])
  local d = 0
  if delta > 0 and connected[id] then d = delta end
  local score = (tonumber(p.score) or 0) + d
  if connected[id] then
    if d > 0 then redis.call('HSET', KEYS[2], id, cjson.encode({name = p.name, score = score})) end
    table.insert(parts, '{"playerId":' .. cjson.encode(id) .. ',"name":' .. cjson.encode(p.name) .. ',"score":' .. score .. ',"delta":' .. d .. '}')
  elseif score == 0 then
    -- not connected and no points: forget (a player still connected but silent for a moment
    -- is listed again by the next presence refresh)
    redis.call('HDEL', KEYS[2], id)
  end
end
if paused then
  redis.call('HSET', KEYS[1], 'phase', 'between', 'pausedLeftMs', ARGV[4])
else
  redis.call('HSET', KEYS[1], 'phase', 'between', 'deadlineMs', now + tonumber(ARGV[4]))
end
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4]}, ARGV[8])
local msg = '{"type":"round_end","round":' .. st[1] .. ',"word":' .. cjson.encode(st[4]) .. ',"reason":"' .. reason .. '","scores":[' .. table.concat(parts, ',') .. ']}'
redis.call('PUBLISH', ARGV[6], '{"origin":' .. ARGV[7] .. ',"msg":' .. msg .. '}')
return {msg, st[5] or '0'}
`;

// Start the next round after the break (not while paused). KEYS state seq strokes cids ;
// ARGV round(ended) word now roundMs channel origin ttl
const LUA_START = `${EXPIRE_ALL}${NEW_ROUND}
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'paused', 'deadlineMs')
if st[1] ~= ARGV[1] or st[2] ~= 'between' or st[3] == '1' then return false end
if tonumber(st[4] or '0') > tonumber(ARGV[3]) then return false end -- the break is not over (e.g. resumed meanwhile)
local r = tonumber(ARGV[1]) + 1
new_round(KEYS[1], KEYS[2], KEYS[3], KEYS[4], r, ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4]))
expire_room({KEYS[1], KEYS[2]}, ARGV[7])
local msg = '{"type":"round_start","round":' .. r .. ',"word":' .. cjson.encode(ARGV[2]) .. ',"durationMs":' .. ARGV[4] .. '}'
redis.call('PUBLISH', ARGV[5], '{"origin":' .. ARGV[6] .. ',"msg":' .. msg .. '}')
return r
`;

// Enqueue a snapshot when the canvas changed and none is pending (design §3, AGENTS rule 5).
// KEYS state seq strokes pending stream ; ARGV room now
const LUA_SNAPSHOT = `
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'snapSeq', 'paused')
if st[2] ~= 'drawing' or st[4] == '1' then return 0 end -- nobody answers while paused (P2-5a)
local seq = redis.call('GET', KEYS[2]) or '0'
if tonumber(seq) <= tonumber(st[3] or '0') then return 0 end
if redis.call('LLEN', KEYS[3]) == 0 then return 0 end
if not redis.call('SET', KEYS[4], '1', 'NX', 'EX', 5) then return 0 end
redis.call('XADD', KEYS[5], 'MAXLEN', '~', 10000, '*', 'room', ARGV[1], 'round', st[1], 'seq', seq, 'enqueuedAt', ARGV[2])
redis.call('HSET', KEYS[1], 'snapSeq', seq)
return 1
`;

// P2-5a: the room owner pauses the room's timer while the AI circuit is open and resumes it
// when it closes. The flag in the state hash makes each change happen once (whichever pod
// owns the room), and the ai_status is published in the same script. Both phases pause: the
// break does not lead into a new round while the AI is down.
// The time frozen is counted from when the AI was last known alive (aliveAt), not from now:
// the seconds the circuit needed to notice the outage are given back (capped at the phase's
// length), so players do not lose points to it.
// KEYS state ; ARGV now channel origin aliveAt roundMs breakMs. Returns 1 when it paused the room.
const LUA_PAUSE = `
local st = redis.call('HMGET', KEYS[1], 'round', 'deadlineMs', 'paused', 'phase')
if not st[1] or st[3] == '1' then return 0 end
local since = math.min(tonumber(ARGV[4]), tonumber(ARGV[1]))
local cap = tonumber(ARGV[6])
if st[4] == 'drawing' then cap = tonumber(ARGV[5]) end
local left = math.max(0, math.min(tonumber(st[2] or '0') - since, cap))
redis.call('HSET', KEYS[1], 'paused', 1, 'pausedLeftMs', left)
redis.call('PUBLISH', ARGV[2], '{"origin":' .. ARGV[3] .. ',"msg":{"type":"ai_status","available":false}}')
return 1
`;
// KEYS state pending ; ARGV now channel origin minLeftMs. Returns 1 when it resumed the room.
// In the drawing phase the AI "guesses the latest canvas" (architecture §6): snapSeq goes back
// to baseSeq and a pending flag left by the outage is dropped, so the next tick enqueues the
// canvas even if nobody drew meanwhile, and the round gets at least minLeftMs for that guess.
const LUA_RESUME = `
local st = redis.call('HMGET', KEYS[1], 'paused', 'pausedLeftMs', 'phase', 'baseSeq')
if st[1] ~= '1' then return 0 end
local left = tonumber(st[2] or '0')
if st[3] == 'drawing' then
  left = math.max(left, tonumber(ARGV[4]))
  redis.call('HSET', KEYS[1], 'snapSeq', st[4] or '0')
  redis.call('DEL', KEYS[2])
end
redis.call('HSET', KEYS[1], 'paused', 0, 'pausedLeftMs', 0, 'deadlineMs', tonumber(ARGV[1]) + left)
redis.call('PUBLISH', ARGV[2], '{"origin":' .. ARGV[3] .. ',"msg":{"type":"ai_status","available":true}}')
return 1
`;

const LUA_LEASE = `
local v = redis.call('GET', KEYS[1])
if not v then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2]) return 1 end
if v == ARGV[1] then redis.call('PEXPIRE', KEYS[1], ARGV[2]) return 1 end
return 0
`;
const LUA_RELEASE = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0`;

export type RoomState = {
  round: number;
  word: string;
  phase: 'drawing' | 'between';
  deadlineMs: number;
  paused: boolean;
  pausedLeftMs: number;
  baseSeq: number;
};
export type PlayerInfo = { playerId: string; name: string; score: number; connected: boolean };
export type RoundEnd = { type: 'round_end'; round: number; word: string; reason: 'guessed' | 'timeout'; scores: { playerId: string; name: string; score: number; delta: number }[] };

type Script = (...args: (string | number)[]) => Promise<unknown>;
type Scripted = Redis & {
  joinRoom: Script;
  leaveRoom: Script;
  renewSeats: Script;
  addStroke: Script;
  clearCanvas: Script;
  chat: Script;
  endRound: Script;
  startRound: Script;
  snapshot: Script;
  pause: Script;
  resume: Script;
  lease: Script;
  release: Script;
};

export function createStore(opts: { redisUrl: string; keyPrefix: string; pod: string; staleMs: number; strokeCap: number }) {
  const P = opts.keyPrefix;
  const k = {
    state: (r: string) => `${P}room:${r}:state`,
    strokes: (r: string) => `${P}room:${r}:strokes`,
    seq: (r: string) => `${P}room:${r}:seq`,
    players: (r: string) => `${P}room:${r}:players`,
    conn: (r: string) => `${P}room:${r}:conn`,
    token: (r: string) => `${P}room:${r}:token`,
    cids: (r: string) => `${P}room:${r}:cids`,
    owner: (r: string) => `${P}room:${r}:owner`,
    pending: (r: string) => `${P}ai:pending:${r}`,
    channel: (r: string) => `${P}room:${r}`,
    active: `${P}rooms:active`,
    stream: `${P}ai:snapshots`,
    lastOk: `${P}ai:last_ok`,
  };
  const roomKeys = (r: string) => [k.state(r), k.strokes(r), k.seq(r), k.players(r), k.conn(r), k.token(r), k.cids(r)];
  const origin = JSON.stringify(`game-server/${opts.pod}`);
  const cmd = new Redis(opts.redisUrl, { ...FAIL_FAST, connectionName: `${opts.pod}:cmd` }) as Scripted;
  // The subscriber keeps ioredis' default resubscribe-on-reconnect; messages published while
  // it was disconnected are lost, so the caller asks its clients to reconnect (replay).
  const sub = new Redis(opts.redisUrl, { lazyConnect: true, connectionName: `${opts.pod}:sub` });
  const scripts: Record<string, [string, number]> = {
    joinRoom: [LUA_JOIN, 8],
    leaveRoom: [LUA_LEAVE, 2],
    renewSeats: [LUA_RENEW, 3],
    addStroke: [LUA_STROKE, 7],
    clearCanvas: [LUA_CLEAR, 7],
    chat: [LUA_CHAT, 2],
    endRound: [LUA_END, 4],
    startRound: [LUA_START, 4],
    snapshot: [LUA_SNAPSHOT, 5],
    pause: [LUA_PAUSE, 1],
    resume: [LUA_RESUME, 2],
    lease: [LUA_LEASE, 1],
    release: [LUA_RELEASE, 1],
  };
  for (const [name, [lua, numberOfKeys]] of Object.entries(scripts)) cmd.defineCommand(name, { lua, numberOfKeys });

  const channelPrefix = `${P}room:`;

  return {
    cmd,
    sub,
    keys: k,
    roomOfChannel: (ch: string) => (ch.startsWith(channelPrefix) ? ch.slice(channelPrefix.length) : null),
    async connect() {
      if (cmd.status === 'wait' || cmd.status === 'end') await cmd.connect();
      if (sub.status === 'wait' || sub.status === 'end') await sub.connect();
      try {
        await cmd.xgroup('CREATE', k.stream, 'ai-workers', '$', 'MKSTREAM');
      } catch (e) {
        if (!String((e as Error).message).includes('BUSYGROUP')) throw e;
      }
    },
    async ping() {
      return (await cmd.ping()) === 'PONG' && sub.status === 'ready';
    },
    async join(room: string, playerId: string, name: string, token: string, now: number, newWord: string, roundMs: number): Promise<'ok' | 'full'> {
      return (await cmd.joinRoom(k.state(room), k.players(room), k.conn(room), k.seq(room), k.active, k.strokes(room), k.cids(room), k.token(room), playerId, name, now, opts.staleMs, MAX_PLAYERS, newWord, roundMs, ROOM_TTL_S, room, token)) as 'ok' | 'full';
    },
    async leave(room: string, playerId: string, token: string): Promise<boolean> {
      return Number(await cmd.leaveRoom(k.conn(room), k.token(room), playerId, token)) === 1;
    },
    // Everything a `state` message needs, read in one transaction. Strokes stay raw JSON
    // strings (never re-encoded).
    async snapshotForJoin(room: string) {
      const res = (await cmd.multi().hgetall(k.state(room)).get(k.seq(room)).lrange(k.strokes(room), 0, -1).exec()) ?? [];
      const [st, seq, strokes] = res.map(([err, v]) => {
        if (err) throw err;
        return v;
      }) as [Record<string, string>, string | null, string[]];
      return { state: parseState(st), seq: Number(seq ?? 0), strokes };
    },
    // Connected players, then up to 8 disconnected ones with points (best first): bounded.
    async players(room: string, now: number): Promise<PlayerInfo[]> {
      const [all, conn] = await Promise.all([cmd.hgetall(k.players(room)), cmd.zrangebyscore(k.conn(room), now - opts.staleMs, '+inf')]);
      const on = new Set(conn);
      const list = Object.entries(all).map(([playerId, v]) => {
        const p = JSON.parse(v) as { name: string; score: number };
        return { playerId, name: p.name, score: p.score, connected: on.has(playerId) };
      });
      const offline = list.filter((p) => !p.connected && p.score > 0).sort((a, b) => b.score - a.score).slice(0, MAX_LISTED_OFFLINE);
      return [...list.filter((p) => p.connected), ...offline];
    },
    // Presence every 2 s for one room: renews the seats of connections still heard from (only
    // their own seats) and keeps every key of the room alive. Returns the tokens of connections
    // whose seat a newer connection of the same player took, and of those that lost it.
    async renew(room: string, conns: { playerId: string; token: string; lastHeard: number; name: string }[], now: number) {
      const args: (string | number)[] = [now, opts.staleMs, MAX_PLAYERS];
      for (const c of conns) args.push(c.playerId, c.token, c.lastHeard, c.name);
      const out = (await cmd.renewSeats(k.conn(room), k.token(room), k.players(room), ...args)) as string[];
      const m = cmd.multi();
      for (const key of roomKeys(room)) m.expire(key, ROOM_TTL_S);
      m.zadd(k.active, now, room);
      await m.exec();
      return {
        replaced: new Set(out.filter((s) => s.startsWith('r:')).map((s) => s.slice(2))),
        lost: new Set(out.filter((s) => s.startsWith('l:')).map((s) => s.slice(2))),
        relisted: out.some((s) => s.startsWith('n:')),
      };
    },
    // > 0: seq; 0: duplicate cid (dropped, D5); -1: stroke cap reached (D10); -2: no such room;
    // -3: the seat is gone; -4: a newer connection of the player holds it
    async addStroke(room: string, playerId: string, token: string, cid: string, rest: string, now: number): Promise<number> {
      return Number(await cmd.addStroke(k.seq(room), k.strokes(room), k.cids(room), k.active, k.state(room), k.token(room), k.conn(room), cid, rest, opts.strokeCap, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token));
    },
    async clear(room: string, playerId: string, token: string, cid: string, rest: string, now: number): Promise<number> {
      return Number(await cmd.clearCanvas(k.seq(room), k.strokes(room), k.cids(room), k.active, k.state(room), k.token(room), k.conn(room), cid, rest, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token));
    },
    // 1: published; -3 / -4 as for addStroke
    async chat(room: string, playerId: string, token: string, msg: object): Promise<number> {
      return Number(await cmd.chat(k.token(room), k.conn(room), playerId, token, k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`));
    },
    async publish(room: string, msg: object) {
      await cmd.publish(k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`);
    },
    async timer(room: string): Promise<{ round: number; phase: string; deadlineMs: number; word: string; baseSeq: number; paused: boolean; pausedLeftMs: number } | null> {
      const [round, phase, deadlineMs, word, baseSeq, paused, pausedLeftMs] = await cmd.hmget(k.state(room), 'round', 'phase', 'deadlineMs', 'word', 'baseSeq', 'paused', 'pausedLeftMs');
      if (round == null || phase == null || deadlineMs == null || word == null) return null;
      return { round: Number(round), phase, deadlineMs: Number(deadlineMs), word, baseSeq: Number(baseSeq ?? 0), paused: paused === '1', pausedLeftMs: Number(pausedLeftMs ?? 0) };
    },
    // P2-5a: 1 when this call paused / resumed the room (and published its ai_status)
    async pause(room: string, now: number, aliveAt: number, roundMs: number, breakMs: number): Promise<boolean> {
      return Number(await cmd.pause(k.state(room), now, k.channel(room), origin, aliveAt, roundMs, breakMs)) === 1;
    },
    async resume(room: string, now: number, minLeftMs: number): Promise<boolean> {
      return Number(await cmd.resume(k.state(room), k.pending(room), now, k.channel(room), origin, minLeftMs)) === 1;
    },
    // I2: the last worker heartbeat (epoch ms) and its remaining TTL; value null when the key
    // expired (no worker for 10 s) or is not a string (WRONGTYPE: treated as no heartbeat).
    async aiLastOk(): Promise<{ value: string | null; pttlMs: number | null }> {
      const res = (await cmd.multi().get(k.lastOk).pttl(k.lastOk).exec()) ?? [];
      const [get, ttl] = res;
      if (get?.[0]) {
        if (String(get[0].message).includes('WRONGTYPE')) return { value: null, pttlMs: null };
        throw get[0];
      }
      return { value: (get?.[1] as string | null) ?? null, pttlMs: ttl && !ttl[0] ? Number(ttl[1]) : null };
    },
    // Returns the round_end message (already published) and the round's start time, or null.
    // guessSeq: the canvas seq the guess saw (not used for a timeout).
    // holding: the owner holds timeouts (AI circuit undecided); a late guess then waits too.
    async endRound(room: string, round: number, reason: 'guessed' | 'timeout', now: number, breakMs: number, guessSeq = 0, holding = false) {
      const r = (await cmd.endRound(k.state(room), k.players(room), k.conn(room), k.seq(room), round, now, reason, breakMs, opts.staleMs, k.channel(room), origin, ROOM_TTL_S, guessSeq, holding ? '1' : '0')) as [string, string] | null;
      return r ? { msg: JSON.parse(r[0]) as RoundEnd, startedAt: Number(r[1]) } : null;
    },
    async startRound(room: string, endedRound: number, word: string, now: number, roundMs: number) {
      return (await cmd.startRound(k.state(room), k.seq(room), k.strokes(room), k.cids(room), endedRound, word, now, roundMs, k.channel(room), origin, ROOM_TTL_S)) as number | null;
    },
    async enqueueSnapshot(room: string, now: number): Promise<boolean> {
      return Number(await cmd.snapshot(k.state(room), k.seq(room), k.strokes(room), k.pending(room), k.stream, room, now)) === 1;
    },
    async lease(room: string): Promise<boolean> {
      return Number(await cmd.lease(k.owner(room), opts.pod, LEASE_MS)) === 1;
    },
    async release(room: string) {
      await cmd.release(k.owner(room), opts.pod);
    },
    // I5: rooms with activity in the last 60 s; also forgets rooms idle for longer than the TTL.
    async activeRooms(now: number): Promise<number> {
      return cmd.zcount(k.active, now - 60_000, '+inf');
    },
    async pruneActive(now: number) {
      await cmd.zremrangebyscore(k.active, '-inf', now - ROOM_TTL_S * 1000);
    },
    async quit() {
      await Promise.allSettled([cmd.quit(), sub.quit()]);
      cmd.disconnect();
      sub.disconnect();
    },
  };
}
export type Store = ReturnType<typeof createStore>;

function parseState(h: Record<string, string>): RoomState | null {
  if (!h.round || !h.phase || !h.word || !h.deadlineMs) return null;
  return {
    round: Number(h.round),
    word: h.word,
    phase: h.phase === 'between' ? 'between' : 'drawing',
    deadlineMs: Number(h.deadlineMs),
    paused: h.paused === '1',
    pausedLeftMs: Number(h.pausedLeftMs ?? 0),
    baseSeq: Number(h.baseSeq ?? 0),
  };
}
