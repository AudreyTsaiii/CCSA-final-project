// Room state in Redis (I2, design §3). Every change that must stay consistent is one Lua
// script: seq INCR + list append + PUBLISH happen together, so the list order, the channel
// order and seq agree; round transitions compare-and-set on (round, phase), so it does not
// matter which pod runs them (the owner lease only avoids duplicate work).
//
// Keys (all under keyPrefix, which is empty outside tests; R3):
//   room:{id}:state      hash  round word phase deadlineMs paused pausedLeftMs startedAt matchRound
//                              scoreA scoreB, and per team t (a, b): base_t (seq of the canvas'
//                              round start / last clear), chg_t (seq of its last stroke or clear),
//                              pts_t (points on the canvas now)
//   room:{id}:strokes:t  list  one JSON per stroke on team t's canvas (strokeRecord, I2)
//   room:{id}:seq        counter, never reset while the room exists (strokes, clears)
//   room:{id}:players    hash  playerId -> {"name","team","ready","since"} (team '' = watching;
//                              since = first join, kept on reconnect: the host is the connected
//                              player who joined first). A player's score is its team's points.
//   room:{id}:conn       zset  playerId -> last seen ms (lane A only: who is connected)
//   room:{id}:token      hash  playerId -> token of the connection that holds the seat (lane A only)
//   room:{id}:cids       set   cids seen this round (D5)
//   room:{id}:owner      string PX 3000, the pod driving the timer
//   rooms:active         zset  room -> last activity ms (I5)
//   ai:pending:{id}:{t}, ai:snapshots, ai:last_ok (I2; ai:last_ok is only read)
// All room keys expire after 2 h without activity; a room with connected players is kept
// alive by the presence refresh (every 2 s), even when nobody draws.
// Team mode (proto 2 as revised by C on PR #2); the pure rules are in room.ts (and
// test/rules.ts), the Lua scripts below follow the same tables.
import { Redis, type RedisOptions } from 'ioredis';
import { MATCH_ROUNDS, MAX_PER_TEAM, MAX_PLAYERS, type Team } from './room.ts';

export const ROOM_TTL_S = 2 * 60 * 60; // design §3: 2 h, refreshed on activity
const LEASE_MS = 3000;

// Fail fast instead of queueing or resending across a reconnect (lesson from tools/fake-ai):
// a command in flight when the connection drops is rejected, every reply has a deadline.
export const FAIL_FAST: RedisOptions = { lazyConnect: true, maxRetriesPerRequest: 0, enableOfflineQueue: false, autoResendUnfulfilledCommands: false, commandTimeout: 3000 };

// Refresh the TTL of every key of a room (Lua helper, KEYS of the room passed as ARGV list).
const EXPIRE_ALL = `
local function expire_room(keys, ttl)
  for _, key in ipairs(keys) do redis.call('EXPIRE', key, ttl) end
end
`;

// Shared helpers. k = table of key names (state players conn ...).
const COMMON = `
local TEAMS = {'a', 'b'}
local function publish(channel, origin, msg)
  redis.call('PUBLISH', channel, '{"origin":' .. origin .. ',"msg":' .. msg .. '}')
end
local function is_team(t) return t == 'a' or t == 'b' end
local function team_json(t)
  if is_team(t) then return '"' .. t .. '"' end
  return 'null'
end
-- The I1 player list and the host, as JSON text (an empty Lua table would encode as {}).
-- Listed: connected players, oldest join first. score = the team's points during a match.
-- connected players (at most 8) with their records: never a scan of the whole players hash,
-- which keeps every player who ever joined the room
local function connected_records(k, now, staleMs)
  local list = {}
  for _, id in ipairs(redis.call('ZRANGEBYSCORE', k.conn, now - staleMs, '+inf')) do
    local p = redis.call('HGET', k.players, id)
    if p then table.insert(list, {id = id, p = cjson.decode(p)}) end
  end
  return list
end
local function players_json(k, now, staleMs)
  local st = redis.call('HMGET', k.state, 'phase', 'scoreA', 'scoreB')
  local playing = st[1] == 'drawing' or st[1] == 'between'
  local points = {a = tonumber(st[2] or '0') or 0, b = tonumber(st[3] or '0') or 0}
  local list = connected_records(k, now, staleMs)
  table.sort(list, function(x, y)
    local sx, sy = tonumber(x.p.since) or 0, tonumber(y.p.since) or 0
    if sx ~= sy then return sx < sy end
    return x.id < y.id
  end)
  local parts, host = {}, 'null'
  for i, e in ipairs(list) do
    if i == 1 then host = cjson.encode(e.id) end
    local score = 0
    if playing and is_team(e.p.team) then score = points[e.p.team] end
    local ready = 'false'
    if e.p.ready == true then ready = 'true' end
    table.insert(parts, '{"playerId":' .. cjson.encode(e.id) .. ',"name":' .. cjson.encode(e.p.name) .. ',"team":' .. team_json(e.p.team)
      .. ',"score":' .. score .. ',"ready":' .. ready .. ',"connected":true}')
  end
  return '[' .. table.concat(parts, ',') .. ']', host
end
local function publish_players(k, now, staleMs, channel, origin)
  local list, host = players_json(k, now, staleMs)
  publish(channel, origin, '{"type":"players","players":' .. list .. ',"hostId":' .. host .. '}')
end
`;

// Start a round (round r): word, match round (a new match after the last one, scores back to 0),
// both canvases empty. frozen: the AI is down, so the round starts paused. Publishes round_start.
// k: state seq cids strokes_a strokes_b.
const NEW_ROUND = `
local function new_round(k, r, word, now, roundMs, aiDelayMs, frozen, matchRounds, channel, origin)
  local seq = redis.call('GET', k.seq) or '0'
  redis.call('DEL', k.strokes_a, k.strokes_b, k.cids)
  local st = redis.call('HMGET', k.state, 'matchRound', 'scoreA', 'scoreB')
  local mr, sa, sb = tonumber(st[1] or '0'), tonumber(st[2] or '0'), tonumber(st[3] or '0')
  if mr >= matchRounds or mr == 0 then mr, sa, sb = 1, 0, 0 else mr = mr + 1 end
  local paused, pausedLeft = 0, 0
  if frozen then paused, pausedLeft = 1, roundMs end
  redis.call('HSET', k.state, 'round', r, 'word', word, 'phase', 'drawing', 'deadlineMs', now + roundMs,
    'paused', paused, 'pausedLeftMs', pausedLeft, 'startedAt', now, 'matchRound', mr, 'scoreA', sa, 'scoreB', sb)
  for _, t in ipairs(TEAMS) do
    redis.call('HSET', k.state, 'base_' .. t, seq, 'chg_' .. t, seq, 'pts_' .. t, 0)
  end
  publish(channel, origin, '{"type":"round_start","round":' .. r .. ',"matchRound":' .. mr .. ',"matchRounds":' .. matchRounds
    .. ',"word":' .. cjson.encode(word) .. ',"durationMs":' .. roundMs .. ',"aiDelayMs":' .. aiDelayMs .. '}')
end
`;

// Join (T1 in room.ts pickTeam): the player's known team if it has room, else the smaller team
// (a on a tie); 8 per room and 4 per team connected, else 'full'. A new room starts round 1. An
// empty room whose time ran out starts a fresh round (not while frozen for the AI). (Stage 2
// replaces the automatic start with the lobby.) Returns {'ok', team} or {'full'}.
// KEYS state players conn seq active strokes_a strokes_b cids token ; ARGV playerId name now
// staleMs maxPlayers word1 word2 roundMs ttl room token aiDelayMs frozen matchRounds maxPerTeam channel origin
const LUA_JOIN = `${EXPIRE_ALL}${COMMON}${NEW_ROUND}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], seq = KEYS[4], strokes_a = KEYS[6], strokes_b = KEYS[7], cids = KEYS[8]}
local id, now, staleMs = ARGV[1], tonumber(ARGV[3]), tonumber(ARGV[4])
local roundMs, aiDelayMs, frozen, matchRounds, perTeam = tonumber(ARGV[8]), tonumber(ARGV[12]), ARGV[13] == '1', tonumber(ARGV[14]), tonumber(ARGV[15])
local channel, origin = ARGV[16], ARGV[17]
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - staleMs)
local present = redis.call('ZSCORE', KEYS[3], id)
local known, since = nil, now
local p = redis.call('HGET', KEYS[2], id)
if p then
  local d = cjson.decode(p)
  if is_team(d.team) then known = d.team end
  since = tonumber(d.since) or now
end
local others, total = {a = 0, b = 0}, 0
for _, other in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do
  if other ~= id then
    total = total + 1
    local q = redis.call('HGET', KEYS[2], other)
    if q then
      local t = cjson.decode(q).team
      if others[t] then others[t] = others[t] + 1 end
    end
  end
end
if total >= tonumber(ARGV[5]) then return {'full'} end
local team = nil
if known and others[known] < perTeam then team = known
elseif others.a >= perTeam and others.b >= perTeam then team = nil
elseif others.a >= perTeam then team = 'b'
elseif others.b >= perTeam then team = 'a'
elseif others.b < others.a then team = 'b'
else team = 'a' end
if not team then return {'full'} end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('SETNX', KEYS[4], 0)
  new_round(k, 1, ARGV[6], now, roundMs, aiDelayMs, frozen, matchRounds, channel, origin)
elseif total == 0 and not present and redis.call('HGET', KEYS[1], 'paused') ~= '1'
  and tonumber(redis.call('HGET', KEYS[1], 'deadlineMs') or '0') < now then
  -- nobody drove the timer while the room was empty: a fresh round
  local r = tonumber(redis.call('HGET', KEYS[1], 'round') or '0') + 1
  local word = ARGV[6]
  if word == redis.call('HGET', KEYS[1], 'word') then word = ARGV[7] end
  new_round(k, r, word, now, roundMs, aiDelayMs, frozen, matchRounds, channel, origin)
end
redis.call('ZADD', KEYS[3], now, id)
redis.call('HSET', KEYS[9], id, ARGV[11])
redis.call('HSET', KEYS[2], id, cjson.encode({name = ARGV[2], team = team, ready = false, since = since}))
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[6], KEYS[7], KEYS[8], KEYS[9]}, ARGV[9])
redis.call('ZADD', KEYS[5], now, ARGV[10])
return {'ok', team}
`;

// Presence refresh for one room (every 2 s). A connection keeps its seat only while its
// token still holds it, and a seat that expired is taken again only if one is free; the score
// is the time the client was last heard. KEYS conn token players ; ARGV now staleMs maxPlayers
// maxPerTeam, then (playerId, token, lastHeardMs) triples. Returns 'r:<token>' for a connection whose
// seat a newer connection of the same player took (replaced), 'l:<token>' for one whose seat
// is gone (no token or no player record: freed elsewhere or data lost) or expired while the
// room or its team filled up (lost), and 'n:<playerId>' for a player back after its seat expired
// (the caller then publishes 'players'). (Stage 2 adds the roster rules.)
const LUA_RENEW = `
local now = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
local function team_full(team)
  local n = 0
  for _, other in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
    local q = redis.call('HGET', KEYS[3], other)
    if q and cjson.decode(q).team == team then n = n + 1 end
  end
  return n >= tonumber(ARGV[4])
end
local out = {}
for i = 5, #ARGV, 3 do
  local id, tok, heard = ARGV[i], ARGV[i + 1], ARGV[i + 2]
  local cur = redis.call('HGET', KEYS[2], id)
  local rec = redis.call('HGET', KEYS[3], id)
  if not cur or not rec then
    table.insert(out, 'l:' .. tok)
  elseif cur ~= tok then
    table.insert(out, 'r:' .. tok)
  elseif not redis.call('ZSCORE', KEYS[1], id) then
    if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) or team_full(cjson.decode(rec).team) then
      table.insert(out, 'l:' .. tok) -- its seat expired and the room (8) or its team (4) filled up meanwhile
    else
      redis.call('ZADD', KEYS[1], heard, id)
      table.insert(out, 'n:' .. id) -- back after its seat expired (shown offline meanwhile)
    end
  else
    redis.call('ZADD', KEYS[1], heard, id)
  end
end
return out
`;

// Leave: only the connection that still holds the seat frees it. KEYS conn token ; ARGV playerId token
const LUA_LEAVE = `
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
return 1
`;

// The player list (and host) for a state reply, or published as a players message (ARGV[4] = '1').
// KEYS state players conn ; ARGV now staleMs channel publish origin
const LUA_PLAYERS = `${COMMON}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3]}
local list, host = players_json(k, tonumber(ARGV[1]), tonumber(ARGV[2]))
local msg = '{"type":"players","players":' .. list .. ',"hostId":' .. host .. '}'
if ARGV[4] == '1' then publish(ARGV[3], ARGV[5], msg) end
return msg
`;

// Only the connection that holds the seat may draw or chat: 0 when it does, -3 when the seat is
// gone (no token: freed elsewhere; the client is told to join again), -4 when a newer
// connection of the same player holds it (closed with 4001, like LUA_RENEW's 'r:').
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
-- the sender's team from Redis (never a pod's copy), or nil for a watcher
local function team_of(players, id)
  local p = redis.call('HGET', players, id)
  if not p then return nil end
  local t = cjson.decode(p).team
  if t == 'a' or t == 'b' then return t end
  return nil
end
`;

// A stroke on the sender's team's canvas. KEYS seq strokes_a strokes_b cids active state token conn
// players ; ARGV cid rest strokeCap channel origin ttl now room playerId token points pointsCap.
// rest = the stroke JSON after its opening brace, starting with "cid": and ending with }; the
// script puts seq and team in front. Order of checks: seat, duplicate cid (dropped, also after
// the round), drawing phase and a team (-5), strokes on the canvas (D10, -1; a clear empties it),
// points on the canvas (-6, PR #1 Q12).
const LUA_STROKE = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[6]) == 0 then return -2 end
local held = seat(KEYS[7], KEYS[8], ARGV[9], ARGV[10])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[4], ARGV[1]) == 1 then return 0 end
local team = team_of(KEYS[9], ARGV[9])
if not team or redis.call('HGET', KEYS[6], 'phase') ~= 'drawing' then return -5 end
local list = KEYS[2]
if team == 'b' then list = KEYS[3] end
if redis.call('LLEN', list) >= tonumber(ARGV[3]) then return -1 end
local n = tonumber(ARGV[11])
if tonumber(redis.call('HGET', KEYS[6], 'pts_' .. team) or '0') + n > tonumber(ARGV[12]) then return -6 end
local seq = redis.call('INCR', KEYS[1])
local head = '"seq":' .. seq .. ',"team":"' .. team .. '",'
redis.call('RPUSH', list, '{' .. head .. ARGV[2])
redis.call('SADD', KEYS[4], ARGV[1])
redis.call('HSET', KEYS[6], 'chg_' .. team, seq)
redis.call('HINCRBY', KEYS[6], 'pts_' .. team, n)
expire_room({KEYS[1], list, KEYS[4], KEYS[6]}, ARGV[6])
redis.call('ZADD', KEYS[5], ARGV[7], ARGV[8])
redis.call('PUBLISH', ARGV[4], '{"origin":' .. ARGV[5] .. ',"msg":{"type":"stroke",' .. head .. ARGV[2] .. '}')
return seq
`;

// Clears the sender's team's canvas. KEYS as LUA_STROKE ; ARGV cid rest channel origin ttl now room
// playerId token. Same checks as a stroke (seat, duplicate, drawing phase and a team).
const LUA_CLEAR = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[6]) == 0 then return -2 end
local held = seat(KEYS[7], KEYS[8], ARGV[8], ARGV[9])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[4], ARGV[1]) == 1 then return 0 end
local team = team_of(KEYS[9], ARGV[8])
if not team or redis.call('HGET', KEYS[6], 'phase') ~= 'drawing' then return -5 end
local list = KEYS[2]
if team == 'b' then list = KEYS[3] end
local seq = redis.call('INCR', KEYS[1])
redis.call('DEL', list)
redis.call('SADD', KEYS[4], ARGV[1])
redis.call('HSET', KEYS[6], 'base_' .. team, seq, 'chg_' .. team, seq, 'pts_' .. team, 0)
expire_room({KEYS[1], KEYS[4], KEYS[6]}, ARGV[5])
redis.call('ZADD', KEYS[5], ARGV[6], ARGV[7])
redis.call('PUBLISH', ARGV[3], '{"origin":' .. ARGV[4] .. ',"msg":{"type":"clear","seq":' .. seq .. ',"team":"' .. team .. '",' .. ARGV[2] .. '}')
return seq
`;

// KEYS token conn ; ARGV playerId token channel envelope. Publishes a chat line of a seated player.
const LUA_CHAT = `${SEAT}
local held = seat(KEYS[1], KEYS[2], ARGV[1], ARGV[2])
if held ~= 0 then return held end
redis.call('PUBLISH', ARGV[3], ARGV[4])
return 1
`;

// End a drawing round on timeout (stage 1: nobody wins yet; judging is stage 3). Publishes
// round_end {winner null, teamScores, scores}, then players, and after the match's last round
// match_end. KEYS state players conn ; ARGV round now breakMs staleMs channel origin ttl matchRounds.
// Returns {round_end JSON, startedAt}, or false when the round is not (any more) this round in
// the drawing phase, before the deadline, or while paused. While paused (P2-5a) the break that
// follows stays paused too.
const LUA_END = `${EXPIRE_ALL}${COMMON}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3]}
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'deadlineMs', 'word', 'startedAt', 'paused', 'matchRound', 'scoreA', 'scoreB')
if st[1] ~= ARGV[1] or st[2] ~= 'drawing' then return false end
local now = tonumber(ARGV[2])
if st[6] == '1' or tonumber(st[3]) > now then return false end
local staleMs = tonumber(ARGV[4])
local points = {a = tonumber(st[8] or '0'), b = tonumber(st[9] or '0')}
local parts = {}
for _, e in ipairs(connected_records(k, now, staleMs)) do
  if is_team(e.p.team) then
    table.insert(parts, '{"playerId":' .. cjson.encode(e.id) .. ',"name":' .. cjson.encode(e.p.name) .. ',"score":' .. points[e.p.team] .. ',"delta":0}')
  end
end
redis.call('HSET', KEYS[1], 'phase', 'between', 'deadlineMs', now + tonumber(ARGV[3]))
expire_room({KEYS[1], KEYS[2], KEYS[3]}, ARGV[7])
local msg = '{"type":"round_end","round":' .. st[1] .. ',"word":' .. cjson.encode(st[4]) .. ',"reason":"timeout","winner":null,"teamScores":{"a":'
  .. points.a .. ',"b":' .. points.b .. '},"scores":[' .. table.concat(parts, ',') .. ']}'
publish(ARGV[5], ARGV[6], msg)
publish_players(k, now, staleMs, ARGV[5], ARGV[6])
if tonumber(st[7] or '0') >= tonumber(ARGV[8]) then
  local w = 'null'
  if points.a > points.b then w = '"a"' elseif points.b > points.a then w = '"b"' end
  publish(ARGV[5], ARGV[6], '{"type":"match_end","winner":' .. w .. ',"teamScores":{"a":' .. points.a .. ',"b":' .. points.b .. '}}')
end
return {msg, st[5] or '0'}
`;

// Start the next round after the break. frozen = the AI is down, so the round starts paused.
// KEYS state seq cids strokes_a strokes_b ; ARGV round(ended) word1 word2 now roundMs aiDelayMs frozen
// matchRounds channel origin ttl
const LUA_START = `${EXPIRE_ALL}${COMMON}${NEW_ROUND}
local k = {state = KEYS[1], seq = KEYS[2], cids = KEYS[3], strokes_a = KEYS[4], strokes_b = KEYS[5]}
local now = tonumber(ARGV[4])
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'paused', 'deadlineMs', 'word')
if st[1] ~= ARGV[1] or st[2] ~= 'between' or st[3] == '1' then return false end
if tonumber(st[4] or '0') > now then return false end -- the break is not over
local word = ARGV[2]
if word == st[5] then word = ARGV[3] end
local r = tonumber(ARGV[1]) + 1
new_round(k, r, word, now, tonumber(ARGV[5]), tonumber(ARGV[6]), ARGV[7] == '1', tonumber(ARGV[8]), ARGV[9], ARGV[10])
expire_room({KEYS[1], KEYS[2], KEYS[4], KEYS[5]}, ARGV[11])
return r
`;

// P2-5a: the room owner pauses the room's timer while the AI circuit is open and resumes it
// when it closes. The flag in the state hash makes each change happen once (whichever pod
// owns the room), and the ai_status is published in the same script. Both phases pause: the
// break does not lead into a new round while the AI is down.
// The time frozen is counted from when the AI was last known alive (aliveAt), not from now:
// the seconds the circuit needed to notice the outage are given back (capped at the phase's
// length), so players do not lose rounds to it.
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
// KEYS state pending_a pending_b ; ARGV now channel origin minLeftMs. Returns 1 when it resumed the room.
// A resumed drawing round gets at least minLeftMs, and the snapshots left by the outage are dropped.
const LUA_RESUME = `
local st = redis.call('HMGET', KEYS[1], 'paused', 'pausedLeftMs', 'phase')
if st[1] ~= '1' then return 0 end
local left = tonumber(st[2] or '0')
if st[3] == 'drawing' then
  left = math.max(left, tonumber(ARGV[4]))
  redis.call('DEL', KEYS[2], KEYS[3])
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

export type Phase = 'waiting' | 'drawing' | 'between';
export type RoomState = {
  round: number;
  word: string | null; // null in the lobby
  phase: Phase;
  deadlineMs: number;
  paused: boolean;
  pausedLeftMs: number;
  matchRound: number;
  teamScores: Record<Team, number>;
  base: Record<Team, number>;
  chg: Record<Team, number>;
};
export type PlayerInfo = { playerId: string; name: string; team: Team | null; score: number; ready: boolean; connected: boolean };
export type PlayerList = { players: PlayerInfo[]; hostId: string | null };
export type RoundEnd = {
  type: 'round_end';
  round: number;
  word: string;
  reason: 'guessed' | 'timeout';
  winner: Team | null;
  teamScores: Record<Team, number>;
  scores: { playerId: string; name: string; score: number; delta: number }[];
};

type Script = (...args: (string | number)[]) => Promise<unknown>;
type Scripted = Redis & {
  joinRoom: Script;
  leaveRoom: Script;
  renewSeats: Script;
  playerList: Script;
  addStroke: Script;
  clearCanvas: Script;
  chat: Script;
  endRound: Script;
  startRound: Script;
  pause: Script;
  resume: Script;
  lease: Script;
  release: Script;
};

export function createStore(opts: { redisUrl: string; keyPrefix: string; pod: string; staleMs: number; strokeCap: number; pointsCap: number; aiDelayMs: number }) {
  const P = opts.keyPrefix;
  const k = {
    state: (r: string) => `${P}room:${r}:state`,
    strokes: (r: string, t: Team) => `${P}room:${r}:strokes:${t}`,
    seq: (r: string) => `${P}room:${r}:seq`,
    players: (r: string) => `${P}room:${r}:players`,
    conn: (r: string) => `${P}room:${r}:conn`,
    token: (r: string) => `${P}room:${r}:token`,
    cids: (r: string) => `${P}room:${r}:cids`,
    owner: (r: string) => `${P}room:${r}:owner`,
    pending: (r: string, t: Team) => `${P}ai:pending:${r}:${t}`,
    channel: (r: string) => `${P}room:${r}`,
    active: `${P}rooms:active`,
    stream: `${P}ai:snapshots`,
    lastOk: `${P}ai:last_ok`,
  };
  const roomKeys = (r: string) => [k.state(r), k.strokes(r, 'a'), k.strokes(r, 'b'), k.seq(r), k.players(r), k.conn(r), k.token(r), k.cids(r)];
  const origin = JSON.stringify(`game-server/${opts.pod}`);
  const cmd = new Redis(opts.redisUrl, { ...FAIL_FAST, connectionName: `${opts.pod}:cmd` }) as Scripted;
  // The subscriber keeps ioredis' default resubscribe-on-reconnect; messages published while
  // it was disconnected are lost, so the caller asks its clients to reconnect (replay).
  const sub = new Redis(opts.redisUrl, { lazyConnect: true, connectionName: `${opts.pod}:sub` });
  const scripts: Record<string, [string, number]> = {
    joinRoom: [LUA_JOIN, 9],
    leaveRoom: [LUA_LEAVE, 2],
    renewSeats: [LUA_RENEW, 3],
    playerList: [LUA_PLAYERS, 3],
    addStroke: [LUA_STROKE, 9],
    clearCanvas: [LUA_CLEAR, 9],
    chat: [LUA_CHAT, 2],
    endRound: [LUA_END, 3],
    startRound: [LUA_START, 5],
    pause: [LUA_PAUSE, 1],
    resume: [LUA_RESUME, 3],
    lease: [LUA_LEASE, 1],
    release: [LUA_RELEASE, 1],
  };
  for (const [name, [lua, numberOfKeys]] of Object.entries(scripts)) cmd.defineCommand(name, { lua, numberOfKeys });

  const channelPrefix = `${P}room:`;
  const canvasKeys = (room: string) => [k.seq(room), k.strokes(room, 'a'), k.strokes(room, 'b'), k.cids(room), k.active, k.state(room), k.token(room), k.conn(room), k.players(room)];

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
    // Takes the seat and the team (T1). words: two candidates (Lua takes one that is not the
    // current word). frozen: the AI is down (a round started here starts paused).
    async join(room: string, playerId: string, name: string, token: string, now: number, words: [string, string], roundMs: number, frozen: boolean): Promise<{ result: 'ok'; team: Team } | { result: 'full' }> {
      const r = (await cmd.joinRoom(k.state(room), k.players(room), k.conn(room), k.seq(room), k.active, k.strokes(room, 'a'), k.strokes(room, 'b'), k.cids(room), k.token(room),
        playerId, name, now, opts.staleMs, MAX_PLAYERS, words[0], words[1], roundMs, ROOM_TTL_S, room, token, opts.aiDelayMs, frozen ? '1' : '0', MATCH_ROUNDS, MAX_PER_TEAM, k.channel(room), origin)) as string[];
      return r[0] === 'ok' ? { result: 'ok', team: r[1] as Team } : { result: 'full' };
    },
    async leave(room: string, playerId: string, token: string): Promise<boolean> {
      return Number(await cmd.leaveRoom(k.conn(room), k.token(room), playerId, token)) === 1;
    },
    // Everything a `state` message needs for a player of `team` (null: a watcher, no canvas),
    // read in one transaction: only that team's canvas. Strokes stay raw JSON strings.
    async snapshotForJoin(room: string, team: Team | null) {
      const m = cmd.multi().hgetall(k.state(room)).get(k.seq(room));
      if (team) m.lrange(k.strokes(room, team), 0, -1);
      const res = (await m.exec()) ?? [];
      const [st, seq, strokes] = res.map(([err, v]) => {
        if (err) throw err;
        return v;
      }) as [Record<string, string>, string | null, string[] | undefined];
      return { state: parseState(st), seq: Number(seq ?? 0), strokes: strokes ?? [] };
    },
    async state(room: string): Promise<RoomState | null> {
      return parseState(await cmd.hgetall(k.state(room)));
    },
    // The connected players (oldest join first) and the host.
    async players(room: string, now: number): Promise<PlayerList> {
      const msg = JSON.parse((await cmd.playerList(k.state(room), k.players(room), k.conn(room), now, opts.staleMs, k.channel(room), '0', origin)) as string) as PlayerList;
      return { players: msg.players, hostId: msg.hostId };
    },
    // Builds and publishes the players message in one script (never an older list after a newer one).
    async publishPlayers(room: string, now: number) {
      await cmd.playerList(k.state(room), k.players(room), k.conn(room), now, opts.staleMs, k.channel(room), '1', origin);
    },
    // Presence every 2 s for one room: renews the seats of connections still heard from (only
    // their own seats) and keeps every key of the room alive. Returns the tokens of connections
    // whose seat a newer connection of the same player took, and of those that lost it.
    async renew(room: string, conns: { playerId: string; token: string; lastHeard: number }[], now: number) {
      const args: (string | number)[] = [now, opts.staleMs, MAX_PLAYERS, MAX_PER_TEAM];
      for (const c of conns) args.push(c.playerId, c.token, c.lastHeard);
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
    // -3: the seat is gone; -4: a newer connection of the player holds it; -5: not drawing (no
    // round running, or a watcher); -6: points cap reached. The canvas is the sender's team's, read in Redis.
    async addStroke(room: string, playerId: string, token: string, cid: string, rest: string, points: number, now: number): Promise<number> {
      return Number(await cmd.addStroke(...canvasKeys(room), cid, rest, opts.strokeCap, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token, points, opts.pointsCap));
    },
    async clear(room: string, playerId: string, token: string, cid: string, rest: string, now: number): Promise<number> {
      return Number(await cmd.clearCanvas(...canvasKeys(room), cid, rest, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token));
    },
    // 1: published; -3 / -4 as for addStroke
    async chat(room: string, playerId: string, token: string, msg: object): Promise<number> {
      return Number(await cmd.chat(k.token(room), k.conn(room), playerId, token, k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`));
    },
    async publish(room: string, msg: object) {
      await cmd.publish(k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`);
    },
    async timer(room: string): Promise<{ round: number; phase: Phase; deadlineMs: number; word: string | null; paused: boolean; pausedLeftMs: number } | null> {
      const [round, phase, deadlineMs, word, paused, pausedLeftMs] = await cmd.hmget(k.state(room), 'round', 'phase', 'deadlineMs', 'word', 'paused', 'pausedLeftMs');
      if (round == null || phase == null) return null;
      return { round: Number(round), phase: toPhase(phase), deadlineMs: Number(deadlineMs ?? 0), word: word ?? null, paused: paused === '1', pausedLeftMs: Number(pausedLeftMs ?? 0) };
    },
    // P2-5a: 1 when this call paused / resumed the room (and published its ai_status)
    async pause(room: string, now: number, aliveAt: number, roundMs: number, breakMs: number): Promise<boolean> {
      return Number(await cmd.pause(k.state(room), now, k.channel(room), origin, aliveAt, roundMs, breakMs)) === 1;
    },
    async resume(room: string, now: number, minLeftMs: number): Promise<boolean> {
      return Number(await cmd.resume(k.state(room), k.pending(room, 'a'), k.pending(room, 'b'), now, k.channel(room), origin, minLeftMs)) === 1;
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
    // Timeout of a drawing round: returns the round_end message (already published) and the
    // round's start time, or null.
    async endRound(room: string, round: number, now: number, breakMs: number) {
      const r = (await cmd.endRound(k.state(room), k.players(room), k.conn(room), round, now, breakMs, opts.staleMs, k.channel(room), origin, ROOM_TTL_S, MATCH_ROUNDS)) as [string, string] | null;
      return r ? { msg: JSON.parse(r[0]) as RoundEnd, startedAt: Number(r[1]) } : null;
    },
    // The next round after the break; frozen: the AI is down (the round starts paused).
    async startRound(room: string, endedRound: number, words: [string, string], now: number, roundMs: number, frozen: boolean) {
      return (await cmd.startRound(k.state(room), k.seq(room), k.cids(room), k.strokes(room, 'a'), k.strokes(room, 'b'),
        endedRound, words[0], words[1], now, roundMs, opts.aiDelayMs, frozen ? '1' : '0', MATCH_ROUNDS, k.channel(room), origin, ROOM_TTL_S)) as number | null;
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

const toPhase = (p: string | undefined): Phase => (p === 'between' ? 'between' : p === 'waiting' ? 'waiting' : 'drawing');

function parseState(h: Record<string, string>): RoomState | null {
  if (!h.round || !h.phase) return null;
  const phase = toPhase(h.phase);
  if (phase !== 'waiting' && !h.word) return null;
  return {
    round: Number(h.round),
    word: phase === 'waiting' ? null : h.word!,
    phase,
    deadlineMs: Number(h.deadlineMs ?? 0),
    paused: h.paused === '1',
    pausedLeftMs: Number(h.pausedLeftMs ?? 0),
    matchRound: Math.max(1, Number(h.matchRound ?? 1)),
    teamScores: { a: Number(h.scoreA ?? 0), b: Number(h.scoreB ?? 0) },
    base: { a: Number(h.base_a ?? 0), b: Number(h.base_b ?? 0) },
    chg: { a: Number(h.chg_a ?? 0), b: Number(h.chg_b ?? 0) },
  };
}
