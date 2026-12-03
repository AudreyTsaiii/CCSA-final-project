// Room state in Redis (I2, design §3). Every change that must stay consistent is one Lua
// script: seq INCR + list append + PUBLISH happen together, so the list order, the channel
// order and seq agree; round transitions compare-and-set on (round, phase), so it does not
// matter which pod runs them (the owner lease only avoids duplicate work).
//
// Keys (all under keyPrefix, which is empty outside tests; R3):
//   room:{id}:state      hash  round word phase deadlineMs paused pausedLeftMs startedAt closed
//                              matchRound scoreA scoreB, and per team t (a, b): base_t (seq of the
//                              canvas' round start / last clear), turn_t (relay JSON, '' = none),
//                              drawer_t, last_t ('1' when the drawer is the last of the relay),
//                              pend_t (waiting submission JSON, ''), lastSub_t, corr_t
//   room:{id}:strokes:t  list  one JSON per stroke on team t's canvas (strokeRecord, I2)
//   room:{id}:seq        counter, never reset while the room exists (strokes, clears, submissions)
//   room:{id}:players    hash  playerId -> {"name","score","team"}
//   room:{id}:conn       zset  playerId -> last seen ms (lane A only: who is connected)
//   room:{id}:token      hash  playerId -> token of the connection that holds the seat (lane A only)
//   room:{id}:gone       hash  playerId -> ms they left (T6: a drawer gone 3 s has left; lane A only)
//   room:{id}:cids       set   cids seen this round (D5)
//   room:{id}:owner      string PX 3000, the pod driving the timer
//   rooms:active         zset  room -> last activity ms (I5)
//   ai:pending:{id}:{t}, ai:snapshots, ai:last_ok (I2; ai:last_ok is only read)
// All room keys expire after 2 h without activity; a room with connected players is kept
// alive by the presence refresh (every 2 s), even when nobody draws.
// Team mode (proto 2, design §10) follows lane B's tools/mock-ws; the pure rules are in room.ts
// (and test/rules.ts), the Lua helpers below do the same.
import { Redis, type RedisOptions } from 'ioredis';
import { MATCH_ROUNDS, MAX_PER_TEAM, MAX_PLAYERS, type Team } from './room.ts';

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

// Team-mode helpers. A relay (turn_t) is JSON {order, index, cause, durationMs, endsAt, frozen}:
// frozen is the turn's time left while the round is paused (P2-5a), else -1. Random numbers come
// from the pod (rnd list, consumed in order), so shuffles can be reproduced (room.ts shuffle).
const TEAM = `
local TEAMS = {'a', 'b'}
local function rnd_list(s)
  local r = {}
  for n in string.gmatch(s, '[^,]+') do table.insert(r, tonumber(n)) end
  return {list = r, i = 0}
end
local function rnd_next(rnd)
  rnd.i = rnd.i + 1
  return rnd.list[rnd.i] or 0
end
-- connected players of each team (seen within staleMs), in a fixed order
local function connected_by_team(conn, players, now, staleMs)
  local out = {a = {}, b = {}}
  for _, id in ipairs(redis.call('ZRANGEBYSCORE', conn, now - staleMs, '+inf')) do
    local p = redis.call('HGET', players, id)
    if p then
      local t = cjson.decode(p).team
      if out[t] then table.insert(out[t], id) end
    end
  end
  return out
end
-- room.ts relayOrder: Fisher-Yates with the pod's numbers, at most 4
local function relay_order(list, rnd)
  local a = {}
  for i, v in ipairs(list) do a[i] = v end
  for i = #a, 2, -1 do
    local j = math.floor(rnd_next(rnd) * i) + 1
    if j > i then j = i end
    a[i], a[j] = a[j], a[i]
  end
  local out = {}
  for i = 1, math.min(#a, 4) do out[i] = a[i] end
  return out
end
local function get_turn(state, t)
  local s = redis.call('HGET', state, 'turn_' .. t)
  if not s or s == '' then return nil end
  return cjson.decode(s)
end
local function set_turn(state, t, turn)
  if not turn then
    redis.call('HSET', state, 'turn_' .. t, '', 'drawer_' .. t, '', 'last_' .. t, '0')
    return
  end
  local last = '0'
  if turn.index == #turn.order - 1 then last = '1' end
  redis.call('HSET', state, 'turn_' .. t, cjson.encode(turn), 'drawer_' .. t, turn.order[turn.index + 1], 'last_' .. t, last)
end
-- the I1 turn message of a relay (leftMs: frozen while paused, else until endsAt)
local function turn_msg(round, t, turn, now)
  local left = turn.frozen
  if left < 0 then left = math.max(0, turn.endsAt - now) end
  return cjson.encode({type = 'turn', round = round, team = t, order = turn.order, index = turn.index,
    drawer = turn.order[turn.index + 1], cause = turn.cause, durationMs = turn.durationMs, leftMs = left})
end
local function publish(channel, origin, msg)
  redis.call('PUBLISH', channel, '{"origin":' .. origin .. ',"msg":' .. msg .. '}')
end
`;

// Start a round (round r): word, match round (a new match after the last one, scores back to 0),
// both canvases empty, each team's connected players shuffled into a relay. frozen: the AI is
// down, so the round starts paused (mock startRound). Publishes round_start, then each team's
// first turn. ARGS: KEYS-like names in k (state seq cids gone conn players strokes_a strokes_b).
const NEW_ROUND = `
local function new_round(k, r, word, now, roundMs, staleMs, rnd, frozen, matchRounds, channel, origin)
  local seq = redis.call('GET', k.seq) or '0'
  redis.call('DEL', k.strokes_a, k.strokes_b, k.cids, k.gone)
  local st = redis.call('HMGET', k.state, 'matchRound', 'scoreA', 'scoreB')
  local mr, sa, sb = tonumber(st[1] or '0'), tonumber(st[2] or '0'), tonumber(st[3] or '0')
  if mr >= matchRounds or mr == 0 then mr, sa, sb = 1, 0, 0 else mr = mr + 1 end
  local paused, pausedLeft = 0, 0
  if frozen then paused, pausedLeft = 1, roundMs end
  redis.call('HSET', k.state, 'round', r, 'word', word, 'phase', 'drawing', 'deadlineMs', now + roundMs,
    'paused', paused, 'pausedLeftMs', pausedLeft, 'startedAt', now, 'closed', 0,
    'matchRound', mr, 'scoreA', sa, 'scoreB', sb)
  for _, t in ipairs(TEAMS) do
    redis.call('HSET', k.state, 'base_' .. t, seq, 'pend_' .. t, '', 'lastSub_' .. t, 0, 'corr_' .. t, 0)
  end
  publish(channel, origin, cjson.encode({type = 'round_start', round = r, matchRound = mr, matchRounds = matchRounds,
    word = word, durationMs = roundMs}))
  local c = connected_by_team(k.conn, k.players, now, staleMs)
  for _, t in ipairs(TEAMS) do
    local order = relay_order(c[t], rnd)
    if #order == 0 then
      set_turn(k.state, t, nil)
    else
      local d = roundMs
      if #order > 1 then d = math.floor(roundMs / #order) end
      local f = -1
      if frozen then f = d end
      local turn = {order = order, index = 0, cause = 'round_start', durationMs = d, endsAt = now + d, frozen = f}
      set_turn(k.state, t, turn)
      publish(channel, origin, turn_msg(r, t, turn, now))
    end
  end
end
`;

// Join (T1): the team is the player's known one, else the smaller (a on a tie); 8 per room and 4
// per team connected, else 'full'. A new room starts round 1. An empty room whose time ran out
// starts a fresh round (not while its drawing round is frozen for the AI). A joiner whose team
// has nobody drawing in a running round starts a relay of one at once (as the mock does, so the
// first player of a room does not wait a whole round); otherwise a mid-round joiner waits for
// the next round's shuffle (T7). Returns {'ok', team} or {'full'}.
// KEYS state players conn seq active strokes_a strokes_b cids token gone ; ARGV playerId name now
// staleMs maxPlayers word1 word2 roundMs ttl room token rnd frozen matchRounds maxPerTeam channel origin
const LUA_JOIN = `${EXPIRE_ALL}${TEAM}${NEW_ROUND}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], seq = KEYS[4], strokes_a = KEYS[6], strokes_b = KEYS[7],
  cids = KEYS[8], gone = KEYS[10]}
local id, now, staleMs = ARGV[1], tonumber(ARGV[3]), tonumber(ARGV[4])
local roundMs, frozen, matchRounds, perTeam = tonumber(ARGV[8]), ARGV[13] == '1', tonumber(ARGV[14]), tonumber(ARGV[15])
local channel, origin = ARGV[16], ARGV[17]
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - staleMs)
local present = redis.call('ZSCORE', KEYS[3], id)
-- T1 among the connected others
local known = nil
local p = redis.call('HGET', KEYS[2], id)
local score = 0
if p then
  local d = cjson.decode(p)
  known = d.team
  score = tonumber(d.score) or 0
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
if known == 'a' or known == 'b' then
  if others[known] < perTeam then team = known end
elseif others.a >= perTeam and others.b >= perTeam then team = nil
elseif others.a >= perTeam then team = 'b'
elseif others.b >= perTeam then team = 'a'
elseif others.b < others.a then team = 'b'
else team = 'a' end
if not team then return {'full'} end
local rnd = rnd_list(ARGV[12])
local function pick_word()
  local cur = redis.call('HGET', KEYS[1], 'word')
  if ARGV[6] ~= cur then return ARGV[6] end
  return ARGV[7]
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('SETNX', KEYS[4], 0)
  new_round(k, 1, ARGV[6], now, roundMs, staleMs, rnd, frozen, matchRounds, channel, origin)
elseif total == 0 and not present and redis.call('HGET', KEYS[1], 'paused') ~= '1'
  and tonumber(redis.call('HGET', KEYS[1], 'deadlineMs') or '0') < now then
  -- nobody drove the timer while the room was empty: a fresh round
  local r = tonumber(redis.call('HGET', KEYS[1], 'round') or '0') + 1
  new_round(k, r, pick_word(), now, roundMs, staleMs, rnd, frozen, matchRounds, channel, origin)
end
redis.call('ZADD', KEYS[3], now, id)
redis.call('HSET', KEYS[9], id, ARGV[11])
redis.call('HDEL', KEYS[10], id)
redis.call('HSET', KEYS[2], id, cjson.encode({name = ARGV[2], score = score, team = team}))
-- a relay of one when nobody of the team draws in this running round
local st = redis.call('HMGET', KEYS[1], 'phase', 'closed', 'turn_' .. team, 'deadlineMs', 'paused', 'pausedLeftMs', 'round')
if st[1] == 'drawing' and st[2] ~= '1' and (not st[3] or st[3] == '') then
  local left = math.max(0, tonumber(st[4]) - now)
  local f = -1
  if st[5] == '1' then
    left = tonumber(st[6] or '0')
    f = left
  end
  local turn = {order = {id}, index = 0, cause = 'round_start', durationMs = left, endsAt = now + left, frozen = f}
  set_turn(KEYS[1], team, turn)
  publish(channel, origin, turn_msg(tonumber(st[7]), team, turn, now))
end
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[6], KEYS[7], KEYS[8], KEYS[9], KEYS[10]}, ARGV[9])
redis.call('ZADD', KEYS[5], now, ARGV[10])
return {'ok', team}
`;

// Presence refresh for one room (every 2 s). A connection keeps its seat only while its
// token still holds it, and a seat that expired is taken again only if one is free; the score
// is the time the client was last heard. A player forgotten at a round end (0 points, silent
// for a moment) is listed again, in its team. KEYS conn token players ; ARGV now staleMs maxPlayers,
// then (playerId, token, lastHeardMs, name, team) quintuples. Returns 'r:<token>' for a connection whose
// seat a newer connection of the same player took (replaced), 'l:<token>' for one whose seat
// is gone (no token: freed elsewhere or data lost) or expired while the room filled up (lost),
// and 'n:<playerId>' for a player listed again (the caller then publishes 'players').
const LUA_RENEW = `
local now = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
-- 4 connected per team (design §10 Limits)
local function team_full(team)
  local n = 0
  for _, other in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
    local q = redis.call('HGET', KEYS[3], other)
    if q and cjson.decode(q).team == team then n = n + 1 end
  end
  return n >= ${MAX_PER_TEAM}
end
local out = {}
for i = 4, #ARGV, 5 do
  local id, tok, heard, name, team = ARGV[i], ARGV[i + 1], ARGV[i + 2], ARGV[i + 3], ARGV[i + 4]
  local cur = redis.call('HGET', KEYS[2], id)
  if not cur then
    table.insert(out, 'l:' .. tok)
  elseif cur ~= tok then
    table.insert(out, 'r:' .. tok)
  elseif (not redis.call('ZSCORE', KEYS[1], id)) and (redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) or team_full(team)) then
    -- its seat expired and the room (8) or its team (4) filled up meanwhile
    table.insert(out, 'l:' .. tok)
  else
    -- back after its seat expired (shown offline meanwhile), or forgotten at a round end: relist
    local back = not redis.call('ZSCORE', KEYS[1], id)
    redis.call('ZADD', KEYS[1], heard, id)
    if redis.call('HEXISTS', KEYS[3], id) == 0 then
      redis.call('HSET', KEYS[3], id, cjson.encode({name = name, score = 0, team = team}))
      back = true
    end
    if back then table.insert(out, 'n:' .. id) end
  end
end
return out
`;

// Leave: only the connection that still holds the seat frees it, and notes when the player left
// (T6: a drawer gone for 3 s loses the turn). KEYS conn token gone ; ARGV playerId token now ttl
const LUA_LEAVE = `
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[3], ARGV[1], ARGV[3])
redis.call('EXPIRE', KEYS[3], ARGV[4])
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

// KEYS seq strokes(team canvas) cids active state token conn ; ARGV cid rest max channel origin ttl
// now room playerId token. rest = the stroke JSON after its opening brace, starting with "cid":
// and ending with } (it carries "team"). The cap counts the strokes on the canvas (D10, as the mock:
// a clear empties it).
const LUA_STROKE = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[5]) == 0 then return -2 end
local held = seat(KEYS[6], KEYS[7], ARGV[9], ARGV[10])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[3], ARGV[1]) == 1 then return 0 end
if redis.call('LLEN', KEYS[2]) >= tonumber(ARGV[3]) then return -1 end
local seq = redis.call('INCR', KEYS[1])
redis.call('RPUSH', KEYS[2], '{"seq":' .. seq .. ',' .. ARGV[2])
redis.call('SADD', KEYS[3], ARGV[1])
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[5]}, ARGV[6])
redis.call('ZADD', KEYS[4], ARGV[7], ARGV[8])
redis.call('PUBLISH', ARGV[4], '{"origin":' .. ARGV[5] .. ',"msg":{"type":"stroke","seq":' .. seq .. ',' .. ARGV[2] .. '}')
return seq
`;

// KEYS seq strokes(team canvas) cids active state token conn ; ARGV cid rest channel origin ttl now room
// playerId token team. Clears the team's canvas only.
const LUA_CLEAR = `${EXPIRE_ALL}${SEAT}
if redis.call('EXISTS', KEYS[5]) == 0 then return -2 end
local held = seat(KEYS[6], KEYS[7], ARGV[8], ARGV[9])
if held ~= 0 then return held end
if redis.call('SISMEMBER', KEYS[3], ARGV[1]) == 1 then return 0 end
local seq = redis.call('INCR', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('SADD', KEYS[3], ARGV[1])
redis.call('HSET', KEYS[5], 'base_' .. ARGV[10], seq)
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
    if d > 0 then redis.call('HSET', KEYS[2], id, cjson.encode({name = p.name, score = score, team = p.team})) end
    table.insert(parts, '{"playerId":' .. cjson.encode(id) .. ',"name":' .. cjson.encode(p.name) .. ',"score":' .. score .. ',"delta":' .. d .. '}')
  end
  -- a disconnected player is kept (T1: a reconnecting player keeps the team); the players list
  -- shows only connected players and those with points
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

// Start the next round after the break: new_round (team mode). frozen = the AI is down, so the
// round starts paused (mock startRound). KEYS state seq cids gone conn players strokes_a strokes_b ;
// ARGV round(ended) word1 word2 now roundMs staleMs rnd frozen matchRounds channel origin ttl
const LUA_START = `${EXPIRE_ALL}${TEAM}${NEW_ROUND}
local k = {state = KEYS[1], seq = KEYS[2], cids = KEYS[3], gone = KEYS[4], conn = KEYS[5], players = KEYS[6],
  strokes_a = KEYS[7], strokes_b = KEYS[8]}
local now = tonumber(ARGV[4])
local st = redis.call('HMGET', KEYS[1], 'round', 'phase', 'paused', 'deadlineMs', 'word')
if st[1] ~= ARGV[1] or st[2] ~= 'between' or st[3] == '1' then return false end
if tonumber(st[4] or '0') > now then return false end -- the break is not over
local word = ARGV[2]
if word == st[5] then word = ARGV[3] end
local r = tonumber(ARGV[1]) + 1
new_round(k, r, word, now, tonumber(ARGV[5]), tonumber(ARGV[6]), rnd_list(ARGV[7]), ARGV[8] == '1', tonumber(ARGV[9]), ARGV[10], ARGV[11])
expire_room({KEYS[1], KEYS[2], KEYS[7], KEYS[8]}, ARGV[12])
return r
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

// A team's relay as stored (turn_t): frozen = the turn's time left while the round is paused, else -1.
export type TurnState = { order: string[]; index: number; cause: 'round_start' | 'pass' | 'timeout' | 'left'; durationMs: number; endsAt: number; frozen: number };
export type Pending = { seq: number; cid: string; by: string; at: number };
export type RoomState = {
  round: number;
  word: string;
  phase: 'drawing' | 'between';
  deadlineMs: number;
  paused: boolean;
  pausedLeftMs: number;
  closed: boolean;
  matchRound: number;
  teamScores: Record<Team, number>;
  base: Record<Team, number>;
  turn: Record<Team, TurnState | null>;
  pending: Record<Team, Pending | null>;
};
export type PlayerInfo = { playerId: string; name: string; team: Team; score: number; connected: boolean };
export type RoundEnd = { type: 'round_end'; round: number; word: string; reason: 'guessed' | 'timeout'; scores: { playerId: string; name: string; score: number; delta: number }[] };

// The I1 turn info of a stored relay (leftMs frozen while paused).
export function turnInfo(round: number, team: Team, t: TurnState, now: number) {
  return {
    round,
    team,
    order: t.order,
    index: t.index,
    drawer: t.order[t.index]!,
    cause: t.cause,
    durationMs: t.durationMs,
    leftMs: t.frozen >= 0 ? t.frozen : Math.max(0, t.endsAt - now),
  };
}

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
  pause: Script;
  resume: Script;
  lease: Script;
  release: Script;
};

// The pod's random numbers for a Lua shuffle (room.ts shuffle; at most 3 per team of 4).
// (below 1: toFixed would round 0.9999996 up to 1.000000, one past the end in Lua)
const randomNumbers = (rng: () => number = Math.random) => Array.from({ length: 8 }, () => Math.min(rng(), 0.999999).toFixed(6)).join(',');

export function createStore(opts: { redisUrl: string; keyPrefix: string; pod: string; staleMs: number; strokeCap: number; rng?: () => number }) {
  const P = opts.keyPrefix;
  const k = {
    state: (r: string) => `${P}room:${r}:state`,
    strokes: (r: string, t: Team) => `${P}room:${r}:strokes:${t}`,
    seq: (r: string) => `${P}room:${r}:seq`,
    players: (r: string) => `${P}room:${r}:players`,
    conn: (r: string) => `${P}room:${r}:conn`,
    token: (r: string) => `${P}room:${r}:token`,
    gone: (r: string) => `${P}room:${r}:gone`,
    cids: (r: string) => `${P}room:${r}:cids`,
    owner: (r: string) => `${P}room:${r}:owner`,
    pending: (r: string, t: Team) => `${P}ai:pending:${r}:${t}`,
    channel: (r: string) => `${P}room:${r}`,
    active: `${P}rooms:active`,
    stream: `${P}ai:snapshots`,
    lastOk: `${P}ai:last_ok`,
  };
  const roomKeys = (r: string) => [k.state(r), k.strokes(r, 'a'), k.strokes(r, 'b'), k.seq(r), k.players(r), k.conn(r), k.token(r), k.gone(r), k.cids(r)];
  const origin = JSON.stringify(`game-server/${opts.pod}`);
  const rnd = () => randomNumbers(opts.rng);
  const cmd = new Redis(opts.redisUrl, { ...FAIL_FAST, connectionName: `${opts.pod}:cmd` }) as Scripted;
  // The subscriber keeps ioredis' default resubscribe-on-reconnect; messages published while
  // it was disconnected are lost, so the caller asks its clients to reconnect (replay).
  const sub = new Redis(opts.redisUrl, { lazyConnect: true, connectionName: `${opts.pod}:sub` });
  const scripts: Record<string, [string, number]> = {
    joinRoom: [LUA_JOIN, 10],
    leaveRoom: [LUA_LEAVE, 3],
    renewSeats: [LUA_RENEW, 3],
    addStroke: [LUA_STROKE, 7],
    clearCanvas: [LUA_CLEAR, 7],
    chat: [LUA_CHAT, 2],
    endRound: [LUA_END, 4],
    startRound: [LUA_START, 8],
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
    // Takes the seat and the team (T1). words: two candidates (Lua takes one that is not the
    // current word). frozen: the AI is down (a round started here starts paused).
    async join(room: string, playerId: string, name: string, token: string, now: number, words: [string, string], roundMs: number, frozen: boolean): Promise<{ result: 'ok'; team: Team } | { result: 'full' }> {
      const r = (await cmd.joinRoom(k.state(room), k.players(room), k.conn(room), k.seq(room), k.active, k.strokes(room, 'a'), k.strokes(room, 'b'), k.cids(room), k.token(room), k.gone(room),
        playerId, name, now, opts.staleMs, MAX_PLAYERS, words[0], words[1], roundMs, ROOM_TTL_S, room, token, rnd(), frozen ? '1' : '0', MATCH_ROUNDS, MAX_PER_TEAM, k.channel(room), origin)) as string[];
      return r[0] === 'ok' ? { result: 'ok', team: r[1] as Team } : { result: 'full' };
    },
    async leave(room: string, playerId: string, token: string, now: number): Promise<boolean> {
      return Number(await cmd.leaveRoom(k.conn(room), k.token(room), k.gone(room), playerId, token, now, ROOM_TTL_S)) === 1;
    },
    // Everything a `state` message needs for a player of `team`, read in one transaction: only
    // that team's canvas. Strokes stay raw JSON strings (never re-encoded).
    async snapshotForJoin(room: string, team: Team) {
      const res = (await cmd.multi().hgetall(k.state(room)).get(k.seq(room)).lrange(k.strokes(room, team), 0, -1).exec()) ?? [];
      const [st, seq, strokes] = res.map(([err, v]) => {
        if (err) throw err;
        return v;
      }) as [Record<string, string>, string | null, string[]];
      return { state: parseState(st), seq: Number(seq ?? 0), strokes };
    },
    async state(room: string): Promise<RoomState | null> {
      return parseState(await cmd.hgetall(k.state(room)));
    },
    // Connected players, then up to 8 disconnected ones with points (best first): bounded.
    async players(room: string, now: number): Promise<PlayerInfo[]> {
      const [all, conn] = await Promise.all([cmd.hgetall(k.players(room)), cmd.zrangebyscore(k.conn(room), now - opts.staleMs, '+inf')]);
      const on = new Set(conn);
      const list = Object.entries(all).map(([playerId, v]) => {
        const p = JSON.parse(v) as { name: string; score: number; team: Team };
        return { playerId, name: p.name, team: p.team, score: p.score, connected: on.has(playerId) };
      });
      const offline = list.filter((p) => !p.connected && p.score > 0).sort((a, b) => b.score - a.score).slice(0, MAX_LISTED_OFFLINE);
      return [...list.filter((p) => p.connected), ...offline];
    },
    // Presence every 2 s for one room: renews the seats of connections still heard from (only
    // their own seats) and keeps every key of the room alive. Returns the tokens of connections
    // whose seat a newer connection of the same player took, and of those that lost it.
    async renew(room: string, conns: { playerId: string; token: string; lastHeard: number; name: string; team: Team }[], now: number) {
      const args: (string | number)[] = [now, opts.staleMs, MAX_PLAYERS];
      for (const c of conns) args.push(c.playerId, c.token, c.lastHeard, c.name, c.team);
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
    async addStroke(room: string, team: Team, playerId: string, token: string, cid: string, rest: string, now: number): Promise<number> {
      return Number(await cmd.addStroke(k.seq(room), k.strokes(room, team), k.cids(room), k.active, k.state(room), k.token(room), k.conn(room), cid, rest, opts.strokeCap, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token));
    },
    async clear(room: string, team: Team, playerId: string, token: string, cid: string, rest: string, now: number): Promise<number> {
      return Number(await cmd.clearCanvas(k.seq(room), k.strokes(room, team), k.cids(room), k.active, k.state(room), k.token(room), k.conn(room), cid, rest, k.channel(room), origin, ROOM_TTL_S, now, room, playerId, token, team));
    },
    // 1: published; -3 / -4 as for addStroke
    async chat(room: string, playerId: string, token: string, msg: object): Promise<number> {
      return Number(await cmd.chat(k.token(room), k.conn(room), playerId, token, k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`));
    },
    async publish(room: string, msg: object) {
      await cmd.publish(k.channel(room), `{"origin":${origin},"msg":${JSON.stringify(msg)}}`);
    },
    async timer(room: string): Promise<{ round: number; phase: string; deadlineMs: number; word: string; paused: boolean; pausedLeftMs: number } | null> {
      const [round, phase, deadlineMs, word, paused, pausedLeftMs] = await cmd.hmget(k.state(room), 'round', 'phase', 'deadlineMs', 'word', 'paused', 'pausedLeftMs');
      if (round == null || phase == null || deadlineMs == null || word == null) return null;
      return { round: Number(round), phase, deadlineMs: Number(deadlineMs), word, paused: paused === '1', pausedLeftMs: Number(pausedLeftMs ?? 0) };
    },
    // P2-5a: 1 when this call paused / resumed the room (and published its ai_status)
    async pause(room: string, now: number, aliveAt: number, roundMs: number, breakMs: number): Promise<boolean> {
      return Number(await cmd.pause(k.state(room), now, k.channel(room), origin, aliveAt, roundMs, breakMs)) === 1;
    },
    async resume(room: string, now: number, minLeftMs: number): Promise<boolean> {
      return Number(await cmd.resume(k.state(room), k.pending(room, 'a'), now, k.channel(room), origin, minLeftMs)) === 1;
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
    // (Team mode replaces this in stage 4.)
    async endRound(room: string, round: number, reason: 'guessed' | 'timeout', now: number, breakMs: number, guessSeq = 0, holding = false) {
      const r = (await cmd.endRound(k.state(room), k.players(room), k.conn(room), k.seq(room), round, now, reason, breakMs, opts.staleMs, k.channel(room), origin, ROOM_TTL_S, guessSeq, holding ? '1' : '0')) as [string, string] | null;
      return r ? { msg: JSON.parse(r[0]) as RoundEnd, startedAt: Number(r[1]) } : null;
    },
    // The next round after the break; frozen: the AI is down (the round starts paused).
    async startRound(room: string, endedRound: number, words: [string, string], now: number, roundMs: number, frozen: boolean) {
      return (await cmd.startRound(k.state(room), k.seq(room), k.cids(room), k.gone(room), k.conn(room), k.players(room), k.strokes(room, 'a'), k.strokes(room, 'b'),
        endedRound, words[0], words[1], now, roundMs, opts.staleMs, rnd(), frozen ? '1' : '0', MATCH_ROUNDS, k.channel(room), origin, ROOM_TTL_S)) as number | null;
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

const json = <T>(s: string | undefined): T | null => (s ? (JSON.parse(s) as T) : null);

function parseState(h: Record<string, string>): RoomState | null {
  if (!h.round || !h.phase || !h.word || !h.deadlineMs) return null;
  return {
    round: Number(h.round),
    word: h.word,
    phase: h.phase === 'between' ? 'between' : 'drawing',
    deadlineMs: Number(h.deadlineMs),
    paused: h.paused === '1',
    pausedLeftMs: Number(h.pausedLeftMs ?? 0),
    closed: h.closed === '1',
    matchRound: Number(h.matchRound ?? 1),
    teamScores: { a: Number(h.scoreA ?? 0), b: Number(h.scoreB ?? 0) },
    base: { a: Number(h.base_a ?? 0), b: Number(h.base_b ?? 0) },
    turn: { a: json<TurnState>(h.turn_a), b: json<TurnState>(h.turn_b) },
    pending: { a: json<Pending>(h.pend_a), b: json<Pending>(h.pend_b) },
  };
}