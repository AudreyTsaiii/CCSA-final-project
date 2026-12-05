// Room state in Redis (I2, design §3). Every change that must stay consistent is one Lua
// script: seq INCR + list append + PUBLISH happen together, so the list order, the channel
// order and seq agree; round transitions compare-and-set on (round, phase), so it does not
// matter which pod runs them (the owner lease only avoids duplicate work).
//
// Keys (all under keyPrefix, which is empty outside tests; R3):
//   room:{id}:state      hash  round word phase (waiting | drawing | between) deadlineMs paused
//                              pausedLeftMs startedAt matchRound scoreA scoreB lastSeen (abandoned
//                              match) lastHost lastN (host change), and per team t (a, b): base_t
//                              (seq of the canvas' round start / last clear), chg_t (seq of its last
//                              stroke or clear), pts_t (points on the canvas now), snap_t snapAt_t
//                              pend_t pendGone_t corr_t (snapshots and judging, see JUDGING)
//   room:{id}:roster     hash  playerId -> team, the match's players (from start to match end)
//   room:{id}:strokes:t  list  one JSON per stroke on team t's canvas (strokeRecord, I2)
//   room:{id}:seq        counter, never reset while the room exists (strokes, clears)
//   room:{id}:players    hash  playerId -> {"name","team","ready","since"} (team '' = watching;
//                              since = first join, kept on reconnect: the host is the connected
//                              player who joined first). A player's score is its team's points.
//   room:{id}:conn       zset  playerId -> last seen ms (lane A only: who is connected)
//   room:{id}:token      hash  playerId -> token of the connection that holds the seat (lane A only)
//   room:{id}:cids       set   cids seen this round (D5)
//   room:{id}:owner      string PX leaseMs (2000), the pod driving the timer
//   room:{id}:beat       string Redis TIME ms of the owner's last lease renewal (D6, P2-4): kept
//                              (refreshed) when an owner shuts down, deleted when the room empties
//   stats:rounds_interrupted counter of interrupted rounds (D6), all pods together (lane A only)
//   rooms:active         zset  room -> last activity ms (I5)
//   rooms:playing        zset  room -> last presence refresh ms while a match runs (activeCanvases, I5)
//   ai:pending:{id}:{t}, ai:snapshots, ai:last_ok (I2; ai:last_ok is only read)
// All room keys expire after 2 h without activity; a room with connected players is kept
// alive by the presence refresh (every 2 s), even when nobody draws.
// Team mode (proto 2 as revised by C on PR #2); the pure rules are in room.ts (and
// test/rules.ts), the Lua scripts below follow the same tables.
import { Redis, type RedisOptions } from 'ioredis';
import { MATCH_ROUNDS, MAX_PER_TEAM, MAX_PLAYERS, type Team } from './room.ts';

export const ROOM_TTL_S = 2 * 60 * 60; // design §3: 2 h, refreshed on activity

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
local function by_join(x, y)
  local sx, sy = tonumber(x.p.since) or 0, tonumber(y.p.since) or 0
  if sx ~= sy then return sx < sy end
  return x.id < y.id
end
-- connected players (at most 8) with their records, oldest join first: never a scan of the whole
-- players hash, which keeps every player who ever joined the room
local function connected_records(k, now, staleMs)
  local list = {}
  for _, id in ipairs(redis.call('ZRANGEBYSCORE', k.conn, now - staleMs, '+inf')) do
    local p = redis.call('HGET', k.players, id)
    if p then table.insert(list, {id = id, p = cjson.decode(p), on = true}) end
  end
  table.sort(list, by_join)
  return list
end
-- room.ts hostOf: the connected player who joined first
local function host_of(list)
  for _, e in ipairs(list) do
    if e.on then return e.id end
  end
  return nil
end
local function save(k, e)
  redis.call('HSET', k.players, e.id, cjson.encode({name = e.p.name, team = e.p.team, ready = e.p.ready == true, since = e.p.since}))
end
-- The I1 player list and the host, as JSON text (an empty Lua table would encode as {}).
-- Listed: connected players, and during a match the roster's disconnected players, oldest join
-- first. score = the team's points during a match (0 for a watcher and in the lobby).
local function players_json(k, now, staleMs)
  local st = redis.call('HMGET', k.state, 'phase', 'scoreA', 'scoreB')
  local playing = st[1] == 'drawing' or st[1] == 'between'
  local points = {a = tonumber(st[2] or '0') or 0, b = tonumber(st[3] or '0') or 0}
  local list = connected_records(k, now, staleMs)
  if playing then
    local on = {}
    for _, e in ipairs(list) do on[e.id] = true end
    local r = redis.call('HGETALL', k.roster) -- at most 8
    for i = 1, #r, 2 do
      local p = (not on[r[i]]) and redis.call('HGET', k.players, r[i])
      if p then table.insert(list, {id = r[i], p = cjson.decode(p), on = false}) end
    end
    table.sort(list, by_join)
  end
  local parts = {}
  for _, e in ipairs(list) do
    local score = 0
    if playing and is_team(e.p.team) then score = points[e.p.team] end
    local ready = 'false'
    if e.p.ready == true then ready = 'true' end
    table.insert(parts, '{"playerId":' .. cjson.encode(e.id) .. ',"name":' .. cjson.encode(e.p.name) .. ',"team":' .. team_json(e.p.team)
      .. ',"score":' .. score .. ',"ready":' .. ready .. ',"connected":' .. tostring(e.on) .. '}')
  end
  local host = host_of(list)
  local n = 0
  for _, e in ipairs(list) do if e.on then n = n + 1 end end
  return '[' .. table.concat(parts, ',') .. ']', host, n
end
-- Publishes the players message, and notes the host and connected count it showed (presence
-- publishes again when they change without a join or leave, e.g. a seat that expired).
local function publish_players(k, now, staleMs, channel, origin)
  local list, host, n = players_json(k, now, staleMs)
  local h = 'null'
  if host then h = cjson.encode(host) end
  if redis.call('EXISTS', k.state) == 1 then redis.call('HSET', k.state, 'lastHost', host or '', 'lastN', n) end
  publish(channel, origin, '{"type":"players","players":' .. list .. ',"hostId":' .. h .. '}')
end
-- room.ts pickTeam (lobby T1): the known team if it has room, else the smaller (a on a tie); nil when full
local function pick_team(known, others, perTeam)
  if known and others[known] < perTeam then return known end
  if others.a >= perTeam and others.b >= perTeam then return nil end
  if others.a >= perTeam then return 'b' end
  if others.b >= perTeam then return 'a' end
  if others.b < others.a then return 'b' end
  return 'a'
end
-- Back to the lobby (match over, or abandoned): no roster, nobody ready, and the connected
-- watchers get teams in join order (T1); teams may hold at most perTeam.
local function to_lobby(k, now, staleMs, perTeam)
  redis.call('HSET', k.state, 'phase', 'waiting') -- paused stays: it follows the AI circuit (P2-5a)
  redis.call('DEL', k.roster)
  redis.call('ZREM', k.playing, k.room) -- activeCanvases at once, not at the next presence refresh
  local list = connected_records(k, now, staleMs)
  local count = {a = 0, b = 0}
  for _, e in ipairs(list) do
    if is_team(e.p.team) then count[e.p.team] = count[e.p.team] + 1 end
  end
  for _, e in ipairs(list) do
    if not is_team(e.p.team) then
      local t = pick_team(nil, count, perTeam)
      if t then
        e.p.team = t
        count[t] = count[t] + 1
      end
    end
    e.p.ready = false
    save(k, e)
  end
end
`;

// Start a round (round r): word, match round (a new match after the last one, scores back to 0),
// both canvases empty, no snapshot waiting or judged. frozen: the AI is down, so the round starts
// paused. Publishes round_start. k: state seq cids strokes_a strokes_b pend_a pend_b.
const NEW_ROUND = `
local function new_round(k, r, word, now, roundMs, aiDelayMs, frozen, matchRounds, channel, origin)
  local seq = redis.call('GET', k.seq) or '0'
  redis.call('DEL', k.strokes_a, k.strokes_b, k.cids, k.pend_a, k.pend_b)
  local st = redis.call('HMGET', k.state, 'matchRound', 'scoreA', 'scoreB')
  local mr, sa, sb = tonumber(st[1] or '0'), tonumber(st[2] or '0'), tonumber(st[3] or '0')
  if mr >= matchRounds or mr == 0 then mr, sa, sb = 1, 0, 0 else mr = mr + 1 end
  local paused, pausedLeft = 0, 0
  if frozen then paused, pausedLeft = 1, roundMs end
  redis.call('HSET', k.state, 'round', r, 'word', word, 'phase', 'drawing', 'deadlineMs', now + roundMs,
    'paused', paused, 'pausedLeftMs', pausedLeft, 'startedAt', now, 'matchRound', mr, 'scoreA', sa, 'scoreB', sb)
  for _, t in ipairs(TEAMS) do
    redis.call('HSET', k.state, 'base_' .. t, seq, 'chg_' .. t, seq, 'pts_' .. t, 0, 'snap_' .. t, seq, 'snapAt_' .. t, 0,
      'pend_' .. t, '', 'pendGone_' .. t, 0, 'corr_' .. t, '')
  end
  publish(channel, origin, '{"type":"round_start","round":' .. r .. ',"matchRound":' .. mr .. ',"matchRounds":' .. matchRounds
    .. ',"word":' .. cjson.encode(word) .. ',"durationMs":' .. roundMs .. ',"aiDelayMs":' .. aiDelayMs .. '}')
end
`;

// Join. In the lobby (T1, room.ts pickTeam): the player's known team if it has room, else the
// smaller team (a on a tie); 8 connected per room and 4 per team, else 'full'. During a match the
// roster's seats are kept: a roster member always gets in, with its roster team; anyone else
// watches (team '') while the roster and the connected others leave a seat, else 'full'. A
// match nobody is connected to for ABANDONED_MS goes back to the lobby first. A new room starts
// in the lobby (round 0). Every (re)join is not ready. Publishes the players list. Returns
// {'ok', team or ''} or {'full'}.
// D6 (P2-4): a pod cannot count its own death, so the round is counted by whoever finds it
// stalled: a drawing round, not paused (P2-5a), whose owner last renewed the lease more than
// stallMs ago (room:{id}:beat, Redis TIME, one clock for all pods). Counted once per round
// (stalledAt = the round's startedAt) by the script that sees it first: the lease taken over, or
// a join to an abandoned match. Returns counted (0 / 1), gap ms (-1: no beat).
const STALL = `
local function redis_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local function count_stall(state, stats, beatKey, nowMs, stallMs)
  local beat = tonumber(redis.call('GET', beatKey) or '')
  if not beat then return 0, -1 end
  local gap = nowMs - beat
  if gap <= stallMs then return 0, gap end
  local s = redis.call('HMGET', state, 'phase', 'paused', 'startedAt', 'stalledAt')
  if s[1] ~= 'drawing' or s[2] == '1' or (s[4] and s[4] == s[3]) then return 0, gap end
  redis.call('HSET', state, 'stalledAt', s[3] or '')
  redis.call('INCR', stats)
  return 1, gap
end
`;

// KEYS state players conn seq active strokes_a strokes_b cids token roster playing beat stats ;
// ARGV playerId name now staleMs maxPlayers ttl room token maxPerTeam channel origin abandonedMs
// stallMs. Returns {'ok', team or '', interrupted (0 / 1)} or {'full'}.
const LUA_JOIN = `${EXPIRE_ALL}${COMMON}${STALL}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], roster = KEYS[10], playing = KEYS[11], room = ARGV[7]}
local id, now, staleMs = ARGV[1], tonumber(ARGV[3]), tonumber(ARGV[4])
local maxPlayers, perTeam, channel, origin = tonumber(ARGV[5]), tonumber(ARGV[9]), ARGV[10], ARGV[11]
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now - staleMs)
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('SETNX', KEYS[4], 0)
  redis.call('DEL', KEYS[10])
  redis.call('HSET', KEYS[1], 'round', 0, 'phase', 'waiting', 'deadlineMs', 0, 'paused', 0, 'pausedLeftMs', 0,
    'matchRound', 0, 'scoreA', 0, 'scoreB', 0, 'lastSeen', now)
end
local others = {}
for _, other in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do
  if other ~= id then table.insert(others, other) end
end
local st = redis.call('HMGET', KEYS[1], 'phase', 'lastSeen')
local phase = st[1]
local interrupted = 0
if phase ~= 'waiting' and #others == 0 and now - (tonumber(st[2] or '0') or 0) > tonumber(ARGV[12]) then
  -- the match was abandoned; its round was interrupted if its owner died while it was played (D6)
  interrupted = count_stall(KEYS[1], KEYS[13], KEYS[12], redis_ms(), tonumber(ARGV[13]))
  to_lobby(k, now, staleMs, perTeam)
  phase = 'waiting'
end
local known, since = nil, now
local p = redis.call('HGET', KEYS[2], id)
if p then
  local d = cjson.decode(p)
  if is_team(d.team) then known = d.team end
  since = tonumber(d.since) or now
end
local team = nil
if phase == 'waiting' then
  if #others >= maxPlayers then return {'full'} end
  local count = {a = 0, b = 0}
  for _, other in ipairs(others) do
    local q = redis.call('HGET', KEYS[2], other)
    if q then
      local t = cjson.decode(q).team
      if is_team(t) then count[t] = count[t] + 1 end
    end
  end
  team = pick_team(known, count, perTeam)
  if not team then return {'full'} end
else
  team = redis.call('HGET', KEYS[10], id)
  if not is_team(team) then
    -- a watcher: the roster's seats are reserved
    local seats = redis.call('HLEN', KEYS[10])
    for _, other in ipairs(others) do
      if redis.call('HEXISTS', KEYS[10], other) == 0 then seats = seats + 1 end
    end
    if seats >= maxPlayers then return {'full'} end
    team = ''
  end
end
redis.call('ZADD', KEYS[3], now, id)
redis.call('HSET', KEYS[9], id, ARGV[8])
redis.call('HSET', KEYS[2], id, cjson.encode({name = ARGV[2], team = team, ready = false, since = since}))
redis.call('HSET', KEYS[1], 'lastSeen', now)
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[6], KEYS[7], KEYS[8], KEYS[9], KEYS[10]}, ARGV[6])
redis.call('ZADD', KEYS[5], now, ARGV[7])
publish_players(k, now, staleMs, channel, origin)
return {'ok', team, interrupted}
`;

// Presence refresh for one room (every 2 s). A connection keeps its seat only while its token
// still holds it; a seat that expired is taken again only if one is free (a roster member during
// a match always gets its seat back; in the lobby the room (8) and the player's team (4) must have
// room; a watcher needs a seat besides the roster's). The score is the time the client was last
// heard. Notes the room as seen (abandoned-match check) and publishes the players list when it
// changed (a player back, or the host / connected count changed: e.g. the host's seat expired).
// Also keeps rooms:playing (activeCanvases, I5): the room while a match runs, removed in the lobby.
// KEYS conn token players state roster playing ; ARGV now staleMs maxPlayers maxPerTeam channel origin
// room, then (playerId, token, lastHeardMs) triples. Returns 'r:<token>' for a connection whose seat a
// newer connection of the same player took (replaced) and 'l:<token>' for one whose seat is gone
// (no token or no player record: freed elsewhere or data lost) or expired while the room filled up.
const LUA_RENEW = `${COMMON}
local k = {state = KEYS[4], players = KEYS[3], conn = KEYS[1], roster = KEYS[5]}
local now, staleMs = tonumber(ARGV[1]), tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - staleMs)
local phase = redis.call('HGET', KEYS[4], 'phase')
-- Whether a player whose seat expired may simply take it back. Only when its record still fits
-- the room now: in the lobby a team (watchers get one at the match end), during a match the
-- roster team, or watching for someone not on the roster. Otherwise it joins again (LUA_JOIN
-- assigns the team), e.g. a lobby player who missed the start, or a watcher who missed the match end.
local function has_seat(team, id)
  local ids = redis.call('ZRANGE', KEYS[1], 0, -1)
  if phase == 'waiting' then
    if not is_team(team) or #ids >= tonumber(ARGV[3]) then return false end
    local n = 0
    for _, other in ipairs(ids) do
      local q = redis.call('HGET', KEYS[3], other)
      if q and cjson.decode(q).team == team then n = n + 1 end
    end
    return n < tonumber(ARGV[4])
  end
  local rt = redis.call('HGET', KEYS[5], id)
  if rt then return rt == team end
  if is_team(team) then return false end
  local seats = redis.call('HLEN', KEYS[5])
  for _, other in ipairs(ids) do
    if redis.call('HEXISTS', KEYS[5], other) == 0 then seats = seats + 1 end
  end
  return seats < tonumber(ARGV[3])
end
local out, changed = {}, false
for i = 8, #ARGV, 3 do
  local id, tok, heard = ARGV[i], ARGV[i + 1], ARGV[i + 2]
  local cur = redis.call('HGET', KEYS[2], id)
  local rec = redis.call('HGET', KEYS[3], id)
  if not cur or not rec then
    table.insert(out, 'l:' .. tok)
  elseif cur ~= tok then
    table.insert(out, 'r:' .. tok)
  elseif not redis.call('ZSCORE', KEYS[1], id) then
    local d = cjson.decode(rec)
    if has_seat(d.team, id) then
      redis.call('ZADD', KEYS[1], heard, id)
      -- back after its seat expired (shown offline meanwhile); not ready: things may have changed
      redis.call('HSET', KEYS[3], id, cjson.encode({name = d.name, team = d.team, ready = false, since = d.since}))
      changed = true
    else
      table.insert(out, 'l:' .. tok)
    end
  else
    redis.call('ZADD', KEYS[1], heard, id)
  end
end
if phase then
  local list = connected_records(k, now, staleMs)
  if #list > 0 then redis.call('HSET', KEYS[4], 'lastSeen', now) end -- nobody here: the abandoned-match clock runs
  if phase == 'drawing' or phase == 'between' then redis.call('ZADD', KEYS[6], now, ARGV[7]) else redis.call('ZREM', KEYS[6], ARGV[7]) end
  local was = redis.call('HMGET', KEYS[4], 'lastHost', 'lastN')
  if changed or (host_of(list) or '') ~= (was[1] or '') or tostring(#list) ~= (was[2] or '') then
    publish_players(k, now, staleMs, ARGV[5], ARGV[6])
  end
end
return out
`;

// Leave: only the connection that still holds the seat frees it; then the players list is
// published. KEYS conn token state players roster ; ARGV playerId token now staleMs channel origin.
// Returns 1 when it freed the seat.
const LUA_LEAVE = `${COMMON}
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[1], ARGV[1])
local k = {state = KEYS[3], players = KEYS[4], conn = KEYS[1], roster = KEYS[5]}
if redis.call('EXISTS', KEYS[3]) == 1 then redis.call('HSET', KEYS[3], 'lastSeen', ARGV[3]) end
publish_players(k, tonumber(ARGV[3]), tonumber(ARGV[4]), ARGV[5], ARGV[6])
return 1
`;

// The player list (and host) for a state reply, or published as a players message (ARGV[4] = '1').
// KEYS state players conn roster ; ARGV now staleMs channel publish origin
const LUA_PLAYERS = `${COMMON}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], roster = KEYS[4]}
if ARGV[4] == '1' then
  publish_players(k, tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3], ARGV[5])
  return 1
end
local list, host = players_json(k, tonumber(ARGV[1]), tonumber(ARGV[2]))
local h = 'null'
if host then h = cjson.encode(host) end
return '{"type":"players","players":' .. list .. ',"hostId":' .. h .. '}'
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

// The lobby (C's rules on PR #2): ARGV[1] action = team | ready | start. Only the seated
// connection, only in the lobby (-7 match_in_progress).
//   team:  switch to ARGV[8] (-8 team_full when it has 4 connected); everyone's ready back to false.
//   ready: ready = ARGV[8] == '1'.
//   start: the host only (-9 not_host); every connected player ready and each team one (-10
//          not_ready); the connected players become the roster, nobody is ready any more, a
//          match starts (round r+1, match round 1, scores 0); frozen: the AI is down (the round
//          starts paused). Publishes players, then round_start.
// Returns 1 when done; -2 no room; -3 / -4 as for strokes.
// KEYS state players conn token roster seq cids strokes_a strokes_b pend_a pend_b playing ; ARGV action
// playerId token now staleMs channel origin value word1 roundMs aiDelayMs (unused: 0) matchRounds
// maxPerTeam ttl word2 room (start takes the word that is not the last round's). A match started while
// the room is paused (the AI is down, P2-5a) starts frozen.
const LUA_LOBBY = `${EXPIRE_ALL}${COMMON}${NEW_ROUND}${SEAT}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], roster = KEYS[5], seq = KEYS[6], cids = KEYS[7], strokes_a = KEYS[8], strokes_b = KEYS[9],
  pend_a = KEYS[10], pend_b = KEYS[11], playing = KEYS[12], room = ARGV[17]}
local action, id, now, staleMs, channel, origin = ARGV[1], ARGV[2], tonumber(ARGV[4]), tonumber(ARGV[5]), ARGV[6], ARGV[7]
if redis.call('EXISTS', KEYS[1]) == 0 then return -2 end
local held = seat(KEYS[4], KEYS[3], id, ARGV[3])
if held ~= 0 then return held end
if redis.call('HGET', KEYS[1], 'phase') ~= 'waiting' then return -7 end
local list = connected_records(k, now, staleMs)
local me = nil
for _, e in ipairs(list) do if e.id == id then me = e end end
if not me then return -3 end
if action == 'team' then
  local t = ARGV[8]
  if me.p.team ~= t then
    local n = 0
    for _, e in ipairs(list) do if e.p.team == t then n = n + 1 end end
    if n >= tonumber(ARGV[14]) then return -8 end
    me.p.team = t
    for _, e in ipairs(list) do
      e.p.ready = false
      save(k, e)
    end
  end
elseif action == 'ready' then
  me.p.ready = ARGV[8] == '1'
  save(k, me)
elseif action == 'start' then
  if host_of(list) ~= id then return -9 end
  local has = {a = false, b = false}
  for _, e in ipairs(list) do
    if not e.p.ready or not is_team(e.p.team) then return -10 end
    has[e.p.team] = true
  end
  if not (has.a and has.b) then return -10 end
  redis.call('DEL', KEYS[5])
  for _, e in ipairs(list) do
    redis.call('HSET', KEYS[5], e.id, e.p.team)
    e.p.ready = false
    save(k, e)
  end
  local r = tonumber(redis.call('HGET', KEYS[1], 'round') or '0') + 1
  redis.call('HSET', KEYS[1], 'matchRound', 0, 'scoreA', 0, 'scoreB', 0, 'lastSeen', now)
  redis.call('ZADD', KEYS[12], now, ARGV[17]) -- activeCanvases at once
  publish_players(k, now, staleMs, channel, origin)
  local word = ARGV[9]
  if word == redis.call('HGET', KEYS[1], 'word') then word = ARGV[16] end
  new_round(k, r, word, now, tonumber(ARGV[10]), tonumber(ARGV[11]), redis.call('HGET', KEYS[1], 'paused') == '1', tonumber(ARGV[13]), channel, origin)
  expire_room({KEYS[1], KEYS[5], KEYS[6]}, ARGV[15])
  return 1
end
publish_players(k, now, staleMs, channel, origin)
return 1
`;

// Judging a round (C's rules on PR #2; room.ts settle). Per team t the state holds snap_t (the
// canvas seq of the last snapshot sent), snapAt_t (when the next one may go), pend_t (the snapshot
// waiting for the AI, '' none), pendGone_t (when its ai:pending key was first seen gone), corr_t
// (the smallest correct snapshot seq, '' none). k: state players conn roster pend_a pend_b.
const JUDGING = `
local function num(x)
  if x == nil or x == false or x == '' then return nil end
  return tonumber(x)
end
local function load_round(k)
  local f = {'round', 'phase', 'deadlineMs', 'word', 'startedAt', 'paused', 'matchRound', 'scoreA', 'scoreB'}
  for _, t in ipairs(TEAMS) do
    for _, n in ipairs({'base_', 'chg_', 'snap_', 'snapAt_', 'pend_', 'pendGone_', 'corr_'}) do table.insert(f, n .. t) end
  end
  local v = redis.call('HMGET', k.state, unpack(f))
  local st = {}
  for i, name in ipairs(f) do st[name] = v[i] end
  local T = {}
  for _, t in ipairs(TEAMS) do
    T[t] = {base = num(st['base_' .. t]) or 0, chg = num(st['chg_' .. t]) or 0, snap = num(st['snap_' .. t]) or 0,
      snapAt = num(st['snapAt_' .. t]) or 0, pend = num(st['pend_' .. t]), gone = num(st['pendGone_' .. t]) or 0, corr = num(st['corr_' .. t])}
  end
  return st, T
end
-- room.ts settle: the team with the smallest correct seq wins once the other team has no smaller
-- snapshot waiting; at the deadline (closed) waiting snapshots are dropped. Returns
-- 'guessed', team | 'timeout', nil | nil (undecided).
local function settle(T, closed)
  local w = nil
  for _, t in ipairs(TEAMS) do
    if T[t].corr and (not w or T[t].corr < T[w].corr) then w = t end
  end
  if w then
    local o = 'a'
    if w == 'a' then o = 'b' end
    if closed or not T[o].pend or T[o].pend > T[w].corr then return 'guessed', w end
    return nil
  end
  if closed then return 'timeout', nil end
  return nil
end
-- Ends the round: the winner gets 1 point; round_end (scores: the roster, delta 1 for the winner's
-- players), players; after the match's last round match_end, the lobby, players. A round ended
-- while paused (P2-5a) leaves a paused break. Returns the round_end JSON.
local function finish_round(k, st, winner, now, breakMs, staleMs, channel, origin, matchRounds, perTeam)
  local points = {a = tonumber(st.scoreA or '0') or 0, b = tonumber(st.scoreB or '0') or 0}
  if winner then points[winner] = points[winner] + 1 end
  local list = {}
  local r = redis.call('HGETALL', k.roster) -- at most 8
  for i = 1, #r, 2 do
    local p = redis.call('HGET', k.players, r[i])
    if p and is_team(r[i + 1]) then table.insert(list, {id = r[i], p = cjson.decode(p), team = r[i + 1]}) end
  end
  table.sort(list, by_join)
  local parts = {}
  for _, e in ipairs(list) do
    local d = 0
    if e.team == winner then d = 1 end
    table.insert(parts, '{"playerId":' .. cjson.encode(e.id) .. ',"name":' .. cjson.encode(e.p.name) .. ',"score":' .. points[e.team] .. ',"delta":' .. d .. '}')
  end
  redis.call('HSET', k.state, 'phase', 'between', 'scoreA', points.a, 'scoreB', points.b)
  if st.paused == '1' then
    redis.call('HSET', k.state, 'pausedLeftMs', breakMs)
  else
    redis.call('HSET', k.state, 'deadlineMs', now + breakMs)
  end
  for _, t in ipairs(TEAMS) do redis.call('HSET', k.state, 'pend_' .. t, '', 'pendGone_' .. t, 0) end
  redis.call('DEL', k.pend_a, k.pend_b)
  local reason, w = 'timeout', 'null'
  if winner then reason, w = 'guessed', '"' .. winner .. '"' end
  local msg = '{"type":"round_end","round":' .. st.round .. ',"word":' .. cjson.encode(st.word) .. ',"reason":"' .. reason .. '","winner":' .. w
    .. ',"teamScores":{"a":' .. points.a .. ',"b":' .. points.b .. '},"scores":[' .. table.concat(parts, ',') .. ']}'
  publish(channel, origin, msg)
  publish_players(k, now, staleMs, channel, origin)
  if tonumber(st.matchRound or '0') >= matchRounds then
    local mw = 'null'
    if points.a > points.b then mw = '"a"' elseif points.b > points.a then mw = '"b"' end
    publish(channel, origin, '{"type":"match_end","winner":' .. mw .. ',"teamScores":{"a":' .. points.a .. ',"b":' .. points.b .. '}}')
    to_lobby(k, now, staleMs, perTeam)
    publish_players(k, now, staleMs, channel, origin)
  end
  return msg
end
`;

// The owner's tick for a drawing round (every 250 ms), in one step:
//   1. not while paused: a waiting snapshot whose ai:pending key is gone (answered and deleted,
//      dead-lettered, empty canvas, expired) for graceMs is given up (the answer, published before
//      the delete, had time to be judged), and the canvas is sent again in step 3;
//   2. the deadline (not while paused; not while holding: the AI circuit has not decided yet,
//      P2-5a): waiting snapshots are dropped, the smallest correct one (if any) wins, else timeout;
//   3. from aiDelayMs into the round, not while paused: each team's canvas, when it is not empty,
//      changed since the last snapshot, has no snapshot waiting, and its next slot (every
//      intervalMs) has come: SET ai:pending:{id}:{t} <seq> NX EX 5, XADD ai:snapshots;
//   4. settle.
// KEYS state players conn roster pend_a pend_b strokes_a strokes_b stream playing ; ARGV now holding
// breakMs staleMs channel origin ttl matchRounds maxPerTeam room roundMs aiDelayMs intervalMs graceMs.
// Returns {'end', round_end JSON, startedAt} when the round ended, else {'ok', snapshots sent}.
const LUA_TICK = `${EXPIRE_ALL}${COMMON}${JUDGING}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], roster = KEYS[4], pend_a = KEYS[5], pend_b = KEYS[6], playing = KEYS[10], room = ARGV[10]}
local now, staleMs, channel, origin = tonumber(ARGV[1]), tonumber(ARGV[4]), ARGV[5], ARGV[6]
local st, T = load_round(k)
if st.phase ~= 'drawing' then return {'ok', 0} end
local paused = st.paused == '1'
local pendKey = {a = KEYS[5], b = KEYS[6]}
-- 1. a snapshot whose key is gone for the grace is given up (never while paused: the AI is down,
-- the snapshot stays waiting, so the other team's later correct answer cannot win meanwhile)
for _, t in ipairs(TEAMS) do
  if T[t].pend and not paused then
    if redis.call('GET', pendKey[t]) ~= tostring(T[t].pend) then
      if T[t].gone == 0 then
        redis.call('HSET', KEYS[1], 'pendGone_' .. t, now)
      elseif now - T[t].gone >= tonumber(ARGV[14]) then
        redis.call('HSET', KEYS[1], 'pend_' .. t, '', 'pendGone_' .. t, 0, 'snap_' .. t, T[t].base, 'snapAt_' .. t, 0)
        T[t].pend = nil
        T[t].snap = T[t].base
        T[t].snapAt = 0
      end
    elseif T[t].gone ~= 0 then
      redis.call('HSET', KEYS[1], 'pendGone_' .. t, 0)
    end
  end
end
local function done(reason, winner)
  local msg = finish_round(k, st, winner, now, tonumber(ARGV[3]), staleMs, channel, origin, tonumber(ARGV[8]), tonumber(ARGV[9]))
  expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4]}, ARGV[7])
  return {'end', msg, st.startedAt or '0'}
end
-- 2. the deadline
local deadline = tonumber(st.deadlineMs or '0')
if not paused and now >= deadline then
  if ARGV[2] == '1' then return {'ok', 0} end
  local reason, winner = settle(T, true)
  return done(reason, winner)
end
-- 3. snapshots (a canvas given up above goes again right here, before settling: its earlier
-- canvas keeps its chance against the other team's later correct answer)
local sent = 0
if not paused and tonumber(ARGV[11]) - (deadline - now) >= tonumber(ARGV[12]) then
  local lists = {a = KEYS[7], b = KEYS[8]}
  local interval = tonumber(ARGV[13])
  for _, t in ipairs(TEAMS) do
    local x = T[t]
    if not x.pend and x.chg > x.snap and now >= x.snapAt and redis.call('LLEN', lists[t]) > 0 then
      if redis.call('SET', pendKey[t], x.chg, 'NX', 'EX', 5) then
        redis.call('XADD', KEYS[9], 'MAXLEN', '~', 10000, '*', 'room', ARGV[10], 'team', t, 'round', st.round, 'seq', x.chg, 'enqueuedAt', now)
        -- on a 1 s grid while it keeps up; when behind (idle canvas, slow answer) the grid restarts now
        local nextAt = x.snapAt + interval
        if x.snapAt == 0 or nextAt <= now then nextAt = now + interval end
        redis.call('HSET', KEYS[1], 'snap_' .. t, x.chg, 'pend_' .. t, x.chg, 'pendGone_' .. t, 0, 'snapAt_' .. t, nextAt)
        x.pend = x.chg
        sent = sent + 1
      end
    end
  end
end
-- 4. settle
local reason, winner = settle(T, false)
if reason then return done(reason, winner) end
return {'ok', sent}
`;

// An ai_guess, judged on any pod that receives it (idempotent). Ignored unless it is for this
// round's drawing phase and, unless paused, before the deadline (timeouts are the owner's). The
// snapshot it answers stops waiting; it counts when it saw the canvas after the round start /
// last clear (base < seq <= chg) and its top label equals the word (trimmed, case-insensitive).
// KEYS state players conn roster pend_a pend_b playing ; ARGV team round seq label now breakMs staleMs
// channel origin ttl matchRounds maxPerTeam room. Returns {'end', round_end JSON, startedAt} or {'ok'}.
const LUA_JUDGE = `${EXPIRE_ALL}${COMMON}${JUDGING}
local k = {state = KEYS[1], players = KEYS[2], conn = KEYS[3], roster = KEYS[4], pend_a = KEYS[5], pend_b = KEYS[6], playing = KEYS[7], room = ARGV[13]}
local t, now = ARGV[1], tonumber(ARGV[5])
if not is_team(t) then return {'ok'} end
local st, T = load_round(k)
if st.phase ~= 'drawing' or st.round ~= ARGV[2] then return {'ok'} end
if st.paused ~= '1' and now >= tonumber(st.deadlineMs or '0') then return {'ok'} end
local seq = tonumber(ARGV[3])
if T[t].pend == seq then
  redis.call('HSET', KEYS[1], 'pend_' .. t, '', 'pendGone_' .. t, 0)
  T[t].pend = nil
end
-- the answer is here: its pending key is done (only while it still holds this seq), so the next
-- snapshot need not wait for the worker's delete
local pk = KEYS[5]
if t == 'b' then pk = KEYS[6] end
if redis.call('GET', pk) == ARGV[3] then redis.call('DEL', pk) end
local function norm(s) return string.lower(string.match(s, '^%s*(.-)%s*$')) end
if seq > T[t].base and seq <= T[t].chg and norm(ARGV[4]) == norm(st.word or '') then
  if not T[t].corr or seq < T[t].corr then
    redis.call('HSET', KEYS[1], 'corr_' .. t, seq)
    T[t].corr = seq
  end
end
local reason, winner = settle(T, false)
if not reason then return {'ok'} end
local msg = finish_round(k, st, winner, now, tonumber(ARGV[6]), tonumber(ARGV[7]), ARGV[8], ARGV[9], tonumber(ARGV[11]), tonumber(ARGV[12]))
expire_room({KEYS[1], KEYS[2], KEYS[3], KEYS[4]}, ARGV[10])
return {'end', msg, st.startedAt or '0'}
`;

// Start the next round after the break. frozen = the AI is down, so the round starts paused.
// KEYS state seq cids strokes_a strokes_b pend_a pend_b ; ARGV round(ended) word1 word2 now roundMs
// aiDelayMs frozen matchRounds channel origin ttl
const LUA_START = `${EXPIRE_ALL}${COMMON}${NEW_ROUND}
local k = {state = KEYS[1], seq = KEYS[2], cids = KEYS[3], strokes_a = KEYS[4], strokes_b = KEYS[5], pend_a = KEYS[6], pend_b = KEYS[7]}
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
// break does not lead into a new round while the AI is down. The lobby has no timer, but its
// flag and ai_status follow too (a match started while paused starts frozen; joiners are told).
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
// KEYS state pending_a pending_b ; ARGV now channel origin minLeftMs graceMs. Returns 1 when it resumed the room.
// A resumed drawing round gets at least minLeftMs; the snapshots left by the outage are dropped and
// both canvases are sent again ("the AI guesses the latest canvas", architecture §6). In the lobby
// only the flag and the ai_status change.
const LUA_RESUME = `
local st = redis.call('HMGET', KEYS[1], 'paused', 'pausedLeftMs', 'phase', 'base_a', 'base_b')
if st[1] ~= '1' then return 0 end
local left = tonumber(st[2] or '0')
if st[3] == 'drawing' then
  left = math.max(left, tonumber(ARGV[4]))
  redis.call('DEL', KEYS[2], KEYS[3])
  -- a snapshot left waiting by the outage stays waiting (so the other team cannot win on it
  -- meanwhile) until the next tick gives it up and sends the canvas again in the same step
  local gone = tonumber(ARGV[1]) - tonumber(ARGV[5])
  redis.call('HSET', KEYS[1], 'snap_a', st[4] or '0', 'snap_b', st[5] or '0', 'snapAt_a', 0, 'snapAt_b', 0,
    'pendGone_a', gone, 'pendGone_b', gone)
end
redis.call('HSET', KEYS[1], 'paused', 0, 'pausedLeftMs', 0, 'deadlineMs', tonumber(ARGV[1]) + left)
redis.call('PUBLISH', ARGV[2], '{"origin":' .. ARGV[3] .. ',"msg":{"type":"ai_status","available":true}}')
return 1
`;

// What a join's state needs, read at one moment: the state, seq, the player's team as Redis has
// it now (it may have changed since the JOIN script: a start, a match end) and that team's canvas.
// KEYS state seq players strokes_a strokes_b ; ARGV playerId. Returns {state as a flat list, seq, team or '', strokes}.
const LUA_SNAPSHOT = `
local team = ''
local p = redis.call('HGET', KEYS[3], ARGV[1])
if p then
  local t = cjson.decode(p).team
  if t == 'a' or t == 'b' then team = t end
end
local strokes = {}
if team == 'a' then strokes = redis.call('LRANGE', KEYS[4], 0, -1) elseif team == 'b' then strokes = redis.call('LRANGE', KEYS[5], 0, -1) end
return {redis.call('HGETALL', KEYS[1]), redis.call('GET', KEYS[2]) or '0', team, strokes}
`;

// The owner lease, renewed every tick (250 ms) by each pod with a client in the room; the holder
// notes the time in room:{id}:beat. Taking over a lease nobody holds checks for a stalled round
// (D6). KEYS owner beat state stats ; ARGV pod leaseMs stallMs ttl.
// Returns {held, taken over, interrupted, gap ms (-1: none)}.
const LUA_LEASE = `${STALL}
local nowMs, ttl = redis_ms(), tonumber(ARGV[4])
local v = redis.call('GET', KEYS[1])
if v == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  redis.call('SET', KEYS[2], nowMs, 'EX', ttl)
  return {1, 0, 0, -1}
end
if v then return {0, 0, 0, -1} end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
local interrupted, gap = count_stall(KEYS[3], KEYS[4], KEYS[2], nowMs, tonumber(ARGV[3]))
redis.call('SET', KEYS[2], nowMs, 'EX', ttl)
return {1, 1, interrupted, gap}
`;
// Gives the lease up if this pod holds it. A pod shutting down keeps the beat (refreshed: the
// next owner takes over right after, nothing stalled), and so does a pod whose players left while
// others are still connected (to another pod); a room nobody is connected to any more deletes it
// (players coming back later did not see an interruption). Also called by a pod whose room
// emptied without holding the lease: when nobody holds it (players of two pods leaving at once)
// the beat goes too if nobody is connected; it is left alone otherwise.
// KEYS owner beat conn ; ARGV pod keep ttl now staleMs
const LUA_RELEASE = `${STALL}
local owner = redis.call('GET', KEYS[1])
if owner and owner ~= ARGV[1] then return 0 end
local connected = redis.call('ZCOUNT', KEYS[3], tonumber(ARGV[4]) - tonumber(ARGV[5]), '+inf') > 0
if owner then
  redis.call('DEL', KEYS[1])
  if ARGV[2] == '1' or connected then redis.call('SET', KEYS[2], redis_ms(), 'EX', ARGV[3]) else redis.call('DEL', KEYS[2]) end
  return 1
end
if ARGV[2] ~= '1' and not connected then redis.call('DEL', KEYS[2]) end
return 0
`;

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
  lobby: Script;
  snapshot: Script;
  addStroke: Script;
  clearCanvas: Script;
  chat: Script;
  tick: Script;
  judge: Script;
  startRound: Script;
  pause: Script;
  resume: Script;
  lease: Script;
  release: Script;
};

export function createStore(opts: { redisUrl: string; keyPrefix: string; pod: string; staleMs: number; strokeCap: number; pointsCap: number; aiDelayMs: number; abandonedMs: number; leaseMs: number; stallMs: number }) {
  const P = opts.keyPrefix;
  const k = {
    state: (r: string) => `${P}room:${r}:state`,
    strokes: (r: string, t: Team) => `${P}room:${r}:strokes:${t}`,
    seq: (r: string) => `${P}room:${r}:seq`,
    players: (r: string) => `${P}room:${r}:players`,
    conn: (r: string) => `${P}room:${r}:conn`,
    token: (r: string) => `${P}room:${r}:token`,
    cids: (r: string) => `${P}room:${r}:cids`,
    roster: (r: string) => `${P}room:${r}:roster`,
    owner: (r: string) => `${P}room:${r}:owner`,
    beat: (r: string) => `${P}room:${r}:beat`,
    interrupted: `${P}stats:rounds_interrupted`,
    pending: (r: string, t: Team) => `${P}ai:pending:${r}:${t}`,
    channel: (r: string) => `${P}room:${r}`,
    active: `${P}rooms:active`,
    playing: `${P}rooms:playing`,
    stream: `${P}ai:snapshots`,
    lastOk: `${P}ai:last_ok`,
  };
  const roomKeys = (r: string) => [k.state(r), k.strokes(r, 'a'), k.strokes(r, 'b'), k.seq(r), k.players(r), k.conn(r), k.token(r), k.cids(r), k.roster(r)];
  const origin = JSON.stringify(`game-server/${opts.pod}`);
  const cmd = new Redis(opts.redisUrl, { ...FAIL_FAST, connectionName: `${opts.pod}:cmd` }) as Scripted;
  // The subscriber keeps ioredis' default resubscribe-on-reconnect; messages published while
  // it was disconnected are lost, so the caller asks its clients to reconnect (replay).
  const sub = new Redis(opts.redisUrl, { lazyConnect: true, connectionName: `${opts.pod}:sub` });
  const scripts: Record<string, [string, number]> = {
    joinRoom: [LUA_JOIN, 13],
    leaveRoom: [LUA_LEAVE, 5],
    renewSeats: [LUA_RENEW, 6],
    playerList: [LUA_PLAYERS, 4],
    lobby: [LUA_LOBBY, 12],
    snapshot: [LUA_SNAPSHOT, 5],
    addStroke: [LUA_STROKE, 9],
    clearCanvas: [LUA_CLEAR, 9],
    chat: [LUA_CHAT, 2],
    tick: [LUA_TICK, 10],
    judge: [LUA_JUDGE, 7],
    startRound: [LUA_START, 7],
    pause: [LUA_PAUSE, 1],
    resume: [LUA_RESUME, 3],
    lease: [LUA_LEASE, 4],
    release: [LUA_RELEASE, 3],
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
    // Takes the seat: a team in the lobby (T1), the roster team during a match, else watching
    // (team null). Publishes the players list.
    // interrupted: this join found the match abandoned while its round was being played (D6).
    async join(room: string, playerId: string, name: string, token: string, now: number): Promise<{ result: 'ok'; team: Team | null; interrupted: boolean } | { result: 'full' }> {
      const r = (await cmd.joinRoom(k.state(room), k.players(room), k.conn(room), k.seq(room), k.active, k.strokes(room, 'a'), k.strokes(room, 'b'), k.cids(room), k.token(room), k.roster(room), k.playing, k.beat(room), k.interrupted,
        playerId, name, now, opts.staleMs, MAX_PLAYERS, ROOM_TTL_S, room, token, MAX_PER_TEAM, k.channel(room), origin, opts.abandonedMs, opts.stallMs)) as (string | number)[];
      return r[0] === 'ok' ? { result: 'ok', team: r[1] === 'a' || r[1] === 'b' ? r[1] : null, interrupted: Number(r[2]) === 1 } : { result: 'full' };
    },
    // Frees the seat if this connection holds it (then publishes the players list).
    async leave(room: string, playerId: string, token: string, now: number): Promise<boolean> {
      return Number(await cmd.leaveRoom(k.conn(room), k.token(room), k.state(room), k.players(room), k.roster(room), playerId, token, now, opts.staleMs, k.channel(room), origin)) === 1;
    },
    // The lobby: 1 done; -2 no room; -3 / -4 seat (as addStroke); -7 not in the lobby
    // (match_in_progress); -8 team_full; -9 not_host; -10 not_ready. words / roundMs / frozen: for start.
    async lobby(room: string, action: 'team' | 'ready' | 'start', playerId: string, token: string, now: number, value: string, words: [string, string], roundMs: number): Promise<number> {
      return Number(await cmd.lobby(k.state(room), k.players(room), k.conn(room), k.token(room), k.roster(room), k.seq(room), k.cids(room), k.strokes(room, 'a'), k.strokes(room, 'b'), k.pending(room, 'a'), k.pending(room, 'b'), k.playing,
        action, playerId, token, now, opts.staleMs, k.channel(room), origin, value, words[0], roundMs, opts.aiDelayMs, '0', MATCH_ROUNDS, MAX_PER_TEAM, ROOM_TTL_S, words[1], room));
    },
    // Everything a `state` message needs for a player, read in one script: the player's team now
    // (null: watching) and only that team's canvas. Strokes stay raw JSON strings.
    async snapshotForJoin(room: string, playerId: string) {
      const [flat, seq, team, strokes] = (await cmd.snapshot(k.state(room), k.seq(room), k.players(room), k.strokes(room, 'a'), k.strokes(room, 'b'), playerId)) as [string[], string, string, string[]];
      const st: Record<string, string> = {};
      for (let i = 0; i + 1 < flat.length; i += 2) st[flat[i]!] = flat[i + 1]!;
      return { state: parseState(st), seq: Number(seq), team: team === 'a' || team === 'b' ? (team as Team) : null, strokes };
    },
    async state(room: string): Promise<RoomState | null> {
      return parseState(await cmd.hgetall(k.state(room)));
    },
    // The listed players (connected, plus the roster during a match; oldest join first) and the host.
    async players(room: string, now: number): Promise<PlayerList> {
      const msg = JSON.parse((await cmd.playerList(k.state(room), k.players(room), k.conn(room), k.roster(room), now, opts.staleMs, k.channel(room), '0', origin)) as string) as PlayerList;
      return { players: msg.players, hostId: msg.hostId };
    },
    // Presence every 2 s for one room: renews the seats of connections still heard from (only
    // their own seats) and keeps every key of the room alive. Returns the tokens of connections
    // whose seat a newer connection of the same player took, and of those that lost it.
    async renew(room: string, conns: { playerId: string; token: string; lastHeard: number }[], now: number) {
      const args: (string | number)[] = [now, opts.staleMs, MAX_PLAYERS, MAX_PER_TEAM, k.channel(room), origin, room];
      for (const c of conns) args.push(c.playerId, c.token, c.lastHeard);
      const out = (await cmd.renewSeats(k.conn(room), k.token(room), k.players(room), k.state(room), k.roster(room), k.playing, ...args)) as string[];
      const m = cmd.multi();
      for (const key of roomKeys(room)) m.expire(key, ROOM_TTL_S);
      m.zadd(k.active, now, room);
      await m.exec();
      return {
        replaced: new Set(out.filter((s) => s.startsWith('r:')).map((s) => s.slice(2))),
        lost: new Set(out.filter((s) => s.startsWith('l:')).map((s) => s.slice(2))),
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
    async resume(room: string, now: number, minLeftMs: number, graceMs: number): Promise<boolean> {
      return Number(await cmd.resume(k.state(room), k.pending(room, 'a'), k.pending(room, 'b'), now, k.channel(room), origin, minLeftMs, graceMs)) === 1;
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
    // The owner's tick for a drawing round (LUA_TICK): pending snapshots given up, settle, the
    // deadline (holding: the AI circuit has not decided yet), snapshots. Returns the round_end
    // (already published) and the round's start time when the round ended.
    async tick(room: string, now: number, holding: boolean, breakMs: number, roundMs: number, intervalMs: number, graceMs: number) {
      const r = (await cmd.tick(k.state(room), k.players(room), k.conn(room), k.roster(room), k.pending(room, 'a'), k.pending(room, 'b'), k.strokes(room, 'a'), k.strokes(room, 'b'), k.stream, k.playing,
        now, holding ? '1' : '0', breakMs, opts.staleMs, k.channel(room), origin, ROOM_TTL_S, MATCH_ROUNDS, MAX_PER_TEAM, room, roundMs, opts.aiDelayMs, intervalMs, graceMs)) as [string, string | number, string?];
      return r[0] === 'end' ? { ended: { msg: JSON.parse(String(r[1])) as RoundEnd, startedAt: Number(r[2]) }, sent: 0 } : { ended: null, sent: Number(r[1]) };
    },
    // An ai_guess (any pod; LUA_JUDGE). Returns the round_end when it ended the round.
    async judge(room: string, team: string, round: number, seq: number, label: string, now: number, breakMs: number) {
      const r = (await cmd.judge(k.state(room), k.players(room), k.conn(room), k.roster(room), k.pending(room, 'a'), k.pending(room, 'b'), k.playing,
        team, round, seq, label, now, breakMs, opts.staleMs, k.channel(room), origin, ROOM_TTL_S, MATCH_ROUNDS, MAX_PER_TEAM, room)) as string[];
      return r[0] === 'end' ? { msg: JSON.parse(r[1]!) as RoundEnd, startedAt: Number(r[2]) } : null;
    },
    // The next round after the break (never while paused: the break waits for the AI).
    async startRound(room: string, endedRound: number, words: [string, string], now: number, roundMs: number) {
      return (await cmd.startRound(k.state(room), k.seq(room), k.cids(room), k.strokes(room, 'a'), k.strokes(room, 'b'), k.pending(room, 'a'), k.pending(room, 'b'),
        endedRound, words[0], words[1], now, roundMs, opts.aiDelayMs, '0', MATCH_ROUNDS, k.channel(room), origin, ROOM_TTL_S)) as number | null;
    },
    // held: this pod owns the room now; takenOver: it did not before (gapMs since the last
    // owner's renewal, -1 if none); interrupted: this takeover counted a stalled round (D6).
    async lease(room: string): Promise<{ held: boolean; takenOver: boolean; interrupted: boolean; gapMs: number }> {
      const r = (await cmd.lease(k.owner(room), k.beat(room), k.state(room), k.interrupted, opts.pod, opts.leaseMs, opts.stallMs, ROOM_TTL_S)) as number[];
      return { held: Number(r[0]) === 1, takenOver: Number(r[1]) === 1, interrupted: Number(r[2]) === 1, gapMs: Number(r[3]) };
    },
    // shuttingDown: keep the beat for the next owner; else (the room emptied here) delete it
    // unless players are still connected elsewhere.
    async release(room: string, shuttingDown: boolean) {
      await cmd.release(k.owner(room), k.beat(room), k.conn(room), opts.pod, shuttingDown ? '1' : '0', ROOM_TTL_S, Date.now(), opts.staleMs);
    },
    // D6: interrupted rounds counted by all pods together (tests, demo 4).
    async interruptedTotal(): Promise<number> {
      return Number((await cmd.get(k.interrupted)) ?? 0);
    },
    // I5: rooms with activity in the last 60 s (pruneActive forgets older ones).
    async activeRooms(now: number): Promise<number> {
      return cmd.zcount(k.active, now - 60_000, '+inf');
    },
    // I5 activeCanvases (KEDA, ADR-008): two canvases per room playing a match: added at start,
    // removed when it goes back to the lobby, refreshed by presence; a room whose players all left
    // drops out within 60 s.
    async activeCanvases(now: number): Promise<number> {
      return 2 * (await cmd.zcount(k.playing, now - 60_000, '+inf'));
    },
    async pruneActive(now: number) {
      await cmd.multi().zremrangebyscore(k.active, '-inf', now - ROOM_TTL_S * 1000).zremrangebyscore(k.playing, '-inf', now - 60_000).exec();
    },
    async quit() {
      // at most 2 s: the subscriber has an offline queue and no command timeout
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([Promise.allSettled([cmd.quit(), sub.quit()]), new Promise((r) => (timer = setTimeout(r, 2000)))]);
      clearTimeout(timer);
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
