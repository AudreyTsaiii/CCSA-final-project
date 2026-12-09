import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createPlayer, uuid, RESEND_MS, START_GRACE_MS } from '../src/autopilot.js';

const ME = uuid();
const OTHER = uuid();
const p = (playerId, team, ready, connected = true) => ({ playerId, name: 'x', team, score: 0, ready, connected });
const state = (phase, team, players, hostId = ME) => ({
  type: 'state', room: 'r', you: { playerId: ME, team }, hostId, round: 0, matchRound: 1, matchRounds: 5,
  phase, timeLeftMs: 0, aiDelayMs: 5000, paused: false, players, teamScores: { a: 0, b: 0 }, strokes: [], seq: 0,
});
function player(opts = {}) {
  let n = 0;
  return createPlayer({ playerId: ME, nextCid: () => `${ME}:${++n}`, now: 0, ...opts });
}

test('uuid matches the contract pattern (v4)', () => {
  for (let i = 0; i < 50; i++) assert.match(uuid(), /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});

test('join says proto 2; pings get the same t back', () => {
  const pl = player();
  assert.deepEqual(pl.join('r', 'n'), { type: 'join', proto: 2, room: 'r', name: 'n', playerId: ME });
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 42 }, 10), [{ type: 'pong', t: 42 }]);
});

test('stub (hello first): draws at once, no lobby', () => {
  const pl = player();
  assert.equal(pl.canDraw(), false);
  assert.deepEqual(pl.onMessage({ type: 'hello', pod: 'x', version: 'v' }, 10), []);
  assert.equal(pl.canDraw(), true);
  assert.equal(pl.state.server, 'stub');
});

test('lobby: ready once per second until the server shows it', () => {
  const pl = player({ roomSize: 2 });
  assert.deepEqual(pl.onMessage(state('waiting', 'a', [p(ME, 'a', false)], OTHER), 100), [{ type: 'ready', ready: true }]);
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', false)], hostId: OTHER }, 100 + RESEND_MS - 1), []);
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', false)], hostId: OTHER }, 100 + RESEND_MS), [{ type: 'ready', ready: true }]);
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', true)], hostId: OTHER }, 5000), []);
  assert.equal(pl.canDraw(), false, 'no drawing in the lobby');
});

test('host: start when all ready, both teams, room full; else after the grace period', () => {
  const pl = player({ roomSize: 3 });
  pl.onMessage(state('waiting', 'a', [p(ME, 'a', true)]), 1000);
  // Not everyone ready.
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', true), p(OTHER, 'b', false)], hostId: ME }, 1100), []);
  // All ready, both teams, but 2 of 3 and within the grace period.
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', true), p(OTHER, 'b', true)], hostId: ME }, 1200), []);
  // A disconnected player does not count; still waiting for the third.
  const third = uuid();
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', true), p(OTHER, 'b', true), p(third, 'a', false, false)], hostId: ME }, 1300), []);
  // Room full and everyone ready: start.
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', true), p(OTHER, 'b', true), p(third, 'a', true)], hostId: ME }, 1400), [{ type: 'start' }]);
  // Not again within a second (e.g. not_ready from a race), then again.
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 1 }, 1500), [{ type: 'pong', t: 1 }]);
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 2 }, 1400 + RESEND_MS), [{ type: 'pong', t: 2 }, { type: 'start' }]);

  // A short room: the host starts on a ping once the grace period has passed.
  const short = player({ roomSize: 6 });
  short.onMessage(state('waiting', 'a', [p(ME, 'a', true), p(OTHER, 'b', true)]), 0);
  assert.deepEqual(short.onMessage({ type: 'ping', t: 3 }, START_GRACE_MS - 1), [{ type: 'pong', t: 3 }]);
  assert.deepEqual(short.onMessage({ type: 'ping', t: 4 }, START_GRACE_MS), [{ type: 'pong', t: 4 }, { type: 'start' }]);

  // One team only: never.
  const alone = player({ roomSize: 1 });
  alone.onMessage(state('waiting', 'a', [p(ME, 'a', true)]), 0);
  assert.deepEqual(alone.onMessage({ type: 'ping', t: 5 }, 60_000), [{ type: 'pong', t: 5 }]);
});

test('a match: draw while drawing, not between rounds; back to ready after match_end', () => {
  const pl = player();
  pl.onMessage(state('waiting', 'b', [p(ME, 'b', true)], OTHER), 0);
  pl.onMessage({ type: 'round_start', round: 1, matchRound: 1, matchRounds: 5, word: 'cat', durationMs: 35000, aiDelayMs: 5000 }, 10);
  assert.equal(pl.canDraw(), true);
  assert.equal(pl.state.matchStarts, 1);
  pl.onMessage({ type: 'round_end', round: 1, word: 'cat', reason: 'timeout', winner: null, teamScores: { a: 0, b: 0 }, scores: [] }, 20);
  assert.equal(pl.canDraw(), false);
  pl.onMessage({ type: 'round_start', round: 2, matchRound: 2, matchRounds: 5, word: 'dog', durationMs: 35000, aiDelayMs: 5000 }, 30);
  assert.equal(pl.state.matchStarts, 1);
  pl.onMessage({ type: 'round_end', round: 2, word: 'dog', reason: 'guessed', winner: 'b', teamScores: { a: 0, b: 1 }, scores: [] }, 40);
  pl.onMessage({ type: 'players', players: [p(ME, 'b', false)], hostId: OTHER }, 41);
  // match_end: the lobby again, ready right away (the players message before it is stale).
  assert.deepEqual(pl.onMessage({ type: 'match_end', winner: 'b', teamScores: { a: 0, b: 1 } }, 42), [{ type: 'ready', ready: true }]);
});

test('joined during a match: watch (no drawing), get a team and ready in the next lobby', () => {
  const pl = player();
  pl.onMessage(state('drawing', null, [p(OTHER, 'a', false), p(ME, null, false)], OTHER), 0);
  assert.equal(pl.canDraw(), false);
  pl.onMessage({ type: 'match_end', winner: null, teamScores: { a: 0, b: 0 } }, 10);
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(OTHER, 'a', false), p(ME, 'b', false)], hostId: OTHER }, 10 + RESEND_MS), [{ type: 'ready', ready: true }]);
  assert.equal(pl.state.team, 'b');
});

test('too_large while drawing: clear the canvas (once per second), with a fresh cid', () => {
  const pl = player();
  pl.onMessage(state('drawing', 'a', [p(ME, 'a', false)], OTHER), 0);
  assert.deepEqual(pl.onMessage({ type: 'error', code: 'too_large', message: 'm' }, 100), [{ type: 'clear', cid: `${ME}:1` }]);
  assert.deepEqual(pl.onMessage({ type: 'error', code: 'too_large', message: 'm' }, 200), []);
  assert.deepEqual(pl.state.errors, { too_large: 2 });
});

test('match start: the players reset that comes just before round_start sends no ready', () => {
  // The game-server resets everyone's ready and publishes players, then round_start (store.ts).
  const pl = player({ roomSize: 2 });
  pl.onMessage(state('waiting', 'a', [p(ME, 'a', true), p(OTHER, 'b', true)], OTHER), 0);
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', false), p(OTHER, 'b', false)], hostId: OTHER }, 100), []);
  pl.onMessage({ type: 'round_start', round: 1, matchRound: 1, matchRounds: 5, word: 'cat', durationMs: 35000, aiDelayMs: 5000 }, 101);
  assert.equal(pl.canDraw(), true);
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 1 }, 100 + RESEND_MS), [{ type: 'pong', t: 1 }], 'no ready during the match');
});

test('a team switch resets ready: ready again once the hold is over', () => {
  const pl = player({ roomSize: 3 });
  pl.onMessage(state('waiting', 'a', [p(ME, 'a', true), p(OTHER, 'b', true)], OTHER), 0);
  // Someone switched team: everyone's ready is false, and no round_start follows.
  assert.deepEqual(pl.onMessage({ type: 'players', players: [p(ME, 'a', false), p(OTHER, 'a', false)], hostId: OTHER }, 100), []);
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 1 }, 100 + RESEND_MS - 1), [{ type: 'pong', t: 1 }]);
  assert.deepEqual(pl.onMessage({ type: 'ping', t: 2 }, 100 + RESEND_MS), [{ type: 'pong', t: 2 }, { type: 'ready', ready: true }]);
});
