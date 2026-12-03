// Team-mode rule tables (proto 2 as revised by C on PR #2), written from C's rules.
// test/unit.test.ts checks the pure functions in src/room.ts against them; test/redis.test.ts checks
// the Lua versions in src/store.ts against the same tables (PICK_TEAM now; the others as their Lua
// versions arrive in stages 2 and 3), so both agree.
import type { LobbyPlayer, Team } from '../src/room.ts';

// pickTeam(known, connected others per team) -> team | null (lobby T1, room 8, team 4)
export const PICK_TEAM: { why: string; known: Team | null; others: Record<Team, number>; want: Team | null }[] = [
  { why: 'empty room: a', known: null, others: { a: 0, b: 0 }, want: 'a' },
  { why: 'tie goes to a', known: null, others: { a: 2, b: 2 }, want: 'a' },
  { why: 'smaller team', known: null, others: { a: 2, b: 1 }, want: 'b' },
  { why: 'smaller team a', known: null, others: { a: 1, b: 3 }, want: 'a' },
  { why: 'a full', known: null, others: { a: 4, b: 3 }, want: 'b' },
  { why: 'b full', known: null, others: { a: 3, b: 4 }, want: 'a' },
  { why: 'room full', known: null, others: { a: 4, b: 4 }, want: null },
  { why: 'reconnect keeps its team though b is smaller', known: 'a', others: { a: 3, b: 0 }, want: 'a' },
  { why: 'reconnect: its team full -> the other team (switching is allowed in the lobby)', known: 'a', others: { a: 4, b: 1 }, want: 'b' },
  { why: 'reconnect to b', known: 'b', others: { a: 0, b: 3 }, want: 'b' },
  { why: 'reconnect but 8 others connected', known: 'b', others: { a: 4, b: 4 }, want: null },
  { why: 'reconnect: own team 3, the other full', known: 'a', others: { a: 3, b: 4 }, want: 'a' },
  { why: 'new player, b has one more', known: null, others: { a: 0, b: 1 }, want: 'a' },
];

const p = (playerId: string, team: Team | null, ready: boolean, since: number, connected = true): LobbyPlayer => ({ playerId, team, ready, since, connected });

// hostOf(players) -> playerId | null
export const HOST: { why: string; players: LobbyPlayer[]; want: string | null }[] = [
  { why: 'nobody', players: [], want: null },
  { why: 'the first to join', players: [p('p2', 'a', false, 20), p('p1', 'b', false, 10)], want: 'p1' },
  { why: 'the first one left: the next', players: [p('p1', 'a', false, 10, false), p('p2', 'b', false, 20), p('p3', 'a', false, 30)], want: 'p2' },
  { why: 'same join time: smaller playerId', players: [p('p9', 'a', false, 10), p('p3', 'b', false, 10)], want: 'p3' },
  { why: 'nobody connected', players: [p('p1', 'a', false, 10, false)], want: null },
  { why: 'a watcher can be host', players: [p('p1', null, false, 5), p('p2', 'a', false, 9)], want: 'p1' },
];

// canStart(players) -> boolean
export const CAN_START: { why: string; players: LobbyPlayer[]; want: boolean }[] = [
  { why: 'everyone ready, both teams', players: [p('p1', 'a', true, 1), p('p2', 'b', true, 2)], want: true },
  { why: 'one not ready', players: [p('p1', 'a', true, 1), p('p2', 'b', false, 2)], want: false },
  { why: 'only team a', players: [p('p1', 'a', true, 1), p('p2', 'a', true, 2)], want: false },
  { why: 'alone', players: [p('p1', 'a', true, 1)], want: false },
  { why: 'a disconnected player does not count', players: [p('p1', 'a', true, 1), p('p2', 'b', true, 2), p('p3', 'b', false, 3, false)], want: true },
  { why: 'the only b player is disconnected', players: [p('p1', 'a', true, 1), p('p2', 'b', true, 2, false)], want: false },
];

type Outcome = { reason: 'guessed'; winner: Team } | { reason: 'timeout'; winner: null } | null;
const none = { a: null, b: null };
// settle(smallest correct seq per team, waiting snapshot seq per team, deadline passed) -> outcome | null
export const SETTLE: { why: string; corr: Record<Team, number | null>; pend: Record<Team, number | null>; closed: boolean; want: Outcome }[] = [
  { why: 'nothing yet', corr: none, pend: none, closed: false, want: null },
  { why: 'snapshots waiting, nothing correct', corr: none, pend: { a: 5, b: 6 }, closed: false, want: null },
  { why: 'correct, nothing waiting', corr: { a: null, b: 9 }, pend: none, closed: false, want: { reason: 'guessed', winner: 'b' } },
  { why: 'correct, but the other team has an earlier snapshot waiting', corr: { a: null, b: 9 }, pend: { a: 7, b: null }, closed: false, want: null },
  { why: 'correct, the other team waits with a later snapshot', corr: { a: 9, b: null }, pend: { a: null, b: 12 }, closed: false, want: { reason: 'guessed', winner: 'a' } },
  { why: 'own later snapshot waiting does not matter', corr: { a: 9, b: null }, pend: { a: 14, b: null }, closed: false, want: { reason: 'guessed', winner: 'a' } },
  { why: 'both correct: the smaller seq wins', corr: { a: 8, b: 11 }, pend: none, closed: false, want: { reason: 'guessed', winner: 'a' } },
  { why: 'both correct, b smaller', corr: { a: 15, b: 11 }, pend: none, closed: false, want: { reason: 'guessed', winner: 'b' } },
  { why: 'deadline, nothing correct: timeout', corr: none, pend: none, closed: true, want: { reason: 'timeout', winner: null } },
  { why: 'deadline, snapshots still waiting are dropped: timeout', corr: none, pend: { a: 6, b: 4 }, closed: true, want: { reason: 'timeout', winner: null } },
  { why: 'deadline, correct but an earlier snapshot waited: dropped, the correct one wins', corr: { a: null, b: 9 }, pend: { a: 7, b: null }, closed: true, want: { reason: 'guessed', winner: 'b' } },
];
