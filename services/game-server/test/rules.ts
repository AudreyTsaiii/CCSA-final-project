// Team-mode rule tables (proto 2, design §10), written from lane B's mock (tools/mock-ws/src/server.js).
// test/unit.test.ts checks the pure functions in src/room.ts against them; the Redis tests check the
// Lua versions in src/store.ts against the same tables, so both always agree with the mock.
import type { Judged, Relay, Team, TurnCause } from '../src/room.ts';

// pickTeam(known, connected others per team) -> team | null (T1, room 8, team 4)
export const PICK_TEAM: { why: string; known: Team | null; others: Record<Team, number>; want: Team | null }[] = [
  { why: 'empty room: a', known: null, others: { a: 0, b: 0 }, want: 'a' },
  { why: 'tie goes to a', known: null, others: { a: 2, b: 2 }, want: 'a' },
  { why: 'smaller team', known: null, others: { a: 2, b: 1 }, want: 'b' },
  { why: 'smaller team a', known: null, others: { a: 1, b: 3 }, want: 'a' },
  { why: 'a full', known: null, others: { a: 4, b: 3 }, want: 'b' },
  { why: 'b full', known: null, others: { a: 3, b: 4 }, want: 'a' },
  { why: 'room full', known: null, others: { a: 4, b: 4 }, want: null },
  { why: 'reconnect keeps its team though b is smaller', known: 'a', others: { a: 3, b: 0 }, want: 'a' },
  { why: 'reconnect: its team full -> room_full, never switched', known: 'a', others: { a: 4, b: 1 }, want: null },
  { why: 'reconnect to b', known: 'b', others: { a: 0, b: 3 }, want: 'b' },
  { why: 'reconnect but 8 others connected', known: 'b', others: { a: 4, b: 4 }, want: null },
  { why: 'reconnect: own team 3, the other full', known: 'a', others: { a: 3, b: 4 }, want: 'a' },
  { why: 'new player, b has one more', known: null, others: { a: 0, b: 1 }, want: 'a' },
];

// startTurn(relay, index, cause, left players) -> relay | null (the mock's startTurn loop, T6)
export const START_TURN: { why: string; relay: Relay; index: number; cause: TurnCause; left: string[]; want: Relay | null }[] = [
  { why: 'next drawer is here', relay: { order: ['p1', 'p2', 'p3'], index: 0, cause: 'round_start' }, index: 1, cause: 'pass', left: [], want: { order: ['p1', 'p2', 'p3'], index: 1, cause: 'pass' } },
  { why: 'timeout to the last drawer', relay: { order: ['p1', 'p2'], index: 0, cause: 'round_start' }, index: 1, cause: 'timeout', left: [], want: { order: ['p1', 'p2'], index: 1, cause: 'timeout' } },
  { why: 'next drawer left: skipped', relay: { order: ['p1', 'p2', 'p3'], index: 0, cause: 'round_start' }, index: 1, cause: 'pass', left: ['p2'], want: { order: ['p1', 'p2', 'p3'], index: 2, cause: 'left' } },
  { why: 'current drawer left (re-start the same index)', relay: { order: ['p1', 'p2', 'p3'], index: 1, cause: 'pass' }, index: 1, cause: 'left', left: ['p2'], want: { order: ['p1', 'p2', 'p3'], index: 2, cause: 'left' } },
  { why: 'last drawer left: removed, previous drawer becomes last', relay: { order: ['p1', 'p2', 'p3'], index: 2, cause: 'timeout' }, index: 2, cause: 'left', left: ['p3'], want: { order: ['p1', 'p2'], index: 1, cause: 'left' } },
  { why: 'last two left: both removed, the first drawer becomes last', relay: { order: ['p1', 'p2', 'p3'], index: 1, cause: 'pass' }, index: 2, cause: 'timeout', left: ['p2', 'p3'], want: { order: ['p1'], index: 0, cause: 'left' } },
  { why: 'skipping lands on the last, who left: removed until a drawer still here', relay: { order: ['p1', 'p2', 'p3'], index: 0, cause: 'round_start' }, index: 1, cause: 'pass', left: ['p2', 'p3'], want: { order: ['p1'], index: 0, cause: 'left' } },
  { why: 'everyone left: no turn', relay: { order: ['p1', 'p2'], index: 0, cause: 'round_start' }, index: 0, cause: 'left', left: ['p1', 'p2'], want: null },
  { why: 'an earlier drawer and the last drawer left: only the tail is removed', relay: { order: ['p1', 'p2', 'p3'], index: 1, cause: 'pass' }, index: 2, cause: 'timeout', left: ['p1', 'p3'], want: { order: ['p1', 'p2'], index: 1, cause: 'left' } },
  { why: 'relay of one, the drawer left', relay: { order: ['p1'], index: 0, cause: 'round_start' }, index: 0, cause: 'left', left: ['p1'], want: null },
  { why: 'cause round_start kept when nobody left', relay: { order: ['p1', 'p2'], index: 0, cause: 'round_start' }, index: 0, cause: 'round_start', left: [], want: { order: ['p1', 'p2'], index: 0, cause: 'round_start' } },
];

// settle(closed, waiting submission seqs, judged submissions) -> outcome | null
export const SETTLE: { why: string; closed: boolean; waiting: number[]; judged: Judged[]; want: { reason: 'guessed'; winner: Team } | { reason: 'timeout'; winner: null } | null }[] = [
  { why: 'nothing yet', closed: false, waiting: [], judged: [], want: null },
  { why: 'wrong answer, round goes on', closed: false, waiting: [], judged: [{ team: 'a', seq: 5, correct: false }], want: null },
  { why: 'correct answer, nothing waiting', closed: false, waiting: [], judged: [{ team: 'b', seq: 9, correct: true }], want: { reason: 'guessed', winner: 'b' } },
  { why: 'correct answer but an earlier submission still waits', closed: false, waiting: [7], judged: [{ team: 'b', seq: 9, correct: true }], want: null },
  { why: 'a later submission waiting does not hold back an earlier correct one', closed: false, waiting: [12], judged: [{ team: 'a', seq: 9, correct: true }], want: { reason: 'guessed', winner: 'a' } },
  { why: 'two correct: the smaller seq wins even if answered later', closed: false, waiting: [], judged: [{ team: 'b', seq: 11, correct: true }, { team: 'a', seq: 8, correct: true }], want: { reason: 'guessed', winner: 'a' } },
  { why: 'deadline passed, nothing waiting, nothing correct: timeout', closed: true, waiting: [], judged: [{ team: 'a', seq: 4, correct: false }], want: { reason: 'timeout', winner: null } },
  { why: 'deadline passed, a submission still waits: undecided', closed: true, waiting: [6], judged: [], want: null },
  { why: 'deadline passed, a correct answer but an earlier submission still waits', closed: true, waiting: [7], judged: [{ team: 'b', seq: 9, correct: true }], want: null },
  { why: 'deadline passed, nothing submitted at all: timeout', closed: true, waiting: [], judged: [], want: { reason: 'timeout', winner: null } },
  { why: 'a waiting submission between two correct ones does not hold back the earliest', closed: false, waiting: [9], judged: [{ team: 'a', seq: 8, correct: true }, { team: 'b', seq: 11, correct: true }], want: { reason: 'guessed', winner: 'a' } },
  { why: 'deadline passed, the earlier submission was wrong: the later correct one wins', closed: true, waiting: [], judged: [{ team: 'a', seq: 7, correct: false }, { team: 'b', seq: 9, correct: true }], want: { reason: 'guessed', winner: 'b' } },
  { why: 'deadline passed, the waiting one was correct', closed: true, waiting: [], judged: [{ team: 'b', seq: 6, correct: true }], want: { reason: 'guessed', winner: 'b' } },
];
