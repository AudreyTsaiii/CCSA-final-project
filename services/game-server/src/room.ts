// Pure room rules. No I/O here; the store applies these atomically in Lua.
// proto 2 (team mode, design §10, as lane B's tools/mock-ws behaves): two teams, 20 s rounds of
// relay drawing, the earliest correct submission wins 1 point, 5 rounds per match. The team-mode
// rules are at the end of this file; the Lua scripts follow the same tables (test/rules.ts).
import { readFileSync } from 'node:fs';

export const MAX_PLAYERS = 8;
export const MAX_STROKES = 2000; // D10: strokes on one canvas (team mode: per canvas, a clear empties it, as the mock counts)
export const CONNECTED_TTL_MS = 6000; // a player counts as connected while seen within this (ping every 2 s)

// The game's word list = the model's categories (services/ai-inference/categories.txt, copied
// to src/words.txt for the image; `npm run lint` checks the copy).
export function loadWords(url = new URL('./words.txt', import.meta.url)): string[] {
  const words = readFileSync(url, 'utf8').split('\n').map((w) => w.trim()).filter(Boolean);
  if (words.length < 2) throw new Error('the word list needs at least 2 words');
  return words;
}

// A random word, never the same as the previous round's.
export function pickWord(words: readonly string[], previous: string | null, rng: () => number = Math.random): string {
  const pool = words.length > 1 ? words.filter((w) => w !== previous) : words;
  return pool[Math.floor(rng() * pool.length)] ?? pool[0]!;
}

// Score for a guessed round: 10 + whole seconds left (never negative).
export function guessScore(deadlineMs: number, nowMs: number): number {
  return 10 + Math.max(0, Math.floor((deadlineMs - nowMs) / 1000));
}

// design §3: the top guess matches the word case-insensitively.
export function isCorrectGuess(label: string, word: string): boolean {
  return label.trim().toLowerCase() === word.trim().toLowerCase();
}

export type Phase = 'drawing' | 'between';
// paused (P2-5a, AI circuit open): the timer of the phase is frozen at pausedLeftMs and
// deadlineMs is stale until it resumes.
export type RoomTimer = { round: number; phase: Phase; deadlineMs: number; paused?: boolean; pausedLeftMs?: number };

// What the room's owner must do now: end a drawing round on timeout, or start the next round
// after the break. Nothing while paused.
export function due(t: RoomTimer, nowMs: number): 'end' | 'start' | null {
  if (t.paused || nowMs < t.deadlineMs) return null;
  return t.phase === 'drawing' ? 'end' : 'start';
}

export function timeLeftMs(t: RoomTimer, nowMs: number): number {
  if (t.paused) return Math.max(0, t.pausedLeftMs ?? 0);
  return Math.max(0, t.deadlineMs - nowMs);
}

// design §3 / architecture §6: the AI is available while ai:last_ok exists and is younger than 5 s.
// The age of a heartbeat is measured by Redis, so no clock but this pod's matters: the key is
// written with EX 10 (I2), so it was written 10 s - PTTL ago. Without a usable TTL, a new value
// counts as written when this pod first saw it (or, for the first value seen, at the timestamp
// it carries, compared with wallNowMs). seenAt = the write, on the clock nowMs comes from: the
// caller passes a monotonic clock, because the wall clock can jump (WSL corrects it by ~1 s
// every ~30 s, which would make the circuit flap right after it opened).
export const AI_STALE_MS = 5000;
const HEARTBEAT_TTL_MS = 10_000; // I2: SET ai:last_ok <ms> EX 10
export type AiView = { value: string; seenAt: number } | null;
export function observeAi(prev: AiView, value: string | null, nowMs: number, pttlMs: number | null = null, wallNowMs = nowMs): AiView {
  if (value === null || !/^\d{1,15}$/.test(value)) return null;
  if (prev && prev.value === value) return prev;
  const ttlOk = pttlMs !== null && pttlMs > 0 && pttlMs <= HEARTBEAT_TTL_MS;
  const age = ttlOk ? HEARTBEAT_TTL_MS - pttlMs : prev ? 0 : wallNowMs - Number(value);
  return { value, seenAt: nowMs - Math.min(Math.max(0, age), HEARTBEAT_TTL_MS) };
}
export function aiOpen(view: AiView, nowMs: number): boolean {
  return view === null || nowMs - view.seenAt >= AI_STALE_MS;
}

// ---- team mode (proto 2, design §10; same behaviour as tools/mock-ws/src/server.js) ---------

export type Team = 'a' | 'b';
export const TEAMS: readonly Team[] = ['a', 'b'];
export const MAX_PER_TEAM = 4; // connected players per team (§10 Limits)
export const MATCH_ROUNDS = 5; // rounds per match
export const SUBMIT_GAP_MS = 3000; // at least this long between two submissions of a team
export const LEFT_GRACE_MS = 3000; // a drawer disconnected this long has left (T6); a blip has not
export const MATCH_BREAK_MS = 10_000; // break after match_end (T5); other breaks are cfg.breakMs

// T1: the team a joining player gets, or null when the room (8) or the player's team (4) is full.
// `others` counts the connected players of each team without the joining player. A reconnecting
// player keeps their team (`known`), even if the other team has fewer players; never switched.
export function pickTeam(known: Team | null, others: Record<Team, number>, maxPlayers = MAX_PLAYERS, maxPerTeam = MAX_PER_TEAM): Team | null {
  if (others.a + others.b >= maxPlayers) return null;
  if (known) return others[known] < maxPerTeam ? known : null;
  if (others.a >= maxPerTeam && others.b >= maxPerTeam) return null;
  if (others.a >= maxPerTeam) return 'b';
  if (others.b >= maxPerTeam) return 'a';
  return others.b < others.a ? 'b' : 'a';
}

// Fisher-Yates with the given random numbers in [0, 1). The Lua scripts get these numbers from the
// pod as arguments (no math.random there), so a Lua shuffle equals this one for the same numbers.
export function shuffle<T>(list: readonly T[], rng: () => number): T[] {
  const a = [...list];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [a[i], a[j]] = [a[j]!, a[i]!];
  }
  return a;
}

// The relay order of a team at round start: its connected players, shuffled, at most 4.
export function relayOrder(connected: readonly string[], rng: () => number): string[] {
  return shuffle(connected, rng).slice(0, MAX_PER_TEAM);
}

// How long turn `index` of an order of `length` drawers may last (`length` after startTurn removed the
// drawers who left, as the mock computes it after its splice): the round's share for every
// drawer but the last, who keeps the turn until the round ends (its time left).
export function turnDurationMs(length: number, index: number, roundMs: number, roundLeftMs: number): number {
  return index === length - 1 ? Math.max(0, roundLeftMs) : Math.floor(roundMs / length);
}

export type TurnCause = 'round_start' | 'pass' | 'timeout' | 'left';
export type Relay = { order: string[]; index: number; cause: TurnCause };

// Start turn `index` of the relay (the mock's startTurn): a drawer who has left is skipped
// (cause 'left'); if the last drawer has left, they leave the order, so the previous drawer
// still here becomes the last one (the submitter). Returns the new relay, or null when nobody
// is left to draw for the team this round.
export function startTurn(relay: Relay, index: number, cause: TurnCause, hasLeft: (playerId: string) => boolean): Relay | null {
  const order = [...relay.order];
  let i = index;
  let c = cause;
  while (i < order.length && hasLeft(order[i]!)) {
    c = 'left';
    if (i === order.length - 1) {
      order.splice(i, 1);
      i = order.length - 1;
      if (i < 0) break;
      if (!hasLeft(order[i]!)) break;
    } else {
      i += 1;
    }
  }
  if (order.length === 0 || i < 0) return null;
  return { order, index: i, cause: c };
}

export const isLastTurn = (r: Relay) => r.index === r.order.length - 1;

// A judged submission: its seq orders the submissions of both teams.
export type Judged = { team: Team; seq: number; correct: boolean };

// The round's outcome so far (the mock's settle): the winner is the team of the earliest correct
// submission (smallest seq), but only once no earlier submission still waits for its answer;
// after the deadline (closed), with nothing waiting and nothing correct, it is a timeout.
// Returns null while undecided.
export function settle(closed: boolean, waiting: readonly number[], judged: readonly Judged[]): { reason: 'guessed'; winner: Team } | { reason: 'timeout'; winner: null } | null {
  const correct = judged.filter((j) => j.correct).sort((x, y) => x.seq - y.seq)[0];
  if (correct && !waiting.some((seq) => seq < correct.seq)) return { reason: 'guessed', winner: correct.team };
  if (closed && waiting.length === 0) return { reason: 'timeout', winner: null };
  return null;
}

// The next round's place in the match: after the last round (or in a new room, 0) a new match
// starts with the team scores back to 0.
export function nextMatchRound(matchRound: number, matchRounds = MATCH_ROUNDS): { matchRound: number; newMatch: boolean } {
  return matchRound >= matchRounds || matchRound === 0 ? { matchRound: 1, newMatch: true } : { matchRound: matchRound + 1, newMatch: false };
}

// match_end: more points wins, equal points is a tie (null, no extra round).
export function matchWinner(scores: Record<Team, number>): Team | null {
  return scores.a > scores.b ? 'a' : scores.b > scores.a ? 'b' : null;
}

// The break after a round: longer after the last round of a match (T5).
export function breakAfterMs(matchRound: number, breakMs: number, matchRounds = MATCH_ROUNDS, matchBreakMs = MATCH_BREAK_MS): number {
  return matchRound >= matchRounds ? matchBreakMs : breakMs;
}
