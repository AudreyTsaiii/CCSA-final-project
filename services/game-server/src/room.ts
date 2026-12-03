// Pure room rules. No I/O here; the store applies these atomically in Lua.
// proto 2 (team mode as revised by C on PR #2): two teams draw the same word on their own
// canvases, the AI guesses each canvas every second, the earliest correct canvas wins 1 point,
// 5 rounds per match, a lobby between matches. The Lua scripts follow the same rules (test/rules.ts).
import { readFileSync } from 'node:fs';

export const MAX_PLAYERS = 8;
export const MAX_STROKES = 2000; // D10: strokes on one canvas (a clear empties it)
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

// design §3: the top guess matches the word case-insensitively.
export function isCorrectGuess(label: string, word: string): boolean {
  return label.trim().toLowerCase() === word.trim().toLowerCase();
}

export type Phase = 'waiting' | 'drawing' | 'between';
// paused (P2-5a, AI circuit open): the timer of the phase is frozen at pausedLeftMs and
// deadlineMs is stale until it resumes.
export type RoomTimer = { round: number; phase: Phase; deadlineMs: number; paused?: boolean; pausedLeftMs?: number };

// What the room's owner must do now: end a drawing round on timeout, or start the next round
// after the break. Nothing while paused or in the lobby (the host starts a match).
export function due(t: RoomTimer, nowMs: number): 'end' | 'start' | null {
  if (t.paused || t.phase === 'waiting' || nowMs < t.deadlineMs) return null;
  return t.phase === 'drawing' ? 'end' : 'start';
}

export function timeLeftMs(t: RoomTimer, nowMs: number): number {
  if (t.phase === 'waiting') return 0;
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


// ---- team mode (proto 2 as revised by C on PR #2: the whole team draws, the AI guesses each
// team's canvas every second from aiDelayMs on, lobby with ready / host / start) ---------------

export type Team = 'a' | 'b';
export const TEAMS: readonly Team[] = ['a', 'b'];
export const MAX_PER_TEAM = 4; // connected players per team
export const MATCH_ROUNDS = 5; // rounds per match
export const MAX_POINTS = 30_000; // points per canvas (PR #1 Q12; provisional until lane B measures the raster time)
export const ABANDONED_MS = 30_000; // a match nobody is connected to, past its deadline this long, goes back to the lobby

// T1 in the lobby: the player's known team if it has room, else the team with fewer connected
// players (a on a tie); null when both teams (or the room) are full. `others` counts the
// connected players of each team without the joining player.
export function pickTeam(known: Team | null, others: Record<Team, number>, maxPlayers = MAX_PLAYERS, maxPerTeam = MAX_PER_TEAM): Team | null {
  if (others.a + others.b >= maxPlayers) return null;
  if (known && others[known] < maxPerTeam) return known;
  if (others.a >= maxPerTeam && others.b >= maxPerTeam) return null;
  if (others.a >= maxPerTeam) return 'b';
  if (others.b >= maxPerTeam) return 'a';
  return others.b < others.a ? 'b' : 'a';
}

export type LobbyPlayer = { playerId: string; team: Team | null; ready: boolean; since: number; connected: boolean };

// The host: the connected player who joined first (ties by playerId), or null.
export function hostOf(players: readonly LobbyPlayer[]): string | null {
  let best: LobbyPlayer | null = null;
  for (const p of players) {
    if (!p.connected) continue;
    if (!best || p.since < best.since || (p.since === best.since && p.playerId < best.playerId)) best = p;
  }
  return best ? best.playerId : null;
}

// Whether the host may start: every connected player is ready and each team has one.
export function canStart(players: readonly LobbyPlayer[]): boolean {
  const on = players.filter((p) => p.connected);
  return on.every((p) => p.ready) && TEAMS.every((t) => on.some((p) => p.team === t));
}

// The round's outcome so far. corr: each team's smallest correct snapshot seq (null: none yet);
// pend: each team's snapshot still waiting for the AI (null: none). The team with the smaller
// correct seq wins once the other team has no smaller snapshot still waiting; at the deadline
// (closed) waiting snapshots are dropped. Returns null while undecided.
export function settle(corr: Record<Team, number | null>, pend: Record<Team, number | null>, closed: boolean): { reason: 'guessed'; winner: Team } | { reason: 'timeout'; winner: null } | null {
  let winner: Team | null = null;
  for (const t of TEAMS) {
    const c = corr[t];
    if (c !== null && (winner === null || c < corr[winner]!)) winner = t;
  }
  if (winner !== null) {
    const other: Team = winner === 'a' ? 'b' : 'a';
    const p = pend[other];
    if (closed || p === null || p > corr[winner]!) return { reason: 'guessed', winner };
    return null;
  }
  return closed ? { reason: 'timeout', winner: null } : null;
}

// Whether the AI may guess yet: aiDelayMs of the round have passed (time left counts down from roundMs).
export function aiMayGuess(leftMs: number, roundMs: number, aiDelayMs: number): boolean {
  return roundMs - leftMs >= aiDelayMs;
}

// match_end: more points wins, equal points is a tie (null, no extra round).
export function matchWinner(scores: Record<Team, number>): Team | null {
  return scores.a > scores.b ? 'a' : scores.b > scores.a ? 'b' : null;
}
