// Pure room rules (design §9): 60 s rounds, 5 s break, 8 players, a guessed round gives every
// connected player 10 + whole seconds left. No I/O here; the store applies these atomically.
import { readFileSync } from 'node:fs';

export const MAX_PLAYERS = 8;
export const MAX_STROKES = 2000; // D10: strokes accepted per round (a clear does not reset the count)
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
