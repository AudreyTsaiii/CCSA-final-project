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
export type RoomTimer = { round: number; phase: Phase; deadlineMs: number };

// What the room's owner must do now: end a drawing round on timeout, or start the next round
// after the break.
export function due(t: RoomTimer, nowMs: number): 'end' | 'start' | null {
  if (nowMs < t.deadlineMs) return null;
  return t.phase === 'drawing' ? 'end' : 'start';
}

export function timeLeftMs(t: RoomTimer, nowMs: number): number {
  return Math.max(0, t.deadlineMs - nowMs);
}
