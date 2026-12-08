// Pure guess generation: the top 3, best first (contracts: s2c_ai_guess).
import { LABELS } from './labels.js';

// Round down, so the order is kept and the three never sum to more than 1.
const round3 = (x) => Math.floor(x * 1000) / 1000;

// pick n distinct labels from `pool` that are not `exclude`. Compared case-insensitively,
// as the game-server compares the top guess with the word (design §3).
function pick(pool, n, exclude, rng) {
  const ex = exclude?.toLowerCase();
  const left = pool.filter((l) => l.toLowerCase() !== ex);
  const out = [];
  while (out.length < n && left.length > 0) {
    out.push(left.splice(Math.floor(rng() * left.length), 1)[0]);
  }
  return out;
}

// Three non-increasing confidences in 0..1 that sum to at most 1.
export function confidences(rng) {
  const raw = [rng(), rng(), rng()].map((x) => x + 1e-6).sort((a, b) => b - a);
  const total = 0.5 + 0.5 * rng(); // the three together cover 50-100 % of the probability
  const sum = raw[0] + raw[1] + raw[2];
  return raw.map((x) => round3((x / sum) * total));
}

// The guess list for one snapshot. With probability pCorrect the secret word is the top
// guess; otherwise no guess is the word (so the outcome is decided by pCorrect alone).
// word may be null (room state missing): then the guess is always wrong.
export function makeGuesses({ word, pCorrect, rng = Math.random, labels = LABELS }) {
  const correct = word != null && rng() < pCorrect;
  const names = correct ? [word, ...pick(labels, 2, word, rng)] : pick(labels, 3, word, rng);
  const conf = confidences(rng);
  return names.map((label, i) => ({ label, confidence: conf[i] }));
}
