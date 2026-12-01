// Wrong-guess labels: the game's word list = the model's categories (I3,
// services/ai-inference/categories.txt), so the fake's guesses look like the real worker's.
import { readFileSync } from 'node:fs';

export const LABELS = readFileSync(new URL('../../../services/ai-inference/categories.txt', import.meta.url), 'utf8')
  .split('\n')
  .map((w) => w.trim())
  .filter(Boolean);
