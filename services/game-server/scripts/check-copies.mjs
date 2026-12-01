// `npm run lint`: the copies the image needs (build context is services/game-server only)
// must be identical to their sources. Fix with the cp commands printed on failure.
import { readFileSync } from 'node:fs';

const here = new URL('../', import.meta.url);
const pairs = [
  ['src/contracts/ws-protocol.schema.json', '../../contracts/ws-protocol.schema.json'],
  ['src/contracts/ai-stream.schema.json', '../../contracts/ai-stream.schema.json'],
  ['src/words.txt', '../ai-inference/categories.txt'],
];
let bad = 0;
for (const [copy, source] of pairs) {
  const a = readFileSync(new URL(copy, here));
  const b = readFileSync(new URL(source, here));
  if (!a.equals(b)) {
    console.error(`FAIL ${copy} differs from ${source}: cp ${source} ${copy} (in services/game-server)`);
    bad++;
  }
}
if (bad) process.exit(1);
console.log(`copies ok: ${pairs.map((p) => p[0]).join(', ')}`);
