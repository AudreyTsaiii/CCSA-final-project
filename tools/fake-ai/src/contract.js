// Validation against contracts/ (the sender validates what it sends, contracts/README.md).
import { readFileSync } from 'node:fs';
import Ajv2020 from 'ajv/dist/2020.js';

const BASE = 'https://drawguess.local/contracts/';
const FILES = ['ws-protocol.schema.json', 'ai-stream.schema.json'];

const ajv = new Ajv2020({ strict: true, allErrors: true });
for (const f of FILES) {
  ajv.addSchema(JSON.parse(readFileSync(new URL(`../../../contracts/${f}`, import.meta.url), 'utf8')));
}

function validator(ref) {
  const v = ajv.getSchema(BASE + ref);
  if (!v) throw new Error(`no schema definition ${ref}`);
  return (value) => (v(value) ? null : ajv.errorsText(v.errors));
}

// Each returns null when valid, else a readable error.
export const checkSnapshotEntry = validator('ai-stream.schema.json#/$defs/snapshotEntry');
export const checkGuessEnvelope = validator('ai-stream.schema.json#/$defs/aiGuessEnvelope');
