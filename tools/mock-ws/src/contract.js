// Validation against contracts/ws-protocol.schema.json (the sender validates what it sends,
// contracts/README.md). Receivers are lenient: unknown fields are dropped, unknown types ignored.
import { readFileSync } from 'node:fs';
import Ajv2020 from 'ajv/dist/2020.js';

const BASE = 'https://drawguess.local/contracts/ws-protocol.schema.json#/$defs/';
const schema = JSON.parse(
  readFileSync(new URL('../../../contracts/ws-protocol.schema.json', import.meta.url), 'utf8'),
);

const strict = new Ajv2020({ strict: true, allErrors: true });
strict.addSchema(schema);
// removeAdditional: true (never 'all'), per contracts/README.md "Lenient for receivers"
const lenient = new Ajv2020({ strict: true, allErrors: true, removeAdditional: true });
lenient.addSchema(schema);

export const CLIENT_TYPES = ['join', 'stroke', 'clear', 'chat', 'pong', 'pass', 'submit'];
export const PROTO = 2;
export const SERVER_TYPES = [
  'state', 'stroke', 'clear', 'chat', 'players', 'round_start', 'round_end',
  'ai_guess', 'ai_status', 'ping', 'reconnect', 'error', 'turn', 'submitted', 'match_end',
];

function get(ajv, def) {
  const v = ajv.getSchema(BASE + def);
  if (!v) throw new Error(`no schema definition ${def}`);
  return v;
}

/** null when `msg` is a valid server message, else a readable error. */
export function checkServerMessage(msg) {
  if (!SERVER_TYPES.includes(msg?.type)) return `unknown server message type ${msg?.type}`;
  const v = get(strict, `s2c_${msg.type}`);
  return v(msg) ? null : `${msg.type}: ${strict.errorsText(v.errors)}`;
}

/**
 * Parse a client message the lenient way. Returns {msg} (unknown fields dropped),
 * {ignore: true} for an unknown type, or {error, code} for an invalid message.
 */
export function parseClientMessage(text) {
  let msg;
  try {
    msg = JSON.parse(text);
  } catch {
    return { error: 'not JSON', code: 'bad_message' };
  }
  if (msg === null || typeof msg !== 'object' || Array.isArray(msg)) {
    return { error: 'not a JSON object', code: 'bad_message' };
  }
  if (typeof msg.type !== 'string' || !CLIENT_TYPES.includes(msg.type)) return { ignore: true };
  if (msg.type === 'join' && msg.proto !== PROTO) {
    return { error: `unsupported proto ${JSON.stringify(msg.proto)}`, code: 'unsupported_protocol' };
  }
  const v = get(lenient, `c2s_${msg.type}`);
  if (!v(msg)) return { error: `${msg.type}: ${lenient.errorsText(v.errors)}`, code: 'bad_message' };
  return { msg };
}
