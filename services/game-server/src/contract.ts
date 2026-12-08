// I1 messages checked against contracts/ (copies in src/contracts/, kept identical by
// `npm run lint`: the image's build context is services/game-server only).
//   - incoming: lenient receiver (contracts/README.md): a known type is looked up in a fixed
//     list, unknown fields are dropped with removeAdditional: true (never 'all'), never through
//     a oneOf; unknown types are ignored
//   - outgoing: strict check, used by the tests on everything the server sends
import { readFileSync } from 'node:fs';
import { Ajv2020 } from 'ajv/dist/2020.js';

export const MAX_FRAME_BYTES = 16 * 1024; // I1: one text frame is at most 16 KB
const BASE = 'https://drawguess.local/contracts/';
const FILES = ['ws-protocol.schema.json', 'ai-stream.schema.json'];
const CLIENT_TYPES = ['join', 'stroke', 'clear', 'chat', 'pong', 'ready', 'start', 'team'] as const; // proto 2
export type ClientType = (typeof CLIENT_TYPES)[number];

function load(opts: object): Ajv2020 {
  const ajv = new Ajv2020({ strict: true, allErrors: false, ...opts });
  for (const f of FILES) ajv.addSchema(JSON.parse(readFileSync(new URL(`./contracts/${f}`, import.meta.url), 'utf8')));
  return ajv;
}
const lenient = load({ removeAdditional: true });
const strict = load({ allErrors: true });

export type Join = { type: 'join'; proto: 2; room: string; name: string; playerId: string; lastSeq?: number };
export type Stroke = { type: 'stroke'; cid: string; points: [number, number][]; color: string; width: number };
export type Clear = { type: 'clear'; cid: string };
export type Chat = { type: 'chat'; text: string };
export type Pong = { type: 'pong'; t: number };
export type Ready = { type: 'ready'; ready: boolean };
export type Start = { type: 'start' };
export type TeamMsg = { type: 'team'; team: 'a' | 'b' };
export type ClientMessage = Join | Stroke | Clear | Chat | Pong | Ready | Start | TeamMsg;

export type Parsed =
  | { ok: true; msg: ClientMessage }
  | { ok: false; ignore: true; type: string }
  | { ok: false; ignore?: false; code: 'bad_message' | 'unsupported_protocol' | 'too_large'; message: string };

const short = (s: string) => (s.length > 200 ? `${s.slice(0, 197)}...` : s);

export function parseClient(text: string): Parsed {
  if (Buffer.byteLength(text) > MAX_FRAME_BYTES) return { ok: false, code: 'too_large', message: `frames are at most ${MAX_FRAME_BYTES} bytes` };
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch {
    return { ok: false, code: 'bad_message', message: 'not JSON' };
  }
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return { ok: false, code: 'bad_message', message: 'a message is a JSON object' };
  const type = (raw as { type?: unknown }).type;
  if (typeof type !== 'string') return { ok: false, code: 'bad_message', message: 'type must be a string' };
  if (!(CLIENT_TYPES as readonly string[]).includes(type)) return { ok: false, ignore: true, type: short(type) };
  if (type === 'join' && (raw as { proto?: unknown }).proto !== 2) {
    return { ok: false, code: 'unsupported_protocol', message: 'proto must be 2 (team mode)' };
  }
  const validate = lenient.getSchema(`${BASE}ws-protocol.schema.json#/$defs/c2s_${type}`);
  if (!validate) throw new Error(`no schema for c2s_${type}`);
  if (!validate(raw)) return { ok: false, code: 'bad_message', message: short(`${type}: ${lenient.errorsText(validate.errors)}`) };
  return { ok: true, msg: raw as ClientMessage };
}

// Lenient reading of a server message received over Pub/Sub (from another pod or a worker):
// a known type with its unknown fields dropped, or null (unknown type or invalid).
const SERVER_TYPES = ['stroke', 'clear', 'chat', 'players', 'round_start', 'round_end', 'ai_guess', 'ai_status', 'match_end'] as const;
export function readServer(msg: unknown): { type: string; [k: string]: unknown } | null {
  if (msg === null || typeof msg !== 'object' || Array.isArray(msg)) return null;
  const type = (msg as { type?: unknown }).type;
  if (typeof type !== 'string' || !(SERVER_TYPES as readonly string[]).includes(type)) return null;
  const v = lenient.getSchema(`${BASE}ws-protocol.schema.json#/$defs/s2c_${type}`);
  if (!v) return null;
  const copy = structuredClone(msg) as { type: string; [k: string]: unknown };
  if (!v(copy)) return null;
  if (copy.type === 'ai_guess') {
    // best first (contracts/README.md): guesses[0] is what the owner judges
    const c = (copy.guesses as { confidence: number }[]).map((g) => g.confidence);
    if (!c.every((x, i) => i === 0 || c[i - 1]! >= x)) return null;
  }
  return copy;
}

// Strict check of a server message (tests): null when valid, else the error text.
export function checkServer(msg: { type?: unknown }): string | null {
  const v = typeof msg.type === 'string' ? strict.getSchema(`${BASE}ws-protocol.schema.json#/$defs/s2c_${msg.type}`) : undefined;
  if (!v) return `unknown server message type ${String(msg.type)}`;
  return v(msg) ? null : strict.errorsText(v.errors);
}

// Strict check of an I2 value (tests): pubsubEnvelope, snapshotEntry, strokeListItem, ...
export function checkShared(def: string, value: unknown): string | null {
  const v = strict.getSchema(`${BASE}ai-stream.schema.json#/$defs/${def}`);
  if (!v) throw new Error(`no schema ${def}`);
  return v(value) ? null : strict.errorsText(v.errors);
}
