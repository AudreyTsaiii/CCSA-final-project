// I1 WebSocket protocol, proto 1 (contracts/ws-protocol.schema.json).
// The tests validate every message this client builds against that schema.

export const PROTO = 1;

export type Point = [number, number];

export interface StrokeFields {
  points: Point[];
  color: string;
  width: number;
}

export interface JoinMsg {
  type: 'join';
  proto: typeof PROTO;
  room: string;
  name: string;
  playerId: string;
  lastSeq?: number;
}
export interface StrokeMsg extends StrokeFields {
  type: 'stroke';
  cid: string;
}
export interface ClearMsg {
  type: 'clear';
  cid: string;
}
export interface ChatMsg {
  type: 'chat';
  text: string;
}
export interface PongMsg {
  type: 'pong';
  t: number;
}
export type ClientMsg = JoinMsg | StrokeMsg | ClearMsg | ChatMsg | PongMsg;
/** Messages kept in the outbox until the server echoes them with a seq (D5). */
export type OutboxMsg = StrokeMsg | ClearMsg;

export interface StrokeRecord extends StrokeFields {
  seq: number;
  cid: string;
  by: string;
}
export interface PlayerInfo {
  playerId: string;
  name: string;
  score: number;
  connected: boolean;
}
export interface Guess {
  label: string;
  confidence: number;
}

export type ServerMsg =
  | {
      type: 'state';
      room: string;
      you: { playerId: string };
      round: number;
      word: string;
      phase: 'drawing' | 'between';
      timeLeftMs: number;
      paused: boolean;
      players: PlayerInfo[];
      strokes: StrokeRecord[];
      seq: number;
    }
  | ({ type: 'stroke' } & StrokeRecord)
  | { type: 'clear'; seq: number; cid: string; by: string }
  | { type: 'chat'; by: string; name: string; text: string; ts: number }
  | { type: 'players'; players: PlayerInfo[] }
  | { type: 'round_start'; round: number; word: string; durationMs: number }
  | {
      type: 'round_end';
      round: number;
      word: string;
      reason: 'guessed' | 'timeout';
      scores: { playerId: string; name: string; score: number; delta: number }[];
    }
  | { type: 'ai_guess'; round: number; seq: number; guesses: Guess[] }
  | { type: 'ai_status'; available: boolean }
  | { type: 'ping'; t: number }
  | { type: 'reconnect'; reason: string }
  | { type: 'error'; code: string; message: string };

export type ServerType = ServerMsg['type'];

const SERVER_TYPES: ReadonlySet<string> = new Set<ServerType>([
  'state', 'stroke', 'clear', 'chat', 'players', 'round_start', 'round_end',
  'ai_guess', 'ai_status', 'ping', 'reconnect', 'error',
]);

/** Lenient receiver (contracts/README.md): unknown types are ignored, not errors. */
export function parseServerMessage(text: string): ServerMsg | null {
  let msg: unknown;
  try {
    msg = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof msg !== 'object' || msg === null) return null;
  const type = (msg as { type?: unknown }).type;
  if (typeof type !== 'string' || !SERVER_TYPES.has(type)) return null;
  return msg as ServerMsg;
}

export const ROOM_PATTERN = /^[a-z0-9-]{1,32}$/;
export const NAME_MAX = 20;
export const CHAT_MAX = 200;
export const MAX_POINTS = 256;
