// I1 WebSocket protocol, proto 2 = team mode (contracts/ws-protocol.schema.json,
// docs/phase-0.5-design.md §10).
// The tests validate every message this client builds against that schema.

export const PROTO = 2;

export type Team = 'a' | 'b';
export const TEAMS: readonly Team[] = ['a', 'b'];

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
export interface PassMsg {
  type: 'pass';
  cid: string;
}
export interface SubmitMsg {
  type: 'submit';
  cid: string;
}
export type ClientMsg = JoinMsg | StrokeMsg | ClearMsg | ChatMsg | PongMsg | PassMsg | SubmitMsg;
/** Messages kept in the outbox until the server echoes them with a seq (D5). */
export type OutboxMsg = StrokeMsg | ClearMsg;

export interface StrokeRecord extends StrokeFields {
  seq: number;
  team: Team;
  cid: string;
  by: string;
}
export interface PlayerInfo {
  playerId: string;
  name: string;
  team: Team;
  score: number;
  connected: boolean;
}
export type TeamScores = Record<Team, number>;
export interface TurnInfo {
  round: number;
  team: Team;
  /** Shuffled at round start; drawer = order[index]; the last one submits. */
  order: string[];
  index: number;
  drawer: string;
  cause: 'round_start' | 'pass' | 'timeout' | 'left';
  durationMs: number;
  leftMs: number;
}
export interface Guess {
  label: string;
  confidence: number;
}

export type ServerMsg =
  | {
      type: 'state';
      room: string;
      you: { playerId: string; team: Team };
      round: number;
      matchRound: number;
      matchRounds: number;
      word: string;
      phase: 'drawing' | 'between';
      timeLeftMs: number;
      paused: boolean;
      players: PlayerInfo[];
      teamScores: TeamScores;
      strokes: StrokeRecord[];
      seq: number;
      pendingSubmit: number | null;
      turn: TurnInfo | null;
    }
  | ({ type: 'stroke' } & StrokeRecord)
  | { type: 'clear'; seq: number; team: Team; cid: string; by: string }
  | { type: 'chat'; by: string; name: string; text: string; ts: number }
  | { type: 'players'; players: PlayerInfo[] }
  | { type: 'round_start'; round: number; matchRound: number; matchRounds: number; word: string; durationMs: number }
  | {
      type: 'round_end';
      round: number;
      word: string;
      reason: 'guessed' | 'timeout';
      winner: Team | null;
      teamScores: TeamScores;
      scores: { playerId: string; name: string; score: number; delta: number }[];
    }
  | ({ type: 'turn' } & TurnInfo)
  | { type: 'submitted'; round: number; team: Team; seq: number; cid: string; by: string }
  | { type: 'ai_guess'; round: number; team: Team; seq: number; guesses: Guess[] }
  | { type: 'match_end'; winner: Team | null; teamScores: TeamScores }
  | { type: 'ai_status'; available: boolean }
  | { type: 'ping'; t: number }
  | { type: 'reconnect'; reason: string }
  | { type: 'error'; code: string; message: string };

export type ServerType = ServerMsg['type'];

const SERVER_TYPES: ReadonlySet<string> = new Set<ServerType>([
  'state', 'stroke', 'clear', 'chat', 'players', 'round_start', 'round_end',
  'ai_guess', 'ai_status', 'ping', 'reconnect', 'error', 'turn', 'submitted', 'match_end',
]);

/** The guess is right when the top label is the word (case-insensitive), as the server judges. */
export function isCorrect(guesses: readonly Guess[], word: string): boolean {
  return guesses.length > 0 && guesses[0].label.toLowerCase() === word.toLowerCase();
}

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
export const SUBMIT_GAP_MS = 3_000;
