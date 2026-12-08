// I1 WebSocket protocol, proto 2 = team mode as revised by C (contracts/ws-protocol.schema.json,
// docs/phase-0.5-design.md §10): lobby with ready / team / start, the whole team draws, the AI
// guesses every second.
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
export interface ReadyMsg {
  type: 'ready';
  ready: boolean;
}
export interface StartMsg {
  type: 'start';
}
export interface TeamMsg {
  type: 'team';
  team: Team;
}
export type ClientMsg = JoinMsg | StrokeMsg | ClearMsg | ChatMsg | PongMsg | ReadyMsg | StartMsg | TeamMsg;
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
  /** null: joined during a match, watching until the next one. */
  team: Team | null;
  /** The team's points in this match (0 in the lobby and for watchers). */
  score: number;
  /** Pressed ready in the lobby (false during a match). */
  ready: boolean;
  connected: boolean;
}
export type TeamScores = Record<Team, number>;
export type Phase = 'waiting' | 'drawing' | 'between';
export interface Guess {
  label: string;
  confidence: number;
}

export type ServerMsg =
  | {
      type: 'state';
      room: string;
      you: { playerId: string; team: Team | null };
      hostId: string | null;
      round: number;
      matchRound: number;
      matchRounds: number;
      /** Absent in the lobby (phase waiting). */
      word?: string;
      phase: Phase;
      timeLeftMs: number;
      aiDelayMs: number;
      paused: boolean;
      players: PlayerInfo[];
      teamScores: TeamScores;
      /** The whole own canvas; a larger one continues in stroke messages (merge by seq). */
      strokes: StrokeRecord[];
      seq: number;
    }
  | ({ type: 'stroke' } & StrokeRecord)
  | { type: 'clear'; seq: number; team: Team; cid: string; by: string }
  | { type: 'chat'; by: string; name: string; text: string; ts: number }
  | { type: 'players'; players: PlayerInfo[]; hostId: string | null }
  | {
      type: 'round_start'; round: number; matchRound: number; matchRounds: number; word: string;
      durationMs: number; aiDelayMs: number;
    }
  | {
      type: 'round_end';
      round: number;
      word: string;
      reason: 'guessed' | 'timeout';
      winner: Team | null;
      teamScores: TeamScores;
      scores: { playerId: string; name: string; score: number; delta: number }[];
    }
  | { type: 'ai_guess'; round: number; team: Team; seq: number; guesses: Guess[] }
  | { type: 'match_end'; winner: Team | null; teamScores: TeamScores }
  | { type: 'ai_status'; available: boolean }
  | { type: 'ping'; t: number }
  | { type: 'reconnect'; reason: string }
  | { type: 'error'; code: string; message: string };

export type ServerType = ServerMsg['type'];

const SERVER_TYPES: ReadonlySet<string> = new Set<ServerType>([
  'state', 'stroke', 'clear', 'chat', 'players', 'round_start', 'round_end',
  'ai_guess', 'ai_status', 'ping', 'reconnect', 'error', 'match_end',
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
/** Close code: a newer connection of the same player took the seat (another tab). */
export const CLOSE_REPLACED = 4001;
/** Outbox resend after a reconnect: at most this many per second (the server allows 30). */
export const RESEND_PER_SEC = 20;
