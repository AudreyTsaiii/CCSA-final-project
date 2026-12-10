import type { PlayerInfo, Team } from './protocol.ts';

export const MAX_PER_TEAM = 4;

export interface LobbyInput {
  players: readonly PlayerInfo[];
  hostId: string | null;
  me: string;
  connected: boolean;
  maxPerTeam?: number;
}

export interface LobbyView {
  isHost: boolean;
  ready: boolean;
  readyLabel: string;
  /** The team to switch to, or null when it is full (or the player has no team yet). */
  switchTo: Team | null;
  switchLabel: string;
  /** Shown to the host only; enabled when the server would accept start. */
  canStart: boolean;
  hint: string;
}

const NAME: Record<Team, string> = { a: 'Team A', b: 'Team B' };

/** What the lobby buttons say and allow (docs/phase-0.5-design.md §10, the server decides). */
export function lobby(i: LobbyInput): LobbyView {
  const max = i.maxPerTeam ?? MAX_PER_TEAM;
  const on = i.players.filter((p) => p.connected);
  const me = on.find((p) => p.playerId === i.me);
  const isHost = i.hostId === i.me;
  const ready = me?.ready ?? false;
  const other: Team | null = me?.team === 'a' ? 'b' : me?.team === 'b' ? 'a' : null;
  const room = other !== null && on.filter((p) => p.team === other).length < max;
  const switchTo = room ? other : null;
  const switchLabel = other === null ? 'Switch team' : room ? `Switch to ${NAME[other]}` : `${NAME[other]} is full`;
  const notReady = on.filter((p) => !p.ready).length;
  const bothTeams = on.some((p) => p.team === 'a') && on.some((p) => p.team === 'b');
  const canStart = i.connected && isHost && bothTeams && notReady === 0;
  const host = on.find((p) => p.playerId === i.hostId)?.name ?? 'the host';
  let hint: string;
  if (!i.connected) hint = 'reconnecting…';
  else if (!bothTeams) hint = 'each team needs at least one player · share the link';
  else if (notReady > 0) hint = `waiting for ${notReady} player${notReady === 1 ? '' : 's'} to get ready`;
  else hint = isHost ? 'everyone is ready · start when you like' : `everyone is ready · waiting for ${host} to start`;
  return {
    isHost, ready, readyLabel: ready ? 'Not ready' : 'Ready', switchTo, switchLabel, canStart, hint,
  };
}

/** The AI panel's note during a round: a countdown until the AI starts guessing. */
export function aiCountdown(elapsedMs: number, aiDelayMs: number): string {
  if (elapsedMs >= aiDelayMs) return 'the AI guesses every second';
  return `the AI starts guessing in ${Math.ceil((aiDelayMs - elapsedMs) / 1000)} s`;
}

/** The AI panel's verdict once a round has ended (round_end). */
export function roundVerdict(winner: Team | null, mine: Team | null): string {
  if (winner === null) return 'Round over · nobody got it';
  if (winner === mine) return 'Round over · your team scores!';
  return `Round over · ${NAME[winner]} got it first`;
}
