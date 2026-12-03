import { formatClock } from './countdown.ts';
import type { TurnInfo } from './protocol.ts';

/** One drawer in the relay strip above the canvas. */
export interface Leg {
  playerId: string;
  name: string;
  you: boolean;
  /** done | drawing | next (later in the order) */
  state: 'done' | 'drawing' | 'next';
  last: boolean;
  /** "1 / 3 · max 0:07" or "3 / 3 · until the end" */
  label: string;
  /** Status text: done, drawing, drawing · submits, last · submits, next. */
  status: string;
  /** How much of the current leg is used, 0..100. */
  pct: number;
}

export function legs(
  turn: TurnInfo | null,
  turnLeftMs: number,
  names: ReadonlyMap<string, string>,
  me: string,
  roundMs = 20_000,
): Leg[] {
  if (!turn) return [];
  const n = turn.order.length;
  const per = Math.floor(roundMs / n);
  return turn.order.map((id, i) => {
    const last = i === n - 1;
    const state = i < turn.index ? 'done' : i === turn.index ? 'drawing' : 'next';
    const status = state === 'done'
      ? 'done'
      : state === 'drawing'
        ? (last ? 'drawing · submits' : 'drawing')
        : (last ? 'last · submits' : 'next');
    const used = turn.durationMs > 0 ? 1 - turnLeftMs / turn.durationMs : 1;
    return {
      playerId: id,
      name: `${names.get(id) ?? 'Player'}${id === me ? ' (you)' : ''}`,
      you: id === me,
      state,
      last,
      label: `${i + 1} / ${n} · ${last ? 'until the end' : `max ${formatClock(per)}`}`,
      status,
      pct: state === 'done' ? 100 : state === 'drawing' ? Math.round(Math.min(1, Math.max(0, used)) * 100) : 0,
    };
  });
}

export interface ActionInput {
  connected: boolean;
  phase: 'drawing' | 'between';
  turn: TurnInfo | null;
  me: string;
  names: ReadonlyMap<string, string>;
  /** seq of the team's submission still waiting for the AI, or null. */
  pending: number | null;
  /** ms since the team's last submission (Infinity if none this round). */
  sinceSubmitMs: number;
  canvasEmpty: boolean;
  turnLeftMs: number;
  submitGapMs?: number;
  submits?: number;
}

export interface Action {
  kind: 'pass' | 'submit' | 'none';
  enabled: boolean;
  label: string;
  hint: string;
}

/** What the big button under the canvas says and does (design: Pass / Submit / waiting). */
export function action(a: ActionInput): Action {
  const gap = a.submitGapMs ?? 3_000;
  const none = (label: string, hint = ''): Action => ({ kind: 'none', enabled: false, label, hint });
  if (!a.connected) return none('Reconnecting…', 'your strokes are kept and sent when back');
  if (a.phase !== 'drawing') return none('Waiting for the next round');
  const t = a.turn;
  if (!t) return none('You join the relay next round', 'watch your team and help in the chat');
  const name = (id: string | undefined) => (id ? a.names.get(id) ?? 'Player' : 'Player');
  const lastId = t.order[t.order.length - 1];
  const mine = t.drawer === a.me;
  const isLast = t.index === t.order.length - 1;

  if (mine && !isLast) {
    return {
      kind: 'pass',
      enabled: true,
      label: `Done — pass to ${name(t.order[t.index + 1])}`,
      hint: `you have ${formatClock(a.turnLeftMs)} left · pass early to save time · ${name(lastId)} draws last and submits`,
    };
  }
  if (mine && isLast) {
    if (a.pending !== null) return none('Waiting for the AI…', 'one submission at a time · you can keep drawing');
    if (a.sinceSubmitMs < gap) {
      return none(`Submit again in ${Math.ceil((gap - a.sinceSubmitMs) / 1000)} s`, `at least ${gap / 1000} s between tries`);
    }
    if (a.canvasEmpty) return none('Draw something to submit', 'you are the last drawer: you submit');
    return {
      kind: 'submit',
      enabled: true,
      label: a.submits ? 'Submit again' : 'Submit to the AI',
      hint: 'the AI guesses your canvas as it is now · the first right team wins',
    };
  }
  const myIndex = t.order.indexOf(a.me);
  let hint = '';
  if (myIndex > t.index) {
    hint = myIndex === t.order.length - 1
      ? (myIndex === t.index + 1 ? 'your turn is next: you draw last and submit' : 'you draw last and submit')
      : (myIndex === t.index + 1 ? 'your turn is next' : `you draw ${myIndex + 1} of ${t.order.length}`);
  } else if (myIndex >= 0) {
    hint = 'your part is done · help in the chat';
  }
  const label = isLast
    ? (a.pending !== null ? `Waiting for the AI (${name(t.drawer)} submitted)` : `${name(t.drawer)} is drawing and submits`)
    : `${name(t.drawer)} is drawing`;
  return none(label, hint);
}
