import { GameClient, type Status } from './client.ts';
import { Countdown, formatClock } from './countdown.ts';
import { Painter } from './painter.ts';
import {
  CHAT_MAX, NAME_MAX, ROOM_PATTERN, SUBMIT_GAP_MS, isCorrect,
  type Guess, type PlayerInfo, type ServerMsg, type StrokeFields, type Team, type TeamScores,
} from './protocol.ts';
import { action, legs } from './relay.ts';
import { StrokeBuilder, normalize } from './strokeBuilder.ts';

const PALETTE = [
  '#141416', '#8D99AE', '#E63946', '#FB8500', '#FFB703',
  '#2A9D8F', '#2EC4B6', '#4361EE', '#7B2CBF', '#F72585',
];
const TEAM_NAME: Record<Team, string> = { a: 'Team A', b: 'Team B' };
const TEAM_COLOR: Record<Team, string> = { a: '#EBB8B7', b: '#5BA8FF' };
const LOW_MS = 5_000;

const $ = <T extends HTMLElement>(id: string) => {
  const el = document.getElementById(id);
  if (!el) throw new Error(`#${id} missing`);
  return el as T;
};

// ---- identity: playerId in localStorage, room in the URL (?room=) -------------------
function playerId(): string {
  const key = 'drawguess.playerId';
  let id = localStorage.getItem(key);
  if (!id || !/^[0-9a-f-]{36}$/.test(id)) {
    id = crypto.randomUUID();
    localStorage.setItem(key, id);
  }
  return id;
}

function wsUrl(): string {
  const override = new URLSearchParams(location.search).get('ws');
  if (override) return override;
  return `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`;
}

function askToJoin(): Promise<{ room: string; name: string }> {
  const params = new URLSearchParams(location.search);
  const room = params.get('room') ?? '';
  const name = (localStorage.getItem('drawguess.name') ?? '').slice(0, NAME_MAX);
  if (ROOM_PATTERN.test(room) && name) return Promise.resolve({ room, name });
  const dialog = $<HTMLDialogElement>('join-dialog');
  const nameIn = $<HTMLInputElement>('join-name');
  const roomIn = $<HTMLInputElement>('join-room');
  nameIn.value = name;
  roomIn.value = ROOM_PATTERN.test(room) ? room : `room-${Math.random().toString(36).slice(2, 6)}`;
  dialog.showModal();
  return new Promise((resolve) => {
    $<HTMLFormElement>('join-form').addEventListener('submit', () => {
      const n = nameIn.value.trim().slice(0, NAME_MAX) || 'Player';
      const r = roomIn.value.trim().toLowerCase();
      localStorage.setItem('drawguess.name', n);
      params.set('room', r);
      history.replaceState(null, '', `${location.pathname}?${params}`);
      resolve({ room: r, name: n });
    });
  });
}

// ---- page state ---------------------------------------------------------------------
const roundClock = new Countdown();
const turnClock = new Countdown();
const g = {
  phase: 'between' as 'drawing' | 'between',
  word: '',
  roundMs: 20_000,
  matchRound: 0,
  matchRounds: 5,
  teamScores: { a: 0, b: 0 } as TeamScores,
  results: [] as (Team | null)[], // winner per round of this match, as seen by this page
  players: [] as PlayerInfo[],
  pending: null as number | null,
  lastSubmitAt: 0,
  submits: 0,
};
let color = PALETTE[0];
let width = 4;

const painter = new Painter($<HTMLCanvasElement>('canvas'));
const builder = new StrokeBuilder();
let client: GameClient;
let dirty = true;

const names = () => new Map(g.players.map((p) => [p.playerId, p.name]));
const myTeam = (): Team => client?.team ?? 'a';
const canDraw = () => g.phase === 'drawing' && client?.myTurn && !roundClock.paused;

function repaint(): void {
  dirty = true;
}

function frame(): void {
  if (dirty && client) {
    dirty = false;
    const live: StrokeFields | null = builder.active ? { points: [...builder.pending], color, width } : null;
    painter.paint(client.board.view(client.outbox.entries()), live);
    const n = client.outbox.size;
    $('pending').textContent = n > 0 && client.status !== 'connected' ? `${n} stroke(s) waiting to be sent` : '';
  }
  requestAnimationFrame(frame);
}

// ---- rendering ----------------------------------------------------------------------
function renderScore(): void {
  const mine = myTeam();
  document.documentElement.style.setProperty('--mine', TEAM_COLOR[mine]);
  for (const t of ['a', 'b'] as Team[]) {
    $(`score-${t}`).textContent = String(g.teamScores[t]);
    $(`name-${t}`).textContent = `${TEAM_NAME[t]}${t === mine ? ' · you' : ''}`;
  }
  $('match-round').textContent = g.matchRound ? String(g.matchRound) : '–';
  $('match-rounds').textContent = String(g.matchRounds);
  const dots = $('dots');
  dots.replaceChildren(...Array.from({ length: g.matchRounds }, (_, i) => {
    const d = document.createElement('span');
    const r = g.results[i];
    if (r) d.style.background = TEAM_COLOR[r];
    else if (r === null) d.style.background = '#4A4A52';
    else if (i === g.matchRound - 1 && g.phase === 'drawing') d.style.background = '#9A9AA3';
    return d;
  }));
}

/** Everything that changes with time or turn: clocks, relay strip, tools, the big button. */
function renderLive(): void {
  if (!client) return;
  const now = Date.now();
  const left = roundClock.left(now);
  const low = g.phase === 'drawing' && left <= LOW_MS && !roundClock.paused;
  const clock = $('timer');
  clock.textContent = formatClock(left);
  clock.classList.toggle('low', low);
  const bar = $('timer-bar');
  bar.style.width = g.phase === 'drawing' ? `${Math.min(100, (left / g.roundMs) * 100)}%` : '0%';
  bar.classList.toggle('low', low);
  const tag = $('timer-tag');
  const paused = roundClock.paused && g.phase === 'drawing';
  tag.hidden = !(paused || low || g.phase === 'between');
  tag.textContent = g.phase === 'between' ? 'next round' : paused ? 'paused' : 'hurry';
  tag.style.color = low ? 'var(--red)' : '';

  const turn = g.phase === 'drawing' ? client.turn : null;
  const turnLeft = turnClock.left(now);
  const strip = $('relay');
  strip.replaceChildren(...legs(turn, turnLeft, names(), client.playerId, g.roundMs).map((l) => {
    const el = document.createElement('div');
    el.className = `leg${l.state === 'drawing' ? ' now' : ''}${l.state === 'done' ? ' done' : ''}`;
    const top = document.createElement('div');
    top.className = 'leg-top mono';
    const pos = document.createElement('span');
    pos.textContent = l.label;
    const st = document.createElement('span');
    st.className = 'leg-state';
    st.textContent = l.state === 'drawing' ? `${l.status} · ${formatClock(turnLeft)}` : l.status;
    top.append(pos, st);
    const nm = document.createElement('div');
    nm.className = 'leg-name';
    nm.textContent = l.name;
    const bar2 = document.createElement('div');
    bar2.className = 'leg-bar';
    const fill = document.createElement('div');
    fill.style.width = `${l.pct}%`;
    bar2.append(fill);
    el.append(top, nm, bar2);
    return el;
  }));

  const drawing = Boolean(canDraw());
  $('tools').classList.toggle('off', !drawing);
  $('canvas').classList.toggle('locked', !drawing);
  const watching = $('watching');
  watching.hidden = drawing || !turn;
  if (turn && !drawing) watching.textContent = `${names().get(turn.drawer) ?? 'A teammate'} is drawing. Watch and plan your part in the chat.`;

  const a = action({
    connected: client.status === 'connected', phase: g.phase, turn, me: client.playerId, names: names(),
    pending: g.pending, sinceSubmitMs: g.lastSubmitAt ? now - g.lastSubmitAt : Infinity,
    canvasEmpty: client.board.view(client.outbox.entries()).length === 0, turnLeftMs: turnLeft,
    submitGapMs: SUBMIT_GAP_MS, submits: g.submits,
  });
  const btn = $<HTMLButtonElement>('action');
  btn.textContent = a.label;
  btn.disabled = !a.enabled;
  btn.dataset.kind = a.kind;
  if (!errorHintUntil || now > errorHintUntil) $('action-hint').textContent = a.hint;
}

let errorHintUntil = 0;
function flashHint(text: string): void {
  $('action-hint').textContent = text;
  errorHintUntil = Date.now() + 3_000;
}

function renderPlayers(): void {
  const ul = $('players');
  const sorted = [...g.players].sort((x, y) => (x.team === y.team ? y.score - x.score : x.team < y.team ? -1 : 1));
  ul.replaceChildren(...sorted.map((p) => {
    const li = document.createElement('li');
    li.classList.toggle('off', !p.connected);
    const left = document.createElement('span');
    const tag = document.createElement('span');
    tag.className = 'team-tag mono';
    tag.style.color = TEAM_COLOR[p.team];
    tag.textContent = TEAM_NAME[p.team];
    left.append(tag, document.createTextNode(`${p.name}${p.playerId === client.playerId ? ' (you)' : ''}${p.connected ? '' : ' · offline'}`));
    const score = document.createElement('span');
    score.className = 'mono';
    score.textContent = String(p.score);
    li.append(left, score);
    return li;
  }));
}

function renderGuesses(verdict: string, guesses: readonly Guess[] | null, note = ''): void {
  $('verdict').textContent = verdict;
  $('guess-note').textContent = note;
  const ol = $('guesses');
  ol.replaceChildren(...(guesses ?? []).slice(0, 3).map((x) => {
    const li = document.createElement('li');
    const label = document.createElement('span');
    label.className = 'g-label';
    label.textContent = x.label;
    const pct = document.createElement('span');
    pct.className = 'mono muted';
    pct.textContent = `${Math.round(x.confidence * 100)}%`;
    const bar = document.createElement('div');
    bar.className = 'g-bar';
    bar.style.width = `${Math.max(2, x.confidence * 100)}%`;
    li.append(label, pct, bar);
    return li;
  }));
}

/** A chat line: a player's message (name in their team colour, as in the design), or a rare
 *  system notice (connection problems) in grey italics. Game events are not echoed here: the
 *  overlays, relay strip and button already show them. */
function chatLine(text: string, from?: { name: string; team?: Team }): void {
  const log = $('chat-log');
  const li = document.createElement('li');
  if (from === undefined) {
    li.className = 'sys';
    li.textContent = text;
  } else {
    const b = document.createElement('b');
    b.textContent = from.name;
    if (from.team) b.style.color = TEAM_COLOR[from.team];
    const t = document.createElement('span');
    t.textContent = text;
    li.append(b, ' ', t);
  }
  log.append(li);
  while (log.children.length > 100) log.firstElementChild?.remove();
  log.scrollTop = log.scrollHeight;
}

function overlay(html: { title: string; big?: string; color?: string; note?: string } | null): void {
  const el = $('overlay');
  el.hidden = html === null;
  if (!html) return;
  const box = $('overlay-text');
  box.replaceChildren();
  box.append(document.createTextNode(html.title));
  if (html.big) {
    const big = document.createElement('span');
    big.className = 'big';
    big.textContent = html.big;
    if (html.color) big.style.color = html.color;
    box.append(big);
  }
  if (html.note) {
    const note = document.createElement('span');
    note.className = 'note';
    note.textContent = html.note;
    box.append(note);
  }
}

function setAiDown(down: boolean): void {
  $('ai-banner').hidden = !down;
  const now = Date.now();
  if (down) {
    roundClock.pause(now);
    turnClock.pause(now);
  } else if (g.phase === 'drawing') {
    roundClock.resume(now);
    turnClock.resume(now);
  }
}

function onStatus(s: Status): void {
  $('status').textContent = s;
  $('status-dot').classList.toggle('on', s === 'connected');
  repaint();
  renderLive();
}

const ERROR_TEXT: Record<string, string> = {
  submit_pending: 'Wait for the AI to answer your last submission',
  submit_too_soon: 'Wait 3 s between submissions',
  empty_canvas: 'Draw something before submitting',
  not_your_turn: 'It is not your turn',
  not_drawing: 'The round is over',
  cannot_pass: 'You are the last drawer: submit instead',
};

function onMessage(msg: ServerMsg): void {
  const now = Date.now();
  switch (msg.type) {
    case 'state':
      $('room-label').textContent = msg.room;
      g.word = msg.word;
      $('word').textContent = msg.word;
      g.phase = msg.phase;
      g.matchRound = msg.matchRound;
      g.matchRounds = msg.matchRounds;
      g.teamScores = msg.teamScores;
      g.players = msg.players;
      g.pending = msg.pendingSubmit;
      roundClock.set(msg.timeLeftMs, msg.paused && msg.phase === 'drawing', now);
      turnClock.set(msg.turn?.leftMs ?? 0, msg.paused, now);
      $('ai-banner').hidden = !msg.paused;
      overlay(msg.phase === 'drawing' ? null : { title: 'Next round starts soon' });
      if (msg.pendingSubmit !== null) renderGuesses('The AI is looking at your drawing…', null, `seq ${msg.pendingSubmit}`);
      renderPlayers();
      renderScore();
      break;
    case 'round_start':
      g.word = msg.word;
      $('word').textContent = msg.word;
      g.phase = 'drawing';
      g.roundMs = msg.durationMs;
      g.matchRound = msg.matchRound;
      g.matchRounds = msg.matchRounds;
      if (msg.matchRound === 1) {
        g.results = [];
        g.teamScores = { a: 0, b: 0 };
      }
      g.pending = null;
      g.lastSubmitAt = 0;
      g.submits = 0;
      roundClock.set(msg.durationMs, !$('ai-banner').hidden, now);
      overlay(null);
      renderGuesses('Nothing submitted yet', null);
      renderScore();
      break;
    case 'turn':
      turnClock.set(msg.leftMs, !$('ai-banner').hidden, now);
      break;
    case 'submitted':
      g.pending = msg.seq;
      g.lastSubmitAt = now;
      g.submits += 1;
      renderGuesses('The AI is looking at your drawing…', null, `submit ${g.submits}`);
      break;
    case 'ai_guess': {
      g.pending = null;
      const right = isCorrect(msg.guesses, g.word);
      const t = client.turn;
      const last = t ? names().get(t.order[t.order.length - 1]) ?? 'the last drawer' : 'the last drawer';
      const verdict = right
        ? 'Correct! Waiting for the round result…'
        : client.lastDrawer ? 'Wrong — keep drawing and submit again' : `Wrong — ${last} can fix it and submit again`;
      renderGuesses(verdict, msg.guesses, `submit ${g.submits}`);
      break;
    }
    case 'round_end': {
      g.phase = 'between';
      g.teamScores = msg.teamScores;
      g.pending = null;
      if (g.matchRound >= 1) g.results[g.matchRound - 1] = msg.winner;
      roundClock.set(5_000, false, now);
      const mine = myTeam();
      const title = msg.winner === null
        ? 'Nobody got it this round'
        : msg.winner === mine ? 'Your team wins the round' : `${TEAM_NAME[msg.winner]} wins the round`;
      overlay({
        title, big: msg.winner ? TEAM_NAME[msg.winner] : `${msg.teamScores.a} : ${msg.teamScores.b}`,
        color: msg.winner ? TEAM_COLOR[msg.winner] : undefined, note: `it was "${msg.word}"`,
      });
      if (msg.winner === mine) renderGuesses('Correct — your team scores', null);
      const byId = new Map(msg.scores.map((s) => [s.playerId, s.score]));
      g.players = g.players.map((p) => ({ ...p, score: byId.get(p.playerId) ?? p.score }));
      renderPlayers();
      renderScore();
      break;
    }
    case 'match_end': {
      roundClock.set(10_000, false, now);
      const mine = myTeam();
      const label = msg.winner === null ? 'Match over · tie' : msg.winner === mine ? 'Match over · your team wins' : 'Match over';
      overlay({
        title: label, big: msg.winner ? TEAM_NAME[msg.winner] : 'Draw',
        color: msg.winner ? TEAM_COLOR[msg.winner] : undefined,
        note: `${msg.teamScores.a} : ${msg.teamScores.b} · ${msg.winner === null ? 'no extra round · ' : ''}next match in 10 s`,
      });
      break;
    }
    case 'ai_status':
      setAiDown(!msg.available);
      break;
    case 'players':
      g.players = msg.players;
      renderPlayers();
      break;
    case 'chat':
      chatLine(msg.text, { name: msg.name, team: g.players.find((p) => p.playerId === msg.by)?.team });
      break;
    case 'reconnect':
      chatLine('Server is restarting: reconnecting…');
      break;
    case 'error':
      if (ERROR_TEXT[msg.code]) flashHint(ERROR_TEXT[msg.code]);
      else chatLine(`Server: ${msg.message} (${msg.code})`);
      break;
    default:
      break;
  }
  repaint();
  renderLive();
}

// ---- input --------------------------------------------------------------------------
function setupTools(): void {
  const box = $('swatches');
  for (const hex of PALETTE) {
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'swatch';
    b.style.background = hex;
    b.title = hex;
    b.setAttribute('aria-label', `Colour ${hex}`);
    b.addEventListener('click', () => {
      color = hex;
      for (const s of box.children) s.classList.toggle('on', s === b);
    });
    if (hex === color) b.classList.add('on');
    box.append(b);
  }
  $<HTMLInputElement>('custom-color').addEventListener('input', (e) => {
    color = (e.target as HTMLInputElement).value.toUpperCase();
    for (const s of box.children) s.classList.remove('on');
  });
  $<HTMLInputElement>('width').addEventListener('input', (e) => {
    width = Number((e.target as HTMLInputElement).value);
  });
  $('clear').addEventListener('click', () => {
    if (canDraw()) client.clear();
  });
  $('action').addEventListener('click', () => {
    const kind = $('action').dataset.kind;
    const sent = kind === 'pass' ? client.pass() : kind === 'submit' ? client.submit() : true;
    if (!sent) flashHint('Not connected: try again in a moment');
  });
  $<HTMLFormElement>('chat-form').addEventListener('submit', (e) => {
    e.preventDefault();
    const input = $<HTMLInputElement>('chat-input');
    const text = input.value.trim().slice(0, CHAT_MAX);
    if (!text) return;
    if (client.chat(text)) input.value = '';
    else chatLine('Not connected: message not sent');
  });
}

function setupCanvas(canvas: HTMLCanvasElement): void {
  const point = (e: PointerEvent) => {
    const r = canvas.getBoundingClientRect();
    return normalize(e.clientX - r.left, e.clientY - r.top, r.width, r.height);
  };
  const send = (points: [number, number][] | null) => {
    if (points) client.stroke({ points, color, width });
  };
  canvas.addEventListener('pointerdown', (e) => {
    if (!canDraw() || e.button > 0) return;
    canvas.setPointerCapture(e.pointerId);
    builder.begin(point(e), e.timeStamp);
    repaint();
  });
  canvas.addEventListener('pointermove', (e) => {
    if (!builder.active) return;
    const events = typeof e.getCoalescedEvents === 'function' ? e.getCoalescedEvents() : [e];
    for (const ev of events.length ? events : [e]) send(builder.move(point(ev), ev.timeStamp));
    repaint();
  });
  const end = (e: PointerEvent) => {
    if (!builder.active) return;
    send(builder.end(e.timeStamp));
    repaint();
  };
  canvas.addEventListener('pointerup', end);
  canvas.addEventListener('pointercancel', end);
  new ResizeObserver(() => {
    painter.resize();
    repaint();
  }).observe(canvas);
}

// ---- start --------------------------------------------------------------------------
async function main(): Promise<void> {
  setupTools();
  setupCanvas($<HTMLCanvasElement>('canvas'));
  renderScore();
  const { room, name } = await askToJoin();
  client = new GameClient({
    url: wsUrl(), room, name, playerId: playerId(),
    onMessage, onStatus, onBoard: repaint,
    log: (event, data) => console.info(JSON.stringify({ event, ...data })),
  }).start();
  requestAnimationFrame(frame);
  setInterval(renderLive, 200);
}

void main();
