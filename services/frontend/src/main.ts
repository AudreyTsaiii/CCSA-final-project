import { GameClient, type Status } from './client.ts';
import { Countdown, formatClock } from './countdown.ts';
import { Painter } from './painter.ts';
import { aiCountdown, lobby, roundVerdict } from './lobby.ts';
import { VERSION_POLL_MS, fetchVersion } from './version.ts';
import {
  CHAT_MAX, NAME_MAX, ROOM_PATTERN, isCorrect,
  type Guess, type Phase, type PlayerInfo, type ServerMsg, type StrokeFields, type Team, type TeamScores,
} from './protocol.ts';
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
const g = {
  phase: 'waiting' as Phase,
  word: '',
  roundMs: 35_000,
  aiDelayMs: 5_000,
  matchRound: 0,
  matchRounds: 5,
  teamScores: { a: 0, b: 0 } as TeamScores,
  results: [] as (Team | null)[], // winner per round of this match, as seen by this page
  players: [] as PlayerInfo[],
  hostId: null as string | null,
  guesses: 0, // ai_guess messages this round
  matchOver: false, // match_end shown: keep its result on the canvas until the next start
};
let color = PALETTE[0];
let width = 4;

const painter = new Painter($<HTMLCanvasElement>('canvas'));
const builder = new StrokeBuilder();
let client: GameClient;
let dirty = true;

const myTeam = (): Team | null => client?.team ?? null;
// Everyone of the team draws at any time of the round, also while the timer is paused.
const canDraw = () => Boolean(client?.canDraw);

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
  document.documentElement.style.setProperty('--mine', TEAM_COLOR[mine ?? 'a']);
  for (const t of ['a', 'b'] as Team[]) {
    $(`score-${t}`).textContent = String(g.teamScores[t]);
    $(`name-${t}`).textContent = `${TEAM_NAME[t]}${t === mine ? ' · you' : ''}`;
  }
  $('match-round').textContent = g.matchRound && g.phase !== 'waiting' ? String(g.matchRound) : '–';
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

/** Everything that changes with time or the lobby: clock, AI countdown, tools, lobby buttons. */
function renderLive(): void {
  if (!client) return;
  const now = Date.now();
  const drawingPhase = g.phase === 'drawing';
  const left = roundClock.left(now);
  const low = drawingPhase && left <= LOW_MS && !roundClock.paused;
  const clock = $('timer');
  clock.textContent = formatClock(left);
  clock.classList.toggle('low', low);
  const bar = $('timer-bar');
  bar.style.width = drawingPhase ? `${Math.min(100, (left / g.roundMs) * 100)}%` : '0%';
  bar.classList.toggle('low', low);
  const tag = $('timer-tag');
  const paused = roundClock.paused && drawingPhase;
  tag.hidden = !(paused || low || g.phase === 'between' || g.phase === 'waiting');
  tag.textContent = g.phase === 'waiting' ? 'lobby' : g.phase === 'between' ? 'next round' : paused ? 'paused' : 'hurry';
  tag.style.color = low ? 'var(--red)' : '';
  if (drawingPhase && g.guesses === 0 && myTeam()) $('guess-note').textContent = aiCountdown(g.roundMs - left, g.aiDelayMs);

  const drawing = canDraw();
  $('tools').classList.toggle('off', !drawing);
  $('canvas').classList.toggle('locked', !drawing);
  const watcher = g.phase !== 'waiting' && client.joined && myTeam() === null;
  const watching = $('watching');
  watching.hidden = !watcher;
  watching.textContent = 'You are watching this match. You get a team when it ends.';
  $('tools').hidden = watcher;
  $('canvas-label').textContent = watcher
    ? 'Watching · the teams\' canvases are hidden'
    : 'Your team\'s canvas · the other team cannot see it';

  const inLobby = g.phase === 'waiting' && client.status !== 'replaced';
  $('lobby').hidden = !inLobby;
  if (inLobby) {
    const v = lobby({ players: g.players, hostId: g.hostId, me: client.playerId, connected: client.status === 'connected' });
    const ready = $<HTMLButtonElement>('action');
    ready.textContent = v.readyLabel;
    ready.classList.toggle('on', v.ready);
    ready.disabled = client.status !== 'connected';
    const sw = $<HTMLButtonElement>('switch-team');
    sw.textContent = v.switchLabel;
    sw.disabled = v.switchTo === null || client.status !== 'connected';
    sw.dataset.team = v.switchTo ?? '';
    const start = $<HTMLButtonElement>('start');
    start.hidden = !v.isHost;
    start.disabled = !v.canStart;
    if (!errorHintUntil || now > errorHintUntil) $('action-hint').textContent = v.hint;
  } else if (!errorHintUntil || now > errorHintUntil) {
    $('action-hint').textContent = drawingPhase && drawing ? 'your whole team draws on this canvas · talk in the chat' : '';
  }
}

let errorHintUntil = 0;
function flashHint(text: string): void {
  $('action-hint').textContent = text;
  errorHintUntil = Date.now() + 3_000;
}

function renderPlayers(): void {
  const ul = $('players');
  const rank = (t: Team | null) => (t === 'a' ? 0 : t === 'b' ? 1 : 2);
  const sorted = [...g.players].sort((x, y) => rank(x.team) - rank(y.team) || y.score - x.score);
  ul.replaceChildren(...sorted.map((p) => {
    const li = document.createElement('li');
    li.classList.toggle('off', !p.connected);
    const left = document.createElement('span');
    const tag = document.createElement('span');
    tag.className = 'team-tag mono';
    tag.style.color = p.team ? TEAM_COLOR[p.team] : '';
    tag.textContent = p.team ? TEAM_NAME[p.team] : 'Watching';
    left.append(tag, document.createTextNode(`${p.name}${p.playerId === client.playerId ? ' (you)' : ''}${p.connected ? '' : ' · offline'}`));
    if (p.playerId === g.hostId) {
      const host = document.createElement('span');
      host.className = 'host-tag mono';
      host.textContent = 'host';
      left.append(host);
    }
    if (g.phase === 'waiting' && p.ready) {
      const ready = document.createElement('span');
      ready.className = 'ready-tag mono';
      ready.textContent = 'ready';
      left.append(ready);
    }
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
 *  overlays, the AI panel and the lobby already show them. */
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
  if (down) roundClock.pause(now);
  else if (g.phase === 'drawing') roundClock.resume(now);
}

/** The canvas overlay for the lobby (unless the last match's result is still shown). */
function lobbyOverlay(): void {
  if (g.matchOver) return;
  overlay({ title: 'Lobby', big: 'Get ready', note: 'press Ready · the host starts the match when everyone is' });
}

// The release version (demo 4): shown once known; highlighted for a few seconds when it changes.
let shownVersion: string | null = null;
async function refreshVersion(): Promise<void> {
  const v = await fetchVersion();
  if (v === null || v === shownVersion) return;
  const el = $('version');
  el.textContent = `v ${v}`;
  el.hidden = false;
  if (shownVersion !== null) {
    el.classList.add('changed');
    setTimeout(() => el.classList.remove('changed'), 5000);
  }
  shownVersion = v;
}
void refreshVersion();
setInterval(() => void refreshVersion(), VERSION_POLL_MS);

function onStatus(s: Status): void {
  if (s === 'connected') void refreshVersion(); // a reconnect may land on a newer release
  $('status').textContent = s;
  $('status-dot').classList.toggle('on', s === 'connected');
  if (s === 'replaced') overlay({ title: 'This game is open in another tab', big: 'Paused here', note: 'close this tab, or reload it to play here' });
  repaint();
  renderLive();
}

const ERROR_TEXT: Record<string, string> = {
  not_drawing: 'Not drawing now',
  not_host: 'Only the host can start the match',
  not_ready: 'Everyone must be ready, with at least one player per team',
  team_full: 'That team is full',
  match_in_progress: 'Wait for the match to end',
  too_large: 'The canvas is full: clear it to keep drawing',
};

function onMessage(msg: ServerMsg): void {
  const now = Date.now();
  switch (msg.type) {
    case 'state':
      $('room-label').textContent = msg.room;
      g.word = msg.word ?? '';
      $('word').textContent = msg.word ?? '…';
      g.phase = msg.phase;
      g.matchRound = msg.matchRound;
      g.matchRounds = msg.matchRounds;
      g.aiDelayMs = msg.aiDelayMs;
      g.teamScores = msg.teamScores;
      g.players = msg.players;
      g.hostId = msg.hostId;
      roundClock.set(msg.timeLeftMs, msg.paused && msg.phase === 'drawing', now);
      $('ai-banner').hidden = !msg.paused;
      if (msg.phase === 'waiting') {
        g.matchOver = false;
        lobbyOverlay();
        renderGuesses('Waiting for the match', null);
      } else {
        overlay(msg.phase === 'drawing' ? null : { title: 'Next round starts soon' });
        if (msg.phase === 'drawing' && msg.you.team) renderGuesses('Draw together: the AI is watching', null);
        if (!msg.you.team) renderGuesses('You are watching', null, 'teams play hidden canvases');
      }
      renderPlayers();
      renderScore();
      break;
    case 'round_start':
      g.word = msg.word;
      $('word').textContent = msg.word;
      g.phase = 'drawing';
      g.roundMs = msg.durationMs;
      g.aiDelayMs = msg.aiDelayMs;
      g.matchRound = msg.matchRound;
      g.matchRounds = msg.matchRounds;
      if (msg.matchRound === 1) {
        g.results = [];
        g.teamScores = { a: 0, b: 0 };
        g.matchOver = false;
      }
      g.guesses = 0;
      roundClock.set(msg.durationMs, !$('ai-banner').hidden, now);
      overlay(null);
      renderGuesses(myTeam() ? 'Draw together!' : 'You are watching', null);
      renderScore();
      renderPlayers();
      break;
    case 'ai_guess': {
      // A guess that arrives after the round ended must not bring "keep drawing" back.
      if (g.phase !== 'drawing') break;
      g.guesses += 1;
      const right = isCorrect(msg.guesses, g.word);
      const verdict = right
        ? 'Correct! Waiting for the round result…'
        : `The AI thinks it is a ${msg.guesses[0]?.label ?? '…'} · keep drawing`;
      renderGuesses(verdict, msg.guesses, `guess ${g.guesses} · every second`);
      break;
    }
    case 'round_end': {
      g.phase = 'between';
      g.teamScores = msg.teamScores;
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
      // Keep the last guesses on screen, but say the round is over (no more "keep drawing").
      $('verdict').textContent = roundVerdict(msg.winner, mine);
      $('guess-note').textContent = g.guesses > 0 ? 'round over · last guess' : 'round over';
      renderScore();
      break;
    }
    case 'match_end': {
      g.phase = 'waiting';
      g.matchOver = true;
      roundClock.set(0, true, now);
      const mine = myTeam();
      const label = msg.winner === null ? 'Match over · tie' : msg.winner === mine ? 'Match over · your team wins' : 'Match over';
      overlay({
        title: label, big: msg.winner ? TEAM_NAME[msg.winner] : 'Draw',
        color: msg.winner ? TEAM_COLOR[msg.winner] : undefined,
        note: `${msg.teamScores.a} : ${msg.teamScores.b} · back in the lobby: press Ready for the next match`,
      });
      renderGuesses('Waiting for the next match', null);
      renderScore();
      break;
    }
    case 'ai_status':
      setAiDown(!msg.available);
      break;
    case 'players':
      g.players = msg.players;
      g.hostId = msg.hostId;
      renderPlayers();
      renderScore();
      break;
    case 'chat':
      chatLine(msg.text, { name: msg.name, team: g.players.find((p) => p.playerId === msg.by)?.team ?? undefined });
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
  const lobbySend = (sent: boolean) => {
    if (!sent) flashHint('Not connected: try again in a moment');
  };
  $('action').addEventListener('click', () => {
    const me = g.players.find((p) => p.playerId === client.playerId);
    lobbySend(client.ready(!(me?.ready ?? false)));
  });
  $('switch-team').addEventListener('click', () => {
    const t = $('switch-team').dataset.team;
    if (t === 'a' || t === 'b') lobbySend(client.switchTeam(t));
  });
  $('start').addEventListener('click', () => {
    g.matchOver = false;
    lobbySend(client.startMatch());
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
