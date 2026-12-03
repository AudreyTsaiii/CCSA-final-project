import { GameClient, type Status } from './client.ts';
import { Countdown, formatClock } from './countdown.ts';
import { Painter } from './painter.ts';
import {
  CHAT_MAX, NAME_MAX, ROOM_PATTERN,
  type Guess, type PlayerInfo, type ServerMsg, type StrokeFields,
} from './protocol.ts';
import { StrokeBuilder, normalize } from './strokeBuilder.ts';

const PALETTE = [
  '#141416', '#8D99AE', '#E63946', '#FB8500', '#FFB703',
  '#2A9D8F', '#2EC4B6', '#4361EE', '#7B2CBF', '#F72585',
];
const LOW_MS = 10_000;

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
const countdown = new Countdown();
let phase: 'drawing' | 'between' = 'between';
let roundMs = 60_000;
let players: PlayerInfo[] = [];
let color = PALETTE[0];
let width = 4;

const painter = new Painter($<HTMLCanvasElement>('canvas'));
const builder = new StrokeBuilder();
let client: GameClient;
let dirty = true;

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

function renderTimer(): void {
  const left = countdown.left(Date.now());
  const low = phase === 'drawing' && left <= LOW_MS && !countdown.paused;
  const clock = $('timer');
  clock.textContent = formatClock(left);
  clock.classList.toggle('low', low);
  const bar = $('timer-bar');
  bar.style.width = phase === 'drawing' ? `${Math.min(100, (left / roundMs) * 100)}%` : '0%';
  bar.classList.toggle('low', low);
  const tag = $('timer-tag');
  tag.hidden = !((countdown.paused && phase === 'drawing') || phase === 'between');
  tag.textContent = phase === 'between' ? 'next round' : 'paused';
}

function renderPlayers(): void {
  const ul = $('players');
  ul.replaceChildren(
    ...[...players]
      .sort((a, b) => b.score - a.score)
      .map((p) => {
        const li = document.createElement('li');
        li.classList.toggle('off', !p.connected);
        const name = document.createElement('span');
        name.textContent = `${p.name}${p.playerId === client.playerId ? ' (you)' : ''}${p.connected ? '' : ' · offline'}`;
        const score = document.createElement('span');
        score.className = 'mono';
        score.textContent = String(p.score);
        li.append(name, score);
        return li;
      }),
  );
}

function renderGuesses(guesses: readonly Guess[] | null, note = ''): void {
  const ol = $('guesses');
  $('guess-note').textContent = note;
  if (!guesses || guesses.length === 0) {
    const li = document.createElement('li');
    li.className = 'muted';
    li.textContent = 'Waiting for the first guess…';
    ol.replaceChildren(li);
    return;
  }
  ol.replaceChildren(
    ...guesses.slice(0, 3).map((g) => {
      const li = document.createElement('li');
      const label = document.createElement('span');
      label.className = 'g-label';
      label.textContent = g.label;
      const pct = document.createElement('span');
      pct.className = 'mono muted';
      pct.textContent = `${Math.round(g.confidence * 100)}%`;
      const bar = document.createElement('div');
      bar.className = 'g-bar';
      bar.style.width = `${Math.max(2, g.confidence * 100)}%`;
      li.append(label, pct, bar);
      return li;
    }),
  );
}

function chatLine(text: string, by?: string): void {
  const log = $('chat-log');
  const li = document.createElement('li');
  if (by === undefined) {
    li.className = 'sys';
    li.textContent = text;
  } else {
    const b = document.createElement('b');
    b.textContent = `${by}: `;
    li.append(b, document.createTextNode(text));
  }
  log.append(li);
  while (log.children.length > 100) log.firstElementChild?.remove();
  log.scrollTop = log.scrollHeight;
}

function setPhase(p: 'drawing' | 'between', overlay = ''): void {
  phase = p;
  const el = $('round-over');
  el.hidden = p === 'drawing';
  el.textContent = overlay || 'Next round starts soon';
}

function setAiDown(down: boolean): void {
  $('ai-banner').hidden = !down;
  if (down) countdown.pause(Date.now());
  else if (phase === 'drawing') countdown.resume(Date.now());
}

function onStatus(s: Status): void {
  $('status').textContent = s;
  $('status-dot').classList.toggle('on', s === 'connected');
  repaint();
}

function onMessage(msg: ServerMsg): void {
  const now = Date.now();
  switch (msg.type) {
    case 'state':
      $('room-label').textContent = msg.room;
      $('round').textContent = String(msg.round);
      $('word').textContent = msg.word;
      players = msg.players;
      renderPlayers();
      setPhase(msg.phase);
      countdown.set(msg.timeLeftMs, msg.paused && msg.phase === 'drawing', now);
      $('ai-banner').hidden = !msg.paused;
      break;
    case 'round_start':
      $('round').textContent = String(msg.round);
      $('word').textContent = msg.word;
      roundMs = msg.durationMs;
      countdown.set(msg.durationMs, !$('ai-banner').hidden, now);
      setPhase('drawing');
      renderGuesses(null);
      chatLine(`Round ${msg.round}: draw "${msg.word}"`);
      break;
    case 'round_end': {
      const text = msg.reason === 'guessed' ? `The AI got it: ${msg.word}!` : `Time's up — it was ${msg.word}`;
      setPhase('between', text);
      countdown.set(5_000, false, now);
      const byId = new Map(msg.scores.map((s) => [s.playerId, s.score]));
      players = players.map((p) => ({ ...p, score: byId.get(p.playerId) ?? p.score }));
      renderPlayers();
      chatLine(text);
      break;
    }
    case 'ai_guess':
      renderGuesses(msg.guesses, `seq ${msg.seq}`);
      break;
    case 'ai_status':
      setAiDown(!msg.available);
      break;
    case 'players':
      players = msg.players;
      renderPlayers();
      break;
    case 'chat':
      chatLine(msg.text, msg.name);
      break;
    case 'reconnect':
      chatLine('Server is restarting: reconnecting…');
      break;
    case 'error':
      chatLine(`Server: ${msg.message} (${msg.code})`);
      break;
    default:
      break;
  }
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
    if (phase === 'drawing') client.clear();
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
    if (phase !== 'drawing' || e.button > 0) return;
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
  const { room, name } = await askToJoin();
  client = new GameClient({
    url: wsUrl(), room, name, playerId: playerId(),
    onMessage, onStatus, onBoard: repaint,
    log: (event, data) => console.info(JSON.stringify({ event, ...data })),
  }).start();
  requestAnimationFrame(frame);
  setInterval(renderTimer, 200);
}

void main();
