// Validates contracts/ (P0.5-1): run by `npm run lint` here, i.e. by `make lint` and CI.
//   fixtures/*.jsonl          every line must be valid
//   fixtures/invalid/*.jsonl  every line must be INVALID, for the reason it names: "expect" is
//                             "<ajv keyword> <instancePath> [<property>]" of an error the line
//                             must produce (property: required for required/additionalProperties)
//   fixtures/lenient/*.jsonl  what a lenient receiver does: known types with unknown fields are
//                             rejected as sent and accepted once unknown fields are dropped;
//                             unknown types are ignored
//   coverage                  every message type and shared Redis/HTTP shape has a valid example
//   metrics.json              names, types, buckets; same names as services.md
// Usage: node validate.mjs [contracts-dir]   (exit 1 on any problem)
import { readFileSync, readdirSync, existsSync, statSync } from 'node:fs';
import { join, resolve, dirname, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import Ajv2020 from 'ajv/dist/2020.js';

const dir = resolve(process.argv[2] ?? dirname(fileURLToPath(import.meta.url)));
const SCHEMAS = ['ws-protocol.schema.json', 'ai-stream.schema.json', 'services.schema.json'];
const BASE = 'https://drawguess.local/contracts/';
const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5];
const MAX_FRAME_BYTES = 16 * 1024; // I1: one text frame is at most 16 KB
const ARCHITECTURE_METRICS = [
  ['drawguess_ws_connections', 'gauge', 'game-server'],
  ['drawguess_rooms_active', 'gauge', 'game-server'],
  ['drawguess_stroke_fanout_seconds', 'histogram', 'game-server'],
  ['drawguess_reconnects_total', 'counter', 'game-server'],
  ['drawguess_rounds_interrupted_total', 'counter', 'game-server'],
  ['drawguess_ai_circuit_open', 'gauge', 'game-server'],
  ['drawguess_ai_inference_seconds', 'histogram', 'ai-inference'],
  ['drawguess_ai_snapshots_processed_total', 'counter', 'ai-inference'],
  ['drawguess_ai_queue_pending', 'gauge', 'ai-inference'],
];
const WS = 'ws-protocol.schema.json#/$defs/';
const AI = 'ai-stream.schema.json#/$defs/';
const SV = 'services.schema.json#/$defs/';

const problems = [];
const problem = (where, what) => problems.push(`${where}: ${what}`);

function makeAjv(opts = {}) {
  const ajv = new Ajv2020({ strict: true, allErrors: true, ...opts });
  for (const f of SCHEMAS) ajv.addSchema(JSON.parse(readFileSync(join(dir, f), 'utf8')));
  return ajv;
}

let strictAjv;
let lenientAjv;
try {
  strictAjv = makeAjv();
  // `true`, not 'all': strip only objects declared additionalProperties:false. 'all' also strips
  // inside subschemas such as playerList's `contains`, silently dropping playerId/name/score.
  lenientAjv = makeAjv({ removeAdditional: true });
  for (const f of SCHEMAS) {
    if (!strictAjv.getSchema(BASE + f)) throw new Error(`${f}: $id must be ${BASE + f}`);
  }
} catch (e) {
  console.error(`FAIL schemas do not compile: ${e.message}`);
  process.exit(1);
}

const isStr = (v) => typeof v === 'string';
const ROOM = /^room:[a-z0-9-]{1,32}$/;
const ROOM_KEY = (suffix) => new RegExp(`^room:[a-z0-9-]{1,32}:${suffix}$`);
const PENDING = /^ai:pending:[a-z0-9-]{1,32}:(a|b)$/;

// Which definitions a fixture line is checked against (all must pass), and the value.
// Returns { error } when the line itself is malformed.
function route(line) {
  const need = (field) => (line[field] === undefined ? { error: `missing "${field}"` } : null);
  switch (line.ch) {
    case 'ws': {
      if (!['c2s', 's2c'].includes(line.dir)) return { error: `dir must be c2s or s2c, got ${JSON.stringify(line.dir)}` };
      const m = need('msg');
      if (m) return m;
      // Look up definitions only for well-formed type names (never build a JSON pointer from
      // arbitrary input); anything else maps to a name that has no definition.
      const type = isStr(line.msg?.type) && /^[a-z_]+$/.test(line.msg.type) ? line.msg.type : '?';
      const entry = line.dir === 'c2s' ? 'clientMessage' : 'serverMessage';
      return { refs: [`${WS}${line.dir}_${type}`, `${WS}${entry}`], value: line.msg, ws: true };
    }
    case 'pubsub': {
      if (!isStr(line.channel) || !ROOM.test(line.channel)) return { error: `bad channel ${JSON.stringify(line.channel)}` };
      const m = need('msg');
      if (m) return m;
      const refs = [`${AI}pubsubEnvelope`];
      // Workers publish only ai_guess, and only workers publish ai_guess (I2).
      const fromWorker = isStr(line.msg?.origin) && line.msg.origin.startsWith('ai-inference/');
      if (fromWorker || line.msg?.msg?.type === 'ai_guess') refs.push(`${AI}aiGuessEnvelope`);
      return { refs, value: line.msg };
    }
    case 'stream': {
      const m = need('fields');
      if (m) return m;
      if (line.key === 'ai:snapshots') return { refs: [`${AI}snapshotEntry`], value: line.fields };
      if (line.key === 'ai:dead') return { refs: [`${AI}deadEntry`], value: line.fields };
      return { error: `unknown stream ${JSON.stringify(line.key)}` };
    }
    case 'redis': {
      const m = need('value');
      if (m) return m;
      if (!isStr(line.key)) return { error: 'key must be a string' };
      if (ROOM_KEY('strokes:(a|b)').test(line.key)) return { refs: [`${AI}strokeListItem`], value: line.value };
      if (ROOM_KEY('state').test(line.key) && line.field === 'round') return { refs: [`${AI}stateRound`], value: line.value };
      if (line.key === 'ai:last_ok') return { refs: [`${AI}lastOkValue`], value: line.value };
      if (PENDING.test(line.key)) return { refs: [`${AI}pendingValue`], value: line.value };
      return { error: `unknown redis key ${JSON.stringify(line.key)}${line.field ? ` field ${line.field}` : ''}` };
    }
    case 'http': {
      const m = need('value');
      if (m) return m;
      if (line.key === 'GET /internal/rooms') return { refs: [`${SV}internalRooms`], value: line.value };
      return { error: `unknown endpoint ${JSON.stringify(line.key)}` };
    }
    case 'log': {
      const m = need('value');
      return m ?? { refs: [`${SV}logLine`], value: line.value };
    }
    default:
      return { error: `unknown ch ${JSON.stringify(line.ch)}` };
  }
}

function check(ajv, ref, value) {
  const validate = ajv.getSchema(BASE + ref);
  if (!validate) return { known: false };
  const ok = validate(value);
  return { known: true, ok, errors: validate.errors ?? [], text: ajv.errorsText(validate.errors) };
}

function checkAll(ajv, refs, value) {
  const errors = [];
  const texts = [];
  for (const ref of refs) {
    const c = check(ajv, ref, value);
    if (!c.known) return { known: false, ref };
    if (!c.ok) { errors.push(...c.errors); texts.push(`${ref.split('#/$defs/')[1]}: ${c.text}`); }
  }
  return { known: true, ok: errors.length === 0, errors, text: texts.join('; ') };
}

function readLines(file) {
  const out = [];
  readFileSync(file, 'utf8').split('\n').forEach((text, i) => {
    if (text.trim() === '') return;
    const where = `${relative(dir, file)}:${i + 1}`;
    let line;
    try {
      line = JSON.parse(text);
    } catch (e) {
      problem(where, `not JSON (${e.message})`);
      return;
    }
    if (line === null || typeof line !== 'object' || Array.isArray(line)) problem(where, 'a fixture line must be a JSON object');
    else out.push({ where, line });
  });
  return out;
}

// fixtures/ holds *.jsonl plus the folders invalid/ and lenient/ (also *.jsonl); nothing else.
const FOLDERS = { '': 'valid', invalid: 'invalid', lenient: 'lenient' };
const files = { valid: [], invalid: [], lenient: [] };
function scan(sub) {
  const d = join(dir, 'fixtures', sub);
  if (!existsSync(d)) return;
  for (const name of readdirSync(d).sort()) {
    const p = join(d, name);
    if (statSync(p).isDirectory()) {
      if (sub === '' && name in FOLDERS) scan(name);
      else problem(relative(dir, p), 'unexpected folder (fixtures/, fixtures/invalid/, fixtures/lenient/ only)');
    } else if (name.endsWith('.jsonl')) files[FOLDERS[sub]].push(p);
    else problem(relative(dir, p), 'unexpected file (only .jsonl fixtures)');
  }
}
scan('');

// The WebSocket message a line carries (a Pub/Sub envelope's msg is forwarded to clients as is).
const wsMessage = (line) => (line.ch === 'ws' ? line.msg : line.ch === 'pubsub' ? line.msg?.msg : undefined);

// I1: one text frame is at most 16 KB (UTF-8 bytes of the JSON as sent).
function frameProblem(line) {
  const msg = wsMessage(line);
  if (msg === undefined) return null;
  const bytes = Buffer.byteLength(JSON.stringify(msg));
  return bytes > MAX_FRAME_BYTES ? `${bytes} bytes: larger than one ${MAX_FRAME_BYTES}-byte WebSocket frame` : null;
}

// ai_guess lists the top 3 best first: guesses[0] is what the owning game-server compares.
function guessOrderProblem(line) {
  const msg = wsMessage(line);
  if (msg?.type !== 'ai_guess') return null;
  const c = msg.guesses.map((g) => g.confidence);
  return c.every((v, i) => i === 0 || c[i - 1] >= v) ? null : `guesses must be best first (confidence ${c.join(', ')})`;
}

// The schema pattern cannot reject 2026-02-30; a real toISOString() value round-trips.
function isCalendarTs(ts) {
  const d = new Date(ts);
  return !Number.isNaN(d.getTime()) && d.toISOString() === ts;
}

const typeName = (t) => (isStr(t) && /^[a-z_]+$/.test(t) ? t : '?');

const covered = new Set();
const counts = { valid: 0, invalid: 0, lenient: 0, ignored: 0 };

for (const file of files.valid) {
  for (const { where, line } of readLines(file)) {
    const r = route(line);
    if (r.error) { problem(where, r.error); continue; }
    const c = checkAll(strictAjv, r.refs, r.value);
    if (!c.known) { problem(where, `no schema definition ${c.ref}`); continue; }
    if (!c.ok) { problem(where, `should be valid: ${c.text}`); continue; }
    const tooBig = frameProblem(line);
    if (tooBig) { problem(where, tooBig); continue; }
    const order = guessOrderProblem(line);
    if (order) { problem(where, order); continue; }
    if (line.ch === 'log' && !isCalendarTs(line.value.ts)) { problem(where, `ts ${line.value.ts} is not a real date and time`); continue; }
    for (const ref of r.refs) covered.add(ref);
    counts.valid++;
  }
}

for (const file of files.invalid) {
  for (const { where, line } of readLines(file)) {
    if (!isStr(line.why) || !line.why) problem(where, 'an invalid fixture needs a "why"');
    const m = isStr(line.expect) ? line.expect.match(/^(\S+) (\S*)(?: (\S+))?$/) : null;
    if (!m) { problem(where, 'an invalid fixture needs "expect": "<ajv keyword> <instancePath> [<property>]"'); continue; }
    if (['required', 'additionalProperties'].includes(m[1]) && !m[3]) {
      problem(where, `"expect": "${m[1]} <instancePath> <property>" must name the property`);
      continue;
    }
    const r = route(line);
    if (r.error) { problem(where, `cannot route (${r.error}); an invalid fixture must break the schema, not the routing`); continue; }
    // expect is matched only against the definition chosen by type: the direction entry points
    // and the envelope's msg are oneOfs, whose non-matching branches report unrelated errors.
    const c = check(strictAjv, r.refs[0], r.value);
    if (!c.known) { problem(where, `no schema definition ${r.refs[0]}`); continue; }
    if (c.ok) { problem(where, `should be INVALID (${line.why}) but passes`); continue; }
    let errors = c.errors;
    if (line.ch === 'pubsub') {
      // Envelope-level errors (origin, required, the if/then rules, "msg matches no type"),
      // plus the inner message checked on its own against s2c_<type>, paths under /msg.
      // "oneOf /msg" (no server type matches) counts only when msg.type is not a server type;
      // for a known type the reason must come from that type's own definition.
      const inner = check(strictAjv, `${WS}s2c_${typeName(r.value?.msg?.type)}`, r.value?.msg);
      errors = c.errors.filter(
        (e) =>
          !e.instancePath.startsWith('/msg') ||
          e.schemaPath.includes('/allOf/') ||
          (e.instancePath === '/msg' && e.keyword === 'oneOf' && !inner.known) ||
          (e.instancePath === '/msg' && e.keyword === 'type'),
      );
      if (inner.known) errors = errors.concat(inner.errors.map((e) => ({ ...e, instancePath: `/msg${e.instancePath}` })));
    }
    const acceptedBy = r.refs.slice(1).find((ref) => check(strictAjv, ref, r.value).ok);
    if (line.ch === 'pubsub' && acceptedBy) {
      problem(where, `${acceptedBy.split('#/$defs/')[1]} accepts it, though ${r.refs[0].split('#/$defs/')[1]} rejects it`);
      continue;
    }
    if (line.ch === 'ws' && check(strictAjv, r.refs[1], r.value).ok) {
      problem(where, `${r.refs[1].split('#/$defs/')[1]} accepts it, though ${r.refs[0].split('#/$defs/')[1]} rejects it`);
      continue;
    }
    const [, keyword, path, prop] = m;
    const propOf = (e) => e.params?.missingProperty ?? e.params?.additionalProperty;
    const hit = (e) => e.keyword === keyword && e.instancePath === path && (prop === undefined || propOf(e) === prop);
    if (!errors.some(hit)) {
      const got = [...new Set(errors.map((e) => `${e.keyword} ${e.instancePath}${propOf(e) ? ` ${propOf(e)}` : ''}`))].join(', ');
      problem(where, `rejected, but not for "${line.expect}" (${line.why}); errors: ${got}`);
      continue;
    }
    counts.invalid++;
  }
}

// How a lenient receiver reads a message: pick the definition by `type` (unknown type:
// ignore), drop unknown fields, validate. Never strip through a oneOf (the direction entry
// points, the envelope's msg): ajv's removeAdditional also strips fields while trying the
// branches that do not match.
const isObj = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const ORIGIN = /^[a-z][a-z0-9-]*\/[A-Za-z0-9._-]+$/;

// Drop unknown fields with removeAdditional, then re-check the stripped copy strictly: a
// receiver must end up with every field the contract defines, not a silently trimmed object.
function stripAndCheck(ref, value, refs) {
  const v = structuredClone(value);
  const l = check(lenientAjv, ref, v);
  if (!l.ok) return l;
  const s = checkAll(strictAjv, refs, v);
  return s.ok ? { ok: true, value: v } : { ok: false, text: `stripping unknown fields lost data: ${s.text}` };
}

function lenientRead(line, r) {
  if (line.ch === 'pubsub' && (!isObj(line.msg) || line.msg.msg === undefined)) {
    return { ok: false, malformed: true, text: 'the envelope is an object with a msg' };
  }
  const msg = wsMessage(line);
  if (msg !== undefined) {
    // Only a well-formed message of an unknown type is ignored; a malformed one is an error.
    if (!isObj(msg) || !isStr(msg.type)) return { ok: false, malformed: true, text: 'a message is an object with a string type' };
    if (line.ch === 'pubsub' && !(isStr(line.msg.origin) && ORIGIN.test(line.msg.origin))) {
      return { ok: false, malformed: true, text: 'the envelope needs a valid origin' };
    }
    const tooBig = frameProblem(line);
    if (tooBig) return { ok: false, malformed: true, text: tooBig };
  }
  if (line.ch === 'ws') {
    const ref = r.refs[0];
    if (!strictAjv.getSchema(BASE + ref)) return { ignored: true };
    return stripAndCheck(ref, r.value, r.refs);
  }
  if (line.ch === 'pubsub') {
    const ref = `${WS}s2c_${typeName(r.value.msg.type)}`;
    if (!strictAjv.getSchema(BASE + ref)) return { ignored: true };
    const inner = stripAndCheck(ref, r.value.msg, [ref]);
    if (!inner.ok) return inner;
    const known = Object.keys(strictAjv.getSchema(`${BASE}${AI}pubsubEnvelope`).schema.properties);
    const envelope = Object.fromEntries(Object.entries(r.value).filter(([k]) => known.includes(k)));
    envelope.msg = inner.value;
    return checkAll(strictAjv, r.refs, envelope);
  }
  return stripAndCheck(r.refs[0], r.value, r.refs);
}

for (const file of files.lenient) {
  for (const { where, line } of readLines(file)) {
    if (!isStr(line.why) || !line.why) problem(where, 'a lenient fixture needs a "why"');
    const r = route(line);
    if (r.error) { problem(where, r.error); continue; }
    const read = lenientRead(line, r);
    if (read.malformed) { problem(where, `malformed: ${read.text}`); continue; }
    if (read.ignored) {
      if (line.expect !== 'ignored') problem(where, 'unknown type: a receiver ignores it; mark the line "expect": "ignored"');
      else counts.ignored++;
      continue;
    }
    if (line.expect === 'ignored') { problem(where, 'expected to be ignored, but its type is known'); continue; }
    const strict = checkAll(strictAjv, r.refs, r.value);
    if (strict.ok) problem(where, 'has no unknown field: strict validation should reject it');
    if (!read.ok) { problem(where, `should be valid once unknown fields are dropped: ${read.text}`); continue; }
    const order = guessOrderProblem(line);
    if (order) { problem(where, order); continue; }
    counts.lenient++;
  }
}

if (counts.invalid === 0) problem('fixtures/invalid', 'no invalid fixtures');
if (counts.lenient === 0 || counts.ignored === 0) problem('fixtures/lenient', 'needs both unknown-field and unknown-type lines');

// Coverage: every message type, both direction entry points, every shared shape.
const required = [];
for (const [file, keep] of [
  ['ws-protocol.schema.json', /^(c2s_|s2c_|clientMessage$|serverMessage$)/],
  ['ai-stream.schema.json', /^(?!decimal$|roomId$)/],
  ['services.schema.json', /./],
]) {
  const defs = JSON.parse(readFileSync(join(dir, file), 'utf8')).$defs;
  for (const name of Object.keys(defs)) if (keep.test(name)) required.push(`${file}#/$defs/${name}`);
}
for (const ref of required) if (!covered.has(ref)) problem('coverage', `no valid fixture for ${ref}`);

// metrics.json, and the same metric names in services.md
try {
  const m = JSON.parse(readFileSync(join(dir, 'metrics.json'), 'utf8'));
  if (JSON.stringify(m.histogramBuckets) !== JSON.stringify(BUCKETS)) {
    problem('metrics.json', `histogramBuckets must be ${JSON.stringify(BUCKETS)}`);
  }
  if (!Array.isArray(m.metrics) || m.metrics.length === 0) throw new Error('metrics must be a non-empty list');
  const seen = new Set();
  for (const x of m.metrics) {
    const w = `metrics.json ${x.name}`;
    if (!/^drawguess_[a-z0-9_]+$/.test(x.name)) problem(w, 'name must match drawguess_[a-z0-9_]+');
    if (seen.has(x.name)) problem(w, 'duplicate');
    seen.add(x.name);
    if (!['counter', 'gauge', 'histogram'].includes(x.type)) problem(w, `unknown type ${x.type}`);
    if ((x.type === 'counter') !== x.name.endsWith('_total')) problem(w, 'counters, and only counters, end in _total');
    if ((x.type === 'histogram') !== x.name.endsWith('_seconds')) problem(w, 'histograms, and only histograms, end in _seconds');
    if (!['game-server', 'ai-inference'].includes(x.service)) problem(w, `unknown service ${x.service}`);
  }
  // The names the dashboards, alerts and KEDA already use (architecture §8): removing or
  // retyping one is a contract change, so this list changes together with metrics.json.
  for (const [name, type, service] of ARCHITECTURE_METRICS) {
    const x = m.metrics.find((y) => y.name === name);
    if (!x) problem('metrics.json', `missing ${name} (docs/architecture.md §8)`);
    else if (x.type !== type || x.service !== service) problem('metrics.json', `${name} must be a ${type} of ${service} (docs/architecture.md §8)`);
  }
  // services.md "Per service" table: each service's row lists exactly its metrics.
  const md = readFileSync(join(dir, 'services.md'), 'utf8');
  for (const service of ['game-server', 'ai-inference']) {
    const row = md.split('\n').find((l) => l.startsWith(`| ${service} |`)) ?? '';
    const listed = new Set(row.match(/drawguess_[a-z0-9_]+/g) ?? []);
    const want = new Set(m.metrics.filter((x) => x.service === service).map((x) => x.name));
    for (const n of want) if (!listed.has(n)) problem('services.md', `the ${service} row does not list ${n} (metrics.json)`);
    for (const n of listed) if (!want.has(n)) problem('services.md', `the ${service} row lists ${n}, which metrics.json does not give to ${service}`);
  }
} catch (e) {
  problem('metrics.json', e.message);
}

if (problems.length) {
  for (const p of problems) console.error(`FAIL ${p}`);
  console.error(`contracts: ${problems.length} problem(s)`);
  process.exit(1);
}
console.log(
  `contracts: ${counts.valid} valid, ${counts.invalid} invalid (rejected for the expected reason), ` +
    `${counts.lenient} lenient + ${counts.ignored} ignored; ${required.length} definitions covered; metrics.json ok`,
);
