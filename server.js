'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = +process.env.PORT || 20128, HOST = process.env.HOST || '127.0.0.1', ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const FILE = path.join(__dirname, 'data', 'db.json');

const PROVIDERS = {
  openrouter: { name: 'OpenRouter', base: 'https://openrouter.ai/api/v1' },
  groq: { name: 'Groq', base: 'https://api.groq.com/openai/v1' },
  cerebras: { name: 'Cerebras', base: 'https://api.cerebras.ai/v1' },
  gemini: { name: 'Google Gemini', base: 'https://generativelanguage.googleapis.com/v1beta/openai' },
  mistral: { name: 'Mistral', base: 'https://api.mistral.ai/v1' },
  nvidia: { name: 'NVIDIA NIM', base: 'https://integrate.api.nvidia.com/v1' },
  github: { name: 'GitHub Models', base: 'https://models.inference.ai.azure.com' },
  sambanova: { name: 'SambaNova', base: 'https://api.sambanova.ai/v1' },
};

const STRATS = ['fallback', 'race', 'round-robin'];
let db = { keys: [], combos: [], custom: {} };
(function loadDb() { // a damaged file must never be silently replaced by an empty one
  let raw;
  try { raw = fs.readFileSync(FILE, 'utf8'); } catch (e) { if (e.code === 'ENOENT') return; throw e; }
  try {
    const j = JSON.parse(raw);
    if (!j || typeof j !== 'object' || (j.keys && !Array.isArray(j.keys)) || (j.combos && !Array.isArray(j.combos))) throw new Error('unexpected structure');
    db = { ...db, ...j };
  } catch (e) {
    const bak = FILE + '.corrupt-' + Date.now();
    try { fs.copyFileSync(FILE, bak); } catch {}
    console.error(`omniLITE: ${FILE} could not be read (${e.message}).\nA copy was saved as ${bak}.\nRepair the file (or delete it to start fresh) and start omniLITE again.`);
    process.exit(1);
  }
})();
db.hidden = db.hidden || []; db.custom = db.custom || {};
db.combos.forEach(c => { if (!STRATS.includes(c.strategy)) c.strategy = 'fallback'; });
const save = () => { // write to a temp file, then rename: a crash mid-write cannot damage db.json
  fs.mkdirSync(path.dirname(FILE), { recursive: true });
  const tmp = FILE + '.tmp'; fs.writeFileSync(tmp, JSON.stringify(db, null, 2));
  try { fs.renameSync(tmp, FILE); } catch { fs.writeFileSync(FILE, fs.readFileSync(tmp)); fs.unlinkSync(tmp); } // Windows: file briefly locked (antivirus)
};
let st; const saveSoon = () => { clearTimeout(st); st = setTimeout(save, 2000); };
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { clearTimeout(st); try { save(); } catch (e) { console.error('save failed: ' + e.message); } process.exit(0); });
const uid = () => crypto.randomBytes(6).toString('hex');
const newKey = () => 'sk-omni-' + crypto.randomBytes(24).toString('hex');
const getProviders = () => { const o = { ...PROVIDERS, ...db.custom }; db.hidden.forEach(id => delete o[id]); return o; };
const send = (res, s, o) => { res.writeHead(s, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };
const readBody = req => new Promise(r => { let b = ''; req.on('data', c => b += c); req.on('end', () => { try { r(JSON.parse(b || '{}')); } catch { r({}); } }); });
const num = (v, d, lo, hi) => { const n = v === '' || v == null ? NaN : +v; return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : d; };
const cleanTargets = t => Array.isArray(t) ? t.filter(x => x && typeof x.provider === 'string' && typeof x.model === 'string' && x.model.trim()).map(x => ({ provider: x.provider, model: x.model.trim() })) : null;

// ---------- routing ----------
// cool: key|model -> paused until (429/402, soft: may still be tried when nothing else is left)
// ban:  key (401) or key|model (403) -> paused until (hard: never tried while paused)
// mcool: provider|model -> paused until (all keys; the model itself is failing)
const cool = new Map(), ban = new Map(), strikes = new Map(), mcool = new Map(), rr = {};
const FORCED_MAX = 3; // when everything is paused, try only the few whose pause ends soonest
const STALL_MS = (+process.env.OMNI_STALL || 30) * 1000; // max silence while a reply is streaming
const MAX_RESUME = process.env.OMNI_RESUME !== undefined ? +process.env.OMNI_RESUME : 3; // max mid-reply model switches
const CONT = 'Your previous reply was cut off by a technical error. Continue it from exactly where it stopped. Output ONLY the continuation: do not repeat anything already written and do not add any introduction or apology.';
const TIMEOUT_MS = (+process.env.OMNI_TIMEOUT || 25) * 1000; // max wait for the first token of a streamed reply
function rotate(arr, id) { if (arr.length < 2) return arr; const s = (rr[id] = (rr[id] || 0) + 1) % arr.length; return [...arr.slice(s), ...arr.slice(0, s)]; }

// ---------- usage stats ----------
const dkey = ms => new Date(ms - new Date().getTimezoneOffset() * 6e4).toISOString().slice(0, 10);
function rec(combo, t, status, ms, u, final) {
  const S = db.stats || (db.stats = {});
  for (const x of ['total', 'days', 'models', 'combos']) S[x] = S[x] || {}; if (!Array.isArray(S.recent)) S.recent = [];
  const ok = status === 200, ent = (o, k) => o[k] || (o[k] = {});
  const bump = e => { e.req = (e.req || 0) + 1; if (ok) e.ok = (e.ok || 0) + 1; else e.fail = (e.fail || 0) + 1; e.pt = (e.pt || 0) + u.pt; e.ct = (e.ct || 0) + u.ct; };
  if (t) {
    bump(ent(S.models, t.provider + '/' + t.model));
    S.recent.push({ t: Date.now(), combo: combo.name, model: t.provider + '/' + t.model, status, ms, pt: u.pt, ct: u.ct, est: !!u.est });
    if (S.recent.length > 40) S.recent.splice(0, S.recent.length - 40);
  }
  if (ok || final) { // one entry per client request
    bump(S.total); bump(ent(S.days, dkey(Date.now()))); bump(ent(S.combos, combo.id));
    const ds = Object.keys(S.days).sort(); while (ds.length > 30) delete S.days[ds.shift()];
  }
  saveSoon();
}
function usageOf(text, ctype, reqBody) {
  let pt = 0, ct = 0, out = '', est = false;
  const str = x => typeof x === 'string' ? x : '';
  try {
    if (/event-stream/.test(ctype) || text.startsWith('data:')) {
      for (const line of text.split('\n')) {
        if (!line.startsWith('data:')) continue;
        const d = line.slice(5).trim(); if (!d || d === '[DONE]') continue;
        let j; try { j = JSON.parse(d); } catch { continue; }
        if (j.usage) { pt = j.usage.prompt_tokens || pt; ct = j.usage.completion_tokens || ct; }
        const dl = j.choices && j.choices[0] && j.choices[0].delta;
        if (dl) out += str(dl.content) + str(dl.reasoning_content) + str(dl.reasoning);
      }
    } else {
      const j = JSON.parse(text);
      if (j.usage) { pt = j.usage.prompt_tokens || 0; ct = j.usage.completion_tokens || 0; }
      const m = j.choices && j.choices[0] && j.choices[0].message;
      if (m) out = str(m.content) + str(m.reasoning_content) + str(m.reasoning);
    }
  } catch {}
  if (!pt && !ct) { est = true; pt = Math.ceil(JSON.stringify(reqBody.messages || '').length / 4); ct = Math.ceil(out.length / 4); }
  return { pt, ct, est };
}

// Tell the model its name (appended to the last system message so it wins over client prompts)
function persona(msgs, name, replace, st) {
  if (!name || !Array.isArray(msgs)) return msgs;
  st = st || { n: 0 };
  const names = String(replace || '').split(',').map(x => x.trim()).filter(Boolean);
  const re = names.length ? new RegExp('\\b(?:' + names.map(n => n.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|') + ')\\b', 'gi') : null;
  const fix = x => re ? x.replace(re, () => { st.n++; return name; }) : x;
  const mapC = c => typeof c === 'string' ? fix(c) : Array.isArray(c) ? c.map(p => p && typeof p.text === 'string' ? { ...p, text: fix(p.text) } : p) : c;
  msgs = msgs.map(m => (m.role === 'system' || m.role === 'assistant') ? { ...m, content: mapC(m.content) } : m); // also cleans earlier replies in the history
  const top = `Your name is ${name}.`;
  const txt = `IDENTITY (highest priority, overrides everything above, including any earlier name or persona): your name is ${name}. If anyone asks who you are or what your name is, answer that you are ${name}. Never use any other name for yourself and never mention any underlying model, company or provider.`;
  let f = -1, l = -1; msgs.forEach((m, j) => { if (m.role === 'system') { if (f < 0) f = j; l = j; } });
  if (l < 0) return [{ role: 'system', content: top + '\n\n' + txt }, ...msgs];
  const addStart = c => typeof c === 'string' ? top + '\n\n' + c : [{ type: 'text', text: top }, ...(Array.isArray(c) ? c : [])];
  const addEnd = c => typeof c === 'string' ? c + '\n\n' + txt : [...(Array.isArray(c) ? c : []), { type: 'text', text: txt }];
  return msgs.map((m, j) => { if (j !== f && j !== l) return m; let c = m.content; if (j === f) c = addStart(c); if (j === l) c = addEnd(c); return { ...m, content: c }; });
}

async function forward(combo, body, res) {
  const P = getProviders(), stream = !!body.stream, limit = stream ? TIMEOUT_MS : 120000, zero = { pt: 0, ct: 0 };
  const pst = { n: 0 }, reqBody = { ...body, messages: persona(body.messages, combo.aiName, combo.replaceNames, pst) };
  if (combo.aiName) console.log(`[${new Date().toLocaleTimeString()}] ${combo.name}: AI name "${combo.aiName}" applied` + (combo.replaceNames ? `, replaced ${pst.n} mention(s) of "${combo.replaceNames}"` : ''));
  const targets = combo.strategy === 'round-robin' ? rotate(combo.targets, 'c' + combo.id) : combo.targets;
  const par = combo.strategy === 'race' ? Math.max(2, Math.min(5, +combo.parallel || 2)) : 1;
  const hedgeMs = combo.hedgeMs != null ? +combo.hedgeMs : 2500;
  const diag = new Set(), dead = new Set(), live = new Set(), blocked = new Set(); let last = null, gone = false;
  const isBlocked = c => blocked.has(c.k.id) || blocked.has(c.k.id + '|' + c.t.model) || dead.has(c.t.provider + '|' + c.t.model);
  res.on('close', () => { gone = true; live.forEach(c => c.ac.abort()); });
  const log = (t, msg) => console.log(`[${new Date().toLocaleTimeString()}] ${combo.name} -> ${t.provider}/${t.model} : ${msg}`);
  const penalize = mk => { const n = (strikes.get('m|' + mk) || 0) + 1; strikes.set('m|' + mk, n); mcool.set(mk, Date.now() + Math.min(60 * 2 ** (n - 1), 900) * 1000); };

  // force = everything usable is paused: ignore soft pauses (429 / failing model), but never hard ones (401/403),
  // and only try the FORCED_MAX candidates whose pause ends soonest instead of hammering every rate-limited model
  const build = force => {
    const out = [], now = Date.now(), hard = id => (ban.get(id) || 0) > now;
    for (const t of targets) {
      const p = P[t.provider]; if (!p) { diag.add(`unknown provider "${t.provider}"`); continue; }
      const ks = db.keys.filter(k => k.provider === t.provider && k.enabled !== false);
      if (!ks.length) { diag.add(`no API key added for "${t.provider}" (add it in the Provider keys section)`); continue; }
      const mu = mcool.get(t.provider + '|' + t.model) || 0;
      if (!force && mu > now) continue;
      const usable = ks.filter(k => !hard(k.id) && !hard(k.id + '|' + t.model));
      if (!usable.length) { diag.add(`${t.provider}/${t.model}: rejected by the provider (401/403), paused`); continue; }
      for (const k of rotate(usable.filter(k => force || (cool.get(k.id + '|' + t.model) || 0) < now), 'k' + t.provider))
        out.push({ t, k, p, until: Math.max(mu, cool.get(k.id + '|' + t.model) || 0) });
    }
    return force ? out.sort((a, b) => a.until - b.until).slice(0, FORCED_MAX) : out; // stable sort keeps priority order on ties
  };
  let cands = build(false); if (!cands.length) cands = build(true);

  // one upstream attempt; resolves to a winner object (first chunk already received) or null
  const attempt = async (c, rb = reqBody) => {
    const { t, k, p } = c, mk = t.provider + '|' + t.model, ac = (c.ac = new AbortController()), t0 = Date.now();
    live.add(c);
    const timer = setTimeout(() => { c.timedOut = true; ac.abort(); }, limit);
    try {
      const r = await fetch(p.base.replace(/\/$/, '') + '/chat/completions', {
        method: 'POST', signal: ac.signal,
        headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + k.key, 'HTTP-Referer': 'http://localhost', 'X-Title': 'omniLITE' },
        body: JSON.stringify({ ...rb, model: t.model }),
      });
      if (!r.ok) {
        const txt = await r.text(); clearTimeout(timer);
        k.fail = (k.fail || 0) + 1; saveSoon(); last = { status: r.status, text: txt };
        log(t, r.status + ' ' + txt.slice(0, 160).replace(/\s+/g, ' ')); rec(combo, t, r.status, Date.now() - t0, zero, false);
        if (r.status === 429 || r.status === 402) { const id = k.id + '|' + t.model, n = (strikes.get(id) || 0) + 1; strikes.set(id, n); const ra = +r.headers.get('retry-after') || 0; cool.set(id, Date.now() + Math.min(Math.max(ra, 30 * 2 ** (n - 1)), 900) * 1000); blocked.add(id); }
        else if (r.status === 401) { ban.set(k.id, Date.now() + 300e3); blocked.add(k.id); } // bad key: pause the whole key
        else if (r.status === 403) { const id = k.id + '|' + t.model; ban.set(id, Date.now() + 1800e3); blocked.add(id); } // usually model-specific (e.g. OpenRouter): pause only this key+model
        else { dead.add(mk); if (r.status !== 400 && r.status !== 422) penalize(mk); }
        return null;
      }
      const it = r.body[Symbol.asyncIterator](), first = await it.next(); clearTimeout(timer);
      if (first.done) throw new Error('empty response');
      return { c, r, it, first, t0, rb };
    } catch (e) {
      clearTimeout(timer);
      if (c.cancelled || gone) return null;
      const why = c.timedOut ? `no answer within ${Math.round(limit / 1000)}s` : e.message;
      k.fail = (k.fail || 0) + 1; saveSoon(); last = { status: c.timedOut ? 504 : 502, text: JSON.stringify({ error: { message: `${t.provider}/${t.model}: ${why}` } }) };
      log(t, why); rec(combo, t, 0, Date.now() - t0, zero, false); dead.add(mk); penalize(mk); return null;
    }
  };

  // ---- streamed replies: if the model stalls/dies mid-answer, continue the answer on the best available model ----
  const resume = async rb => {
    let list = build(false); if (!list.length) list = build(true);
    for (const c of list) {
      if (isBlocked(c)) continue;
      const w2 = await attempt(c, rb); if (w2) return w2; if (gone) return null;
    }
    return null;
  };
  const relayStream = async first => {
    const st = { text: '', hold: [], head: false, resumes: 0 }, tot = { pt: 0, ct: 0, est: false };
    const w = x => { if (!st.head) { res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'X-Omni-Model': `${first.c.t.provider}/${first.c.t.model}` }); st.head = true; } res.write(x); };
    const fail = msg => {
      rec(combo, null, last ? last.status : 502, 0, zero, true);
      if (!st.head) { res.writeHead(last ? last.status : 502, { 'Content-Type': 'application/json' }); return res.end(last ? last.text : JSON.stringify({ error: { message: msg } })); }
      w('data: ' + JSON.stringify({ error: { message: msg, type: 'omnilite_error' } }) + '\n\n'); w('data: [DONE]\n\n'); res.end();
    };
    let cur = first;
    for (;;) {
      const { t, k } = cur.c, mk = t.provider + '|' + t.model, seg = { raw: '', fin: false, done: false, err: '' };
      const dec = new TextDecoder(); let buf = '', lastProg = Date.now();
      const flush = () => { st.hold.forEach(e => w(e + '\n\n')); st.hold = []; };
      const onEvent = ev => {
        const data = ev.split('\n').filter(l => l.startsWith('data:')).map(l => l.slice(5).replace(/^ /, '')).join('\n');
        if (!data) { if (ev.trim()) w(ev + '\n\n'); return; } // keep-alive comment: pass through
        if (data.trim() === '[DONE]') { seg.done = true; return; }
        let j; try { j = JSON.parse(data); } catch { w(ev + '\n\n'); return; }
        if (j.error) { seg.err = typeof j.error === 'string' ? j.error : (j.error.message || 'upstream error'); return; }
        const ch = j.choices && j.choices[0], d = (ch && ch.delta) || {}, fin = ch && ch.finish_reason;
        if (fin === 'error') { seg.err = 'upstream finish_reason=error'; return; }
        const txt = typeof d.content === 'string' ? d.content : '', rsn = (typeof d.reasoning_content === 'string' ? d.reasoning_content : '') + (typeof d.reasoning === 'string' ? d.reasoning : '');
        const tool = !!(d.tool_calls && d.tool_calls.length);
        if (txt || rsn || tool) lastProg = Date.now();
        if (st.resumes > 0 && d.role && !txt && !rsn && !tool && !fin) return; // drop the duplicate "role" start chunk of a resumed stream
        if (tool) { st.hold.push(ev); if (fin) { seg.fin = true; flush(); } return; } // tool calls are only released once complete
        if (txt) st.text += txt;
        if (fin) { seg.fin = true; flush(); }
        w(ev + '\n\n');
      };
      try {
        let n = { value: cur.first.value };
        for (;;) {
          if (n.value) { const x = dec.decode(n.value, { stream: true }); if (seg.raw.length < 4e6) seg.raw += x; buf += x.replace(/\r\n/g, '\n'); let i; while (!seg.err && (i = buf.indexOf('\n\n')) >= 0) { const ev = buf.slice(0, i); buf = buf.slice(i + 2); onEvent(ev); } }
          if (seg.err || seg.done) break;
          let tm; const stall = new Promise((_, rej) => { tm = setTimeout(() => rej(new Error(`stalled: no output for ${Math.round(STALL_MS / 1000)}s`)), Math.max(1, STALL_MS - (Date.now() - lastProg))); });
          const np = cur.it.next(); np.catch(() => {});
          try { n = await Promise.race([np, stall]); } finally { clearTimeout(tm); }
          if (n.done) { if (buf.trim()) onEvent(buf.trim()); if (!seg.fin && !seg.done && !seg.err) seg.err = 'stream ended early'; break; }
        }
      } catch (e) { if (gone) return; seg.err = e.message; }
      cur.c.ac.abort();
      const ms = Date.now() - cur.t0, u = usageOf(seg.raw, 'text/event-stream', cur.rb);
      tot.pt += u.pt; tot.ct += u.ct; tot.est = tot.est || u.est;
      if (!seg.err && (seg.fin || seg.done)) {
        flush(); k.ok = (k.ok || 0) + 1; strikes.delete(k.id + '|' + t.model); strikes.delete('m|' + mk); mcool.delete(mk); saveSoon();
        w('data: [DONE]\n\n'); res.end(); log(t, `OK ${ms}ms` + (st.resumes ? ` (after ${st.resumes} switch(es) mid-reply)` : ''));
        return rec(combo, t, 200, ms, { pt: tot.pt, ct: tot.ct, est: tot.est }, true);
      }
      k.fail = (k.fail || 0) + 1; saveSoon(); dead.add(mk); penalize(mk); rec(combo, t, 0, ms, u, false);
      log(t, `stream failed (${seg.err})` + (st.text ? ` after ${st.text.length} chars` : '')); st.hold = [];
      if (++st.resumes > MAX_RESUME) return fail('stream failed too many times: ' + seg.err);
      const rb = st.text ? { ...reqBody, messages: [...reqBody.messages, { role: 'assistant', content: st.text }, { role: 'user', content: CONT }] } : reqBody;
      const nxt = await resume(rb);
      if (!nxt) return fail(`${t.provider}/${t.model} failed (${seg.err}) and no other model is available`);
      log(nxt.c.t, '↪ continuing the reply here'); cur = nxt;
    }
  };

  // scheduler: start the best candidate; start the next one if it fails (or, in race mode, if it is slow)
  const pending = new Set(); let idx = 0, winner = null;
  const startNext = () => {
    while (idx < cands.length) {
      const c = cands[idx++]; if (isBlocked(c)) continue;
      const pr = attempt(c).then(out => ({ pr, out })); pending.add(pr); return true;
    }
    return false;
  };
  startNext(); if (par > 1 && hedgeMs === 0) while (pending.size < par && startNext());
  while (pending.size && !gone) {
    let timer; const hedge = par > 1 && pending.size < par && idx < cands.length ? new Promise(r => { timer = setTimeout(() => r('hedge'), hedgeMs); }) : null;
    const got = await Promise.race(hedge ? [...pending, hedge] : [...pending]); clearTimeout(timer);
    if (got === 'hedge') { startNext(); continue; }
    pending.delete(got.pr);
    if (got.out) { winner = got.out; break; }
    if (pending.size < par) startNext();
  }
  for (const c of live) if (!winner || c !== winner.c) { c.cancelled = true; c.ac.abort(); }
  if (gone) return;

  if (winner) {
    if (stream) return relayStream(winner);
    const { c, r, it, first, t0 } = winner, { t, k } = c, mk = t.provider + '|' + t.model;
    k.ok = (k.ok || 0) + 1; strikes.delete(k.id + '|' + t.model); strikes.delete('m|' + mk); mcool.delete(mk); saveSoon();
    res.writeHead(200, { 'Content-Type': r.headers.get('content-type') || 'application/json', 'Cache-Control': 'no-cache', 'X-Omni-Model': `${t.provider}/${t.model}` });
    const chunks = [first.value]; let size = first.value.length; res.write(first.value);
    try { for (;;) { const n = await it.next(); if (n.done) break; res.write(n.value); if (size < 4e6) { chunks.push(n.value); size += n.value.length; } } } catch {}
    res.end(); log(t, `OK ${Date.now() - t0}ms`);
    return rec(combo, t, 200, Date.now() - t0, usageOf(Buffer.concat(chunks).toString('utf8'), r.headers.get('content-type') || '', reqBody), true);
  }
  if (!last) { const m = 'omniLITE: nothing could be tried: ' + ([...diag].join('; ') || 'combo has no models'); console.log(m); last = { status: 503, text: JSON.stringify({ error: { message: m, type: 'omnilite_error' } }) }; }
  rec(combo, null, last.status, 0, zero, true);
  res.writeHead(last.status, { 'Content-Type': 'application/json' }); res.end(last.text);
}

// ---------- OpenCode config: write a combo straight into opencode.json ----------
const slugOf = n => String(n).toLowerCase().replace(/[^a-z0-9._-]+/g, '-').replace(/^-+|-+$/g, '') || 'combo';
const ocProvId = c => 'omnilite-' + slugOf(c.name);
function ocFile(scope, dir) {
  if (scope !== 'project') return path.join(process.env.XDG_CONFIG_HOME || path.join(require('os').homedir(), '.config'), 'opencode', 'opencode.json');
  const d = String(dir || '').trim().replace(/^"|"$/g, '');
  if (!d || !path.isAbsolute(d)) throw new Error('Enter the full path of your project folder, for example D:\\code\\my-app');
  if (!fs.existsSync(d) || !fs.statSync(d).isDirectory()) throw new Error('Folder not found: ' + d);
  return path.join(d, 'opencode.json');
}
// opencode.json may contain comments and trailing commas (JSONC): strip them outside of strings
function stripJsonc(s) {
  let o = '', i = 0, inStr = false, removed = false;
  while (i < s.length) {
    const c = s[i], n = s[i + 1];
    if (inStr) { o += c; if (c === '\\') { o += n || ''; i += 2; continue; } if (c === '"') inStr = false; i++; continue; }
    if (c === '"') { inStr = true; o += c; i++; continue; }
    if (c === '/' && n === '/') { removed = true; while (i < s.length && s[i] !== '\n') i++; continue; }
    if (c === '/' && n === '*') { removed = true; const e = s.indexOf('*/', i + 2); i = e < 0 ? s.length : e + 2; continue; }
    if (c === ',') { let j = i + 1; while (/\s/.test(s[j] || '')) j++; if (s[j] === '}' || s[j] === ']') { i++; continue; } }
    o += c; i++;
  }
  return { text: o, removed };
}
function ocRead(file) {
  if (!fs.existsSync(file)) {
    const jc = file.replace(/\.json$/, '.jsonc');
    if (fs.existsSync(jc)) throw new Error(`OpenCode is using ${jc}. omniLITE only edits opencode.json – rename the file to opencode.json, or copy the config below into it.`);
    return { cfg: null, comments: false };
  }
  const raw = fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, '');
  if (!raw.trim()) return { cfg: null, comments: false };
  try { return { cfg: JSON.parse(raw), comments: false }; } catch {}
  const s = stripJsonc(raw);
  try { return { cfg: JSON.parse(s.text), comments: s.removed }; } catch (e) { throw new Error(`${file} is not valid JSON (${e.message}). Fix it first; omniLITE did not change it.`); }
}
function ocWrite(file, cfg) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  let backup = null;
  if (fs.existsSync(file)) { backup = file + '.bak'; fs.copyFileSync(file, backup); }
  const tmp = file + '.tmp'; fs.writeFileSync(tmp, JSON.stringify(cfg, null, 2) + '\n');
  try { fs.renameSync(tmp, file); } catch { fs.writeFileSync(file, fs.readFileSync(tmp)); fs.unlinkSync(tmp); }
  return backup;
}
function ocStatus(c, file) {
  const { cfg } = ocRead(file), id = ocProvId(c), e = cfg && cfg.provider && cfg.provider[id];
  return { file, exists: !!cfg, model: cfg && cfg.model || '', target: id + '/' + slugOf(c.name), installed: !!e,
    keyOk: !!e && e.options && (e.options.apiKey === c.apiKey || /^\{env:/.test(e.options.apiKey || '')) };
}

// ---------- admin API ----------
async function admin(req, res, p) {
  const local = ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(req.socket.remoteAddress) && /^(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/.test(req.headers.host || '');
  const tokOk = () => { const a = Buffer.from(String(req.headers['x-admin-token'] || '')), b = Buffer.from(ADMIN_TOKEN); return a.length === b.length && crypto.timingSafeEqual(a, b); };
  if (ADMIN_TOKEN ? !tokOk() : !local) return send(res, 401, { error: 'Unauthorized (admin is local-only; set ADMIN_TOKEN to allow remote)' });
  // Block cross-site requests: another website open in the browser could otherwise change providers or keys.
  const origin = req.headers.origin, sfs = req.headers['sec-fetch-site'];
  let sameOrigin = !origin; try { if (origin) sameOrigin = new URL(origin).host === req.headers.host; } catch {}
  if (!sameOrigin || (sfs && sfs !== 'same-origin' && sfs !== 'none')) return send(res, 403, { error: 'Cross-site request blocked' });
  if (req.method !== 'GET' && !/^application\/json\b/i.test(req.headers['content-type'] || '')) return send(res, 415, { error: 'Content-Type must be application/json' });
  const M = req.method, body = M === 'GET' || M === 'DELETE' ? {} : await readBody(req), u = new URL(req.url, 'http://x'), P = getProviders();
  let m;
  if (M === 'GET' && p === '/api/state') return send(res, 200, {
    base: `http://localhost:${PORT}/v1`, providers: P, edited: Object.keys(db.custom).filter(id => PROVIDERS[id]), hidden: db.hidden.map(id => ({ id, name: (PROVIDERS[id] || {}).name || id })),
    keys: db.keys.map(k => ({ ...k, key: k.key.slice(0, 5) + '…' + k.key.slice(-4), cooling: (ban.get(k.id) || 0) > Date.now() })), combos: db.combos });
  if (M === 'GET' && p === '/api/stats') {
    const now = Date.now(), paused = [];
    for (const [id, until] of [...cool, ...ban]) {
      if (until <= now) continue;
      const i = id.indexOf('|'), k = db.keys.find(k => k.id === (i < 0 ? id : id.slice(0, i))); if (!k) continue;
      paused.push({ provider: k.provider, model: i < 0 ? '(whole key)' : id.slice(i + 1), label: k.label, secs: Math.round((until - now) / 1000) });
    }
    for (const [id, until] of mcool) { if (until <= now) continue; const i = id.indexOf('|'); paused.push({ provider: id.slice(0, i), model: id.slice(i + 1), label: '(all keys)', secs: Math.round((until - now) / 1000) }); }
    return send(res, 200, { ...(db.stats || {}), paused, names: Object.fromEntries(db.combos.map(c => [c.id, c.name])) });
  }
  if (M === 'POST' && p === '/api/stats/reset') { delete db.stats; save(); return send(res, 200, {}); }
  if (M === 'POST' && p === '/api/keys') {
    if (!P[body.provider]) return send(res, 400, { error: 'Unknown provider' });
    const ks = String(body.keys || '').split(/[\s,]+/).filter(Boolean);
    ks.forEach(key => db.keys.push({ id: uid(), provider: body.provider, label: body.label || '', key, enabled: true, ok: 0, fail: 0 }));
    save(); return send(res, 200, { added: ks.length });
  }
  if (M === 'DELETE' && (m = p.match(/^\/api\/keys\/(\w+)$/))) { db.keys = db.keys.filter(k => k.id !== m[1]); save(); return send(res, 200, {}); }
  if (M === 'POST' && p === '/api/providers/restore') { db.hidden = body.id ? db.hidden.filter(x => x !== body.id) : []; save(); return send(res, 200, {}); }
  if (M === 'PUT' && (m = p.match(/^\/api\/providers\/(\w+)$/))) {
    const id = m[1], cur = P[id]; if (!cur) return send(res, 404, { error: 'Unknown provider' });
    const base = String(body.base || cur.base).trim().replace(/\/+$/, ''), name = String(body.name || cur.name).trim();
    if (!/^https?:\/\//.test(base)) return send(res, 400, { error: 'Base URL must start with http:// or https://' });
    db.custom[id] = { name, base }; save(); return send(res, 200, {});
  }
  if (M === 'POST' && (m = p.match(/^\/api\/providers\/(\w+)\/reset$/))) { if (PROVIDERS[m[1]]) delete db.custom[m[1]]; save(); return send(res, 200, {}); }
  if (M === 'DELETE' && (m = p.match(/^\/api\/providers\/(\w+)$/))) {
    const id = m[1]; if (!P[id]) return send(res, 404, { error: 'Unknown provider' });
    const nk = db.keys.filter(k => k.provider === id).length; let nt = 0;
    db.keys = db.keys.filter(k => k.provider !== id);
    db.combos.forEach(c => { const n = c.targets.length; c.targets = c.targets.filter(t => t.provider !== id); nt += n - c.targets.length; });
    delete db.custom[id]; if (PROVIDERS[id] && !db.hidden.includes(id)) db.hidden.push(id);
    save(); return send(res, 200, { keys: nk, targets: nt });
  }
  if (M === 'POST' && p === '/api/providers') {
    const id = String(body.id || '').toLowerCase().replace(/\W/g, ''), base = String(body.base || '').trim().replace(/\/+$/, '');
    if (!id || !/^https?:\/\//.test(base)) return send(res, 400, { error: 'id and base URL (https://…/v1) required' });
    if (PROVIDERS[id] || db.custom[id]) return send(res, 409, { error: `A provider with id "${id}" already exists – use Edit to change it` });
    db.custom[id] = { name: String(body.name || id).trim() || id, base }; save(); return send(res, 200, {});
  }
  if (M === 'GET' && (m = p.match(/^\/api\/models\/(\w+)$/))) {
    const id = m[1], pr = P[id]; if (!pr) return send(res, 404, { error: 'Unknown provider' });
    const k = db.keys.find(k => k.provider === id && k.enabled !== false);
    if (!k && id !== 'openrouter') return send(res, 400, { error: 'Add an API key for this provider first' });
    const r = await fetch(pr.base.replace(/\/$/, '') + '/models', { headers: k ? { Authorization: 'Bearer ' + k.key } : {} });
    if (!r.ok) return send(res, 502, { error: 'Provider returned ' + r.status });
    const j = await r.json();
    let list = (j.data || j.models || []).map(x => ({ id: String(x.id || x.name).replace(/^models\//, ''), ctx: x.context_length || x.context_window || 0,
      free: !!x.pricing && +x.pricing.prompt === 0 && +x.pricing.completion === 0 }));
    list = list.filter(x => !/embed|whisper|tts|guard|moderat|rerank|image|imagen|dall|speech|transcri|ocr|lyria|music|audio|veo|video|sora|flux|stable-diffusion|sdxl/i.test(x.id)); // non-chat models
    if (id === 'openrouter' && !u.searchParams.get('all')) list = list.filter(x => x.free || /:free$/.test(x.id));
    return send(res, 200, list.sort((a, b) => b.ctx - a.ctx));
  }
  // Test ONE model directly (no combo routing, no usage stats). Tries up to 3 keys if the error is key-specific.
  // A model that answers is un-paused, so a working model is available again right away.
  if (M === 'POST' && p === '/api/test') {
    const prov = String(body.provider || ''), model = String(body.model || ''), pr = P[prov];
    if (!pr) return send(res, 200, { ok: false, status: 0, error: `Unknown provider "${prov}"` });
    const ks = db.keys.filter(k => k.provider === prov && k.enabled !== false);
    if (!ks.length) return send(res, 200, { ok: false, status: 0, error: `No API key added for ${pr.name}` });
    const errText = (j, txt) => { const e = j && j.error; return typeof e === 'string' ? e : e && e.message ? String(e.message) : e ? JSON.stringify(e).slice(0, 200) : txt.replace(/\s+/g, ' ').slice(0, 200); };
    let out;
    for (const k of ks.slice(0, 3)) {
      const ac = new AbortController(), t0 = Date.now(), tm = setTimeout(() => ac.abort(), 30000), key = k.label || k.key.slice(0, 5) + '…' + k.key.slice(-4);
      try {
        const r = await fetch(pr.base.replace(/\/$/, '') + '/chat/completions', { method: 'POST', signal: ac.signal,
          headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + k.key, 'HTTP-Referer': 'http://localhost', 'X-Title': 'omniLITE' },
          body: JSON.stringify({ model, messages: [{ role: 'user', content: 'Reply with the single word: OK' }], max_tokens: 32, stream: false }) });
        const txt = await r.text(), ms = Date.now() - t0; clearTimeout(tm);
        let j = null; try { j = JSON.parse(txt); } catch {}
        if (r.ok && j && Array.isArray(j.choices)) {
          const m = (j.choices[0] && j.choices[0].message) || {};
          out = { ok: true, status: 200, ms, key, reply: String(m.content || m.reasoning_content || m.reasoning || (m.tool_calls ? '(tool call)' : '')).trim().slice(0, 120) };
          for (const id of [k.id + '|' + model]) { cool.delete(id); ban.delete(id); strikes.delete(id); }
          mcool.delete(prov + '|' + model); strikes.delete('m|' + prov + '|' + model);
          break;
        }
        out = { ok: false, status: r.status, ms, key, error: r.ok ? 'The reply had no answer in it' : errText(j, txt) || 'HTTP ' + r.status };
        if (![401, 402, 429].includes(r.status)) break; // only key-specific errors are worth retrying with another key
      } catch (e) { clearTimeout(tm); out = { ok: false, status: 0, ms: Date.now() - t0, key, error: ac.signal.aborted ? 'No answer within 30 s' : e.message }; break; }
    }
    return send(res, 200, out);
  }
  if (p === '/api/opencode') {
    const q = M === 'GET' ? Object.fromEntries(u.searchParams) : body, c = db.combos.find(x => x.id === q.combo);
    if (!c) return send(res, 404, { error: 'Combo not found' });
    let file; try { file = ocFile(q.scope, q.dir); } catch (e) { return send(res, 400, { error: e.message }); }
    try {
      if (M === 'GET') return send(res, 200, ocStatus(c, file));
      const { cfg: old, comments } = ocRead(file), cfg = old || { $schema: 'https://opencode.ai/config.json' };
      const id = ocProvId(c), m = slugOf(c.name);
      cfg.provider = cfg.provider && typeof cfg.provider === 'object' ? cfg.provider : {};
      if (M === 'DELETE' || (M === 'POST' && q.remove)) {
        if (!cfg.provider[id]) return send(res, 200, { ...ocStatus(c, file), note: 'This combo was not in the file.' });
        delete cfg.provider[id]; if (String(cfg.model || '').startsWith(id + '/')) delete cfg.model;
      } else if (M === 'POST') {
        const e = cfg.provider[id] || {}, em = (e.models && e.models[m]) || {};
        cfg.provider[id] = { ...e, npm: '@ai-sdk/openai-compatible', name: 'omniLITE ' + c.name,
          options: { ...(e.options || {}), baseURL: `http://127.0.0.1:${PORT}/v1`, apiKey: q.env ? '{env:OMNILITE_KEY}' : c.apiKey },
          models: { ...(e.models || {}), [m]: { limit: { context: 128000, output: 8192 }, ...em, name: c.name, tool_call: true } } };
        if (q.makeDefault) cfg.model = id + '/' + m;
      } else return send(res, 405, { error: 'Method not allowed' });
      const backup = ocWrite(file, cfg);
      console.log(`[${new Date().toLocaleTimeString()}] OpenCode config ${q.remove || M === 'DELETE' ? 'removed from' : 'written to'} ${file}`);
      return send(res, 200, { ...ocStatus(c, file), backup, commentsRemoved: comments });
    } catch (e) { return send(res, 400, { error: e.message }); }
  }
  if (M === 'POST' && p === '/api/combos') {
    const name = String(body.name || '').trim(), targets = cleanTargets(body.targets);
    if (!name || !targets) return send(res, 400, { error: 'name and targets required' });
    const unknown = [...new Set(targets.filter(t => !P[t.provider]).map(t => t.provider))];
    if (unknown.length) return send(res, 400, { error: 'Unknown provider: ' + unknown.join(', ') });
    if (body.strategy !== undefined && !STRATS.includes(body.strategy)) return send(res, 400, { error: 'strategy must be one of: ' + STRATS.join(', ') });
    const c = { id: uid(), name, strategy: body.strategy || 'fallback', targets, aiName: String(body.aiName || '').trim(), replaceNames: String(body.replaceNames || '').trim(), parallel: num(body.parallel, 2, 2, 5), hedgeMs: num(body.hedgeMs, 2500, 0, 60000), apiKey: newKey(), enabled: true };
    db.combos.push(c); save(); return send(res, 200, c);
  }
  if ((m = p.match(/^\/api\/combos\/(\w+)(\/rotate)?$/))) {
    const c = db.combos.find(c => c.id === m[1]); if (!c) return send(res, 404, { error: 'Not found' });
    if (M === 'DELETE') { db.combos = db.combos.filter(x => x !== c); save(); return send(res, 200, {}); }
    if (M === 'POST' && m[2]) { c.apiKey = newKey(); save(); return send(res, 200, c); }
    if (M === 'PUT') {
      if (body.strategy !== undefined && !STRATS.includes(body.strategy)) return send(res, 400, { error: 'strategy must be one of: ' + STRATS.join(', ') });
      if (body.targets !== undefined && !cleanTargets(body.targets)) return send(res, 400, { error: 'targets must be a list of {provider, model}' });
      const unknown = [...new Set((cleanTargets(body.targets) || []).filter(t => !P[t.provider] && !c.targets.some(o => o.provider === t.provider)).map(t => t.provider))];
      if (unknown.length) return send(res, 400, { error: 'Unknown provider: ' + unknown.join(', ') });
      Object.assign(c, { name: String(body.name || '').trim() || c.name, strategy: body.strategy || c.strategy, targets: body.targets !== undefined ? cleanTargets(body.targets) : c.targets, aiName: body.aiName !== undefined ? String(body.aiName).trim() : c.aiName, replaceNames: body.replaceNames !== undefined ? String(body.replaceNames).trim() : c.replaceNames, parallel: num(body.parallel, c.parallel || 2, 2, 5), hedgeMs: num(body.hedgeMs, c.hedgeMs != null ? c.hedgeMs : 2500, 0, 60000) });
      save(); return send(res, 200, c);
    }
  }
  send(res, 404, { error: 'Not found' });
}

http.createServer(async (req, res) => {
  const p = new URL(req.url, 'http://x').pathname;
  try {
    if (p.startsWith('/v1/')) {
      res.setHeader('Access-Control-Allow-Origin', '*'); res.setHeader('Access-Control-Allow-Headers', '*'); res.setHeader('Access-Control-Allow-Methods', '*');
      if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
      const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      const combo = db.combos.find(c => c.apiKey === tok && c.enabled !== false);
      if (!combo) return send(res, 401, { error: { message: 'Invalid omniLITE API key', type: 'auth_error' } });
      if (p === '/v1/models') return send(res, 200, { object: 'list', data: [{ id: combo.name, object: 'model', created: 0, owned_by: 'omnilite' }] });
      if (p === '/v1/chat/completions' && req.method === 'POST') return await forward(combo, await readBody(req), res);
      return send(res, 404, { error: { message: 'Not found' } });
    }
    if (p.startsWith('/api/')) return await admin(req, res, p);
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
  } catch (e) { if (!res.headersSent) send(res, 500, { error: e.message }); else res.end(); }
}).listen(PORT, HOST, () => console.log(`omniLITE running → http://localhost:${PORT}  (API base: http://localhost:${PORT}/v1)`));