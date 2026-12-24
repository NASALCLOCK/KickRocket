'use strict';
// Kick Rocket - authoritative game server (Node.js + ws). Serves public/index.html and a WebSocket at /ws.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const W = 800, H = 420, G0 = 150, G1 = 270, PR = 16, BR = 10;
const ACC = 0.32, FR = 0.9, BALL_FR = 0.982, KICK = 8.5, MAXP = 12;   // slower-paced physics
// ---- diagnostics: writes kick-rocket.log next to server.js (open it in Plesk File Manager) ----
const LOG = path.join(__dirname, 'kick-rocket.log');
function log(...a) { try { fs.appendFileSync(LOG, new Date().toISOString() + ' ' + a.join(' ') + '\n'); } catch (e) {} }
const _ce = console.error; console.error = (...a) => { _ce(...a); log('ERR', ...a.map(x => (x && x.stack) || x)); };
const SNAP = +process.env.SNAP_EVERY || 5;      // physics runs at 60/s; a snapshot is sent every SNAP frames (5 = 12/s)
let lastT = Date.now(), maxLag = 0;
process.on('exit', c => log('EXIT code', c));
for (const sg of ['SIGTERM', 'SIGINT']) process.on(sg, () => { log('SIGNAL', sg); process.exit(0); });
process.on('uncaughtException', e => console.error('uncaught', e && e.stack || e));
process.on('unhandledRejection', e => console.error('unhandled', e));
const rooms = new Map(); let uid = 1;
const clamp = (v, a, b) => Math.max(a, Math.min(b, v)), rd = Math.round;
const pick = (v, list, d) => list.includes(+v) ? +v : d;

const sse = new Map();
const pages = [path.join(__dirname, 'public', 'index.html'), path.join(__dirname, 'index.html')];   // works with or without a public/ folder
const page = pages.find(p => fs.existsSync(p)) || pages[0];
const srv = http.createServer((q, s) => { try { route(q, s); } catch (e) { console.error('http error', e); try { s.writeHead(500); s.end(); } catch (e2) {} } });
function route(q, s) {
  if (q.url === '/stats') { s.writeHead(200, { 'Content-Type': 'application/json' }); return s.end(JSON.stringify({ up: Math.round(process.uptime()), rssMB: Math.round(process.memoryUsage().rss / 1048576), ws: wss.clients.size, sse: sse.size, rooms: rooms.size, node: process.version })); }
  if (q.url === '/health') { s.writeHead(200); return s.end('ok'); }
  if (q.url.startsWith('/sse')) {   // fallback transport when WebSockets are blocked by the proxy
    s.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', 'Connection': 'keep-alive', 'X-Accel-Buffering': 'no' });
    const cid = Math.random().toString(36).slice(2), fake = { readyState: 1, send: x => { try { s.write('data: ' + x + '\n\n'); } catch (e) {} } };
    const c = conn(fake); sse.set(cid, c); fake.send(JSON.stringify({ t: 'cid', cid }));
    const ka = setInterval(() => { try { s.write(': k\n\n'); } catch (e) {} }, 15000);
    q.on('close', () => { clearInterval(ka); fake.readyState = 3; sse.delete(cid); c.close(); }); return;
  }
  if (q.url.startsWith('/msg') && q.method === 'POST') {
    const cid = new URL(q.url, 'http://x').searchParams.get('c'); let b = '';
    q.on('data', x => { if ((b += x).length > 512) q.destroy(); });
    q.on('end', () => { const c = sse.get(cid); if (c) { c.msg(b); s.writeHead(204); } else s.writeHead(410); s.end(); }); return;
  }
  fs.readFile(page, (e, d) => {
    if (e) { s.writeHead(500); return s.end('index.html missing'); }
    s.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); s.end(d);
  });
}
const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: 512, perMessageDeflate: false });

const tx = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
function bc(r, o) { const s = JSON.stringify(o); for (const p of r.pl.values()) if (!p.bot && p.ws.readyState === 1) p.ws.send(s); }
function lobby(r) {
  bc(r, { t: 'lobby', room: r.code, owner: r.owner, set: r.set, ph: r.ph,
    pl: [...r.pl.values()].map(p => ({ id: p.id, n: p.n, t: p.team, bot: p.bot || 0 })) });
}
function mk(code) { const r = { code, owner: null, ph: 'lobby', set: { time: 180, goals: 5 }, pl: new Map(), S: null, fr: 0 }; rooms.set(code, r); return r; }
function teamCount(r, t) { let n = 0; for (const p of r.pl.values()) if (p.team === t) n++; return n; }
function player(id, n, team, extra) { return Object.assign({ id, n, team, mask: 0, x: W / 2, y: H / 2, vx: 0, vy: 0, k: 0 }, extra); }

function respawn(r) {
  const c = [0, 0];
  for (const p of r.pl.values()) if (p.team < 2) {
    const k = c[p.team]++; p.x = p.team ? W - 170 : 170; p.y = H / 2 + (k % 2 ? 1 : -1) * (35 + (k >> 1) * 55); p.vx = p.vy = 0;
  }
  r.S.b = [W / 2, H / 2, 0, 0];
}
function start(r) {
  r.S = { s: [0, 0], t: r.set.time * 60, ot: 0, o: 0, f: 0, g: [0, 0, ''], b: [W / 2, H / 2, 0, 0], lt: 0 };
  r.ph = 'play'; respawn(r); lobby(r);
}

// ---- bots: lvl 1 easy, 2 medium, 3 hard ----
const LV = [null, { i: 24, n: 44, k: .4 }, { i: 10, n: 16, k: .8 }, { i: 4, n: 3, k: 1 }];
function ai(r, p) {
  const L = LV[p.lvl]; if (r.fr % L.i) return;
  const b = r.S.b, d = p.team ? -1 : 1, gx = d > 0 ? W : 0, gy = H / 2;
  const ahead = (p.x - b[0]) * d > -4;
  let ux = gx - b[0], uy = gy - b[1]; const ul = Math.hypot(ux, uy) || 1; ux /= ul; uy /= ul;
  let tx, ty;
  if (ahead) { tx = b[0] - d * 55; ty = b[1] + (b[1] < H / 2 ? 1 : -1) * (PR * 2 + 10); }   // circle around the ball
  else { tx = b[0] - ux * (PR + BR); ty = b[1] - uy * (PR + BR); }                        // line up a shot at goal
  tx += (Math.random() - .5) * L.n; ty += (Math.random() - .5) * L.n;
  const dx = tx - p.x, dy = ty - p.y; let m = 0;
  if (dx < -5) m |= 1; else if (dx > 5) m |= 2; if (dy < -5) m |= 4; else if (dy > 5) m |= 8;
  if (!ahead && Math.hypot(b[0] - p.x, b[1] - p.y) < PR + BR + 6 && Math.random() < L.k) m |= 16;
  p.mask = m;
}

function goal(r, t) {
  const S = r.S, sp = r.pl.get(S.lt);
  S.s[t]++; S.g = [S.g[0] + 1, t, (sp && sp.n) || 'Someone']; S.f = 170; S.b[2] = S.b[3] = 0;
  if (S.ot || (r.set.goals && S.s[t] >= r.set.goals)) { S.o = t + 1; S.f = 300; }
}

function step(r) {
  const S = r.S, b = S.b; r.fr++;
  if (S.f > 0) { if (--S.f === 0) { if (S.o) { r.ph = 'lobby'; r.S = null; lobby(r); return; } respawn(r); } }
  else {
    if (!S.ot && --S.t <= 0) {
      S.t = 0;
      if (S.s[0] === S.s[1]) S.ot = 1; else { S.o = S.s[0] > S.s[1] ? 1 : 2; S.f = 300; b[2] = b[3] = 0; }
    }
    const ps = [...r.pl.values()].filter(p => p.team < 2);
    for (const p of ps) {
      if (p.bot) ai(r, p);
      const m = p.mask; let ax = (m & 2 ? 1 : 0) - (m & 1 ? 1 : 0), ay = (m & 8 ? 1 : 0) - (m & 4 ? 1 : 0);
      if (ax && ay) { ax *= .707; ay *= .707; }
      p.vx = (p.vx + ax * ACC) * FR; p.vy = (p.vy + ay * ACC) * FR;
      p.x = clamp(p.x + p.vx, PR, W - PR); p.y = clamp(p.y + p.vy, PR, H - PR); p.k = m & 16 ? 1 : 0;
    }
    for (let i = 0; i < ps.length; i++) for (let j = i + 1; j < ps.length; j++) {
      const a = ps[i], c = ps[j], dx = c.x - a.x, dy = c.y - a.y, dd = Math.hypot(dx, dy);
      if (dd > 0 && dd < PR * 2) { const o = (PR * 2 - dd) / 2, nx = dx / dd, ny = dy / dd; a.x -= nx * o; a.y -= ny * o; c.x += nx * o; c.y += ny * o; }
    }
    for (const p of ps) {
      const dx = b[0] - p.x, dy = b[1] - p.y, dd = Math.hypot(dx, dy) || 1, nx = dx / dd, ny = dy / dd;
      if (dd < PR + BR + (p.k ? 7 : 0)) {
        if (dd < PR + BR) { b[0] = p.x + nx * (PR + BR); b[1] = p.y + ny * (PR + BR); }
        S.lt = p.id;
        if (p.k) { b[2] = nx * KICK + p.vx * .4; b[3] = ny * KICK + p.vy * .4; }
        else { const rv = (b[2] - p.vx) * nx + (b[3] - p.vy) * ny; if (rv < 0) { b[2] -= 1.6 * rv * nx; b[3] -= 1.6 * rv * ny; } }
      }
    }
    b[2] *= BALL_FR; b[3] *= BALL_FR; b[0] += b[2]; b[1] += b[3];
    if (b[1] < BR) { b[1] = BR; b[3] = -b[3] * .8; } if (b[1] > H - BR) { b[1] = H - BR; b[3] = -b[3] * .8; }
    const ing = b[1] > G0 && b[1] < G1;
    if (b[0] < BR && !ing) { b[0] = BR; b[2] = -b[2] * .8; } if (b[0] > W - BR && !ing) { b[0] = W - BR; b[2] = -b[2] * .8; }
    if (!S.o && (b[0] < -BR || b[0] > W + BR)) goal(r, b[0] < 0 ? 1 : 0);
  }
  if (r.S && r.fr % SNAP === 0) {          // 15 snapshots per second, a few hundred bytes each
    const p = {}; for (const q of r.pl.values()) if (q.team < 2) p[q.id] = [rd(q.x), rd(q.y), rd(q.vx * 10) / 10, rd(q.vy * 10) / 10, q.k];
    bc(r, { t: 'st', b: [rd(b[0]), rd(b[1]), rd(b[2] * 10) / 10, rd(b[3] * 10) / 10], p, s: S.s, g: S.g, f: S.f ? 1 : 0, tm: Math.ceil(S.t / 60), ot: S.ot, o: S.o });
  }
}
setInterval(() => { const n = Date.now(); maxLag = Math.max(maxLag, n - lastT - 16); lastT = n; for (const r of rooms.values()) if (r.ph === 'play' && r.S) { try { step(r); } catch (e) { console.error(e); r.ph = 'lobby'; lobby(r); } } }, 1000 / 60);

function conn(ws) {
  let me = null, room = null, cnt = 0; const iv = setInterval(() => cnt = 0, 1000);
  function msg(d) { try { msg2(d); } catch (e) { console.error('msg error', e && e.stack || e); } }
  function msg2(d) {
    if (++cnt > 90) return; let m; try { m = JSON.parse(String(d)); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'join' && !me) {
      const code = String(m.room || '').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 8);
      if (code.length < 2) return tx(ws, { t: 'err', m: 'Room code needs 2-8 letters or numbers' });
      const r = rooms.get(code) || mk(code);
      if (r.pl.size >= MAXP) return tx(ws, { t: 'err', m: 'Room is full' });
      const n = String(m.name || '').replace(/[^\w \-.]/g, '').trim().slice(0, 12) || 'Player' + uid;
      me = player(uid++, n, teamCount(r, 0) <= teamCount(r, 1) ? 0 : 1, { ws }); room = r; r.pl.set(me.id, me);
      if (!r.owner) r.owner = me.id;
      tx(ws, { t: 'hi', id: me.id }); lobby(r); return;
    }
    if (!me) return;
    const own = room.owner === me.id;
    switch (m.t) {
      case 'in': if (!(m.q < (me.q || 0))) { me.q = m.q | 0; me.mask = m.m & 31; } break;
      case 'team': if ([0, 1, 2].includes(m.team)) { me.team = m.team; if (room.ph === 'play') { me.x = m.team ? W - 170 : 170; me.y = H / 2; me.vx = me.vy = 0; } lobby(room); } break;
      case 'set': if (own && room.ph === 'lobby') { room.set.time = pick(m.time, [60, 120, 180, 300, 600], 180); room.set.goals = pick(m.goals, [0, 1, 3, 5, 7, 10], 5); lobby(room); } break;
      case 'bot': if (own && room.ph === 'lobby' && room.pl.size < MAXP && [0, 1].includes(m.team)) {
        const lvl = pick(m.lvl, [1, 2, 3], 2), id = uid++;
        room.pl.set(id, player(id, ['', 'Easy', 'Medium', 'Hard'][lvl] + ' Bot', m.team, { bot: lvl, lvl })); lobby(room);
      } break;
      case 'rm': { const q = room.pl.get(m.id); if (own && q && q.bot) { room.pl.delete(q.id); lobby(room); } break; }
      case 'start': if (own && room.ph === 'lobby' && [...room.pl.values()].some(p => p.team < 2)) start(room); break;
      case 'stop': if (own && room.ph === 'play') { room.ph = 'lobby'; room.S = null; lobby(room); } break;
    }
  }
  function close() {
    clearInterval(iv); if (!me) return; room.pl.delete(me.id);
    const h = [...room.pl.values()].find(p => !p.bot);
    if (!h) { rooms.delete(room.code); return; }
    if (room.owner === me.id) room.owner = h.id; lobby(room);
  }
  return { msg, close };
}
setInterval(() => {
  let play = 0; for (const r of rooms.values()) if (r.ph === 'play') play++;
  log('hb rss=' + Math.round(process.memoryUsage().rss / 1048576) + 'MB lagMax=' + maxLag + 'ms ws=' + wss.clients.size + ' sse=' + sse.size + ' rooms=' + rooms.size + ' playing=' + play); maxLag = 0;
  try { if (fs.statSync(LOG).size > 300000) fs.writeFileSync(LOG, ''); } catch (e) {}
}, 5000);
wss.on('connection', ws => { const c = conn(ws); ws.on('message', d => c.msg(d)); ws.on('close', c.close); ws.on('error', () => {}); });
srv.listen(process.env.PORT || 3000, () => { console.log('Kick Rocket running'); log('START node', process.version, 'port', process.env.PORT || 3000); });
