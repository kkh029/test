#!/usr/bin/env node
// FPS server load test: simulates real players (create room -> join -> start match -> 20Hz state).
// Measures: concurrent connections, retention (unexpected disconnects), join latency,
// input->broadcast latency (via yaw marker), snapshot interval jitter, HTTP API latency.
//
// Usage: node loadtest.js --rooms 5 --per-room 2 --hold 60 [--ramp-ms 300] [--base https://host/] [--debug]
// Join flow (protocol 2): POST api/rooms/{code}/ticket -> {socket, ticket} -> WS join with ticket.
// Falls back to the legacy protocol-1 join (no ticket) when the ticket endpoint returns 404.
const WebSocket = require('ws');
const { HttpsProxyAgent } = require('https-proxy-agent');

const args = Object.fromEntries(process.argv.slice(2).reduce((a, v, i, arr) => {
  if (v.startsWith('--')) a.push([v.slice(2), arr[i + 1] && !arr[i + 1].startsWith('--') ? arr[i + 1] : true]);
  return a;
}, []));
const BASE = args.base || 'https://kkh029-sploki.duckdns.org/';
const WS_URL = BASE.replace(/^http/, 'ws') + 'ws';
const DEBUG = !!args.debug;
const seenTypes = new Set();
const ROOMS = +(args.rooms || 2);
const PER_ROOM = +(args['per-room'] || 2);
const HOLD = +(args.hold || 30) * 1000;
const RAMP_MS = +(args['ramp-ms'] || 300);
const MAP = args.map || 'arena';
const CV = 'baseline-content-v1';
const agent = process.env.HTTPS_PROXY ? new HttpsProxyAgent(process.env.HTTPS_PROXY) : undefined;
if (process.env.HTTPS_PROXY && !process.env.NODE_USE_ENV_PROXY) {
  console.error('set NODE_USE_ENV_PROXY=1 so fetch() uses the proxy'); process.exit(1);
}

const now = () => performance.now();
const M = {
  roomCreate: [], roomCreateFail: {}, rooms: [], ticket: [], wsOpen: [], join: [], joinTotal: [], joinFail: {},
  http: [], httpFail: 0, echo: [], snapGap: [], gapsOver150: 0, gapsOver500: 0,
  snaps: 0, snapBytes: 0, pings: 0, lagMax: 0, unexpectedClose: [], peakConnected: 0, connected: 0,
};
const t0 = now();
const pct = (a, p) => { if (!a.length) return NaN; const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p / 100 * s.length))]; };
const stat = a => a.length ? `n=${a.length} avg=${(a.reduce((x, y) => x + y, 0) / a.length).toFixed(1)} p50=${pct(a, 50).toFixed(1)} p95=${pct(a, 95).toFixed(1)} p99=${pct(a, 99).toFixed(1)} max=${a.reduce((x, y) => (y > x ? y : x), -Infinity).toFixed(1)}` : 'n=0';
const bump = (o, k) => { o[k] = (o[k] || 0) + 1; };
const sleep = ms => new Promise(r => setTimeout(r, ms));
let stopping = false;
const clients = [];

async function createRoom() {
  const s = now();
  try {
    const r = await fetch(BASE + 'api/rooms', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ map: MAP, difficulty: 'NORMAL', fill: 'map', visibility: 'private', name: '' }) });
    const j = await r.json().catch(() => null);
    if (!r.ok || !j?.code) { bump(M.roomCreateFail, 'http' + r.status); return null; }
    M.roomCreate.push(now() - s); M.rooms.push(j.code); return j.code;
  } catch (e) { bump(M.roomCreateFail, e.cause?.code || e.message); return null; }
}

// Returns { url, ticket } for protocol 2, { url: WS_URL } for legacy servers, or null on failure.
async function getTicket(code) {
  const s = now();
  try {
    const r = await fetch(BASE + `api/rooms/${encodeURIComponent(code)}/ticket`, { method: 'POST',
      headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ protocol: 2 }) });
    if (r.status === 404) return { url: WS_URL, legacy: true };
    const j = await r.json().catch(() => null);
    if (!r.ok || typeof j?.ticket !== 'string') { bump(M.joinFail, 'ticket-' + (j?.error || 'http' + r.status)); return null; }
    M.ticket.push(now() - s);
    const u = new URL(j.socket || 'ws', BASE); u.protocol = u.protocol.replace(/^http/, 'ws');
    return { url: u.href, ticket: j.ticket };
  } catch (e) { bump(M.joinFail, 'ticket-' + (e.cause?.code || e.message)); return null; }
}

async function player(code, name, isHost) {
  const sTotal = now();
  const tk = await getTicket(code);
  if (!tk) return null;
  return new Promise(resolve => {
    const c = { name, ws: null, joined: false, id: null, timer: null, lastSnap: 0, pending: new Map(), seq: 0, inMatch: false, recent: [], lastErr: null, joinedAt: 0, pings: 0, lastPing: 0, pingGaps: [], lagBase: null, lastSnapTime: -1, lag: 0, lagMax5s: [] };
    clients.push(c);
    const s = now();
    const ws = new WebSocket(tk.url, { agent, headers: { Origin: new URL(BASE).origin }, handshakeTimeout: 20000 });
    c.ws = ws;
    const send = o => ws.readyState === 1 && ws.send(JSON.stringify(o));
    c.send = send;
    let done = false; const fin = v => { if (!done) { done = true; resolve(v); } };
    ws.on('open', () => {
      M.wsOpen.push(now() - s);
      send(tk.legacy ? { t: 'join', room: code, name, readinessProtocol: 1, protocol: 1 }
                     : { t: 'join', room: code, ticket: tk.ticket, name, readinessProtocol: 1, protocol: 2 });
    });
    ws.on('message', raw => {
      let j; try { j = JSON.parse(raw); } catch { return; }
      if (j.t !== 'snap') { c.recent.push(`${((now() - t0) / 1000).toFixed(1)}:${j.t}`); if (c.recent.length > 6) c.recent.shift(); }
      c.lastMsgAt = now();
      if (DEBUG && !seenTypes.has(j.t)) { seenTypes.add(j.t); console.log(`[debug ${name}] first ${j.t}: ${String(raw).slice(0, 400)}`); }
      if (j.t === 'welcome') {
        c.joined = true; c.id = j.you; c.joinedAt = now(); M.join.push(now() - s); M.joinTotal.push(now() - sTotal); M.connected++; M.peakConnected = Math.max(M.peakConnected, M.connected);
        send({ t: 'preparing', preparationId: 1 });
        send({ t: 'ready', map: j.map, contentVersion: CV, preparationId: 1 });
        if (!isHost) send({ t: 'lobbyready', on: true });
        fin(c);
      } else if (j.t === 'error' && !c.joined) { bump(M.joinFail, j.code || 'error'); fin(null); }
      else if (j.t === 'load') { send({ t: 'preparing', preparationId: 2 }); send({ t: 'ready', map: j.map, contentVersion: CV, preparationId: 2 }); }
      else if (j.t === 'countdown' && !c.entered) { c.entered = true; send({ t: 'entered' }); }
      else if (j.t === 'spawn') { c.spawn = j.spawn; c.life = j.life; c.inMatch = true; startState(c); }
      else if (j.t === 'end') { c.inMatch = false; if (isHost && !stopping) setTimeout(() => { send({ t: 'lobby' }); setTimeout(() => send({ t: 'start' }), 1500); }, 1000); }
      else if (j.t === 'snap') {
        const t = now(); M.snaps++; M.snapBytes += raw.length;
        if (c.lastSnap && c.inMatch) { const g = t - c.lastSnap; M.snapGap.push(g); if (g > 150) M.gapsOver150++; if (g > 500) M.gapsOver500++; }
        c.lastSnap = t;
        // one-way delay growth: (local recv time - server match time); baseline = min seen this match
        if (typeof j.time === 'number') {
          if (j.time < c.lastSnapTime) c.lagBase = null;
          c.lastSnapTime = j.time;
          const off = t - j.time * 1000;
          if (c.lagBase === null || off < c.lagBase) c.lagBase = off;
          c.lag = off - c.lagBase;
          if (c.lag > M.lagMax) M.lagMax = c.lag;
          c.lagMax5s.push([t, c.lag]); while (c.lagMax5s.length && t - c.lagMax5s[0][0] > 5000) c.lagMax5s.shift();
        }
        const me = j.s?.find(r => r[0] === c.id);
        if (me && c.pending.size) {
          const key = me[4].toFixed(2);
          const sent = c.pending.get(key);
          if (sent !== undefined) { M.echo.push(t - sent); c.pending.clear(); }
        }
      }
    });
    ws.on('ping', () => { const t = now(); if (c.lastPing) c.pingGaps.push(t - c.lastPing); c.pings++; c.lastPing = t; M.pings++; });
    ws.on('error', e => { c.lastErr = (e.code || '') + ' ' + e.message.slice(0, 80); if (!c.joined) { bump(M.joinFail, e.message.slice(0, 60)); fin(null); } });
    ws.on('unexpected-response', (q, r) => { bump(M.joinFail, 'http' + r.statusCode); fin(null); });
    ws.on('close', (code, reason) => {
      clearInterval(c.timer);
      if (c.joined) { M.connected--; if (!stopping) M.unexpectedClose.push({ name, code, reason: String(reason || ''), err: c.lastErr, at: ((now() - t0) / 1000).toFixed(1),
        wall: new Date().toISOString().slice(11, 23), ageS: ((now() - c.joinedAt) / 1000).toFixed(1), inMatch: c.inMatch,
        sinceLastMsgMs: Math.round(now() - (c.lastMsgAt || c.joinedAt)), pings: c.pings, sinceLastPingMs: c.lastPing ? Math.round(now() - c.lastPing) : null,
        lagNowMs: Math.round(c.lag), lagMax5sMs: Math.round(Math.max(0, ...c.lagMax5s.map(x => x[1]))), lastPingGapsMs: c.pingGaps.slice(-3).map(Math.round),
        pingGapAvgMs: c.pingGaps.length ? Math.round(c.pingGaps.reduce((a, b) => a + b, 0) / c.pingGaps.length) : null, recent: c.recent.join(' ') }); }
      fin(null);
    });
  });
}

function startState(c) {
  clearInterval(c.timer);
  const p = c.spawn;
  // 20Hz like the real client; yaw doubles as a latency marker (one marker every 500ms).
  c.timer = setInterval(() => {
    c.seq++;
    let yaw = c.yaw ?? 0;
    if (c.seq % 10 === 0) {
      yaw = ((c.seq / 10) % 600) / 100 - 3; // distinct 2-decimal value in [-3,3)
      c.yaw = yaw;
      c.pending.clear(); c.pending.set(yaw.toFixed(2), now());
    }
    c.send({ t: 'state', p: [p.x, p.y, p.z], yaw, pitch: 0, life: c.life, pose: 0 });
  }, 50);
}

async function httpProbeLoop() {
  while (!stopping) {
    const s = now();
    try { const r = await fetch(BASE + 'api/rooms', { cache: 'no-store' }); await r.text(); if (r.ok) M.http.push(now() - s); else M.httpFail++; }
    catch { M.httpFail++; }
    await sleep(1000);
  }
}

function report(label) {
  const el = ((now() - t0) / 1000).toFixed(0);
  console.log(`\n=== ${label} (t=${el}s) ===`);
  console.log(`connected now=${M.connected} peak=${M.peakConnected} target=${ROOMS * PER_ROOM}`);
  console.log(`room create ms: ${stat(M.roomCreate)} fail=${JSON.stringify(M.roomCreateFail)}`);
  console.log(`ticket ms:      ${stat(M.ticket)}`);
  console.log(`ws open ms:     ${stat(M.wsOpen)}`);
  console.log(`join ms:        ${stat(M.join)} fail=${JSON.stringify(M.joinFail)}`);
  console.log(`join total ms:  ${stat(M.joinTotal)} (ticket + ws + welcome)`);
  console.log(`HTTP GET ms:    ${stat(M.http)} fail=${M.httpFail}`);
  console.log(`input->snap ms: ${stat(M.echo)}`);
  console.log(`snap gap ms:    ${stat(M.snapGap)} >150ms=${M.gapsOver150} >500ms=${M.gapsOver500}`);
  console.log(`snaps=${M.snaps} rx=${(M.snapBytes / 1e6).toFixed(1)}MB pings=${M.pings} lagMax=${M.lagMax.toFixed(0)}ms unexpectedClose=${M.unexpectedClose.length}`);
}

(async () => {
  console.log(`target ${WS_URL}: rooms=${ROOMS} perRoom=${PER_ROOM} hold=${HOLD / 1000}s`);
  const probe = httpProbeLoop();
  const hosts = [];
  for (let r = 0; r < ROOMS; r++) {
    const code = await createRoom();
    if (!code) { await sleep(RAMP_MS); continue; }
    const host = await player(code, `lt${r}h`, true);
    for (let i = 1; i < PER_ROOM; i++) { await sleep(RAMP_MS); await player(code, `lt${r}g${i}`, false); }
    if (host) { hosts.push(host); setTimeout(() => host.send({ t: 'start' }), 1500); }
    await sleep(RAMP_MS);
  }
  report('ramp complete');
  const iv = setInterval(() => report('hold'), Math.max(10000, HOLD / 4));
  await sleep(HOLD);
  clearInterval(iv);
  report('FINAL');
  if (M.unexpectedClose.length) console.log('unexpected closes:', JSON.stringify(M.unexpectedClose.slice(0, 20)));
  stopping = true;
  for (const c of clients) try { c.ws.close(); } catch {}
  if (args.json) require('fs').writeFileSync(args.json, JSON.stringify({ args, M: { ...M, snapGap: undefined, echo: undefined, http: undefined, join: undefined, joinTotal: undefined, ticket: undefined, wsOpen: undefined, roomCreate: undefined },
    join: stat(M.join), joinTotal: stat(M.joinTotal), ticket: stat(M.ticket), http: stat(M.http), echo: stat(M.echo), snapGap: stat(M.snapGap), wsOpen: stat(M.wsOpen),
    raw: { join: M.join, joinTotal: M.joinTotal, ticket: M.ticket, http: M.http, echo: M.echo, snapGapP: [50, 90, 95, 99, 99.9].map(p => pct(M.snapGap, p)) } }));
  await probe.catch(() => {});
  setTimeout(() => process.exit(0), 500);
})();
