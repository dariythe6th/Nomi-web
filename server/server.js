import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { WebSocketServer } from 'ws';
import { T, encode, decode, json, unjson, encPos, decPos, u16 } from '../shared/protocol.mjs';
import { genKeys, derive, seal, open, ReplayWindow } from '../shared/crypto.mjs';
import { dist, validateMove } from '../shared/geo.mjs';
import { SessionRegistry } from './sessions.mjs';
import { IpRateLimiter } from '../shared/worker-security.mjs';
import { allocateClientId } from '../shared/id-pool.mjs';
import { MAX_UPLOAD_BYTES, MAX_STORED_MEDIA_BYTES, MAX_STORED_MEDIA_PER_IP_BYTES, MEDIA_TTL_MS, createMediaToken, purgeExpiredMedia, storedMediaBytes, storedMediaBytesByOwner, videoMimeType } from '../shared/media.mjs';

const OPT = process.env.NOMI_OPT !== '0';          // 0 = baseline (no optimisations), for PR5
const BOTS = +process.env.NOMI_BOTS || 3;           // demo friends
const RADIUS = 5000, MIN_MOVE = 3;                  // relevance radius (m), dormancy threshold (m)
const uploadLimiter = new IpRateLimiter(20, 60_000);
const connectionLimiter = new IpRateLimiter(30, 60_000);
const clientIp = (req) => {
  const forwarded = String(req.headers['x-forwarded-for'] || '').split(',').map((value) => value.trim()).filter(Boolean);
  return process.env.NOMI_TRUST_PROXY === '1' && forwarded.length ? forwarded.at(-1) : req.socket.remoteAddress || 'unknown';
};
const TAG = process.env.NOMI_TAG || 'Nomi_Team01', BUILD = process.env.BUILD_ID || 'dev';
const root = path.resolve(import.meta.dirname, '..');
const allowed = [path.join(root, 'public'), path.join(root, 'shared')];
const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css' };
const stats = { bytesOut: 0, pktOut: 0, skipped: 0, rejected: 0, authFail: 0, dupes: 0, bad: 0 };
const media = new Map();

const server = http.createServer((req, res) => {
  let requestUrl;
  try { requestUrl = new URL(req.url, 'http://nomi.local'); }
  catch { res.writeHead(400).end(); return; }
  if (req.method === 'POST' && requestUrl.pathname === '/upload') {
    const ip = clientIp(req);
    if (!uploadLimiter.allow(String(ip))) { res.writeHead(429).end('Rate limit exceeded'); req.resume(); return; }
    const type = videoMimeType(req.headers['content-type']);
    if (!type) { res.writeHead(415, { 'x-content-type-options': 'nosniff' }).end('Unsupported video type'); req.resume(); return; }
    if (Number(req.headers['content-length']) > MAX_UPLOAD_BYTES) { res.writeHead(413).end('Upload exceeds 8 MB'); req.resume(); return; }
    const ch = []; let n = 0, tooLarge = false;
    req.on('data', (c) => { n += c.length; if (n > MAX_UPLOAD_BYTES) tooLarge = true; else if (!tooLarge) ch.push(c); });
    req.on('end', () => {
      if (tooLarge) { res.writeHead(413).end('Upload exceeds 8 MB'); return; }
      if (!n) { res.writeHead(400).end('Empty video'); return; }
      purgeExpiredMedia(media);
      if (storedMediaBytes(media) + n > MAX_STORED_MEDIA_BYTES || storedMediaBytesByOwner(media, String(ip)) + n > MAX_STORED_MEDIA_PER_IP_BYTES) { res.writeHead(507).end('Temporary media storage is full'); return; }
      const id = createMediaToken();
      media.set(id, { buf: Buffer.concat(ch), type, size: n, owner: String(ip), createdAt: Date.now() });
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' });
      res.end(JSON.stringify({ url: '/media/' + id }));
    });
    return;
  }
  const mediaMatch = /^\/media\/([a-f0-9]{48})$/.exec(requestUrl.pathname);
  if (req.method === 'GET' && mediaMatch) {
    const m = media.get(mediaMatch[1]);
    if (!m) return void res.writeHead(404).end();
    if (Date.now() - m.createdAt >= MEDIA_TTL_MS) { media.delete(mediaMatch[1]); return void res.writeHead(404).end(); }
    res.writeHead(200, { 'content-type': m.type, 'cache-control': 'no-store', 'x-content-type-options': 'nosniff', 'content-security-policy': "sandbox; default-src 'none'" }); return void res.end(m.buf);
  }
  if (req.url === '/stats') { res.setHeader('content-type', 'application/json'); return void res.end(JSON.stringify({ opt: OPT, ...stats })); }
  if (req.url === '/healthz') { res.setHeader('content-type', 'application/json'); return void res.end(JSON.stringify({ ok: true, sessions: reg.map.size })); }
  if (req.url === '/config') { res.setHeader('content-type', 'application/json'); return void res.end(JSON.stringify({ tag: TAG, build: BUILD, sessions: true })); }
  let f = req.url.split('?')[0];
  f = f === '/' ? '/public/index.html' : f.startsWith('/shared/') ? f : '/public' + f;
  const fp = path.join(root, f);
  if (!allowed.some((a) => fp.startsWith(a + path.sep)) || !fs.existsSync(fp)) return void res.writeHead(404).end();
  res.writeHead(200, { 'content-type': MIME[path.extname(fp)] || 'application/octet-stream' });
  fs.createReadStream(fp).pipe(res);
});

// ---- world state: id -> {id,name,lat,lon}; 1..99 users, 101+ bots
const ents = new Map(); const sessions = new Set(); let nextId = 1;
const reg = new SessionRegistry();
const lobby = reg.create({ name: 'Центр Москвы', mode: 'открытая', max: 20, tag: TAG, build: BUILD, permanent: true });
const COLORS = ['#e6397a', '#12a594', '#5b5bd6', '#f08c00', '#2f80ed', '#8e44ad'];
const BIOS = ['Гуляю по центру', 'На связи после 18:00', 'Ищу кофе рядом'];
const REPLIES = ['Привет! Давай встретимся?', 'Я рядом, посмотри на карте', 'Окей, выхожу', 'Через 10 минут буду'];
let botSeq = 0;
const names = ['Аня', 'Ден', 'Маша', 'Илья', 'Катя'];
for (let i = 0; i < BOTS; i++) {
  const id = 101 + i;
  ents.set(id, { id, token: createMediaToken(), name: names[i % 5] + (i >= 5 ? i : ''), bot: true, room: lobby.id, still: i % 3 === 2, color: COLORS[i % 6], bio: BIOS[i % 3],
    lat: 55.7558 + (Math.random() - 0.5) * 0.05, lon: 37.6173 + (Math.random() - 0.5) * 0.08 });
}
const rosterFor = (room) => Object.fromEntries([...ents].filter(([, e]) => e.room === room).map(([id, e]) => [id, { name: e.name, color: e.color, bio: e.bio, token: e.token }]));

async function send(s, type, payload = new Uint8Array(0), ack = 0, seqOverride) {
  const seq = seqOverride ?? (s.seq = (s.seq + 1) & 0xffff);
  const out = await seal(s.key, 2, s.ctr++, encode(type, seq, payload, ack));
  stats.bytesOut += out.length; stats.pktOut++;
  if (s.ws.readyState === 1) s.ws.send(out);
}
const announce = (room) => room != null && sessions.forEach((s) => s.ent.room === room && send(s, T.WELCOME, json({ you: s.id, roster: rosterFor(room) })));

// Replication: relevance radius + dormancy (delta threshold). OPT=0 sends everything to everyone.
function relay(e) {
  if (e.lat === null || e.room == null) return;
  for (const s of sessions) {
    if (s.id === e.id || s.ent.room !== e.room) continue;
    if (OPT) {
      if (s.ent.lat !== null && dist(s.ent, e) > RADIUS) { stats.skipped++; continue; }
      const last = s.sent.get(e.id);
      if (last && dist(last, e) < MIN_MOVE) { stats.skipped++; continue; }
    }
    s.sent.set(e.id, { lat: e.lat, lon: e.lon });
    send(s, T.POSITION, encPos(e.id, e.lat, e.lon));
  }
}
setInterval(() => {
  for (const e of ents.values()) {
    if (!e.bot) continue;
    if (!e.still) { e.lat += (Math.random() - 0.5) * 1 / 111320; e.lon += (Math.random() - 0.5) * 1 / 63000; }
    relay(e);
  }
}, 200);

function enterRoom(s, sid) {
  s.ent.room = sid; s.sent.clear(); announce(sid);
  for (const e of ents.values()) if (e.room === sid && e.lat !== null && e.id !== s.id) { s.sent.set(e.id, { lat: e.lat, lon: e.lon }); send(s, T.POSITION, encPos(e.id, e.lat, e.lon)); }
  relay(s.ent);
}
function leaveRoom(s) {
  const old = s.ent.room; if (old == null) return;
  const r = reg.leave(s.id); s.ent.room = null; s.sent.clear();
  if (r?.destroyed) console.log('SESSION_DESTROY', r.id);
  send(s, T.WELCOME, json({ you: s.id, roster: {} })); announce(old);
}

function clearSharedPosition(s) {
  if (s.ent.lat === null) return;
  s.ent.lat = null; s.ent.lon = null; s.sent.clear();
  const payload = new Uint8Array([s.id]);
  for (const peer of sessions) {
    if (peer.id === s.id || peer.ent.room !== s.ent.room) continue;
    peer.sent.delete(s.id); send(peer, T.CLEAR_POSITION, payload);
  }
}

function handle(s, m, ip) {
  if (m.requiresAck) {
    send(s, T.ACK, u16(m.seq));
    if (s.seen.has(m.seq)) { stats.dupes++; return; }          // dedup window: no repeated effect
    s.seen.add(m.seq); if (s.seen.size > 256) s.seen.delete(s.seen.values().next().value);
  }
  switch (m.type) {
    case T.PING: {
      if (m.payload.length !== 8) return;
      const t = BigInt(Date.now()) * 1000n, out = new Uint8Array(24), o = new DataView(out.buffer);
      out.set(m.payload); o.setBigUint64(8, t); o.setBigUint64(16, t);
      send(s, T.PONG, out, 0, m.seq); break;
    }
    case T.POSITION: {
      const p = decPos(m.payload); if (!p) return;
      const now = Date.now(), e = s.ent;
      if (e.lat !== null && !validateMove(e, p, now - s.posT)) {  // server authority
        stats.rejected++; console.log('REJECT_MOVE', ip, s.id);
        const c = new Uint8Array(11); c.set(u16(m.seq)); c.set(encPos(s.id, e.lat, e.lon), 2);
        send(s, T.CORRECTION, c); return;
      }
      e.lat = p.lat; e.lon = p.lon; s.posT = now; relay(e); break;
    }
    case T.CLEAR_POSITION:
      if (!m.payload.length) clearSharedPosition(s);
      break;
    case T.SESSION: {
      const o = unjson(m.payload); if (!o || typeof o !== 'object') return;
      const reply = (x) => send(s, T.SESSION, json({ rid: o.rid, ...x }));
      if (o.op === 'find') return reply({ op: 'list', sessions: reg.list({ tag: o.tag, build: o.build }) });
      if (o.op === 'leave') { leaveRoom(s); return reply({ op: 'left' }); }
      if (o.op === 'destroy') {
        const sid = +o.sid, destroyed = reg.destroy(sid, s.id);
        if (!destroyed) return reply({ op: 'error', code: 'not_owner' });
        for (const memberId of destroyed.members) {
          const member = [...sessions].find((candidate) => candidate.id === memberId);
          if (!member) continue;
          member.ent.room = null; member.sent.clear();
          send(member, T.WELCOME, json({ you: member.id, roster: {} }));
          if (member.id !== s.id) send(member, T.SESSION, json({ op: 'destroyed', sid, reason: 'owner_destroyed' }));
        }
        console.log('SESSION_DESTROY', sid, ip);
        return reply({ op: 'left' });
      }
      if (reg.of(s.id) !== null) return reply({ op: 'error', code: 'already' });
      if (o.op === 'create') {
        const created = reg.create({ name: o.name, mode: o.mode, max: o.max, tag: TAG, build: BUILD, owner: s.id });
        if (!created) return reply({ op: 'error', code: 'bad_request' });
        reg.join(created.id, s.id); console.log('SESSION_CREATE', created.id, created.name, ip);
        reply({ op: 'joined', session: reg.info(created.id) }); return enterRoom(s, created.id);
      }
      if (o.op === 'join') {
        const sid = +o.sid, joined = reg.join(sid, s.id);
        if (!joined.ok) return reply({ op: 'error', code: joined.error });
        reply({ op: 'joined', session: reg.info(sid) }); return enterRoom(s, sid);
      }
      break;
    }
    case T.PROFILE: {
      const o = unjson(m.payload); if (!o || typeof o !== 'object') return;
      const name = String(o.name ?? '').trim().slice(0, 20);
      if (name) s.ent.name = name;
      s.ent.bio = String(o.bio ?? '').slice(0, 60);
      if (/^#[0-9a-f]{6}$/i.test(o.color)) s.ent.color = o.color;
      announce(s.ent.room); break;
    }
    case T.CHAT: case T.REACTION: {              // private 1:1 routing
      const o = unjson(m.payload); if (!o || typeof o !== 'object') return;
      const to = +o.to, peer = ents.get(to);
      if (!peer || peer.token !== o.toToken || to === s.id || s.ent.room == null || peer.room !== s.ent.room) return;
      if (peer.bot) {
        if (m.type === T.CHAT) setTimeout(() => send(s, T.CHAT, json({ mid: `${to}:${++botSeq}`, from: to, to: s.id, text: REPLIES[botSeq % REPLIES.length] })), 1200);
        return;
      }
      const out = m.type === T.CHAT
        ? { mid: `${s.id}:${m.seq}`, from: s.id, to, text: String(o.text ?? '').slice(0, 500), video: String(o.video ?? '').startsWith('/media/') ? o.video : undefined }
        : { mid: String(o.mid).slice(0, 12), e: String(o.e).slice(0, 8), from: s.id, to };
      sessions.forEach((x) => x.id === to && send(x, m.type, json(out)));
    }
  }
}

const wss = new WebSocketServer({
  server, maxPayload: 16384,
  verifyClient(info, done) {
    const ip = clientIp(info.req);
    if (!connectionLimiter.allow(String(ip))) return done(false, 429, 'Connection rate limit exceeded', { 'retry-after': '60' });
    done(true);
  },
});
wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  const s = { ws, key: null, seq: 0, ctr: 0, recv: new ReplayWindow(), id: 0, posT: 0, sent: new Map(), seen: new Set(), ent: null };
  ws.on('message', async (raw) => {
    const buf = new Uint8Array(raw), d = decode(buf);
    if (!d) { stats.bad++; return; }
    if (d.type === T.KEY_EXCHANGE) {
      if (s.key) return;
      const kp = await genKeys();
      s.key = await derive(kp.k.privateKey, d.payload).catch(() => null);
      if (!s.key) return ws.close();
      const allocation = allocateClientId(ents, nextId);
      if (allocation.id === null) return ws.close();
      nextId = allocation.next;
      ws.send(encode(T.KEY_EXCHANGE, 0, kp.pub));
      s.id = allocation.id; s.ent = { id: s.id, token: createMediaToken(), name: 'Друг' + s.id, color: '#5b5bd6', bio: '', room: null, lat: null, lon: null };
      ents.set(s.id, s.ent); sessions.add(s); send(s, T.WELCOME, json({ you: s.id, roster: {} }));
      return;
    }
    if (d.type !== T.ENCRYPTED || !s.key) return;
    const inner = await open(s.key, buf, 1);
    if (!inner || !s.recv.accept(inner.counter)) { stats.authFail++; console.log('AUTH_FAIL', ip); return; }
    handle(s, inner, ip);
  });
  ws.on('close', () => { if (s.id) { const old = s.ent.room; sessions.delete(s); ents.delete(s.id); reg.leave(s.id); if (old != null) announce(old); } });
});
const PORT = +process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Nomi on http://localhost:${PORT} (opt=${OPT}, bots=${BOTS})`));

function shutdown(sig) {
  console.log('SHUTDOWN', sig);
  for (const s of sessions) send(s, T.SESSION, json({ op: 'destroyed', sid: reg.of(s.id), reason: 'server_shutdown' }));
  reg.destroyAll();
  setTimeout(() => { wss.close(); server.close(); console.log('SESSIONS_DESTROYED'); process.exit(0); }, 300);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
