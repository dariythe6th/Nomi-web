import { DurableObject } from 'cloudflare:workers';
import { T, encode, decode, json, unjson, encPos, decPos, u16 } from '../shared/protocol.mjs';
import { genKeys, derive, seal, open, ReplayWindow } from '../shared/crypto.mjs';
import { dist, validateMove } from '../shared/geo.mjs';
import { IpRateLimiter, readBodyLimited, websocketDataBytes } from '../shared/worker-security.mjs';
import { allocateClientId } from '../shared/id-pool.mjs';
import { MAX_UPLOAD_BYTES, MAX_STORED_MEDIA_BYTES, MAX_STORED_MEDIA_PER_IP_BYTES, MEDIA_TTL_MS, createMediaToken, purgeExpiredMedia, storedMediaBytes, storedMediaBytesByOwner, videoMimeType } from '../shared/media.mjs';

const uploadLimiter = { limit: 20, windowMs: 60_000 };
const COLORS = ['#e6397a', '#12a594', '#5b5bd6', '#f08c00', '#2f80ed', '#8e44ad'];
const BIOS = ['Гуляю по центру', 'На связи после 18:00', 'Ищу кофе рядом'];
const REPLIES = ['Привет! Давай встретимся?', 'Я рядом, посмотри на карте', 'Окей, выхожу', 'Через 10 минут буду'];
const NAMES = ['Аня', 'Ден', 'Маша', 'Илья', 'Катя'];

export class NomiRoom extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ents = new Map();
    this.sessions = new Set(); // Connected WebSocket clients.
    this.sessionRegistry = new Map();
    this.userSessions = new Map();
    this.nextSessionId = 1;
    this.media = new Map();
    this.nextId = 1;
    this.botSeq = 0;
    this.limiter = new IpRateLimiter(uploadLimiter.limit, uploadLimiter.windowMs);
    this.connectionLimiter = new IpRateLimiter(30, 60_000);
    this.stats = { bytesOut: 0, pktOut: 0, skipped: 0, rejected: 0, authFail: 0, dupes: 0, bad: 0, wsConnected: 0, keyExchanges: 0, wsMessages: 0 };
    this.tag = String(env.NOMI_TAG || 'Nomi_Team01');
    this.build = String(env.BUILD_ID || 'dev');
    const lobby = this.createSession({ name: 'Центр Москвы', mode: 'открытая', max: 20, permanent: true });
    this.defaultSessionId = lobby.id;
    for (let i = 0; i < 3; i++) {
      const id = 101 + i;
      this.ents.set(id, {
        id, token: createMediaToken(), name: NAMES[i], bot: true, room: lobby.id, still: i === 2, color: COLORS[i], bio: BIOS[i],
        lat: 55.7558 + (Math.random() - 0.5) * 0.05,
        lon: 37.6173 + (Math.random() - 0.5) * 0.08,
      });
    }
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/config' && request.method === 'GET') {
      return Response.json({ tag: this.tag, build: this.build }, { headers: { 'cache-control': 'no-store' } });
    }
    if (url.pathname === '/healthz' && request.method === 'GET') {
      return Response.json({ ok: true, sessions: this.sessionRegistry.size, clients: this.sessions.size }, { headers: { 'cache-control': 'no-store' } });
    }
    if (request.headers.get('Upgrade')?.toLowerCase() === 'websocket') {
      const ip = request.headers.get('cf-connecting-ip') || 'unknown';
      if (!this.connectionLimiter.allow(ip)) return new Response('Connection rate limit exceeded', { status: 429, headers: { 'retry-after': '60' } });
      return this.connect(request);
    }
    if (url.pathname === '/stats' && request.method === 'GET') {
      return Response.json({ opt: true, ...this.stats }, { headers: { 'cache-control': 'no-store' } });
    }
    if (url.pathname === '/upload' && request.method === 'POST') return this.upload(request);
    const mediaMatch = /^\/media\/([a-f0-9]{48})$/.exec(url.pathname);
    if (mediaMatch && request.method === 'GET') {
      const item = this.media.get(mediaMatch[1]);
      return item
        ? (Date.now() - item.createdAt >= MEDIA_TTL_MS
          ? (this.media.delete(mediaMatch[1]), new Response(null, { status: 404 }))
          : new Response(item.body, { headers: { 'content-type': item.type, 'cache-control': 'no-store', 'x-content-type-options': 'nosniff', 'content-security-policy': "sandbox; default-src 'none'" } }))
        : new Response(null, { status: 404 });
    }
    return new Response('Not found', { status: 404 });
  }

  async upload(request) {
    const ip = request.headers.get('cf-connecting-ip') || 'unknown';
    if (!this.limiter.allow(ip)) return new Response('Rate limit exceeded', { status: 429 });
    const type = videoMimeType(request.headers.get('content-type'));
    if (!type) return new Response('Unsupported video type', { status: 415, headers: { 'x-content-type-options': 'nosniff' } });
    const body = await readBodyLimited(request, MAX_UPLOAD_BYTES);
    if (!body) return new Response('Upload exceeds 8 MB', { status: 413 });
    if (!body.byteLength) return new Response('Empty video', { status: 400 });
    purgeExpiredMedia(this.media);
    if (storedMediaBytes(this.media) + body.byteLength > MAX_STORED_MEDIA_BYTES || storedMediaBytesByOwner(this.media, ip) + body.byteLength > MAX_STORED_MEDIA_PER_IP_BYTES) return new Response('Temporary media storage is full', { status: 507 });
    const id = createMediaToken();
    this.media.set(id, { body, type, size: body.byteLength, owner: ip, createdAt: Date.now() });
    return Response.json({ url: `/media/${id}` }, { headers: { 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' } });
  }

  connect(request) {
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    const state = {
      ws: server, key: null, seq: 0, ctr: 0, recv: new ReplayWindow(), id: 0,
      posT: 0, sent: new Map(), seen: new Set(), ent: null,
    };
    const ip = request.headers.get('cf-connecting-ip') || 'unknown';
    this.stats.wsConnected++;
    console.log(JSON.stringify({ event: 'WS_CONNECTED' }));
    server.addEventListener('message', (event) => {
      this.receive(state, event.data, ip).catch((error) => {
        console.error(JSON.stringify({ event: 'WEBSOCKET_HANDLER_ERROR', message: error.message }));
        try { server.close(1011, 'Internal error'); } catch {}
      });
    });
    server.addEventListener('close', () => this.removeSession(state));
    server.addEventListener('error', () => this.removeSession(state));
    return new Response(null, { status: 101, webSocket: client });
  }

  removeSession(state) {
    if (!state.id) return;
    this.sessions.delete(state);
    const oldRoom = state.ent?.room ?? null;
    this.ents.delete(state.id);
    const membership = this.leaveRegistry(state.id);
    if (oldRoom !== null) this.announce(oldRoom);
    if (membership?.destroyed) console.log(JSON.stringify({ event: 'SESSION_DESTROY', sid: membership.id }));
    state.id = 0;
  }

  createSession({ name, mode = 'открытая', max = 8, permanent = false }) {
    name = String(name ?? '').trim().slice(0, 30);
    if (!name) return null;
    max = Math.min(20, Math.max(2, Math.trunc(+max) || 8));
    const session = {
      id: this.nextSessionId++, name, mode: String(mode).slice(0, 20), max,
      tag: this.tag, build: this.build, permanent, owner: null, members: new Set(),
    };
    this.sessionRegistry.set(session.id, session);
    return session;
  }

  sessionInfo(id) {
    const session = this.sessionRegistry.get(id);
    return session && {
      id: session.id, name: session.name, mode: session.mode, max: session.max,
      count: session.members.size, tag: session.tag, build: session.build, owner: session.owner,
    };
  }

  listSessions({ tag, build } = {}) {
    return [...this.sessionRegistry.values()]
      .filter((session) => (!tag || session.tag === tag) && (!build || session.build === build))
      .map((session) => this.sessionInfo(session.id));
  }

  joinRegistry(id, user) {
    const session = this.sessionRegistry.get(id);
    if (!session) return { ok: false, error: 'not_found' };
    if (this.userSessions.has(user)) return { ok: false, error: 'already' };
    if (session.members.size >= session.max) return { ok: false, error: 'full' };
    session.members.add(user);
    this.userSessions.set(user, id);
    if (session.owner === null && !session.permanent) session.owner = user;
    return { ok: true };
  }

  leaveRegistry(user) {
    const id = this.userSessions.get(user);
    if (id === undefined) return null;
    this.userSessions.delete(user);
    const session = this.sessionRegistry.get(id);
    if (!session) return { id, destroyed: false };
    session.members.delete(user);
    if (session.owner === user) session.owner = session.members.values().next().value ?? null;
    const destroyed = !session.permanent && session.members.size === 0;
    if (destroyed) this.sessionRegistry.delete(id);
    return { id, destroyed };
  }

  roster(roomId) {
    if (roomId == null) return {};
    return Object.fromEntries([...this.ents].filter(([, entity]) => entity.room === roomId).map(([id, entity]) => [id, {
      name: entity.name, color: entity.color, bio: entity.bio, token: entity.token,
    }]));
  }

  announce(roomId) {
    if (roomId == null) return;
    const roster = this.roster(roomId);
    for (const state of this.sessions) {
      if (state.ent?.room === roomId) {
        this.send(state, T.WELCOME, json({ you: state.id, roster })).catch(() => {});
      }
    }
  }

  enterRoom(state, roomId) {
    state.ent.room = roomId;
    state.sent.clear();
    this.announce(roomId);
    for (const entity of this.ents.values()) {
      if (entity.room === roomId && entity.lat !== null && entity.id !== state.id) {
        state.sent.set(entity.id, { lat: entity.lat, lon: entity.lon });
        this.send(state, T.POSITION, encPos(entity.id, entity.lat, entity.lon)).catch(() => {});
      }
    }
    this.relay(state.ent);
  }

  leaveRoom(state) {
    const oldRoom = state.ent?.room ?? null;
    if (oldRoom === null) return null;
    const membership = this.leaveRegistry(state.id);
    state.ent.room = null;
    state.sent.clear();
    this.send(state, T.WELCOME, json({ you: state.id, roster: {} })).catch(() => {});
    this.announce(oldRoom);
    if (membership?.destroyed) console.log(JSON.stringify({ event: 'SESSION_DESTROY', sid: membership.id }));
    return membership;
  }

  clearSharedPosition(state) {
    if (state.ent.lat === null) return;
    state.ent.lat = null; state.ent.lon = null; state.sent.clear();
    const payload = new Uint8Array([state.id]);
    for (const peer of this.sessions) {
      if (peer.id === state.id || peer.ent.room !== state.ent.room) continue;
      peer.sent.delete(state.id);
      this.send(peer, T.CLEAR_POSITION, payload).catch(() => {});
    }
  }

  destroySession(state, sessionId, reason = 'owner_destroyed') {
    const session = this.sessionRegistry.get(sessionId);
    if (!session) return false;
    if (session.permanent || session.owner !== state.id) return false;
    const members = [...session.members];
    this.sessionRegistry.delete(sessionId);
    for (const memberId of members) {
      this.userSessions.delete(memberId);
      const member = [...this.sessions].find((candidate) => candidate.id === memberId);
      if (!member) continue;
      member.ent.room = null;
      member.sent.clear();
      this.send(member, T.WELCOME, json({ you: member.id, roster: {} })).catch(() => {});
      if (member.id !== state.id) this.send(member, T.SESSION, json({ op: 'destroyed', sid: sessionId, reason })).catch(() => {});
    }
    return true;
  }

  async send(state, type, payload = new Uint8Array(0), ack = 0, seqOverride) {
    const seq = seqOverride ?? (state.seq = (state.seq + 1) & 0xffff);
    const out = await seal(state.key, 2, state.ctr++, encode(type, seq, payload, ack));
    this.stats.bytesOut += out.length;
    this.stats.pktOut++;
    if (state.ws.readyState === 1) state.ws.send(out);
  }

  relay(entity) {
    if (entity.lat === null || entity.room == null) return;
    for (const state of this.sessions) {
      if (state.id === entity.id || state.ent?.room !== entity.room) continue;
      if (state.ent.lat !== null && dist(state.ent, entity) > 5000) { this.stats.skipped++; continue; }
      const last = state.sent.get(entity.id);
      if (last && dist(last, entity) < 3) { this.stats.skipped++; continue; }
      state.sent.set(entity.id, { lat: entity.lat, lon: entity.lon });
      this.send(state, T.POSITION, encPos(entity.id, entity.lat, entity.lon)).catch(() => {});
    }
  }

  async receive(state, raw, ip) {
    this.stats.wsMessages++;
    const buf = await websocketDataBytes(raw);
    if (!buf) { this.stats.bad++; return; }
    const packet = decode(buf);
    if (!packet) { this.stats.bad++; return; }
    if (packet.type === T.KEY_EXCHANGE) {
      console.log(JSON.stringify({ event: 'KEY_EXCHANGE_RECEIVED', payloadBytes: packet.payload.length }));
      if (state.key) return;
      const pair = await genKeys();
      state.key = await derive(pair.k.privateKey, packet.payload).catch(() => null);
      if (!state.key) return state.ws.close(1008, 'Key exchange failed');
      const allocation = allocateClientId(this.ents, this.nextId);
      if (allocation.id === null) return state.ws.close(1008, 'Session limit');
      this.nextId = allocation.next;
      state.ws.send(encode(T.KEY_EXCHANGE, 0, pair.pub));
      this.stats.keyExchanges++;
      state.id = allocation.id;
        state.ent = { id: state.id, token: createMediaToken(), name: `Друг${state.id}`, color: '#5b5bd6', bio: '', room: null, lat: null, lon: null };
      this.ents.set(state.id, state.ent);
      this.sessions.add(state);
      await this.send(state, T.WELCOME, json({ you: state.id, roster: {} }));
      return;
    }
    if (packet.type !== T.ENCRYPTED || !state.key) return;
    const inner = await open(state.key, buf, 1);
    if (!inner || !state.recv.accept(inner.counter)) {
      this.stats.authFail++;
      console.warn(JSON.stringify({ event: 'AUTH_FAIL', source: ip }));
      return;
    }
    await this.handle(state, inner);
  }

  async handle(state, packet) {
    if (packet.requiresAck) {
      await this.send(state, T.ACK, u16(packet.seq));
      if (state.seen.has(packet.seq)) { this.stats.dupes++; return; }
      state.seen.add(packet.seq);
      if (state.seen.size > 256) state.seen.delete(state.seen.values().next().value);
    }
    switch (packet.type) {
      case T.PING: {
        if (packet.payload.length !== 8) return;
        const now = BigInt(Date.now()) * 1000n;
        const payload = new Uint8Array(24), view = new DataView(payload.buffer);
        payload.set(packet.payload);
        view.setBigUint64(8, now);
        view.setBigUint64(16, now);
        await this.send(state, T.PONG, payload, 0, packet.seq);
        break;
      }
      case T.POSITION: {
        const point = decPos(packet.payload);
        if (!point) return;
        const entity = state.ent;
        if (entity.lat !== null && !validateMove(entity, point, Date.now() - state.posT)) {
          this.stats.rejected++;
          const correction = new Uint8Array(11);
          correction.set(u16(packet.seq));
          correction.set(encPos(state.id, entity.lat, entity.lon), 2);
          await this.send(state, T.CORRECTION, correction);
          return;
        }
        entity.lat = point.lat;
        entity.lon = point.lon;
        state.posT = Date.now();
        this.relay(entity);
        break;
      }
      case T.CLEAR_POSITION:
        if (!packet.payload.length) this.clearSharedPosition(state);
        break;
      case T.SESSION: {
        const request = unjson(packet.payload);
        if (!request || typeof request !== 'object') return;
        const reply = (result) => this.send(state, T.SESSION, json({ rid: request.rid, ...result }));
        if (request.op === 'find') {
          return reply({ op: 'list', sessions: this.listSessions({ tag: request.tag, build: request.build }) });
        }
        if (request.op === 'leave') {
          this.leaveRoom(state);
          return reply({ op: 'left' });
        }
        if (request.op === 'destroy') {
          const sid = Number(request.sid);
          if (!Number.isInteger(sid) || !this.destroySession(state, sid)) return reply({ op: 'error', code: 'not_owner' });
          return reply({ op: 'left' });
        }
        if (this.userSessions.has(state.id)) return reply({ op: 'error', code: 'already' });
        if (request.op === 'create') {
          const session = this.createSession({ name: request.name, mode: request.mode, max: request.max });
          if (!session) return reply({ op: 'error', code: 'bad_request' });
          const joined = this.joinRegistry(session.id, state.id);
          if (!joined.ok) { this.sessionRegistry.delete(session.id); return reply({ op: 'error', code: joined.error }); }
          console.log(JSON.stringify({ event: 'SESSION_CREATE', sid: session.id, name: session.name }));
          await reply({ op: 'joined', session: this.sessionInfo(session.id) });
          this.enterRoom(state, session.id);
          return;
        }
        if (request.op === 'join') {
          const sid = Number(request.sid);
          const joined = this.joinRegistry(sid, state.id);
          if (!joined.ok) return reply({ op: 'error', code: joined.error });
          await reply({ op: 'joined', session: this.sessionInfo(sid) });
          this.enterRoom(state, sid);
        }
        break;
      }
      case T.PROFILE: {
        const profile = unjson(packet.payload);
        if (!profile || typeof profile !== 'object') return;
        const name = String(profile.name ?? '').trim().slice(0, 20);
        if (name) state.ent.name = name;
        state.ent.bio = String(profile.bio ?? '').slice(0, 60);
        if (/^#[0-9a-f]{6}$/i.test(profile.color)) state.ent.color = profile.color;
        this.announce(state.ent.room);
        break;
      }
      case T.CHAT:
      case T.REACTION: {
        const data = unjson(packet.payload);
        if (!data || typeof data !== 'object') return;
        const recipient = this.ents.get(+data.to);
        if (!recipient || recipient.token !== data.toToken || recipient.id === state.id || state.ent.room == null || recipient.room !== state.ent.room) return;
        if (recipient.bot) {
          if (packet.type === T.CHAT) {
            const reply = { mid: `${recipient.id}:${++this.botSeq}`, from: recipient.id, to: state.id, text: REPLIES[this.botSeq % REPLIES.length] };
            await this.send(state, T.CHAT, json(reply));
          }
          return;
        }
        const forwarded = packet.type === T.CHAT
          ? { mid: `${state.id}:${packet.seq}`, from: state.id, to: recipient.id, text: String(data.text ?? '').slice(0, 500), video: String(data.video ?? '').startsWith('/media/') ? data.video : undefined }
          : { mid: String(data.mid).slice(0, 12), e: String(data.e).slice(0, 8), from: state.id, to: recipient.id };
        for (const peer of this.sessions) {
          if (peer.id === recipient.id) await this.send(peer, packet.type, json(forwarded));
        }
        break;
      }
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/config' && request.method === 'GET') {
      return Response.json({ tag: String(env.NOMI_TAG || 'Nomi_Team01'), build: String(env.BUILD_ID || 'dev'), sessions: true }, { headers: { 'cache-control': 'no-store' } });
    }
    if (request.headers.get('Upgrade')?.toLowerCase() === 'websocket'
      || url.pathname === '/healthz'
      || url.pathname === '/stats'
      || url.pathname === '/upload'
      || url.pathname.startsWith('/media/')) {
      if (request.headers.get('Upgrade')?.toLowerCase() === 'websocket') console.log(JSON.stringify({ event: 'WS_ROUTE', path: url.pathname }));
      const room = env.NOMI_ROOM.getByName('nomi-demo-room');
      return room.fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};
