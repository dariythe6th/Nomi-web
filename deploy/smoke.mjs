// External acceptance test: two independent clients over a real connection.
// Usage: node deploy/smoke.mjs wss://nomi.example.com   (default ws://localhost:3000)
import WebSocket from 'ws';
import { T, encode, decode, json, unjson, encPos } from '../shared/protocol.mjs';
import { genKeys, derive, seal, open } from '../shared/crypto.mjs';

const URL_ = process.argv[2] || 'ws://localhost:3000';
class Client {
  inbox = []; seq = 0; ctr = 0; q = Promise.resolve();
  async connect() {
    const kp = await genKeys(); this.ws = new WebSocket(URL_);
    await new Promise((res, rej) => {
      this.ws.on('error', rej);
      this.ws.on('open', () => this.ws.send(encode(T.KEY_EXCHANGE, 0, kp.pub)));
      this.ws.on('message', (raw) => { this.q = this.q.then(async () => {
        const b = new Uint8Array(raw), d = decode(b); if (!d) return;
        if (d.type === T.KEY_EXCHANGE) { this.key = await derive(kp.k.privateKey, d.payload); return; }
        const m = await open(this.key, b); if (!m) return;
        this.inbox.push(m);
        if (m.type === T.WELCOME) this.roster = unjson(m.payload).roster;
        if (m.type === T.WELCOME && !this.id) { this.id = unjson(m.payload).you; res(); }
      }); });
    });
  }
  async send(type, payload = new Uint8Array(0), ack = 0) { this.seq++; this.ws.send(await seal(this.key, 1, this.ctr++, encode(type, this.seq, payload, ack))); }
  async wait(pred, ms = 4000) {
    const t = Date.now();
    while (Date.now() - t < ms) { const m = this.inbox.find(pred); if (m) return m; await new Promise((r) => setTimeout(r, 25)); }
    throw new Error('timeout waiting for packet');
  }
  ses(rid, o) { return this.send(T.SESSION, json({ rid, ...o }), 1); }
  reply(rid) { return this.wait((m) => m.type === T.SESSION && unjson(m.payload).rid === rid).then((m) => unjson(m.payload)); }
}
let failed = false;
const check = (name, ok) => { console.log(ok ? 'PASS' : 'FAIL', name); if (!ok) failed = true; };
try {
  const a = new Client(), b = new Client(); await a.connect(); await b.connect();
  check('two clients connected, distinct ids', a.id && b.id && a.id !== b.id);
  await a.ses(1, { op: 'create', name: 'smoke-' + Date.now() % 1000, max: 4 });
  const ja = await a.reply(1); check('A created and joined a session', ja.op === 'joined');
  await b.ses(1, { op: 'find' }); const list = await b.reply(1);
  check('B finds the session', list.sessions.some((s) => s.id === ja.session.id));
  await b.ses(2, { op: 'join', sid: 99999 }); check('join of a vanished session -> not_found', (await b.reply(2)).code === 'not_found');
  await b.ses(3, { op: 'join', sid: ja.session.id }); check('B joined', (await b.reply(3)).op === 'joined');
  await a.wait((m) => m.type === T.WELCOME && String(b.id) in unjson(m.payload).roster);
  await b.wait((m) => m.type === T.WELCOME && String(a.id) in unjson(m.payload).roster);
  const beforeStale = a.inbox.length;
  await b.send(T.CHAT, json({ to: a.id, toToken: 'stale-recipient', text: 'не доставлять' }), 1);
  await new Promise((resolve) => setTimeout(resolve, 100));
  check('stale recipient capability is rejected', !a.inbox.slice(beforeStale).some((m) => m.type === T.CHAT && unjson(m.payload).text === 'не доставлять'));
  await a.send(T.POSITION, encPos(0, 55.75, 37.6));
  await b.wait((m) => m.type === T.POSITION && m.payload[0] === a.id); check('B sees A on the map', true);
  await b.send(T.POSITION, encPos(0, 55.751, 37.601));
  await a.wait((m) => m.type === T.POSITION && m.payload[0] === b.id); check('A sees B on the map', true);
  await a.send(T.CLEAR_POSITION, new Uint8Array(0), 1);
  await b.wait((m) => m.type === T.CLEAR_POSITION && m.payload[0] === a.id); check('A can remove the shared location', true);
  await a.send(T.POSITION, encPos(0, 55.75, 37.6));
  await b.wait((m) => m.type === T.POSITION && m.payload[0] === a.id);
  await a.send(T.POSITION, encPos(0, 60.75, 37.6));
  await a.wait((m) => m.type === T.CORRECTION); check('server rejects teleport (authority)', true);
  await b.send(T.CHAT, json({ to: a.id, toToken: b.roster[a.id].token, text: 'привет' }), 1);
  await a.wait((m) => m.type === T.CHAT && unjson(m.payload).text === 'привет'); check('private message delivered to A', true);
  await b.ses(4, { op: 'destroy', sid: ja.session.id });
  check('non-owner cannot destroy A\'s session', (await b.reply(4)).code === 'not_owner');
  await a.ses(5, { op: 'destroy', sid: ja.session.id });
  check('owner destroys the session', (await a.reply(5)).op === 'left');
  await b.wait((m) => m.type === T.SESSION && unjson(m.payload).op === 'destroyed' && unjson(m.payload).sid === ja.session.id);
  await b.ses(5, { op: 'find' }); const afterDestroy = await b.reply(5);
  const center = afterDestroy.sessions.find((s) => s.name === 'Центр Москвы');
  check('destroyed session disappears from search', !afterDestroy.sessions.some((s) => s.id === ja.session.id));
  check('server session is available again', Boolean(center));
  await a.ses(6, { op: 'find' }); await a.reply(6);
  await a.ses(7, { op: 'join', sid: center.id }); check('A rejoins without reconnecting', (await a.reply(7)).op === 'joined');
  await b.ses(6, { op: 'join', sid: center.id }); check('B rejoins without reconnecting', (await b.reply(6)).op === 'joined');
  await a.send(T.POSITION, encPos(0, 55.752, 37.602));
  await b.wait((m) => m.type === T.POSITION && m.payload[0] === a.id); check('rejoined clients share positions', true);
  const mark = b.inbox.length; a.ws.close();
  await b.wait((m) => m.type === T.WELCOME && b.inbox.indexOf(m) >= mark && !(String(a.id) in unjson(m.payload).roster));
  const ping = new Uint8Array(8); await b.send(T.PING, ping);
  await b.wait((m) => m.type === T.PONG); check('B remains online after A disconnects', true);
  await b.ses(7, { op: 'leave' }); await b.reply(7); b.ws.close();
} catch (e) { console.log('FAIL', e.message); failed = true; }
process.exit(failed ? 1 : 0);
