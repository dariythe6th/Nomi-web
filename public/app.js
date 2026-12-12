import { T, encode, decode, json, unjson, encPos, decPos } from '/shared/protocol.mjs';
import { genKeys, derive, seal, open, ReplayWindow } from '/shared/crypto.mjs';
import { ReliableChannel, AdaptiveTimeout } from '/shared/reliability.mjs';
import { validateMove, meetingPoint, dist } from '/shared/geo.mjs';
import { Lobby } from '/shared/lobby.mjs';

// ?loss=0.1 drops 10% of outgoing packets, ?lag=100 adds 100 ms, ?csp=0 disables prediction
const q = new URLSearchParams(location.search);
const LOSS = +q.get('loss') || 0, LAG = +q.get('lag') || 0, CSP = q.get('csp') !== '0';
const $ = (s) => document.querySelector(s), now = () => Math.round(performance.now() * 1000);
const el = (tag, cls, text) => { const e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; };
const toast = (t) => { const e = $('#toast'); e.textContent = t; e.className = 'on'; clearTimeout(toast.h); toast.h = setTimeout(() => (e.className = ''), 2600); };
const COLORS = ['#e6397a', '#12a594', '#5b5bd6', '#f08c00', '#2f80ed', '#8e44ad'];
const safeColor = (c) => (/^#[0-9a-f]{6}$/i.test(c) ? c : '#888888');
const store = { get() { try { return JSON.parse(localStorage.getItem('nomi.profile')); } catch { return null; } }, set(v) { try { localStorage.setItem('nomi.profile', JSON.stringify(v)); } catch {} } };
const cfg = await fetch('/config', { cache: 'no-store' }).then((r) => r.json()).catch(() => ({ tag: '', build: '', sessions: false }));
const mine = Object.assign({ name: '', bio: '', color: COLORS[0] }, store.get());

// ---------- state
const me = { id: 0, lat: null, lon: null, marker: null }, friends = new Map(), dialogs = new Map();
let roster = {}, openPeer = null, openPeerToken = null;
const lobby = new Lobby({ tag: cfg.tag, build: cfg.build }); let lobbyTimer;
const prof = (id) => roster[id] || { name: 'Друг', color: '#888888', bio: '' };
const dlg = (id) => { if (!dialogs.has(id)) dialogs.set(id, { msgs: [], unread: 0 }); return dialogs.get(id); };
const fmtDist = (m) => (m < 1000 ? Math.round(m) + ' м' : (m / 1000).toFixed(1) + ' км');
const eta = (m) => Math.max(1, Math.round(m / 83)) + ' мин пешком';
function avatar(p, cls = '') { const a = el('div', 'av ' + cls, ((p.name || '?')[0] || '?').toUpperCase()); a.style.background = safeColor(p.color); return a; }
const icon = (p) => L.divIcon({ className: '', iconSize: [44, 44], html: avatar(p).outerHTML });

// ---------- map
const map = L.map('map', { zoomControl: false }).setView([55.7558, 37.6173], 14);
L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', { maxZoom: 19, attribution: '© OpenStreetMap' }).addTo(map);
for (const selector of ['#pill', '#fab', '#location-prompt', '#routebar', '#spotcard']) {
  L.DomEvent.disableClickPropagation($(selector));
  L.DomEvent.disableScrollPropagation($(selector));
}
function setMe(lat, lon) {
  const first = !me.marker; me.lat = lat; me.lon = lon;
  if (first) { me.marker = L.marker([lat, lon], { icon: icon({ ...mine, name: 'Я' }), zIndexOffset: 999 }).addTo(map); map.setView([lat, lon], 15); }
  else me.marker.setLatLng([lat, lon]);
  $('#location-prompt').hidden = true; $('#clear-location').hidden = false;
}
(function smooth() { // network smoothing for remote friends
  for (const f of friends.values()) { f.cur.lat += (f.lat - f.cur.lat) * 0.15; f.cur.lon += (f.lon - f.cur.lon) * 0.15; f.marker.setLatLng([f.cur.lat, f.cur.lon]); }
  requestAnimationFrame(smooth);
})();

// ---------- secure transport (ПР6), reliability (ПР3), telemetry (ПР2)
let key = null, ctr = 0, seq = 0, ready, ws = null, reconnectTimer = null, reconnectDelay = 1000;
let connectedOnce = false, awaitingReconnectWelcome = false, connectionState = 'connecting', savedSessionId = null;
let profileSentThisConnection = false, restoringSavedSession = false;
let recv = new ReplayWindow(), gate = Promise.resolve();
try { savedSessionId = Number(sessionStorage.getItem('nomi.session')) || null; } catch {}
async function connect() {
  if (ws && ws.readyState < WebSocket.CLOSING) return;
  connectionState = 'connecting';
  const kp = await genKeys(), socket = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}`);
  ws = socket; gate = new Promise((resolve) => (ready = resolve));
  socket.binaryType = 'arraybuffer';
  socket.onopen = () => socket.send(encode(T.KEY_EXCHANGE, 0, kp.pub));
  socket.onclose = () => {
    if (ws !== socket) return;
    key = null; connectionState = 'offline'; awaitingReconnectWelcome = connectedOnce;
    if (lobby.session?.id) savedSessionId = lobby.session.id;
    try { if (savedSessionId) sessionStorage.setItem('nomi.session', String(savedSessionId)); } catch {}
    lobby.disconnect();
    for (const [id, message] of ticks) if (chan.pending.has(id)) message.status = '✕';
    chan.pending.clear(); ticks.clear(); pings.clear();
    renderAll(); toast('Соединение прервано. Nomi попробует подключиться снова.');
    clearTimeout(reconnectTimer);
    reconnectTimer = setTimeout(() => { reconnectTimer = null; connect().catch(scheduleReconnect); }, reconnectDelay);
    reconnectDelay = Math.min(15000, Math.round(reconnectDelay * 1.8));
  };
  socket.onmessage = async (e) => {
    if (ws !== socket) return;
    const buf = new Uint8Array(e.data), d = decode(buf); if (!d) return;
    if (d.type === T.KEY_EXCHANGE) {
      key = await derive(kp.k.privateKey, d.payload); ctr = 0; recv = new ReplayWindow(); profileSentThisConnection = false; connectionState = 'online'; reconnectDelay = 1000; ready(); renderDiag(); return;
    }
    await gate; if (ws !== socket || !key) return;
    const m = await open(key, buf, 2);
    if (m && recv.accept(m.counter)) onPacket(m);
  };
}
function scheduleReconnect() {
  if (connectionState === 'online' || reconnectTimer) return;
  reconnectTimer = setTimeout(() => { reconnectTimer = null; connect().catch(scheduleReconnect); }, reconnectDelay);
  reconnectDelay = Math.min(15000, Math.round(reconnectDelay * 1.8));
}
connect().catch(scheduleReconnect);
async function tx(inner) {
  const socket = ws;
  if (!key || socket?.readyState !== WebSocket.OPEN || Math.random() < LOSS) return;
  const out = await seal(key, 1, ctr++, inner);
  const transmit = () => { if (ws === socket && key && socket.readyState === WebSocket.OPEN) socket.send(out); };
  LAG ? setTimeout(transmit, LAG) : transmit();
}
const chan = new ReliableChannel(5), to = new AdaptiveTimeout(), pings = new Map(), ticks = new Map(), stat = { ping: 0, pong: 0 };
function send(type, payload = new Uint8Array(0), ack = 0) {
  seq = (seq + 1) & 0xffff; const inner = encode(type, seq, payload, ack);
  if (ack) chan.onSent(seq, inner, now());
  tx(inner); return seq;
}
setInterval(() => { if (!key) return; const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, BigInt(now())); pings.set(send(T.PING, b), now()); stat.ping++; }, 2000);
setInterval(() => {
  for (const p of chan.collect(now(), to.rtoMs() * 1000)) tx(p.raw);
  for (const s of chan.drainFailed()) { const m = ticks.get(s); if (m) { m.status = '✗'; renderDialog(); } toast('Сообщение не доставлено'); }
}, 100);

// ---------- movement: prediction + reconciliation (ПР4)
const pend = [], wait = new Map();
function moveTo(lat, lon) {
  if (!key) return; const t = performance.now(), p = encPos(me.id, lat, lon);
  if (CSP) { pend.push({ seq: send(T.POSITION, p), lat, lon, t }); setMe(lat, lon); }
  else wait.set(send(T.POSITION, p, 1), { lat, lon, t });
}
setInterval(() => { const t = performance.now() - 3000; while (pend.length && pend[0].t < t) pend.shift(); }, 1000);
function reconcile(c) {
  const i = pend.findIndex((x) => x.seq === c.seq);
  let base = { lat: c.lat, lon: c.lon }, pt = i >= 0 ? pend[i].t : performance.now();
  const rest = pend.splice(0).slice(i + 1);
  for (const x of rest) { if (validateMove(base, x, x.t - pt)) { base = x; pt = x.t; pend.push(x); } else break; }
  setMe(base.lat, base.lon); toast('Сервер исправил позицию');
}

// ---------- incoming packets
function onPacket(m) {
  switch (m.type) {
    case T.WELCOME: {
      const o = unjson(m.payload); if (!o) return;
      const reconnect = awaitingReconnectWelcome; awaitingReconnectWelcome = false; me.id = o.you;
      const previousRoster = roster; roster = o.roster || {};
      for (const id of Object.keys(previousRoster)) {
        if (!roster[id] || previousRoster[id].token !== roster[id].token) {
          dialogs.delete(Number(id));
          if (openPeer === Number(id)) { closeOv(); toast('Участник отключился; открытый диалог завершён.'); }
        }
      }
      for (const [id, f] of friends) {
        const hadOldIdentity = Boolean(previousRoster[id]);
        if (hadOldIdentity && (!roster[id] || previousRoster[id].token !== roster[id].token)) { f.marker.remove(); friends.delete(id); }
        else if (roster[id]) f.marker.setIcon(icon(prof(id)));
        else if (Object.keys(previousRoster).length) { f.marker.remove(); friends.delete(id); }
      }
      if (!profileSentThisConnection && (mine.name || mine.bio || mine.color !== COLORS[0])) send(T.PROFILE, json(mine), 1);
      profileSentThisConnection = true;
      connectedOnce = true;
      renderAll();
      if ((reconnect || savedSessionId) && cfg.sessions !== false) {
        ov('#lobby', true);
        if (savedSessionId) { restoringSavedSession = true; sessionReq('join', { sid: savedSessionId }); }
        else sessionReq('find');
      }
      break;
    }
    case T.POSITION: {
      const p = decPos(m.payload); if (!p || p.id === me.id) return;
      const f = friends.get(p.id);
      if (f) { f.lat = p.lat; f.lon = p.lon; }
      else {
        const marker = L.marker([p.lat, p.lon], { icon: icon(prof(p.id)) }).addTo(map); marker.on('click', () => openProfile(p.id));
        friends.set(p.id, { lat: p.lat, lon: p.lon, cur: { lat: p.lat, lon: p.lon }, marker }); renderFriends();
      }
      break;
    }
    case T.CLEAR_POSITION: {
      if (m.payload.length !== 1) return;
      const id = m.payload[0], friend = friends.get(id);
      if (friend) { friend.marker.remove(); friends.delete(id); renderFriends(); }
      break;
    }
    case T.CORRECTION: {
      const v = new DataView(m.payload.buffer, m.payload.byteOffset, m.payload.length), pos = decPos(m.payload.subarray(2));
      if (pos) reconcile({ seq: v.getUint16(0), lat: pos.lat, lon: pos.lon }); break;
    }
    case T.PONG: {
      const t0 = pings.get(m.seq); if (t0 === undefined) return;
      pings.delete(m.seq); stat.pong++; to.onSample((now() - t0) / 1000); break;
    }
    case T.ACK: {
      const a = (m.payload[0] << 8) | m.payload[1], p = chan.onAck(a);
      if (p && p.attempts === 1) to.onSample((now() - p.firstSentUs) / 1000);   // Karn
      const msg = ticks.get(a); if (msg) { msg.status = '✓'; renderDialog(); }
      const w = wait.get(a); if (w) { wait.delete(a); setMe(w.lat, w.lon); toast(`ввод → реакция: ${Math.round(performance.now() - w.t)} мс`); }
      break;
    }
    case T.SESSION: {
      const o = unjson(m.payload); if (!o) return;
      if (o.op === 'destroyed') {
        if (lobby.destroyed(o.sid)) {
          if (savedSessionId === o.sid) { savedSessionId = null; try { sessionStorage.removeItem('nomi.session'); } catch {} }
          resetWorld(); openLobby();
        }
        return;
      }
      if (!lobby.finish(o.rid, o)) return;
      clearTimeout(lobbyTimer);
      if (restoringSavedSession && o.op === 'error') {
        restoringSavedSession = false; savedSessionId = null;
        try { sessionStorage.removeItem('nomi.session'); } catch {}
        renderLobby(); sessionReq('find'); return;
      }
      if (o.op === 'joined') {
        restoringSavedSession = false;
        savedSessionId = o.session.id;
        try { sessionStorage.setItem('nomi.session', String(savedSessionId)); } catch {}
        if (me.lat !== null && me.lon !== null) moveTo(me.lat, me.lon);
        closeLobby(); toast(`Вы в сессии «${o.session.name}»`);
      }
      if (o.op === 'left') {
        restoringSavedSession = false;
        savedSessionId = null; try { sessionStorage.removeItem('nomi.session'); } catch {}
        resetWorld(); openLobby();
      }
      if (o.op === 'error' && o.code === 'not_found') { savedSessionId = null; try { sessionStorage.removeItem('nomi.session'); } catch {} }
      renderLobby(); renderDiag(); break;
    }
    case T.CHAT: {
      const o = unjson(m.payload); if (!o || typeof o.text !== 'string' && typeof o.video !== 'string') return;
      const d = dlg(o.from); d.msgs.push({ mid: o.mid, from: o.from, text: o.text, video: o.video, t: Date.now(), rx: {} });
      if (openPeer !== o.from) { d.unread++; toast(`${prof(o.from).name}: ${o.text || 'кружок'}`); }
      renderAll(); break;
    }
    case T.REACTION: {
      const o = unjson(m.payload); if (!o || !EMOJI.includes(o.e)) return;
      const msg = dlg(o.from).msgs.find((x) => x.mid === o.mid); if (msg) { msg.rx[o.e] = (msg.rx[o.e] || 0) + 1; renderDialog(); }
      break;
    }
  }
}

// ---------- sessions (ПР7): Idle -> Searching -> ResultsReady -> Joining -> InGame
const ERR = { not_found: 'Сессия исчезла, обновите список', full: 'Сессия заполнена', already: 'Вы уже в сессии', bad_request: 'Введите название сессии',
  not_owner: 'Завершить сессию может только её владелец', timeout: 'Сервер не ответил. Попробуйте ещё раз', destroyed: 'Сессия завершена сервером', connection_lost: 'Связь потеряна. Nomi попробует подключиться снова' };
function sessionReq(kind, body = {}) {
  const rid = lobby.begin(kind); if (!rid) return;
  if (!key) { lobby.finish(rid, { op: 'error', code: 'connection_lost' }); return renderLobby(); }
  clearTimeout(lobbyTimer); lobbyTimer = setTimeout(() => { if (lobby.timeout(rid)) renderLobby(); }, 8000);
  send(T.SESSION, json({ op: kind, rid, tag: cfg.tag, build: cfg.build, ...body }), 1); renderLobby();
}
function renderLobby() {
  const st = $('#lstatus'); if (!st) return;
  const busy = lobby.busy();
  st.textContent = { Idle: 'Выберите сессию или создайте свою', Searching: 'Поиск сессий…', Joining: 'Подключение…', InGame: 'Вы в сессии',
    ResultsReady: lobby.results.length ? `Найдено сессий: ${lobby.results.length}` : 'Сессий не найдено. Создайте свою', Error: ERR[lobby.error] || 'Ошибка' }[lobby.state];
  st.className = lobby.state === 'Error' ? 'err' : '';
  $('#lrefresh').disabled = busy || !key; $('#lcreate').disabled = busy || !key;
  $('#llist').replaceChildren(...lobby.results.map((s) => {
    const b = el('button', 'row'), t = el('div', 't'); t.append(el('b', '', s.name), el('small', '', `${s.mode} · ${s.count}/${s.max}`));
    b.append(t); b.disabled = busy || s.count >= s.max; b.onclick = () => sessionReq('join', { sid: s.id }); return b;
  }));
  $('#sesrow').textContent = lobby.session ? lobby.session.name : 'не выбрана';
  $('#leave').hidden = !lobby.session;
  $('#destroy').hidden = !lobby.session || lobby.session.owner !== me.id;
  $('#open-lobby').hidden = Boolean(lobby.session) || cfg.sessions === false;
  $('#prompt-session').hidden = Boolean(lobby.session) || cfg.sessions === false;
}
const openLobby = () => { closeOv(); ov('#lobby', true); sessionReq('find'); };
const closeLobby = () => ov('#lobby', false);
$('#open-lobby').onclick = openLobby;
$('#prompt-session').onclick = openLobby;
$('#lclose').onclick = closeLobby;
function resetWorld() {
  meetingData = null; cancelMeetingRequests();
  for (const f of friends.values()) f.marker.remove();
  friends.clear(); dialogs.clear(); roster = {}; closeOv(); spotMarker?.remove(); spotMarker = null; clearRoute(); $('#spotcard').hidden = true; renderAll();
}
$('#lrefresh').onclick = () => sessionReq('find');
$('#lcreate').onclick = () => sessionReq('create', { name: $('#lname').value });
$('#leave').onclick = () => sessionReq('leave');
$('#destroy').onclick = () => {
  if (lobby.session && confirm(`Завершить сессию «${lobby.session.name}» для всех участников? Они покинут общее пространство.`)) {
    sessionReq('destroy', { sid: lobby.session.id });
  }
};

// ---------- navigation
function go(v) {
  document.querySelectorAll('.view,#tabs button').forEach((x) => x.classList.remove('on'));
  $('#v-' + v).classList.add('on');
  document.querySelectorAll('#tabs button').forEach((button) => {
    const active = button.dataset.v === v;
    button.classList.toggle('on', active);
    if (active) button.setAttribute('aria-current', 'page'); else button.removeAttribute('aria-current');
  });
  if (v === 'map') { map.invalidateSize(); setTimeout(() => map.invalidateSize(), 50); }
  renderAll();
}
document.querySelectorAll('#tabs button').forEach((b) => (b.onclick = () => { closeOv(); go(b.dataset.v); }));
const overlayIds = ['#profile', '#dialog', '#lobby'], overlayFocus = new Map();
const ov = (id, on) => {
  const e = $(id);
  if (on) {
    overlayFocus.set(id, document.activeElement);
    for (const other of overlayIds) { const panel = $(other); panel.inert = other !== id; }
    $('main').inert = true; $('#tabs').inert = true; e.inert = false;
    e.classList.add('open'); e.setAttribute('aria-hidden', 'false');
    requestAnimationFrame(() => (e.querySelector('button:not([disabled]),input:not([disabled])') || e).focus({ preventScroll: true }));
    return;
  }
  e.classList.remove('open'); e.setAttribute('aria-hidden', 'true'); e.inert = true;
  const active = overlayIds.find((selector) => $(selector).classList.contains('open'));
  if (active) { $(active).inert = false; return; }
  $('main').inert = false; $('#tabs').inert = false;
  const target = overlayFocus.get(id); overlayFocus.delete(id);
  if (target?.isConnected && !target.inert) requestAnimationFrame(() => target.focus({ preventScroll: true }));
};
function closeOv() { openPeer = null; openPeerToken = null; ov('#profile', false); ov('#dialog', false); }
document.querySelectorAll('.back').forEach((b) => (b.onclick = closeOv));
document.addEventListener('keydown', (event) => {
  const active = overlayIds.find((selector) => $(selector).classList.contains('open'));
  if (!active) return;
  if (event.key === 'Escape') { event.preventDefault(); if (active === '#lobby') closeLobby(); else closeOv(); return; }
  if (event.key !== 'Tab') return;
  const panel = $(active), focusable = [...panel.querySelectorAll('button:not([disabled]):not([hidden]),input:not([disabled]):not([hidden]),summary,[href],[tabindex]:not([tabindex="-1"])')].filter((node) => !node.closest('[hidden]'));
  if (!focusable.length) { event.preventDefault(); panel.focus(); return; }
  const first = focusable[0], last = focusable.at(-1);
  if (event.shiftKey && (document.activeElement === first || !panel.contains(document.activeElement))) { event.preventDefault(); last.focus(); }
  else if (!event.shiftKey && (document.activeElement === last || !panel.contains(document.activeElement))) { event.preventDefault(); first.focus(); }
});

// ---------- friends list and friend profile page
function friendRow(id, onclick, sub, right) {
  const p = prof(id), b = el('button', 'row'), t = el('div', 't');
  t.append(el('b', '', p.name), el('small', '', sub)); b.append(avatar(p), t);
  if (right) b.append(right); b.onclick = onclick; return b;
}
function renderFriends() {
  const box = $('#flist'), s = $('#fsearch').value.trim().toLowerCase();
  const ids = Object.keys(roster).map(Number).filter((id) => id !== me.id && prof(id).name.toLowerCase().includes(s));
  if (!ids.length) return box.replaceChildren(el('div', 'empty', s ? 'Никого не найдено' : 'Пока никого нет онлайн'));
  box.replaceChildren(...ids.map((id) => {
    const f = friends.get(id), d = f && me.lat !== null ? fmtDist(dist(me, f)) : f ? 'на карте' : 'нет геопозиции';
    return friendRow(id, () => openProfile(id), prof(id).bio || 'Без статуса', el('span', 'r', d));
  }));
}
$('#fsearch').oninput = renderFriends;
function openProfile(id) {
  const p = prof(id), f = friends.get(id), body = $('#pbody'); body.className = 'body center';
  const d = f && me.lat !== null ? dist(me, f) : null;
  const actions = el('div', 'actions'), w = el('button', '', 'Написать'), r = el('button', 'alt', 'Маршрут'), mt = el('button', 'alt', 'Встреча');
  w.onclick = () => openDialog(id);
  r.onclick = () => (f && me.lat !== null ? (closeOv(), go('map'), route(me, f)) : toast('Нужны геопозиции обоих'));
  mt.onclick = () => (closeOv(), go('map'), meet([id]));
  actions.append(w, r, mt);
  body.replaceChildren(avatar(p, 'lg'), el('h2', '', p.name), el('p', '', p.bio || 'Без статуса'),
    el('p', '', d === null ? (f ? 'Ваша геопозиция неизвестна' : 'Геопозиция скрыта') : `${fmtDist(d)} · ${eta(d)}`), actions);
  ov('#profile', true);
}

// ---------- private dialogs (1:1)
const EMOJI = ['❤️', '👍', '😂'];
function renderChats() {
  const box = $('#clist'), list = [...dialogs].filter(([, d]) => d.msgs.length).sort((a, b) => b[1].msgs.at(-1).t - a[1].msgs.at(-1).t);
  let total = 0; list.forEach(([, d]) => (total += d.unread));
  $('#badge').hidden = !total; $('#badge').textContent = total;
  if (!list.length) return box.replaceChildren(el('div', 'empty', 'Диалогов пока нет. Откройте профиль друга и нажмите «Написать».'));
  box.replaceChildren(...list.map(([id, d]) => {
    const last = d.msgs.at(-1), right = el('div', 'r', new Date(last.t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }));
    if (d.unread) right.append(el('br'), el('span', 'badge', String(d.unread)));
    return friendRow(id, () => openDialog(id), (last.from === me.id ? 'Вы: ' : '') + (last.text || '🎥 Кружок'), right);
  }));
}
function openDialog(id) {
  openPeer = id; openPeerToken = prof(id).token || null; dlg(id).unread = 0; ov('#profile', false);
  $('#txt').disabled = !openPeerToken; $('#send-chat').disabled = !openPeerToken; $('#cam').disabled = !openPeerToken;
  $('#txt').placeholder = openPeerToken ? 'Сообщение' : 'Участник офлайн';
  const h = $('#dhead'), p = prof(id), f = friends.get(id); h.replaceChildren(avatar(p, 'sm'));
  const t = el('div'); t.append(el('b', '', p.name), el('small', '', f && me.lat !== null ? fmtDist(dist(me, f)) + ' от вас' : p.bio || ''));
  h.append(t); h.onclick = () => openProfile(id);
  ov('#dialog', true); renderDialog(); renderChats();
}
function renderDialog() {
  if (openPeer === null) return; const box = $('#dmsgs'), d = dlg(openPeer);
  if (!d.msgs.length) return box.replaceChildren(el('div', 'empty', 'Напишите первым'));
  box.replaceChildren(...d.msgs.map((m) => {
    const b = el('div', 'm' + (m.from === me.id ? ' me' : ''));
    if (typeof m.video === 'string' && m.video.startsWith('/media/')) {
      const v = el('video', 'circle'); v.src = m.video; v.loop = true; v.muted = true; v.playsInline = true; v.controls = true; b.append(v);
    }
    if (m.text) b.append(el('span', '', m.text));
    b.append(el('div', 'meta', new Date(m.t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) + (m.from === me.id ? ' ' + (m.status || '') : '')));
    const rx = el('div', 'rxs');
    for (const e of EMOJI) {
      if (m.open) { const bt = el('button', '', e + (m.rx[e] || '')); bt.onclick = (ev) => { ev.stopPropagation(); react(m, e); }; rx.append(bt); }
      else if (m.rx[e]) rx.append(el('span', '', e + m.rx[e]));
    }
    if (rx.childNodes.length) b.append(rx);
    const toggle = el('button', 'reaction-toggle', m.open ? 'Готово' : 'Реакция');
    toggle.type = 'button'; toggle.setAttribute('aria-expanded', String(Boolean(m.open)));
    toggle.setAttribute('aria-label', m.open ? 'Закрыть реакции' : 'Добавить реакцию');
    toggle.onclick = () => { m.open = !m.open; renderDialog(); };
    b.append(toggle); return b;
  }));
  box.scrollTop = box.scrollHeight;
}
function react(m, e) {
  if (!openPeerToken) { toast('Участник больше не подключён'); return; }
  m.rx[e] = (m.rx[e] || 0) + 1; m.open = false;
  send(T.REACTION, json({ to: openPeer, toToken: openPeerToken, mid: m.mid, e })); renderDialog();
}
function sendChat(peer, o) {
  const currentToken = prof(peer).token;
  const toToken = o.expectedToken || (peer === openPeer ? openPeerToken : currentToken);
  if (!toToken || toToken !== currentToken) { toast(o.expectedToken ? 'Видео не отправлено: собеседник отключился.' : 'Участник больше не подключён'); return false; }
  delete o.expectedToken;
  const s = send(T.CHAT, json({ to: peer, toToken, ...o }), 1), m = { mid: `${me.id}:${s}`, from: me.id, t: Date.now(), status: '…', rx: {}, ...o };
  dlg(peer).msgs.push(m); ticks.set(s, m); renderAll(); return true;
}
$('#f').onsubmit = (e) => { e.preventDefault(); const t = $('#txt').value.trim(); if (t && key && openPeer !== null && sendChat(openPeer, { text: t })) $('#txt').value = ''; };
$('#cam').onclick = async () => {
  const peer = openPeer, peerToken = openPeerToken; let st = null;
  if (peer === null || !peerToken) { toast('Откройте диалог с участником, чтобы записать видео.'); return; }
  try {
    st = await navigator.mediaDevices.getUserMedia({ video: { facingMode: 'user', width: 360, height: 360 }, audio: true });
    const pv = $('#prev'); pv.srcObject = st; pv.hidden = false; await pv.play();
    const rec = new MediaRecorder(st), ch = []; rec.ondataavailable = (e) => ch.push(e.data);
    rec.onstop = async () => {
      st.getTracks().forEach((t) => t.stop()); pv.hidden = true;
      pv.srcObject = null;
      try {
        if (prof(peer).token !== peerToken) { toast('Видео не отправлено: собеседник отключился.'); return; }
        const r = await fetch('/upload', { method: 'POST', body: new Blob(ch, { type: rec.mimeType }), headers: { 'content-type': rec.mimeType } });
        if (!r.ok) throw new Error(`upload failed: ${r.status}`);
        const result = await r.json();
        if (typeof result.url !== 'string' || !result.url.startsWith('/media/')) throw new Error('invalid upload response');
        sendChat(peer, { video: result.url, expectedToken: peerToken });
      } catch { toast('Не удалось отправить видео. Попробуйте ещё раз.'); }
    };
    rec.start(); toast('Запись 10 с, тап по кругу — стоп');
    pv.onclick = () => rec.state === 'recording' && rec.stop();
    setTimeout(() => rec.state === 'recording' && rec.stop(), 10000);
  } catch {
    st?.getTracks().forEach((t) => t.stop());
    const pv = $('#prev'); pv.srcObject = null; pv.hidden = true;
    toast('Не удалось запустить камеру или запись (нужен HTTPS или localhost)');
  }
};

// ---------- meeting spot and routes
let spotMarker, routeLine, routeToken = 0, routeAbort, routeTarget = null, selectedRouteMode = 'foot';
let meetingData = null, meetingRouteToken = 0, meetingRouteControllers = [], routeStatus = 'idle';
const mapSection = $('#v-map'), routeStack = document.createElement('div');
routeStack.id = 'route-stack'; routeStack.hidden = true; mapSection.append(routeStack);
function moveRoutePanelsToMap(bar, card) {
  const focused = document.activeElement;
  routeStack.hidden = true; mapSection.insertBefore(card, routeStack); mapSection.insertBefore(bar, card);
  for (const panel of [bar, card]) { panel.style.position = ''; panel.style.inset = ''; panel.style.width = ''; panel.style.maxHeight = ''; panel.style.overflow = ''; panel.style.flex = ''; }
  if ((bar.contains(focused) || card.contains(focused)) && focused.isConnected) focused.focus({ preventScroll: true });
}
function revealFocusInRouteStack(focused) {
  if (!focused || !focused.isConnected) return;
  focused.focus({ preventScroll: true });
  const stackRect = routeStack.getBoundingClientRect(), focusRect = focused.getBoundingClientRect();
  if (focusRect.top < stackRect.top) routeStack.scrollTop -= stackRect.top - focusRect.top;
  else if (focusRect.bottom > stackRect.bottom) routeStack.scrollTop += focusRect.bottom - stackRect.bottom;
}
function moveRoutePanelsToStack(bar, card) {
  const focused = document.activeElement;
  routeStack.append(bar, card); routeStack.hidden = false;
  for (const panel of [bar, card]) {
    panel.style.position = 'relative'; panel.style.inset = 'auto'; panel.style.width = 'auto';
    panel.style.maxHeight = 'none'; panel.style.overflow = 'visible'; panel.style.flex = 'none';
  }
  if (bar.contains(focused) || card.contains(focused)) revealFocusInRouteStack(focused);
}
const FOOT = 'https://routing.openstreetmap.de/routed-foot/route/v1/foot/'; // real pedestrian profile
const CAR = 'https://routing.openstreetmap.de/routed-car/route/v1/driving/';
const ROUTE_LABELS = { foot: 'пешком', car: 'на авто' };
const spotIcon = L.divIcon({ className: '', iconSize: [44, 56], iconAnchor: [22, 46], html: '<div class="spot"><i></i></div><div class="spot-l">Встреча</div>' });
const cancelMeetingRequests = () => { meetingRouteToken++; meetingRouteControllers.forEach((controller) => controller.abort()); meetingRouteControllers = []; };
function positionRoutebar() {
  const card = $('#spotcard'), bar = $('#routebar');
  if (card.hidden || bar.hidden) {
    if (bar.parentElement === routeStack) {
      moveRoutePanelsToMap(bar, card);
    }
    bar.style.top = ''; bar.style.bottom = ''; bar.style.maxHeight = ''; card.style.top = ''; card.style.maxHeight = '';
    return;
  }
  const containerHeight = $('#v-map').clientHeight, cardHeight = Math.min(card.scrollHeight, containerHeight * .38);
  const naturalBarHeight = bar.scrollHeight;
  const top = 52, bottomBase = 64 + 84 + 12;
  const fitsAboveCard = top + naturalBarHeight + 8 + cardHeight + bottomBase <= containerHeight;
  if (fitsAboveCard) {
    if (bar.parentElement === routeStack) {
      moveRoutePanelsToMap(bar, card);
    }
    bar.style.top = 'auto'; bar.style.maxHeight = ''; bar.style.overflowY = '';
    card.style.top = ''; card.style.bottom = '';
    bar.style.bottom = `calc(var(--bar) + env(safe-area-inset-bottom) + ${Math.ceil(cardHeight + 92)}px)`;
    card.style.maxHeight = '';
  } else {
    if (bar.parentElement !== routeStack) moveRoutePanelsToStack(bar, card);
    bar.style.overflowY = '';
    routeStack.scrollTop = Math.min(routeStack.scrollTop, routeStack.scrollHeight);
  }
}
const overlayObserver = new ResizeObserver(positionRoutebar);
overlayObserver.observe($('#spotcard')); overlayObserver.observe($('#routebar')); overlayObserver.observe(mapSection);
const clearRoute = (forgetTarget = true) => {
  routeToken++; routeAbort?.abort(); routeAbort = null;
  routeLine?.remove(); routeLine = null;
  if (forgetTarget) routeTarget = null;
  routeStatus = 'idle';
  $('#routebar').hidden = !routeTarget;
  $('#route-summary').textContent = ''; $('#route-credit').textContent = '';
  positionRoutebar();
};
const fit = (ll, card) => { map.invalidateSize(); map.fitBounds(L.latLngBounds(ll), { paddingTopLeft: [30, 60], paddingBottomRight: [70, card ? 190 : 90], maxZoom: 17 }); };
function validGeometry(geometry) {
  const lines = geometry?.type === 'LineString' ? [geometry.coordinates]
    : geometry?.type === 'MultiLineString' ? geometry.coordinates : null;
  return Array.isArray(lines) && lines.length > 0 && lines.every((line) => Array.isArray(line) && line.length >= 2 &&
    line.every((p) => Array.isArray(p) && Number.isFinite(p[0]) && Number.isFinite(p[1]) && Math.abs(p[0]) <= 180 && Math.abs(p[1]) <= 90));
}
function geoDistance(a, b) {
  const rad = (n) => n * Math.PI / 180, dLat = rad(b[1] - a[1]), dLon = rad(b[0] - a[0]);
  const x = Math.sin(dLat / 2) ** 2 + Math.cos(rad(a[1])) * Math.cos(rad(b[1])) * Math.sin(dLon / 2) ** 2;
  return 6371000 * 2 * Math.atan2(Math.sqrt(x), Math.sqrt(1 - x));
}
function updateModeButtons() {
  document.querySelectorAll('#route-modes [data-mode]').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.mode === selectedRouteMode)));
  document.querySelectorAll('#meeting-modes [data-mode]').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.mode === selectedRouteMode)));
}
function selectRouteMode(mode) {
  const changed = selectedRouteMode !== mode;
  selectedRouteMode = mode; updateModeButtons();
  if (routeTarget && (changed || routeStatus === 'error')) {
    const ownRoute = route(routeTarget.a, routeTarget.b, routeTarget.fitView);
    if (meetingData) renderMeetingRoutes(meetingData.card, meetingData.pts, meetingData.point, mode, ownRoute);
  } else if (meetingData && me.lat !== null && !routeTarget) {
    const ownRoute = route(me, meetingData.point, false, mode);
    if (changed) renderMeetingRoutes(meetingData.card, meetingData.pts, meetingData.point, mode, ownRoute);
    else updateMeetingSelfRoute(meetingData.card, ownRoute);
  } else if (meetingData && changed) renderMeetingRoutes(meetingData.card, meetingData.pts, meetingData.point, mode);
}
document.querySelectorAll('#route-modes [data-mode]').forEach((b) => b.addEventListener('click', () => selectRouteMode(b.dataset.mode)));
$('#route-clear').addEventListener('click', () => clearRoute());
async function requestRoute(a, b, mode, signal) {
  const base = mode === 'car' ? CAR : FOOT;
  const response = await fetch(`${base}${a.lon},${a.lat};${b.lon},${b.lat}?overview=full&geometries=geojson`, { signal });
  if (!response.ok) throw new Error('Сервис маршрутов временно недоступен');
  const data = await response.json(), route = data.routes?.[0];
  if (data.code !== 'Ok' || !route || !validGeometry(route.geometry)) throw new Error('Маршрут не найден');
  return { geometry: route.geometry, distance: route.distance, duration: route.duration, legs: [] };
}
async function route(a, b, fitView = true, mode = selectedRouteMode) { // a -> b, each {lat, lon}
  clearRoute(); routeTarget = { a: { lat: a.lat, lon: a.lon }, b: { lat: b.lat, lon: b.lon }, fitView };
  if (fitView) { meetingData = null; cancelMeetingRequests(); $('#spotcard').hidden = true; spotMarker?.remove(); spotMarker = null; }
  $('#routebar').hidden = false; $('#route-summary').textContent = 'Ищем маршрут…';
  routeStatus = 'pending';
  $('#route-credit').textContent = 'Уличная сеть: OpenStreetMap';
  positionRoutebar();
  const tok = routeToken, ctl = new AbortController(), tm = setTimeout(() => ctl.abort(), 15000);
  routeAbort = ctl;
  let line, bounds, result;
  try {
    result = await requestRoute(a, b, mode, ctl.signal);
    if (tok !== routeToken) return null;
    const stroke = { lineCap: 'round', lineJoin: 'round', bubblingMouseEvents: false };
    line = L.featureGroup([
      L.geoJSON(result.geometry, { style: { ...stroke, color: '#fff', weight: 11, opacity: 0.96 } }),
      L.geoJSON(result.geometry, { style: { ...stroke, color: '#e6397a', weight: 6, opacity: 1 } })
    ]);
    bounds = line.getBounds();
    if (!bounds.isValid()) throw new Error('Route geometry has invalid bounds');
    const elapsed = Math.max(1, Math.round(result.duration / 60));
    const lines = result.geometry.type === 'LineString' ? [result.geometry.coordinates] : result.geometry.coordinates;
    const km = result.distance || lines.reduce((total, coordinates) => total + coordinates.slice(1).reduce((sum, p, i) => sum + geoDistance(coordinates[i], p), 0), 0);
    $('#route-summary').textContent = `${ROUTE_LABELS[mode]} · ${fmtDist(km)} · около ${elapsed} мин`;
  } catch (error) {
    if (tok !== routeToken) return null;
    routeStatus = 'error';
    $('#route-summary').textContent = error.name === 'AbortError' ? 'Сервис маршрутов не ответил вовремя' : error.message || 'Не удалось построить маршрут';
    return null;
  } finally {
    clearTimeout(tm); if (routeAbort === ctl) routeAbort = null;
  }
  if (tok !== routeToken) return null;
  routeLine = line.addTo(map);
  routeStatus = 'success';
  if (fitView) {
    map.invalidateSize();
    map.fitBounds(bounds, { paddingTopLeft: [30, 60], paddingBottomRight: [70, 90], maxZoom: 17 });
  }
  return result;
}
async function renderMeetingRoutes(card, pts, target, mode, ownRoute = null) {
  if (ownRoute && meetingData?.card === card) meetingData.selfRoutePromise = ownRoute;
  meetingRouteControllers.forEach((controller) => controller.abort()); meetingRouteControllers = [];
  const token = ++meetingRouteToken, list = card.querySelector('#meeting-route-list');
  if (!list) return;
  list.replaceChildren(el('div', 'row', 'Считаем маршруты…'));
  const results = await Promise.all(pts.map(async (point) => {
    if (point.isSelf) return ownRoute ? ownRoute.catch(() => null) : null;
    const controller = new AbortController(), timeout = setTimeout(() => controller.abort(), 15000);
    meetingRouteControllers.push(controller);
    try { return await requestRoute(point, target, mode, controller.signal); }
    catch { return null; }
    finally { clearTimeout(timeout); }
  }));
  if (token !== meetingRouteToken || meetingData?.card !== card || card.hidden) return;
  let ownResult = null, ownPromise;
  do {
    ownPromise = meetingData.selfRoutePromise;
    if (ownPromise) ownResult = await ownPromise.catch(() => null);
    if (token !== meetingRouteToken || meetingData?.card !== card || card.hidden) return;
  } while (ownPromise !== meetingData.selfRoutePromise);
  pts.forEach((point, index) => { if (point.isSelf) results[index] = ownResult; });
  meetingRouteControllers = [];
  list.replaceChildren(...pts.map((point, index) => {
    const row = el('div', 'row'), result = results[index];
    if (point.isSelf) row.dataset.selfRoute = 'true';
    row.append(el('span', '', point.name), el('span', 'r', result
      ? `${fmtDist(result.distance)} · около ${Math.max(1, Math.round(result.duration / 60))} мин`
      : 'Маршрут недоступен'));
    return row;
  }));
}
async function updateMeetingSelfRoute(card, routePromise) {
  const meeting = meetingData;
  if (!meeting || meeting.card !== card || card.hidden || !routePromise) return;
  meeting.selfRoutePromise = routePromise;
  const result = await routePromise?.catch(() => null);
  if (meetingData !== meeting || meeting.selfRoutePromise !== routePromise || card.hidden) return;
  const value = card.querySelector('[data-self-route] .r');
  if (value) value.textContent = result
    ? `${fmtDist(result.distance)} · около ${Math.max(1, Math.round(result.duration / 60))} мин`
    : 'Маршрут недоступен';
}
async function meet(ids) {
  const sel = ids ? ids.map((id) => [id, friends.get(id)]) : [...friends], card = $('#spotcard');
  const pts = [...(me.lat !== null ? [{ name: 'Я', lat: me.lat, lon: me.lon, isSelf: true }] : []), ...sel.filter(([, f]) => f).map(([id, f]) => ({ name: prof(id).name, lat: f.lat, lon: f.lon, isSelf: false }))];
  if (pts.length < 2) return toast('Нужны геопозиции минимум двух участников');
  cancelMeetingRequests();
  const r = meetingPoint(pts), c = { lat: r.point.lat, lon: r.point.lon };
  clearRoute(); spotMarker?.remove(); meetingData = { pts, point: c, card };
  spotMarker = L.marker([c.lat, c.lon], { icon: spotIcon, zIndexOffset: 1000, title: 'Место встречи' }).addTo(map);
  const x = el('button', 'x', '×'); x.setAttribute('aria-label', 'Закрыть');
  x.onclick = () => { card.hidden = true; meetingData = null; cancelMeetingRequests(); spotMarker?.remove(); spotMarker = null; clearRoute(); };
  const modes = el('div'); modes.id = 'meeting-modes'; modes.setAttribute('role', 'group'); modes.setAttribute('aria-label', 'Способ передвижения до места встречи');
  for (const [mode, label] of [['foot', 'Пешком'], ['car', 'Авто']]) {
    const button = el('button', '', label); button.type = 'button'; button.dataset.mode = mode;
    button.setAttribute('aria-pressed', String(mode === selectedRouteMode)); button.onclick = () => selectRouteMode(mode); modes.append(button);
  }
  const list = el('div'); list.id = 'meeting-route-list';
  list.setAttribute('role', 'status'); list.setAttribute('aria-live', 'polite');
  card.replaceChildren(x, el('h2', '', 'Место встречи'), modes, list,
    el('small', '', `Точка встречи рассчитана по расположению участников · ${fmtDist(r.total)} суммарно по прямой`));
  card.hidden = false;
  updateModeButtons();
  fit([...pts.map((p) => [p.lat, p.lon]), [c.lat, c.lon]], true);
  const ownRoute = me.lat !== null ? route(me, c, false, selectedRouteMode) : null;
  renderMeetingRoutes(card, pts, c, selectedRouteMode, ownRoute);
}
$('#meet').onclick = () => meet(null);

// ---------- own profile and diagnostics
function renderMe() {
  $('#mav-wrap').replaceChildren(avatar(mine, 'lg'));
  if (document.activeElement !== $('#pname')) $('#pname').value = mine.name || prof(me.id).name || '';
  if (document.activeElement !== $('#pbio')) $('#pbio').value = mine.bio;
  $('#profile-clear-location').hidden = me.lat === null;
  $('#sw').replaceChildren(...COLORS.map((c) => { const b = el('button', c === mine.color ? 'on' : ''); b.style.background = c; b.setAttribute('aria-label', 'Цвет ' + c); b.onclick = () => saveProfile({ color: c }); return b; }));
}
let saveTimer;
function saveProfile(patch) {
  Object.assign(mine, patch); store.set(mine); renderMe();
  me.marker?.setIcon(icon({ ...mine, name: 'Я' }));
  clearTimeout(saveTimer); saveTimer = setTimeout(() => send(T.PROFILE, json(mine), 1), 500);
}
$('#pname').oninput = (e) => saveProfile({ name: e.target.value });
$('#pbio').oninput = (e) => saveProfile({ bio: e.target.value });
function renderDiag() {
  const rows = [['SRTT', to.init ? to.srtt.toFixed(0) + ' мс' : '–'], ['RTO', to.rtoMs().toFixed(0) + ' мс'],
    ['Потери PING', stat.ping > 1 ? Math.max(0, Math.round((1 - stat.pong / (stat.ping - 1)) * 100)) + '%' : '–'],
    ['Ждут ACK', String(chan.pending.size)], ['Эмуляция', `loss ${LOSS * 100}%, lag ${LAG} мс, CSP ${CSP ? 'вкл' : 'выкл'}`]];
  $('#diag').replaceChildren(...rows.map(([a, b]) => { const d = el('div'); d.append(el('span', '', a), el('span', '', b)); return d; }));
  const pill = $('#pill'), connected = connectionState === 'online' && key;
  pill.className = !connected ? 'bad' : to.init && to.rtoMs() > 1000 ? 'bad' : 'ok';
  pill.querySelector('span').textContent = !connected ? (connectionState === 'offline' ? 'Нет связи · повторное подключение' : 'Подключение…') : (lobby.session ? lobby.session.name + ' · ' : '') + (to.init ? `${to.srtt.toFixed(0)} мс` : 'В сети');
  const retry = $('#retry-connection'); retry.hidden = Boolean(connected); retry.disabled = connectionState === 'connecting';
}
$('#pill').onclick = () => go('me');
$('#tp').onclick = () => (me.lat === null ? toast('Сначала отметьте позицию на карте') : moveTo(me.lat + 5, me.lon));
$('#retry-connection').onclick = () => {
  const previous = ws; ws = null; key = null; connectionState = 'connecting'; awaitingReconnectWelcome = connectedOnce;
  if (lobby.session?.id) savedSessionId = lobby.session.id;
  lobby.disconnect(); clearTimeout(reconnectTimer); reconnectTimer = null;
  previous?.close(); renderDiag(); connect().catch(scheduleReconnect);
};
setInterval(renderDiag, 1000);

// ---------- map controls
let watch = null;
function setGpsButton(active) {
  const button = $('#gps'); button.classList.toggle('on', active);
  button.setAttribute('aria-label', active ? 'Остановить передачу геопозиции' : 'Включить геолокацию');
  button.title = active ? 'Остановить передачу геопозиции' : 'Включить геолокацию';
}
function clearLocation() {
  if (watch !== null) navigator.geolocation?.clearWatch(watch);
  watch = null; setGpsButton(false);
  if (key) send(T.CLEAR_POSITION, new Uint8Array(0), 1);
  me.marker?.remove(); me.marker = null; me.lat = null; me.lon = null; $('#location-prompt').hidden = false; $('#clear-location').hidden = true;
  $('#profile-clear-location').hidden = true;
  clearRoute(); meetingData = null; cancelMeetingRequests(); spotMarker?.remove(); spotMarker = null; $('#spotcard').hidden = true;
  toast('Геопозиция удалена у участников сессии');
}
function startGps() {
  if (watch !== null) {
    navigator.geolocation.clearWatch(watch); watch = null; setGpsButton(false);
    toast('Автообновление остановлено. Последняя точка остаётся видна участникам сессии.'); return;
  }
  if (!navigator.geolocation) { watch = null; setGpsButton(false); toast('Браузер не поддерживает геолокацию. Выберите точку на карте.'); return; }
  try {
    watch = navigator.geolocation.watchPosition((position) => moveTo(position.coords.latitude, position.coords.longitude), (error) => {
      if (watch !== null) navigator.geolocation.clearWatch(watch);
      watch = null; setGpsButton(false);
      const message = error.code === 1 ? 'Разрешите геолокацию в настройках браузера или выберите точку на карте.' : 'Не удалось определить место. Попробуйте выбрать его на карте.';
      toast(message);
    }, { enableHighAccuracy: true, maximumAge: 5000, timeout: 15000 });
  } catch {
    watch = null; setGpsButton(false);
    toast('Геолокация доступна по HTTPS или на localhost. Выберите точку на карте.');
    return;
  }
  setGpsButton(true);
}
$('#gps').onclick = startGps;
$('#prompt-gps').onclick = startGps;
$('#clear-location').onclick = clearLocation;
$('#profile-clear-location').onclick = clearLocation;
map.on('click', (e) => moveTo(e.latlng.lat, e.latlng.lng));
function renderAll() { renderFriends(); renderChats(); renderDialog(); renderMe(); renderDiag(); renderLobby(); }
renderAll();
