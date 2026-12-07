// Session registry (analogue of Steam session create/find/join/destroy). Pure logic, no sockets.
export class SessionRegistry {
  constructor() { this.map = new Map(); this.byUser = new Map(); this.next = 1; }
  create({ name, mode = 'открытая', max = 8, tag, build, permanent = false, owner = null }) {
    name = String(name ?? '').trim().slice(0, 30);
    if (!name) return null;
    max = Math.min(20, Math.max(2, Math.trunc(+max) || 8));
    const s = { id: this.next++, name, mode: String(mode).slice(0, 20), max, tag, build, permanent, owner, members: new Set() };
    this.map.set(s.id, s); return s;
  }
  info(id) { const s = this.map.get(id); return s && { id: s.id, name: s.name, mode: s.mode, max: s.max, count: s.members.size, tag: s.tag, build: s.build, owner: s.owner }; }
  list({ tag, build } = {}) {
    return [...this.map.values()].filter((s) => (!tag || s.tag === tag) && (!build || s.build === build)).map((s) => this.info(s.id));
  }
  join(id, user) {
    const s = this.map.get(id);
    if (!s) return { ok: false, error: 'not_found' };
    if (this.byUser.has(user)) return { ok: false, error: 'already' };
    if (s.members.size >= s.max) return { ok: false, error: 'full' };
    s.members.add(user); this.byUser.set(user, id);
    if (s.owner === null && !s.permanent) s.owner = user;
    return { ok: true };
  }
  of(user) { return this.byUser.get(user) ?? null; }
  leave(user) {
    const id = this.byUser.get(user); if (id === undefined) return null;
    this.byUser.delete(user);
    const s = this.map.get(id); s.members.delete(user);
    if (s.owner === user) s.owner = s.members.values().next().value ?? null;
    const destroyed = !s.permanent && s.members.size === 0;
    if (destroyed) this.map.delete(id);
    return { id, destroyed };
  }
  destroy(id, user) {
    const s = this.map.get(id);
    if (!s || s.permanent || s.owner !== user) return null;
    const members = [...s.members];
    this.map.delete(id);
    for (const member of members) this.byUser.delete(member);
    return { id, members };
  }
  destroyAll() { const ids = [...this.map.keys()]; this.map.clear(); this.byUser.clear(); return ids; }
}
