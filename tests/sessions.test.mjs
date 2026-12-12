import test from 'node:test';
import assert from 'node:assert/strict';
import { SessionRegistry } from '../server/sessions.mjs';
import { Lobby } from '../shared/lobby.mjs';

test('registry filters compatible sessions and tracks capacity', () => {
  const registry = new SessionRegistry();
  const owned = registry.create({ name: 'Команда', owner: 10, max: 2, tag: 'Nomi', build: 'pr7' });
  registry.create({ name: 'Другая сборка', owner: 20, tag: 'Nomi', build: 'old' });
  assert.equal(registry.create({ name: '   ', owner: 30 }), null);
  assert.equal(registry.list({ tag: 'Nomi', build: 'pr7' }).length, 1);
  assert.equal(registry.info(owned.id).owner, 10);
  assert.deepEqual(registry.join(owned.id, 10), { ok: true });
  assert.deepEqual(registry.join(owned.id, 11), { ok: true });
  assert.equal(registry.join(owned.id, 12).error, 'full');
  assert.equal(registry.join(999, 12).error, 'not_found');
  assert.equal(registry.join(owned.id, 10).error, 'already');
});

test('only the owner can explicitly destroy a session and all memberships are cleared', () => {
  const registry = new SessionRegistry();
  const session = registry.create({ name: 'Закрытая', owner: 1 });
  registry.join(session.id, 1);
  registry.join(session.id, 2);

  assert.equal(registry.destroy(session.id, 2), null);
  assert.deepEqual(registry.destroy(session.id, 1), { id: session.id, members: [1, 2] });
  assert.equal(registry.info(session.id), undefined);
  assert.equal(registry.of(1), null);
  assert.equal(registry.of(2), null);
});

test('owner transfer and last-member leave clean up temporary sessions', () => {
  const registry = new SessionRegistry();
  const session = registry.create({ name: 'Временная', owner: 1 });
  registry.join(session.id, 1);
  registry.join(session.id, 2);
  assert.equal(registry.leave(1).destroyed, false);
  assert.equal(registry.info(session.id).owner, 2);
  assert.deepEqual(registry.leave(2), { id: session.id, destroyed: true });
  assert.equal(registry.info(session.id), undefined);
});

test('permanent server session cannot be destroyed by a client', () => {
  const registry = new SessionRegistry();
  const session = registry.create({ name: 'Центр Москвы', owner: null, permanent: true });
  registry.join(session.id, 1);
  assert.equal(registry.destroy(session.id, 1), null);
  assert.ok(registry.info(session.id));
  assert.deepEqual(registry.destroyAll(), [session.id]);
});

test('lobby ignores repeated requests and late replies after timeout', () => {
  const lobby = new Lobby({ tag: 'Nomi', build: 'pr7' });
  const find = lobby.begin('find');
  assert.equal(lobby.begin('find'), 0);
  assert.equal(lobby.finish(find, { op: 'list', sessions: [
    { id: 1, tag: 'Nomi', build: 'pr7' }, { id: 2, tag: 'other', build: 'pr7' },
  ] }), true);
  assert.equal(lobby.results.length, 1);
  const join = lobby.begin('join');
  assert.equal(lobby.timeout(join), true);
  assert.equal(lobby.finish(join, { op: 'joined', session: { id: 1 } }), false);
  assert.equal(lobby.state, 'Error');
});

test('session owner can destroy an active lobby and return to search', () => {
  const lobby = new Lobby({ tag: 'Nomi', build: 'pr7' });
  const create = lobby.begin('create');
  assert.equal(lobby.finish(create, { op: 'joined', session: { id: 8, owner: 3 } }), true);
  const destroy = lobby.begin('destroy');
  assert.ok(destroy > create);
  assert.equal(lobby.state, 'Joining');
  assert.equal(lobby.finish(destroy, { op: 'left' }), true);
  assert.equal(lobby.state, 'Idle');
  assert.equal(lobby.session, null);
});

test('disconnect clears stale membership and permits a fresh session search', () => {
  const lobby = new Lobby({ tag: 'Nomi', build: 'pr7' });
  const join = lobby.begin('join');
  lobby.finish(join, { op: 'joined', session: { id: 8, owner: 3 } });
  lobby.disconnect();
  assert.equal(lobby.session, null);
  assert.equal(lobby.state, 'Error');
  assert.ok(lobby.begin('find'));
});
