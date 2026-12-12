import test from 'node:test';
import assert from 'node:assert/strict';
import { allocateClientId } from '../shared/id-pool.mjs';
import { createMediaToken, MEDIA_TTL_MS, purgeExpiredMedia, storedMediaBytesByOwner, videoMimeType } from '../shared/media.mjs';

test('client IDs wrap and reuse disconnected slots without colliding', () => {
  assert.deepEqual(allocateClientId(new Set([1, 2, 3]), 3), { id: 4, next: 5 });
  assert.deepEqual(allocateClientId(new Set([1, 2, 3]), 3, 3), { id: null, next: 3 });
  assert.deepEqual(allocateClientId(new Set([2, 3]), 3, 3), { id: 1, next: 2 });
});

test('media capability IDs are unpredictable opaque 192-bit hex strings', () => {
  const first = createMediaToken();
  const second = createMediaToken();
  assert.match(first, /^[0-9a-f]{48}$/);
  assert.notEqual(first, second);
});

test('media storage normalizes safe video MIME types and expires old uploads', () => {
  assert.equal(videoMimeType('video/webm;codecs=vp8,opus'), 'video/webm');
  assert.equal(videoMimeType('text/html'), null);
  const media = new Map([
    ['new', { size: 12, owner: 'a', createdAt: 100 }],
    ['old', { size: 30, owner: 'a', createdAt: 100 - MEDIA_TTL_MS }],
  ]);
  assert.equal(storedMediaBytesByOwner(media, 'a'), 42);
  purgeExpiredMedia(media, 100);
  assert.deepEqual([...media.keys()], ['new']);
  assert.equal(storedMediaBytesByOwner(media, 'a'), 12);
});
