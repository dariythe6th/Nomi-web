import test from 'node:test';
import assert from 'node:assert/strict';
import { IpRateLimiter, readBodyLimited, websocketDataBytes } from '../shared/worker-security.mjs';

test('per-IP upload limit blocks excess requests and resets its fixed window', () => {
  const limiter = new IpRateLimiter(2, 60_000);
  assert.equal(limiter.allow('client-a', 0), true);
  assert.equal(limiter.allow('client-a', 1), true);
  assert.equal(limiter.allow('client-a', 2), false);
  assert.equal(limiter.allow('client-b', 2), true);
  assert.equal(limiter.allow('client-a', 60_000), true);
});

test('per-IP limiter bounds remembered client windows under high key churn', () => {
  const limiter = new IpRateLimiter(2, 60_000, 3);
  for (let i = 0; i < 10; i++) limiter.allow(`client-${i}`, 0);
  assert.equal(limiter.windows.size, 3);
  assert.equal(limiter.allow('client-new', 0), true);
  assert.equal(limiter.windows.size, 3);
});

test('limited body reader accepts in-budget uploads and rejects oversized streams', async () => {
  const valid = await readBodyLimited(new Request('https://nomi.test/upload', {
    method: 'POST', body: new Uint8Array([1, 2, 3]),
  }), 3);
  assert.deepEqual([...valid], [1, 2, 3]);

  const oversized = await readBodyLimited(new Request('https://nomi.test/upload', {
    method: 'POST', body: new Uint8Array([1, 2, 3, 4]),
  }), 3);
  assert.equal(oversized, null);
});

test('WebSocket binary message formats normalize to bytes', async () => {
  const bytes = new Uint8Array([10, 20, 30]);
  assert.deepEqual([...await websocketDataBytes(bytes)], [10, 20, 30]);
  assert.deepEqual([...await websocketDataBytes(new Blob([bytes]))], [10, 20, 30]);
  assert.equal(await websocketDataBytes('text frame'), null);
});
