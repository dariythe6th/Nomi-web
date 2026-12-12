import assert from 'node:assert/strict';
import WebSocket from 'ws';
import { T, encode, decode } from '../shared/protocol.mjs';
import { genKeys, derive, seal, open } from '../shared/crypto.mjs';

const origin = process.env.NOMI_ORIGIN || 'http://127.0.0.1:3000';
const before = await (await fetch(`${origin}/stats`)).json();
const ws = new WebSocket(origin.replace(/^http/, 'ws'));
const incoming = [];
ws.on('message', (raw) => incoming.push(new Uint8Array(raw)));

async function waitFor(predicate, label) {
  const end = Date.now() + 5000;
  while (Date.now() < end) {
    for (let i = 0; i < incoming.length; i++) {
      if (await predicate(incoming[i])) return incoming.splice(i, 1)[0];
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`${label} timeout`);
}

try {
  await new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });

  const pair = await genKeys();
  ws.send(encode(T.KEY_EXCHANGE, 0, pair.pub));
  const keyPacket = decode(await waitFor((raw) => decode(raw)?.type === T.KEY_EXCHANGE, 'KEY_EXCHANGE'));
  const peerPublicKey = keyPacket.payload;

  const key = await derive(pair.k.privateKey, peerPublicKey);
  ws.send(await seal(key, 1, 0, encode(T.PING, 1, new Uint8Array(8))));
  const pongRaw = await waitFor(async (raw) => {
    const packet = decode(raw);
    return packet?.type === T.ENCRYPTED && (await open(key, raw, 2))?.type === T.PONG;
  }, 'encrypted PONG');
  assert.equal((await open(key, pongRaw, 2)).type, T.PONG, 'server must process a valid encrypted packet');

  const tampered = await seal(key, 1, 1, encode(T.PING, 2, new Uint8Array(8)));
  tampered[20] ^= 1;
  ws.send(tampered);
  await new Promise((resolve) => setTimeout(resolve, 250));
} finally {
  ws.close();
}

const after = await (await fetch(`${origin}/stats`)).json();
assert.equal(after.authFail, before.authFail + 1, 'server must reject the modified GCM ciphertext');
console.log(JSON.stringify({
  result: 'PASS',
  authFailBefore: before.authFail,
  authFailAfter: after.authFail,
  rejectedTamperedPackets: after.authFail - before.authFail,
  validEncryptedPing: 'PONG received',
}, null, 2));
