export const MAX_UPLOAD_BYTES = 8_000_000;
export const MAX_STORED_MEDIA_BYTES = 64_000_000;
export const MEDIA_TTL_MS = 60 * 60 * 1000;
export const MAX_STORED_MEDIA_PER_IP_BYTES = 16_000_000;

export function createMediaToken(cryptoProvider = globalThis.crypto) {
  const bytes = new Uint8Array(24);
  cryptoProvider.getRandomValues(bytes);
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

export function videoMimeType(value) {
  const type = String(value || '').trim();
  if (/^video\/webm(?:\s*;|$)/i.test(type)) return 'video/webm';
  if (/^video\/mp4(?:\s*;|$)/i.test(type)) return 'video/mp4';
  return null;
}

export function purgeExpiredMedia(media, now = Date.now()) {
  for (const [id, item] of media) {
    if (now - item.createdAt >= MEDIA_TTL_MS) media.delete(id);
  }
}

export function storedMediaBytes(media) {
  let total = 0;
  for (const item of media.values()) total += item.size;
  return total;
}

export function storedMediaBytesByOwner(media, owner) {
  let total = 0;
  for (const item of media.values()) if (item.owner === owner) total += item.size;
  return total;
}
