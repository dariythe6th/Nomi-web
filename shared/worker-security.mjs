export class IpRateLimiter {
  constructor(limit, windowMs, maxEntries = 4096) {
    this.limit = limit;
    this.windowMs = windowMs;
    this.maxEntries = Math.max(1, maxEntries);
    this.windows = new Map();
  }

  allow(key, now = Date.now()) {
    let window = this.windows.get(key);
    if (!window || now >= window.endsAt) {
      if (!window && this.windows.size >= this.maxEntries) {
        for (const [client, entry] of this.windows) if (now >= entry.endsAt) this.windows.delete(client);
        if (this.windows.size >= this.maxEntries) this.windows.delete(this.windows.keys().next().value);
      }
      window = { count: 0, endsAt: now + this.windowMs };
      this.windows.set(key, window);
    }
    window.count++;
    return window.count <= this.limit;
  }
}

export async function readBodyLimited(request, maxBytes) {
  if (!request.body) return new Uint8Array();
  const reader = request.body.getReader();
  const chunks = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => {});
      return null;
    }
    chunks.push(value);
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

export async function websocketDataBytes(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (typeof Blob !== 'undefined' && data instanceof Blob) return new Uint8Array(await data.arrayBuffer());
  return null;
}
