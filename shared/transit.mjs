const json = (status, body) => ({ status, body });

async function responseTextLimited(response, limit) {
  if (!response.body) return '';
  const reader = response.body.getReader(), chunks = []; let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) { await reader.cancel(); throw new Error('Router response too large'); }
    chunks.push(value);
  }
  const bytes = new Uint8Array(size); let offset = 0;
  for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
  return new TextDecoder().decode(bytes);
}

function parseCoordinates(url) {
  const raw = ['fromLat', 'fromLon', 'toLat', 'toLon'].map((name) => url.searchParams.get(name));
  if (raw.some((value) => value === null || !value.trim())) return null;
  const [fromLat, fromLon, toLat, toLon] = raw.map(Number);
  if (![fromLat, fromLon, toLat, toLon].every(Number.isFinite) ||
      Math.abs(fromLat) > 90 || Math.abs(toLat) > 90 || Math.abs(fromLon) > 180 || Math.abs(toLon) > 180) return null;
  return { from: { lat: fromLat, lon: fromLon }, to: { lat: toLat, lon: toLon } };
}

function parseWktLine(wkt) {
  if (typeof wkt !== 'string' || wkt.length > 200_000) return [];
  const match = /^LINESTRING\s*\((.*)\)$/i.exec(wkt.trim());
  if (!match) return [];
  const points = match[1].split(',').map((pair) => {
    const values = pair.trim().split(/\s+/).slice(0, 2).map(Number);
    return values.length === 2 && values.every(Number.isFinite) && Math.abs(values[0]) <= 180 && Math.abs(values[1]) <= 90 ? values : null;
  });
  return points.length >= 2 && points.every(Boolean) ? points : [];
}

function normalizeRoute(route) {
  const coordinates = [], legs = [];
  const modeNames = { metro: 'метро', light_metro: 'лёгкое метро', bus: 'автобус', tram: 'трамвай', trolleybus: 'троллейбус', suburban_train: 'электричка', mcd: 'МЦД', mcc: 'МЦК' };
  const movements = route?.movements || [];
  for (let index = 0; index < movements.length; index++) {
    const movement = movements[index];
    const alternative = movement.alternatives?.[0];
    const nextMovement = movements[index + 1];
    const nextAlternative = nextMovement?.type === 'walkway' ? nextMovement.alternatives?.[0] : null;
    for (const item of alternative?.geometry || []) {
      const segment = parseWktLine(item.selection);
      if (!segment.length) return null;
      coordinates.push(segment);
    }
    const routeInfo = movement.routes?.[0];
    const metro = movement.metro;
    if (routeInfo || metro) legs.push({
      mode: String(routeInfo?.subtype_name || modeNames[routeInfo?.subtype] || movement.waypoint?.subtype_name || modeNames[movement.waypoint?.subtype] || (metro ? 'метро' : 'транспорт')),
      route: Array.isArray(routeInfo?.names) ? routeInfo.names.join('/') : String(metro?.line_name || ''),
      from: movement.waypoint?.name || '',
      to: alternative?.entrances?.find((entrance) => entrance.exit)?.name || nextAlternative?.entrances?.find((entrance) => entrance.exit)?.name || ''
    });
  }
  if (route?.pedestrian || !coordinates.length) return null;
  const distance = Number(route.total_distance), duration = Number(route.total_duration);
  if (!Number.isFinite(distance) || distance < 0 || !Number.isFinite(duration) || duration < 0) return null;
  const geometry = coordinates.length === 1
    ? { type: 'LineString', coordinates: coordinates[0] }
    : { type: 'MultiLineString', coordinates };
  return { geometry, distance, duration, legs, transfers: Number(route.crossing_count || 0) + Number(route.transfer_count || 0) };
}

async function discardResponse(response) {
  try { await response.body?.cancel(); } catch { /* the upstream response is already closed */ }
}

export async function planTransitRoute(requestUrl, apiKey, fetcher = fetch) {
  let url;
  try { url = new URL(requestUrl, 'http://nomi.local'); } catch { return json(400, { error: 'invalid_request' }); }
  const coords = parseCoordinates(url);
  if (!coords) return json(400, { error: 'invalid_coordinates' });
  if (typeof apiKey !== 'string' || !apiKey.trim() || apiKey.length > 512) return json(503, { error: 'transit_unavailable' });

  try {
    const endpoint = new URL('https://routing.api.2gis.com/public_transport/2.0');
    endpoint.searchParams.set('key', apiKey.trim());
    const response = await fetcher(endpoint, {
      method: 'POST', headers: { 'content-type': 'application/json', accept: 'application/json' },
      body: JSON.stringify({
        source: { point: coords.from }, target: { point: coords.to },
        transport: ['metro', 'bus', 'tram', 'trolleybus', 'suburban_train', 'mcd', 'mcc'], locale: 'ru'
      }), signal: AbortSignal.timeout(12000), redirect: 'manual'
    });
    if (response.status === 204) return json(404, { error: 'no_route' });
    if (!response.ok) {
      await discardResponse(response);
      return json(response.status >= 500 ? 503 : 502, { error: 'transit_unavailable' });
    }
    const payload = JSON.parse(await responseTextLimited(response, 2_000_000));
    const routes = Array.isArray(payload) ? payload : null;
    if (!routes) return json(502, { error: 'router_error' });
    if (!routes.length) return json(404, { error: 'no_route' });
    const normalized = routes.map(normalizeRoute).find(Boolean);
    if (!normalized) return routes.every((route) => route?.pedestrian === true)
      ? json(404, { error: 'no_route' })
      : json(502, { error: 'router_error' });
    return json(200, normalized);
  } catch {
    return json(503, { error: 'transit_unavailable' });
  }
}
