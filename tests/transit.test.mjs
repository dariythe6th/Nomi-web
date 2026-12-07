import test from 'node:test';
import assert from 'node:assert/strict';
import { planTransitRoute } from '../shared/transit.mjs';

const request = '/routing/transit?fromLat=55.75&fromLon=37.61&toLat=55.82&toLon=37.64';

test('2GIS metro response keeps real boarding and exit stations without flattening route segments', async () => {
  let upstreamUrl, upstreamBody;
  const response = [{
    pedestrian: false, crossing_count: 0, transfer_count: 0, total_distance: 2400, total_duration: 600,
    movements: [{
      type: 'passage', waypoint: { name: 'Рижская', subtype: 'metro' },
      metro: { line_name: 'Калужско-Рижская линия' },
      platforms: { names: ['Алексеевская'], penultimate_stop: 'Алексеевская' }, routes: null,
      alternatives: [{
        entrances: [{ name: 'Рижская', exit: false }],
        geometry: [{ selection: 'LINESTRING(37.63 55.8, 37.64 55.8)' }]
      }]
    }, {
      type: 'walkway', waypoint: { name: 'ВДНХ', subtype: 'pedestrian' },
      alternatives: [{
        entrances: [{ name: 'ВДНХ', exit: true }],
        geometry: [{ selection: 'LINESTRING(37.65 55.8, 37.66 55.8)' }]
      }]
    }]
  }];
  const result = await planTransitRoute(request, 'demo-key', async (url, options) => {
    upstreamUrl = new URL(url); upstreamBody = JSON.parse(options.body);
    return Response.json(response);
  });

  assert.equal(result.status, 200);
  assert.equal(upstreamUrl.origin, 'https://routing.api.2gis.com');
  assert.equal(upstreamUrl.pathname, '/public_transport/2.0');
  assert.equal(upstreamUrl.searchParams.get('key'), 'demo-key');
  assert.ok(upstreamBody.transport.includes('metro'));
  assert.equal(result.body.geometry.type, 'MultiLineString');
  assert.deepEqual(result.body.geometry.coordinates, [
    [[37.63, 55.8], [37.64, 55.8]], [[37.65, 55.8], [37.66, 55.8]]
  ]);
  assert.deepEqual(result.body.legs, [{ mode: 'метро', route: 'Калужско-Рижская линия', from: 'Рижская', to: 'ВДНХ' }]);
});

test('2GIS no-route response is normalized to a not-found result', async () => {
  const result = await planTransitRoute(request, 'demo-key', async () => new Response(null, { status: 204 }));
  assert.deepEqual(result, { status: 404, body: { error: 'no_route' } });
});

test('a metro transfer entrance is not mislabeled as the preceding tram stop', async () => {
  const result = await planTransitRoute(request, 'demo-key', async () => Response.json([{
    pedestrian: false, total_distance: 1600, total_duration: 500,
    movements: [
      { type: 'passage', waypoint: { name: 'Трамвайная остановка', subtype: 'tram' }, routes: [{ subtype: 'tram', names: ['Трамвай 13'] }], alternatives: [{ entrances: [], geometry: [{ selection: 'LINESTRING(37.68 55.78,37.681 55.789)' }] }] },
      { type: 'crossing', waypoint: { name: 'Переход в метро', subtype: 'pedestrian' }, alternatives: [{ entrances: [{ name: 'Сокольники', exit: true }], geometry: [{ selection: 'LINESTRING(37.681 55.789,37.681 55.79)' }] }] },
      { type: 'passage', waypoint: { name: 'Сокольники', subtype: 'metro' }, metro: { line_name: 'Сокольническая линия' }, alternatives: [{ entrances: [{ name: 'Сокольники', exit: false }], geometry: [{ selection: 'LINESTRING(37.681 55.79,37.69 55.8)' }] }] },
      { type: 'walkway', waypoint: { name: 'Парк', subtype: 'pedestrian' }, alternatives: [{ entrances: [{ name: 'Парк', exit: true }], geometry: [{ selection: 'LINESTRING(37.69 55.8,37.691 55.801)' }] }] }
    ]
  }]));
  assert.equal(result.status, 200);
  assert.equal(result.body.legs[0].to, '');
});

test('malformed provider success response is an upstream error, not a no-route result', async () => {
  const result = await planTransitRoute(request, 'demo-key', async () => Response.json({ unexpected: true }));
  assert.equal(result.status, 502);
  assert.deepEqual(result.body, { error: 'router_error' });
});

test('missing API key does not make an upstream request', async () => {
  let called = false;
  const result = await planTransitRoute(request, '', async () => { called = true; });
  assert.equal(called, false);
  assert.equal(result.status, 503);
});
