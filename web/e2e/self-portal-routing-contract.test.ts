import assert from 'node:assert/strict';
import test from 'node:test';
import { selfPortalRouteFromSearch, selfPortalRoutes, selfPortalSearchForRoute } from '../src/self/routes.js';

test('portal route adapter accepts the public views and local settings', () => {
  assert.deepEqual(selfPortalRoutes, ['overview', 'requests', 'sessions', 'usage', 'generations', 'generate', 'system-settings']);
  assert.equal(selfPortalRouteFromSearch('?view=sessions'), 'sessions');
  assert.equal(selfPortalRouteFromSearch('?view=unknown'), 'overview');
  assert.equal(selfPortalSearchForRoute('overview'), '');
  assert.equal(selfPortalSearchForRoute('generate'), '?view=generate');
});

test('portal route adapter never carries credentials in its URL state', () => {
  for (const route of selfPortalRoutes) {
    const search = selfPortalSearchForRoute(route);
    assert.doesNotMatch(search, /token|credential|key/i);
  }
});
