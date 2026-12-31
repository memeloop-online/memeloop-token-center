import assert from 'node:assert/strict';
import test from 'node:test';

import { filterResourceListByStatus, resourceListStatusStorageKey } from '../src/operator/ResourceListStatusFilter.js';

test('resource status filtering defaults to normal and only reveals inactive items on an explicit all selection', () => {
  const resources = [
    { id: 'active', status: 'active' },
    { id: 'suspended', status: 'suspended' },
    { id: 'revoked', status: 'revoked' },
  ];

  assert.deepEqual(
    filterResourceListByStatus(resources, 'normal', (resource) => resource.status === 'active').map((resource) => resource.id),
    ['active'],
  );
  assert.deepEqual(
    filterResourceListByStatus(resources, 'all', (resource) => resource.status === 'active').map((resource) => resource.id),
    ['active', 'suspended', 'revoked'],
  );
});

test('the saved status choice is scoped by resource kind and tenant, never by a credential value', () => {
  assert.equal(
    resourceListStatusStorageKey('upstreams', 'tenant-a'),
    'mtc.operator.resource-list-status.upstreams.tenant-a',
  );
  assert.notEqual(
    resourceListStatusStorageKey('upstreams', 'tenant-a'),
    resourceListStatusStorageKey('upstreams', 'tenant-b'),
  );
  assert.equal(
    resourceListStatusStorageKey('model-routes', ''),
    'mtc.operator.resource-list-status.model-routes.all-tenants',
  );
});
