import assert from 'node:assert/strict';
import test from 'node:test';
import { tenantForCredential } from '../src/credentialStorage.js';
import { needsOperatorTenant, operatorRoutesFor } from '../src/operator/scope/operatorAccess.js';

test('workspace access follows required reads, tenant binding and global authority', () => {
  const tenant = { authorizationScope: 'tenant', scopes: ['requests:read', 'service_tokens:read', 'tenants:read'] } as const;
  assert.deepEqual(operatorRoutesFor(tenant, true), ['overview', 'requests', 'sessions', 'usage', 'generations', 'pricing']);
  assert.deepEqual(operatorRoutesFor({ ...tenant, scopes: ['prices:read'] }, true), ['pricing']);
  const generationPrices = { authorizationScope: 'global', scopes: ['prices:read'] } as const;
  assert.equal(needsOperatorTenant(generationPrices), false);
  assert.deepEqual(operatorRoutesFor(generationPrices, false), ['pricing']);
  assert.deepEqual(operatorRoutesFor(tenant, false), []);
  const service = { authorizationScope: 'global', scopes: ['service_tokens:read'] } as const;
  assert.equal(needsOperatorTenant(service), false);
  assert.equal(needsOperatorTenant({ ...service, scopes: ['service_tokens:read', 'service_tokens:write', 'tenants:read'] }), true);
  assert.deepEqual(operatorRoutesFor(service, false), ['service-credentials']);
  assert.deepEqual(operatorRoutesFor({ ...tenant, scopes: ['providers:read', 'providers:write'] }, true), ['providers']);
  assert.deepEqual(operatorRoutesFor({ ...service, scopes: ['providers:read', 'providers:write'] }, true), ['providers', 'proxy-groups']);
  assert.deepEqual(operatorRoutesFor({ ...service, scopes: ['keys:read', 'schemas:read'] }, true), ['credentials']);
  for (const scopes of [null, [], ['*'], ['keys:write']]) assert.deepEqual(operatorRoutesFor({ ...service, scopes }, true), []);
});

test('operator restores an allowed tenant and otherwise selects an explicit tenant', () => {
  const tenants = [{ external_id: 'archive' }, { external_id: 'default' }];
  assert.equal(tenantForCredential(tenants, 'archive'), 'archive');
  assert.equal(tenantForCredential(tenants, 'missing'), 'default');
  assert.equal(tenantForCredential([{ external_id: 'only' }], ''), 'only');
  assert.equal(tenantForCredential([{ external_id: 'one' }, { external_id: 'two' }], ''), 'one');
});
