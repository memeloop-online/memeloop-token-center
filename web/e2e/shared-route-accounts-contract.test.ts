import assert from 'node:assert/strict';
import test from 'node:test';
import { sharedRouteAccounts } from '../src/operator/sharedRouteAccounts.js';
import type { ModelRouteView, ProviderType, UpstreamAccount } from '../src/types.js';

const route: ModelRouteView = {
  id: 'source', enabled: true, tenant_external_id: 'alpha', tenant_id: 'a',
  public_model: 'shared', upstream_model: 'default-model', protocol: 'anthropic',
  priority: 0, created_at: 1, updated_at: 1, grant_revision: 1,
  upstream_account_ids: ['direct', 'excluded'], candidate_upstream_account_ids: ['direct', 'group'],
  upstream_models_by_account: { direct: 'account-model', excluded: 'excluded-model', group: 'not-direct' },
};
const account = (id: string, overrides: Partial<UpstreamAccount> = {}) => ({
  id, name: id, tenant_external_id: 'alpha', tenant_id: 'a', driver: 'example', status: 'active', ...overrides,
}) as UpstreamAccount;
const providers = [{ id: 'example', display_name: 'Example', protocols: ['anthropic'] }] as ProviderType[];

test('single-account drafts use confirmed candidates, direct overrides and provider-group defaults', () => {
  const choices = sharedRouteAccounts('alpha', [route], [account('direct'), account('group'), account('excluded')], providers);
  assert.deepEqual(choices.map(item => [item.accountId, item.upstreamModel, item.protocol]), [
    ['direct', 'account-model', 'anthropic'], ['group', 'default-model', 'anthropic'],
  ]);
  const duplicates = sharedRouteAccounts('alpha', [{ ...route, upstream_models_by_account: {} }],
    [account('direct'), account('group', { name: 'direct' })], providers);
  assert.equal(new Set(duplicates.map(item => item.label)).size, 2);
});

test('single-account sources require verified tenant, active account, compatible provider and enabled shared range', () => {
  const accounts = [account('direct'), account('group')];
  const invalid = [
    { ...route, enabled: false }, { ...route, tenant_external_id: 'beta' }, { ...route, protocol: 'openai' },
    ...[undefined, [], ['direct'], ['direct', 'direct']].map(candidate_upstream_account_ids => ({ ...route, candidate_upstream_account_ids })),
  ];
  assert.deepEqual(sharedRouteAccounts('alpha', invalid, accounts, providers), []);
  assert.deepEqual(sharedRouteAccounts('', [route], accounts, providers), []);
  assert.deepEqual(sharedRouteAccounts('alpha', [route], accounts, []), []);
  for (const other of [{ status: 'disabled' }, { tenant_external_id: 'beta' }, { tenant_id: 'b' }, { tenant_external_id: undefined, tenant_id: 'b' }]) {
    const result = sharedRouteAccounts('alpha', [route], [account('direct', other), account('group')], providers);
    assert.deepEqual(result.map(item => item.accountId), ['group']);
  }
  assert.deepEqual(sharedRouteAccounts('alpha', [route], [account('group', { tenant_external_id: undefined })], providers)
    .map(item => item.accountId), ['group']);
});
