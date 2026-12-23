import assert from 'node:assert/strict';
import test from 'node:test';
import {
  catalogOutcome, findManagedRoute, inferManagedRouteProtocol, parseManagedModelSync,
} from '../src/operator/managedModelSync.js';
import type { ManagedModelSyncResponse, ModelRouteView, UpstreamModelPriceSyncResult } from '../src/types.js';

function priceSync(overrides: Partial<UpstreamModelPriceSyncResult> = {}): UpstreamModelPriceSyncResult {
  return { status: 'ready', currency: 'USD', imported: 1, preserved: 0, unmatched: 0, ambiguous: 0, failed_sources: [], error_code: null, ...overrides };
}

function response(overrides: Partial<ManagedModelSyncResponse['routes']> = {}): ManagedModelSyncResponse {
  return {
    catalog: {
      account_id: 'account', status: 'ready', credential_generation: 1,
      last_attempt_at: 1_800_000_000_000, last_success_at: 1_800_000_000_000, expires_at: 1_800_086_400_000,
      error_code: null, models: [{ id: 'model-a', protocol: 'openai', context_window: null, reservation_token_bound: null, reservation_bound_source: null }], disabled_models: [],
    },
    routes: { added: 1, disabled: 0, restored: 0, unchanged: 0, skipped: 0, warnings: [], ...overrides },
    price_sync: priceSync(),
  };
}

test('managed sync parser accepts the strict sync-routes contract', () => {
  const parsed = parseManagedModelSync(response());
  assert.equal(parsed.catalog.models.length, 1);
  assert.equal(parsed.routes.added, 1);
  assert.equal(parsed.price_sync.status, 'ready');
});

test('managed sync parser accepts only the exact legacy deferred response during rolling deployment', () => {
  const legacy = {
    ...response(),
    price_sync: { status: 'deferred', currency: 'USD', imported: 0, preserved: 0, unmatched: 0, ambiguous: 0, failed_sources: [], error_code: 'managed_route_price_sync_deferred' },
  };
  assert.equal(parseManagedModelSync(legacy).price_sync.status, 'deferred');
  assert.throws(() => parseManagedModelSync({ ...legacy, price_sync: { ...legacy.price_sync, imported: 1 } }), /invalid managed sync response/);
  assert.throws(() => parseManagedModelSync({ ...legacy, price_sync: { ...legacy.price_sync, failed_sources: ['litellm'] } }), /invalid managed sync response/);
});

test('managed sync parser rejects partial or shaped-wrong payloads', () => {
  for (const value of [
    undefined, null, {}, { catalog: response().catalog },
    { ...response(), price_sync: { status: 'ready' } },
    { ...response(), routes: { added: -1, disabled: 0, restored: 0, unchanged: 0, skipped: 0, warnings: [] } },
    { ...response(), routes: { added: 0.5, disabled: 0, restored: 0, unchanged: 0, skipped: 0, warnings: [] } },
    { ...response(), routes: { added: 0, disabled: 0, restored: 0, unchanged: 0, skipped: 0, warnings: 'sync_in_progress' } },
    { ...response(), catalog: { ...response().catalog, models: [{ id: 'model-a' }] } },
    { ...response(), catalog: { ...response().catalog, status: 'failed' } },
    { ...response(), catalog: { ...response().catalog, credential_generation: 1.5 } },
    { ...response(), catalog: { ...response().catalog, models: [{ id: 'model-a', protocol: 'openai', context_window: 0, reservation_token_bound: null, reservation_bound_source: null }] } },
    { ...response(), catalog: { ...response().catalog, models: [{ id: 'model-a', protocol: 'openai', context_window: null, reservation_token_bound: null }] } },
    { ...response(), price_sync: { ...response().price_sync, status: 'error', error_code: null } },
    { ...response(), price_sync: { ...response().price_sync, status: 'partial', error_code: 'price_sync_failed' } },
    { ...response(), price_sync: { ...response().price_sync, failed_sources: [''] } },
  ]) assert.throws(() => parseManagedModelSync(value), /invalid managed sync response/);
});

test('catalog sync stores only a scoped summary and rejects the other action’s payload', () => {
  const { catalog, price_sync } = response();
  const payload = { ...catalog, price_sync };
  const summary = catalogOutcome('sync', 'account', payload);
  assert.equal(summary.count, 1);
  assert.equal(summary.routes, undefined);
  assert.equal(summary.price.status, 'ready');
  assert.equal('models' in summary, false);
  assert.equal(catalogOutcome('sync', 'account', { ...payload, status: 'stale' }).complete, false);
  assert.throws(() => catalogOutcome('sync', 'other', payload));
  assert.throws(() => catalogOutcome('sync', 'account', catalog));
  assert.throws(() => catalogOutcome('sync', 'account', response()));
  assert.throws(() => catalogOutcome('sync-routes', 'account', payload));
  assert.throws(() => catalogOutcome('sync-routes', 'other', response()));
});

test('catalog protocols preserve supported values and only map the explicit wildcard', () => {
  assert.equal(inferManagedRouteProtocol('openai'), 'openai');
  assert.equal(inferManagedRouteProtocol('anthropic'), 'anthropic');
  assert.equal(inferManagedRouteProtocol('any'), 'openai');
  assert.equal(inferManagedRouteProtocol('vendor-specific'), undefined);
});

test('managed route lookup matches tenant account, model, and protocol together', () => {
  const route = {
    id: 'route-1', tenant_external_id: 'tenant', public_model: 'model-a', upstream_account_ids: ['account'],
    upstream_model: 'model-a', protocol: 'openai', priority: 0, enabled: true,
    created_at: 0, updated_at: 0, grant_revision: 0,
  } as ModelRouteView;
  assert.equal(findManagedRoute([route], 'account', 'model-a', 'openai')?.id, 'route-1');
  assert.equal(findManagedRoute([route], 'account', 'model-a', 'anthropic'), undefined);
  assert.equal(findManagedRoute([route], 'other-account', 'model-a', 'openai'), undefined);
  assert.equal(findManagedRoute([route], 'account', 'model-b', 'openai'), undefined);
  const legacy = { ...route, upstream_account_ids: undefined, upstream_account_id: 'account' } as ModelRouteView;
  assert.equal(findManagedRoute([legacy], 'account', 'model-a', 'openai')?.id, 'route-1', 'legacy single-account routes still match');
  const groupOnly = { ...route, upstream_account_ids: [], upstream_account_id: undefined, candidate_upstream_account_ids: ['account'] } as ModelRouteView;
  assert.equal(findManagedRoute([groupOnly], 'account', 'model-a', 'openai')?.id, 'route-1', 'effective provider-group candidates also cover the account');
});


test('managed feedback separates route success from price review', () => {
  const outcome = (value: unknown) => catalogOutcome('sync-routes', 'account', value);
  assert.equal(outcome(response()).reviewPrices, false);
  assert.equal(outcome(response({ skipped: 1 })).complete, true);
  assert.equal(outcome(response({ warnings: ['future_warning'] })).complete, false);
  const unmatched = outcome({ ...response(), price_sync: priceSync({ status: 'partial', unmatched: 49 }) });
  assert.equal(unmatched.complete, true);
  assert.equal(unmatched.reviewPrices, true);
});
