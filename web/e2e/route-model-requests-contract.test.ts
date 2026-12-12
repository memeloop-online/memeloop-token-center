import assert from 'node:assert/strict';
import test from 'node:test';
import { indexModelRequestCounts, routeModelRequestCount, type ModelRequestCounts } from '../src/operator/routeModelRequests.js';

const day = { from: 1000, to: 1999 };
const response: ModelRequestCounts = { authority: 'native_admission_snapshot', dimension: 'tenant_model',
  tenant_external_id: 'one', from_created_at: day.from, to_created_at: day.to, coverage: 'complete',
  coverage_reason: 'complete', as_of: 1500, missing_model_requests: 0,
  observed_model_counts: [{ tenant_id: 'a', model: 'shared', requests: 2 }, { tenant_id: 'b', model: 'shared', requests: 99 }] };

test('daily model counts join exact tenant IDs and admission models while missing coverage stays unknown', () => {
  const index = indexModelRequestCounts(response, 'one', day);
  assert.equal(routeModelRequestCount(index, { tenant_id: 'a', public_model: 'shared' }), 2);
  assert.equal(routeModelRequestCount(index, { tenant_id: 'b', public_model: 'shared' }), 99);
  assert.equal(routeModelRequestCount(index, { tenant_id: 'a', public_model: 'absent' }), 0);
  assert.equal(routeModelRequestCount(index, { public_model: 'shared' }), null);
  for (const coverage of ['unknown', 'partial']) {
    const incomplete = indexModelRequestCounts({ ...response, coverage, missing_model_requests: null }, 'one', day);
    assert.equal(routeModelRequestCount(incomplete, { tenant_id: 'a', public_model: 'shared' }), null);
    assert.equal(routeModelRequestCount(incomplete, { tenant_id: 'a', public_model: 'absent' }), null);
  }
  const nullCount = indexModelRequestCounts({ ...response, observed_model_counts: [{ tenant_id: 'a', model: 'shared', requests: null }] }, 'one', day);
  assert.equal(routeModelRequestCount(nullCount, { tenant_id: 'a', public_model: 'shared' }), null);
});

test('daily count responses reject scope changes, duplicate identities and invalid counts', () => {
  assert.throws(() => indexModelRequestCounts(response, 'two', day));
  assert.throws(() => indexModelRequestCounts(response, 'one', { ...day, from: 999 }));
  assert.throws(() => indexModelRequestCounts({ ...response, observed_model_counts: [response.observed_model_counts[0], response.observed_model_counts[0]] }, 'one', day));
  for (const requests of [-1, NaN, 0.5]) assert.throws(() => indexModelRequestCounts({ ...response, observed_model_counts: [{ tenant_id: 'a', model: 'shared', requests }] }, 'one', day));
});
