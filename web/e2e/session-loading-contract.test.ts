import assert from 'node:assert/strict';
import test from 'node:test';
import { defaultRequestRefreshInterval, requestRefreshPreference, requestRefreshPreferenceKey } from '../src/operator/traffic/requestRefresh.js';
import { defaultSessionRefreshInterval, sessionEventRefreshDelayMs, sessionRefreshDelayMs, sessionRefreshPreferenceKey } from '../src/operator/sessionRefresh.js';

test('session invalidation defaults to five minutes independently of requests and batches realtime bursts', () => {
  assert.equal(sessionRefreshDelayMs(0), sessionEventRefreshDelayMs, 'realtime still yields once to batch a burst');
  assert.equal(sessionRefreshDelayMs(5_000), 5_000);
  assert.equal(sessionRefreshDelayMs(30_000), 30_000);
  assert.equal(sessionRefreshDelayMs(60_000), 60_000);
  assert.equal(sessionRefreshDelayMs(300_000), 300_000);
  assert.equal(defaultRequestRefreshInterval, 5_000);
  assert.notEqual(requestRefreshPreferenceKey, sessionRefreshPreferenceKey);
  assert.equal(requestRefreshPreference(null, defaultSessionRefreshInterval), 300_000);
  assert.equal(requestRefreshPreference('invalid', defaultSessionRefreshInterval), 300_000);
  assert.equal(requestRefreshPreference('0', defaultSessionRefreshInterval), 0);
});
