import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { checkedThreadUsage, threadTokens } from '../src/sessionThread.js';

const view = await readFile(new URL('../src/SessionViews.tsx', import.meta.url), 'utf8');
const monitor = await readFile(new URL('../src/operator/SessionMonitor.tsx', import.meta.url), 'utf8');
const credential = await readFile(new URL('../src/operator/SessionCredentialFilter.tsx', import.meta.url), 'utf8');

test('explicit-thread usage is scoped to one key and never adds cache to inclusive input twice', () => {
  const usage = {
    key_id: 'owner', explicit_session_id: 'thread', clusters: 11, observed_requests: 12, requests: 12, last_activity_at: 1234,
    input_tokens: 45_000, output_tokens: 5_231, cached_input_tokens: 40_000, cache_write_tokens: 2_000,
  };
  assert.equal(threadTokens(checkedThreadUsage([usage], 'owner', 'thread')!), 50_231);
  assert.equal(checkedThreadUsage([], 'owner', 'thread'), undefined);
  assert.throws(() => checkedThreadUsage([usage], 'other', 'thread'));
  assert.throws(() => checkedThreadUsage([usage], 'owner', 'other'));
  assert.throws(() => checkedThreadUsage([usage, usage], 'owner', 'thread'));
  assert.throws(() => checkedThreadUsage([{ ...usage, observed_requests: 0 }], 'owner', 'thread'));
  assert.equal(threadTokens(checkedThreadUsage([{ ...usage, requests: 0, last_activity_at: null }], 'owner', 'thread')!), undefined);
  assert.equal(threadTokens({ ...usage, requests: 0 }), undefined);
  assert.equal(threadTokens({ ...usage, input_tokens: Number.MAX_SAFE_INTEGER }), undefined);
  assert.equal(threadTokens({ ...usage, input_tokens: 0, output_tokens: 0, cached_input_tokens: 0, cache_write_tokens: 0 }), 0);
});

test('conversation content precedes optional operational timelines', () => {
  assert.ok(view.indexOf('<SessionReplayPanel detail=') < view.indexOf('<SessionActivity detail='));
  assert.match(view, /Disclosure title=\{t\('sessions.executionTimeline'\)\} defaultOpen=\{detail.unlinked\}/);
  assert.match(view, /className="session-event-model" tabIndex=\{0\}>\{request.model\}/);
  assert.match(view, /formatMetricDisplay/);
  assert.match(view, /formatCurrencyDisplay/);
  assert.match(view, /requestDisplayedCost/);
  assert.match(view, /const micros = decimalMicros\(requestDisplayedCost\(request\)\)/);
  assert.match(view, /formatDurationDisplay/);
  assert.match(view, /session-list-skeleton/);
  assert.doesNotMatch(view, /className="session-detail" role=\{onClose/);
});

test('session timeline failure presentation shares the allowlisted recorded cause and never renders raw codes', () => {
  assert.match(view, /const failureCause = requestFailureCause\(request, locale\) \?\? \(request\.error_code \? requestErrorCopy\(request\.error_code, locale\) : null\);/);
  assert.match(view, /\{failureCause && <code className="error-code">\{failureCause\}<\/code>\}/);
  assert.doesNotMatch(view, /\{request\.error_code\}/, 'raw recorded error codes never render as copy');
});

test('request inspection retains the selected conversation', () => {
  assert.match(monitor, /onSelect=\{\(request\) => \{ void onSelectRequest\(request\); \}\}/);
  assert.match(monitor, /SessionCredentialFilter value=\{draft.keyId\}/);
  assert.match(monitor, /RequestRefreshControl/);
  assert.match(monitor, /sessionRefreshDelayMs\(refreshIntervalRef\.current\)/);
  assert.match(credential, /optionValue/);
  assert.match(credential, /credentialDisplayName\(session\.key_alias, t\)/);
  assert.match(credential, /setCustomValidity\(''\);\s*\}, \[value, selected\?\.label, scope, id\]\)/);
});
