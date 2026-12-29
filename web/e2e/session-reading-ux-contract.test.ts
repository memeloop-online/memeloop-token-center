import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { checkedThreadUsage, confirmedThreadId, matchedThreadOrigin, requestThreadOrigin, selfThreadReader, threadTokens } from '../src/sessionThread.js';
import type { ConversationRequest, RequestView } from '../src/types.js';

const view = await readFile(new URL('../src/SessionViews.tsx', import.meta.url), 'utf8');
const monitor = await readFile(new URL('../src/operator/SessionMonitor.tsx', import.meta.url), 'utf8');
const credential = await readFile(new URL('../src/operator/SessionCredentialFilter.tsx', import.meta.url), 'utf8');

test('thread evidence is case-sensitive, source-specific and tied to the exact originating request', () => {
  const threadId = '12345678-1234-4123-8123-123456789AbC';
  const detail = (source?: string) => ({
    structure: { session_id: threadId }, execution: { labels: source ? { mtc_session_identity_source: source } : {} },
  } as ConversationRequest);
  for (const source of [undefined, 'body:prompt_cache_key', 'compatibility_session_header',
    'compatibility_session_body', 'header:x-mtc-conversation-id', 'legacy_compatibility_hint', 'body:other.thread_id']) {
    assert.equal(confirmedThreadId(detail(source)), undefined);
  }
  for (const source of ['header:thread-id', 'body:thread_id', 'body:metadata.thread_id', 'body:client_metadata.thread_id']) {
    assert.equal(confirmedThreadId(detail(source)), threadId);
  }
  const request = {
    request_id: 'request', created_at: 1000, credential_identity: { tenant_external_id: 'tenant', key_id: 'key' },
    session_context: { association: 'confirmed', session_id: 'session', captured: { thread_id: threadId, source: 'header:thread-id' } },
  } as RequestView;
  const origin = requestThreadOrigin(request);
  const reader = { tenant: 'tenant', keyId: 'key' };
  assert.equal(matchedThreadOrigin(origin, reader, 'session', 'request')?.threadId, threadId);
  assert.equal(matchedThreadOrigin(origin, { ...reader, tenant: 'other' }, 'session', 'request'), undefined);
  assert.equal(matchedThreadOrigin(origin, { ...reader, keyId: 'other' }, 'session', 'request'), undefined);
  assert.equal(matchedThreadOrigin(origin, reader, 'other', 'request'), undefined);
  assert.equal(matchedThreadOrigin(origin, reader, 'session', 'other'), undefined);
  assert.equal(confirmedThreadId(detail('header:thread-id'), threadId.toLowerCase()), undefined);
  assert.equal(confirmedThreadId(detail('body:prompt_cache_key'), threadId), undefined);
});

test('self history rejects repeated boundaries, stale pages and operator identities', async () => {
  const reader = selfThreadReader('fixture', 'owner');
  const threadId = '12345678-1234-4123-8123-123456789AbC';
  const before = { before_id: 'cccccccc-cccc-4ccc-8ccc-cccccccccccc', before_created_at: 1000 };
  const row = { request_id: 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', created_at: 1000 };
  const context = { association: 'confirmed', session_id: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa' };
  const signal = new AbortController().signal;
  const original = globalThis.fetch;
  try {
    for (const page of [
      { requests: [{ ...row, request_id: before.before_id }], next_cursor: null },
      { requests: [{ ...row, created_at: 1001 }], next_cursor: null },
      { requests: [row], next_cursor: before },
      { requests: [{ ...row, credential_identity: { key_id: 'other' } }], next_cursor: null },
      { requests: [{ ...row, session_context: { ...context, captured: {
        thread_id: threadId.toLowerCase(), source: 'header:thread-id',
      } } }], next_cursor: null },
    ]) {
      globalThis.fetch = async () => Response.json(page);
      await assert.rejects(reader.history(threadId, before, signal), /Invalid thread/);
    }
    for (const captured of [undefined, { declared_id: threadId, source: 'compatibility_session_body' },
      { thread_id: threadId, source: 'body:prompt_cache_key' }]) {
      const next = { before_id: row.request_id, before_created_at: row.created_at };
      globalThis.fetch = async () => Response.json({
        requests: [{ ...row, session_context: { ...context, captured } }], next_cursor: next,
      });
      assert.deepEqual(await reader.history(threadId, before, signal), { turns: [], unavailable: 1, next });
    }
  } finally { globalThis.fetch = original; }
});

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
  const partial = { ...usage, observed_requests: 17, failed_unknown_requests: 5 };
  assert.equal(threadTokens(checkedThreadUsage([partial], 'owner', 'thread')!), 50_231);
  for (const invalid of [-1, 0.5, 6, Number.NaN]) {
    assert.throws(() => checkedThreadUsage([{ ...partial, failed_unknown_requests: invalid }], 'owner', 'thread'));
  }
  assert.throws(() => checkedThreadUsage([{ ...usage, requests: 13 }], 'owner', 'thread'));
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
