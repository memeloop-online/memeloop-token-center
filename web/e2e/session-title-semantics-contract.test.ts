import assert from 'node:assert/strict';
import test from 'node:test';
import { latestDeclaredSessionName, sessionFallback, unnamedSessionName } from '../src/sessionTitles.js';

test('unnamed sessions use retained credential and receipt time', () => {
  const translate = (key: string, variables?: Record<string, string | number>) => JSON.stringify({ key, variables });
  const time = Date.UTC(2026, 8, 16, 4, 0);
  const fallback = unnamedSessionName(translate, 'zh-CN', time, 'Operator credential');
  assert.equal(fallback, JSON.stringify({ key: 'sessions.unnamedSession', variables: { time: new Date(time).toLocaleString('zh-CN'), credential: 'Operator credential' } }));
  assert.equal(unnamedSessionName(translate, 'en', time), JSON.stringify({ key: 'sessions.unnamedSessionNoCredential', variables: { time: new Date(time).toLocaleString('en') } }));
  assert.equal(unnamedSessionName(translate, 'zh-CN', time, 'Operator credential', true), JSON.stringify({ key: 'sessions.compactContextSession', variables: { time: new Date(time).toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }), credential: 'Operator credential' } }));
});

test('retained context and execution names are selected by timestamp, not request-array order', () => {
  const requests = [
    { request_id: 'old', created_at: 10, session_context: { session_name: 'Older declaration' } },
    { request_id: 'new', created_at: 20, session_context: { session_name: '  Current declaration  ' } },
    { request_id: 'blank', created_at: 30, session_context: { session_name: '   ' } },
  ];
  assert.equal(latestDeclaredSessionName({ requests }), 'Current declaration');
  assert.equal(latestDeclaredSessionName({ requests: [...requests].reverse() }), 'Current declaration');
  assert.equal(latestDeclaredSessionName({ requests: [{ request_id: 'execution', created_at: 40, session_context: { session_name: ' ' }, execution: { session_name: 'Execution declaration' } }] }), 'Execution declaration');
  assert.equal(latestDeclaredSessionName({ requests: [] }), undefined);
  const sameTime = [{ request_id: 'a', created_at: 1, execution: { session_name: 'First' } }, { request_id: 'b', created_at: 1, execution: { session_name: 'Second' } }];
  assert.equal(latestDeclaredSessionName({ requests: sameTime }), latestDeclaredSessionName({ requests: [...sameTime].reverse() }));
});

test('fallback context is consistent with the list and never invents an epoch date for absent data', () => {
  const detail = { requests: [
    { request_id: 'older', created_at: 10, credential_identity: { key_alias: 'Older alias', key_id: 'key-a' } },
    { request_id: 'latest', created_at: 20, credential_identity: { key_alias: 'Retained alias', key_id: 'key-a' } },
  ] };
  assert.deepEqual(sessionFallback(detail), { time: 20, credential: 'Retained alias' });
  assert.deepEqual(sessionFallback({ requests: [...detail.requests].reverse() }), sessionFallback(detail));
  assert.deepEqual(sessionFallback(detail, { last_activity_at: 30, key_alias: ' ', key_id: 'summary-key' }), { time: 30, credential: 'summary-key' });
  assert.deepEqual(sessionFallback(detail, { last_activity_at: 30, key_alias: '__retired_credential__', key_id: 'internal-key' }), { time: 30, credential: undefined });
  assert.deepEqual(sessionFallback({ requests: [] }), { time: undefined, credential: undefined });
  const calls: Array<{ key: string; variables?: Record<string, string | number> }> = [];
  const translate = (key: string, variables?: Record<string, string | number>) => { calls.push({ key, variables }); return key; };
  assert.equal(unnamedSessionName(translate, 'en', undefined), 'sessions.logicalSession');
  assert.equal(unnamedSessionName(translate, 'en', undefined, 'Known credential'), 'sessions.contextSession');
  unnamedSessionName(translate, 'zh-CN', 20, 'Known credential');
  assert.deepEqual(calls.at(-1), { key: 'sessions.unnamedSession', variables: { time: new Date(20).toLocaleString('zh-CN'), credential: 'Known credential' } });
});
