import assert from 'node:assert/strict';
import test from 'node:test';
import { registerOperatorSessionWrites, setOperatorSessionWrites, api, apiDiagnosticMessage, apiRequestInit, ApiError, streamSse } from '../src/api.js';

const requestId = '01900000-0000-7000-8000-000000000001';
const labels = { requestId: '关联请求 ID', streamInterrupted: '事件流响应中断或格式无效' };

test('JSON and plain ingress errors retain HTTP status and only a validated service ID', async () => {
  const original = globalThis.fetch;
  try {
    for (const json of [true, false]) {
      globalThis.fetch = async () => new Response(json ? JSON.stringify({ error: { message: 'Unavailable', code: 'overloaded' } }) : 'secret-body-canary', {
        status: 503, headers: { 'x-mtc-request-id': requestId },
      });
      await assert.rejects(api('/internal/v1/requests/query', 'credential-canary'), (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.requestId, requestId);
        const message = apiDiagnosticMessage(error, 'fallback', labels);
        assert.match(message, /HTTP 503/);
        assert.ok(message.includes(requestId));
        assert.match(message, /关联请求 ID/);
        assert.doesNotMatch(message, /secret-body-canary|credential-canary/);
        return true;
      });
    }
    globalThis.fetch = async () => new Response('', { status: 502, headers: { 'x-mtc-request-id': 'secret-header-canary' } });
    await assert.rejects(api('/internal/v1/upstreams', 'credential-canary'), (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.requestId, undefined);
      return true;
    });
  } finally { globalThis.fetch = original; }
});

test('SSE failures distinguish rejected headers from a failed 200 body without exposing contents', async () => {
  const original = globalThis.fetch;
  try {
    for (const status of [503, 200]) {
      globalThis.fetch = async () => new Response(status === 200 ? new ReadableStream({
        start(controller) { controller.error(new Error('secret-stream-canary')); },
      }) : '', { status, headers: { 'x-mtc-request-id': requestId } });
      await assert.rejects(streamSse('/internal/v1/request-events', 'credential-canary', new AbortController().signal, () => {}), (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.requestId, requestId);
        const message = apiDiagnosticMessage(error, 'fallback', labels);
        assert.doesNotMatch(message, /secret-stream-canary|credential-canary/);
        if (status === 200) {
          assert.match(message, /事件流响应中断或格式无效 \(HTTP 200\)/);
          assert.doesNotMatch(message, /SSE response interrupted/);
        }
        return true;
      });
    }
  } finally { globalThis.fetch = original; }
});

test('SSE only classifies body transport termination as recoverable interruption', async () => {
  const original = globalThis.fetch;
  const encoded = (value: string) => new TextEncoder().encode(value);
  try {
    const protocolFailure = new Error('event-contract-failure');
    globalThis.fetch = async () => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(encoded('id: event-1\nevent: request.finished\ndata: {"event_id":"event-1"}\n\n'));
      },
    }));
    await assert.rejects(
      streamSse('/internal/v1/request-events', 'credential-canary', new AbortController().signal, () => { throw protocolFailure; }),
      (error: unknown) => error === protocolFailure,
    );

    globalThis.fetch = async () => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(encoded('id: event-2\ndata: {invalid-json}\n\n'));
      },
    }));
    await assert.rejects(
      streamSse('/internal/v1/request-events', 'credential-canary', new AbortController().signal, () => {}),
      (error: unknown) => error instanceof SyntaxError,
    );

    globalThis.fetch = async () => new Response(new ReadableStream({
      start(controller) { controller.close(); },
    }), { headers: { 'x-mtc-request-id': requestId } });
    await assert.rejects(
      streamSse('/internal/v1/request-events', 'credential-canary', new AbortController().signal, () => {}),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.code, 'sse_response_interrupted');
        assert.equal(error.requestId, requestId);
        return true;
      },
    );
  } finally { globalThis.fetch = original; }
});


test('operator requests use cookies while portal requests keep their own credential', () => {
  const owner = {};
  registerOperatorSessionWrites(owner, 'Session not confirmed');
  setOperatorSessionWrites(owner, 'non-secret-session-scope');
  const signal = new AbortController().signal;
  const request = apiRequestInit('/internal/v1/requests/query?tenant_external_id=synthetic', 'non-secret-session-scope', {
    method: 'POST', body: '{}', signal, cache: 'no-store', credentials: 'include', redirect: 'follow',
    headers: { authorization: 'Bearer must-not-be-sent', Range: 'bytes=0-7' },
  });
  assert.equal(new Headers(request.headers).has('Authorization'), false);
  assert.equal(new Headers(request.headers).get('Range'), 'bytes=0-7');
  assert.equal(new Headers(request.headers).get('Content-Type'), 'application/json');
  assert.equal(request.credentials, 'same-origin');
  assert.equal(request.redirect, 'error');
  assert.equal(request.signal, signal);
  assert.equal(request.method, 'POST');
  assert.equal(request.cache, 'no-store');
  assert.equal(request.body, '{}');
  for (const path of ['/self/v1/requests', '/v1/responses']) {
    assert.equal(new Headers(apiRequestInit(path, 'synthetic-client').headers).get('Authorization'), 'Bearer synthetic-client');
  }
  setOperatorSessionWrites(owner);
});

test('operator transport rejects external and escaped API paths before sending a request', () => {
  for (const path of ['https://other.invalid/internal/v1/tenants', '//other.invalid/internal/v1/tenants',
    '/internal/v1/../../../v1/responses', '/internal/v1/%2e%2e/%2e%2e/self/v1/requests', '/internal/v1/\\other', '/not-an-api']) {
    assert.throws(() => apiRequestInit(path, 'non-secret-session-scope'));
  }
});


test('operator writes require the current verified scope and stop after it is suspended or unmounted', async () => {
  const original = globalThis.fetch;
  let posts = 0;
  globalThis.fetch = async () => { posts += 1; return Response.json({}); };
  // The server login remains the same; each mounted UI owns a different key.
  const serverEpoch = '00000000-0000-4000-8000-000000000001';
  const oldScope = { owner: {}, key: 'old-instance', serverEpoch };
  const nextScope = { owner: {}, key: 'new-instance', serverEpoch };
  const oldOwner = oldScope.owner, nextOwner = nextScope.owner;
  const write = (key: string) => api('/internal/v1/tenant-management', key, { method: 'POST', body: '{}' });
  try {
    await assert.rejects(write(oldScope.key), /not confirmed/);
    registerOperatorSessionWrites(oldOwner, 'Session not confirmed');
    await assert.rejects(write(oldScope.key), /not confirmed/);
    setOperatorSessionWrites(oldOwner, oldScope.key);
    await write(oldScope.key);
    setOperatorSessionWrites(oldOwner);
    await assert.rejects(write(oldScope.key), /not confirmed/);
    registerOperatorSessionWrites(nextOwner, 'Session not confirmed');
    setOperatorSessionWrites(nextOwner, nextScope.key);
    setOperatorSessionWrites(oldOwner);
    await assert.rejects(write(oldScope.key), /not confirmed/);
    assert.equal(oldScope.serverEpoch, nextScope.serverEpoch);
    assert.equal(posts, 1, 'suspended and old callbacks never fetch');
    await write(nextScope.key);
    assert.equal(posts, 2, 'only an explicit operation under the new scope is sent');
  } finally { setOperatorSessionWrites(nextOwner); globalThis.fetch = original; }
});
