import assert from 'node:assert/strict';
import test from 'node:test';
import { api, apiDiagnosticMessage, ApiError, apiRequestInit, consumeSseResponse, streamSse } from '../src/api.js';

const requestId = '01900000-0000-7000-8000-000000000001';
const labels = { requestId: '关联请求 ID', streamInterrupted: '事件流响应中断或格式无效' };

test('only abortable portal statistics opt in to cancelling on HTTP/1 close', () => {
  const { signal } = new AbortController();
  const header = (path: string, init: RequestInit) =>
    new Headers(apiRequestInit(path, 'credential-canary', init).headers).get('X-MTC-Cancel-On-Close');
  assert.equal(header('/self/v1/stats?model=m', { signal }), '1');
  assert.equal(header('/self/v1/stats', {}), null);
  assert.equal(header('/self/v1/stats', { signal, method: 'POST' }), null);
  assert.equal(header('/self/v1/requests', { signal }), null);
});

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


test('an already authorized SSE response uses the same parser and releases its reader on completion', async () => {
  const controller = new AbortController();
  let cancelled = false;
  let opened = 0;
  const response = new Response(new ReadableStream<Uint8Array>({
    start(stream) {
      stream.enqueue(new TextEncoder().encode('id: event-3\r\nevent: request.finished\r\ndata: {"event_id":"event-3"}\r\n\r\n'));
    },
    cancel() { cancelled = true; },
  }));
  const events: unknown[] = [];
  await consumeSseResponse(response, controller.signal, event => {
    events.push(event);
    controller.abort();
  }, () => { opened++; });
  assert.deepEqual(events, [{ id: 'event-3', event: 'request.finished', data: { event_id: 'event-3' } }]);
  assert.equal(opened, 1);
  assert.equal(cancelled, true);
  assert.equal(response.body!.locked, false);
});
