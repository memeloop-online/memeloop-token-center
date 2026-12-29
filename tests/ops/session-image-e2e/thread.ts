import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence, expectedContents, HttpFailure, keyPolicy, object, prepareImageFixture, segment,
  verifyImageReadback, verifySingleDispatch, verifyStream } from '../image-e2e/image-contract.ts';

// Use the same endpoints and credential as a self-service thread lookup.
// Feed the actual wire bytes to the existing archive and semantic oracle.
const fixture = await prepareImageFixture();
const { http, key, issued, requestWire, nonce } = fixture;
const thread = randomUUID();
const turns = new Map<string, string>();
const owner = `image-e2e-${nonce}`;
const other = (await http.post('/internal/v1/keys', {
  tenant_external_id: owner, principal_external_id: owner, alias: 'other thread key',
  currency: 'USD', initial_balance: '100', route_ids: [], policy: keyPolicy,
})).key;
assert(typeof other === 'string' && other && other !== key);
for (const turn of [1, 2]) {
  const messages = [{ role: 'user', content: `synthetic image e2e ${nonce} turn ${turn}` }];
  const body = JSON.stringify({ ...JSON.parse(requestWire), messages });
  const response = await fetch('http://127.0.0.1:18080/v1/chat/completions', {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(60_000), body,
    headers: { authorization: `Bearer ${key}`, 'content-type': 'application/json', 'thread-id': thread, 'accept-encoding': 'identity' },
  });
  assert.equal(response.status, 200);
  const requestId = response.headers.get('x-mtc-request-id');
  assert(requestId && !turns.has(requestId));
  const bytes = Buffer.from(await response.arrayBuffer());
  verifyStream(bytes);
  verifySingleDispatch(messages[0]!.content);
  const sent = { ...fixture, messages, requestWire: body };
  const result = await verifyImageReadback(sent, { linkedSession: true, verifyPublished: true }, requestId, bytes);
  const base = `/self/v1/sessions/${segment(result.sessionId)}/requests/${requestId}`;
  const dialogue = object((await http.request(`${base}/dialogue`, 'GET', undefined, key)).raw);
  assert.equal(dialogue.request_id, requestId);
  assert.equal(dialogue.session_id, result.sessionId);
  const expected = expectedContents(sent, bytes);
  assert(dialogue.turns.some((item: any) => item.role === 'user' &&
    item.parts.some((part: any) => part.text === expected[0]!.text)));
  // The first context read queues the derived response. Poll only that part,
  // within the same bound used by the conversation projector contract.
  const started = performance.now();
  let context = object((await http.request(`${base}/context`, 'GET', undefined, key)).raw);
  for (let attempt = 1; attempt < 60 && ['pending', 'running'].includes(context.response?.state); attempt++) {
    await delay(1000);
    context = object((await http.request(`${base}/context?response_only=true`, 'GET', undefined, key)).raw);
  }
  assert.equal(context.response?.state, 'ready');
  assert.equal(context.response.text, expected[1]!.text);
  evidence({ turn, response_read_ms: Math.round(performance.now() - started) });
  for (const suffix of ['dialogue', 'context']) {
    await assert.rejects(http.request(`${base}/${suffix}`, 'GET', undefined, other),
      (error: unknown) => error instanceof HttpFailure && error.status === 404);
  }
  turns.set(requestId, result.sessionId);
}

const resolve = async (token: string, id = thread) => object((await http.request('/self/v1/sessions/resolve', 'POST',
  { explicit_session_ids: [id] }, token)).raw);
const history = async (token: string, cursor?: Record<string, string>, id = thread) => {
  const params = new URLSearchParams({ explicit_session_id: id, limit: '1', ...cursor });
  return object((await http.request(`/self/v1/sessions/history?${params}`, 'GET', undefined, token)).raw);
};
const { thread_usage: usage } = await resolve(key);
assert.equal(usage.length, 1);
const [row] = usage;
assert.equal(row.key_id, issued.key_id);
assert.equal(row.explicit_session_id, thread);
assert.equal(row.observed_requests, turns.size);
assert.equal(row.requests, turns.size);
assert.equal(row.input_tokens, 2 * turns.size);
assert.equal(row.output_tokens, turns.size);

const latest = await history(key);
assert.equal(latest.requests.length, 1);
assert.equal(latest.next_cursor?.before_id, latest.requests[0].request_id);
assert.equal(latest.next_cursor?.before_created_at, latest.requests[0].created_at);
const earlier = await history(key, latest.next_cursor);
assert.equal(earlier.requests.length, 1);
assert.equal(earlier.next_cursor, null);
for (const page of [latest, earlier]) {
  const [turn] = page.requests;
  assert(turns.has(turn.request_id));
  assert.equal(turn.session_context.association, 'confirmed');
  assert.equal(turn.session_context.session_id, turns.get(turn.request_id));
  turns.delete(turn.request_id);
}
assert.equal(turns.size, 0);

for (const [token, id] of [[other, thread], [key, randomUUID()]] as const) {
  const missing = await resolve(token, id);
  assert.deepEqual(missing.sessions, []);
  assert.deepEqual(missing.thread_usage, []);
  const empty = await history(token, undefined, id);
  assert.deepEqual(empty.requests, []);
  assert.equal(empty.next_cursor, null);
}
for (const turn of [1, 2]) verifySingleDispatch(`synthetic image e2e ${nonce} turn ${turn}`);
evidence({ thread_verified: true, requests: row.requests, total_tokens: row.input_tokens + row.output_tokens,
  history_pages: 2, both_dialogues_verified: true, same_owner_other_key_empty: true });
