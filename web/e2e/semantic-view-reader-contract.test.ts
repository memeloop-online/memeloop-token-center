import assert from 'node:assert/strict';
import test from 'node:test';
import { createSemanticViewLoader, exportSemanticContext, type SemanticViewLoader, type SemanticViewPage } from '../src/semanticViewReader.js';
import { semanticMessageId } from '../src/semanticConversationIdentity.js';

const instance = { instance_id: 'occurrence-a', request_id: 'request-a', branch_id: 'branch-a', ordinal: 1, atom_hash: 'same-atom', node_hash: 'node-a', atom_cursor: 'signed-a', origin: 'request', terminal_state: 'complete' };
const page: SemanticViewPage = { status: 'published', manifest_revision: '18446744073709551615',
  coverage: { observed_terminal: true, projection_state: 'complete', gaps: [], omissions: [] }, instances: [instance], next_cursor: null };

test('identical atom content preserves separate occurrence and revision identities', () => {
  assert.notEqual(semanticMessageId('3', instance), semanticMessageId('3', { ...instance, instance_id: 'occurrence-b' }));
  assert.notEqual(semanticMessageId('3', instance), semanticMessageId('4', instance));
});

test('stream export aborts a revision change instead of committing a mixed transcript', async () => {
  const previousWindow = Object.getOwnPropertyDescriptor(globalThis, 'window');
  let writes = 0; let aborted = false; let closed = false;
  Object.defineProperty(globalThis, 'window', { configurable: true, value: {
    showSaveFilePicker: async () => ({ createWritable: async () => ({
      write: async () => { writes++; }, close: async () => { closed = true; }, abort: async () => { aborted = true; },
    }) }),
  } });
  let calls = 0;
  const loader: SemanticViewLoader = {
    page: async () => calls++ === 0 ? { ...page, next_cursor: 'older' } : { ...page, manifest_revision: '18446744073709551614' },
    atom: async () => new Response('{"role":"assistant","parts":[]}'),
  };
  try {
    await assert.rejects(exportSemanticContext(loader, 'request-a', new AbortController().signal), /revision changed/);
    assert.equal(writes, 0); assert.equal(aborted, true); assert.equal(closed, false);
  } finally {
    if (previousWindow) Object.defineProperty(globalThis, 'window', previousWindow);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});

test('pending semantic publication cannot be exported as a complete empty conversation', async () => {
  const previousWindow = Object.getOwnPropertyDescriptor(globalThis, 'window');
  let aborted = false;
  Object.defineProperty(globalThis, 'window', { configurable: true, value: { showSaveFilePicker: async () => ({ createWritable: async () => ({
    write: async () => assert.fail('pending content must not be written'), close: async () => assert.fail('must not commit'), abort: async () => { aborted = true; },
  }) }) } });
  try {
    await assert.rejects(exportSemanticContext({ page: async () => ({ ...page, status: 'pending', manifest_revision: null, instances: [] }), atom: async () => assert.fail('must not read atom') }, 'request-a', new AbortController().signal), /pending/);
    assert.equal(aborted, true);
  } finally {
    if (previousWindow) Object.defineProperty(globalThis, 'window', previousWindow);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});


test('HTTP decimal u64 revision survives the actual loader without number rounding', async () => {
  const old = globalThis.fetch;
  globalThis.fetch = async () => new Response(JSON.stringify(page), { headers: { 'content-type': 'application/json' } });
  try {
    const result = await createSemanticViewLoader('fixture', () => '/internal/v1/semantic').page('request-a', undefined, new AbortController().signal);
    assert.equal(result.manifest_revision, '18446744073709551615');
  } finally { globalThis.fetch = old; }
});

test('stream export orders earlier pages first and selects the complete branch occurrence', async () => {
  const previousWindow = Object.getOwnPropertyDescriptor(globalThis, 'window');
  const run = async (single: boolean) => {
    const chunks: Uint8Array[] = [];
    Object.defineProperty(globalThis, 'window', { configurable: true, value: { showSaveFilePicker: async () => ({ createWritable: async () => ({
      write: async (bytes: Uint8Array) => { chunks.push(bytes); }, close: async () => {}, abort: async () => assert.fail('unexpected abort'),
    }) }) } });
    const earlier = { ...instance, instance_id: 'same', branch_id: 'A', ordinal: 1, atom_cursor: 'A' };
    const latest = { ...earlier, branch_id: 'B', ordinal: 2, atom_cursor: 'B' };
    const loader: SemanticViewLoader = {
      page: async (_request, cursor) => cursor === 'older' ? { ...page, instances: [earlier] } : { ...page, instances: [latest], next_cursor: 'older' },
      atom: async (_request, cursor) => new Response(JSON.stringify({ role: 'user', parts: [{ kind: 'text', text: cursor }] })),
    };
    await exportSemanticContext(loader, 'request-a', new AbortController().signal, single ? earlier : undefined);
    const lines = new TextDecoder().decode(Buffer.concat(chunks)).trim().split('\n').map(line => JSON.parse(line));
    assert.deepEqual(lines.map(line => line.instance.branch_id), single ? ['A'] : ['A', 'B']);
  };
  try { await run(false); await run(true); }
  finally {
    if (previousWindow) Object.defineProperty(globalThis, 'window', previousWindow);
    else Reflect.deleteProperty(globalThis, 'window');
  }
});

test('typed readers preserve owner scope and signed content and attachment cursors', async () => {
  const old = globalThis.fetch;
  const seen: URL[] = [];
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input), 'https://fixture.invalid'); seen.push(url);
    assert.equal(new Headers(init?.headers).has('authorization'), false);
    assert.equal(init?.credentials, 'same-origin');
    assert.equal(init?.redirect, 'error');
    assert.equal(init?.cache, 'no-store');
    if (url.searchParams.has('parts_cursor')) return new Response(JSON.stringify({ manifest_revision: '1', instance_id: 'a', role: 'assistant', parts: [], next_cursor: null }));
    if (url.searchParams.has('content_cursor')) return new Response(JSON.stringify({ manifest_revision: '1', instance_id: 'a', part_index: 0, field: 'text', format: 'text', byte_offset: 0, text: '😀内容', complete: true, next_cursor: null }) + '\n', { headers: { 'content-type': 'application/x-ndjson' } });
    return new Response('attachment bytes');
  };
  try {
    const loader = createSemanticViewLoader('fixture', () => '/internal/v1/semantic?tenant_external_id=owner');
    const signal = new AbortController().signal;
    await loader.parts!('request-a', 'signed/parts', signal);
    for await (const chunk of loader.content!('request-a', 'signed/content', signal)) assert.equal(chunk.text, '😀内容');
    assert.equal(await (await loader.media!('request-a', 'signed/media', signal)).text(), 'attachment bytes');
    for (const url of seen) {
      assert.equal(url.searchParams.get('tenant_external_id'), 'owner');
      assert.equal([...url.searchParams.keys()].filter(key => key.endsWith('_cursor')).length, 1);
      assert.equal(url.searchParams.has('object_locator'), false);
    }
  } finally { globalThis.fetch = old; }
});

test('content frames share one UTF8 stream and an unverified EOF remains incomplete', async () => {
  const old = globalThis.fetch;
  const encoder = new TextEncoder();
  let requests = 0;
  const frames = [
    { manifest_revision: '1', instance_id: 'a', part_index: 0, field: 'text', format: 'text', byte_offset: 0, text: '😀', complete: false, next_cursor: 'resume-4' },
    { manifest_revision: '1', instance_id: 'a', part_index: 0, field: 'text', format: 'text', byte_offset: 4, text: '内容', complete: true, next_cursor: null },
  ];
  let verified = true;
  globalThis.fetch = async () => {
    requests++;
    const bytes = encoder.encode((verified ? frames : frames.slice(0, 1)).map(frame => JSON.stringify(frame)).join('\n') + '\n');
    let offset = 0;
    return new Response(new ReadableStream<Uint8Array>({ pull(controller) {
      if (offset === bytes.length) { controller.close(); return; }
      controller.enqueue(bytes.subarray(offset, ++offset));
    } }), { headers: { 'content-type': 'application/x-ndjson' } });
  };
  try {
    const loader = createSemanticViewLoader('fixture', () => '/internal/v1/semantic');
    const received = [];
    for await (const frame of loader.content!('request-a', 'signed', new AbortController().signal)) received.push(frame);
    assert.equal(requests, 1);
    assert.equal(received.map(frame => frame.text).join(''), '😀内容');
    assert.equal(received[1].byte_offset, encoder.encode(received[0].text).byteLength);
    verified = false;
    await assert.rejects(async () => {
      for await (const _frame of loader.content!('request-a', 'signed', new AbortController().signal)) { /* consume to verify EOF */ }
    }, /ended before verification/);
  } finally { globalThis.fetch = old; }
});
