// Manual loopback experiment. No real upstream, no retries of inference requests.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { MockState, streamChatSse } from '../../load/benchmark-memory.ts';
import { evidence, expectedContents, HttpFailure, keyPolicy, object, prepareImageFixture, segment,
  verifyImageReadback, verifyStream } from '../image-e2e/image-contract.ts';
import { serve, verifyBrowser } from './browser.ts';
import { live } from './live.ts';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
const width = live ? 1 : 8;
type Fixture = Awaited<ReturnType<typeof prepareImageFixture>>;
export type Turn = {
  ordinal: number; question: string; reply?: string; id?: string; session?: string;
  createdAt?: number;
  http?: number; usageMs?: number; bodyMs?: number; formal?: boolean; pending: number;
};
export type Thread = {
  label: string; thread: string; fixture: Fixture; sibling: string; siblingId: string; turns: Turn[];
  input?: number; output?: number; pages?: number; isolated?: boolean; errors: number;
};
const threads: Thread[] = [];
let readyConflicts = 0;
// Keep the same client and on-wire error contract. Only a typed, retryable
// conflict from the exact dialogue GET can trigger a bounded re-read.
const originalFetch = globalThis.fetch;
globalThis.fetch = async (input, init) => {
  const result = await originalFetch(input, init);
  if (result.status === 409) {
    const path = new URL(result.url).pathname;
    const match = /^\/self\/v1\/sessions\/[^/]+\/requests\/([^/]+)\/(dialogue|context)$/.exec(path);
    const thread = threads.find(t => t.turns.some(turn => turn.id === match?.[1]));
    const turn = thread?.turns.find(t => t.id === match?.[1]);
    const detail = (await result.clone().json().catch(() => null))?.error;
    const pending = turn?.session && match?.[2] === 'dialogue' && init?.method === 'GET' &&
      path === `${base(turn)}/dialogue` && detail?.code === 'conflict' &&
      detail.reason === 'session_dialogue_pending' && detail.retryable === true &&
      result.headers.get('retry-after') === '1' && result.headers.get('cache-control') === 'private, no-store';
    evidence({ phase: 'mixed_conflict', label: thread?.label, ordinal: turn?.ordinal,
      historyConfirmed: Boolean(turn?.session), endpoint: match?.[2] ?? 'other', kind: pending ? 'pending' : 'unexpected' });
    if (pending) {
      readyConflicts++;
      throw new HttpFailure(409, { code: 'conflict', reason: 'session_dialogue_pending' });
    }
    errors++;
  }
  return result;
};
const hits = new Map<string, number>();
const state = new MockState();
let overlapping = Promise.withResolvers<void>();
let upstream = 0, completed = 0, errors = 0, allUpstream = 0;
const catalog = Promise.withResolvers<void>();
let catalogGets = 0;
let cooled = false;
async function proxy(mode: 'slow' | 'normal' | 'count') {
  const res = await originalFetch(`http://127.0.0.1:19001/__test__/${mode}`, {
    redirect: 'error', signal: AbortSignal.timeout(5000),
  });
  assert(res.ok);
  return Number(await res.text());
}
const mock = createServer((req, res) => {
  allUpstream++;
  // Account creation schedules a catalog read. Keep its original 404 response.
  if (live && req.method === 'GET' && req.url === '/scenario/normal/v1/models') {
    catalogGets++;
    catalog.resolve();
  }
  if (req.method !== 'POST' || req.url !== '/scenario/normal/v1/chat/completions') {
    res.writeHead(404); res.end(); return;
  }
  upstream++;
  res.once('finish', () => { completed++; });
  void (async () => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const { messages, stream } = object(Buffer.concat(chunks));
    const question = messages[0].content;
    hits.set(question, (hits.get(question) ?? 0) + 1);
    const turn = threads.flatMap(t => t.turns).find(t => t.question === question);
    assert(turn && stream);
    if (live) await live.beforeReply();
    // Equal-length SSE metadata, distinct payload lengths for every reply.
    // Keep each stream open after the first chunk to measure overlapping reads.
    const send = streamChatSse(req, res, state, 4096 + turn.ordinal, 4096, 750,
      state.streamStartBarrier, `chatcmpl-${randomUUID()}`);
    if (state.activeStreams === width) overlapping.resolve();
    await send;
  })().catch(() => { errors++; res.destroy(); });
});

async function check(t: Thread, step: string, work: () => Promise<void>) {
  try { await work(); }
  catch (err) {
    t.errors++; errors++;
    evidence({ phase: 'mixed_failure', label: t.label, step,
      status: err instanceof HttpFailure ? err.status : null,
      timeout: err instanceof Error && err.name === 'TimeoutError',
      frame: err instanceof Error ? err.stack?.match(/(?:mixed|image-contract|retirement-contract)\.ts:\d+:\d+/)?.[0] : null });
  }
}
async function get(t: Thread, path: string, token = t.fixture.key) {
  return object((await t.fixture.http.request(path, 'GET', undefined, token)).raw);
}
async function resolve(t: Thread, token = t.fixture.key, id = t.thread) {
  return object((await t.fixture.http.request('/self/v1/sessions/resolve', 'POST',
    { explicit_session_ids: [id] }, token)).raw);
}
function history(t: Thread, cursor?: Record<string, string>, token = t.fixture.key, id = t.thread) {
  const params = new URLSearchParams({ explicit_session_id: id, limit: '1', ...cursor });
  return get(t, `/self/v1/sessions/history?${params}`, token);
}
function base(turn: Turn) {
  assert(turn.session && turn.id);
  return `/self/v1/sessions/${segment(turn.session)}/requests/${turn.id}`;
}
function exactUsage(t: Thread, rows: any[], round: number) {
  assert.equal(rows.length, 1);
  const [row] = rows;
  assert.equal(row.key_id, t.fixture.issued.key_id);
  assert.equal(row.explicit_session_id, t.thread);
  assert.equal(row.observed_requests, round);
  assert.equal(row.requests, round);
  assert.equal(row.failed_unknown_requests, 0);
  assert.equal(row.input_tokens, 2 * round);
  assert.equal(row.output_tokens, round);
  t.input = row.input_tokens; t.output = row.output_tokens;
}

async function contents(t: Thread, turn: Turn) {
  const path = base(turn);
  const dialogue = await get(t, `${path}/dialogue`);
  assert.equal(dialogue.request_id, turn.id);
  assert.equal(dialogue.session_id, turn.session);
  if (dialogue.turns.length === 0) return false; // no canonical leaf yet
  assert(dialogue.turns.some((item: any) => item.role === 'user' &&
    item.parts.some((part: any) => part.text === turn.question)));
  let ctx = await get(t, `${path}/context`);
  for (let n = 1; n < 60 && ['pending', 'running'].includes(ctx.response?.state); n++) {
    turn.pending++;
    await delay(1000);
    ctx = await get(t, `${path}/context?response_only=true`);
  }
  assert.equal(ctx.response?.state, 'ready');
  assert.equal(ctx.request_id, turn.id);
  assert.equal(ctx.session_id, turn.session);
  assert.equal(ctx.response.text, turn.reply);
  return true;
}

async function usageLatency(t: Thread, turn: Turn, round: number, eof: number) {
  do {
    const { thread_usage: rows } = await resolve(t);
    if (rows.length && rows[0].requests >= round) {
      exactUsage(t, rows, round);
      turn.usageMs = Math.round(performance.now() - eof);
      return;
    }
    await delay(250);
  } while (performance.now() - eof < 60_000);
  assert.fail('usage');
}
async function bodyLatency(t: Thread, turn: Turn, eof: number) {
  do {
    const [row] = (await history(t)).requests;
    if (row?.request_id === turn.id && row.session_context?.association === 'confirmed') {
      if (!cooled) {
        cooled = true;
        const delayed = await proxy('count');
        await proxy('normal');
        evidence({ phase: 'mixed_wave', initialDelayedPuts: delayed });
        if (!(delayed > 0)) errors++;
      }
      turn.session = row.session_context.session_id;
      turn.createdAt = row.created_at;
      try {
        if (await contents(t, turn)) {
          turn.bodyMs = Math.round(performance.now() - eof);
          return;
        }
        turn.pending++;
      } catch (err) {
        if (!(err instanceof HttpFailure && err.status === 409 && err.code === 'conflict' &&
          err.reason === 'session_dialogue_pending')) throw err;
        turn.pending++;
        await delay(1000);
        continue;
      }
    }
    await delay(250);
  } while (performance.now() - eof < 60_000);
  assert.fail('body');
}

async function dispatch(t: Thread, round: number) {
  const ordinal = round <= 2 ? 2 * threads.indexOf(t) + round : 32 + round - 2;
  const turn: Turn = { ordinal, question: `Synthetic ${t.label} round ${round}: return fixture ${ordinal}`, pending: 0 };
  t.turns.push(turn);
  const messages = [{ role: 'user', content: turn.question }];
  const requestWire = JSON.stringify({ ...JSON.parse(t.fixture.requestWire), messages });
  const response = await fetch('http://127.0.0.1:18080/v1/chat/completions', {
    method: 'POST', redirect: 'error', body: requestWire, signal: AbortSignal.timeout(60_000),
    headers: { authorization: `Bearer ${t.fixture.key}`, 'thread-id': t.thread,
      'content-type': 'application/json', 'accept-encoding': 'identity' },
  });
  turn.http = response.status;
  turn.id = response.headers.get('x-mtc-request-id') ?? undefined;
  const bytes = Buffer.from(await response.arrayBuffer());
  const eof = performance.now();
  if (!response.ok) throw new HttpFailure(response.status);
  assert.equal(response.status, 200);
  assert(turn.id && /^[0-9a-f-]{36}$/.test(turn.id));
  verifyStream(bytes);
  const sent = { ...t.fixture, messages, requestWire };
  turn.reply = expectedContents(sent, bytes)[1]!.text;
  assert.equal(bytes.length, 4096 + ordinal);
  return { turn, sent, bytes, eof };
}

async function send(t: Thread, round: number) {
  const { turn, sent, bytes, eof } = await dispatch(t, round);
  await Promise.all([
    check(t, `usage${round}`, () => usageLatency(t, turn, round, eof)),
    check(t, `body${round}`, () => bodyLatency(t, turn, eof)),
  ]);
  const formal = await verifyImageReadback(sent, { linkedSession: true, verifyPublished: true }, turn.id!, bytes);
  assert.equal(formal.sessionId, turn.session);
  turn.formal = true;
}

async function pages(t: Thread) {
  const first = await history(t);
  assert.equal(first.requests.length, 1);
  assert.equal(first.next_cursor?.before_id, first.requests[0].request_id);
  assert.equal(first.next_cursor?.before_created_at, first.requests[0].created_at);
  const second = await history(t, first.next_cursor);
  assert.equal(second.requests.length, 1);
  assert.equal(second.next_cursor, null);
  for (const [i, row] of [first.requests[0], second.requests[0]].entries()) {
    const turn = t.turns[1 - i]!;
    assert.equal(row.request_id, turn.id);
    assert.equal(row.session_context.association, 'confirmed');
    assert.equal(row.session_context.session_id, turn.session);
  }
  t.pages = 2;
}

async function isolation(t: Thread, turns = t.turns) {
  for (const [key, id] of [[t.sibling, t.thread], [t.fixture.key, randomUUID()]] as const) {
    const missing = await resolve(t, key, id);
    assert.deepEqual(missing.sessions, []);
    assert.deepEqual(missing.thread_usage, []);
    const empty = await history(t, undefined, key, id);
    assert.deepEqual(empty.requests, []);
    assert.equal(empty.next_cursor, null);
  }
  for (const turn of turns) {
    for (const suffix of ['dialogue', 'context']) {
      await assert.rejects(get(t, `${base(turn)}/${suffix}`, t.sibling),
        (err: unknown) => err instanceof HttpFailure && err.status === 404);
    }
  }
  t.isolated = true;
}

async function wave(group: Thread[], round: number, old: Thread[]) {
  state.resetStreamPeak();
  const barrier = state.armStreamStartBarrier(width, 30_000);
  overlapping = Promise.withResolvers<void>();
  const before = upstream;
  const clients = Promise.all(group.map(t => check(t, `send${round}`, () => send(t, round))));
  let launched = 0, usageDuring = 0, pagesDuring = 0, bodiesDuring = 0;
  if (old.length) {
    await Promise.race([overlapping.promise, clients]);
    await Promise.all(old.map(t => check(t, `history${round}`, async () => {
      if (state.activeStreams === width) launched++;
      await Promise.all([
        resolve(t).then(result => {
          exactUsage(t, result.thread_usage, 2);
          if (state.activeStreams) usageDuring++;
        }),
        pages(t).then(() => { if (state.activeStreams) pagesDuring++; }),
        contents(t, t.turns[round - 1]!).then(ok => {
          assert(ok);
          if (state.activeStreams) bodiesDuring++;
        }),
      ]);
    })));
  }
  await clients;
  const gate = barrier.evidence();
  const ok = gate.released && !gate.failure && gate.admitted === width && state.peakStreams === width &&
    upstream - before === width && (!old.length || (launched === width && usageDuring > 0 && pagesDuring > 0 && bodiesDuring > 0));
  if (!ok) errors++;
  evidence({ phase: 'mixed_wave', group: old.length ? 'N' : 'H', round, peak: state.peakStreams,
    gate, launched, usageDuring, pagesDuring, bodiesDuring, upstream: upstream - before, ok: Boolean(ok) });
}

function billing() {
  // Single read-only snapshot over the disposable database. Include any extra
  // records and any orphan usage entries instead of filtering by successful IDs.
  const sql = `BEGIN READ ONLY; SET LOCAL statement_timeout='5s';
    SELECT json_build_object(
      'records',json_agg(json_build_object('id',r.id,'key',r.key_id,'reservation',u.id,'createdAt',r.created_at,
        'ok',u.status='settled' AND u.settled_at IS NOT NULL AND u.actual_micros=2
          AND r.status_code=200 AND r.completed_at IS NOT NULL AND r.cost_micros=u.actual_micros
          AND f.input_tokens=2 AND f.output_tokens=1 AND f.cost_micros=u.actual_micros
          AND f.currency='USD' AND l.amount_micros=-2 AND l.currency='USD'
          AND l.key_id=u.key_id AND l.account_id=u.account_id
          AND l.idempotency_key='metered-usage:'||u.id AND p.id IS NOT NULL,
        'amount',-l.amount_micros) ORDER BY r.id),
      'reservations',(SELECT count(*) FROM usage_reservations),
      'ledger',(SELECT count(*) FROM ledger_entries),
      'debits',(SELECT count(*) FROM ledger_entries WHERE kind='usage'),
      'settled',(SELECT count(*) FROM usage_reservations WHERE status='settled'))
    FROM request_records r
    LEFT JOIN request_record_locators p ON p.id=r.id AND p.tenant_id=r.tenant_id AND p.key_id=r.key_id AND p.created_at=r.created_at
    LEFT JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id
    LEFT JOIN request_stats_facts f ON f.request_id=r.id AND f.key_id=r.key_id
      AND f.tenant_id=r.tenant_id AND f.created_at=r.created_at
    LEFT JOIN ledger_entries l ON l.source=u.id AND l.kind='usage'; ROLLBACK;`;
  const read = spawnSync('docker', ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test', '-c', sql], { encoding: 'utf8', timeout: 15_000 });
  assert.equal(read.status, 0);
  return JSON.parse(read.stdout);
}

function report() {
  const snapshot = billing();
  const { records, debits, settled } = snapshot;
  const rows: any[] = records ?? [];
  for (const t of threads) {
    const paid = rows.filter(r => t.turns.some(turn => turn.id === r.id));
    const calls = t.turns.map(turn => hits.get(turn.question) ?? 0);
    const ok = !t.errors && t.turns.length === 2 && t.isolated === true && t.pages === 2 &&
      t.input === 4 && t.output === 2 && paid.length === 2 && calls.every(n => n === 1) &&
      t.turns.every(turn => turn.formal && turn.usageMs != null && turn.bodyMs != null &&
        paid.some(r => r.id === turn.id && r.key === t.fixture.issued.key_id && r.ok === true));
    if (!ok) errors++;
    evidence({ phase: 'mixed_session', label: t.label, ok, input: t.input, output: t.output, pages: t.pages,
      isolated: t.isolated, upstream: calls, debits: paid.filter(r => r.amount != null).length,
      usd_micros: paid.reduce((n, r) => n + (r.amount ?? 0), 0),
      turns: t.turns.map(({ http, usageMs, bodyMs, formal, pending }) => ({ http, usageMs, bodyMs, formal, pending })) });
  }
  const turns = threads.flatMap(t => t.turns);
  const accepted = !errors && readyConflicts > 0 && debits === 32 && settled === 32 && rows.length === 32 &&
    new Set(rows.map(r => r.reservation)).size === 32 && new Set(turns.map(t => t.id)).size === 32 &&
    new Set(turns.map(t => t.reply)).size === 32 && hits.size === 32 && upstream === 32 && completed === 32;
  evidence({ phase: 'mixed_summary', accepted, upstream, completed, debits, settled, errors, readyConflicts,
    questions: hits.size, replies: new Set(turns.map(t => t.reply).filter(Boolean)).size,
    formal: turns.filter(t => t.formal).length, http200: turns.filter(t => t.http === 200).length });
  assert(accepted);
  return snapshot;
}

// Preserve the original gate, then extend just N1. One real send at a time, no SQL seeding,
// no replay, no changes to the 60 rpm / single-inflight key. The original wave barrier is spent.
async function extend(t: Thread) {
  assert.equal(t.label, 'N1');
  assert.equal(t.turns.length, 2);
  state.streamStartBarrier = undefined;
  let next = performance.now() + 1100;
  for (let round = 3; round <= 101; round++) {
    await delay(Math.max(0, next - performance.now()));
    next = performance.now() + 1100;
    await send(t, round);
    assert.equal(errors, 0);
    assert.equal(t.turns.at(-1)?.formal, true);
  }
  exactUsage(t, (await resolve(t)).thread_usage, 101);
  await isolation(t, [t.turns[0]!, t.turns[1]!, t.turns[100]!]);
  const snapshot = billing();
  const all = threads.flatMap(thread => thread.turns);
  const rows = snapshot.records;
  for (const n of [all.length, new Set(all.map(turn => turn.id)).size, new Set(all.map(turn => turn.reply)).size,
    rows.length, new Set(rows.map((r: any) => r.reservation)).size, hits.size, upstream, completed,
    snapshot.reservations, snapshot.debits, snapshot.settled]) assert.equal(n, 131);
  for (const thread of threads) for (const turn of thread.turns) {
    assert.equal(hits.get(turn.question), 1);
    assert(turn.formal && turn.session && Number.isSafeInteger(turn.createdAt));
    assert(rows.some((row: any) => row.id === turn.id && row.key === thread.fixture.issued.key_id &&
      row.createdAt === turn.createdAt && row.ok === true));
  }
  evidence({ phase: 'paged_fixture', original: 32, appended: 99, upstream, debits: snapshot.debits,
    settled: snapshot.settled, exact: rows.length, input: t.input, output: t.output });
  return snapshot;
}

async function readOnly(before: ReturnType<typeof billing>, paged: boolean, run: () => Promise<void>) {
  const calls = allUpstream;
  let passed = false;
  try {
    await run();
    passed = true;
  } finally {
    const after = billing();
    assert.deepEqual(after, before);
    assert.equal(allUpstream, calls);
    assert.equal(upstream, paged ? 131 : 32);
    evidence({ phase: paged ? 'paged_summary' : 'browser_summary', accepted: passed, upstream, debits: after.debits,
      extraUpstream: allUpstream - calls, extraDebits: after.debits - before.debits, ledgerUnchanged: true });
  }
}

if (live) await live.listen();
const oidc = await serve(width);
await new Promise<void>(resolve => mock.listen(18082, '127.0.0.1', resolve));
try {
  const lanes = await Promise.all(Array.from({ length: width }, async () => {
    const fixture = await prepareImageFixture();
    const owner = `image-e2e-${fixture.nonce}`;
    const sibling = await fixture.http.post('/internal/v1/keys', {
      tenant_external_id: owner, principal_external_id: owner, alias: 'other thread key',
      currency: 'USD', initial_balance: '100', route_ids: [], policy: keyPolicy,
    });
    assert(typeof sibling.key === 'string' && sibling.key && sibling.key !== fixture.key);
    assert(typeof sibling.key_id === 'string' && sibling.key_id && sibling.key_id !== fixture.issued.key_id);
    return { fixture, sibling: sibling.key, siblingId: sibling.key_id };
  }));
  assert.equal(new Set(lanes.map(l => l.fixture.issued.key_id)).size, width);
  for (const prefix of ['H', 'N']) lanes.forEach((lane, i) => {
    threads.push({ ...lane, thread: randomUUID(), label: `${prefix}${i + 1}`, turns: [], errors: 0 });
  });
  const old = threads.slice(0, width), fresh = threads.slice(width);
  if (live) {
    const counts = (step: string) => evidence({ phase: 'live_upstream', step, allUpstream, catalogGets,
      upstream, completed, questions: hits.size, unexpected: allUpstream - catalogGets - upstream, errors });
    // Fence the sole setup GET before measuring any browser activity.
    try { await live.bounded(catalog.promise); } finally { counts('setup'); }
    const setup = allUpstream;
    assert.equal(catalogGets, 1);
    assert.equal(setup, 1);
    const current = old[0]!;
    await verifyBrowser(oidc, [current], [], false, async page => {
      const before = billing();
      assert.equal(before.reservations, 0);
      assert.equal(before.debits, 0);
      const { turn, bytes, sent, original } = await live.observe(page, current, () => dispatch(current, 1),
        async () => (await history(current)).requests);
      const formal = await verifyImageReadback(sent, { linkedSession: true, verifyPublished: true }, turn.id!, bytes);
      assert.equal(formal.sessionId, turn.session);
      exactUsage(current, (await resolve(current)).thread_usage, 1);
      const paid = billing();
      assert.equal(paid.records.length, 1);
      const [row] = paid.records;
      assert(row.ok && row.id === turn.id && row.key === current.fixture.issued.key_id && row.reservation && row.amount === 2);
      assert.equal(paid.reservations, 1);
      assert.equal(paid.debits, 1);
      assert.equal(paid.settled, 1);
      assert.equal(paid.ledger, before.ledger + 1);
      await live.cancelOnLeave(page, oidc.watchCancellation);
      assert.deepEqual(billing(), paid);
      assert.equal(hits.get(turn.question), 1);
      evidence({ phase: 'live_billing', unchanged: true, debits: paid.debits, upstream: hits.get(turn.question) });
      assert(original, 'original live page did not acquire the confirmed session automatically');
    });
    counts('final');
    assert.equal(allUpstream - setup, 1);
    assert.equal(catalogGets, 1);
    assert.equal(upstream, 1);
    assert.equal(completed, 1);
    assert.equal(hits.size, 1);
    assert.equal(errors, 0);
    evidence({ phase: 'live_summary', accepted: true, upstream, debits: 1, usd_micros: 2, tokens: 3, unchanged: true });
  } else {
    // Delay only initial synthetic S3 PUTs; revert at the first confirmed link.
    await proxy('slow');
    for (const round of [1, 2]) await wave(old, round, []);
    for (const round of [1, 2]) await wave(fresh, round, old);
    await Promise.all(threads.map(t => check(t, 'final', async () => {
      await Promise.all([pages(t), resolve(t).then(r => exactUsage(t, r.thread_usage, 2)), isolation(t)]);
    })));
    const before = report();
    assert.equal(before.reservations, 32);
    await readOnly(before, false, () => verifyBrowser(oidc, old, fresh));
    const paged = await extend(fresh[0]!);
    await readOnly(paged, true, () => verifyBrowser(oidc, old, fresh, true));
  }
} finally {
  live?.close();
  mock.close();
  mock.closeAllConnections();
  await oidc.close();
}
