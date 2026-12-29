/** Read-only companions to wave64. Supply separate, settled, single-request fixtures. */
import { Agent, request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';

export type LiveReadUser = {
  key: string; nonce: string; requestId: string; keyId?: string; sessionId?: string;
};
type Row = Record<string, any>;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const routes = ['requests', 'sessions', 'session', 'stats', 'semantic', 'contents', 'owner', 'denied'] as const;
type Route = typeof routes[number];
const width = 4;
const now = () => performance.now();

function meter(onFirstStats?: () => void) {
  const started = now();
  const samples = new Map(routes.map(route => [route, [] as number[]] as const));
  let active = 0, peak = 0, bytes = 0, reused = 0, count = 0;
  let stats = 0, sessions = 0;
  return {
    completed: () => count,
    begin(route: Route) {
      peak = Math.max(peak, ++active);
      if (route === 'stats' && ++stats === 1) onFirstStats?.();
      if (route === 'sessions' || route === 'session') sessions++;
    },
    // Started by the end minus already finished at the start includes slow
    // reads spanning the entire interval. The live gate rejects failed reads.
    overlap() {
      const priorStats = samples.get('stats')!.length;
      const priorSessions = samples.get('sessions')!.length + samples.get('session')!.length;
      return () => ({ stats_reads: stats - priorStats, session_reads: sessions - priorSessions });
    },
    record(route: Route, ms: number, size: number, warm: boolean) {
      samples.get(route)!.push(ms);
      active--; count++; bytes += size; reused += Number(warm);
    },
    report(minimum: number, warmup: boolean) {
      const missing = routes.find(route =>
        !warmup && (route === 'owner' || route === 'denied')
          ? samples.get(route)!.length !== 0
          : samples.get(route)!.length < minimum);
      if (active || peak < 2 || missing) {
        console.error(JSON.stringify({ live_reads_failure: 'coverage', route: missing ?? 'concurrency' }));
        throw new Error('incomplete live read coverage');
      }
      const elapsed_ms = now() - started;
      const by_route = Object.fromEntries(Array.from(samples, ([route, times]) => {
        times.sort((a, b) => a - b);
        const percentile = (p: number) => times[Math.ceil(times.length * p) - 1] ?? null;
        return [route, { count: times.length, p50_ms: percentile(.5), p95_ms: percentile(.95), max_ms: percentile(1) }];
      }));
      return { elapsed_ms, count, peak, response_bytes: bytes, reused, rps: count * 1000 / elapsed_ms, by_route };
    },
  };
}

function get(agent: Agent, port: number, key: string, path: string, signal: AbortSignal) {
  return new Promise<{ status: number; data: Row | undefined; size: number; reused: boolean }>((resolve, reject) => {
    const req = request({
      host: '127.0.0.1', port, path: `/self/v1/${path}`, agent, signal, method: 'GET',
      headers: { authorization: `Bearer ${key}`, accept: 'application/json', 'accept-encoding': 'identity' },
    }, res => {
      const chunks: Buffer[] = [];
      let size = 0;
      res.on('data', (chunk: Buffer) => {
        size += chunk.length;
        if (size > 1_048_576) res.destroy(new Error('response limit'));
        else chunks.push(chunk);
      });
      res.once('error', reject);
      res.once('end', () => {
        if (!res.complete) { reject(new Error('incomplete response')); return; }
        let data: Row | undefined;
        if (/^application\/json(?:;|$)/i.test(res.headers['content-type'] ?? '')) {
          try { data = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks))); }
          catch { /* Retain only the HTTP status for malformed responses. */ }
        }
        resolve({ status: res.statusCode!, data, size, reused: req.reusedSocket });
      });
    });
    req.once('error', reject);
    req.end();
  });
}

function only(rows: unknown): Row {
  if (!Array.isArray(rows) || rows.length !== 1) throw new Error('cardinality');
  return rows[0];
}

const tokens = (r: Row) => r.input_tokens === 2 && r.output_tokens === 1;
const own = (u: LiveReadUser, r: Row) => r.request_id === u.requestId && r.model === `image-e2e-${u.nonce}-model`
  && r.status_code === 200 && r.completed_at > 0 && tokens(r.usage.tokens);

function singleStats(u: LiveReadUser, r: Row) {
  const s = r.summary, bucket = only(r.by_model);
  return r.key_id === u.keyId && s.total_requests === 1 && s.successful_requests === 1
    && s.failed_requests === 0 && s.pending_requests === 0 && tokens(s)
    && bucket.name === `image-e2e-${u.nonce}-model` && bucket.requests === 1 && tokens(bucket)
    && Array.isArray(r.errors) && !r.errors.length;
}

/** One pass over the actual writers after SQL/ledger and measured reads finish. */
export async function verifyWriterUsage(users: readonly (LiveReadUser & { keyId: string })[]) {
  const agent = new Agent({ keepAlive: true, maxSockets: width });
  const seen = new Set<string>();
  const started = now();
  let emptyPages = 0, failedRequests = 0, usdMicros = 0;
  async function verify(u: LiveReadUser) {
    let stage = 'list';
    async function read(path: string) {
      const { status, data } = await get(agent, 18080, u.key, path, AbortSignal.timeout(5000));
      if (status !== 200 || !data) throw new Error('response');
      return data;
    }
    try {
      // Each fresh key owns exactly one row. Room for a second catches even
      // duplicates with the same cursor, which an exclusive seek would hide.
      const row = only(await read('requests?limit=2'));
      if (!own(u, row) || seen.has(row.request_id) || !Number.isSafeInteger(row.created_at)
        || row.created_at <= 0 || row.error_code !== null) throw new Error('identity');
      seen.add(row.request_id);
      stage = 'cursor';
      const tail = await read(`requests?limit=2&before_created_at=${row.created_at}&before_id=${u.requestId}`);
      if (!Array.isArray(tail) || tail.length !== 0) throw new Error('nonempty tail');
      emptyPages++;
      stage = 'stats';
      const stats = await read('stats');
      const day = only(stats.by_day);
      if (!singleStats(u, stats) || day.name !== new Date(row.created_at).toISOString().slice(0, 10)
        || day.requests !== 1 || !tokens(day)) throw new Error('totals');
      stage = 'billing';
      // Same two USD micros per request as the independently checked ledger.
      if (row.currency !== 'USD' || row.cost !== '0.000002' || row.billing.billable !== true
        || row.billing.currency !== row.currency || row.billing.cost !== row.cost) throw new Error('charge');
      for (const bucket of [stats.summary, only(stats.by_model), day]) {
        const amount = only(bucket.costs);
        if (amount.currency !== row.currency || amount.cost !== row.cost
          || (bucket === stats.summary ? bucket.total_cost : bucket.cost) !== row.cost) throw new Error('cost');
      }
      failedRequests += stats.summary.failed_requests;
      usdMicros += 2; // Exact decimal checked above; never sum floating-point amounts.
    } catch {
      console.error(JSON.stringify({ writer_usage_failure: stage }));
      throw new Error('writer usage mismatch');
    }
  }
  try {
    for (let i = 0; i < users.length; i += width) {
      const batch = await Promise.allSettled(users.slice(i, i + width).map(verify));
      const failure = batch.find(r => r.status === 'rejected');
      if (failure) throw failure.reason;
    }
    return { verified: seen.size, empty_cursor_pages: emptyPages, failed_requests: failedRequests,
      usd_micros: usdMicros, elapsed_ms: now() - started };
  } finally { agent.destroy(); }
}

/** Await ready before warmup, begin with the writers, always await stop in finally. */
export function startLiveReads({ users, signal, baseUrl = 'http://127.0.0.1:18080' }: {
  users: readonly LiveReadUser[]; signal?: AbortSignal; baseUrl?: string;
}) {
  const port = Number(/^http:\/\/127\.0\.0\.1:(\d{1,5})\/?$/.exec(baseUrl)?.[1]);
  if (!(port > 0 && port <= 65535) || users.length < 2 || users.length > 64
    || users.some(u => !u.key || !uuid.test(u.requestId) || !/^[0-9a-f]{32}$/.test(u.nonce)
      || (u.keyId !== undefined && !uuid.test(u.keyId)))
    || (['key', 'nonce', 'requestId'] as const).some(k => new Set(users.map(u => u[k])).size !== users.length))
    throw new Error('invalid live read fixtures or origin');

  const lanes = users.map(({ key, nonce, requestId, keyId, sessionId }) => ({ key, nonce, requestId, keyId, sessionId }));
  const agent = new Agent({ keepAlive: true, maxSockets: width });
  const cancel = new AbortController(), wake = new AbortController();
  const start = Promise.withResolvers<void>();
  let onFirstStats: (() => void) | undefined;
  const preflight = meter();
  let live: ReturnType<typeof meter> | undefined;
  let failure: Error | undefined, stopping = false;
  function fail(error: Error) {
    failure ??= error;
    cancel.abort(); wake.abort(); start.resolve();
  }
  const abort = () => fail(new Error('live reads aborted'));
  signal?.addEventListener('abort', abort, { once: true });
  if (signal?.aborted) abort();

  async function round(index: number, metrics: ReturnType<typeof meter>) {
    const u = lanes[index]!;
    const model = `image-e2e-${u.nonce}-model`;
    async function check(route: Route, path: string, valid: (r: Row) => boolean) {
      if (stopping || failure) return;
      metrics.begin(route);
      const start = now(), timeout = AbortSignal.timeout(5000);
      let reason: 'transport' | 'decode' | 'status' | 'business' | 'timeout' = 'transport';
      let status: number | undefined;
      try {
        const response = await get(agent, port, u.key, path, AbortSignal.any([cancel.signal, timeout]));
        status = response.status;
        reason = 'status';
        if (status !== (route === 'denied' ? 404 : 200)) throw new Error();
        reason = 'decode';
        if (response.data === undefined) throw new Error();
        reason = 'business';
        if (!valid(response.data)) throw new Error();
        metrics.record(route, now() - start, response.size, response.reused);
      } catch {
        // Never surface Node errors, URLs, parsed data or assertion diffs.
        if (failure) return;
        if (timeout.aborted) reason = 'timeout';
        console.error(JSON.stringify({ live_reads_failure: reason, route, status,
          phase: metrics === preflight ? 'preflight' : 'live' }));
        fail(new Error(`live reads ${route}: ${reason}`));
      }
    }
    await check('requests', 'requests?limit=50', r => own(u, only(r)));
    await check('sessions', 'sessions?limit=100', r => {
      const s = only(r.sessions);
      u.sessionId ??= s.session_id;
      u.keyId ??= s.key_id;
      return r.next_cursor === null && typeof u.sessionId === 'string'
        && uuid.test(u.sessionId)
        && s.session_id === u.sessionId && uuid.test(s.key_id) && s.key_id === u.keyId
        && s.model === model && s.requests === 1 && s.active_requests === 0 && s.errors === 0 && tokens(s);
    });
    if (failure || stopping) return;
    await check('session', `sessions/${encodeURIComponent(u.sessionId!)}`, r =>
      r.session_id === u.sessionId && r.has_more === false && r.next_cursor === null && own(u, only(r.requests)));
    await check('stats', 'stats?limit=50', r => singleStats(u, r));
    // Same authorized atom reader as verifyPublishedContents. This fixture has
    // exactly one user/assistant pair; read the user atom on every pass.
    const view = `sessions/${encodeURIComponent(u.sessionId!)}/requests/${u.requestId}/semantic-view`;
    let cursor = '';
    await check('semantic', view, r => {
      const coverage = r.coverage;
      if (r.status !== 'published' || typeof r.manifest_revision !== 'string' || !/^[1-9]\d*$/.test(r.manifest_revision)
        || coverage.observed_terminal !== true || coverage.projection_state !== 'complete'
        || !Array.isArray(coverage.gaps) || coverage.gaps.length || r.next_cursor != null
        || !Array.isArray(r.instances) || r.instances.length !== 2) return false;
      const [user, assistant] = r.instances;
      if (user.role !== 'user' || assistant.role !== 'assistant'
        || user.request_id !== u.requestId || assistant.request_id !== u.requestId
        || typeof user.atom_cursor !== 'string' || !user.atom_cursor) return false;
      cursor = user.atom_cursor;
      return true;
    });
    if (failure || stopping) return;
    await check('contents', `${view}?${new URLSearchParams({ atom_cursor: cursor })}`, atom =>
      atom.role === 'user' && Array.isArray(atom.parts)
      && atom.parts.every((p: Row, i: number) => p.part_index === i && p.kind === 'text' && typeof p.text === 'string')
      && atom.parts.map((p: Row) => p.text).join('') === `synthetic image e2e ${u.nonce}`);
    if (metrics === preflight) {
      await check('owner', `requests/${u.requestId}`, r => own(u, r) && r.archive_complete === true);
      const other = lanes[(index + 1) % lanes.length]!;
      await check('denied', `requests/${other.requestId}`, r => r.error?.code === 'not_found');
    }
  }

  async function batch(offset: number, metrics: ReturnType<typeof meter>) {
    await Promise.all(lanes.slice(offset, offset + width).map((_, i) => round(offset + i, metrics)));
    if (failure) throw failure;
  }
  const ready = (async () => {
    for (let i = 0; i < lanes.length; i += width) await batch(i, preflight);
    if (stopping || new Set(lanes.map(u => u.keyId)).size !== lanes.length)
      throw new Error('incomplete or overlapping live read fixtures');
    return preflight.report(lanes.length, true);
  })();
  const done = ready.then(async () => {
    // The writer owns the overall projection deadline. Each GET is still
    // independently bounded, including during preflight and shutdown.
    await start.promise;
    if (stopping || failure) return;
    live = meter(onFirstStats);
    while (!stopping && !failure) {
      for (let i = 0; i < lanes.length && !stopping && !failure; i += width) {
        const start = now();
        await batch(i, live);
        if (!stopping && !failure)
          await delay(Math.max(0, 1000 - (now() - start)), undefined, { signal: wake.signal }).catch(() => {});
      }
    }
  }).catch(() => fail(new Error('live reads incomplete'))).finally(() => {
    signal?.removeEventListener('abort', abort);
    agent.destroy();
  });
  const result = done.then(async () => {
    if (failure) throw failure;
    if (!live) throw new Error('live reads did not start');
    return { users: lanes.length, preflight: await ready, live: live.report(lanes.length, false) };
  });
  // A failed background read may precede the writer's finally block.
  void result.catch(() => {});
  function stop() {
    stopping = true;
    start.resolve();
    wake.abort(); // Drain already issued GETs under their original 5s deadline.
    return result;
  }
  return { ready, begin(callback?: () => void) { onFirstStats = callback; start.resolve(); },
    stop, count: () => live?.completed() ?? 0, overlap: () => live!.overlap() };
}
