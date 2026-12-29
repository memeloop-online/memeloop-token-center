/** Read-only companions to wave64. Supply separate, settled, single-request fixtures. */
import { Agent, request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';

export type LiveReadUser = {
  key: string; nonce: string; requestId: string; keyId?: string; sessionId?: string;
};
type Row = Record<string, any>;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const routes = ['requests', 'sessions', 'session', 'stats', 'owner', 'denied'] as const;
type Route = typeof routes[number];
const width = 4;
const now = () => performance.now();

function meter() {
  const started = now();
  const samples = new Map(routes.map(route => [route, [] as number[]] as const));
  let active = 0, peak = 0, bytes = 0, reused = 0, count = 0;
  return {
    begin() { peak = Math.max(peak, ++active); },
    record(route: Route, ms: number, size: number, warm: boolean) {
      samples.get(route)!.push(ms);
      active--; count++; bytes += size; reused += Number(warm);
    },
    report(minimum: number, warmup: boolean) {
      if (active || peak < 2 || routes.some(route =>
        !warmup && (route === 'owner' || route === 'denied')
          ? samples.get(route)!.length !== 0
          : samples.get(route)!.length < minimum))
        throw new Error('incomplete live read coverage');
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
  return new Promise<{ status: number; data: Row; size: number; reused: boolean }>((resolve, reject) => {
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
        if (!res.complete || !/^application\/json(?:;|$)/i.test(res.headers['content-type'] ?? '')) {
          reject(new Error('invalid response')); return;
        }
        try {
          resolve({ status: res.statusCode!, data: JSON.parse(Buffer.concat(chunks).toString()), size, reused: req.reusedSocket });
        } catch { reject(new Error('invalid JSON')); }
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

/** Await ready before writes; always await stop in finally. No retries or service credentials. */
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
  const preflight = meter();
  let live: ReturnType<typeof meter> | undefined;
  let failure: Error | undefined, stopping = false;
  function fail(error: Error) {
    failure ??= error;
    cancel.abort(); wake.abort();
  }
  const abort = () => fail(new Error('live reads aborted'));
  signal?.addEventListener('abort', abort, { once: true });
  if (signal?.aborted) abort();
  const deadline = setTimeout(() => fail(new Error('live reads deadline')), 180_000);

  async function round(index: number, metrics: ReturnType<typeof meter>) {
    const u = lanes[index]!;
    const model = `image-e2e-${u.nonce}-model`;
    const tokens = (r: Row) => r.input_tokens === 2 && r.output_tokens === 1;
    const own = (r: Row) => r.request_id === u.requestId && r.model === model && r.status_code === 200
      && r.completed_at > 0 && tokens(r.usage.tokens);
    async function check(route: Route, path: string, valid: (r: Row) => boolean) {
      if (stopping || failure) return;
      metrics.begin();
      const start = now(), timeout = AbortSignal.timeout(5000);
      let reason = 'transport';
      try {
        const response = await get(agent, port, u.key, path, AbortSignal.any([cancel.signal, timeout]));
        reason = `HTTP ${response.status}`;
        if (response.status !== (route === 'denied' ? 404 : 200)) throw new Error();
        reason = 'business response';
        if (!valid(response.data)) throw new Error();
        metrics.record(route, now() - start, response.size, response.reused);
      } catch {
        // Never surface Node errors, URLs, parsed data or assertion diffs.
        fail(new Error(`live reads ${route}: ${timeout.aborted ? 'timeout' : reason}`));
      }
    }
    await check('requests', 'requests?limit=50', r => own(only(r)));
    await check('sessions', 'sessions?limit=100', r => {
      const s = only(r.sessions);
      u.sessionId ??= s.session_id;
      u.keyId ??= s.key_id;
      return r.next_cursor === null && typeof u.sessionId === 'string'
        && (uuid.test(u.sessionId) || u.sessionId === `unlinked:${u.keyId}`)
        && s.session_id === u.sessionId && uuid.test(s.key_id) && s.key_id === u.keyId
        && s.model === model && s.requests === 1 && s.active_requests === 0 && s.errors === 0 && tokens(s);
    });
    if (failure || stopping) return;
    await check('session', `sessions/${encodeURIComponent(u.sessionId!)}`, r =>
      r.session_id === u.sessionId && r.has_more === false && r.next_cursor === null && own(only(r.requests)));
    await check('stats', 'stats?limit=50', r => {
      const s = r.summary, bucket = only(r.by_model);
      return r.key_id === u.keyId && s.total_requests === 1 && s.successful_requests === 1
        && s.failed_requests === 0 && s.pending_requests === 0 && tokens(s)
        && bucket.name === model && bucket.requests === 1 && tokens(bucket)
        && Array.isArray(r.errors) && !r.errors.length;
    });
    if (metrics === preflight) {
      await check('owner', `requests/${u.requestId}`, r => own(r) && r.archive_complete === true);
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
    live = meter();
    while (!stopping && !failure) {
      for (let i = 0; i < lanes.length && !stopping && !failure; i += width) {
        const start = now();
        await batch(i, live);
        if (!stopping && !failure)
          await delay(Math.max(0, 1000 - (now() - start)), undefined, { signal: wake.signal }).catch(() => {});
      }
    }
  }).catch(() => fail(new Error('live reads incomplete'))).finally(() => {
    clearTimeout(deadline);
    signal?.removeEventListener('abort', abort);
    agent.destroy();
  });
  const result = done.then(async () => {
    if (failure) throw failure;
    return { users: lanes.length, preflight: await ready, live: live!.report(lanes.length, false) };
  });
  // A failed background read may precede the writer's finally block.
  void result.catch(() => {});
  function stop() {
    stopping = true;
    wake.abort(); // Drain already issued GETs under their original 5s deadline.
    return result;
  }
  return { ready, stop };
}
