/** Loopback-only S3 fault transport. Signed path, query and end-to-end headers stay intact. */
import { createServer, request, type IncomingMessage } from 'node:http';
import { pipeline } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash, randomUUID } from 'node:crypto';
import { buckets, nodeInventory, placement, stores } from './root-layout.ts';

type Mode = 'normal' | 'slow' | 'fail';
const methods = new Set(['POST', 'PUT', 'GET', 'HEAD', 'DELETE']);
const hopHeaders = new Set(['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade']);

/** Preserve original header values, duplicate fields and signed Host; only remove hop-by-hop fields. */
function forwardedHeaders(message: IncomingMessage, response = false): string[] {
  const excluded = new Set(hopHeaders);
  for (const value of (message.headers.connection ?? '').split(',')) excluded.add(value.trim().toLowerCase());
  if (response) { excluded.add('server'); excluded.add('date'); }
  const result: string[] = [];
  for (let index = 0; index < message.rawHeaders.length; index += 2) {
    const name = message.rawHeaders[index];
    const value = message.rawHeaders[index + 1];
    if (name === undefined || value === undefined) throw new Error('incomplete HTTP header pair');
    if (!excluded.has(name.toLowerCase())) result.push(name, value);
  }
  return result;
}

// Bound cardinality by purpose. A repeat is not proof a lookup can be removed:
// the source can change between calls. Do not export keys or query strings.
function readPurpose(key: string) {
  if (!key) return 'bucket';
  if (/\/retired-(request|response)\.json$/.test(key)) return 'retirement';
  if (key.endsWith('-coverage.json')) return 'coverage';
  if (key.includes('/semantic/v2/requests/')) return 'semantic';
  if (/\/raw\/v1\/[^/]+\/(request|response)\.json$/.test(key)) return 'raw';
  if (key.includes('/attempts/')) return 'attempt';
  if (key.endsWith('/supplier-summary.json')) return 'supplier';
  if (key.includes('/cas/v1/')) return 'cas';
  if (key.startsWith('staging/')) return 'staging';
  return 'other';
}

// One lifetime counter, independent of the resettable fault injection modes.
// Observe attempts before any delay, failure, cancellation or upstream retry.
function rootMeter() {
  const epoch = randomUUID();
  let unclassified = 0, misplaced = 0;
  const traffic = Object.fromEntries(stores.map(role => [role, {
    reads: 0, markers: 0, writes: 0, attempts: {} as Record<string, number>, stored: {} as Record<string, number>,
    probes: {} as Record<string, { total: number; repeated: number; hits: number; misses: number; errors: number }>,
  }]));
  const seen = new Set<string>();
  const written = new Set<string>(), readBack = new Set<string>();
  const nodes = new Set<string>(), verifiedNodes = new Set<string>();
  return {
    observe(method: string, path: string, host?: string) {
      const key = path.split('?', 1)[0]!;
      const role = stores.find(s => key === `/${buckets[s]}` || key.startsWith(`/${buckets[s]}/`));
      if (!role || host !== '127.0.0.1:19001' || /\/\.\.?(\/|$)|%2e/i.test(key)) {
        unclassified++;
        return;
      }
      const counts = traffic[role]!;
      const physical = key.slice(buckets[role].length + 2);
      const kind = placement(physical);
      const node = kind === 'semanticNode' && role === 'active';
      const afterNodeWrite = node && nodes.has(physical);
      const mutation = method !== 'GET' && method !== 'HEAD';
      const frozenRead = !mutation && kind !== 'marker' && (role === 'historical' || role === 'legacy');
      const probe = frozenRead ? counts.probes[`${method}_${readPurpose(physical)}`] ??=
        { total: 0, repeated: 0, hits: 0, misses: 0, errors: 0 } : null;
      if (probe) {
        probe.total++;
        // Bucket lists can differ by query; never treat them as repeated object reads.
        if (physical && !path.includes('?')) {
          const identity = `${method}:${key}`;
          if (seen.has(identity)) probe.repeated++;
          seen.add(identity);
        }
      }
      if (kind === 'semanticNode') {
        if (!node) misplaced++;
      } else if (mutation && ((role === 'active' && !['primary', 'cas', 'canary', 'bucket'].includes(kind))
        || (role === 'staging' && !['staging', 'canary', 'bucket'].includes(kind)))) misplaced++;
      if (mutation) {
        counts.writes++;
        counts.attempts[kind] = (counts.attempts[kind] ?? 0) + 1;
      } else if (kind !== 'marker') {
        counts.reads++;
      }
      const raw = /^\/image-e2e\/archive-primary\/v1\/tenants\/[0-9a-f-]+\/raw\/v1\/[0-9a-f-]+\/(request|response)\.json$/.test(key);
      const afterWrite = written.has(key);
      return (status: number) => {
        if (probe) {
          if (status === 404) probe.misses++;
          else if (status >= 200 && status < 300) probe.hits++;
          else probe.errors++;
        }
        if (status >= 200 && status < 300 && mutation) {
          // Part PUTs, initiations, aborts and bulk deletes aren't completed objects.
          const params = new URLSearchParams(path.slice(key.length));
          if ((method === 'PUT' && !params.has('uploadId')) || (method === 'POST' && params.has('uploadId')))
            counts.stored[kind] = (counts.stored[kind] ?? 0) + 1;
        }
        if (node && status === 200 && !path.includes('?')) {
          if (method === 'PUT') nodes.add(physical);
          if (method === 'GET' && afterNodeWrite) verifiedNodes.add(physical);
        }
        if (method === 'GET' && kind === 'marker' && status === 200) counts.markers++;
        if (!raw || path.includes('?')) return;
        if (status !== 200) return;
        if (method === 'PUT') written.add(key);
        if (method === 'GET' && afterWrite) readBack.add(key);
      };
    },
    report() {
      const pairs = [...readBack].filter(k => k.endsWith('/request.json') && readBack.has(k.replace(/request\.json$/, 'response.json')));
      return { epoch, oldReads: traffic.historical!.reads, oldWrites: traffic.historical!.writes,
        nodeWrites: nodes.size, nodeReads: verifiedNodes.size, nodeDigest: nodeInventory(verifiedNodes),
        legacyWrites: traffic.legacy!.writes, traffic, unclassified, misplaced, written: written.size, readBack: readBack.size,
        pairs: pairs.map(k => createHash('sha256').update(k.split('/').at(-2)!).digest('hex')) };
    },
  };
}

export function createObjectProxy(options: { upstreamPort?: number; slowMillis?: number; onTransportError?: (kind: 'request' | 'response') => void } = {}) {
  const upstreamPort = options.upstreamPort ?? 19000;
  const slowMillis = options.slowMillis ?? 3000;
  let mode: Mode = 'normal';
  let faults = 0;
  const meter = process.env.GITHUB_ACTIONS === 'true' && process.env.IMAGE_ROOT_AUDIT === 'true' ? rootMeter() : undefined;
  const server = createServer((incoming, outgoing) => {
    const controller = new AbortController();
    let upstream: ReturnType<typeof request> | undefined;
    let reply: IncomingMessage | undefined;
    const cancel = () => { controller.abort(); upstream?.destroy(); reply?.destroy(); };
    incoming.once('aborted', cancel);
    outgoing.once('close', () => { if (!outgoing.writableFinished) cancel(); });
    const failTransport = (kind: 'request' | 'response') => {
      options.onTransportError?.(kind);
      upstream?.destroy(); reply?.destroy();
      if (outgoing.destroyed) return;
      if (outgoing.headersSent) outgoing.destroy();
      else { outgoing.writeHead(502); outgoing.end(); }
    };
    void (async () => {
      const method = incoming.method ?? '';
      const path = incoming.url ?? '/';
      if (meter && method === 'GET' && path === '/__test__/roots') {
        incoming.resume(); outgoing.end(JSON.stringify(meter.report())); return;
      }
      if (meter && !(method === 'GET' && path.startsWith('/__test__/'))) {
        const finish = meter.observe(method, path, incoming.headers.host);
        if (finish) outgoing.once('finish', () => finish(outgoing.statusCode));
      }
      if (!methods.has(method)) { incoming.resume(); outgoing.writeHead(501); outgoing.end(); return; }
      if (path.startsWith('/__test__/')) {
        const selected = path.slice(path.lastIndexOf('/') + 1);
        incoming.resume();
        if (selected === 'normal' || selected === 'slow' || selected === 'fail') {
          mode = selected; faults = 0; outgoing.writeHead(204); outgoing.end();
        } else { outgoing.writeHead(200); outgoing.end(String(faults)); }
        return;
      }
      const selected = mode;
      if (method === 'PUT' && selected !== 'normal') {
        faults += 1;
        if (selected === 'fail') { incoming.resume(); outgoing.writeHead(503); outgoing.end(); return; }
        try { await delay(slowMillis, undefined, { signal: controller.signal }); }
        catch { return; }
      }
      if (controller.signal.aborted) return;
      // Use node:http instead of fetch: no URL normalization, decompression,
      // redirects or body reserialization may alter the signed S3 exchange.
      upstream = request({ hostname: '127.0.0.1', port: upstreamPort, method, path,
        headers: forwardedHeaders(incoming), agent: false }, (response) => {
        reply = response;
        if (controller.signal.aborted) { response.destroy(); return; }
        outgoing.sendDate = false;
        outgoing.writeHead(response.statusCode ?? 502, forwardedHeaders(response, true));
        pipeline(response, outgoing, (error) => { if (error && !controller.signal.aborted) failTransport('response'); });
      });
      upstream.setTimeout(30_000, () => upstream?.destroy(new Error('upstream transport timeout')));
      upstream.once('error', () => { if (!controller.signal.aborted) failTransport('request'); });
      pipeline(incoming, upstream, (error) => { if (error && !controller.signal.aborted) failTransport('request'); });
    })().catch(() => failTransport('request'));
  });
  return server;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const server = createObjectProxy();
  server.listen(19001, '127.0.0.1');
  for (const signal of ['SIGTERM', 'SIGINT'] as const) process.once(signal, () => {
    server.closeAllConnections(); server.close();
  });
}
