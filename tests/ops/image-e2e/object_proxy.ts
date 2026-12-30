/** Loopback-only S3 fault transport. Signed path, query and end-to-end headers stay intact. */
import { createServer, request, type IncomingMessage, type ServerResponse } from 'node:http';
import { pipeline } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

type Mode = 'normal' | 'slow' | 'fail';
const methods = new Set(['POST', 'PUT', 'GET', 'HEAD', 'DELETE']);
const hopHeaders = new Set(['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'transfer-encoding', 'upgrade']);

// Passive transport evidence, armed only for the isolated reader handoff. A
// successful GET does not prove that a specific recovery lane accepted it.
function receiptTraffic(receipt: string) {
  const start = Date.now();
  const stats = { directory_ok: 0, listing_ok: 0, get_ok: 0, denied: 0, not_found: 0, other_failure: 0,
    first_directory_done_ms: -1, first_get_ms: -1, last_directory_start_ms: -1, directory_after_get: 0 };
  function observe(path: string, outgoing: ServerResponse) {
    const [key, query] = path.split('?', 2);
    const params = new URLSearchParams(query);
    const prefix = params.get('prefix');
    const list = prefix === 'terminal-receipts/v1' || prefix?.startsWith('terminal-receipts/v1/');
    const directory = list && params.get('delimiter') === '/';
    if (!list && !(key?.includes('/terminal-receipts/v1/') && key.endsWith(`/${receipt}.json`))) return;
    const began = Date.now() - start;
    outgoing.once('close', () => {
      const code = outgoing.statusCode;
      if (!outgoing.writableFinished) stats.other_failure++;
      else if (code === 401 || code === 403) stats.denied++;
      else if (code === 404) stats.not_found++;
      else if (code < 200 || code >= 300) stats.other_failure++;
      else if (directory) {
        stats.directory_ok++;
        if (stats.first_directory_done_ms < 0) stats.first_directory_done_ms = Date.now() - start;
        stats.last_directory_start_ms = began;
        if (stats.first_get_ms >= 0 && began > stats.first_get_ms) stats.directory_after_get++;
      } else if (list) stats.listing_ok++;
      else if (++stats.get_ok === 1) stats.first_get_ms = Date.now() - start;
    });
  }
  return { start, stats, observe };
}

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

export function createObjectProxy(options: { upstreamPort?: number; slowMillis?: number; onTransportError?: (kind: 'request' | 'response') => void } = {}) {
  const upstreamPort = options.upstreamPort ?? 19000;
  const slowMillis = options.slowMillis ?? 3000;
  let mode: Mode = 'normal';
  let faults = 0;
  let traffic: ReturnType<typeof receiptTraffic> | undefined;
  let rootRead: { raw: string; fence: string; semantic: string; counts: Record<string, number> } | undefined;
  let window: 'off' | 'original' | 'takeover' | 'fresh' = 'off';
  const originalStaging = new Set<string>();
  const lostAck = new Map<string, string>();
  const observedStaging = new Set<string>();
  const counts = () => ({ old_probe_put: 0, old_staging_get: 0, original_staging_keys_read: 0,
    request_acks_withheld: 0, original_request_version_get: 0, original_request_delete: 0,
    old_root_get: 0, old_cas_get: 0, old_receipt_get: 0, old_delete: 0, old_receipt_retirement: 0,
    old_staging_write: 0, old_cas_write: 0, old_root_write: 0, old_other_write: 0, historical_write: 0,
    active_staging: 0, active_cas: 0, active_root: 0, active_raw: 0, active_semantic: 0, active_receipt: 0,
    old_paths: {} as Record<string, number>, active_paths: {} as Record<string, number> });
  const placement = { original: counts(), takeover: counts(), fresh: counts() };
  function family(path: string) {
    if (path.startsWith('readiness/')) return 'probe';
    if (path.startsWith('staging/')) {
      // Session-body extraction explicitly binds its media scratch to the CAS
      // store. Count that separately from unqualified Gateway capture attempts.
      const parts = path.split('/');
      const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
      if (parts[1] !== 'proxy' || !uuid.test(parts[2] ?? '') || !uuid.test(parts[4] ?? '')) return 'staging_unknown';
      if (parts[3] === 'request' || parts[3] === 'response') return `staging_${parts[3]}`;
      if (parts[3] === 'media' && parts.length === 6 && parts[5]?.startsWith('body-')
        && uuid.test(parts[5].slice(5).replace(/\.mtcz1$/, ''))) return 'media_body';
      if (parts[3] === 'media' && parts.length === 7 && parts[5] === 'scratch'
        && /^page-[0-9a-f]{16}$/.test(parts[6]!)) return 'media_page';
      return 'staging_unknown';
    }
    if (path.startsWith('carrier-owners/')) return 'owner';
    if (path.startsWith('carrier-releases/')) return 'release';
    if (path.startsWith('terminal-receipts/')) return 'terminal';
    if (path.startsWith('request-source-recovery/')) return 'source_recovery';
    if (path.startsWith('raw-cache/')) return 'raw_cache';
    if (/^tenants\/[^/]+\/cas\//.test(path)) return 'cas';
    if (path.includes('/raw/v1/')) return 'raw';
    if (path.includes('/history/v1/')) return 'history';
    if (path.includes('/semantic/v2/requests/')) {
      if (path.endsWith('-coverage.json')) return 'coverage';
      if (path.includes('/retired-')) return 'retired';
      if (/\/\d+\.json$/.test(path)) return 'publication';
    }
    return 'other';
  }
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
      if (!methods.has(method)) { incoming.resume(); outgoing.writeHead(501); outgoing.end(); return; }
      if (path.startsWith('/__test__/')) {
        const selected = path.slice(path.lastIndexOf('/') + 1);
        incoming.resume();
        if (process.env.READER === 'true' && path === '/__test__/control-roots') {
          const target = incoming.headers['x-fixture-root'];
          if (method === 'POST' && !rootRead && typeof target === 'string'
              && /^[a-f0-9-]{36}:[a-f0-9-]{36}:(request|response)$/.test(target)) {
            const [tenant, id, side] = target.split(':');
            const semantic = `tenants/${tenant}/semantic/v2/requests/${id}/`;
            rootRead = { raw: `tenants/${tenant}/raw/v1/${id}/${side}.json`,
              fence: `${semantic}retired-${side}.json`, semantic, counts: {} };
            outgoing.writeHead(204); outgoing.end();
          } else if (method === 'GET' && rootRead) {
            outgoing.writeHead(200); outgoing.end(JSON.stringify(rootRead.counts)); rootRead = undefined;
          } else { outgoing.writeHead(400); outgoing.end(); }
          return;
        }
        if (process.env.READER === 'true' && path === `/__test__/placement/${selected}`) {
          if (method === 'GET' && selected === 'counts') {
            outgoing.writeHead(200); outgoing.end(JSON.stringify(placement)); return;
          }
          if (method === 'POST' && ((window === 'off' && selected === 'original')
            || (window === 'original' && selected === 'takeover') || (window === 'takeover' && selected === 'fresh'))) {
            if (selected === 'takeover' && process.env.BARE_STAGING === 'true') {
              const id = incoming.headers['x-bare-request'], etag = incoming.headers['x-bare-etag'];
              const locator = `staging/proxy/${id}/request/${id}/body.json`;
              if (typeof etag !== 'string' || !etag || lostAck.size !== 1 || !lostAck.has(locator)) {
                outgoing.writeHead(409); outgoing.end(); return;
              }
              lostAck.set(locator, etag);
            }
            window = selected;
            outgoing.writeHead(204); outgoing.end(); return;
          }
          outgoing.writeHead(400); outgoing.end(); return;
        }
        if (process.env.READER === 'true' && path === '/__test__/receipt-traffic') {
          const target = incoming.headers['x-fixture-receipt'];
          if (method === 'POST' && !traffic && typeof target === 'string' && /^[a-f0-9-]{36}$/.test(target)) {
            traffic = receiptTraffic(target);
            outgoing.writeHead(204, { 'x-fixture-start-ms': String(traffic.start) }); outgoing.end();
          } else if (method === 'GET' && traffic) {
            outgoing.writeHead(200); outgoing.end(JSON.stringify(traffic.stats));
          } else { outgoing.writeHead(400); outgoing.end(); }
          return;
        }
        if (selected === 'normal' || selected === 'slow' || selected === 'fail') {
          mode = selected; faults = 0; outgoing.writeHead(204); outgoing.end();
        } else { outgoing.writeHead(200); outgoing.end(String(faults)); }
        return;
      }
      if (method === 'GET') traffic?.observe(path, outgoing);
      let withhold: string | undefined;
      if (window !== 'off') {
        const sample = placement[window];
        const [pathname, query] = path.split('?', 2);
        const [, bucket, ...parts] = decodeURIComponent(pathname!).split('/');
        const key = parts.join('/');
        const old = bucket === 'image-e2e';
        const staging = key.startsWith('staging/');
        if (process.env.BARE_STAGING === 'true' && window === 'original' && old
          && /^staging\/proxy\/([a-f0-9-]{36})\/request\/\1\/body\.json$/.test(key)
          && ((method === 'PUT' && !new URLSearchParams(query).has('partNumber'))
            || (method === 'POST' && new URLSearchParams(query).has('uploadId')))) {
          withhold = key;
        }
        const cas = /^tenants\/[^/]+\/cas\//.test(key);
        const probe = key.startsWith('readiness/');
        const receipt = key.startsWith('terminal-receipts/');
        const read = rootRead;
        if (read && method === 'GET') {
          const store = old ? 'old' : bucket === 'image-e2e-active' ? 'active' : 'historical';
          const logical = old ? key : key.startsWith('archive-primary/v1/') ? key.slice('archive-primary/v1/'.length) : '';
          const kind = logical === read.raw ? 'raw' : logical === read.fence ? 'fence'
            : logical.startsWith(read.semantic) && logical.endsWith('-coverage.json') ? 'coverage' : null;
          if (kind) outgoing.once('finish', () => {
            const label = `${store}_${kind}_${outgoing.statusCode}`;
            read.counts[label] = (read.counts[label] ?? 0) + 1;
          });
        }
        outgoing.once('finish', () => {
          if (outgoing.statusCode < 200 || outgoing.statusCode >= 300) return;
          if (old && method === 'GET') {
            if (staging) {
              sample.old_staging_get++;
              if (sample === placement.takeover && originalStaging.has(key)) {
                observedStaging.add(key);
                sample.original_staging_keys_read = observedStaging.size;
                const version = lostAck.get(key);
                if (version && version === reply?.headers.etag) sample.original_request_version_get++;
              }
            }
            else if (cas) sample.old_cas_get++;
            else if (receipt) sample.old_receipt_get++;
            else if (key.startsWith('tenants/')) sample.old_root_get++;
          }
          if (old && method === 'DELETE' && !probe) sample.old_delete++;
          if (old && method === 'DELETE' && lostAck.has(key)) sample.original_request_delete++;
          const params = new URLSearchParams(query);
          if (method !== 'PUT' && !(method === 'POST' && params.has('uploadId'))) return;
          if (params.has('partNumber')) return;
          const paths = old ? sample.old_paths : bucket === 'image-e2e-active' ? sample.active_paths : null;
          if (paths) {
            const kind = family(key.replace(/^archive-primary\/v1\//, ''));
            paths[kind] = (paths[kind] ?? 0) + 1;
          }
          if (old) {
            if (sample === placement.original && staging) originalStaging.add(key);
            if (probe) sample.old_probe_put++;
            else if (staging) sample.old_staging_write++;
            else if (cas) sample.old_cas_write++;
            else if (receipt && incoming.headers['content-length'] === '0' && incoming.headers['if-match']) sample.old_receipt_retirement++;
            else if (receipt || key.startsWith('tenants/') || key.startsWith('request-source-recovery/')) sample.old_root_write++;
            else sample.old_other_write++;
          } else if (bucket === 'image-e2e-active') {
            if (staging) sample.active_staging++;
            if (cas) sample.active_cas++;
            if (key.startsWith('archive-primary/v1/')) {
              sample.active_root++;
              if (key.includes('/raw/v1/')) sample.active_raw++;
              if (key.includes('/semantic/v2/')) sample.active_semantic++;
              if (key.includes('/terminal-receipts/')) sample.active_receipt++;
            }
          } else if (!probe) sample.historical_write++;
        });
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
        // Storage commits normally. Suppress only the ACK, not the write,
        // for the old writer's canonical request. Never hide an S3 failure.
        if (withhold && response.statusCode === 200) {
          lostAck.set(withhold, '');
          originalStaging.add(withhold);
          placement.original.request_acks_withheld++;
          response.resume();
          const expiry = setTimeout(() => outgoing.destroy(), 65_000);
          outgoing.once('close', () => clearTimeout(expiry));
          return;
        }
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
