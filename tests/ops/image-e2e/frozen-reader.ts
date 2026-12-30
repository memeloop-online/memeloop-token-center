// Dispatch-only: fresh loopback services, no user-supplied URLs or credentials.
import assert from 'node:assert/strict';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { createObjectProxy } from './object_proxy.ts';
import { bothSidesRetired, expectedContents, HttpFailure, matchingSession, object, prepareImageFixture, sha256, verifySingleDispatch, verifyStream } from './image-contract.ts';
import { blake3, fixtureIdentity, preciseJson, verifyPublishedContents } from './retirement-contract.ts';
import { buckets, placement, stores } from './root-layout.ts';
import { roleMeter, type Role } from './role-meter.ts';
import { checkObject, checkStream, large, small } from './compression.ts';
import { business, cleanup, history, projection } from './standard-history.ts';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
assert.equal(process.env.LAB_RUNNER, 'github-hosted');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/standard-1853-1230');
assert.equal(process.env.IMAGE_ROOT_AUDIT, 'true');
assert.equal(process.env.IMAGE_WAVE, 'compression');
const binary = `${process.env.RUNNER_TEMP}/mtc`;
const spool = mkdtempSync(`${process.env.RUNNER_TEMP}/request-spool-`);
const paths = { gateway: spool, control: mkdtempSync(`${process.env.RUNNER_TEMP}/control-`),
  worker: mkdtempSync(`${process.env.RUNNER_TEMP}/worker-`) };
const ports = { gateway: 18080, control: 18081, worker: 18083 };
const processes = new Map<Role, ChildProcess>();
let meter = roleMeter(processes);
let generation = 0;
const reports: ReturnType<typeof meter.report>[] = [];
const url = 'http://127.0.0.1:18080';
const endpoint = 'http://127.0.0.1:19001';
const { legacy: primary, staging: cache, active, historical } = buckets;
const allStores: string[] = [primary, cache, active, historical];
const access = 'rustfs-test-fixture';
const secret = () => randomBytes(32).toString('hex');
const pgpass = secret(), password = secret(), pepper = secret(), token = secret();
process.env.E2E_SERVICE_TOKEN = token;
process.env.E2E_PG_PASSWORD = pgpass;
process.env.E2E_S3_PASSWORD = password;
const safeEnv = { PATH: process.env.PATH, LANG: 'C.UTF-8' };
let phase = 'fixture';
let service: ChildProcess | undefined;
let delivery: ChildProcess | undefined;
let historicalWriter = false;
let compression = false;
const log = (values: object) => console.log(JSON.stringify({ phase, ...values }));
function run(cmd: string, args: string[], env = {}) {
  const result = spawnSync(cmd, args, { env: { ...safeEnv, ...env }, timeout: 120_000, maxBuffer: cmd === 'curl' ? 32 * 2 ** 20 : 2 ** 20 });
  assert.equal(result.status, 0);
  return result.stdout;
}
async function until(check: () => boolean | Promise<boolean>, seconds = 120) {
  const end = performance.now() + seconds * 1000;
  do {
    if (service) assert.equal(service.exitCode ?? service.signalCode, null);
    if (delivery) assert.equal(delivery.exitCode ?? delivery.signalCode, null);
    for (const child of processes.values()) assert.equal(child.exitCode ?? child.signalCode, null);
    if (await check() && performance.now() <= end) return;
    await delay(500);
  } while (performance.now() < end);
  throw new Error('deadline');
}
function s3(bucket: string, key: string, create = false) {
  assert(allStores.includes(bucket));
  assert(!key.includes('..') && !key.startsWith('/'));
  if (create) assert.equal(phase, 'fixture');
  return run('curl', ['-fsS', '--max-time', '12', '--aws-sigv4', 'aws:amz:us-east-1:s3',
    '--user', `${access}:${password}`, ...(create ? ['-X', 'PUT'] : []),
    `http://127.0.0.1:19000/${bucket}${key ? '/' + key : ''}`]);
}
async function dependencies() {
  const started = performance.now();
  run('docker', ['run', '-d', '--name', 'image-e2e-postgres', '-p', '127.0.0.1:5432:5432',
    '-e', 'POSTGRES_USER=token_center', '-e', 'POSTGRES_PASSWORD', '-e', 'POSTGRES_DB=token_center_test',
    'postgres:16-alpine', '-c', 'max_connections=300'], { POSTGRES_PASSWORD: pgpass });
  run('docker', ['run', '-d', '--name', 'image-e2e-history', '-p', '127.0.0.1:8123:8123',
    '-e', 'CLICKHOUSE_SKIP_USER_SETUP=1', 'clickhouse/clickhouse-server:25.8']);
  await until(async () => {
    try {
      const response = await fetch('http://127.0.0.1:8123/', { method: 'POST', body: 'SELECT 1',
        redirect: 'error', signal: AbortSignal.timeout(3000) });
      return response.ok && (await response.text()).trim() === '1';
    }
    catch { return false; }
  });
  run('docker', ['run', '-d', '--name', 'image-e2e-rustfs', '-p', '127.0.0.1:19000:9000', '--memory', '1g',
    '-e', 'RUSTFS_ACCESS_KEY', '-e', 'RUSTFS_SECRET_KEY', '-e', 'RUSTFS_ADDRESS=:9000',
    '-e', 'RUSTFS_CONSOLE_ENABLE=false', '-e', 'RUSTFS_OBS_LOG_DIRECTORY=', '--entrypoint', '/usr/bin/rustfs',
    'rustfs/rustfs:1.0.4@sha256:ed9210d6411d77ffceb70d94b964a3cb7d225983368bc25bebe01e995293dcc2', '/data'],
    { RUSTFS_ACCESS_KEY: access, RUSTFS_SECRET_KEY: password });
  await until(() => {
    // The image's temporary init server may already answer on its Unix socket.
    try { return run('psql', ['-h', '127.0.0.1', '-U', 'token_center', '-d', 'token_center_test', '-XqAtc', 'SELECT 1'],
      { PGPASSWORD: pgpass, PGCONNECT_TIMEOUT: '3' }).toString().trim() === '1'; }
    catch { return false; }
  });
  for (const bucket of allStores) {
    await until(() => { try { s3(bucket, '', true); return true; } catch { return false; } });
  }
  log({ dependenciesReadyMs: Math.round(performance.now() - started), pg: true, clickhouse: true, stores: allStores.length });
}

let frozen = false, interruptExcept = '', rejectedCoverage = 0, invalid = 0;
const withheld = new Set<string>();
let inFlight = 0;
const terminalIo: Record<string, number> = {};
const attempts = { any: 0, put: 0, copy: 0, probe: 0, post: 0, delete: 0 };
const rawActions: { key: string; method: string; conditional: boolean; status: number }[] = [];
const successful: { bucket: string; key: string; method: string; frozen: boolean; at: number; upload: string | null }[] = [];
const relay = createObjectProxy();
const cacheReads: { key: string; bytes: number; hash: string; at: number }[] = [];
let rejected: { key: string; upload: string; at: number } | undefined;
const standardRelay = createObjectProxy({
  denyFrozen: true,
  observeRead(path, response) {
    const key = decodeURIComponent(path.split('?')[0]!).slice(cache.length + 2);
    if (!path.startsWith(`/${cache}/`) || !/^staging\/proxy\/[a-f0-9-]{36}\/response\//.test(key)) return;
    const hash = createHash('sha256');
    let bytes = 0;
    response.on('data', (data: Buffer) => { bytes += data.length; hash.update(data); });
    response.once('end', () => cacheReads.push({ key, bytes, hash: hash.digest('hex'), at: Date.now() }));
  },
  rejectCompletion(path) {
    if (phase !== 'fault-compressed' || rejected || !path.startsWith(`/${active}/`)) return false;
    const url = new URL(path, endpoint);
    const key = decodeURIComponent(url.pathname).slice(active.length + 2);
    const upload = url.searchParams.get('uploadId');
    if (!upload || !/^tenants\/[a-f0-9-]+\/cas\/v1\/blake3\/[a-f0-9]{2}\/[a-f0-9]{64}\.mtcz1$/.test(key)) return false;
    rejected = { key, upload, at: Date.now() };
    return true;
  },
});
async function audit(action: 'markers' | 'seed' | 'config' | 'verify', role?: Role) {
  // Separate process: its signed marker GETs need the live event loop here.
  const child = spawn(process.execPath, ['tests/ops/image-e2e/root-audit.ts', action], {
    env: { ...safeEnv, GITHUB_ACTIONS: 'true', IMAGE_ROOT_AUDIT: 'true', E2E_S3_PASSWORD: password,
      LAB_COMPRESSION: String(compression), LAB_PID: role ? String(processes.get(role)?.pid) : '', LAB_ROLE: role, RUNNER_TEMP: process.env.RUNNER_TEMP },
    stdio: ['ignore', 'inherit', 'ignore'], timeout: 120000,
  });
  assert.deepEqual(await once(child, 'exit'), [0, null]);
}
const fence = createServer((req, res) => {
  const method = req.method ?? '';
  const deny = (status: number) => { req.resume(); res.writeHead(status); res.end(); };
  if (frozen && method === 'GET' && req.url === '/__test__/roots') {
    standardRelay.emit('request', req, res); return;
  }
  let path: string;
  try { path = decodeURIComponent((req.url ?? '').split('?')[0]!); }
  catch { invalid++; return deny(403); }
  const [, bucket, ...parts] = path.split('/');
  if (!bucket || !allStores.includes(bucket) || parts.includes('..') || req.headers.host !== '127.0.0.1:19001') {
    invalid++; return deny(403);
  }
  const key = parts.join('/');
  const markerRead = method === 'GET' && placement(key) === 'marker';
  const identified = !frozen || markerRead || meter.observe(req, bucket, key);
  if (frozen && (bucket === primary || bucket === historical) && !['GET', 'HEAD'].includes(method)) {
    attempts.any++;
    if (method === 'PUT') attempts.put++;
    if (method === 'POST') attempts.post++;
    if (method === 'DELETE') attempts.delete++;
    if (req.headers['x-amz-copy-source']) attempts.copy++;
    if (key.includes('readiness/')) attempts.probe++;
    // Include even denied operations in the root audit's independent meter.
    standardRelay.emit('request', req, res); return;
  }
  if (!identified) { invalid++; return deny(403); }
  if (interruptExcept && key !== interruptExcept && bucket === primary && method === 'PUT' && key.endsWith('-coverage.json')) {
    rejectedCoverage++;
    withheld.add(key);
    return deny(403);
  }
  const upload = method === 'POST' || method === 'DELETE' ? new URL(req.url!, endpoint).searchParams.get('uploadId') : null;
  inFlight++;
  res.once('close', () => { inFlight--; });
  res.once('finish', () => {
    if (res.statusCode >= 200 && res.statusCode < 300) successful.push({ bucket, key, method, frozen, upload, at: Date.now() });
    if (key.includes('terminal-receipt') && ['PUT', 'GET', 'HEAD', 'DELETE'].includes(method)) {
      const label = `${method}:${res.statusCode}`;
      terminalIo[label] = (terminalIo[label] ?? 0) + 1;
    }
    if (key.includes('/raw/v1/') || key.includes('/retired-') || key.endsWith('-coverage.json')) {
      rawActions.push({ key, method, conditional: Boolean(req.headers['if-match']), status: res.statusCode });
    }
  });
  (frozen ? standardRelay : relay).emit('request', req, res);
});
function pushes(bucket: string, path: string, after: boolean) {
  return successful.filter(e => e.frozen === after && e.bucket === bucket && e.key.includes(path)
    && (e.method === 'PUT' || e.method === 'POST')).length;
}
function inventory(bucket: string) {
  const xml = s3(bucket, '?list-type=2').toString();
  assert(xml.includes('<IsTruncated>false</IsTruncated>'));
  return [...xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)].map(m => m[1]).sort();
}
const identity = (bucket: string) => blake3(Buffer.from(JSON.stringify(['mtc-training-s3-v1', endpoint, bucket, 'us-east-1'])));
function backend(name: string, bucket: string) {
  return { [`${name}_ENDPOINT`]: endpoint, [`${name}_BUCKET`]: bucket,
    [`${name}_REGION`]: 'us-east-1', [`${name}_ACCESS_KEY`]: access, [`${name}_SECRET_KEY`]: password,
    [`${name}_ALLOW_HTTP`]: 'true' };
}
// Consume tracing locally. No raw log line, identifier, error text or URL leaves the pipe.
const diagnostics = () => ({ http: 'unknown', connections: -1, coverage: 0, original: 0,
  settled: 0, retired: 0, conversation: 0, terminal: 0, spool: 0, workerDeadline: 0, otherWarnings: 0 });
let drain = diagnostics();
function observe(child: ChildProcess, events: ReturnType<typeof diagnostics>) {
  createInterface({ input: child.stdout! }).on('line', line => {
    let record;
    try { record = JSON.parse(line); } catch { return; }
    const fields = record?.fields;
    if (fields?.event === 'http_shutdown_drain' &&
        ['started', 'progress', 'completed'].includes(fields.phase) && Number.isSafeInteger(fields.active_connections)) {
      events.http = fields.phase;
      events.connections = fields.active_connections;
      log({ httpDrain: events.http, connections: events.connections });
    }
    if (fields?.message === 'terminal settlement acknowledged independently of receipt publication') events.settled++;
    if (fields?.message === 'terminal settlement acknowledged and receipt retired') events.retired++;
    if (record?.level !== 'WARN' && record?.level !== 'ERROR') return;
    switch (fields?.message) {
      case 'semantic coverage confirmation remains pending': events.coverage++; break;
      case 'shutdown retains request original pending durable recovery ACK': events.original++; break;
      case 'conversation archive remains pending independently of financial settlement': events.conversation++; break;
      case 'terminal settlement requires retry': events.terminal++; break;
      case 'durable archive retry pending': events.spool++; break;
      case 'worker shutdown deadline reached; aborting remaining roles': events.workerDeadline++; break;
      default: events.otherWarnings++;
    }
  });
}
async function start() {
  assert(!service && !delivery && processes.size === 0);
  if (frozen) {
    generation++;
    meter = roleMeter(processes);
    process.env.STANDARD_SPLIT = '1';
  }
  const staging_rollout = frozen ? 'standard' : 'writer';
  const defaults = frozen || historicalWriter
    ? { cas_backend_identity: identity(frozen ? active : historical), staging_backend_identity: identity(cache) }
    : { staging_backend_identity: identity(cache) };
  const env = {
    ...safeEnv, MTC_LISTEN: '127.0.0.1:18080', MTC_ALLOW_OAUTH_LOOPBACK: 'true',
    MTC_DATABASE_URL: `postgres://token_center:${pgpass}@127.0.0.1:5432/token_center_test`,
    MTC_SERVICE_TOKEN: token, MTC_KEY_PEPPER: pepper, MTC_ARCHIVE_BACKEND: 's3',
    MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED: String(compression),
    MTC_RESPONSES_REQUEST_SPOOL_PATH: spool,
    MTC_RUN_MIGRATIONS_ON_START: historicalWriter || frozen ? 'false' : 'true',
    MTC_REQUEST_HISTORY_URL: 'http://127.0.0.1:8123', MTC_DEFERRED_REQUEST_EVENTS: 'terminal',
    ...backend('MTC_S3', primary), ...backend('MTC_ARCHIVE_STAGING_S3', cache),
    ...(frozen ? { ...backend('MTC_ARCHIVE_OBJECT_S3', active), ...backend('MTC_ARCHIVE_HISTORICAL_OBJECT_S3', historical) }
      : historicalWriter ? backend('MTC_ARCHIVE_OBJECT_S3', historical) : {}),
    MTC_ARCHIVE_RESPONSE_WRITE_RULES: JSON.stringify({ version: 1, staging_rollout, defaults, rules: [] }),
  };
  drain = diagnostics();
  const launch = async (role: keyof typeof ports) => {
    const actual = frozen ? role : 'all';
    const started = performance.now();
    const child = spawn(binary, ['serve', '--role', actual], { stdio: ['ignore', 'pipe', 'ignore'], env: {
      ...env, MTC_LISTEN: `127.0.0.1:${ports[role]}`, MTC_RESPONSES_REQUEST_SPOOL_PATH: paths[role],
      ...(role === 'control' ? { MTC_TERMINAL_PROJECTION_ENABLED: 'false' } : {}),
    } });
    if (role === 'gateway') service = child;
    if (frozen) processes.set(role, child);
    observe(child, drain);
    let probes = 0, degraded = 0;
    await until(async () => {
      probes++;
      try {
        const r = await fetch(`http://127.0.0.1:${ports[role]}/readyz`, { redirect: 'error', signal: AbortSignal.timeout(5000) });
        const body = await r.json();
        if (body.status === 'degraded') degraded++;
        return r.status === 200 && body.status === 'ready' && body.checks?.database === 'ok' &&
          body.checks?.database_schema?.status === 'ok' && body.checks?.archive === 'ok';
      } catch { return false; }
    }, 180);
    log({ role: actual, generation, probes, degraded, readyMs: Math.round(performance.now() - started) });
    if (frozen) await audit('config', role);
  };
  await launch('gateway');
  if (!historicalWriter && !frozen) {
    const install = spawn(process.execPath, ['tests/ops/projector-delivery-reader/install.ts'], {
      env: { ...env, E2E_BINARY: binary, E2E_PG_PASSWORD: pgpass }, stdio: 'ignore', timeout: 180000,
    });
    assert.deepEqual(await once(install, 'exit'), [0, null]);
  }
  delivery = spawn(binary, ['request-history', 'deliver-incremental', '--enabled', '--page-size', '16'],
    { env, stdio: 'ignore' });
  if (frozen) {
    processes.set('history', delivery);
    await audit('config', 'history');
    await launch('control');
    await launch('worker');
  }
  log({ staging_rollout, generation, ready: true });
}
async function stop() {
  assert(service && service.exitCode === null && service.signalCode === null);
  const started = performance.now();
  const report = () => log({ stopMs: Math.round(performance.now() - started), drain, terminalIo, inFlight, rejectedCoverage });
  report();
  const checks = [2000, 10000, 30000].map(ms => setTimeout(report, ms));
  const done = once(service, 'exit', { signal: AbortSignal.timeout(90000) });
  try {
    const sent = service.kill('SIGTERM');
    assert.deepEqual(await done, [0, null]);
    assert(sent);
  } finally {
    for (const check of checks) clearTimeout(check);
    report();
  }
  service = undefined;
  processes.delete('gateway');
  if (frozen) {
    for (const role of ['control', 'worker'] as const) {
      const child = processes.get(role)!;
      assert(child.exitCode === null && child.signalCode === null);
      const began = performance.now();
      const done = once(child, 'exit', { signal: AbortSignal.timeout(90000) });
      assert(child.kill('SIGTERM'));
      assert.deepEqual(await done, [0, null]);
      processes.delete(role);
      log({ role, generation, stopMs: Math.round(performance.now() - began) });
    }
  }
  assert(delivery && delivery.exitCode === null && delivery.signalCode === null);
  const delivered = once(delivery, 'exit', { signal: AbortSignal.timeout(30000) });
  assert(delivery.kill('SIGTERM'));
  assert.deepEqual(await delivered, [0, null]);
  delivery = undefined;
  processes.delete('history');
  await until(() => inFlight === 0, 20);
  assert.equal(drain.workerDeadline, 0);
  if (frozen) {
    log({ generation, storageByRole: meter.report() });
    meter.verify();
    reports.push(meter.report());
  }
}

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
async function submit(legacyLarge = false, prepared?: Awaited<ReturnType<typeof prepareImageFixture>>, bytes = 0) {
  const fixture = prepared ?? await prepareImageFixture();
  if (bytes) {
    const { model } = JSON.parse(fixture.requestWire);
    fixture.requestWire = JSON.stringify({ model, input: fixture.messages, metadata: { session_id: fixture.session },
      stream: true, max_tokens: 1, benchmark: { mode: 'stream', bytes, chunk_bytes: 4096, delay_ms: 0 } });
  } else if (legacyLarge) {
    const wire = JSON.parse(fixture.requestWire);
    wire.benchmark.bytes = 272 * 1024;
    fixture.requestWire = JSON.stringify(wire);
  }
  const started = Date.now();
  const response = await fetch(`${url}/v1/${bytes ? 'responses' : 'chat/completions'}`, {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(60000), body: fixture.requestWire,
    headers: { authorization: `Bearer ${fixture.key}`, 'content-type': 'application/json',
      'x-mtc-conversation-id': fixture.session, 'accept-encoding': 'identity' },
  });
  assert.equal(response.status, 200);
  const id = response.headers.get('x-mtc-request-id')!;
  assert(uuid.test(id) && uuid.test(fixture.issued.key_id));
  let first = 0, size = 0;
  const chunks: Uint8Array[] = [];
  for await (const chunk of response.body!) {
    if (!chunk.length) continue;
    first ||= Date.now();
    size += chunk.length;
    assert(size < 32 * 1024 * 1024);
    chunks.push(chunk);
  }
  const eof = Date.now();
  assert(first && chunks.length);
  const body = Buffer.concat(chunks);
  if (!bytes) {
    verifyStream(body);
    if (legacyLarge) assert(body.length > 256 * 1024);
    verifySingleDispatch(`synthetic image e2e ${fixture.nonce}`);
  }
  return { fixture, id, body, retired: new Set<string>(), bytes, started, first, eof, compression };
}
type Sample = Awaited<ReturnType<typeof submit>>;
function state({ fixture, id }: Sample) {
  assert(uuid.test(id) && uuid.test(fixture.issued.key_id));
  const query = `BEGIN READ ONLY; SET LOCAL statement_timeout='3s';
    SELECT json_build_object('owner',o.lease_owner,'tenant',o.tenant_id,'projected',o.projected_at,
      'pending',COALESCE(o.semantic_payload_snapshot_json,o.semantic_snapshot_json)::json->'semantic_coverage_pending',
      'ack',COALESCE(o.semantic_payload_snapshot_json,o.semantic_snapshot_json)::json->'semantic_coverage_ack','leaf',v.leaf_node_hash,
      'usage',(SELECT count(*) FROM ledger_entries l WHERE l.source=r.reservation_id AND l.kind='usage'))
    FROM request_records r JOIN conversation_projection_outbox o
      ON o.request_id=r.id AND o.tenant_id=r.tenant_id AND o.key_id=r.key_id
    JOIN conversation_observations v ON v.request_id=r.id AND v.key_id=r.key_id
    JOIN conversation_clusters c ON c.id=v.cluster_id AND c.tenant_id=r.tenant_id
    WHERE r.id='${id}' AND r.key_id='${fixture.issued.key_id}'
      AND o.projected_at IS NOT NULL AND o.statistics_outcome='session_body'
      AND o.terminal_lease_owner IS NULL AND o.terminal_lease_expires_at IS NULL; ROLLBACK;`;
  const raw = run('docker', ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test', '-c', query]).toString().trim();
  return raw ? preciseJson(raw) : undefined;
}
async function waitAck(sample: Sample, pending = false) {
  const began = performance.now();
  let previous = '';
  await until(() => {
    const row = state(sample);
    const gate = !row ? 'waiting-projection' : !row.pending ? 'missing-publication'
      : row.owner === 'semantic-coverage-v2' ? 'coverage-pending'
      : row.owner === 'semantic-raw-retire-v1' ? 'retirement-pending'
      : !row.owner && row.ack ? 'acknowledged' : 'other';
    if (gate !== previous) { log({ gate, billedOnce: row?.usage === 1 }); previous = gate; }
    if (!row?.pending || row.usage !== 1) return false;
    return pending ? rejectedCoverage > 0 && row.owner === 'semantic-coverage-v2' && !row.ack
      : row.ack && (row.owner === 'semantic-raw-retire-v1' || row.owner === null);
  }, 180);
  const row = state(sample)!;
  assert.equal(row.pending.tenant_id, row.tenant);
  assert.equal(row.pending.request_id, sample.id);
  assert.match(String(row.pending.revision), /^[1-9]\d*$/);
  assert.match(row.leaf, /^[a-f0-9]{64}$/);
  assert.equal(row.usage, 1);
  if (pending) {
    assert.equal(row.owner, 'semantic-coverage-v2');
    assert.equal(row.ack, null);
  } else {
    assert(row.owner === 'semantic-raw-retire-v1' || row.owner === null);
    assert.deepEqual(row.ack.publication, row.pending);
    assert.equal(row.ack.leaf_node_hash, row.leaf);
    assert.equal(row.ack.projected_at, row.projected);
  }
  log({ pending, coverageWaitMs: Math.round(performance.now() - began) });
  return row;
}

const overlay = 'archive-primary/v1/';
function locations(sample: Sample, row: Record<string, any>) {
  const prefix = `tenants/${row.tenant}/semantic/v2/requests/${sample.id}/${row.pending.revision}`;
  return { root: prefix + '.json', proof: prefix + '-coverage.json' };
}
function publication(sample: Sample, row: Record<string, any>, kind: string) {
  const { root } = locations(sample, row);
  // Writer mode keeps the logical publication in legacy, but the second
  // writer's content is qualified by the historical backend's identity.
  const bucket = kind === 'new' ? active : kind === 'interrupted' ? historical : primary;
  const published = preciseJson(s3(kind === 'new' ? active : primary, (kind === 'new' ? overlay : '') + root).toString());
  assert.deepEqual(published, row.pending);
  const ref = published.manifest;
  assert.match(ref.blake3_digest, /^[0-9a-f]{64}$/);
  const qualified = bucket === primary ? '' : `stores/training/${identity(bucket)}/`;
  const path = `tenants/${row.tenant}/cas/v1/blake3/${ref.blake3_digest.slice(0, 2)}/${ref.blake3_digest}`;
  assert.equal(ref.object_locator, qualified + path);
  const bytes = s3(bucket, path);
  assert.equal(bytes.length, ref.size_bytes);
  assert.equal(blake3(bytes), ref.blake3_digest);
  const manifest = preciseJson(bytes.toString());
  assert.equal(manifest.tenant_id, row.tenant);
  assert.equal(manifest.request_id, sample.id);
  assert.equal(manifest.revision, published.revision);
  assert.equal(manifest.semantic_head.node_hash, row.leaf);
  assert.equal(manifest.coverage.observed_terminal, true);
  assert.equal(manifest.coverage.projection_state, 'complete');
  assert.deepEqual(manifest.coverage.gaps, []);
  for (const side of ['request', 'response']) {
    const raw = manifest.raw_sources[side];
    const data = side === 'request' ? Buffer.from(sample.fixture.requestWire) : sample.body;
    const digest = blake3(data);
    assert.equal(raw.size_bytes, data.length);
    assert.equal(raw.blake3_digest, digest);
    assert.equal(raw.object_locator, `${qualified}tenants/${row.tenant}/cas/v1/blake3/${digest.slice(0, 2)}/${digest}`
      + (raw.object_locator.endsWith('.mtcz1') ? '.mtcz1' : ''));
    if (sample.bytes && side === 'response') {
      assert.equal(raw.object_locator.endsWith('.mtcz1'), sample.compression);
    }
  }
  return manifest;
}
async function verify(sample: Sample, kind: 'old' | 'interrupted' | 'new') {
  const { fixture, id, body } = sample;
  const deadline = performance.now() + 180_000;
  const row = await waitAck(sample);
  await history([sample]);
  const { proof } = locations(sample, row);
  const manifest = publication(sample, row, kind);
  const receipt = preciseJson(s3(kind === 'old' ? primary : active, (kind === 'old' ? '' : overlay) + proof).toString());
  assert.equal(receipt.format_version, 2);
  assert.deepEqual(receipt.publication, row.pending);
  assert.deepEqual(receipt.binding, { tenant_id: row.tenant, request_id: id, projected_at: row.projected, node_hash: row.leaf });
  assert.deepEqual(receipt.coverage, manifest.coverage);
  assert.deepEqual(receipt.raw_sources, manifest.raw_sources);
  // Active history enriches frozen details only after both exact raw sources
  // retire. The authorized conversation reader is independently bound now.
  const revision = String(row.pending.revision);
  const { matched, sessionStatus } = await matchingSession(fixture, { waveSnapshot: true }, id);
  assert.equal(sessionStatus, 200);
  const expected = sample.bytes ? [{ role: 'user', text: fixture.messages[0]!.content },
    { role: 'assistant', text: 'x'.repeat(sample.bytes) }] : expectedContents(fixture, body);
  await verifyPublishedContents(fixture.http, fixture.key, matched[0]!, id, revision, expected, row.leaf);
  log({ kind, verifiedCoverage: true, ledgerCount: row.usage, semanticRevisionAndLeaf: true, exact: true });
  await verifyRaw(sample, revision, row.leaf, deadline);
  verifySingleDispatch(`synthetic image e2e ${fixture.nonce}`);
  // A protected source can retire between generations, never the converse.
  const { owner, ...binding } = row;
  return binding;
}

// Record only gate booleans and operation/status counts, never locators or payloads.
function protection(sample: Sample) {
  const id = sample.id;
  assert(uuid.test(id) && uuid.test(sample.fixture.issued.key_id));
  const query = `BEGIN READ ONLY; SET LOCAL statement_timeout='3s';
    SELECT json_build_object(
      'retirementPending',COALESCE(o.lease_owner='semantic-raw-retire-v1',false),
      'cleared',o.lease_owner IS NULL AND o.lease_expires_at IS NULL,
      'retried',o.lease_expires_at IS NOT NULL,
      'shadow',o.semantic_snapshot_json::jsonb #>> '{historical_retirement_ack_v1,shadow_target}' IS NOT NULL,
      'reviewed',o.semantic_snapshot_json::jsonb #>> '{historical_retirement_ack_v1,reviewed}' IS NOT NULL,
      'spooling',EXISTS(SELECT 1 FROM request_archive_spools WHERE request_id=o.request_id
         AND (state IN ('capturing','pending','uploading') OR lease_owner IS NOT NULL))
        OR EXISTS(SELECT 1 FROM response_archive_spools WHERE request_id=o.request_id
         AND (state IN ('capturing','pending','uploading') OR lease_owner IS NOT NULL)),
      'writing',EXISTS(SELECT 1 FROM archive_staging_attempts WHERE owner_id=o.request_id AND state='writing'),
      'protected',EXISTS(SELECT 1 FROM archive_staging_attempts WHERE owner_kind='proxy_request'
         AND owner_id=o.request_id AND historical_retirement IS NOT NULL AND historical_retirement NOT LIKE 'verified:%'))
    FROM conversation_projection_outbox o WHERE o.request_id='${id}' AND o.key_id='${sample.fixture.issued.key_id}';
    ROLLBACK;`;
  return preciseJson(run('docker', ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test', '-c', query]).toString().trim());
}

async function verifyRaw(sample: Sample, revision: string, leaf: string, deadline: number) {
  const { id, fixture, body, retired } = sample;
  const read = (suffix = '') => fixture.http.request(`/self/v1/requests/${id}${suffix}`, 'GET', undefined, fixture.key);
  let previous = '';
  await until(async () => {
    const flags = protection(sample);
    const gate = flags.cleared ? 'retired' : flags.protected ? 'protected' : 'retiring';
    if (previous !== gate) { log({ gate, ...flags }); previous = gate; }
    assert(flags.retirementPending || flags.cleared);
    if (gate === 'retiring') return false;
    assert.equal(flags.protected, !flags.cleared);
    if (!flags.cleared) assert.equal(retired.size, 0);
    const response = await read();
    assert.equal(response.status, 200);
    const detail = object(response.raw);
    assert.equal(detail.request_id, id);
    assert(detail.completed_at && detail.archive_complete === true);
    assert.equal(detail.usage.tokens.input_tokens, 2);
    assert.equal(detail.usage.tokens.output_tokens, 1);
    if (detail.semantic_archive != null || flags.cleared) {
      assert(detail.semantic_archive);
      assert.equal(detail.semantic_archive.manifest_revision, revision);
      assert.equal(detail.semantic_archive.semantic_head.node_hash, leaf);
    }
    if (flags.cleared) assert(bothSidesRetired(detail));
    for (const side of ['request', 'response']) {
      assert.equal(detail.archive[side].complete, true);
      try {
        const raw = await read(`/archive/${side}`);
        assert(!flags.cleared && !retired.has(side));
        assert.notEqual(detail.archive[side].reason, 'raw_retired_semantic_archive');
        assert.equal(raw.status, 200);
        assert.deepEqual(raw.raw, side === 'request' ? Buffer.from(fixture.requestWire) : body);
      } catch (error) {
        if (!(error instanceof HttpFailure && error.status === 409 && error.code === 'archive_content_unavailable'
          && error.reason === 'raw_retired_semantic_archive')) throw error;
        retired.add(side);
        // A hold released during the HTTP reads must pass the entire retired
        // contract on a fresh observation. Never accept a mixed pair.
        if (!flags.cleared) { assert(!protection(sample).protected); return false; }
      }
    }
    if (!flags.cleared && !protection(sample).protected) return false;
    log({ detailAuthority: detail.semantic_archive != null, rawExact: 2 - retired.size, retired409: retired.size });
    return true;
  }, Math.max(0, deadline - performance.now()) / 1000);
}

function retirement(sample: Sample, kind: string, expected: Record<string, any>) {
  const { id } = sample;
  const flags = protection(sample);
  const actions: Record<string, number> = {};
  for (const event of rawActions) {
    if (!event.key.includes(`/${id}/`)) continue;
    const path = event.key.includes('/raw/v1/') ? 'raw' : event.key.includes('/retired-') ? 'fence' : 'coverage';
    const label = `${path}:${event.method}:${event.conditional ? 'if-match:' : ''}${event.status}`;
    actions[label] = (actions[label] ?? 0) + 1;
  }
  const { owner, ...binding } = state(sample)!;
  assert.deepEqual(binding, expected);
  const pending = owner === 'semantic-raw-retire-v1';
  assert(pending || owner === null);
  assert.equal(flags.retirementPending, pending);
  log({ kind, ...flags, actions });
  // On the active reader, a past shadow/review ACK alone is not a hold.
  // Require the unverified staging obligation as well as both physical roots.
  assert.equal(pending, flags.protected);
  assert.equal(flags.cleared, !pending);
  assert.equal(sample.retired.size, pending ? 0 : 2);
  if (flags.spooling || flags.writing) assert(pending);
  if (!pending) {
    assert(!flags.retried);
    fixtureIdentity(id, sample.fixture.issued.key_id);
  }
  const { tenant, leaf, pending: publicationRef } = binding;
  const manifest = publication(sample, binding, kind);
  const hex = BigInt(publicationRef.revision).toString(16).padStart(32, '0');
  const generation = `${hex.slice(0,8)}-${hex.slice(8,12)}-${hex.slice(12,16)}-${hex.slice(16,20)}-${hex.slice(20)}`;
  const roots = frozen ? [[active, overlay], [historical, overlay], [primary, '']] : [[primary, '']];
  const metadata = (key: string) => {
    for (const [bucket, prefix] of roots) {
      const result = run('curl', ['-sS', '--max-time', '12', '--aws-sigv4', 'aws:amz:us-east-1:s3',
        '--user', `${access}:${password}`, '-w', '%{http_code}',
        `http://127.0.0.1:19000/${bucket}/${prefix}${key}`]).toString();
      if (result.endsWith('404')) continue;
      assert(result.endsWith('200'));
      return preciseJson(result.slice(0, -3));
    }
    return null;
  };
  let references = 0;
  for (const side of ['request', 'response']) {
    const raw = metadata(`tenants/${tenant}/raw/v1/${id}/${side}.json`);
    const marker = metadata(`tenants/${tenant}/semantic/v2/requests/${id}/retired-${side}.json`);
    const source = manifest.raw_sources[side];
    if (!pending) {
      assert(sample.retired.has(side));
      assert.deepEqual(marker, { format_version: 1, tenant_id: tenant, request_id: id, side, source,
        semantic_revision: publicationRef.revision, semantic_leaf: leaf, release_generation: generation });
      assert.deepEqual(raw, { format_version: 1, retired: true, release_generation: generation });
    } else {
      assert.equal(marker, null);
      assert.deepEqual(raw, source);
      references++;
    }
  }
  log({ kind, references, verifiedLogicalMarkers: 2 - references, retirementOutstanding: pending });
  return pending;
}

// LIST size is the sum of completed object lengths, not filesystem blocks,
// incomplete multipart storage, a capacity forecast, or cumulative traffic.
function sizes() {
  return [cache, active].map(bucket => inventory(bucket).reduce((sum, entry) => {
    const bytes = Number(entry!.match(/<Size>(\d+)<\/Size>/)?.[1]);
    assert(Number.isSafeInteger(bytes));
    return sum + bytes;
  }, 0));
}
async function group(fault = false) {
  phase = fault ? 'fault-compressed' : compression ? 'compression-on' : 'compression-off';
  const plan = fault ? [[0, large]] : [[0, large], [1, large], [2, large], [25, small], [100, small]];
  const fixtures = [];
  for (const _ of plan) fixtures.push(await prepareImageFixture());
  const before = sizes();
  const samples = await Promise.all(plan.map(async ([offset, bytes], lane) => {
    if (offset) await delay(offset);
    return submit(false, fixtures[lane], bytes);
  }));
  assert.equal(new Set(samples.map(x => x.id)).size, plan.length);
  const times = await projection(samples);
  for (const [lane, sample] of samples.entries()) {
    log({ measured: true, lane, compression, fault, textBytes: sample.bytes, rawBytes: sample.body.length,
      startOffsetMs: sample.started - samples[0]!.started, firstBodyMs: sample.first - sample.started,
      streamMs: sample.eof - sample.started, eofToProjectionMs: times.get(sample.id)! - sample.eof });
  }
  // Neither verification hashes nor semantic HTTP reads run during the timed window.
  const results = [];
  for (const [lane, sample] of samples.entries()) {
    checkStream(sample.body, sample.bytes);
    const binding = await verify(sample, 'new');
    assert.equal(binding.projected, times.get(sample.id));
    assert(binding.projected >= sample.started && binding.projected <= Date.now());
    const hash = sha256(sample.body);
    const stages = cacheReads.filter(r => r.key.startsWith(`staging/proxy/${sample.id}/response/`)
      && r.bytes === sample.body.length && r.hash === hash);
    assert(stages.length > 0 && stages.every(r => !r.key.endsWith('.mtcz1') && pushes(cache, r.key, true) > 0));
    const digest = blake3(sample.body);
    const path = `tenants/${binding.tenant}/cas/v1/blake3/${digest.slice(0, 2)}/${digest}`;
    const key = path + (compression ? '.mtcz1' : '');
    const commits = successful.filter(e => e.bucket === active && e.key === key && e.method === 'POST' && e.upload);
    assert.equal(commits.length, 1);
    const committed = commits[0]!;
    assert(stages[0]!.at <= committed.at);
    if (fault) {
      assert(rejected && rejected.key === key && rejected.upload !== committed.upload);
      assert(stages.length >= 2 && stages[0]!.at <= rejected.at && stages.at(-1)!.at >= rejected.at);
      assert(successful.some(e => e.bucket === active && e.key === key && e.method === 'DELETE'
        && e.upload === rejected!.upload && e.at >= rejected!.at));
      assert(rejected.at <= committed.at);
    }
    log({ lane, compression, fault, eofToCasMs: committed.at - sample.eof, cacheFullReads: stages.length,
      matchedCacheBytes: stages[0]!.bytes, abortedFailedUpload: fault, retryAfter403: fault, casCompletions: commits.length });
    results.push({ sample, binding, path, key, digest, fault, lane });
  }
  const after = sizes();
  log({ compression, fault, requests: samples.length, cacheObjectDelta: after[0]! - before[0]!,
    activeObjectDelta: after[1]! - before[1]! });
  return results;
}

async function handoff() {
  await dependencies();
  await audit('markers');
  fence.listen(19001, '127.0.0.1');
  await once(fence, 'listening');
  phase = 'writer-start';
  await start();
  phase = 'old-session';
  const old = await submit(true);
  const previous = await verify(old, 'old');
  phase = 'stop-legacy';
  await stop();
  retirement(old, 'old', previous);
  phase = 'start-historical';
  historicalWriter = true;
  await start();
  phase = 'withhold-coverage';
  interruptExcept = locations(old, previous).proof;
  const pending = await submit();
  const obligation = await waitAck(pending, true);
  phase = 'stop-writer';
  await stop();
  assert.deepEqual(state(pending), obligation);
  const { proof } = locations(pending, obligation);
  assert.deepEqual([...withheld], [proof]);
  publication(pending, obligation, 'interrupted');
  const oldObjects = inventory(primary), historyObjects = inventory(historical);
  assert(oldObjects.length > 0 && !oldObjects.some(x => x!.includes(proof)));
  assert(historyObjects.length > 0);
  assert.equal(inventory(active).length, 1); // only the original routing marker
  log({ stopped: true, withheld: rejectedCoverage, persistedObligation: true,
    oldCount: oldObjects.length, historicalCount: historyObjects.length });

  frozen = true;
  interruptExcept = '';
  phase = 'inventory-baseline';
  await audit('seed');
  phase = 'standard-start';
  await start();
  phase = 'recover-coverage';
  const recovered = await verify(pending, 'interrupted');
  assert.deepEqual(recovered.pending, obligation.pending);
  assert.equal(recovered.projected, obligation.projected);
  assert.equal(recovered.leaf, obligation.leaf);
  phase = 'old-read';
  assert.deepEqual(await verify(old, 'old'), previous);
  const off = await group();
  phase = 'switch-compression';
  await stop();
  compression = true;
  await start();
  assert.deepEqual(await verify(pending, 'interrupted'), recovered);
  assert.deepEqual(await verify(old, 'old'), previous);
  const on = await group();
  assert.deepEqual(on.map(s => s.sample.body.length), off.map(s => s.sample.body.length));
  const extra = await group(true);
  assert(rejected);
  const measured = [...off, ...on, ...extra];
  const { sample: fresh, binding: current } = on[0]!;
  const all = [old, pending, ...measured.map(x => x.sample)];
  assert.equal(new Set(all.map(x => x.fixture.issued.key_id)).size, 13);
  assert.equal(new Set(all.map(x => x.id)).size, 13);
  phase = 'cache-cleanup';
  await cleanup(measured.map(x => x.sample));
  phase = 'before-restart';
  const baseline = await business(all, phase);
  phase = 'restart-standard';
  await stop();
  const restart = successful.length;
  await start();
  for (const [sample, kind, row] of [[old, 'old', previous], [pending, 'interrupted', recovered]] as const) {
    phase = `restart-read-${kind}`;
    assert.deepEqual(await verify(sample, kind), row);
  }
  phase = 'restart-read-responses';
  for (const { sample, binding } of measured) {
    assert.deepEqual(await verify(sample, 'new'), binding);
  }
  phase = 'after-restart';
  assert.deepEqual(await business(all, phase), baseline);
  phase = 'stop-standard';
  await stop();
  phase = 'audit';
  assert.deepEqual(await business(all, 'stopped'), baseline);
  const observed = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n').map(l => JSON.parse(l).marker_sha256);
  assert.deepEqual(observed.sort(), all.map(x => sha256(`synthetic image e2e ${x.fixture.nonce}`)).sort());
  await audit('verify');
  const response = await fetch(`${endpoint}/__test__/roots`, { signal: AbortSignal.timeout(3000) });
  assert(response.ok && reports.length === 3);
  const { traffic } = await response.json();
  for (const store of stores) {
    const totals = reports.flatMap(report => Object.values(report.counts).map(row => row[store]!));
    assert.equal(totals.reduce((sum, cell) => sum + cell.reads, 0), traffic[store].reads);
    assert.equal(totals.reduce((sum, cell) => sum + cell.writes, 0), traffic[store].writes);
  }
  const target = locations(fresh, current);
  const counts = {
    oldCacheStage: pushes(cache, `staging/proxy/${old.id}/`, false),
    newStage: pushes(cache, `staging/proxy/${fresh.id}/`, true),
    cacheReady: pushes(cache, 'readiness/', true),
    newReadiness: pushes(active, `${overlay}readiness/`, true),
    newRoot: pushes(active, overlay + target.root, true),
    newCoverage: pushes(active, overlay + target.proof, true),
    resumedCoverage: pushes(active, overlay + proof, true),
    oldRead: successful.slice(restart).filter(e => e.bucket === primary && e.method === 'GET'
      && e.key.startsWith(`tenants/${previous.tenant}/cas/v1/`)).length,
    historyRead: successful.slice(restart).filter(e => e.bucket === historical && e.method === 'GET'
      && e.key.startsWith(`tenants/${recovered.tenant}/cas/v1/`)).length,
    newRead: successful.slice(restart).filter(e => e.bucket === active && e.method === 'GET'
      && e.key.startsWith(`tenants/${current.tenant}/cas/v1/`)).length,
  };
  log({ ...counts, bothOldInventoriesUnchanged: true, attempts, invalid });
  assert.equal(invalid, 0);
  assert.equal(attempts.any, 0);
  assert(Object.values(counts).every(n => n > 0));
  const outstanding = [
    retirement(old, 'old', previous),
    retirement(pending, 'interrupted', recovered),
    ...measured.map(({ sample, binding }) => retirement(sample, 'new', binding)),
  ].filter(Boolean).length;
  phase = 'physical-cas';
  const objects = inventory(active);
  const scratch = inventory(cache);
  const totals = { plain: 0, compressed: 0 };
  for (const { sample, path, key, digest, fault, lane } of measured) {
    const stored = s3(active, key);
    const copies = objects.filter(entry => entry!.includes(`<Key>${path}</Key>`) || entry!.includes(`<Key>${path}.mtcz1</Key>`));
    assert.equal(copies.length, 1);
    assert(copies[0]!.includes(`<Key>${key}</Key>`) && copies[0]!.includes(`<Size>${stored.length}</Size>`));
    checkObject(stored, sample.body, digest, sample.compression);
    const residual = scratch.filter(item => item!.includes(`<Key>staging/proxy/${sample.id}/response/`));
    const cacheBytes = residual.reduce((sum, item) => sum + Number(item!.match(/<Size>(\d+)<\/Size>/)?.[1]), 0);
    assert(Number.isSafeInteger(cacheBytes));
    if (!protection(sample).protected) assert.equal(residual.length, 0);
    if (!fault) totals[sample.compression ? 'compressed' : 'plain'] += stored.length;
    log({ lane, fault, compression: sample.compression, responseCasBytes: stored.length, rawBytes: sample.body.length,
      exactRawStream: true, singleFormat: true, remainingCacheObjects: residual.length, remainingCacheBytes: cacheBytes });
  }
  assert(totals.compressed > 0 && totals.compressed < totals.plain);
  log({ standardHandoffVerified: true, exactSessionsAfterRestart: all.length, coverageRecovery: true,
    off: off.length, on: on.length, compressedRetry: true, fiveResponseCasBytes: totals,
    historyFinal: baseline.length, usageCharges: all.length, retirementOutstanding: outstanding, deletionAuthorized: false });
}

try { await handoff(); }
catch (error) {
  const line = error instanceof Error ? error.stack?.match(/(?:frozen-reader|standard-history|compression|burst|image-contract|retirement-contract)\.ts:\d+:\d+/)?.[0] : undefined;
  log({ accepted: false, line, generation, storageByRole: meter.report(), status: error instanceof HttpFailure ? error.status : undefined,
    attempts, invalid, rejectedCoverage, serviceExit: service?.exitCode,
    oldReady: pushes(primary, 'readiness/', false), oldCache: pushes(cache, 'staging/', false),
    activeReady: pushes(active, 'readiness/', true), newCache: pushes(cache, 'staging/', true) });
  process.exitCode = 1;
} finally {
  // A failed assertion is not a source handoff. Keep the fenced S3 path
  // alive while the gateway drains; never open the old buckets again.
  if (service && service.exitCode === null && service.signalCode === null) {
    assert.equal(process.exitCode, 1);
    if (!service.killed) {
      try { await stop(); }
      catch { log({ failedDrain: true, inFlight, attempts }); }
    }
    // A timed-out drain already failed the job. Do not repeat it, promote
    // a new writer, or let an unacknowledged child hide the original error.
    if (service && service.exitCode === null && service.signalCode === null) {
      const child = service;
      const exited = once(child, 'exit', { signal: AbortSignal.timeout(5000) });
      try {
        const sent = child.kill('SIGKILL');
        const [code, signal] = await exited;
        log({ failureCleanup: true, forced: sent, reaped: true, code, signal, attempts });
      } catch {
        log({ failureCleanup: true, reaped: false, attempts });
        child.stdout?.destroy();
        child.unref();
      }
    }
  }
  for (const role of ['control', 'worker', 'history'] as const) {
    const child = role === 'history' ? delivery : processes.get(role);
    if (!child || child.exitCode !== null || child.signalCode !== null) continue;
    process.exitCode = 1;
    const exited = once(child, 'exit', { signal: AbortSignal.timeout(30000) });
    child.kill(child.killed ? 'SIGKILL' : 'SIGTERM');
    try { await exited; } catch { child.kill('SIGKILL'); }
  }
  fence.close();
  fence.closeAllConnections();
}
