// Single-use hosted fixture. No caller-provided endpoints, customers or keys.
import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { client, HttpFailure, keyPolicy, object } from '../image-e2e/image-contract.ts';
import { pg, uuid } from './credential.ts';

const env = process.env;
assert(env.GITHUB_REF === 'refs/heads/experiment/saas-tenant-http-1230-q9iqL9p7'
  && env.GITHUB_EVENT_NAME === 'workflow_dispatch' && env.RUNNER_ENVIRONMENT === 'github-hosted'
  && env.GITHUB_RUN_ATTEMPT === '1' && env.SOURCE === 'ffc4530f1317be5c2a3e365e5847658d7ed94d4e'
  && env.FORMAL === '52758094012' && env.DIGEST === 'sha256:04b2d77e7919d68d61159d84f2e0c0bca6a96e934629102f960c5fffad2eb952'
  && env.SERVICE === 'ghcr.io/memeloop-online/memeloop-token-center'
  && env.E2E_SERVICE_TOKEN && env.E2E_PG_PASSWORD && env.E2E_KEY_PEPPER && env.E2E_S3_PASSWORD);
const http = client('http://127.0.0.1:18080', env.E2E_SERVICE_TOKEN);
const api = '/internal/v1', common = 'lab-common', extra = 'lab-private', origin = 'lab-origin';
const policy = { ...keyPolicy, enforcement_mode: 'prepaid', max_concurrency: 3 };
let tenants = 0, phase = 'boot', wrong = 0, duplicates = 0;
const log = (fields: object) => console.log(JSON.stringify({ tenants, phase, ...fields }));
const ms = (start: number) => Math.round((performance.now() - start) * 10) / 10;
const sql = (q: string) => execFileSync('docker', [...pg, `BEGIN READ ONLY; SET LOCAL statement_timeout='6s';
  ${q}; ROLLBACK;`], { encoding: 'utf8', timeout: 10000, stdio: 'pipe' }).trim();

function seed() {
  phase = 'cold-seed';
  const before = performance.now();
  const existing = Number(sql('SELECT count(*) FROM tenants'));
  assert(Number.isSafeInteger(existing) && existing < tenants - 15);
  const ddl = readFileSync(new URL('saas-seed.sql', import.meta.url), 'utf8');
  const args = ['exec', '-i', ...pg.slice(1, -1), '-v', 'VERBOSITY=verbose'];
  for (let first = existing + 1; first <= tenants - 15; first += 20000) {
    const last = Math.min(first + 19999, tenants - 15);
    try {
      execFileSync('docker', [...args, '-v', `first=${first}`, '-v', `last=${last}`,
        '-v', `policy=${JSON.stringify(policy)}`], { input: ddl, timeout: 120000, stdio: 'pipe' });
    } catch (err: any) {
      log({ sqlLine: Number(String(err?.stderr).match(/LINE (\d+):/)?.[1] ?? 0),
        sqlState: String(err?.stderr).match(/ERROR:\s+([A-Z0-9]{5}):/)?.[1], first, last });
      throw err;
    }
  }
  phase = 'statistics';
  execFileSync('docker', [...pg, `ANALYZE tenants,principals,credit_accounts,key_records,key_credentials,
    key_budget_state,account_usage_state,upstream_accounts,model_routes,model_route_upstream_accounts,routing_grants`],
    { timeout: 60000, stdio: 'pipe' });
  const size = sizes();
  assert.equal(size.total, tenants - 15);
  log({ existing, seedAndAnalyzeMs: ms(before), ...size });
}

function sizes() {
  return JSON.parse(sql(`SELECT json_build_object('total',(SELECT count(*) FROM tenants),
    'cold',(SELECT count(*) FROM tenants WHERE external_id LIKE 'cold-%'),
    'upstreams',(SELECT count(*) FROM upstream_accounts),'credentials',(SELECT count(*) FROM key_records),
    'routes',(SELECT count(*) FROM model_routes),'grants',(SELECT count(*) FROM routing_grants),
    'dbMiB',pg_database_size(current_database())/1048576)`));
}

const run = promisify(execFile);
async function monitor(stop: AbortSignal) {
  const rows: number[][] = [];
  do {
    const { stdout } = await run('docker', [...pg, `SELECT json_build_array(count(*),
      count(*) FILTER (WHERE state='active'),count(*) FILTER (WHERE wait_event_type='Lock'))
      FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend'
        AND pid<>pg_backend_pid() AND application_name<>'psql'`], { timeout: 5000 });
    rows.push(JSON.parse(stdout));
    await delay(200);
  } while (!stop.aborted);
  const peak = (i: number) => Math.max(...rows.map(x => x[i]!));
  return { samples: rows.length, pgClientsPeak: peak(0), pgActivePeak: peak(1), pgLockWaitPeak: peak(2),
    pgClientsMean: Math.round(10 * rows.reduce((s, x) => s + x[0]!, 0) / rows.length) / 10 };
}

// Each batch is bounded and reports request latency, not time spent in the client queue.
async function batch<A, B>(name: string, list: A[], act: (x: A, i: number) => Promise<B>) {
  phase = name;
  const start = performance.now(), times: number[] = [], out: B[] = [];
  for (let offset = 0; offset < list.length; offset += 5) {
    const results = await Promise.all(list.slice(offset, offset + 5).map(async (x, i) => {
      const at = performance.now();
      const result = await act(x, offset + i);
      times.push(ms(at));
      return result;
    }));
    out.push(...results);
  }
  times.sort((a,b) => a - b);
  const p = (n: number) => times[Math.ceil(times.length * n) - 1];
  log({ n: out.length, concurrency: Math.min(5, list.length), p50Ms: p(.5), p95Ms: p(.95),
    maxMs: p(1), wallMs: ms(start) });
  return out;
}

// Route and upstream credential must BOTH match the caller's expectation.
// The group shares the mock provider's request budget, not an invented MTC wallet.
type Up = { tag: string; secret: string; budget: number; hits: number; id: string; route: string; model: string };
type User = { tenant: string; principal: string; routes: Up[]; key: string; id: string; account: string; ids: string[] };
const providers = new Map<string, Up>();
const intended = new Map<string, Up>();
const seen = new Set<string>();
const mock = createServer(async (req, res) => {
  res.setHeader('content-type', 'application/json');
  if (req.method === 'GET' && req.url === '/prices') return void res.writeHead(404).end('{}');
  try {
    const [, tag, ...rest] = req.url!.split('/');
    const u = providers.get(tag!);
    assert(u && req.headers.authorization === `Bearer ${u.secret}`);
    if (req.method === 'GET' && rest.join('/') === 'v1/models') {
      res.end(JSON.stringify({ object: 'list', data: [{ id: origin, object: 'model' }] }));
      return;
    }
    assert(req.method === 'POST' && rest.join('/') === 'v1/chat/completions');
    const chunks: Buffer[] = [];
    for await (const part of req) chunks.push(part);
    const body = object(Buffer.concat(chunks)), marker = body.messages?.[0]?.content;
    assert(body.model === origin && !body.stream && intended.get(marker) === u);
    if (seen.has(marker)) { duplicates++; res.writeHead(409).end('{}'); return; }
    seen.add(marker);
    assert(++u.hits <= u.budget);
    res.end(JSON.stringify({ id: `chatcmpl-${randomUUID()}`, object: 'chat.completion', model: origin,
      created: Math.floor(Date.now() / 1000), usage: { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 },
      choices: [{ index: 0, message: { role: 'assistant', content: u.tag }, finish_reason: 'stop' }] }));
  } catch { wrong++; res.writeHead(400).end('{}'); }
});

async function provision() {
  const labs = Array.from({ length: 15 }, (_, i) => ({
    tenant: `lab-${randomUUID()}`, routes: Array.from({ length: i % 3 }, (_, j): Up => ({
      tag: randomUUID(), secret: randomUUID(), id: '', route: '', model: j ? extra : common,
      budget: j ? 1 : i % 3 === 2 ? 4 : 2, hits: 0,
    })),
  }));
  await batch('tenant', labs, async ({ tenant }) => {
    const r = await http.request(`${api}/tenant-management`, 'POST', { external_id: tenant });
    assert(r.status === 201 && object(r.raw).external_id === tenant && object(r.raw).status === 'active');
  });
  const edges = labs.flatMap(lab => lab.routes.map(u => ({ tenant: lab.tenant, u })));
  await batch('upstream', edges, async ({ tenant, u }) => {
    providers.set(u.tag, u);
    const created = await http.post(`${api}/upstreams`, { tenant_external_id: tenant,
      name: u.model, driver: 'http-json',
      config: { network_scope: 'private', base_url: `http://127.0.0.1:18082/${u.tag}` },
      credential: { type: 'api_key', value: u.secret } });
    assert(uuid.test(created.id));
    u.id = created.id;
  });
  await batch('discovery', edges, async ({ tenant, u }) => {
    const deadline = performance.now() + 30000;
    do {
      const r = await http.request(`${api}/upstreams/${u.id}/models?tenant_external_id=${tenant}`);
      const catalog = object(r.raw);
      if (catalog.status === 'ready') {
        assert.deepEqual(catalog.models.map((m: any) => m.id), [origin]);
        return;
      }
      await delay(250);
    } while (performance.now() < deadline);
    assert.fail('discovery');
  });
  await batch('route', edges, async ({ tenant, u }) => {
    const r = await http.post(`${api}/model-routes`, { tenant_external_id: tenant, public_model: u.model,
      upstream_model: origin, protocol: 'openai', priority: 0, upstream_account_ids: [u.id] });
    assert(uuid.test(r.id));
    u.route = r.id;
  });
  phase = 'price';
  for (const model of [common, extra, origin]) {
    await http.post(`${api}/prices/USD/${model}`, { input_per_million: '1', output_per_million: '1' });
  }
  const people = labs.flatMap(l => Array.from({ length: l.routes.length === 2 ? 2 : 1 }, (_, n) => ({
    tenant: l.tenant, principal: `person-${n}`, routes: l.routes.slice(0, n + 1), attempt: randomUUID(),
  })));
  const users = await batch('open', people, async ({ tenant, principal, routes, attempt }): Promise<User> => {
    const r = await http.request(`${api}/keys`, 'POST', { tenant_external_id: tenant,
      principal_external_id: principal, alias: principal, currency: 'USD', initial_balance: '1',
      policy, route_ids: routes.map(u => u.route) }, undefined, 20000, attempt);
    const issued = object(r.raw);
    assert(r.status === 201 && uuid.test(issued.key_id) && uuid.test(issued.account_id) && issued.key);
    return { tenant, principal, routes, key: issued.key, id: issued.key_id, account: issued.account_id, ids: [] };
  });
  assert.equal(new Set(users.map(x => x.id)).size, 20);
  assert.equal(new Set(users.map(x => x.account)).size, 20);
  assert.equal(new Set(users.map(x => x.key)).size, 20);
  await batch('models', users, async u => {
    const r = await http.request('/v1/models', 'GET', undefined, u.key);
    assert.equal(r.status, 200);
    assert.deepEqual(object(r.raw).data.map((m: any) => m.id).sort(), u.routes.map(x => x.model).sort());
  });
  return users;
}

type Receipt = { user: User; up: Up; id: string };
async function forward(users: User[]) {
  const main = users.filter(x => x.routes.length);
  const more = users.filter(x => x.routes.length === 2);
  const calls = [...main, ...main, ...more].map((u, i) => ({ user: u, up: u.routes[i < main.length * 2 ? 0 : 1]! }));
  const before = seen.size;
  const results = await batch('forward', calls, async ({ user, up }): Promise<Receipt> => {
    const marker = randomUUID();
    intended.set(marker, up);
    const r = await http.request('/v1/chat/completions', 'POST', { model: up.model, stream: false,
      max_tokens: 8, messages: [{ role: 'user', content: marker }] }, user.key, 20000);
    const id = r.headers.get('x-mtc-request-id');
    assert(id && uuid.test(id) && r.status === 200 && seen.has(marker));
    const reply = object(r.raw);
    assert.equal(reply.choices[0].message.content, up.tag);
    assert.equal(reply.usage.total_tokens, 3);
    user.ids.push(id);
    return { user, up, id };
  });
  assert.equal(new Set(results.map(r => r.id)).size, 35);
  assert.equal(seen.size - before, 35);
  assert(users.flatMap(x => x.routes).every(u => u.hits === u.budget));
  return results;
}

async function reconcile(users: User[], receipts: Receipt[]) {
  phase = 'prepaid';
  const start = performance.now();
  const ids = users.map(x => `'${x.account}'`).join(',');
  const rows = receipts.map(({ id, user, up }) =>
    `('${id}','${user.id}','${user.account}','${user.tenant}','${user.principal}','${up.route}','${up.id}')`);
  const query = `WITH expected(id,k,a,t,p,m,u) AS (VALUES ${rows.join(',')}),
    exact AS (
      SELECT r.id, v.id AS hold, l.id AS entry FROM expected x
      JOIN tenants t ON t.external_id=x.t
      JOIN principals p ON p.tenant_id=t.id AND p.external_id=x.p
      JOIN key_records k ON k.tenant_id=t.id AND k.id=x.k AND k.account_id=x.a AND k.principal_id=p.id
      JOIN request_records r ON r.id=x.id AND r.key_id=x.k AND r.tenant_id=t.id
        AND r.model_route_id=x.m AND r.upstream_account_id=x.u AND r.status_code=200
        AND r.completed_at IS NOT NULL AND r.cost_micros=3 AND r.input_tokens=2 AND r.output_tokens=1
      JOIN usage_reservations v ON v.id=r.reservation_id AND v.key_id=x.k AND v.account_id=x.a
        AND v.enforcement_mode='prepaid' AND v.status='settled' AND v.actual_micros=3
      JOIN ledger_entries l ON l.source=v.id AND l.account_id=x.a AND l.key_id=x.k AND l.kind='usage'
        AND l.amount_micros=-3 AND l.currency='USD' AND l.created_at=v.settled_at AND l.idempotency_key IS NULL
      JOIN key_budget_usage_events b ON b.usage_entry_id=l.id AND b.reservation_id=v.id
        AND b.account_id=x.a AND b.key_id=x.k AND b.amount_micros=3 AND b.settled_at=v.settled_at
      JOIN request_stats_facts f ON f.request_id=r.id AND f.created_at=r.created_at AND f.tenant_id=t.id
        AND f.key_id=x.k AND f.status_class='success' AND f.input_tokens=2 AND f.output_tokens=1 AND f.cost_micros=3
      WHERE (SELECT count(*) FROM request_events e WHERE e.tenant_id=t.id AND e.key_id=x.k
        AND e.request_id=r.id AND e.event_kind='finished' AND e.status_code=200)=1
    ) SELECT json_build_object('exact',count(*),'requests',count(DISTINCT id),'holds',count(DISTINCT hold),
      'entries',count(DISTINCT entry),
      'debits',(SELECT count(*) FROM ledger_entries WHERE account_id IN (${ids}) AND kind='usage'),
      'micros',(SELECT -sum(amount_micros) FROM ledger_entries WHERE account_id IN (${ids}) AND kind='usage'),
      'events',(SELECT count(*) FROM key_budget_usage_events WHERE account_id IN (${ids})),
      'balanced',(SELECT count(*) FROM credit_accounts a WHERE a.id IN (${ids}) AND a.reserved_micros=0
        AND a.available_micros=1000000-3*(SELECT count(*) FROM expected x WHERE x.a=a.id))) FROM exact`;
  let stats;
  do {
    stats = JSON.parse(sql(query));
    if (stats.exact === 35 && stats.balanced === 20) break;
    await delay(350);
  } while (ms(start) < 60000);
  log({ ...stats, settleAfterBatchMs: ms(start) });
  assert.deepEqual(stats, { exact: 35, requests: 35, holds: 35, entries: 35,
    debits: 35, micros: 105, events: 35, balanced: 20 });
  return stats;
}

async function byPerson(users: User[]) {
  await batch('self-usage', users, async u => {
    const { key_id, summary } = object((await http.request('/self/v1/stats', 'GET', undefined, u.key, 15000)).raw);
    const n = u.ids.length;
    assert(key_id === u.id && summary.total_requests === n && summary.successful_requests === n
      && summary.failed_requests === 0 && summary.pending_requests === 0);
    assert(summary.input_tokens === 2*n && summary.output_tokens === n);
    if (n) assert.equal(summary.total_cost, `0.00000${3*n}`);
  });
  await batch('self-requests', users, async u => {
    const r = await http.request('/self/v1/requests?limit=100', 'GET', undefined, u.key, 15000);
    const rows = JSON.parse(r.raw.toString());
    assert.deepEqual(rows.map((row: any) => row.request_id).sort(), [...u.ids].sort());
    assert(rows.every((row: any) => row.status_code === 200 && row.cost === '0.000003'
      && row.completed_at > 0 && row.credential_identity == null));
  });
  let siblings = 0;
  const denied = await batch('foreign-request', users, async u => {
    const other = users.find(v => v.tenant === u.tenant && v !== u && v.ids.length)
      ?? users.find(v => v.tenant !== u.tenant && v.ids.length)!;
    if (other.tenant === u.tenant) siblings++;
    assert(other.id !== u.id && uuid.test(other.ids[0]!));
    await assert.rejects(http.request(`/self/v1/requests/${other.ids[0]}`, 'GET', undefined, u.key, 10000),
      (err: unknown) => err instanceof HttpFailure && err.status === 404);
  });
  assert.equal(siblings, 10);
  // Negative traffic comes AFTER reading successful usage; it must never touch the mock.
  const noGrant = users.filter(u => !u.routes.length || (u.routes.length === 1
    && users.some(v => v !== u && v.tenant === u.tenant)));
  assert.equal(noGrant.length, 10);
  const statuses = await batch('no-grant', noGrant, async u => {
    const r = await fetch('http://127.0.0.1:18080/v1/chat/completions', { method: 'POST',
      redirect: 'error', signal: AbortSignal.timeout(15000),
      headers: { authorization: `Bearer ${u.key}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: u.routes.length ? extra : common, stream: false, max_tokens: 8,
        messages: [{ role: 'user', content: randomUUID() }] }) });
    const code = (await r.json()).error?.code;
    assert((r.status === 403 && code === 'forbidden')
      || (r.status === 503 && code === 'no_authorized_upstream_candidate'));
    return r.status;
  });
  return { crossDenied: denied.length, siblings, forbidden: statuses.filter(s => s === 403).length,
    noCandidate: statuses.filter(s => s === 503).length };
}

async function measure() {
  seed();
  const stop = new AbortController();
  const observed = monitor(stop.signal).catch(() => null);
  const started = performance.now();
  try {
    const users = await provision();
    const receipts = await forward(users);
    const { debits, micros } = await reconcile(users, receipts);
    const isolation = await byPerson(users);
    const wallMs = ms(started);
    stop.abort();
    const pools = await observed;
    assert(pools && pools.pgClientsPeak > 0);
    phase = 'totals';
    const final = sizes();
    assert.equal(final.total, tenants);
    const totals = JSON.parse(sql(`SELECT json_build_array(
      (SELECT count(*) FROM usage_reservations),
      (SELECT count(*) FROM ledger_entries WHERE kind='usage'),
      (SELECT count(*) FROM key_budget_usage_events))`));
    assert.deepEqual(totals, [seen.size, seen.size, seen.size]);
    assert(wrong === 0 && duplicates === 0 && intended.size === seen.size);
    phase = 'accepted';
    log({ ...final, ...pools, ...isolation, newTenants: 15, keys: users.length, forwarded: receipts.length,
      debits, micros, wrong, duplicates, wallMs });
  } finally { stop.abort(); await observed; }
}

try {
  await new Promise<void>((resolve, reject) => mock.once('error', reject).listen(18082, '127.0.0.1', resolve));
  const prices = 'http://127.0.0.1:18082/prices';
  const service = {
    MTC_LISTEN: '127.0.0.1:18080', MTC_ALLOW_OAUTH_LOOPBACK: 'true',
    MTC_PRICING_MODELS_DEV_URL: prices, MTC_PRICING_LITELLM_URL: prices, MTC_PRICING_OPENROUTER_URL: prices,
    MTC_DATABASE_URL: `postgres://token_center:${env.E2E_PG_PASSWORD}@127.0.0.1:5432/token_center_test`,
    MTC_KEY_PEPPER: env.E2E_KEY_PEPPER, MTC_SERVICE_TOKEN: env.E2E_SERVICE_TOKEN,
    MTC_ARCHIVE_BACKEND: 's3', MTC_S3_BUCKET: 'image-e2e', MTC_S3_ENDPOINT: 'http://127.0.0.1:19000',
    MTC_S3_REGION: 'us-east-1', MTC_S3_ALLOW_HTTP: 'true',
    MTC_S3_ACCESS_KEY: 'rustfs-test-fixture', MTC_S3_SECRET_KEY: env.E2E_S3_PASSWORD,
  };
  execFileSync('docker', ['run', '-d', '--pull=never', '--name', 'image-e2e-service', '--network', 'host',
    '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', ...Object.keys(service).flatMap(name => ['-e', name]),
    `${env.SERVICE}@${env.DIGEST}`], { env: { PATH: env.PATH, ...service }, timeout: 30000, stdio: 'pipe' });
  for (let i = 0; ; i++) {
    const r = await fetch('http://127.0.0.1:18080/readyz', { signal: AbortSignal.timeout(2000), redirect: 'error' }).catch(() => null);
    if (r?.ok) break;
    assert(i < 120);
    await delay(1500);
  }
  assert.equal(sql('SELECT current_database()'), 'token_center_test');
  assert.equal(sql('SELECT count(*) FROM usage_reservations'), '0');
  // Postflight only. The original three-size JSONL is separately pinned and checked.
  tenants = 1000;
  await measure();
} catch (err) {
  log({ failed: true, wrong, duplicates, hits: seen.size,
    status: err instanceof HttpFailure ? err.status : undefined,
    frame: err instanceof Error ? err.stack?.match(/saas\.ts:\d+:\d+/)?.[0] : undefined });
  process.exitCode = 1;
} finally {
  phase = 'drain';
  let closed = false;
  const counts = () => {
    const handles = process.getActiveResourcesInfo();
    return { tcp: handles.filter(x => x === 'TCPSocketWrap').length,
      pipe: handles.filter(x => x === 'PipeWrap').length,
      timers: handles.filter(x => x === 'Timeout').length, total: handles.length };
  };
  // Do not force a successful exit or hide a stuck child/pipe.
  setTimeout(() => {
    log({ failed: true, closed, ...counts() });
    process.exit(1);
  }, 12000).unref();
  const done = new Promise<void>((resolve, reject) => mock.close(err => {
    if (err) { reject(err); return; }
    closed = true;
    resolve();
  }));
  await Promise.race([done, delay(1000, undefined, { ref: false })]);
  const pending = await new Promise<number>((resolve, reject) =>
    mock.getConnections((err, n) => err ? reject(err) : resolve(n)));
  log({ pending, closed, ...counts() });
  // Listener already stopped, all HTTP assertions, PG reconciliation and monitor completed.
  // End any remaining synthetic provider sockets, never product traffic.
  mock.closeAllConnections();
  await done;
  assert(wrong === 0 && duplicates === 0);
  process.once('beforeExit', code => {
    phase = 'exit';
    log({ closed, code, ...counts() });
  });
}
