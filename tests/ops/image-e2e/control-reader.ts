// Only the original image migrates. The candidate owns exactly one synthetic inference.
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync } from 'node:fs';
import { once } from 'node:events';
import { client, evidence, expectedContents, prepareImageFixture, sendImageStream, sha256 } from './image-contract.ts';
import { verifyPublishedContents } from './retirement-contract.ts';
import { query, until, schema177, onceUpstream, history, list, settlementSnapshot } from './events-only.ts';

const env = process.env;
assert(env.GITHUB_ACTIONS === 'true' && env.GITHUB_EVENT_NAME === 'workflow_dispatch' &&
  env.GITHUB_REF === 'refs/heads/experiment/control-reader-177-1230' && env.GITHUB_RUN_ATTEMPT === '1');
const address = 'http://127.0.0.1:18081';
const old = `${env.SOURCE}@${env.OLD_DIGEST}`;
let phase = 'setup';
type Row = Record<string, any>;
function command(args: string[], variables = {}) {
  const out = spawnSync('docker', args, { timeout: 80_000, encoding: 'utf8', maxBuffer: 32 * 1024 * 1024,
    env: { PATH: env.PATH, ...variables } });
  assert.equal(out.status, 0);
  return out.stdout.trim();
}
function catalog() {
  const ddl = command(['exec', 'image-e2e-postgres', 'pg_dump', '-U', 'token_center', '-d', 'token_center_test',
    '--schema-only', '--no-comments']).replace(/^\\(?:un)?restrict .+$/gm, '');
  assert(ddl.includes('CREATE TABLE public.schema_migrations'));
  return { schema: schema177(), digest: sha256(ddl) };
}
type Role = 'control' | 'worker';
const port = (role: Role) => role === 'worker' ? 18083 : 18081;
function config(role: Role) {
  // No cache. Only the Worker receives the original active CAS default.
  const settings: NodeJS.ProcessEnv = {
    MTC_LISTEN: `127.0.0.1:${port(role)}`, MTC_RUN_MIGRATIONS_ON_START: 'false',
    MTC_TERMINAL_PROJECTION_ENABLED: String(role === 'worker'), MTC_DEFERRED_REQUEST_EVENTS: 'off',
    MTC_ALLOW_OAUTH_LOOPBACK: 'true', MTC_OPERATOR_ORIGIN: 'https://operator.invalid',
    MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED: 'true', MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED: 'true',
    MTC_DATABASE_URL: `postgres://token_center:${env.E2E_PG_PASSWORD}@127.0.0.1:5432/token_center_test`,
    MTC_KEY_PEPPER: env.E2E_KEY_PEPPER, MTC_SERVICE_TOKEN: env.E2E_SERVICE_TOKEN,
    MTC_REQUEST_HISTORY_URL: 'http://127.0.0.1:8123', MTC_ARCHIVE_BACKEND: 's3',
  };
  if (role === 'worker') {
    const active = env.E2E_ACTIVE_IDENTITY;
    assert(active && /^[a-f0-9]{64}$/.test(active));
    settings.MTC_ARCHIVE_RESPONSE_WRITE_RULES = JSON.stringify({ version: 1, rules: [],
      defaults: { cas_backend_identity: active } });
  }
  for (const [prefix, bucket] of Object.entries({ MTC_S3: 'image-e2e', MTC_ARCHIVE_OBJECT_S3: 'image-e2e-active',
    MTC_ARCHIVE_HISTORICAL_OBJECT_S3: 'image-e2e-old' })) {
    Object.assign(settings, { [`${prefix}_BUCKET`]: bucket, [`${prefix}_REGION`]: 'us-east-1',
      [`${prefix}_ENDPOINT`]: 'http://127.0.0.1:19001', [`${prefix}_ALLOW_HTTP`]: 'true',
      [`${prefix}_ACCESS_KEY`]: 'rustfs-test-fixture', [`${prefix}_SECRET_KEY`]: env.E2E_S3_PASSWORD });
  }
  return settings;
}

async function request(path: string, token?: string, payload?: Row, expected = 200) {
  const response = await fetch(address + path, { redirect: 'error', signal: AbortSignal.timeout(15_000),
    method: payload ? 'POST' : 'GET', headers: { 'content-type': 'application/json',
      ...(token ? { authorization: `Bearer ${token}` } : {}) },
    body: payload && JSON.stringify(payload) });
  if (response.status !== expected) evidence({ phase, http: response.status, expected });
  assert.equal(response.status, expected);
  return Buffer.from(await response.arrayBuffer());
}

async function healthy(port: number, candidate = false) {
  let reported = false;
  await until(75, async () => {
    const response = await fetch(`http://127.0.0.1:${port}/readyz`, { redirect: 'error',
      signal: AbortSignal.timeout(8000) }).catch(() => null);
    if (!response) return false;
    const body = await response.json();
    if (!reported && body.status !== 'ready') {
      reported = true;
      evidence({ phase, http: response.status, database_ok: body.checks?.database === 'ok',
        outdated: body.error?.code === 'database_schema_outdated', archive_ok: body.checks?.archive === 'ok',
        initializing: body.error?.code === 'service_initializing' });
    }
    if (body.error?.code === 'database_schema_outdated') throw new Error('schema');
    if (response.status !== 200) return false;
    assert(body.status === 'ready' && body.checks.database === 'ok' &&
      body.checks.database_schema.status === 'ok' && body.checks.archive === 'ok');
    if (candidate) assert.equal(body.checks.upstream_quota_history.status, 'migration_required');
    return true;
  });
  if (candidate) {
    const service = await fetch(`http://127.0.0.1:${port}/ui-assets/service-status`, {
      redirect: 'error', signal: AbortSignal.timeout(8000) });
    assert.equal(service.status, 200);
    const { checks, status } = await service.json();
    assert(status === 'ready' && checks.database === 'ok' && checks.database_schema.status === 'ok'
      && checks.archive === 'ok' && checks.upstream_quota_history.status === 'migration_required');
    if (port === 18081) {
      const version = JSON.parse((await request('/version', env.E2E_SERVICE_TOKEN)).toString());
      assert.equal(version.revision, env.INPUT_SHA);
    }
    evidence({ phase, role: port === 18081 ? 'control' : 'worker', readiness: 200, service_status: 200, archive: 'ok' });
  }
}
async function original(role: Role) {
  const settings = config(role);
  command(['run', '--network=host', '--pull=never', '-d', '--name', `image-e2e-old-${role}`,
    ...Object.keys(settings).flatMap(k => ['-e', k]), old, 'serve', '--role', role], settings);
  await healthy(port(role));
}
function stopOriginal(role: Role) {
  const name = `image-e2e-old-${role}`;
  command(['stop', '--time', '65', name]);
  assert.equal(command(['inspect', '-f', '{{.State.ExitCode}}', name]), '0');
  command(['rm', name]);
}
async function candidate(role: Role, exercise: () => Promise<void>) {
  const spool = mkdtempSync(`${env.RUNNER_TEMP}/${role}-spool-`);
  const app = spawn(`${env.RUNNER_TEMP}/mtc`, ['serve', '--role', role], {
    env: { PATH: env.PATH, ...config(role), MTC_RESPONSES_REQUEST_SPOOL_PATH: spool,
      MTC_WEB_ROOT: `${env.RUNNER_TEMP}/verified-release/web` }, stdio: 'ignore',
  });
  const closed = once(app, 'exit');
  try {
    await healthy(port(role), true);
    await exercise();
    await healthy(18080);
    await healthy(port(role), true);
  } finally {
    if (app.exitCode === null && app.signalCode === null) app.kill('SIGTERM');
    const [code, signal] = await closed;
    assert(code === 0 && signal === null, 'candidate shutdown');
  }
}

type Turn = Awaited<ReturnType<typeof sendImageStream>>;

async function infer(fixture: Turn['fixture'], token: string): Promise<Turn> {
  // Use the second synthetic tenant so that neither the original thread nor
  // the original account can absorb the new charge. No retries on any error.
  const { model } = JSON.parse(fixture.requestWire);
  const request = { model, messages: fixture.messages, max_tokens: 1, stream: false };
  const response = await fetch(address + '/internal/v1/inference/chat/completions', {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(60_000),
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({ key_id: fixture.issued.key_id, request, conversation: { id: fixture.session } }),
  });
  const requestId = response.headers.get('x-mtc-request-id');
  evidence({ phase, http: response.status, request_id_present: !!requestId });
  assert(response.status === 200 && requestId && response.headers.get('cache-control') === 'no-store');
  const body = Buffer.from(await response.arrayBuffer());
  const result = JSON.parse(body.toString());
  assert.equal(result.choices.length, 1);
  assert.deepEqual(result.choices[0].message, { role: 'assistant', content: 'ok' });
  assert.deepEqual(result.usage, { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 });
  return { requestId, body, fixture: { ...fixture, requestWire: JSON.stringify(request) } };
}

function nextTurn(first: Turn['fixture']) {
  const nonce = randomUUID().replaceAll('-', '');
  const messages = [{ role: 'user', content: `synthetic image e2e ${nonce}` }];
  return { ...first, nonce, messages, requestWire: JSON.stringify({ ...JSON.parse(first.requestWire), messages }) };
}

async function readTurns(turns: Turn[], rows: Row[], token: string, foreign: string, upgraded: boolean, operator = false) {
  assert.equal(turns.length, operator ? 1 : 2);
  assert.equal(rows.length, turns.length);
  const { tenant, issued, session, upstream } = turns[0]!.fixture;
  const scope = { tenant_external_id: tenant, key_id: issued.key_id };
  const filter = { tenant_external_id: tenant, paged: true, limit: 100,
    ast: { logical_operator: 'and', conditions: [] as Row[] } };
  const listPath = '/internal/v1/requests/query';
  phase = upgraded ? 'new-auth' : 'original-auth';
  await request(listPath, undefined, filter, 401);
  await request(listPath, foreign, filter, 403);
  const page = async (body: Row) => {
    const result = JSON.parse((await request(listPath, token, body)).toString());
    assert.equal(result.next_cursor, null);
    assert.deepEqual(result.requests.map((r: Row) => r.request_id), rows.map(r => r.id).reverse());
    return result.requests;
  };
  phase = upgraded ? 'new-list' : 'original-list';
  const first = await page(filter);
  for (const [i, row] of rows.entries()) {
    const turn = turns[i]!;
    const item = first.at(-i - 1);
    assert.equal(item.created_at, row.at);
    assert.equal(item.status_code, 200);
    if (upgraded) {
      assert.equal(item.credential_identity.key_id, issued.key_id);
      assert.equal(item.credential_identity.tenant_external_id, tenant);
    }
    if (upgraded && !operator) {
      assert.equal(item.session_context.association, 'confirmed');
      assert.equal(item.session_context.session_id, row.cluster);
      assert.equal(item.session_context.captured.thread_id, session);
      assert.equal(item.session_context.captured.source, 'header:thread-id');
    }
    const root = `/internal/v1/sessions/${row.cluster}/requests/${row.id}/semantic-view`;
    const path = `${root}?${new URLSearchParams(scope)}`;
    phase = upgraded ? 'new-semantic' : 'original-semantic';
    await request(path, foreign, undefined, 403);
    // Reuse the formal reader, including its page/atom integrity checks, on
    // Control's internal route only. No fallback to the still-running Gateway.
    const expected = operator ? [...turn.fixture.messages, {role: 'assistant', content: 'ok'}]
      .map(m => ({role: m.role, text: m.content})) : expectedContents(turn.fixture, turn.body);
    await verifyPublishedContents({ request: async (url: string) => {
      const endpoint = new URL(url, address);
      assert.equal(endpoint.pathname, root.replace('/internal/', '/self/'));
      for (const [name, value] of Object.entries(scope)) endpoint.searchParams.set(name, value);
      return { raw: await request(root + endpoint.search, token) };
    } }, token, row.cluster, row.id, row.revision, expected);
    // Independently require the old Gateway to resolve both generations of roots.
    phase = 'gateway-semantic';
    await verifyPublishedContents(turn.fixture.http, turn.fixture.key, row.cluster, row.id, row.revision, expected);
  }
  if (!upgraded || operator) return;
  phase = 'thread-filter';
  await page({ ...filter, ast: { logical_operator: 'and', conditions: [
    { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: scope.key_id } },
    { field: 'client_session_id', operator: 'equals', value: { type: 'text', value: session } },
  ] } });
  phase = 'thread-totals';
  const body = { ...scope, explicit_session_ids: [session], usage_only: true };
  await request('/internal/v1/sessions/resolve', foreign, body, 403);
  const totals = JSON.parse((await request('/internal/v1/sessions/resolve', token, body)).toString()).thread_usage;
  assert.equal(totals.length, 1);
  const [total] = totals;
  assert(total.key_id === scope.key_id && total.explicit_session_id === session);
  assert.deepEqual([total.observed_requests, total.requests, total.failed_unknown_requests, total.input_tokens,
    total.output_tokens, total.clusters], [2, 2, 0, 4, 2, new Set(rows.map(r => r.cluster)).size]);
  phase = 'quota-unavailable';
  const quota = { tenant_external_id: tenant, account_ids: [upstream], from: rows[0]!.at, to: rows[1]!.at + 1 };
  await request('/internal/v1/upstreams/quota/history', foreign, quota, 403);
  const unavailable = await request('/internal/v1/upstreams/quota/history', token, quota, 500);
  assert.equal(JSON.parse(unavailable.toString()).error.code, 'quota_history_migration_required');
  evidence({ phase, visible: 2, scoped: 2, confirmed: 2, input: 4, output: 2, foreign: 403, quota: 500 });
}

async function projected(turns: Turn[]) {
  const ids = list(turns.map(t => t.requestId));
  let links: Row[] = [];
  await until(180, () => {
    links = query(`SELECT json_build_object('id',r.id,'at',r.created_at,'cluster',r.conversation_cluster_id)
      FROM request_records r JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.tenant_id=r.tenant_id
        AND t.key_id=r.key_id AND t.created_at=r.created_at
      JOIN conversation_projection_outbox c ON c.request_id=r.id AND c.tenant_id=r.tenant_id AND c.key_id=r.key_id
      WHERE r.id IN (${ids}) AND r.conversation_cluster_id IS NOT NULL AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body' ORDER BY r.created_at,r.id`);
    return links.length === turns.length;
  });
  assert.deepEqual(links.map(r => r.id), turns.map(t => t.requestId));
  return links;
}

async function revisions(turns: Turn[], links: Row[]) {
  for (const [i, row] of links.entries()) {
    const { http, key } = turns[i]!.fixture;
    const data = await http.request(`/self/v1/requests/${row.id}`, 'GET', undefined, key);
    const detail = JSON.parse(data.raw.toString());
    assert(detail.request_id === row.id && detail.completed_at && detail.archive_complete);
    row.revision = detail.semantic_archive.manifest_revision;
    assert.match(row.revision, /^[1-9][0-9]*$/);
  }
}

// Fetch the old portal graph from Gateway, not the candidate's own portal.
// Verify the candidate's actual management shell and avoid conflicting names.
async function checkWeb() {
  const root = `${env.RUNNER_TEMP}/verified-release/web`;
  const shell = spawnSync('curl', ['-q', '-fsS', '--max-time', '10', '-H', 'Host: operator.invalid',
    address + '/requests'], { env: { PATH: env.PATH } });
  assert(shell.status === 0 && shell.stdout.equals(readFileSync(`${root}/operator.html`)));
  const entries = (html: string) => [...html.matchAll(/(?:src|href)="\/ui-assets\/assets\/([\w-]+\.(?:js|css))"/g)]
    .map(m => m[1]!);
  const operator = entries(shell.stdout.toString());
  assert(operator.some(name => name.endsWith('.js')));
  for (const name of operator) {
    assert((await request('/ui-assets/assets/' + name)).equals(readFileSync(`${root}/assets/${name}`)));
  }
  const gateway = async (path: string) => {
    const response = await fetch('http://127.0.0.1:18080' + path, { redirect: 'error',
      headers: { 'accept-encoding': 'identity' }, signal: AbortSignal.timeout(8000) });
    assert.equal(response.status, 200);
    return Buffer.from(await response.arrayBuffer());
  };
  const queue = new Set(entries((await gateway('/portal')).toString()));
  const manifest: string[] = [];
  const add = (name: string) => {
    assert(/^[\w-]+-[\w-]{8}\.(?:js|css)$/.test(name));
    queue.add(name);
    assert(queue.size <= 58);
  };
  const entry = 'index-DOVxIj5T.js', admin = 'Operator-B10s1pZj.js';
  assert(queue.has(entry));
  for (const name of queue) {
    const data = await gateway('/ui-assets/assets/' + name);
    manifest.push(`${name} ${sha256(data)}\n`);
    if (existsSync(`${root}/assets/${name}`)) assert(data.equals(readFileSync(`${root}/assets/${name}`)));
    if (!name.endsWith('.js')) continue;
    const text = data.toString();
    const table = JSON.parse(text.match(/m\.f=(\["assets\/[^\]]+\])/)?.[1] ?? '[]');
    for (const call of text.matchAll(/__vite__mapDeps\(\[([\d,]+)\]\)/g)) {
      const deps = call[1]!.split(',').map(i => table[Number(i)].replace(/^assets\//, ''));
      if (name !== entry || deps[0] !== admin) deps.forEach(add);
    }
    for (const m of text.matchAll(/["'`](?:\.\/|\/ui-assets\/assets\/)([\w-]+\.(?:js|css))["'`]/g)) {
      if (name !== entry || m[1] !== admin) add(m[1]!);
    }
  }
  assert.equal(queue.size, 58);
  assert.equal(sha256(manifest.sort().join('')), '157463a610c66f0140dacb256f4a56837eb861c40cb467d2bd16a2f72e95cc60');
  evidence({phase, portal_assets: queue.size, operator_entries: operator.length});
}

function checkReceipt(row: Row) {
  const proof = query(`SELECT json_build_object('ack',p.state='applied' AND p.applied_at IS NOT NULL
      AND p.unknown_reason IS NULL AND p.cost_micros=4 AND p.status_code=200 AND o.status_code=200
      AND length(p.receipt_digest)=64 AND length(o.operational_digest)=64,
      'id',p.receipt_id,'hash',p.receipt_digest,'operational',o.operational_digest)
    FROM pending_proxy_settlements p JOIN proxy_operational_terminals o
      USING(request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,receipt_id)
    WHERE p.request_id IN (${list([row.id])}) AND p.reservation_id IN (${list([row.reservation])})
      AND o.request_created_at=${row.at}`);
  assert(proof.length === 1 && proof[0]!.ack);
  return proof[0]!;
}

function complete(rows: Row[]) {
  for (const r of rows) {
    assert(r.ack && r.stats === 'applied' && r.matches && r.body && r.projected && !r.pending &&
      !r.envelope && !r.tail && !r.archive && r.outcome === 'session_body');
    // Coverage confirmation rewrites the body ACK. Check both obligations,
    // not its mutable xmin. Either publisher can win the cursor after finished.
    const events: [string, string, number, boolean, boolean, boolean, boolean][] = r.events;
    const finished = events.filter(e => e[0] === 'finished');
    const projected = events.filter(e => e[0] === 'projected');
    const terminal = projected.filter(e => e[3]);
    evidence({ phase, finished: finished.length, projected_events: projected.length,
      terminal_xmin: terminal.length, body_observation: r.observed, finished_status: finished[0]?.[5],
      terminal_payloads: projected.filter(e => e[4]).length, body_payloads: projected.filter(e => e[6]).length });
    assert.deepEqual(events.map(e => e[0]).filter(k => !['archive_bound', 'archive_gap'].includes(k)),
      ['started', 'finished', 'projected', 'projected']);
    assert.equal(new Set(events.map(e => e[1])).size, events.length);
    assert(events.every(e => e[1] && e[2] >= r.at));
    assert(finished.length === 1 && finished[0]![4] && finished[0]![5]);
    assert(projected.length === 2 && terminal.length <= 1 && r.observed);
    // A terminal xmin match fixes the assignment when present. Never count
    // one event twice, including when the successful payloads are identical.
    assert(projected.some((t, i) => (!terminal.length || t[3]) && t[4] && projected[1 - i]![6]));
  }
}

async function settled(turns: Turn[]) {
  const ids = list(turns.map(t => t.requestId));
  let receipts: Row[] = [];
  await until(60, () => {
    receipts = query(`SELECT json_build_object('id',r.id,'at',r.created_at) FROM request_records r
      JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id
      JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.created_at=r.created_at
      JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
      JOIN pending_proxy_settlements p ON p.request_id=r.id AND p.receipt_id=o.receipt_id
      WHERE r.id IN (${ids}) AND u.status='settled' AND p.state='applied' ORDER BY r.created_at,r.id`);
    return receipts.length === turns.length;
  });
  assert.deepEqual(receipts.map(r => r.id), turns.map(t => t.requestId));
  return settlementSnapshot(turns, receipts);
}

async function run() {
  assert.deepEqual(query("SELECT json_build_object('major',current_setting('server_version_num')::int / 10000,'empty',NOT EXISTS(SELECT FROM request_records))"),
    [{ major: 17, empty: true }]);
  const baseline = catalog();
  const missing = 6 - baseline.schema.indexes;
  assert.equal(missing, 6);
  evidence({phase: 'baseline', pg: 17, schema: baseline.schema.version, missing_indexes: missing,
    shadow: baseline.schema.shadow, started_duty_receipt: true, auto_migrate: false});
  phase = 'original-control';
  await original('control');
  // The typed resolver accepts UUID thread IDs, not the generic image
  // fixture's free-form conversation label. Both original turns use this ID.
  const fixture = { ...await prepareImageFixture(), session: randomUUID() };
  const other = await prepareImageFixture();
  const admin = client(address, env.E2E_SERVICE_TOKEN!);
  async function issue(tenant: string, scopes = ['requests:read', 'providers:read']) {
    const reader = await admin.post('/internal/v1/service-tokens', { tenant_external_id: tenant,
      name: `fixture-${randomUUID()}`, scopes });
    assert(reader.tenant_external_id === tenant && typeof reader.token === 'string' && reader.token);
    return reader.token;
  }
  const reader = await issue(fixture.tenant);
  const foreign = await issue(other.tenant);
  const writer = await issue(other.tenant, ['keys:write']);
  assert(reader !== foreign && fixture.tenant !== other.tenant);
  const times = (rows: Row[]) => rows.map(({id, at}) => ({id, at}));
  phase = 'original-turn';
  const first = await sendImageStream({}, fixture);
  await original('worker');
  const originalLinks = await projected([first]);
  const initial = settlementSnapshot([first], times(originalLinks));
  await until(120, () => history(initial()));
  complete(initial());
  await revisions([first], originalLinks);
  const firstReceipt = checkReceipt(initial()[0]!);
  onceUpstream([first]);
  assert.deepEqual(catalog(), baseline);
  phase = 'stop-old-worker';
  stopOriginal('worker');
  phase = 'old-gateway-handoff';
  const second = await sendImageStream({}, nextTurn(fixture));
  const turns = [first, second];
  onceUpstream(turns);
  const prior = await settled(turns);
  const before = prior();
  const pending = before[1]!;
  const secondReceipt = checkReceipt(pending);
  assert(!pending.projected && !pending.body && !pending.ack && !pending.fact && (pending.envelope || pending.tail));
  evidence({ phase, old_worker_exited: true, settled: 2, previous_projected: 1, waiting: 1 });

  let operator: Turn, links: Row[], newLinks: Row[];
  let stable: () => Promise<void>;
  phase = 'stop-old-control';
  stopOriginal('control');
  phase = 'candidate-control';
  await candidate('control', async () => {
    phase = 'web';
    await checkWeb();
    assert.deepEqual(catalog(), baseline);
    assert.deepEqual(prior()[1]!.receipt, pending.receipt);
    onceUpstream(turns);
    phase = 'operator-inference';
    operator = await infer(other, writer);
    const all = [...turns, operator];
    onceUpstream(all);
    // No Worker is running. A successful HTTP reply is insufficient: require
    // both independent receipts before permitting the new consumer to start.
    phase = 'operator-receipt';
    const snapshot = await settled(all);
    const issued = snapshot();
    const newest = issued[2]!;
    assert(newest.account !== pending.account && newest.tenant !== pending.tenant);
    assert(!newest.body && !newest.projected && !issued[1]!.projected);
    const ledger = newest.ledger;
    assert(ledger.length === pending.ledger.length + 1 && pending.ledger.every((item: string) => ledger.includes(item)));
    const ack = checkReceipt(newest);
    assert.deepEqual(checkReceipt(issued[0]!), firstReceipt);
    assert.deepEqual(checkReceipt(issued[1]!), secondReceipt);
    assert.deepEqual(issued.slice(0, 2).map(r => r.receipt), before.map(r => r.receipt));
    evidence({ phase, worker_running: false, operational: true, financial: true, charged: 1, micros: 4 });
    phase = 'candidate-worker';
    await candidate('worker', async () => {
      phase = 'takeover';
      const published = await projected(all);
      links = published.slice(0, 2);
      newLinks = published.slice(2);
      phase = 'shadow';
      await until(120, () => history(snapshot()));
      await revisions(all, published);
      assert.equal(links[0]!.revision, originalLinks[0]!.revision);
      const after = snapshot();
      complete(after);
      assert.deepEqual(after.map(r => r.lifetime), [8, 8, 4]);
      assert.deepEqual(after[0]!.ledger, ledger);
      assert.deepEqual(after.map(r => r.receipt), issued.map(r => r.receipt));
      assert.deepEqual(after.map(checkReceipt), [firstReceipt, secondReceipt, ack]);
      evidence({ phase: 'takeover', old_gateway: 2, operator: 1, shadow: true, bodies: 3, debits: 3, micros: 12 });
      stable = async () => {
        onceUpstream(all);
        assert.deepEqual(catalog(), baseline);
        assert.deepEqual(snapshot(), after);
        assert.deepEqual(after.map(checkReceipt), [firstReceipt, secondReceipt, ack]);
        assert(await history(after));
      };
      await readTurns([operator], newLinks, foreign, reader, true, true);
      await readTurns(turns, links, reader, foreign, true);
      await stable();
      evidence({ phase: 'operator-ack', receipt: true, charged: 1, micros: 4, history: true, body: true });
      phase = 'stop-candidate-worker';
    });
    phase = 'stop-candidate-control';
  });
  phase = 'rollback';
  await original('control');
  await original('worker');
  await readTurns(turns, links!, reader, foreign, false);
  await readTurns([operator!], newLinks!, foreign, reader, false, true);
  await stable!();
  evidence({ phase: 'accepted', pg: 17, schema: 177, shadow: true, bodies: 3, tokens: 9, upstream_calls: 3,
    debits: 3, micros: 12, takeover: true, operator_ack: true, portal_assets: 58,
    original_debits_unchanged: true, catalog_unchanged: true, missing_indexes: missing, auto_migrate: false,
    matched_receipts: 3, foreign: 403, anonymous: 401,
    quota: 'migration_required', old_control_restarted: true, old_worker_restarted: true });
}

try { await run(); } catch (error) {
  const line = String((error as Error)?.stack ?? '').match(/\/([a-z-]+\.ts):(\d+):\d+/);
  evidence({ phase, failed: true, location: line ? `${line[1]}:${line[2]}` : 'unknown' });
  process.exitCode = 1;
  try {
    const [counts] = query(`SELECT json_build_object(
      'requests',(SELECT count(*) FROM request_records),
      'operational',(SELECT count(*) FROM proxy_operational_terminals),
      'financial',(SELECT count(*) FROM pending_proxy_settlements WHERE state='applied'),
      'debits',(SELECT count(*) FROM ledger_entries WHERE kind='usage'),
      'finished',(SELECT count(*) FROM request_events WHERE event_kind='finished'),
      'projected_events',(SELECT count(*) FROM request_events WHERE event_kind='projected'),
      'statistics',(SELECT count(*) FROM request_stats_facts),
      'projected',(SELECT count(*) FROM terminal_projection_outbox WHERE projected_at IS NOT NULL),
      'bodies',(SELECT count(*) FROM conversation_projection_outbox WHERE statistics_outcome='session_body'))`);
    evidence({phase, counts});
  } catch { /* Preserve the first error. Never print SQL or raw service logs. */ }
}
