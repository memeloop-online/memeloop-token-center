// Single-use PG17 fixture. Old image owns all writes, including schema creation.
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync } from 'node:fs';
import { once } from 'node:events';
import { client, evidence, expectedContents, prepareImageFixture, sendImageStream, sha256 } from './image-contract.ts';
import { verifyPublishedContents } from './retirement-contract.ts';
import { query, until, schema177, onceUpstream, start, history, list, settlementSnapshot } from './events-only.ts';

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
function config(bridge: boolean) {
  const active = env.E2E_ACTIVE_IDENTITY;
  assert(active && /^[a-f0-9]{64}$/.test(active));
  const settings: NodeJS.ProcessEnv = {
    MTC_LISTEN: '127.0.0.1:18081', MTC_RUN_MIGRATIONS_ON_START: 'false',
    MTC_TERMINAL_PROJECTION_ENABLED: 'false', MTC_DEFERRED_REQUEST_EVENTS: 'off',
    MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED: 'true', MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED: 'true',
    MTC_DATABASE_URL: `postgres://token_center:${env.E2E_PG_PASSWORD}@127.0.0.1:5432/token_center_test`,
    MTC_KEY_PEPPER: env.E2E_KEY_PEPPER, MTC_SERVICE_TOKEN: env.E2E_SERVICE_TOKEN,
    MTC_REQUEST_HISTORY_URL: 'http://127.0.0.1:8123', MTC_ARCHIVE_BACKEND: 's3',
    MTC_ARCHIVE_RESPONSE_WRITE_RULES: JSON.stringify({ version: 1, rules: [], ...(bridge ? {
      staging_rollout: 'reader', defaults: { cas_backend_identity: active, staging_backend_identity: active,
        legacy_root_writes: true },
    } : {}) }),
  };
  for (const [prefix, bucket] of Object.entries({ MTC_S3: 'image-e2e', MTC_ARCHIVE_OBJECT_S3: 'image-e2e-active',
    MTC_ARCHIVE_HISTORICAL_OBJECT_S3: 'image-e2e-old', ...(bridge ? { MTC_ARCHIVE_STAGING_S3: 'image-e2e-stage' } : {}) })) {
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
    const { checks, status } = JSON.parse((await request('/ui-assets/service-status')).toString());
    assert(status === 'ready' && checks.database === 'ok' && checks.database_schema.status === 'ok'
      && checks.archive === 'ok' && checks.upstream_quota_history.status === 'migration_required');
    const version = JSON.parse((await request('/version', env.E2E_SERVICE_TOKEN)).toString());
    assert.equal(version.revision, env.INPUT_SHA);
    evidence({ phase, readiness: 200, service_status: 200, archive: 'ok', revision: version.revision });
  }
}
async function original() {
  const settings = config(false);
  // The old fixture owner performs the loopback upstream registration.
  settings.MTC_ALLOW_OAUTH_LOOPBACK = 'true';
  command(['run', '--network=host', '--pull=never', '-d', '--name', 'image-e2e-old-control',
    ...Object.keys(settings).flatMap(k => ['-e', k]), old, 'serve', '--role', 'control'], settings);
  await healthy(18081);
}
async function candidate(read: () => Promise<void>) {
  const spool = mkdtempSync(`${env.RUNNER_TEMP}/reader-spool-`);
  const app = spawn(`${env.RUNNER_TEMP}/mtc`, ['serve', '--role', 'control'], {
    env: { PATH: env.PATH, ...config(true), MTC_RESPONSES_REQUEST_SPOOL_PATH: spool }, stdio: 'ignore',
  });
  const closed = once(app, 'exit');
  try {
    await healthy(18081, true);
    await read();
    await healthy(18080);
    await healthy(18083);
  } finally {
    assert(app.kill('SIGTERM'));
    const [code, signal] = await closed;
    assert(code === 0 && signal === null);
  }
}

type Turn = Awaited<ReturnType<typeof sendImageStream>>;
function nextTurn(first: Turn['fixture']) {
  const nonce = randomUUID().replaceAll('-', '');
  const messages = [{ role: 'user', content: `synthetic image e2e ${nonce}` }];
  return { ...first, nonce, messages, requestWire: JSON.stringify({ ...JSON.parse(first.requestWire), messages }) };
}

async function readTurns(turns: Turn[], rows: Row[], token: string, foreign: string, upgraded: boolean) {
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
    await verifyPublishedContents({ request: async (url: string) => {
      const endpoint = new URL(url, address);
      assert.equal(endpoint.pathname, root.replace('/internal/', '/self/'));
      for (const [name, value] of Object.entries(scope)) endpoint.searchParams.set(name, value);
      return { raw: await request(root + endpoint.search, token) };
    } }, token, row.cluster, row.id, row.revision, expectedContents(turn.fixture, turn.body));
  }
  if (!upgraded) return;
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

async function run() {
  assert.deepEqual(query("SELECT json_build_object('major',current_setting('server_version_num')::int / 10000,'empty',NOT EXISTS(SELECT FROM request_records))"),
    [{ major: 17, empty: true }]);
  schema177();
  phase = 'original-control';
  await original();
  // The typed resolver accepts UUID thread IDs, not the generic image
  // fixture's free-form conversation label. Both original turns use this ID.
  const fixture = { ...await prepareImageFixture(), session: randomUUID() };
  const other = await prepareImageFixture();
  const admin = client(address, env.E2E_SERVICE_TOKEN!);
  async function issue(tenant: string) {
    const reader = await admin.post('/internal/v1/service-tokens', { tenant_external_id: tenant,
      name: `reader-${randomUUID()}`, scopes: ['requests:read', 'providers:read'] });
    assert(reader.tenant_external_id === tenant && typeof reader.token === 'string' && reader.token);
    return reader.token;
  }
  const reader = await issue(fixture.tenant);
  const foreign = await issue(other.tenant);
  assert(reader !== foreign && fixture.tenant !== other.tenant);
  phase = 'original-turns';
  const turns: Turn[] = [];
  for (const input of [fixture, nextTurn(fixture)]) {
    const turn = await sendImageStream({}, input);
    turns.push(turn);
    const key = list([turn.requestId]);
    await until(60, () => query(`SELECT json_build_object('settled',u.status='settled') FROM request_records r
      JOIN usage_reservations u ON u.id=r.reservation_id WHERE r.id IN (${key})`)[0]?.settled === true);
  }
  onceUpstream(turns);
  phase = 'original-worker';
  await start('worker', 18083);
  const ids = list(turns.map(t => t.requestId));
  let links: Row[] = [];
  await until(180, () => {
    links = query(`SELECT json_build_object('id',r.id,'at',r.created_at,'cluster',r.conversation_cluster_id)
      FROM request_records r JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.tenant_id=r.tenant_id
        AND t.key_id=r.key_id AND t.created_at=r.created_at
      JOIN conversation_projection_outbox c ON c.request_id=r.id AND c.tenant_id=r.tenant_id AND c.key_id=r.key_id
      WHERE r.id IN (${ids}) AND r.conversation_cluster_id IS NOT NULL AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body' ORDER BY r.created_at,r.id`);
    return links.length === 2;
  });
  assert.deepEqual(links.map(r => r.id), turns.map(t => t.requestId));
  const snapshot = settlementSnapshot(turns, links.map(({ id, at }) => ({ id, at })));
  phase = 'old-shadow';
  await until(120, () => history(snapshot()));
  for (const [i, row] of links.entries()) {
    const { http, key } = turns[i]!.fixture;
    const data = await http.request(`/self/v1/requests/${row.id}`, 'GET', undefined, key);
    const detail = JSON.parse(data.raw.toString());
    assert(detail.request_id === row.id && detail.completed_at && detail.archive_complete);
    row.revision = detail.semantic_archive.manifest_revision;
    assert.match(row.revision, /^[1-9][0-9]*$/);
  }
  const before = snapshot();
  assert(before.every(r => r.ack && r.stats === 'applied' && r.matches && r.body && r.projected && !r.pending &&
    !r.envelope && !r.tail && !r.archive && r.outcome === 'session_body'));
  const baseline = catalog();
  const stable = async () => {
    onceUpstream(turns);
    assert.deepEqual(catalog(), baseline);
    assert.deepEqual(snapshot(), before);
    assert(await history(before));
  };
  await readTurns(turns, links, reader, foreign, false);
  await stable();
  evidence({ phase: 'old-proven', schema: 177, shadow: true, bodies: 2, debits: 2, micros: 8 });
  phase = 'stop-old-control';
  command(['stop', '--time', '65', 'image-e2e-old-control']);
  assert.equal(command(['inspect', '-f', '{{.State.ExitCode}}', 'image-e2e-old-control']), '0');
  command(['rm', 'image-e2e-old-control']);
  phase = 'candidate-control';
  await candidate(async () => {
    await readTurns(turns, links, reader, foreign, true);
    await stable();
  });
  phase = 'rollback';
  await original();
  await readTurns(turns, links, reader, foreign, false);
  await stable();
  evidence({ phase: 'accepted', pg: 17, schema: 177, shadow: true, bodies: 2, tokens: 6, upstream_calls: 2,
    debits: 2, ledger_unchanged: true, catalog_unchanged: true, foreign: 403, anonymous: 401,
    quota: 'migration_required', old_control_restarted: true });
}

try { await run(); } catch (error) {
  const line = String((error as Error)?.stack ?? '').match(/\/([a-z-]+\.ts):(\d+):\d+/);
  evidence({ phase, failed: true, location: line ? `${line[1]}:${line[2]}` : 'unknown' });
  process.exitCode = 1;
}
