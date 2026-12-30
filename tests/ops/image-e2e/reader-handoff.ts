/** Manual, disposable GHA fixture. No configurable host, customer data or business SQL writes. */
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence, HttpFailure, runImageContract, sha256 } from './image-contract.ts';
import { blake3, boundManifest, exactFixtureMetadata, readerIdentity } from './retirement-contract.ts';

assert(process.env.GITHUB_ACTIONS === 'true' && process.env.GITHUB_EVENT_NAME === 'workflow_dispatch' && readerIdentity);
const { E2E_PG_PASSWORD: pg, E2E_S3_PASSWORD: s3, E2E_KEY_PEPPER: pepper, E2E_SERVICE_TOKEN: service } = process.env;
assert(pg && s3 && service && pepper && /^[a-f0-9]{40}$/.test(pg));
const old = '9d5ff3ef94e7d86ab1823f2f82f3965380d50539';
const next = '2b3e5296532294ad5900787d42c48e6ed48f272e';
const runtime = 'f44ab7f28ab4fe30885b04f28398736f587eb8b9';
const sealed = `${process.env.RUNNER_TEMP}/release-service-input`;
const registry = 'ghcr.io/memeloop-online/memeloop-token-center@sha256:';
const ports = { gateway: 18080, control: 18081, worker: 18083, 'gateway-2': 18084, 'gateway-incident-surge': 18085 };
type Role = keyof typeof ports;
type ProcessRole = Role | 'history';
const drainFirst = process.env.IMAGE_DRAIN_FIRST === 'true';
const plan = 'prepare-178-pr1853';
let stagedVersion: string | undefined;
const running = new Map<ProcessRole, string>();
const psql = (user = 'token_center') => ['image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-U', user, '-d', 'token_center_test'];
let phase = 'input';

function docker(args: string[], env: NodeJS.ProcessEnv = {}, timeout = 20_000, input?: string) {
  const result = spawnSync('docker', args, { encoding: 'utf8', timeout, input, env: { PATH: process.env.PATH, ...env } });
  if (result.status !== 0) evidence({ phase, exit_code: result.status,
    failure: args.at(-1) === 'migrate' ? 'migration_command' : 'fixture_command' });
  assert.equal(result.status, 0, 'isolated docker command failed');
  return result.stdout.trim();
}
function sql(query: string) {
  return docker(['exec', '-i', ...psql()], {}, 10_000,
    `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL statement_timeout='5s'; ${query}; ROLLBACK;`);
}
async function until(seconds: number, check: () => boolean | Promise<boolean>) {
  const end = performance.now() + seconds * 1000;
  for (;;) {
    checkProcesses();
    if (await check()) return;
    assert(performance.now() < end, 'convergence deadline');
    await delay(750);
  }
}
function image(ref: string, revision: string) {
  if (ref.startsWith(registry)) docker(['pull', '--platform=linux/amd64', ref], {}, 180_000);
  const [id, arch, label] = docker(['image', 'inspect', '--format',
    '{{.Id}} {{.Architecture}} {{index .Config.Labels "org.opencontainers.image.revision"}}', ref]).split(' ');
  assert(id && /^sha256:[a-f0-9]{64}$/.test(id) && arch === 'amd64' && label === revision);
  evidence({ phase: 'image', revision, ref, id });
  return id;
}

const buckets = { MTC_S3: 'image-e2e', MTC_ARCHIVE_OBJECT_S3: 'image-e2e-active',
  MTC_ARCHIVE_HISTORICAL_OBJECT_S3: 'image-e2e-old' };
function storage(operation: string, bucket: string, prefix?: string) {
  const result = spawnSync('aws', ['s3api', operation, '--endpoint-url', 'http://127.0.0.1:19000',
    '--region', 'us-east-1', '--bucket', bucket, '--no-paginate', '--output', 'json',
    ...(prefix ? ['--prefix', prefix] : [])], { encoding: 'utf8', timeout: 10_000,
    env: { PATH: process.env.PATH, AWS_EC2_METADATA_DISABLED: 'true', AWS_PAGER: '', AWS_MAX_ATTEMPTS: '1',
      AWS_ACCESS_KEY_ID: 'rustfs-test-fixture', AWS_SECRET_ACCESS_KEY: s3 } });
  assert.equal(result.status, 0);
  const page = JSON.parse(result.stdout || '{}');
  if (prefix) assert(page.IsTruncated === false && page.KeyCount === (page.Contents ?? []).length);
  return (page.Contents ?? []) as { Key: string; ETag: string; Size: number }[];
}

const name = (role: ProcessRole) => role === 'history' ? 'image-e2e-delivery'
  : role === 'gateway' ? 'image-e2e-service' : `image-e2e-${role}`;

// Project only state fields of containers launched by this script. No log, env,
// argv, health message, or user-controlled text enters the diagnostics.
function state(role: ProcessRole) {
  const result = spawnSync('docker', ['inspect', '--type', 'container', '--format',
    '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}} {{.Image}}', name(role)],
  { encoding: 'utf8', timeout: 3000, env: { PATH: process.env.PATH } });
  const match = result.status === 0 && /^(created|running|paused|restarting|removing|exited|dead) (\d+) (true|false) (sha256:[a-f0-9]{64})$/.exec(result.stdout.trim());
  if (!match) return { role, state: 'inspect_failed', exit_code: null, oom: null, image_match: false };
  return { role, state: match[1], exit_code: ['exited', 'dead'].includes(match[1]!) ? Number(match[2]) : null,
    oom: match[3] === 'true', image_match: match[4] === running.get(role) };
}
function checkProcesses() {
  for (const role of running.keys()) {
    const info = state(role);
    if (info.state !== 'running' || !info.image_match || info.oom) {
      evidence({ phase, ...info, failure: 'role_not_running_or_replaced' });
      throw new Error('role unavailable');
    }
  }
}
const publicCodes = new Set(['service_initializing', 'database_initialization_failed', 'application_initialization_failed',
  'database_storage_full', 'database_unavailable', 'database_schema_outdated']);
const checkValue = (value: unknown) => typeof value === 'string' && ['initializing', 'failed', 'ok', 'outdated'].includes(value) ? value : 'unknown';
const boundedNumber = (value: unknown) => typeof value === 'number' && Number.isInteger(value) && value >= 0 && value < 10000 ? value : null;
const recoveryMessages = new Map([
  ['worker inspected pending proxy settlements from durable operational terminals', 'scan'],
  ['worker failed to recover pending proxy settlements from durable operational terminals', 'scan_error'],
  ['pending terminal recovery page retained incompatible evidence', 'incompatible'],
  ['pending terminal receipt is unavailable or conflicts; unknown annotation deferred', 'annotation_deferred'],
  ['recovered terminal observation remains pending', 'observation_pending'],
  ['pending terminal authority conflict; receipt retained without acknowledgement', 'authority_conflict'],
  ['terminal awaits authoritative provider usage; receipt retained without zero-usage settlement', 'awaiting_usage'],
  ['terminal settlement requires retry', 'settlement_retry'],
  ['terminal settlement acknowledged independently of receipt publication', 'acknowledged'],
]);
const mismatchReasons = ['Decode', 'LegacyDispatchWithoutModel', 'Identity', 'Claim', 'OperationalFields',
  'InvalidTerminal', 'OperationalDigest', 'ConflictingCopies'];
const errorCategories = new Set(['unauthorized', 'forbidden', 'not_found', 'conflict', 'invalid_request',
  'database_storage_full', 'database_unavailable', 'service_overloaded', 'terminal_receipt_read_failed',
  'terminal_receipt_discovery_pending', 'terminal_receipt_source_changed']);

// Only fixed event labels, counts and offsets leave memory. A zero-row pass has
// no summary in the pinned Worker; absence is not evidence of a successful scan.
function recoveryEvents(started: number) {
  if (!running.has('worker') || !state('worker').image_match) return { status: 'unverified_worker' };
  const log = spawnSync('docker', ['logs', '--tail', '1000', name('worker')],
    { encoding: 'utf8', timeout: 3000, maxBuffer: 2_097_152, env: { PATH: process.env.PATH } });
  if (log.status !== 0) return { status: 'log_unavailable' };
  const events = [];
  for (const line of `${log.stdout}\n${log.stderr}`.split('\n')) {
    let row;
    try { row = JSON.parse(line); } catch { continue; }
    const fields = row?.fields;
    const kind = recoveryMessages.get(fields?.message);
    if (!kind) continue;
    const offset = typeof row.timestamp === 'string' ? Date.parse(row.timestamp) - started : NaN;
    events.push({ kind, ms: Number.isFinite(offset) ? offset : null,
      ...(kind === 'scan' ? Object.fromEntries(['scanned', 'settled', 'awaiting_evidence', 'missing_receipt',
        'incompatible_receipt', 'deferred'].map(key => [key, boundedNumber(fields[key])])) : {}),
      ...(kind === 'incompatible' ? { reasons: mismatchReasons.filter(reason =>
        typeof fields.reasons === 'string' && fields.reasons.includes(`${reason}:`)) } : {}),
      ...(fields.error_category ? { category: errorCategories.has(fields.error_category) ? fields.error_category : 'other' } : {}),
    });
  }
  return { status: events.some(event => event.kind === 'scan') ? 'scan_reported' : 'no_scan_report', events: events.slice(-12) };
}

async function probe(role: Role) {
  try {
    const response = await fetch(`http://127.0.0.1:${ports[role]}/readyz`, { redirect: 'error', signal: AbortSignal.timeout(2000) });
    const body = await response.json().catch(() => null);
    const checks = body?.checks, schema = checks?.database_schema;
    const ready = response.status === 200 && checks?.database === 'ok' && schema?.status === 'ok' && checks?.archive === 'ok';
    const category = ready ? 'ready' : publicCodes.has(body?.error?.code) ? body.error.code
      : checks?.archive === 'failed' ? 'archive_check_failed' : 'unexpected_readiness';
    return { http: response.status, category, application: checkValue(checks?.application), database: checkValue(checks?.database),
      archive: checkValue(checks?.archive), schema: checkValue(schema?.status), required: boundedNumber(schema?.required_version),
      applied: boundedNumber(schema?.latest_applied_version), missing: boundedNumber(schema?.missing_migration_count) };
  } catch (error) {
    return { http: null, category: error instanceof Error && error.name === 'TimeoutError' ? 'probe_timeout' : 'listener_unreachable' };
  }
}

function launch(id: string, candidate: boolean, role: Role | 'migrate' | 'history',
  migration: 'normal' | 'prepare' | 'blocked' = 'normal') {
  const gateway = role.startsWith('gateway');
  const env: NodeJS.ProcessEnv = {
    MTC_DATABASE_URL: `postgres://mtc_fixture:${pg}@127.0.0.1:5432/token_center_test`,
    MTC_SERVICE_TOKEN: service, MTC_KEY_PEPPER: pepper, MTC_ALLOW_OAUTH_LOOPBACK: 'true',
    MTC_RESPONSES_REQUEST_SPOOL_PATH: '/tmp/spool',
    MTC_RUN_MIGRATIONS_ON_START: 'false', MTC_TERMINAL_PROJECTION_ENABLED: role === 'control' ? 'false' : 'true',
    MTC_DATABASE_MAX_CONNECTIONS: '32', MTC_DATABASE_AUX_POOL_MAX_CONNECTIONS: '12',
    MTC_REQUEST_HISTORY_URL: 'http://127.0.0.1:8123', MTC_ARCHIVE_BACKEND: 's3',
    MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED: 'true', MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED: 'true',
  };
  if (gateway) env.MTC_DEFERRED_REQUEST_EVENTS = 'terminal_and_archive';
  if (role !== 'control') env.MTC_ARCHIVE_RESPONSE_WRITE_RULES = JSON.stringify({
    version: 1, rules: [], defaults: { cas_backend_identity: readerIdentity },
  });
  for (const [prefix, bucket] of Object.entries(buckets)) {
    Object.assign(env, { [`${prefix}_ENDPOINT`]: 'http://127.0.0.1:19001', [`${prefix}_BUCKET`]: bucket,
      [`${prefix}_REGION`]: 'us-east-1', [`${prefix}_ALLOW_HTTP`]: 'true',
      [`${prefix}_ACCESS_KEY`]: 'rustfs-test-fixture', [`${prefix}_SECRET_KEY`]: s3 });
  }
  if (role !== 'migrate' && role !== 'history') env.MTC_LISTEN = `127.0.0.1:${ports[role]}`;
  if (phase === 'worker-only-recovery' && role === 'worker') env.RUST_LOG = 'info';
  if (role === 'worker') Object.assign(env, {
    MTC_CONVERSATION_PROJECTION_CONCURRENCY: '2', MTC_PROJECTION_BATCH_LIMIT: '4',
  });
  if (candidate && role === 'migrate') env.MTC_DATABASE_MAX_CONNECTIONS = '2';
  const args = role === 'migrate' ? ['--rm'] : ['-d', '--name', name(role)];
  if (candidate) {
    // The pinned image supplies only the runtime. Never run its own service.
    args.push('--entrypoint', '/usr/local/bin/memeloop-token-center');
    for (const file of ['memeloop-token-center', 'cosign', 'install-plugin-oci', 'libgcc_s.so.1', 'libstdc++.so.6', 'web']) {
      const target = file === 'web' ? '/usr/share/memeloop-token-center/web'
        : `/usr/local/${file.startsWith('lib') ? 'lib' : 'bin'}/${file}`;
      args.push('--mount', `type=bind,src=${sealed}/${file},dst=${target},readonly`);
    }
  }
  const command = role === 'migrate' ? ['migrate'] : role === 'history'
    ? ['request-history', 'deliver-incremental', '--enabled', '--page-size', '16']
    : ['serve', '--role', gateway ? 'gateway' : role];
  // Control checks that the directory exists and is empty before opening
  // journals. A fresh anonymous disk volume models its private emptyDir.
  if (role === 'control') args.push('--mount', 'type=volume,dst=/tmp/spool,volume-nocopy');
  if (role !== 'migrate') running.set(role, id);
  const invocation = ['run', '--network=host', ...args, ...Object.keys(env).flatMap(key => ['-e', key]), id, ...command];
  if (!candidate || role !== 'migrate') {
    docker(invocation, env, role === 'migrate' ? 180_000 : 15_000);
    if (candidate && role !== 'migrate') {
      const mounted = docker(['inspect', '--format',
        '{{.Path}} {{range .Mounts}}{{if eq .Destination "/usr/local/bin/memeloop-token-center"}}{{.Source}} {{.RW}}{{end}}{{end}}',
        name(role)]);
      assert(mounted === `/usr/local/bin/memeloop-token-center ${sealed}/memeloop-token-center false`);
      evidence({ phase, role, sealed_binary_readonly: true });
    }
    return;
  }
  if (migration !== 'normal') invocation.push('--prepare-178-indexes');
  const started = performance.now();
  const result = spawnSync('docker', invocation, { encoding: 'utf8', timeout: 180_000, env: { PATH: process.env.PATH, ...env } });
  const fields = `${result.stdout}\n${result.stderr}`.split('\n').flatMap(line => {
    try { return [JSON.parse(line)?.fields]; } catch { return []; }
  });
  const revision = fields.some(f => f?.message === 'token center build' && f.revision === next);
  const has = (message: string) => fields.some(f => f?.message === message);
  const required = {
    blocked: 'defer preparation until old transactions finish',
    prepare: 'PostgreSQL indexes verified; schema remains at 177',
    normal: 'database schema is current',
  }[migration];
  const matched = has(required);
  evidence({ phase, migration, exit_code: result.status, revision_match: revision, expected_result: matched,
    target_busy: has('index target unavailable or busy'), old_snapshot: has('defer preparation until old transactions finish'),
    invalid: has('INVALID index; independent inspection required before retry'),
    inspect_build: has('build failed; independently check for an INVALID index before retry'),
    elapsed_ms: Math.round(performance.now() - started) });
  assert(revision && matched && result.status === (migration === 'blocked' ? 1 : 0));
}
async function start(id: string, candidate: boolean, role: Role) {
  launch(id, candidate, role);
  let previous = '';
  await until(75, async () => {
    const status = await probe(role);
    if (previous !== JSON.stringify(status)) {
      evidence({ phase, ...state(role), ...status });
      previous = JSON.stringify(status);
    }
    // The ledger must be compatible before any role starts.
    if (status.category === 'database_schema_outdated') throw new Error('missing migration');
    return status.category === 'ready';
  });
  evidence({ phase, ready: role, candidate, rules: role === 'control' ? 'none' : 'cas-only', separate_cache: false });
}
function stop(role: Role | 'history', fault = false) {
  const container = name(role);
  checkProcesses();
  assert(!fault || role === 'gateway');
  // Never count a forced stop as a clean writer handoff.
  docker(fault ? ['kill', container] : ['stop', '--time', '75', container], {}, 85_000);
  const info = state(role);
  evidence({ phase, ...info, planned_fault: fault });
  assert(info.state === 'exited' && info.image_match && !info.oom && info.exit_code === (fault ? 137 : 0));
  docker(['rm', container]);
  running.delete(role);
}

// The release migrator checks the full key order and predicates on every invocation.
// Also require the actual post-commit catalog: migration 178 alone is insufficient.
function schema(generation: 177 | 178, prepared = false) {
  const row = JSON.parse(sql(`WITH expected(idx,tbl) AS (VALUES
    ('terminal_pending_fact_order_idx','terminal_projection_outbox'),
    ('terminal_projection_session_idx','terminal_projection_outbox'),
    ('conversation_semantic_retirement_due_idx','conversation_projection_outbox'),
    ('conversation_semantic_coverage_order_idx','conversation_projection_outbox'),
    ('archive_staging_eligible_cleanup_idx','archive_staging_attempts'),
    ('archive_staging_writing_owner_idx','archive_staging_attempts'))
    SELECT json_build_object(
      'generation',(SELECT max(version) FROM schema_migrations),
      'base',(SELECT json_agg(row_to_json(m) ORDER BY version) FROM schema_migrations m WHERE version<=177),
      'started',(SELECT source_digest FROM request_started_duty_receipt WHERE singleton=1
         AND contract='proxy.started-duty.v1/replaces-164' AND NOT legacy_writers_active AND legacy_sweep_complete),
      'quota',EXISTS(SELECT FROM schema_migrations WHERE version=178 AND name='upstream_quota_history'),
      'relation',to_regclass('upstream_quota_history') IS NOT NULL,
      'present',count(to_regclass(idx)), 'ready',count(*) FILTER (WHERE i.indrelid=to_regclass(tbl)
        AND i.indisvalid AND i.indisready AND i.indislive),
      'upgrade',(SELECT row_to_json(m) FROM schema_migrations m WHERE version=178),
      'definitions',json_agg(json_build_array(i.indexrelid,pg_get_indexdef(i.indexrelid)) ORDER BY idx),
      'building',(SELECT count(*) FROM pg_stat_progress_create_index WHERE datname=current_database()))
    FROM expected LEFT JOIN pg_index i ON i.indexrelid=to_regclass(idx)`));
  const upgraded = generation === 178;
  assert(row.generation === generation && row.base.at(-1).name === 'model_route_context_window');
  assert(/^[a-f0-9]{64}$/.test(row.started) && row.quota === upgraded && row.relation === upgraded);
  assert(row.present === (upgraded || prepared ? 6 : 0) && row.ready === row.present && row.building === 0);
  evidence({ phase, generation, indexes_ready: row.ready, quota: row.quota });
  return { prefix: sha256(JSON.stringify([row.base, row.started])), upgrade: sha256(JSON.stringify(row.upgrade)),
    indexes: sha256(JSON.stringify(row.definitions)) };
}

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const barrier = `SELECT pid FROM pg_locks JOIN pg_stat_activity USING(pid)
  WHERE application_name='handoff-gate' AND relation='ledger_entries'::regclass AND mode='ShareLock' AND granted`;
async function holdGate(app: string, begin: string, marker: string, user?: 'mtc_fixture') {
  const gate = spawn('docker', ['exec', '-i', '-e', `PGAPPNAME=${app}`, ...psql(user)], {
    stdio: ['pipe', 'ignore', 'ignore'], env: { PATH: process.env.PATH },
  });
  const closed = new Promise(resolve => gate.once('close', resolve));
  gate.stdin.on('error', () => { /* checked by close status and pg_locks */ });
  gate.stdin.write(`${begin}\n`);
  try {
    await until(10, () => /^\d+$/.test(sql(marker)));
  } catch (error) {
    gate.stdin.end();
    throw error;
  }
  return async () => {
    gate.stdin.end('ROLLBACK;\n');
    assert.equal(await closed, 0);
    assert.equal(sql(marker), '');
  };
}

function holdBilling() {
  // Key creation (including its grant) has finished. Only the synthetic usage insert must wait.
  return holdGate('handoff-gate',
    "BEGIN; SET LOCAL idle_in_transaction_session_timeout='150s'; SET LOCAL lock_timeout='5s'; LOCK TABLE ledger_entries IN SHARE MODE;", barrier);
}

const claimDigest = `md5(jsonb_build_array(p.request_id,p.tenant_id,p.key_id,p.account_id,p.reservation_id,
  p.owner_token,p.fence,p.contract_digest,o.receipt_id,o.operational_digest)::text)`;
function pending(id: string, key: string) {
  assert(uuid.test(id) && uuid.test(key));
  const text = sql(`SELECT json_build_object('receipt',o.receipt_id,'tenant',o.tenant_id,
      'claim',${claimDigest})
    FROM pending_proxy_settlements p JOIN proxy_operational_terminals o
      USING(request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest)
    JOIN usage_reservations u ON u.id=p.reservation_id AND u.account_id=p.account_id AND u.key_id=p.key_id
    WHERE p.request_id='${id}' AND p.key_id='${key}' AND o.status_code=200 AND p.state='pending'
      AND p.applied_at IS NULL AND u.status='reserved' AND u.settled_at IS NULL
      AND NOT EXISTS (SELECT FROM ledger_entries WHERE source=u.id AND kind='usage')`);
  if (!text) return null;
  const row = JSON.parse(text);
  assert(uuid.test(row.tenant) && uuid.test(row.receipt));
  return row as { tenant: string; receipt: string; claim: string };
}

type Bare = { digest: string; bytes: number };
const stagingPrefix = (id: string) => `staging/proxy/${id}/request/${id}/`;
function bareSource(id: string, key: string, source: Bare) {
  assert(uuid.test(id) && uuid.test(key) && /^[0-9a-f]{64}$/.test(source.digest) && Number.isSafeInteger(source.bytes));
  return sql(`SELECT count(*) FROM request_records r
    JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
      AND o.tenant_id=r.tenant_id AND o.key_id=r.key_id AND o.reservation_id=r.reservation_id
    JOIN request_archive_spools q ON q.request_id=r.id AND q.tenant_id=r.tenant_id AND q.reservation_id=r.reservation_id
    JOIN archive_staging_attempts a ON a.attempt_id=r.id AND a.owner_id=r.id AND a.writer_token=r.id
    WHERE r.id='${id}' AND r.key_id='${key}' AND r.request_object='${stagingPrefix(id)}body.json'
      AND q.state='capturing' AND q.bound_locator IS NULL AND q.cipher_bytes=0 AND q.chunk_count=0
      AND q.body_byte_count=${source.bytes} AND q.body_blake3='${source.digest}'
      AND a.owner_kind='proxy_request' AND a.purpose='request' AND a.backend_identity IS NULL
      AND a.writer_owner='gateway-source' AND a.state='writing' AND a.intent_digest=q.body_blake3`) === '1';
}
function durable(id: string, key: string, source: Bare) {
  const row = pending(id, key);
  if (!row || !bareSource(id, key, source)) return null;
  const receipts = storage('list-objects-v2', buckets.MTC_S3, 'terminal-receipts/v1/')
    .filter(entry => entry.Key.endsWith(`/${row.receipt}.json`) && entry.Size > 0);
  if (receipts.length !== 1) return null;
  const prefix = `tenants/${row.tenant}/raw/v1/${id}/`;
  const roots = storage('list-objects-v2', buckets.MTC_S3, prefix);
  const staging = storage('list-objects-v2', buckets.MTC_S3, stagingPrefix(id));
  if (!roots.some(e => e.Key === `${prefix}response.json` && e.Size > 0)
    || staging.length !== 1 || staging[0]!.Key !== `${stagingPrefix(id)}body.json`
    || staging[0]!.Size !== source.bytes || !staging[0]!.ETag) return null;
  assert(!roots.some(e => e.Key === `${prefix}request.json`));
  return { ...row, version: receipts[0]!.ETag, staged: staging[0]!.ETag };
}
function rawRoots(tenant: string, id: string) {
  assert(uuid.test(tenant) && uuid.test(id));
  const prefix = `tenants/${tenant}/raw/v1/${id}/`;
  const roots = storage('list-objects-v2', buckets.MTC_S3, prefix);
  return ['request', 'response'].every(side => roots.some(entry => entry.Key === `${prefix}${side}.json` && entry.Size > 0));
}

// Observe the real coverage CAS and raw locator guards, not just "projected".
// A pending historical hold is never ordinary reaper eligibility.
function coverage(id: string, key: string) {
  assert(uuid.test(id) && uuid.test(key));
  const prefix = stagingPrefix(id).slice(0, -1);
  const text = sql(`WITH witness AS (
    SELECT p.semantic_snapshot_json::jsonb AS s,p.tenant_id,p.request_id,p.projected_at,o.leaf_node_hash AS leaf,
      a.state,a.historical_retirement,a.empty_observed_at,a.cleaned_at,a.next_cleanup_at,a.lease_expires_at,
      (r.request_object='${prefix}' OR r.request_object LIKE '${prefix}/%'
       OR COALESCE(r.response_object='${prefix}' OR r.response_object LIKE '${prefix}/%',false)) AS pointed
    FROM conversation_projection_outbox p
    JOIN conversation_observations o ON o.request_id=p.request_id AND o.key_id=p.key_id
    JOIN conversation_clusters c ON c.id=o.cluster_id AND c.tenant_id=p.tenant_id
    JOIN request_records r ON r.id=p.request_id AND r.key_id=p.key_id AND r.tenant_id=p.tenant_id
    JOIN archive_staging_attempts a ON a.attempt_id=r.id AND a.owner_id=r.id
      AND a.owner_kind='proxy_request' AND a.purpose='request' AND a.backend_identity IS NULL
    WHERE p.request_id='${id}' AND p.key_id='${key}' AND p.statistics_outcome='session_body'
      AND p.projected_at IS NOT NULL AND length(p.semantic_snapshot_json)<=8192 AND length(o.leaf_node_hash)>0
      AND (p.lease_owner IS NULL OR p.lease_owner='semantic-raw-retire-v1')
  ) SELECT json_build_object('revision',s->'semantic_coverage_pending'->>'revision','leaf',leaf,
    'ack',s->'semantic_coverage_ack'->'publication'=s->'semantic_coverage_pending'
      AND s->'semantic_coverage_ack'->>'leaf_node_hash'=leaf
      AND s->'semantic_coverage_ack'->>'projected_at'=projected_at::text
      AND s->'semantic_coverage_pending'->>'tenant_id'=tenant_id::text
      AND s->'semantic_coverage_pending'->>'request_id'=request_id::text
      AND s->'semantic_coverage_pending'->>'format_version'='2'
      AND (s->'semantic_coverage_pending'->>'projection_version')::int>0,
    'state',state,'hold',CASE WHEN historical_retirement IS NULL THEN 'none'
      WHEN historical_retirement LIKE 'verified:%' THEN 'verified' ELSE 'protected' END,
    'pointed',pointed,'other_references',
      EXISTS(SELECT FROM generation_assets WHERE request_id='${id}' AND (object_locator='${prefix}' OR object_locator LIKE '${prefix}/%'))
      OR EXISTS(SELECT FROM conversation_media_parts WHERE object_locator='${prefix}' OR object_locator LIKE '${prefix}/%'
        OR '${prefix}' LIKE ('%/'||content_blake3)),
    'first_empty',empty_observed_at IS NOT NULL,'stable',cleaned_at-empty_observed_at>=60000,
    'due',next_cleanup_at<=extract(epoch FROM clock_timestamp())*1000,
    'leased',lease_expires_at>extract(epoch FROM clock_timestamp())*1000) FROM witness`);
  return text ? JSON.parse(text) : null;
}

// The live writer must no longer be able to settle when the gate is released.
async function drained() {
  await until(30, () => sql(`SELECT count(*) FROM pg_stat_activity
    WHERE datname=current_database() AND usename='mtc_fixture'`) === '0');
}
async function interrupt(id: string, key: string, source: Bare) {
  phase = 'old-remote-receipt';
  await until(60, () => durable(id, key, source) !== null && sql(`SELECT EXISTS(
    SELECT FROM pg_locks WHERE relation='ledger_entries'::regclass AND NOT granted
      AND mode='RowExclusiveLock' AND (${barrier})=ANY(pg_blocking_pids(pid)))`) === 't');
  const before = durable(id, key, source);
  assert(before);
  stop('gateway', true);
  await drained();
  const proof = durable(id, key, source);
  assert(proof && proof.version);
  assert.deepEqual(proof, before);
  stagedVersion = proof.staged;
  const original = (await placement('counts')).original;
  assert(original.request_acks_withheld > 0 && !original.old_paths.source_recovery);
  const cas = `tenants/${proof.tenant}/cas/v1/blake3/${source.digest.slice(0, 2)}/${source.digest}`;
  for (const bucket of Object.values(buckets)) {
    assert.equal(storage('list-objects-v2', bucket, cas).length, 0);
    if (bucket !== buckets.MTC_S3) {
      assert.equal(storage('list-objects-v2', bucket, `archive-primary/v1/tenants/${proof.tenant}/raw/v1/${id}/`).length, 0);
      assert.equal(storage('list-objects-v2', bucket, stagingPrefix(id)).length, 0);
    }
  }
  assert(/^\d+$/.test(sql(barrier)));
  evidence({ phase, bare_request: true, request_cas: 0, request_root: 0, response_root: 1,
    staging_ack_lost: true, exact_bytes_and_intent: true, remote_receipts: 1, charged: 0, old_connections: 0, ledger_wait_confirmed: true });
  return proof;
}

function settled(id: string, key: string) {
  assert(uuid.test(id) && uuid.test(key));
  const text = sql(`SELECT json_build_object('claim',${claimDigest},'receipt',p.receipt_id,'tenant',p.tenant_id,
      'financial',md5(jsonb_build_array(l,u,p.receipt_digest,p.applied_at)::text))
    FROM pending_proxy_settlements p JOIN proxy_operational_terminals o
      USING(request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest)
    JOIN usage_reservations u ON u.id=p.reservation_id AND u.key_id=p.key_id AND u.account_id=p.account_id
    JOIN ledger_entries l ON l.source=u.id AND l.key_id=u.key_id AND l.account_id=u.account_id
    WHERE p.request_id='${id}' AND p.key_id='${key}' AND p.state='applied' AND p.receipt_id=o.receipt_id
      AND o.status_code=200 AND p.status_code=200 AND p.applied_at IS NOT NULL AND length(p.receipt_digest)>0
      AND u.status='settled' AND u.settled_at IS NOT NULL AND u.actual_micros=4 AND p.cost_micros=u.actual_micros
      AND l.kind='usage' AND l.amount_micros=-4 AND l.idempotency_key='metered-usage:'||u.id
      AND (SELECT count(*) FROM ledger_entries WHERE source=u.id AND kind='usage')=1`);
  return text ? JSON.parse(text) : null;
}

// Eligibility at observation time, not a substitute for the Worker's own
// digest/claim validation. The recovery scan does not filter on owner expiry.
function recoveryState(id: string, key: string) {
  assert(uuid.test(id) && uuid.test(key));
  const before = Date.now();
  const text = sql(`WITH tick AS (SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint AS ms)
    SELECT json_build_object('db_after_probe_start_ms',ms-${before},
      'pending',p.state='pending','unknown',p.unknown_reason IS NOT NULL,
      'scan_due',p.state='pending' AND p.updated_at<=ms,'updated_age_ms',ms-p.updated_at,
      'recorded_age_ms',ms-o.recorded_at,'operational_identity',o.receipt_id IS NOT NULL,
      'request_owner',CASE WHEN r.id IS NULL THEN 'absent' WHEN r.proxy_owner_token IS NULL THEN 'cleared'
        WHEN r.proxy_owner_token=p.owner_token THEN 'same' ELSE 'different' END,
      'lease_remaining_ms',r.proxy_owner_expires_at-ms,
      'scan_select',has_table_privilege('mtc_fixture','pending_proxy_settlements','SELECT')
        AND has_table_privilege('mtc_fixture','proxy_operational_terminals','SELECT'),
      'settlement_acl',has_table_privilege('mtc_fixture','pending_proxy_settlements','UPDATE')
        AND has_table_privilege('mtc_fixture','usage_reservations','UPDATE')
        AND has_table_privilege('mtc_fixture','ledger_entries','INSERT'),
      'lock_waiters',(SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
        AND usename='mtc_fixture' AND wait_event_type='Lock'))
    FROM pending_proxy_settlements p CROSS JOIN tick LEFT JOIN proxy_operational_terminals o
      USING(request_id,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest)
    LEFT JOIN request_records r ON r.id=p.request_id AND r.created_at=o.request_created_at
      AND r.tenant_id=p.tenant_id AND r.key_id=p.key_id AND r.reservation_id=p.reservation_id
    WHERE p.request_id='${id}' AND p.key_id='${key}'`);
  return text ? { ...JSON.parse(text), probe_ms: Date.now() - before } : { missing: true };
}

const trafficUrl = 'http://127.0.0.1:19001/__test__/receipt-traffic';
async function placement(stage: 'original' | 'takeover' | 'fresh' | 'counts', bare?: { id: string; etag: string }) {
  const response = await fetch(`http://127.0.0.1:19001/__test__/placement/${stage}`, {
    headers: bare ? { 'x-bare-request': bare.id, 'x-bare-etag': bare.etag } : undefined,
    method: stage === 'counts' ? 'GET' : 'POST', redirect: 'error', signal: AbortSignal.timeout(2000),
  });
  assert.equal(response.status, stage === 'counts' ? 200 : 204);
  return stage === 'counts' ? await response.json() : null;
}

async function recoveryProbe(id: string, key: string, started: number, stage: string) {
  const db = recoveryState(id, key);
  const worker = recoveryEvents(started);
  const response = await fetch(trafficUrl, { redirect: 'error', signal: AbortSignal.timeout(1500) });
  assert.equal(response.status, 200);
  const stats = await response.json() as Record<string, number>;
  const traffic = Object.fromEntries(['directory_ok', 'listing_ok', 'get_ok', 'denied', 'not_found',
    'other_failure', 'first_directory_done_ms', 'first_get_ms', 'last_directory_start_ms', 'directory_after_get'].map(field =>
    [field, Number.isSafeInteger(stats[field]) && stats[field]! >= 0 ? stats[field] : null]));
  evidence({ phase, stage, elapsed_ms: Date.now() - started, db, worker, traffic });
}

async function published(id: string, key: string) {
  assert(uuid.test(id) && uuid.test(key));
  const read = sql(`WITH verified AS (
      SELECT r.id,r.tenant_id,r.created_at,r.key_id FROM request_records r
      JOIN request_record_locators l ON l.id=r.id AND l.created_at=r.created_at AND l.tenant_id=r.tenant_id AND l.key_id=r.key_id
      JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
        AND o.key_id=r.key_id AND o.tenant_id=r.tenant_id AND o.reservation_id=r.reservation_id
      JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.created_at=r.created_at AND t.key_id=r.key_id
        AND t.tenant_id=r.tenant_id AND t.account_id=o.account_id AND t.reservation_id=r.reservation_id
      JOIN request_stats_facts f ON f.request_id=r.id AND f.key_id=r.key_id AND f.tenant_id=r.tenant_id AND f.created_at=r.created_at
      JOIN conversation_projection_outbox c ON c.request_id=r.id AND c.tenant_id=r.tenant_id AND c.key_id=r.key_id
      WHERE r.id='${id}' AND r.key_id='${key}' AND r.status_code=200 AND r.completed_at IS NOT NULL
        AND r.cost_micros=4 AND f.cost_micros=4 AND t.cost_micros=4 AND f.input_tokens=2 AND f.output_tokens=1
        AND o.finished_event_pending=0 AND o.finished_event_envelope_json IS NULL
        AND l.finished_event_envelope_json IS NULL AND l.archive_event_envelope_json IS NULL
        AND t.statistics_outcome='applied' AND t.account_projected_at IS NOT NULL AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body'
    ), expected AS (
      SELECT 'native' AS source,id,tenant_id,created_at,key_id FROM verified UNION ALL
      SELECT 'event',e.event_id,e.tenant_id,e.event_at,e.key_id FROM request_events e
      JOIN verified v ON e.request_id=v.id AND e.tenant_id=v.tenant_id AND e.key_id=v.key_id WHERE e.event_kind='finished'
    )
    SELECT json_build_object('id',e.id,'tenant',e.tenant_id,'key',e.key_id,'source',e.source,
      'ts',e.created_at::text,'rev',h.head_revision::text,'hash',h.acknowledged_hash)
    FROM expected e LEFT JOIN request_history_identities h ON h.source=e.source AND h.request_id=e.id
      AND h.tenant_id=e.tenant_id AND h.key_id=e.key_id AND h.created_at=e.created_at
      AND h.head_revision=h.acknowledged_revision AND h.head_revision>0
    WHERE (SELECT mode FROM request_history_state WHERE id=1)='shadow' ORDER BY e.source`);
  if (!read) return null;
  const rows = read.split('\n').map(line => JSON.parse(line));
  assert(rows.length <= 2);
  if (rows.length !== 2 || !rows.every(row => row.hash?.length === 64)) return null;
  assert(rows[0].source === 'event' && uuid.test(rows[0].id) && rows[1].source === 'native' && rows[1].id === id);
  const response = await fetch('http://127.0.0.1:8123/', { method: 'POST', signal: AbortSignal.timeout(5000),
    body: `SELECT toString(request_id) AS id,toString(tenant_id) AS tenant,toString(key_id) AS key,source,
      toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
      FROM request_history_v1 FINAL WHERE deleted=0 AND request_id IN ('${id}','${rows[0].id}')
      AND source IN ('native','event') ORDER BY source FORMAT JSONEachRow` });
  assert.equal(response.status, 200);
  assert.deepEqual((await response.text()).trim().split('\n').map(line => JSON.parse(line)), rows);
  return rows[0].id as string;
}

type Stream = Awaited<ReturnType<typeof runImageContract>>;
async function controlRootProbe(stream: Stream, tenant: string, generation: 'old' | 'fresh',
  primary: { Key: string; Size: number }[]) {
  assert(uuid.test(tenant) && uuid.test(stream.requestId) && stream.controlRaw);
  const probeUrl = 'http://127.0.0.1:19001/__test__/control-roots';
  for (const side of ['request', 'response'] as const) {
    assert.deepEqual([...running.keys()], ['control']);
    checkProcesses();
    const arm = await fetch(probeUrl, { method: 'POST', redirect: 'error', signal: AbortSignal.timeout(1500),
      headers: { 'x-fixture-root': `${tenant}:${stream.requestId}:${side}` } });
    assert.equal(arm.status, 204);
    const primaryFence = primary.some(o => o.Key ===
      `archive-primary/v1/tenants/${tenant}/semantic/v2/requests/${stream.requestId}/retired-${side}.json` && o.Size > 0);
    const store = generation === 'fresh' || primaryFence ? 'active' : 'old';
    const status = await stream.controlRaw(side, primaryFence);
    const witness = await fetch(probeUrl, { redirect: 'error', signal: AbortSignal.timeout(1500) });
    assert.equal(witness.status, 200);
    const counts = await witness.json() as Record<string, number>;
    const kind = status === 200 ? 'raw' : 'fence';
    evidence({ phase, generation, store, side, status, kind, counts });
    if (primaryFence) assert.equal(status, 404);
    if (generation === 'fresh' && !primaryFence) assert.equal(status, 200);
    assert(counts[`${store}_${kind}_200`]! > 0);
    assert(!Object.keys(counts).some(label => !label.endsWith('_200') && !label.endsWith('_404')));
    if (status === 404) assert(counts.old_coverage_200! > 0);
    if (store === 'active') {
      assert(!counts[`old_${kind}_200`] && !counts[`historical_${kind}_200`]);
    } else {
      assert(counts[`active_${kind}_404`]! > 0 && counts[`historical_${kind}_404`]! > 0);
    }
    checkProcesses();
  }
}

async function checkpoint({ requestId, keyId }: Stream) {
  const payment = settled(requestId, keyId);
  assert(payment);
  let event: string | null = null;
  await until(90, async () => Boolean(event = await published(requestId, keyId)));
  return { payment, event };
}

async function checkCleanup({ requestId, keyId }: Stream) {
  phase = 'bare-staging-cleanup';
  const proof = coverage(requestId, keyId);
  assert(proof?.ack === true && proof.pointed === false && proof.other_references === false);
  const objects = storage('list-objects-v2', buckets.MTC_S3, stagingPrefix(requestId));
  const counts = await placement('counts');
  const deletes = counts.takeover.original_request_delete + counts.fresh.original_request_delete;
  const retained = Boolean(stagedVersion && objects.length === 1 && objects[0]!.ETag === stagedVersion
    && objects[0]!.Key === `${stagingPrefix(requestId)}body.json`);
  const protectedSource = proof.hold === 'protected';
  evidence({ phase, state: proof.state, historical: proof.hold, covered: proof.ack, referenced: false,
    same_staging_retained: retained, exact_deletes: deletes, first_empty: proof.first_empty,
    stable: proof.stable, due: proof.due, leased: proof.leased ?? false });
  assert(proof.state === 'cleanup_pending' || proof.state === 'cleaned');
  if (protectedSource) {
    assert(proof.state === 'cleanup_pending' && !proof.first_empty && retained && deletes === 0);
  } else {
    assert(proof.hold === 'verified');
    if (proof.state === 'cleaned') assert(proof.stable && !objects.length);
    else assert(retained || !objects.length);
  }
}

async function prepare(oldImage: string, candidate: string) {
  phase = 'old-177';
  for (const bucket of Object.values(buckets).slice(1)) storage('create-bucket', bucket);
  // A disconnected PostgreSQL client may leave a waiter until lock_timeout.
  // Keep the fence held past that deadline; never unlock with an old backend alive.
  docker(['exec', '-i', ...psql()], {}, 10_000, `CREATE ROLE mtc_fixture LOGIN NOSUPERUSER PASSWORD '${pg}';
    ALTER ROLE mtc_fixture SET lock_timeout='10s';
    ALTER DATABASE token_center_test OWNER TO mtc_fixture;`);
  launch(oldImage, false, 'migrate');
  const empty = schema(177);
  // The snapshot must be visible to the non-superuser preparer, and must
  // prevent even the first INVALID catalog entry, not just delay the build.
  phase = 'prepare-refused';
  const marker = `SELECT pid FROM pg_stat_activity WHERE datname=current_database()
    AND usename='mtc_fixture' AND application_name='handoff-177'
    AND state='idle in transaction' AND backend_xmin IS NOT NULL`;
  const release = await holdGate('handoff-177', `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
    SET LOCAL idle_in_transaction_session_timeout='60s';
    SELECT 1/((max(version)=177)::int) FROM schema_migrations;`, marker, 'mtc_fixture');
  try {
    launch(candidate, true, 'migrate', 'blocked');
    assert.deepEqual(schema(177), empty);
    assert(/^\d+$/.test(sql(marker)));
  } finally {
    await release();
  }
  phase = 'old-roles';
  await start(oldImage, false, 'gateway');
  const install = spawnSync(process.execPath, ['tests/ops/projector-delivery-reader/install.ts'], {
    timeout: 180_000, env: { PATH: process.env.PATH, GITHUB_ACTIONS: 'true', E2E_HISTORY_IMAGE: '1', IMAGE_READER_HANDOFF: 'true', E2E_PG_PASSWORD: pg },
  });
  assert.equal(install.status, 0);
  assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'), 'shadow');
  launch(oldImage, false, 'history');
  await start(oldImage, false, 'control');
  await start(oldImage, false, 'worker');
  await start(oldImage, false, 'gateway-2');
  await start(oldImage, false, 'gateway-incident-surge');
  const [original, prepared] = await Promise.all([
    runImageContract({ verifyPublished: true, stagingWriter: 'legacy' }),
    prepareDuringDispatch(oldImage, candidate, empty),
  ]);
  const { base, request } = prepared;
  assert.equal(original.requestId, request);
  const baseline = await checkpoint(original);
  phase = 'prepare-idempotent';
  launch(candidate, true, 'migrate', 'prepare');
  assert.deepEqual(schema(177, true), base);
  assert.deepEqual(await checkpoint(original), baseline);
  checkProcesses();
  for (const role of Object.keys(ports) as Role[]) assert.equal((await probe(role)).category, 'ready');
  evidence({ phase, old_roles_ready: 5, ledger_unchanged: true, same_index_oids: true, same_billing_and_event: true });
  stop('gateway-incident-surge');
  stop('gateway-2');
  stop('worker');
  stop('history');
  return { base, prior: [{ stream: original, proof: baseline }] };
}

async function prepareDuringDispatch(oldImage: string, candidate: string, empty: ReturnType<typeof schema>) {
  const gate = `${process.env.RUNNER_TEMP}/prepare-177`;
  await until(30, () => existsSync(`${gate}.held`));
  phase = 'prepare-during-dispatch';
  const claim = () => sql(`SELECT json_build_object('request',p.request_id,'identity',md5(jsonb_build_array(
      p.tenant_id,p.key_id,p.account_id,p.reservation_id,p.owner_token,p.fence,p.contract_digest,u)::text))
    FROM pending_proxy_settlements p JOIN usage_reservations u
      ON u.id=p.reservation_id AND u.account_id=p.account_id AND u.key_id=p.key_id
    WHERE p.state='pending' AND p.receipt_id IS NULL AND u.status='reserved' AND u.settled_at IS NULL
      AND NOT EXISTS (SELECT FROM ledger_entries WHERE kind='usage')`);
  try {
    assert(running.size === 6 && [...running.values()].every(id => id === oldImage));
    const before = claim();
    const request = JSON.parse(before).request;
    assert(uuid.test(request));
    launch(candidate, true, 'migrate', 'prepare');
    const base = schema(177, true);
    assert.equal(base.prefix, empty.prefix);
    assert.equal(claim(), before);
    checkProcesses();
    evidence({ phase, same_request_in_flight: true, old_processes: 6, usage_entries: 0, ledger_unchanged: true });
    return { base, request };
  } finally {
    writeFileSync(`${gate}.release`, '', { flag: 'wx' });
  }
}

async function upgrade(candidate: string, base: ReturnType<typeof schema>) {
  let release: Awaited<ReturnType<typeof holdBilling>> | undefined;
  phase = 'gate-after-grant';
  return runImageContract({
    verifyPublished: true,
    stagingWriter: 'legacy-restaged-request',
    primaryRetirement: true, exerciseStaging: true,
    beforeStream: async () => {
      stop('control');
      release = await holdBilling();
      await placement('original');
    },
    afterStream: async (id, key, wire) => {
      assert(release);
      const source = { digest: blake3(Buffer.from(wire)), bytes: Buffer.byteLength(wire) };
      const proof = await interrupt(id, key, source);
      await placement('takeover', { id, etag: proof.staged });
      await release();
      release = undefined;
      phase = 'migrate-178';
      assert(drainFirst && running.size === 0);
      assert.deepEqual(schema(177, true), base);
      await drained();
      launch(candidate, true, 'migrate');
      const upgraded = schema(178);
      assert.equal(upgraded.prefix, base.prefix);
      assert.equal(upgraded.indexes, base.indexes);
      launch(candidate, true, 'migrate');
      assert.deepEqual(schema(178), upgraded);
      await drained();
      assert.deepEqual(durable(id, key, source), proof);
      assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'), 'shadow');
      evidence({ phase, history_mode: 'shadow', old_writer_connections: 0, all_prepared_oids_and_definitions_reused: true });
      phase = 'worker-only-recovery';
      evidence({ phase, stage: 'before_launch', db: recoveryState(id, key) });
      const armed = await fetch(trafficUrl, { method: 'POST', headers: { 'x-fixture-receipt': proof.receipt },
        redirect: 'error', signal: AbortSignal.timeout(1500) });
      assert.equal(armed.status, 204);
      const started = Number(armed.headers.get('x-fixture-start-ms'));
      assert(Number.isSafeInteger(started) && started > 0);
      await start(candidate, true, 'worker');
      // Sample the startup scan, subsequent namespace discovery and owner
      // expiry within the unchanged settlement deadline. Do not wake a lane.
      const milestones = [5000, 65000, 95000];
      try {
        await until(120, async () => {
          if (settled(id, key)) return true;
          if (milestones.length && Date.now() - started >= milestones[0]!) {
            milestones.shift();
            await recoveryProbe(id, key, started, 'pending');
          }
          return false;
        });
      } catch {
        evidence({ phase, still_pending: Boolean(pending(id, key)),
          unknown: sql(`SELECT EXISTS(SELECT FROM pending_proxy_settlements
            WHERE request_id='${id}' AND unknown_reason IS NOT NULL)`) === 't',
          remote_still_present: storage('list-objects-v2', buckets.MTC_S3, 'terminal-receipts/v1/')
            .some(e => e.Key.endsWith(`/${proof.receipt}.json`) && e.ETag === proof.version) });
        await recoveryProbe(id, key, started, 'failed');
        throw new Error('settlement not proved');
      }
      await recoveryProbe(id, key, started, 'settled');
      const recovered = settled(id, key);
      assert(recovered.claim === proof.claim && recovered.receipt === proof.receipt);
      evidence({ phase, recovered: 1, original_receipt: true, usage_entries: 1, cost_micros: 4 });
      phase = 'worker-only-bare-source';
      assert.deepEqual([...running.keys()], ['worker']);
      await until(90, async () => (await placement('counts')).takeover.original_request_version_get > 0);
      const observed = (await placement('counts')).takeover;
      evidence({ phase, same_version_get: observed.original_request_version_get });
      await until(90, () => coverage(id, key)?.ack === true);
      const witness = coverage(id, key);
      assert(witness?.ack && /^[1-9][0-9]*$/.test(witness.revision));
      const prefix = `tenants/${proof.tenant}/semantic/v2/requests/${id}/${witness.revision}`;
      const publication = exactFixtureMetadata(`${prefix}.json`);
      const receipt = exactFixtureMetadata(`${prefix}-coverage.json`);
      const manifest = boundManifest(publication, { request_id: id, tenant_id: proof.tenant, revision: witness.revision });
      assert.deepEqual(receipt.publication, publication);
      assert.deepEqual(receipt.raw_sources, manifest.raw_sources);
      assert.equal(receipt.binding.node_hash, witness.leaf);
      const raw = manifest.raw_sources.request;
      assert(raw.blake3_digest === source.digest && raw.size_bytes === source.bytes);
      const cas = `tenants/${proof.tenant}/cas/v1/blake3/${source.digest.slice(0, 2)}/${source.digest}`;
      assert([cas, `${cas}.mtcz1`].some(path => raw.object_locator === `stores/training/${readerIdentity}/${path}`));
      assert(manifest.raw_sources.response.object_locator.startsWith(`tenants/${proof.tenant}/cas/v1/`));
      assert.deepEqual(settled(id, key), recovered);
      evidence({ phase, source_digest_match: true, request_cas: 'active', response_cas: 'legacy', coverage_ack: true });
      phase = 'reader-on-178';
      launch(candidate, true, 'history');
      await start(candidate, true, 'control');
      await start(candidate, true, 'gateway-incident-surge');
      await start(candidate, true, 'gateway-2');
      await start(candidate, true, 'gateway');
      assert.deepEqual(settled(id, key), recovered);
    },
  }).finally(async () => { if (release) await release(); });
}

async function main() {
  assert(drainFirst && next === process.env.INPUT_SHA && process.env.BARE_STAGING === 'true'
    && process.env.PREPARE_ON_177 === 'true' && process.env.RUNNER_TEMP);
  evidence({ phase, plan, old, next, head: process.env.INPUT_HEAD, tree: process.env.INPUT_TREE,
    producer: process.env.INPUT_RUN, artifact: process.env.INPUT_ARTIFACT, digest: process.env.INPUT_DIGEST,
    harness: process.env.GITHUB_SHA, run: process.env.GITHUB_RUN_ID, runtime_only: runtime });
  const oldImage = image(registry + 'b6976b2bbb0483eca8fd0ba9ac53731bec28314ec922e7f16f5d094feda6087d', old);
  const candidate = image(registry + '494d3f9844c16c35227557f1fb63765161ae34d1b57f840fe93ca8bdd3e4932d', runtime);
  assert.notEqual(candidate, oldImage);
  const { base, prior } = await prepare(oldImage, candidate);
  const takeOver = async () => {
    const interrupted = await upgrade(candidate, base);
    prior.push({ stream: interrupted, proof: await checkpoint(interrupted) });
  };
  if (drainFirst) {
    // No new serving role runs on the old schema. Leave one settled predecessor
    // and one unbilled successor for the same replacement, then read both back.
    phase = 'old-settled-backlog';
    const backlog = await runImageContract({
      verifyPublished: true, stagingWriter: 'legacy', primaryRetirement: true,
      afterStream: async (id, key) => {
        await until(60, () => {
          if (!settled(id, key)) return false;
          const tenant = sql(`SELECT o.tenant_id FROM proxy_operational_terminals o
            JOIN terminal_projection_outbox t USING(request_id,tenant_id,key_id,account_id,reservation_id)
            WHERE o.request_id='${id}' AND o.key_id='${key}' AND o.finished_event_pending=1
              AND o.finished_event_envelope_json IS NOT NULL AND t.projected_at IS NULL`);
          return Boolean(tenant) && rawRoots(tenant, id);
        });
        const paid = settled(id, key);
        assert(paid);
        evidence({ phase, settled: 1, finished_pending: 1, projected: 0, raw_sides: 2 });
        await takeOver();
        assert.deepEqual(settled(id, key), paid);
      },
    });
    prior.push({ stream: backlog, proof: await checkpoint(backlog) });
  } else {
    await takeOver();
  }
  phase = 'restart';
  stop('worker');
  await start(candidate, true, 'worker');
  // Require real post-restart work, not merely a second readiness response.
  await placement('fresh');
  const fresh = await runImageContract({ verifyPublished: true, stagingWriter: 'legacy',
    primaryRetirement: true, exerciseStaging: true });
  prior.push({ stream: fresh, proof: await checkpoint(fresh) });
  for (const [index, { stream, proof }] of prior.entries()) {
    phase = ['original-published', 'original-recovered', 'original-backlog', 'new-request'][index]!;
    assert(stream.rereadPublished && stream.readControl);
    await stream.rereadPublished();
    await stream.rereadPublished(18084);
    await stream.rereadPublished(18085);
    await stream.readControl();
    assert.deepEqual(await checkpoint(stream), proof);
    evidence({ phase, self_body: true, second_gateway_body: true, surge_body: true,
      control_dialogue: true, billing_micros: 4, unique_charge: true,
      finished_unchanged: true, history_pair_verified: true });
  }
  assert.equal(new Set(prior.map(row => row.stream.requestId)).size, 4);
  assert.equal(new Set(prior.map(row => row.proof.event)).size, 4);
  const markers = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n')
    .map(line => JSON.parse(line).marker_sha256);
  assert.deepEqual(markers.sort(), prior.map(({ stream }) => sha256(`synthetic image e2e ${stream.nonce}`)).sort());
  assert.equal(sql(`SELECT count(*) FROM ledger_entries WHERE kind='usage'`), '4');
  assert.equal(sql(`SELECT count(*) FROM pending_proxy_settlements WHERE state='pending'`), '0');
  phase = 'placement';
  const traffic = await placement('counts');
  evidence({ phase, ...traffic });
  for (const sample of [traffic.original, traffic.takeover, traffic.fresh]) {
    assert.equal(sample.historical_write, 0);
    assert.equal(sample.active_staging, (sample.active_paths.media_body ?? 0) + (sample.active_paths.media_page ?? 0));
    assert.equal(sample.old_staging_write, (sample.old_paths.staging_request ?? 0) + (sample.old_paths.staging_response ?? 0));
  }
  assert(traffic.original.old_staging_write > 0 && traffic.takeover.old_receipt_get > 0
    && traffic.takeover.old_root_get > 0 && traffic.takeover.old_cas_get > 0);
  assert(traffic.original.request_acks_withheld > 0 && traffic.takeover.original_request_version_get > 0);
  assert(traffic.fresh.old_staging_write > 0 && traffic.fresh.active_cas > 0 && traffic.fresh.active_raw >= 2);
  assert(traffic.fresh.old_paths.publication > 0 && traffic.fresh.old_paths.coverage > 0);
  // Freeze application writes before listing, without changing any reader's
  // backend identity. Only Control can issue S3 reads in this window.
  phase = 'control-isolation';
  for (const role of ['worker', 'history', 'gateway-incident-surge', 'gateway-2', 'gateway'] as const) stop(role);
  phase = 'final-list';
  const primary = storage('list-objects-v2', buckets.MTC_ARCHIVE_OBJECT_S3, 'archive-primary/v1/');
  const legacy = storage('list-objects-v2', buckets.MTC_S3, 'tenants/');
  for (const { stream } of prior) {
    const prefix = `/semantic/v2/requests/${stream.requestId}/`;
    for (const suffix of [/\/\d+\.json$/, /\/\d+-coverage\.json$/]) {
      assert(legacy.some(o => o.Key.includes(prefix) && suffix.test(o.Key) && o.Size > 0));
      assert(!primary.some(o => o.Key.includes(prefix) && suffix.test(o.Key)));
    }
  }
  for (const side of ['request', 'response']) {
    const suffix = `/raw/v1/${fresh.requestId}/${side}.json`;
    assert(primary.some(o => o.Key.endsWith(suffix) && o.Size > 0));
    assert(!legacy.some(o => o.Key.endsWith(suffix)));
  }
  evidence({ phase, legacy_publication_pairs: 4, fresh_primary_sides: 2,
    original_staging_keys_read: traffic.takeover.original_staging_keys_read, physical_route_changed: true });
  phase = 'control-roots';
  await controlRootProbe(fresh, prior[3]!.proof.payment.tenant, 'fresh', primary);
  await controlRootProbe(prior[0]!.stream, prior[0]!.proof.payment.tenant, 'old', primary);
  await checkCleanup(prior[1]!.stream);
  phase = 'restore-readers';
  await start(candidate, true, 'worker');
  launch(candidate, true, 'history');
  for (const role of ['gateway-incident-surge', 'gateway-2', 'gateway'] as const) await start(candidate, true, role);
  for (const { stream, proof } of prior) assert.deepEqual(await checkpoint(stream), proof);
  assert.equal(sql(`SELECT count(*) FROM ledger_entries WHERE kind='usage'`), '4');
  assert.equal(sql(`SELECT count(*) FROM pending_proxy_settlements WHERE state='pending'`), '0');
  phase = 'final-readiness';
  checkProcesses();
  assert.equal(running.get('history'), candidate);
  for (const role of Object.keys(ports) as Role[]) {
    assert.equal(running.get(role), candidate);
    const status = await probe(role);
    evidence({ phase, role, ...status });
    assert.equal(status.category, 'ready');
  }
  checkProcesses();
  const finalSchema = schema(178);
  assert.equal(finalSchema.prefix, base.prefix);
  assert.equal(finalSchema.indexes, base.indexes);
  await checkCleanup(prior[1]!.stream);
  evidence({ phase: 'accepted', plan, old, next, upgrade: '177->178', indexes: 6, recovered: 1,
    live_prepare: true, idempotent_prepare: true, blocked_before_ddl: true, reused_six_indexes: true,
    original_staging_version_read: true, original_request_digest_verified: true,
    streams: 4, usage_entries: 4, finished: 4, bodies: 4, history_pairs: 4, replayed: 0,
    history_mode: 'shadow', control_dialogues: 4, old_store_still_writable_required: true });
}

main().catch(async (error: unknown) => {
  // No service logs, object keys, SQL, request payloads or credential-bearing errors.
  const location = error instanceof Error
    ? error.stack?.match(/^\s+at .*\/(reader-handoff|image-contract|retirement-contract)\.ts:(\d+):\d+\)?$/m)
    : null;
  const windows = await placement('counts').catch(() => null);
  if (windows) evidence({ phase: 'placement-at-failure', ...windows });
  evidence({ phase, plan, next, roles: [...running.keys()].map(state), http: error instanceof HttpFailure ? error.status : null,
    accepted: false, check: location ? `${location[1]}:${location[2]}` : 'unknown' });
  process.exitCode = 1;
});
