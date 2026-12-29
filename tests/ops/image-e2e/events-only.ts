/** Only the original image migrates. The signed candidate previews, applies and replays one pinned event manifest. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence, sendImageStream, sha256 } from './image-contract.ts';

type Row = Record<string, any>;
type Stream = Awaited<ReturnType<typeof sendImageStream>>;
const service = ['image-e2e-service', '/usr/local/bin/memeloop-token-center'];
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const list = (ids: string[]) => {
  assert(ids.length && ids.every(id => uuid.test(id)));
  return `'${ids.join("','")}'`;
};

function docker(args: string[], timeout = 15_000): string {
  const run = spawnSync('docker', ['exec', ...args], { encoding: 'utf8', timeout });
  assert.equal(run.status, 0);
  return run.stdout.trim();
}

function read(sql: string): Row[] {
  return docker(['image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test', '-c', sql])
    .split('\n').filter(Boolean).map(line => JSON.parse(line));
}

function query(sql: string): Row[] {
  return read(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL statement_timeout='5s'; ${sql}; ROLLBACK;`);
}

async function until(seconds: number, check: () => boolean | Promise<boolean>) {
  const deadline = performance.now() + seconds * 1000;
  while (!await check()) {
    assert(performance.now() < deadline, 'convergence deadline');
    await delay(500);
  }
}

async function startControl() {
  const port = 18081;
  docker(['-d', '-e', `MTC_LISTEN=127.0.0.1:${port}`, '-e', 'MTC_RUN_MIGRATIONS_ON_START=false',
    ...service, 'serve', '--role', 'control']);
  await until(60, async () => {
    const response = await fetch(`http://127.0.0.1:${port}/readyz`, { signal: AbortSignal.timeout(2000) }).catch(() => null);
    await response?.body?.cancel();
    return response?.status === 200;
  });
}

function onceUpstream(streams: Stream[]) {
  const markers = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n')
    .map(line => JSON.parse(line).marker_sha256);
  assert.deepEqual(markers.sort(), streams.map(s => sha256(`synthetic image e2e ${s.fixture.nonce}`)).sort());
}

function schema177() {
  const [row] = query(`SELECT json_build_object(
    'version', max(version), 'last', (array_agg(name ORDER BY version DESC))[1],
    'ledger', json_agg(row_to_json(m) ORDER BY version),
    'started', (SELECT source_digest FROM request_started_duty_receipt WHERE singleton=1
      AND contract='proxy.started-duty.v1/replaces-164' AND NOT legacy_writers_active AND legacy_sweep_complete),
    'shadow', (SELECT mode='shadow' FROM request_history_state WHERE id=1),
    'quota', to_regclass('upstream_quota_history') IS NOT NULL,
    'indexes', (SELECT count(to_regclass(idx)) FROM unnest(ARRAY[
      'terminal_pending_fact_order_idx','terminal_projection_session_idx','conversation_semantic_retirement_due_idx',
      'archive_staging_eligible_cleanup_idx','archive_staging_writing_owner_idx']) AS names(idx)))
    FROM schema_migrations m`);
  assert(row && row.version === 177 && row.last === 'model_route_context_window' && row.shadow === true);
  assert.match(row.started, /^[0-9a-f]{64}$/);
  assert(row.quota === false && row.indexes === 0);
  return row;
}

type Phase = 'preview' | 'apply' | 'repeat';
function withManifest(r: Row, verify: (recover: (phase: Phase) => Row) => void) {
  assert([r.id, r.tenant, r.key, r.account, r.reservation].every(v => typeof v === 'string' && uuid.test(v)));
  const manifest = JSON.stringify([{ request_id: r.id, tenant_id: r.tenant, key_id: r.key, account_id: r.account,
    reservation_id: r.reservation, created_at: r.at }]) + '\n';
  const dir = mkdtempSync(join(tmpdir(), 'image-events-'));
  const file = join(dir, 'identities.json');
  const target = '/reviewed-events/identities.json';
  const image = `${process.env.SOURCE}@${process.env.AMD_DIGEST}`;
  assert.equal(image, 'ghcr.io/memeloop-online/memeloop-token-center@sha256:ccebf3042a3ffb9b305b8425a79cbb5a6096bce0980ee4f3811b9c86fa4665cd');
  try {
    // Only this synthetic file is mounted, from a private host directory.
    writeFileSync(file, manifest, { flag: 'wx', mode: 0o444 });
    const env = {
      MTC_DATABASE_URL: `postgres://token_center:${process.env.E2E_PG_PASSWORD}@127.0.0.1:5432/token_center_test`,
      MTC_SERVICE_TOKEN: process.env.E2E_SERVICE_TOKEN, MTC_KEY_PEPPER: process.env.E2E_KEY_PEPPER,
      MTC_RUN_MIGRATIONS_ON_START: 'false', MTC_TERMINAL_PROJECTION_ENABLED: 'true',
      MTC_DATABASE_MAX_CONNECTIONS: '2', MTC_RESPONSES_REQUEST_SPOOL_PATH: '/tmp/spool',
      MTC_ARCHIVE_BACKEND: 's3', MTC_S3_BUCKET: 'image-e2e', MTC_S3_ENDPOINT: 'http://127.0.0.1:19001',
      MTC_S3_REGION: 'us-east-1', MTC_S3_ALLOW_HTTP: 'true',
      MTC_S3_ACCESS_KEY: 'rustfs-test-fixture', MTC_S3_SECRET_KEY: process.env.E2E_S3_PASSWORD,
    };
    const command = ['run', '--pull=never', '--rm', '--network=host', '--read-only',
      '--tmpfs', '/tmp:rw,size=64m,mode=1777', '--mount', `type=bind,source=${file},target=${target},readonly`,
      ...Object.keys(env).flatMap(k => ['-e', k]), image, 'terminal-projection', 'recover-batch',
      '--from-created-at', String(r.at), '--to-created-at', String(r.at + 1), '--limit', '1',
      '--events-only', '--manifest', target, '--manifest-sha256', sha256(manifest)];
    verify(phase => {
      assert.equal(readFileSync(file, 'utf8'), manifest);
      const result = spawnSync('docker', phase === 'preview' ? command : [...command, '--apply'],
        { env: { PATH: process.env.PATH, ...env }, encoding: 'utf8', timeout: 60_000 });
      assert.equal(result.status, 0);
      const actual = report(result.stdout);
      assert.deepEqual(actual, { examined: 1, eligible: Number(phase !== 'repeat'), applied: Number(phase === 'apply'),
        events_pending: Number(phase === 'preview'), busy: 0, conflicts: 0, next: [r.at, r.id] });
      return actual;
    });
  } finally {
    unlinkSync(file);
    rmdirSync(dir);
  }
}

function report(text: string) {
  const rows = text.split('\n').filter(line => line.startsWith('{') && line.includes('"examined"'));
  assert.equal(rows.length, 1);
  return JSON.parse(rows[0]!);
}

function pilot(streams: Stream[], times: Row[]) {
  const ids = times.map(r => r.id);
  assert.equal(ids.length, 1);
  assert(times.every(r => Number.isSafeInteger(r.at)));
  const lo = times[0]!.at, hi = lo + 1;
  const scope = `created_at >= ${lo} AND created_at < ${hi}`;
  const window = () => assert.deepEqual(query(`SELECT json_build_object('id',id,'at',created_at)
    FROM request_records WHERE ${scope} ORDER BY created_at,id LIMIT 2`), times);
  const snapshot = () => {
    const rows = query(`SELECT json_build_object(
      'id',r.id,'at',r.created_at,'key',r.key_id,'reservation',u.id,'tenant',r.tenant_id,'account',u.account_id,
      'settled',u.settled_at IS NOT NULL AND u.status='settled' AND u.actual_micros=r.cost_micros
        AND r.cost_micros>0 AND r.usage_basis='provider_reported' AND r.completed_at IS NOT NULL
        AND r.status_code=200 AND o.status_code=200 AND t.status_code=200 AND t.cost_micros=r.cost_micros,
      'cost',r.cost_micros,'receipt',md5(to_jsonb(u)::text),
      -- One disposable tenant: also catch an extra debit with a different source.
      'ledger',(SELECT json_agg(md5(to_jsonb(l)::text) ORDER BY l.id) FROM ledger_entries l),
      'charged',(SELECT count(*)=1 AND bool_and(l.source=u.id AND l.account_id=u.account_id AND l.key_id=r.key_id
          AND l.amount_micros=-r.cost_micros AND l.idempotency_key='metered-usage:'||u.id)
        FROM ledger_entries l WHERE l.kind='usage'),
      'lifetime',(SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=u.account_id),
      'ack',t.account_projected_at,'stats',t.statistics_outcome,'projected',t.projected_at,
      'attempts',t.attempts,'free',t.lease_owner IS NULL AND t.lease_expires_at IS NULL,
      'terminal_row',md5((to_jsonb(t)-'attempts'-'projected_at')::text),
      'pending_payload',md5(jsonb_build_array(o.finished_event_envelope_json,p.finished_event_envelope_json)::text),
      'fact',md5((to_jsonb(f)-'session_id')::text),'session',f.session_id,
      'pending',o.finished_event_pending,'envelope',o.finished_event_envelope_json IS NOT NULL,
      'tail',p.finished_event_envelope_json IS NOT NULL,'archive',p.archive_event_envelope_json IS NOT NULL,
      'body',c.projected_at,'outcome',c.statistics_outcome,
      'events',(SELECT coalesce(json_agg(json_build_array(e.event_kind,e.event_id,e.event_at,e.event_kind='projected' AND e.xmin=t.xmin,
        (e.tenant_id,e.key_id)=(r.tenant_id,r.key_id) AND CASE WHEN e.event_kind='projected' THEN
          (e.cost_micros,e.input_tokens,e.output_tokens,e.status_code)=(t.cost_micros,t.input_tokens,t.output_tokens,t.status_code)
          ELSE true END)
        ORDER BY e.event_at,e.event_id),'[]') FROM request_events e
        WHERE e.request_id=r.id))
      FROM request_records r JOIN request_record_locators p ON p.id=r.id AND p.created_at=r.created_at
        AND p.key_id=r.key_id AND p.tenant_id=r.tenant_id
      JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id
      JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
        AND o.tenant_id=r.tenant_id AND o.key_id=r.key_id AND o.account_id=u.account_id AND o.reservation_id=u.id
      JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.created_at=r.created_at
        AND t.tenant_id=r.tenant_id AND t.key_id=r.key_id AND t.account_id=u.account_id AND t.reservation_id=u.id
      JOIN conversation_projection_outbox c ON c.request_id=r.id AND c.tenant_id=r.tenant_id AND c.key_id=r.key_id
      LEFT JOIN request_stats_facts f ON f.request_id=r.id AND f.tenant_id=r.tenant_id
        AND f.key_id=r.key_id AND f.created_at=r.created_at
      WHERE r.created_at IN (${times.map(r => r.at).join(',')}) AND r.id IN (${list(ids)}) ORDER BY r.created_at,r.id`);
    assert.deepEqual(rows.map(({ id, at }) => ({ id, at })), times);
    for (const r of rows) {
      assert(streams.some(s => s.requestId === r.id && s.fixture.issued.key_id === r.key));
      assert(r.settled && r.charged && r.free);
    }
    return rows;
  };

  function oldStats(apply: boolean) {
    window();
    const args = [...service, 'terminal-projection', 'recover-batch',
      '--from-created-at', String(lo), '--to-created-at', String(hi), '--limit', '1'];
    if (apply) args.push('--apply');
    // The old CLI has no `busy` field; only it is allowed to seed statistics.
    assert.deepEqual(report(docker(args, 60_000)), { examined: 1, eligible: 1, applied: Number(apply),
      events_pending: Number(apply), conflicts: 0, next: [lo, ids[0]] });
  }

  const raw = snapshot();
  for (const r of raw) {
    assert(r.ack === null && r.stats === null && r.fact === null && r.projected === null && r.body === null);
    assert(r.pending === Number(r.envelope) && (r.envelope || r.tail));
    assert(!r.events.some(([kind]: string[]) => kind === 'finished' || kind === 'projected'));
  }
  // Fixture setup only: the empty disposable database has exactly one new request.
  oldStats(false);
  assert.deepEqual(snapshot(), raw);
  oldStats(true);
  const before = snapshot();
  for (const [i, r] of before.entries()) {
    const original = raw[i]!;
    assert(r.ack && r.stats === 'applied' && r.fact && r.lifetime === (original.lifetime ?? 0) + r.cost);
    assert(r.projected === null && r.body === null && (r.envelope || r.tail));
    for (const field of ['reservation', 'receipt', 'ledger', 'pending', 'envelope', 'tail', 'pending_payload', 'events']) {
      assert.deepEqual(r[field], original[field]);
    }
  }
  evidence({ phase: 'events_only_window', usage_recorded: before.filter(r => r.fact && r.ack).length,
    finished_pending: before.filter(r => r.envelope || r.tail).length,
    terminal: before.filter(r => r.projected).length, body: before.filter(r => r.body).length });
  window();
  const migrations = schema177();
  const b = before[0]!;
  withManifest(b, recover => {
    const preview = recover('preview');
    assert.deepEqual(schema177(), migrations);
    assert.deepEqual(snapshot(), before);
    const { examined, eligible, events_pending, applied, busy, conflicts } = preview;
    evidence({ phase: 'maintenance_preview_177', schema: migrations.version, migration_unchanged: true,
      examined, eligible, events_pending, applied, busy, conflicts, snapshot_unchanged: true });

    window();
    const first = recover('apply');
    const after = snapshot();
    const r = after[0]!;
    assert(r.projected && r.body === null && r.free && r.charged);
    assert.deepEqual(r, { ...b, attempts: b.attempts + 1, projected: r.projected, pending: 0,
      envelope: false, tail: false, archive: false, pending_payload: r.pending_payload, events: r.events });
    const events: [string, string, number, boolean, boolean][] = r.events;
    const kinds = events.map(e => e[0]);
    assert.deepEqual(kinds.filter(k => !['archive_bound', 'archive_gap'].includes(k)), ['started', 'finished', 'projected']);
    assert.equal(new Set(events.map(e => e[1])).size, events.length);
    assert(events.every(e => e[4] && e[2] >= lo));
    for (const prior of b.events) assert(events.some(e => e[1] === prior[1] && e[0] === prior[0] && e[2] === prior[2]));
    // Without a Worker, the only projected event must share the terminal ACK transaction.
    assert.equal(events.at(-1)?.[3], true);
    assert.deepEqual(schema177(), migrations);
    evidence({ phase: 'events_apply_177', examined: first.examined, applied: first.applied, pending: first.events_pending,
      events: kinds, ack_same_transaction: true, single_charge: r.charged, ledger_unchanged: true });

    window();
    const second = recover('repeat');
    assert.deepEqual(snapshot(), after);
    assert.deepEqual(schema177(), migrations);
    onceUpstream(streams);
    evidence({ phase: 'events_only_177_accepted', schema: migrations.version, migration_unchanged: true,
      applied: first.applied, second_examined: second.examined, second_apply: second.applied,
      finished: kinds.filter(k => k === 'finished').length, projected: kinds.filter(k => k === 'projected').length,
      single_charge: r.charged, ledger_unchanged: true, fact_unchanged: true, replay_unchanged: true, upstream_calls: streams.length });
  });
}

export async function runEventsOnly() {
  assert.equal(process.env.GITHUB_ACTIONS, 'true');
  assert.equal(process.env.IMAGE_EVENTS_ONLY, 'true');
  assert.equal(process.env.IMAGE_WAVE, 'events-only');
  assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
  const initial = schema177();
  assert.deepEqual(query(`SELECT json_build_object('empty', NOT EXISTS (SELECT 1 FROM request_records))`), [{ empty: true }]);
  evidence({ phase: 'original_writer', schema: initial.version, shadow: initial.shadow, indexes: initial.indexes });
  await startControl();
  const streams = [await sendImageStream()];
  onceUpstream(streams);
  const keys = list(streams.map(s => s.requestId));
  let times: Row[] = [];
  await until(60, () => {
    times = query(`SELECT json_build_object('id',t.request_id,'at',t.created_at)
      FROM terminal_projection_outbox t JOIN conversation_projection_outbox c USING (request_id,tenant_id,key_id)
      WHERE t.request_id IN (${keys}) AND t.completed_at IS NOT NULL`);
    return times.length === 1;
  });
  pilot(streams, times);
  assert.deepEqual(schema177(), initial);
}
