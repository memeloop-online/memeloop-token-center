/** Disposable image only. The gateway settles; only the real CLI can project before Worker starts. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence, sendImageStream, sha256, verifyImageReadback } from './image-contract.ts';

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

async function start(role: 'control' | 'worker', port: number) {
  docker(['-d', '-e', `MTC_LISTEN=127.0.0.1:${port}`, '-e', 'MTC_RUN_MIGRATIONS_ON_START=false',
    ...service, 'serve', '--role', role]);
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

// Freeze the reviewed bytes once. The distroless service has no shell; copy a
// read-only file owned by its nonroot UID without putting identities in argv.
function pinEvent(r: Row, mismatch = false) {
  assert([r.id, r.tenant, r.key, r.account, r.reservation].every(v => typeof v === 'string' && uuid.test(v)));
  assert.notEqual(r.account, r.reservation);
  const manifest = JSON.stringify([{ request_id: r.id, tenant_id: r.tenant, key_id: r.key, account_id: r.account,
    reservation_id: mismatch ? r.account : r.reservation, created_at: r.at }]);
  const dir = mkdtempSync(join(tmpdir(), 'image-events-'));
  const name = mismatch ? 'wrong-reservation.json' : 'reviewed-events.json';
  const file = join(dir, name);
  try {
    writeFileSync(file, manifest, { flag: 'wx', mode: 0o400 });
    const tar = spawnSync('tar', ['--owner=10001', '--group=10001', '--numeric-owner', '-cf', '-', '-C', dir, name],
      { timeout: 5000 });
    assert.equal(tar.status, 0);
    const copy = spawnSync('docker', ['cp', '-a', '-', `${service[0]}:/tmp/`], { input: tar.stdout, timeout: 15_000 });
    assert.equal(copy.status, 0);
  } finally {
    unlinkSync(file);
    rmdirSync(dir);
  }
  return { path: `/tmp/${name}`, digest: sha256(manifest) };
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
      'fact',md5((to_jsonb(f)-'session_id')::text),'session',f.session_id,
      'pending',o.finished_event_pending,'envelope',o.finished_event_envelope_json IS NOT NULL,
      'tail',p.finished_event_envelope_json IS NOT NULL,'archive',p.archive_event_envelope_json IS NOT NULL,
      'body',c.projected_at,'outcome',c.statistics_outcome,
      'events',(SELECT coalesce(json_agg(json_build_array(e.event_kind,e.event_id,e.event_at,e.event_kind='projected' AND e.xmin=t.xmin)
        ORDER BY e.event_at,e.event_id),'[]') FROM request_events e
        WHERE e.request_id=r.id AND e.key_id=r.key_id AND e.tenant_id=r.tenant_id
          AND e.event_at >= ${lo - 60_000} AND e.event_at < ${hi + 86_400_000}))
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

  function command(apply: boolean, pin?: ReturnType<typeof pinEvent>) {
    window();
    const args = [...service, 'terminal-projection', 'recover-batch',
      '--from-created-at', String(lo), '--to-created-at', String(hi), '--limit', '1'];
    if (pin) args.push('--events-only', '--manifest', pin.path, '--manifest-sha256', pin.digest);
    if (apply) args.push('--apply');
    return args;
  }

  function recover(phase: string, apply: boolean, count: number, pending: number, pin?: ReturnType<typeof pinEvent>) {
    const reports = docker(command(apply, pin), 60_000).split('\n').filter(line => line.startsWith('{') && line.includes('"examined"'));
    assert.equal(reports.length, 1);
    const report = JSON.parse(reports[0]!);
    const { examined, eligible, applied, events_pending, busy, conflicts, next } = report;
    // An exact replay still examines every reviewed identity, including already_done.
    assert.deepEqual([examined, eligible, applied, events_pending, busy, conflicts, next],
      [1, count, apply ? count : 0, pending, 0, 0, [lo, ids[0]]]);
    evidence({ phase, pinned: !!pin, examined, eligible, applied, events_pending, busy, conflicts });
    return applied;
  }

  const raw = snapshot();
  for (const r of raw) {
    assert(r.ack === null && r.stats === null && r.fact === null && r.projected === null && r.body === null);
    assert(r.pending === Number(r.envelope) && (r.envelope || r.tail));
    assert(!r.events.some(([kind]: string[]) => kind === 'finished' || kind === 'projected'));
  }
  // Fixture setup only: the empty disposable database has exactly one new request.
  recover('stats_preview', false, 1, 0);
  assert.deepEqual(snapshot(), raw);
  recover('stats_apply', true, 1, 1);
  const before = snapshot();
  for (const [i, r] of before.entries()) {
    const original = raw[i]!;
    assert(r.ack && r.stats === 'applied' && r.fact && r.lifetime === (original.lifetime ?? 0) + r.cost);
    assert(r.projected === null && r.body === null && (r.envelope || r.tail));
    for (const field of ['reservation', 'receipt', 'ledger', 'pending', 'envelope', 'tail', 'events']) {
      assert.deepEqual(r[field], original[field]);
    }
  }
  evidence({ phase: 'events_only_window', usage_recorded: before.filter(r => r.fact && r.ack).length,
    finished_pending: before.filter(r => r.envelope || r.tail).length,
    terminal: before.filter(r => r.projected).length, body: before.filter(r => r.body).length });
  const pin = pinEvent(before[0]!);
  recover('events_preview', false, 1, 1, pin);
  assert.deepEqual(snapshot(), before);
  const digest = (pin.digest.startsWith('0') ? '1' : '0') + pin.digest.slice(1);
  // The second negative control has a valid digest, but a different reservation.
  // Neither failure may fall back to the eligible row in the same millisecond.
  for (const [phase, invalid, code] of [
    ['events_digest_rejected', { ...pin, digest }, 'terminal_event_manifest_digest_mismatch'],
    ['events_identity_rejected', pinEvent(before[0]!, true), 'terminal_recovery_failed'],
  ] as const) {
    const rejected = spawnSync('docker', ['exec', ...command(true, invalid)],
      { encoding: 'utf8', timeout: 60_000 });
    assert.deepEqual(snapshot(), before);
    assert.equal(rejected.status, 1);
    const logs = [rejected.stdout, rejected.stderr].flatMap(text => text.split('\n').filter(line => line.startsWith('{')))
      .map(line => JSON.parse(line));
    assert(!logs.some(row => 'examined' in row));
    assert(logs.some(row => row.level === 'ERROR' && row.fields?.error_code === code));
    evidence({ phase, unchanged: true });
  }
  recover('events_apply', true, 1, 0, pin);
  const after = snapshot();
  for (const [i, r] of after.entries()) {
    const b = before[i]!;
    assert(r.projected && r.attempts === b.attempts + 1 && r.body === null);
    assert(r.pending === 0 && !r.envelope && !r.tail && !r.archive);
    assert.deepEqual(r, { ...b, attempts: b.attempts + 1, projected: r.projected,
      pending: 0, envelope: false, tail: false, archive: false, events: r.events });
    checkEvents(r, b, false);
  }
  const second = recover('events_repeat', true, 0, 0, pin);
  assert.deepEqual(snapshot(), after);
  return { snapshot, after, second, lo, hi };
}

// The semantic body adds its own projected notification, not a second financial ACK.
function checkEvents(row: Row, prior: Row, body: boolean) {
  const events: [string, string, number, boolean][] = row.events;
  const kinds = events.map(e => e[0]).filter(k => ['started', 'finished', 'projected'].includes(k));
  assert.deepEqual(kinds, body ? ['started', 'finished', 'projected', 'projected'] : ['started', 'finished', 'projected']);
  assert.equal(new Set(events.map(e => e[1])).size, events.length);
  for (const [kind, id, at] of prior.events) assert(events.some(e => e[0] === kind && e[1] === id && e[2] === at));
  if (!body) {
    assert.equal(events.at(-1)?.[0], 'projected');
    assert.equal(events.at(-1)?.[3], true);
  }
}

async function history(rows: Row[]) {
  // Event identities are keyed by event_id, not by the native request_id.
  const expected = new Map<string, unknown[]>();
  for (const r of rows) {
    expected.set(r.id, ['native', r.tenant, r.key, String(r.at)]);
    for (const [, id, at] of r.events) expected.set(id, ['event', r.tenant, r.key, String(at)]);
  }
  assert.equal(expected.size, rows.reduce((n, r) => n + 1 + r.events.length, 0));
  const keys = list([...expected.keys()]);
  const pg = query(`SELECT json_build_object('id',request_id,'source',source,'tenant',tenant_id,'key',key_id,
      'ts',created_at::text,'rev',head_revision::text,'hash',acknowledged_hash)
    FROM request_history_identities WHERE request_id IN (${keys}) AND source IN ('native','event')
      AND head_revision>0 AND head_revision=acknowledged_revision AND length(acknowledged_hash)=64
      AND (SELECT mode FROM request_history_state WHERE id=1)='clickhouse' ORDER BY request_id`);
  if (pg.length !== expected.size) return false;
  assert.deepEqual(new Set(pg.map(r => r.id)), new Set(expected.keys()));
  for (const r of pg) assert.deepEqual([r.source, r.tenant, r.key, r.ts], expected.get(r.id));
  const ch = await fetch('http://127.0.0.1:8123/', { method: 'POST', signal: AbortSignal.timeout(5000),
    body: `SELECT toString(request_id) AS id,source,toString(tenant_id) AS tenant,toString(key_id) AS key,
      toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
      FROM request_history_v1 FINAL WHERE deleted=0 AND request_id IN (${keys}) AND source IN ('native','event')
      ORDER BY id FORMAT JSONEachRow` });
  assert.equal(ch.status, 200);
  assert.deepEqual((await ch.text()).trim().split('\n').map(line => JSON.parse(line)), pg);
  return true;
}

export async function runEventsOnly(waveSql: (ids: string[], window: {lo: number; hi: number}) => string,
  assertWave: (ids: string[], complete: {requestId: string; keyId: string}[], rows: Row[]) => void) {
  assert.equal(process.env.GITHUB_ACTIONS, 'true');
  assert.equal(process.env.IMAGE_EVENTS_ONLY, 'true');
  assert.equal(process.env.IMAGE_WAVE, 'events-only');
  assert.deepEqual(query(`SELECT json_build_object('schema', (SELECT max(version) FROM schema_migrations),
    'empty', NOT EXISTS (SELECT 1 FROM request_records))`), [{ schema: 178, empty: true }]);
  await start('control', 18081);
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
  const proof = pilot(streams, times);
  // No pre-existing consumer in this disposable fixture. Do not let a Worker
  // mask a failed or ambiguous maintenance result.
  await start('worker', 18083);

  const complete = [];
  for (const { fixture, requestId, body } of streams) {
    const { keyId } = await verifyImageReadback(fixture, { verifyPublished: true }, requestId, body);
    complete.push({ requestId, keyId });
  }
  // While the Worker publishes session contents the native history head can advance.
  // Check the final PG receipts and their exact ClickHouse revisions after content readback.
  await until(180, async () => {
    const rows = proof.snapshot();
    return rows.every(r => r.body && r.outcome === 'session_body') && await history(rows);
  });
  const ids = complete.map(s => s.requestId);
  assertWave(ids, complete, read(waveSql(ids, proof)));
  const final = proof.snapshot();
  for (const [i, r] of final.entries()) {
    const before = proof.after[i]!;
    checkEvents(r, before, true);
    assert(r.body && r.outcome === 'session_body' && !r.pending && !r.envelope && !r.tail && !r.archive);
    // Body publication may attach a session to the fact; its financial dimensions must not change.
    assert.deepEqual(r, { ...before, body: r.body, outcome: r.outcome, session: r.session, events: r.events });
  }
  assert(await history(final));
  onceUpstream(streams);
  const published = proof.after.flatMap(r => r.events);
  evidence({ phase: 'events_only_accepted', scope: 'events-only',
    finished: published.filter(e => e[0] === 'finished').length,
    projected: published.filter(e => e[0] === 'projected').length,
    second_apply: proof.second, ledger_unchanged: true,
    bodies: complete.length, history_verified: final.length, accepted: true });
}
