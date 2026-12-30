/** Only the original image migrates. Exercise the sealed PR binary on one pinned event manifest. */
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { diagnosePublished, evidence, sendImageStream, sha256 } from './image-contract.ts';
import { exercise } from './event-cursor-wire.ts';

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

const main='token_center_test', copy='token_center_reply_loss';
function read(sql: string, db=main): Row[] {
  return docker(['image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', db, '-c', sql])
    .split('\n').filter(Boolean).map(line => JSON.parse(line));
}

function query(sql: string, db=main): Row[] {
  return read(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL statement_timeout='5s'; ${sql}; ROLLBACK;`,db);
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
    '-e', 'MTC_DEFERRED_REQUEST_EVENTS=off',
    ...(role === 'control' ? ['-e', 'MTC_ARCHIVE_RESPONSE_WRITE_RULES={"version":1,"rules":[]}',
      '-e', 'MTC_TERMINAL_PROJECTION_ENABLED=false'] : []),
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

function schema177(db=main) {
  const [row] = query(`SELECT json_build_object(
    'version', max(version), 'last', (array_agg(name ORDER BY version DESC))[1],
    'ledger', json_agg(row_to_json(m) ORDER BY version),
    'started', (SELECT source_digest FROM request_started_duty_receipt WHERE singleton=1
      AND contract='proxy.started-duty.v1/replaces-164' AND NOT legacy_writers_active AND legacy_sweep_complete),
    'shadow', (SELECT mode='shadow' FROM request_history_state WHERE id=1),
    'non_superuser', (SELECT current_user = 'token_center' AND NOT rolsuper AND NOT rolcreaterole
      AND NOT rolcreatedb AND NOT rolreplication AND NOT rolbypassrls FROM pg_roles WHERE rolname=current_user),
    'quota', to_regclass('upstream_quota_history') IS NOT NULL,
    'indexes', (SELECT count(to_regclass(idx)) FROM unnest(ARRAY[
      'terminal_pending_fact_order_idx','terminal_projection_session_idx','conversation_semantic_retirement_due_idx',
      'conversation_semantic_coverage_order_idx','archive_staging_eligible_cleanup_idx','archive_staging_writing_owner_idx']) AS names(idx)))
    FROM schema_migrations m`,db);
  assert(row && row.version === 177 && row.last === 'model_route_context_window' && row.shadow === true);
  assert.match(row.started, /^[0-9a-f]{64}$/);
  assert(row.quota === false && row.indexes === 0 && row.non_superuser === true);
  return row;
}

type Phase = 'preview' | 'apply' | 'repeat' | 'lost';
async function withManifest(r: Row, lo: number, verify: (recover: (phase: Phase) => Promise<Row>) => Promise<void>) {
  assert([r.id, r.tenant, r.key, r.account, r.reservation].every(v => typeof v === 'string' && uuid.test(v)));
  const manifest = JSON.stringify([{ request_id: r.id, tenant_id: r.tenant, key_id: r.key, account_id: r.account,
    reservation_id: r.reservation, created_at: r.at }]) + '\n';
  const dir = mkdtempSync(join(tmpdir(), 'image-events-'));
  const file = join(dir, 'identities.json');
  assert.equal(process.env.INPUT_SHA, 'e8a0c16e63719817089ebe549c96cc8a9667afaa');
  const binary=join(process.env.RUNNER_TEMP!, 'mtc');
  try {
    writeFileSync(file, manifest, { flag: 'wx', mode: 0o444 });
    const identity = process.env.E2E_ACTIVE_IDENTITY!;
    assert.match(identity, /^[0-9a-f]{64}$/);
    const env: NodeJS.ProcessEnv = {
      MTC_SERVICE_TOKEN: process.env.E2E_SERVICE_TOKEN, MTC_KEY_PEPPER: process.env.E2E_KEY_PEPPER,
      MTC_RUN_MIGRATIONS_ON_START: 'false', MTC_TERMINAL_PROJECTION_ENABLED: 'true',
      MTC_DATABASE_MAX_CONNECTIONS: '2', MTC_RESPONSES_REQUEST_SPOOL_PATH: join(process.env.RUNNER_TEMP!,'cli-spool'),
      MTC_REQUEST_HISTORY_URL: 'http://127.0.0.1:8123', MTC_ARCHIVE_BACKEND: 's3',
      MTC_ARCHIVE_RESPONSE_WRITE_RULES: JSON.stringify({ version: 1, rules: [], defaults: { cas_backend_identity: identity } }),
    };
    for (const [prefix, bucket] of Object.entries({ MTC_S3: 'image-e2e', MTC_ARCHIVE_OBJECT_S3: 'image-e2e-active',
      MTC_ARCHIVE_HISTORICAL_OBJECT_S3: 'image-e2e-old' })) {
      Object.assign(env, { [`${prefix}_ENDPOINT`]: 'http://127.0.0.1:19001', [`${prefix}_BUCKET`]: bucket,
        [`${prefix}_REGION`]: 'us-east-1', [`${prefix}_ALLOW_HTTP`]: 'true',
        [`${prefix}_ACCESS_KEY`]: 'rustfs-test-fixture', [`${prefix}_SECRET_KEY`]: process.env.E2E_S3_PASSWORD });
    }
    const command = ['terminal-projection', 'recover-batch',
      '--from-created-at', String(lo), '--to-created-at', String(r.at + 1), '--limit', '1',
      '--events-only', '--manifest', file, '--manifest-sha256', sha256(manifest)];
    await verify(async phase => {
      assert.equal(readFileSync(file, 'utf8'), manifest);
      const invoke=async (port:number)=>{
        const db=phase==='lost'?copy:main;
        const url=`postgres://token_center:${process.env.E2E_PG_PASSWORD}@127.0.0.1:${port}/${db}?sslmode=disable`;
        const p=spawn(binary,phase==='preview'?command:[...command,'--apply'],
          {env:{PATH:process.env.PATH,...env,MTC_DATABASE_URL:url},timeout:60_000});
        let stdout='',stderr='';
        p.stdout.on('data',b=>{stdout+=b});
        p.stderr.on('data',b=>{stderr+=b});
        const [status,signal]=await once(p,'close');
        assert.equal(signal,null);
        return {status,stdout,stderr};
      };
      const run=phase==='apply'||phase==='lost'
        ? await exercise(phase==='apply'?'retry':'lost',invoke)
        : {result:await invoke(5432),counts:null};
      const {result,counts}=run;
      if (counts) evidence({phase:'wire_'+phase,...counts});
      if (phase==='lost') {
        assert(result.status!==0 && (result.stderr+result.stdout).includes('terminal_recovery_failed'));
        assert(!result.stdout.includes('"examined"'));
        return {};
      }
      if (result.status !== 0) evidence({ phase, cli_exit: result.status, initialization_failed:
        (result.stderr + result.stdout).includes('terminal_recovery_initialization_failed') });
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

async function pilot(streams: Stream[], times: Row[]) {
  const ids = times.map(r => r.id);
  assert.equal(new Set(ids).size, 2);
  assert(times.every(r => Number.isSafeInteger(r.at)));
  const lo = times[0]!.at, hi = times[1]!.at + 1;
  assert(lo < times[1]!.at);
  const scope = `created_at >= ${lo} AND created_at < ${hi}`;
  const window = () => assert.deepEqual(query(`SELECT json_build_object('id',id,'at',created_at)
    FROM request_records WHERE ${scope} ORDER BY created_at,id LIMIT 3`), times);
  const snapshot = (db=main) => {
    const rows = query(`SELECT json_build_object(
      'id',r.id,'at',r.created_at,'key',r.key_id,'reservation',u.id,'tenant',r.tenant_id,'account',u.account_id,
      'settled',u.settled_at IS NOT NULL AND u.status='settled' AND u.actual_micros=r.cost_micros
        AND r.cost_micros>0 AND r.usage_basis='provider_reported' AND r.completed_at IS NOT NULL
        AND r.status_code=200 AND o.status_code=200 AND t.status_code=200 AND t.cost_micros=r.cost_micros,
      'cost',r.cost_micros,'receipt',md5(to_jsonb(u)::text),
      -- Check every ledger row, even a debit with a different source.
      'ledger',(SELECT json_agg(md5(to_jsonb(l)::text) ORDER BY l.id) FROM ledger_entries l),
      'debits',(SELECT count(*) FROM ledger_entries WHERE kind='usage'),
      'charged',(SELECT count(*)=1 AND bool_and(l.source=u.id AND l.account_id=u.account_id AND l.key_id=r.key_id
          AND l.amount_micros=-r.cost_micros AND l.idempotency_key='metered-usage:'||u.id)
        FROM ledger_entries l WHERE l.kind='usage' AND l.source=u.id),
      'lifetime',(SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=u.account_id),
      'ack',t.account_projected_at,'stats',t.statistics_outcome,'projected',t.projected_at,
      'attempts',t.attempts,'free',t.lease_owner IS NULL AND t.lease_expires_at IS NULL,
      'terminal_row',md5((to_jsonb(t)-'attempts'-'projected_at')::text),
      'pending_payload',md5(jsonb_build_array(o.finished_event_envelope_json,p.finished_event_envelope_json)::text),
      'fact',md5((to_jsonb(f)-'session_id')::text),'session',f.session_id,
      'matches',f.cost_micros=4 AND f.input_tokens=2 AND f.output_tokens=1,
      'pending',o.finished_event_pending,'envelope',o.finished_event_envelope_json IS NOT NULL,
      'started_duty',EXISTS(SELECT FROM request_started_event_duties d WHERE d.request_id=r.id),
      'tail',p.finished_event_envelope_json IS NOT NULL,'archive',p.archive_event_envelope_json IS NOT NULL,
      'archive_digest',md5(p.archive_event_envelope_json),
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
      WHERE r.created_at IN (${times.map(r => r.at).join(',')}) AND r.id IN (${list(ids)}) ORDER BY r.created_at,r.id`,db);
    assert.deepEqual(rows.map(({ id, at }) => ({ id, at })), times);
    for (const r of rows) {
      assert(streams.some(s => s.requestId === r.id && s.fixture.issued.key_id === r.key));
      assert(r.settled && r.charged && r.free && r.debits === 2 && r.cost === 4);
    }
    return rows;
  };

  function oldStats(row: Row, apply: boolean) {
    window();
    const args = [...service, 'terminal-projection', 'recover-batch',
      '--from-created-at', String(row.at), '--to-created-at', String(row.at + 1), '--limit', '1'];
    if (apply) args.push('--apply');
    // The old CLI has no `busy` field; only it is allowed to seed statistics.
    assert.deepEqual(report(docker(args, 60_000)), { examined: 1, eligible: 1, applied: Number(apply),
      events_pending: Number(apply), conflicts: 0, next: [row.at, row.id] });
  }

  const raw = snapshot();
  for (const r of raw) {
    assert(r.ack === null && r.stats === null && r.fact === null && r.projected === null && r.body === null);
    assert(r.pending === Number(r.envelope) && (r.envelope || r.tail));
    assert(!r.events.some(([kind]: string[]) => kind === 'finished' || kind === 'projected'));
  }
  assert.notEqual(raw[0]!.account, raw[1]!.account);
  for (const [i, row] of raw.entries()) {
    const prior = snapshot();
    oldStats(row, false);
    assert.deepEqual(snapshot(), prior);
    oldStats(row, true);
    assert.deepEqual(snapshot()[1 - i], prior[1 - i]);
  }
  const before = snapshot();
  for (const [i, r] of before.entries()) {
    const original = raw[i]!;
    assert(r.ack && r.stats === 'applied' && r.fact && r.matches && r.lifetime === (original.lifetime ?? 0) + r.cost);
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
  // Both are eligible. Put only the later one in the manifest; a dynamic
  // time-window selector (or refilling an already_done slot) hits the other.
  const b = before[1]!;
  const prior = b.events.map((e:Row)=>e[0]);
  assert.deepEqual(prior,['started','archive_bound']);
  assert(b.pending===1 && b.envelope && !b.tail && !b.archive && !b.started_duty && b.archive_digest===null);
  assert(b.events.every((e:Row)=>e[4]));
  evidence({phase:'p1_window',prior,operational:b.pending,locator_finished:b.tail,
    archive_pending:b.archive,started_duty:b.started_duty});
  await withManifest(b, lo, async recover => {
    const preview = await recover('preview');
    assert.deepEqual(schema177(), migrations);
    assert.deepEqual(snapshot(), before);
    const { examined, eligible, events_pending, applied, busy, conflicts } = preview;
    evidence({ phase: 'maintenance_preview_177', schema: migrations.version, migration_unchanged: true,
      examined, eligible, events_pending, applied, busy, conflicts, snapshot_unchanged: true });

    // Keep the failure path in a second disposable database with exactly
    // the same two synthetic records. No new requests and no forged receipts.
    docker(['image-e2e-postgres','createdb','-U','postgres','-O','token_center',copy]);
    docker(['image-e2e-postgres','sh','-ec',`set -o pipefail
      pg_dump -U token_center -Fc --no-privileges ${main} |
        pg_restore -U token_center --exit-on-error --no-owner --no-privileges -d ${copy}`],90_000);
    assert.deepEqual(schema177(copy),migrations);
    assert.deepEqual(snapshot(copy),before);
    window();
    const first = await recover('apply');
    const after = snapshot();
    assert.deepEqual(after[0], before[0]);
    const r = after[1]!;
    assert(r.projected && r.body === null && r.free && r.charged);
    assert.deepEqual(r, { ...b, attempts: b.attempts + 1, projected: r.projected, pending: 0,
      envelope: false, tail: false, pending_payload: r.pending_payload, events: r.events });
    const events: [string, string, number, boolean, boolean][] = r.events;
    const kinds = events.map(e => e[0]);
    assert.deepEqual(events.slice(0,2),b.events);
    assert.deepEqual(kinds,['started','archive_bound','finished','projected']);
    evidence({phase:'p1_events',prior_unchanged:true,added:kinds.slice(2)});
    assert.equal(new Set(events.map(e => e[1])).size, events.length);
    assert(events.every(e => e[4] && e[2] >= b.at));
    for (const prior of b.events) assert(events.some(e => e[1] === prior[1] && e[0] === prior[0] && e[2] === prior[2]));
    // Without a Worker, the only projected event must share the terminal ACK transaction.
    assert.equal(events.at(-1)?.[3], true);
    assert.deepEqual(schema177(), migrations);
    evidence({ phase: 'events_apply_177', examined: first.examined, applied: first.applied, pending: first.events_pending,
      events: kinds, ack_same_transaction: true, single_charge: r.charged, ledger_unchanged: true });

    window();
    const second = await recover('repeat');
    assert.deepEqual(snapshot(), after);
    assert.deepEqual(schema177(), migrations);
    onceUpstream(streams);
    evidence({ phase: 'events_only_177_accepted', schema: migrations.version, migration_unchanged: true,
      applied: first.applied, second_examined: second.examined, second_apply: second.applied,
      finished: kinds.filter(k => k === 'finished').length, projected: kinds.filter(k => k === 'projected').length,
      single_charge: r.charged, ledger_unchanged: true, fact_unchanged: true, replay_unchanged: true,
      same_window_neighbor_unchanged: true, upstream_calls: streams.length });
    // Only lose the server's *finished* COMMIT result. No operator retry or
    // Worker is allowed on this fork, even after its state is known.
    await recover('lost');
    const lost = snapshot(copy);
    assert.deepEqual(lost[0], before[0]);
    const pending = lost[1]!;
    // The existing archive receipt must survive even a lost finished ACK.
    const order=pending.events.map((e:Row)=>e[0]);
    evidence({phase:'lost_boundary',started:order.filter((k:string)=>k==='started').length,
      finished:order.filter((k:string)=>k==='finished').length,archive_pending:pending.archive,
      same_archive:pending.archive_digest===b.archive_digest,projected:pending.projected!==null});
    assert.deepEqual(pending,{ ...b, pending:0, envelope:false, tail:false,
      pending_payload:r.pending_payload,events:pending.events });
    assert.deepEqual(order,['started','archive_bound','finished']);
    assert.deepEqual(pending.events.slice(0,2),b.events);
    assert(pending.events.every((e:Row)=>e[4] && e[2]>=b.at));
    assert.equal(new Set(pending.events.map((e:Row)=>e[1])).size,pending.events.length);
    for (const e of b.events) assert(pending.events.some((p:Row)=>p[1]===e[1] && p[0]===e[0] && p[2]===e[2]));
    assert.deepEqual(schema177(copy),migrations);
    assert.deepEqual(snapshot(),after);
    onceUpstream(streams);
    evidence({phase:'lost_reply_readback',cli_failed:true,finished:1,projected:0,body:0,
      neighbor_unchanged:true,ledger_unchanged:true,fact_unchanged:true,terminal_unchanged:true});
  });
  return { snapshot, beforeWorker: snapshot() };
}

// An event's export revision can advance before its compact identity does.
// Observe both fences and the immutable deliveries in one read-only snapshot.
// xmin is diagnostic only: compare it inside this disposable PG, never use it
// as an identity, revision, or ACK. No values from business rows are logged.
function historyProbe() {
  const seen = new Map<string, Row>();
  return (rows: Row[], step: string) => {
    const slots = rows.flatMap((r, i) => {
      const finished = r.events.filter(([kind]: string[]) => kind === 'finished');
      assert.equal(finished.length, Number(step !== 'before_worker' || i === 1));
      const make = (source: string, id: string, ts: number) => {
        assert(Number.isSafeInteger(ts));
        return { slot: `${i ? 'target' : 'neighbor'}_${source}`, source, id, ts: String(ts),
          parent: r.id, tenant: r.tenant, key: r.key };
      };
      return [make('native', r.id, r.at), ...finished.map((e: any[]) => make('event', e[1], e[2]))];
    });
    assert.equal(new Set(slots.map(s => s.id)).size, slots.length);
    const ids = slots.map((s, i) =>
      `(${i},'${s.source}',${list([s.id])},${list([s.parent])},${list([s.tenant])},${list([s.key])},${s.ts}::bigint)`);
    const dependencies = ['request_records', 'request_stats_facts', 'conversation_observations',
      'request_archive_spools', 'response_archive_spools', 'terminal_projection_outbox',
      'proxy_operational_terminals', 'request_egress_attempts', 'request_upstream_transport_diagnostics'];
    const pg = query(`WITH wanted(pos,source,request_id,parent,tenant_id,key_id,created_at) AS (VALUES ${ids.join(',')}),
      deps AS (${dependencies.map(table => `SELECT '${table}' AS tbl, xmin::text AS tx,
        ${table === 'request_records' ? 'id' : 'request_id'} AS parent FROM ${table}
        WHERE ${table === 'request_records' ? 'id' : 'request_id'} IN (SELECT parent FROM wanted)`).join(' UNION ALL ')})
      SELECT json_build_object('pos',w.pos,'shadow',(SELECT mode='shadow' FROM request_history_state WHERE id=1),
        'head',h.head_revision::text,'ack',h.acknowledged_revision::text,'hash',h.acknowledged_hash,
        'export',e.revision::text,'queue',q.n,'latest',q.rev::text,
        'owned',(h.request_id IS NULL OR (h.source,h.tenant_id,h.key_id,h.created_at)=(w.source,w.tenant_id,w.key_id,w.created_at))
          AND (e.request_id IS NULL OR (e.source,e.tenant_id,e.key_id,e.created_at)=(w.source,w.tenant_id,w.key_id,w.created_at))
          AND COALESCE(q.owned,true),
        'writers',ARRAY(SELECT DISTINCT tbl FROM deps WHERE parent=w.parent AND tx=e.xmin::text ORDER BY tbl),
        'deps',(SELECT json_object_agg(tbl,txs) FROM (SELECT tbl,array_agg(tx ORDER BY tx) txs
          FROM deps WHERE parent=w.parent GROUP BY tbl) d))
      FROM wanted w LEFT JOIN request_history_identities h ON h.request_id=w.request_id AND h.source IN ('native','event')
      LEFT JOIN request_history_export e ON e.request_id=w.request_id AND e.source IN ('native','event')
      CROSS JOIN LATERAL (SELECT count(*) n,max(o.revision) rev,
        bool_and((o.source,o.tenant_id,o.key_id,o.created_at)=(w.source,w.tenant_id,w.key_id,w.created_at)) owned
        FROM request_history_immutable_outbox o WHERE o.request_id=w.request_id AND o.source IN ('native','event')) q
      ORDER BY w.pos`);
    assert.equal(pg.length, slots.length);
    return pg.map((p, i) => {
      const s = slots[i]!, prev = seen.get(s.slot);
      const changed = prev && dependencies.filter(name =>
        JSON.stringify(p.deps[name]) !== JSON.stringify(prev.deps[name]));
      const current = p.head !== null && p.head === p.ack && p.export === null && p.queue === 0;
      const state = { head: p.head, ack: p.ack, journal: p.export, immutable: p.queue, latest: p.latest };
      if (!prev || prev.signature !== JSON.stringify(state) || changed?.length || !p.owned || !p.shadow
        || (p.ack === prev.ack && p.hash !== prev.hash)) {
        evidence({ phase: 'history_pg', step, slot: s.slot, ...state, current, owned: p.owned, shadow: p.shadow,
          journal_same_tx: p.writers, changed: changed ?? [] });
      }
      assert(p.pos === i && p.shadow === true && p.owned === true);
      if (p.head !== null) assert(BigInt(p.head) > 0n);
      if (p.ack === null) assert.equal(p.hash, null);
      else {
        assert(BigInt(p.ack) > 0n && BigInt(p.ack) <= BigInt(p.head));
        assert.match(p.hash, /^[0-9a-f]{64}$/);
      }
      if (prev) {
        assert.deepEqual(prev.identity, s);
        assert(BigInt(p.head ?? 0) >= BigInt(prev.head ?? 0) && BigInt(p.ack ?? 0) >= BigInt(prev.ack ?? 0));
        if (p.ack === prev.ack) assert.equal(p.hash, prev.hash);
      }
      const ceiling = [p.head, p.export, p.latest].reduce((max, v) => BigInt(v ?? 0) > max ? BigInt(v) : max, 0n);
      assert(ceiling >= (prev?.ceiling ?? 0n));
      seen.set(s.slot, { ...p, identity: s, signature: JSON.stringify(state), ceiling });
      const { slot, parent, ...identity } = s;
      return { slot, current, ceiling, receipt: { ...identity, rev: p.head, hash: p.hash } };
    });
  };
}

async function historyFinal(keys: string) {
  const ch = await fetch('http://127.0.0.1:8123/', { method: 'POST', signal: AbortSignal.timeout(5000),
    body: `SELECT toString(request_id) AS id,source,toString(tenant_id) AS tenant,toString(key_id) AS key,
      toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
      FROM request_history_v1 FINAL WHERE deleted=0 AND request_id IN (${keys}) AND source IN ('native','event')
      ORDER BY id FORMAT JSONEachRow` });
  assert.equal(ch.status, 200);
  return (await ch.text()).trim().split('\n').filter(Boolean).map(line => JSON.parse(line) as Row);
}

// Use the real old producer and its original background publisher. Keep the
// mock upstream open until both request objects have actually been bound.
// No terminal can be consumed by this worker: stop it before returning any SSE.
async function priorArchiveStreams() {
  assert.equal(process.env.IMAGE_PRIOR_ARCHIVE,'true');
  const name='image-e2e-initial-worker';
  const ctl=(...args:string[])=>{
    const r=spawnSync('docker',args,{encoding:'utf8',timeout:20_000});
    assert.equal(r.status,0);
    return r.stdout.trim();
  };
  ctl('start',name);
  await until(60,async()=>{
    const r=await fetch('http://127.0.0.1:18084/readyz',{signal:AbortSignal.timeout(2000)}).catch(()=>null);
    await r?.body?.cancel();
    return r?.status===200;
  });
  const barrier=async (action:string)=>{
    const response=await fetch('http://127.0.0.1:18082/healthz',
      {headers:{'x-prior-archive':action},signal:AbortSignal.timeout(2000)});
    await response.body?.cancel();
    assert.equal(response.status,200);
    const gate=JSON.parse(response.headers.get('x-prior-archive')!);
    assert(gate.required===3 && gate.failure===null && gate.released===(action==='release'));
    return gate.admitted;
  };
  const ready=()=>query(`SELECT json_build_object('n',count(*)) FROM request_records r
    JOIN request_record_locators l ON l.id=r.id AND l.created_at=r.created_at AND l.tenant_id=r.tenant_id AND l.key_id=r.key_id
    WHERE r.completed_at IS NULL AND l.archive_event_envelope_json IS NULL AND l.finished_event_envelope_json IS NULL
      AND NOT EXISTS (SELECT FROM proxy_operational_terminals o WHERE o.request_id=r.id)
      AND NOT EXISTS (SELECT FROM request_started_event_duties d WHERE d.request_id=r.id)
      AND EXISTS (SELECT FROM request_archive_spools s WHERE s.request_id=r.id AND s.tenant_id=r.tenant_id
          AND s.reservation_id=r.reservation_id AND s.state='bound' AND s.bound_locator IS NOT NULL)
      AND (SELECT array_agg(e.event_kind::text ORDER BY e.event_at,e.event_id) FROM request_events e
        WHERE e.request_id=r.id AND e.tenant_id=r.tenant_id AND e.key_id=r.key_id)=ARRAY['started','archive_bound']`)[0]!.n===2;
  assert.equal(await barrier('arm'),0);
  const [first,second]=await Promise.all([
    sendImageStream(),
    sendImageStream({beforeStream:()=>until(10,async()=>await barrier('observe')===1)}),
    (async()=>{
      await until(15,async()=>await barrier('observe')===2 && ready());
      ctl('stop','-t','10',name);
      assert.equal(ctl('inspect','-f','{{.State.Status}}:{{.State.ExitCode}}',name),'exited:0');
      assert(ready());
      evidence({phase:'before_sse',bound:2,terminal:0,seed_worker_exited:true});
      assert.equal(await barrier('release'),3);
    })(),
  ]);
  return [first,second];
}

export async function runEventsOnly() {
  assert.equal(process.env.GITHUB_ACTIONS, 'true');
  assert.equal(process.env.IMAGE_EVENTS_ONLY, 'true');
  assert.equal(process.env.IMAGE_WAVE, 'events-only');
  assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
  const initial = schema177();
  assert.deepEqual(query(`SELECT json_build_object('empty', NOT EXISTS (SELECT 1 FROM request_records))`), [{ empty: true }]);
  evidence({ phase: 'original_writer', schema: initial.version, shadow: initial.shadow, indexes: initial.indexes,
    missing_indexes: 6, non_superuser: initial.non_superuser, cas_only: true });
  await start('control', 18081);
  const streams = await priorArchiveStreams();
  onceUpstream(streams);
  const keys = list(streams.map(s => s.requestId));
  let times: Row[] = [];
  await until(60, () => {
    times = query(`SELECT json_build_object('id',t.request_id,'at',t.created_at)
      FROM terminal_projection_outbox t JOIN conversation_projection_outbox c USING (request_id,tenant_id,key_id)
      WHERE t.request_id IN (${keys}) AND t.completed_at IS NOT NULL ORDER BY t.created_at,t.request_id`);
    return times.length === 2;
  });
  const proof = await pilot(streams, times);
  assert.deepEqual(schema177(), initial);

  // No ordinary consumer until after the entire single-manifest proof.
  const observe = historyProbe();
  observe(proof.beforeWorker, 'before_worker');
  await start('worker', 18083);
  evidence({ phase: 'old_worker_ready', schema: schema177().version });
  await until(180, () => query(`SELECT json_build_object('done',count(*)) FROM conversation_projection_outbox c
    JOIN terminal_projection_outbox t USING(request_id,tenant_id,key_id)
    WHERE c.request_id IN (${keys}) AND t.projected_at IS NOT NULL
      AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body'`)[0]!.done === 2);
  const published = proof.snapshot();
  observe(published, 'body_projected');
  evidence({ phase: 'history_sources', session_changed: published.map((r,i) => r.session !== proof.beforeWorker[i]!.session),
    usage_unchanged: published.every((r,i) => r.fact === proof.beforeWorker[i]!.fact) });
  for (const { fixture, requestId, body } of streams) {
    await until(60, async () => {
      const observed = await diagnosePublished(fixture, requestId, body);
      if (!observed.revision || !observed.session) return false;
      evidence({ phase: 'old_worker_readback', ...observed });
      assert(observed.http === 200 && observed.identity && observed.completed && observed.tokens && observed.exact);
      return true;
    });
  }
  function finalSnapshot() {
    const final = proof.snapshot();
    for (const [i, r] of final.entries()) {
      const prev = proof.beforeWorker[i]!;
      for (const field of ['id','at','tenant','key','account','reservation','receipt','cost','charged','debits',
        'ledger','lifetime','fact','matches','ack','stats']) assert.deepEqual(r[field], prev[field]);
      assert(r.projected && r.body && r.outcome === 'session_body' && !r.pending && !r.envelope && !r.tail && !r.archive);
      if (i === 1) assert.deepEqual([r.projected, r.attempts], [prev.projected, prev.attempts]);
      assert.equal(new Set(r.events.map((e: any[]) => e[1])).size, r.events.length);
      for (const [kind,id,at] of prev.events) {
        assert(r.events.some((e: any[]) => e[0] === kind && e[1] === id && e[2] === at));
      }
    }
    return final;
  }
  // Two fresh PG -> FINAL -> PG rounds on the same four heads. An intervening
  // revision invalidates the round, never an identity or same-revision hash error.
  let previous: string | undefined;
  await until(120, async () => {
    const before = observe(finalSnapshot(), 'pre_final');
    if (!before.every(r => r.current)) {
      previous = undefined;
      return false;
    }
    const ch = await historyFinal(list(before.map(r => r.receipt.id)));
    const after = observe(finalSnapshot(), 'post_final');
    if (ch.length !== 4) evidence({ phase: 'history_count', expected: 4, found: ch.length });
    assert.equal(ch.length, 4);
    const advanced: string[] = [];
    for (const [i, { slot, receipt }] of before.entries()) {
      const next = after[i]!;
      const found = ch.filter(row => row.id === receipt.id);
      assert.equal(found.length, 1);
      const { rev, hash, ...identity } = found[0]!;
      const { rev: prior, hash: priorHash, ...expected } = receipt;
      const same = next.current && next.receipt.rev === prior;
      if (!same) advanced.push(slot);
      if (!same || rev !== prior || hash !== priorHash) evidence({ phase: 'history_crossing',
        slot, before: prior, ch: /^\d+$/.test(rev) ? rev : null, after: next.receipt.rev,
        same_revision: same, prior_hash_match: hash === priorHash, next_hash_match: hash === next.receipt.hash });
      assert.deepEqual(identity, expected);
      assert.match(hash, /^[0-9a-f]{64}$/);
      assert(BigInt(rev) >= BigInt(prior) && BigInt(rev) <= next.ceiling);
      if (rev === prior) assert.equal(hash, priorHash);
      if (next.current && rev === next.receipt.rev) assert.equal(hash, next.receipt.hash);
      if (same) assert.deepEqual(found[0], receipt);
    }
    if (advanced.length) {
      previous = undefined;
      return false;
    }
    const signature = JSON.stringify(after.map(r => r.receipt));
    const stable = previous === signature;
    evidence({ phase: 'history_round', stable, pairs: ch.length, pg_unchanged: true,
      heads: after.map(r => r.receipt.rev), pending: 0 });
    previous = signature;
    return stable;
  });
  onceUpstream(streams);
  assert.deepEqual(schema177(), initial);
  evidence({ phase: 'old_worker_177_accepted', schema: 177, shadow: true, finished: 2, bodies: 2,
    pg_ch_pairs: 2, upstream_calls: 2, debits: 2, total_micros: 8, ledger_unchanged: true, target_ack_unchanged: true });
}
