/** Manual, disposable GHA only. No mutation of queue state or recovery commands. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence } from './image-contract.ts';

type Row = Record<string, any>;
type Observer = { query(sql: string): Promise<Row[]> };
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const service = 'image-e2e-service';
const binary = '/usr/local/bin/memeloop-token-center';
const now = () => performance.now();

type Role = 'gateway' | 'control' | 'worker';

function docker(operation: 'top' | 'control' | 'worker', args: string[]) {
  const result = spawnSync('docker', args, {
    encoding: 'utf8', timeout: operation === 'top' ? 5000 : 15_000, stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (result.error || result.status !== 0) {
    // Docker diagnostics can include arbitrary command arguments. Only report
    // fixed categories, never the process table, child output or error object.
    const text = result.stderr ?? '';
    const reason = (result.error as NodeJS.ErrnoException | undefined)?.code === 'ETIMEDOUT' ? 'timeout'
      : /find PID field/i.test(text) ? 'missing_pid_column'
      : /no such container|not running|restarting/i.test(text) ? 'container_unavailable'
      : /permission denied/i.test(text) ? 'permission_denied'
      : /invalid option|unknown flag|conflicting|ps:/i.test(text) ? 'ps_arguments'
      : result.error ? 'spawn_failed' : 'docker_failed';
    evidence({ phase: 'role_docker_failed', operation, exit: result.status, reason });
    throw new Error('role docker operation failed');
  }
  return result.stdout;
}

function roles(expected: Role[]) {
  // Docker adds its own PID selection and requires the literal PID header.
  // Leave args last and untruncated so trailing options cannot hide a mismatch.
  const [header, ...rows] = docker('top', ['top', service, '-ww', '-o', 'pid,args']).trim().split(/\r?\n/);
  const headerOk = /^PID\s+(COMMAND|CMD|ARGS)$/.test(header ?? '');
  const pids = new Set<string>();
  const actual: Role[] = [];
  for (const line of rows) {
    const [pid, executable, command, flag, role, ...extra] = line.trim().split(/\s+/);
    if (pid && /^[1-9]\d*$/.test(pid)) pids.add(pid);
    if ((executable === binary || executable === 'memeloop-token-center') && command === 'serve'
      && flag === '--role' && !extra.length && (role === 'gateway' || role === 'control' || role === 'worker'))
      actual.push(role);
  }
  const exact = headerOk && rows.length === expected.length && pids.size === rows.length
    && actual.length === rows.length && expected.every(role => actual.filter(r => r === role).length === 1);
  evidence({ phase: 'role_inventory', expected, header_ok: headerOk, processes: rows.length,
    distinct_pids: pids.size, unrecognized: rows.length - actual.length, roles: actual, exact });
  assert(exact, 'unexpected process inventory');
}

export function startRole(role: 'control' | 'worker') {
  assert(process.env.GITHUB_ACTIONS === 'true' && process.env.IMAGE_WORKER_FAIRNESS === 'true');
  assert(process.env.IMAGE_WAVE === '64' && process.env.IMAGE_PGSS !== 'true');
  roles(role === 'control' ? ['gateway'] : ['gateway', 'control']);
  const port = role === 'control' ? 18081 : 18083;
  const at = now();
  docker(role, ['exec', '-d', '-e', `MTC_LISTEN=127.0.0.1:${port}`,
    '-e', 'MTC_RUN_MIGRATIONS_ON_START=false', service, binary, 'serve', '--role', role]);
  const launched = now();
  // Do not wait for readyz before issuing the new POSTs. Capture errors here
  // so even a failed readiness check cannot discard an in-flight wave.
  const ready = (async () => {
    let status = 0;
    do {
      const response = await fetch(`http://127.0.0.1:${port}/readyz`,
        { signal: AbortSignal.timeout(2000) }).catch(() => null);
      status = response?.status ?? 0;
      await response?.body?.cancel();
      if (response?.status === 200) {
        roles(role === 'worker' ? ['gateway', 'control', 'worker'] : ['gateway', 'control']);
        evidence({ phase: 'role_ready', role, since_exec_ms: now() - at });
        return true;
      }
      await delay(250);
    } while (now() - at < 60_000);
    evidence({ phase: 'role_ready_timeout', role, last_status: status, since_exec_ms: now() - at });
    return false;
  })().catch(() => false);
  return { at, launched, ready };
}

function keys(ids: string[]) {
  assert(ids.length && ids.every(id => uuid.test(id)) && new Set(ids).size === ids.length);
  return `'${ids.join("','")}'`;
}

export async function backlog(pg: Observer, sql: string, ids: string[], keyIds: string[], confirm = false) {
  assert.equal(ids.length, 128);
  const deadline = now() + 60_000;
  for (;;) {
    const rows = await pg.query(sql);
    const waiting = rows.filter(r => r.charged && r.deferred && !r.lifetime
      && !r.events.some(([kind]: string[]) => kind === 'finished' || kind === 'projected'));
    const complete = waiting.length === ids.length && rows.length === ids.length;
    if (complete || confirm || now() >= deadline) {
      evidence({ phase: 'worker_absent', confirm, expected: ids.length, records: rows.length,
        charged_once: rows.filter(r => r.charged).length, pending: waiting.length });
      assert(complete);
      for (const field of ['request_id', 'key_id', 'reservation_id', 'account'])
        assert.equal(new Set(rows.map(r => r[field]).filter(Boolean)).size, ids.length);
      const byId = new Map(rows.map(r => [r.request_id, r]));
      ids.forEach((id, lane) => assert.equal(byId.get(id)?.key_id, keyIds[lane]));
      return byId;
    }
    await delay(500);
  }
}

export function sameSettlement(old: Map<string, Row>, rows: Row[]) {
  const current = new Map(rows.map(r => [r.request_id, r]));
  for (const [id, before] of old) {
    const after = current.get(id);
    assert(after?.charged);
    for (const name of ['tenant', 'key_id', 'account', 'created', 'reservation_id', 'receipt', 'ledger'])
      assert.deepEqual(after[name], before[name]);
    for (const [kind, eventId, eventAt] of before.events)
      assert(after.events.some((e: unknown[]) => e[0] === kind && e[1] === eventId && e[2] === eventAt));
  }
}

// One read-only statement per tick. Event history keys are event IDs, never
// native request IDs. A changed head invalidates any earlier observed ACK.
export function progressSql(ids: string[]) {
  return `SELECT json_build_object('id',t.request_id,'revision',h.head_revision::text,
    'account',t.account_projected_at IS NOT NULL,
    'terminal',t.projected_at IS NOT NULL AND t.statistics_outcome='applied',
    'body',c.projected_at IS NOT NULL AND c.statistics_outcome='session_body',
    'finished',o.finished_event_pending=0 AND e.finished=1,
    'events',e.total,'acked',e.acked,'projected',e.projected,
    'native',h.head_revision>0 AND h.head_revision=h.acknowledged_revision AND h.acknowledged_hash ~ '^[0-9a-fA-F]{64}$',
    'terminal_lease',t.lease_owner IS NOT NULL,
    'body_lease',c.lease_owner IS NOT NULL OR c.terminal_lease_owner IS NOT NULL,
    'coverage',c.lease_owner='semantic-coverage-v2','retiring',c.lease_owner='semantic-raw-retire-v1')
    FROM terminal_projection_outbox t
    JOIN proxy_operational_terminals o USING (request_id,tenant_id,key_id)
    JOIN conversation_projection_outbox c USING (request_id,tenant_id,key_id)
    LEFT JOIN request_history_identities h ON h.source='native' AND h.request_id=t.request_id
      AND h.tenant_id=t.tenant_id AND h.key_id=t.key_id AND h.created_at=t.created_at
    CROSS JOIN LATERAL (SELECT count(*) AS total,
        count(*) FILTER (WHERE v.event_kind='finished') AS finished,
        count(*) FILTER (WHERE v.event_kind='projected') AS projected,
        count(*) FILTER (WHERE a.head_revision>0 AND a.head_revision=a.acknowledged_revision
          AND a.acknowledged_hash ~ '^[0-9a-fA-F]{64}$') AS acked
      FROM request_events v LEFT JOIN request_history_identities a
        ON a.source='event' AND a.request_id=v.event_id AND a.tenant_id=v.tenant_id
        AND a.key_id=v.key_id AND a.created_at=v.event_at
      WHERE v.request_id=t.request_id AND v.tenant_id=t.tenant_id AND v.key_id=t.key_id) e
    WHERE t.request_id IN (${keys(ids)});`;
}

function complete(r: Row) {
  return r.account && r.terminal && r.finished && r.body && r.native && r.projected === 2 && r.acked === r.events;
}

export function monitor(old: Map<string, Row>, at: number) {
  const finished = new Map<string, number>();
  const last = new Map<string, string>();
  return {
    finished,
    observedOverlap: false,
    tick(rows: Row[], checkpoint = 'drain') {
      const observed = now();
      assert.equal(new Set(rows.map(r => r.id)).size, rows.length);
      for (const row of rows) if (row.finished && !finished.has(row.id)) finished.set(row.id, observed);
      let bothInProgress = true;
      for (const [group, target] of [['old', 128], ['live', 64]] as const) {
        const batch = rows.filter(r => old.has(r.id) === (group === 'old'));
        const counts = Object.fromEntries(['account', 'finished', 'terminal', 'body', 'native',
          'terminal_lease', 'body_lease', 'coverage', 'retiring'].map(name => [name, batch.filter(r => r[name]).length]));
        const projected = batch.filter(r => r.terminal && r.body).length;
        bothInProgress &&= projected > 0 && projected < batch.length;
        const state = { observed: batch.length, projected, ...counts, event_heads: batch.reduce((n,r) => n+r.events, 0),
          event_acks: batch.reduce((n,r) => n+r.acked, 0), complete: batch.filter(complete).length };
        const fingerprint = JSON.stringify(state);
        if (checkpoint !== 'drain' || last.get(group) !== fingerprint)
          evidence({ phase: 'worker_progress', checkpoint, group, target, since_worker_ms: observed - at, ...state });
        last.set(group, fingerprint);
      }
      this.observedOverlap ||= bothInProgress;
      return rows.filter(complete);
    },
  };
}

// Use persisted projection timestamps, not polling order. A fully sequential
// drain proves liveness but does not prove concurrent progress of both cohorts.
export function fairness(old: Map<string, Row>, rows: Row[]) {
  const overlap = (stage: 'terminal_ms' | 'body_ms' | 'both') => {
    const times = (backlog: boolean) => rows.filter(r => old.has(r.request_id) === backlog)
      .map(r => r.created + (stage === 'both' ? Math.max(r.terminal_ms, r.body_ms) : r[stage]));
    const a = times(true), b = times(false);
    const oldBeforeLiveDone = a.filter(t => t < Math.max(...b)).length;
    const liveBeforeOldDone = b.filter(t => t < Math.max(...a)).length;
    evidence({ phase: 'worker_overlap', stage, old_before_live_done: oldBeforeLiveDone,
      live_before_old_done: liveBeforeOldDone, first_live_minus_first_old_ms: Math.min(...b) - Math.min(...a),
      last_live_minus_last_old_ms: Math.max(...b) - Math.max(...a) });
    return oldBeforeLiveDone > 0 && liveBeforeOldDone > 0;
  };
  overlap('terminal_ms');
  overlap('body_ms');
  return overlap('both');
}

// Match every emitted event as well as every request, including the exact
// version/hash from the matching PG receipt. Never select snapshot contents.
export async function history(pg: Observer, rows: Row[], checkpoint: string) {
  const expected = new Map<string, unknown[]>();
  const add = (id: string, identity: unknown[]) => {
    assert(!expected.has(id));
    expected.set(id, identity);
  };
  for (const r of rows) {
    add(r.request_id, ['native', r.tenant, r.key_id, String(r.created), r.head, r.hash]);
    for (const [, id, at] of r.events) add(id, ['event', r.tenant, r.key_id, String(at)]);
  }
  const ids = [...expected.keys()];
  let checked = 0;
  // Keep ClickHouse's query text and the observer's result buffers bounded.
  for (let i = 0; i < ids.length; i += 256) {
    const page = ids.slice(i, i + 256);
    const scope = `request_id IN (${keys(page)}) AND source IN ('native','event')`;
    const receipts = await pg.query(`SELECT json_build_object('id',request_id,'source',source,
      'tenant',tenant_id,'key',key_id,'ts',created_at::text,'rev',head_revision::text,'hash',acknowledged_hash)
      FROM request_history_identities WHERE ${scope} AND head_revision>0 AND head_revision=acknowledged_revision
      AND acknowledged_hash ~ '^[0-9a-fA-F]{64}$' AND (SELECT mode FROM request_history_state WHERE id=1)='clickhouse'
      ORDER BY request_id;`);
    assert.equal(receipts.length, page.length);
    assert.deepEqual(new Set(receipts.map(r => r.id)), new Set(page));
    for (const r of receipts) {
      const identity = [r.source, r.tenant, r.key, r.ts];
      if (r.source === 'native') identity.push(r.rev, r.hash);
      assert.deepEqual(identity, expected.get(r.id));
    }
    const ch = await fetch('http://127.0.0.1:8123/', { method: 'POST', signal: AbortSignal.timeout(5000),
      body: `SELECT toString(request_id) AS id,source,toString(tenant_id) AS tenant,toString(key_id) AS key,
        toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
        FROM request_history_v1 FINAL WHERE deleted=0 AND ${scope} ORDER BY id FORMAT JSONEachRow` });
    assert.equal(ch.status, 200);
    assert.deepEqual((await ch.text()).trim().split('\n').filter(Boolean).map(line => JSON.parse(line)), receipts);
    checked += receipts.length;
  }
  evidence({ phase: 'worker_history_final', checkpoint, native: rows.length, events: checked - rows.length });
}

export function verifyFinal(rows: Row[], old: Map<string, Row>, checkpoint: string) {
  roles(['gateway', 'control', 'worker']);
  assert.equal(rows.length, 192);
  assert.equal(new Set(rows.map(r => r.account)).size, rows.length);
  sameSettlement(old, rows);
  for (const r of rows) {
    assert(r.charged && r.account_ack && r.lifetime === 2 && r.archive_clear && r.free);
    for (const [kind, count] of [['started', 1], ['finished', 1], ['projected', 2]])
      assert.equal(r.events.filter(([name]: string[]) => name === kind).length, count);
  }
  evidence({ phase: 'worker_verified', checkpoint, charged_once: rows.length,
    usd_micros: rows.length * 2, finished: rows.length, projected: rows.length * 2,
    account_acks: rows.length, leases_clear: rows.length, unchanged_backlog_receipts: old.size });
}
