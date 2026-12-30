// Reuse the original settlement proof and the two-source FINAL comparison.
// Two old fixtures, two groups of five and one separate fault sample.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { assertWave, waveSql } from './burst.ts';

type Scope = { id: string; fixture: { issued: Record<string, any> } };
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
async function pg(sql: string) {
  const { stdout } = await promisify(execFile)('psql', ['-h', '127.0.0.1', '-U', 'token_center',
    '-d', 'token_center_test', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-c', sql], {
    encoding: 'utf8', timeout: 12000, env: { PATH: process.env.PATH, PGPASSWORD: process.env.E2E_PG_PASSWORD,
      PGOPTIONS: '-c default_transaction_read_only=on -c statement_timeout=5000' },
  });
  return stdout.trim().split('\n').filter(Boolean).map(s => JSON.parse(s));
}

export async function history(scope: Scope[]) {
  const ids = scope.map(x => x.id);
  assert(ids.length > 0 && ids.length <= 13 && ids.every(id => uuid.test(id)));
  assert(scope.every(x => uuid.test(x.fixture.issued.key_id)));
  assert.equal(new Set(ids).size, ids.length);
  const keys = new Map(scope.map(x => [x.id, x.fixture.issued.key_id]));
  const query = `WITH verified AS (
    SELECT r.id,r.tenant_id,r.key_id,r.created_at,r.reservation_id FROM request_records r
    JOIN request_record_locators l ON l.id=r.id AND l.created_at=r.created_at AND l.key_id=r.key_id AND l.tenant_id=r.tenant_id
    JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.request_created_at=r.created_at
      AND o.tenant_id=r.tenant_id AND o.key_id=r.key_id AND o.reservation_id=r.reservation_id
    WHERE r.id IN ('${ids.join("','")}') AND r.status_code=200 AND r.completed_at IS NOT NULL
      AND o.finished_event_pending=0 AND l.finished_event_envelope_json IS NULL AND l.archive_event_envelope_json IS NULL
  ), expected AS (
    SELECT 'native' AS source,id AS original,id,tenant_id,key_id,created_at,reservation_id FROM verified
    UNION ALL SELECT 'event',v.id,e.event_id,e.tenant_id,e.key_id,e.event_at,v.reservation_id FROM request_events e
      JOIN verified v ON e.tenant_id=v.tenant_id AND e.key_id=v.key_id AND e.request_id=v.id WHERE e.event_kind='finished'
  ) SELECT json_build_object('original',e.original,'reservation',e.reservation_id,'id',e.id,'source',e.source,
    'tenant',e.tenant_id,'key',e.key_id,'ts',e.created_at::text,'rev',h.head_revision::text,'hash',h.acknowledged_hash)
    FROM expected e LEFT JOIN request_history_identities h ON h.source=e.source AND h.request_id=e.id
      AND h.tenant_id=e.tenant_id AND h.key_id=e.key_id AND h.created_at=e.created_at
      AND h.head_revision>0 AND h.head_revision=h.acknowledged_revision
    WHERE (SELECT mode FROM request_history_state WHERE id=1)='clickhouse' ORDER BY e.source,e.id`;
  const deadline = Date.now() + 120_000;
  do {
    const rows = await pg(query);
    const seen = new Set<string>();
    for (const row of rows) {
      assert(keys.has(row.original) && keys.get(row.original) === row.key);
      const label = row.source + ':' + row.original;
      assert(!seen.has(label) && uuid.test(row.id) && uuid.test(row.reservation));
      assert(row.source === 'event' || (row.source === 'native' && row.id === row.original));
      seen.add(label);
    }
    if (rows.length !== ids.length * 2 || rows.some(r => !r.hash)) { await delay(1000); continue; }
    assert(rows.every(r => /^[a-f0-9]{64}$/.test(r.hash) && /^[1-9]\d*$/.test(r.rev)));
    assert.equal(new Set(rows.map(r => r.reservation)).size, ids.length);
    assert.equal(new Set(rows.map(r => r.id)).size, rows.length);
    const response = await fetch('http://127.0.0.1:8123/', { method: 'POST', redirect: 'error',
      signal: AbortSignal.timeout(10000), body: `SELECT toString(request_id) AS id,source,toString(tenant_id) AS tenant,
        toString(key_id) AS key,toString(created_at) AS ts,toString(revision) AS rev,snapshot_hash AS hash
        FROM request_history_v1 FINAL WHERE deleted=0 AND source IN ('native','event')
        AND request_id IN ('${rows.map(r => r.id).join("','")}') ORDER BY source,id FORMAT JSONEachRow` });
    assert.equal(response.status, 200);
    const actual = (await response.text()).trim().split('\n').map(s => JSON.parse(s));
    assert.deepEqual(actual, rows.map(({ original, reservation, ...record }) => record));
    return rows;
  } while (Date.now() < deadline);
  throw new Error('history ACK deadline');
}

export async function projection(scope: Scope[]) {
  const ids = scope.map(x => x.id);
  assert((ids.length === 5 || ids.length === 1) && ids.every(id => uuid.test(id)));
  const deadline = Date.now() + 180_000;
  do {
    const rows = await pg(`SELECT json_build_object('id',request_id,'key',key_id,'at',projected_at)
      FROM conversation_projection_outbox WHERE request_id IN ('${ids.join("','")}')
      AND projected_at IS NOT NULL AND statistics_outcome='session_body'`);
    if (rows.length === ids.length) {
      for (const sample of scope) {
        const row = rows.find(r => r.id === sample.id && r.key === sample.fixture.issued.key_id);
        assert(row && Number.isSafeInteger(row.at));
      }
      return new Map<string, number>(rows.map(r => [r.id, r.at]));
    }
    assert(rows.length < ids.length);
    await delay(500);
  } while (Date.now() < deadline);
  throw new Error('projection deadline');
}

// Reuse the former wave's single 180s budget. The product reaper must
// observe a stable empty prefix twice, at least 60s apart, before 'cleaned'.
export async function cleanup(scope: Scope[]) {
  const ids = scope.map(x => x.id);
  assert(ids.length === 11 && new Set(ids).size === 11 && ids.every(id => uuid.test(id)));
  const start = Date.now();
  let last = '';
  do {
    const [state] = await pg(`SELECT json_build_object(
      'bodies', count(*), 'leased', count(*) FILTER (WHERE c.lease_owner IS NOT NULL OR c.terminal_lease_owner IS NOT NULL),
      'pending', (SELECT count(*) FROM archive_staging_attempts WHERE owner_kind='proxy_request'
        AND owner_id IN ('${ids.join("','")}') AND state IS DISTINCT FROM 'cleaned'),
      'protected', (SELECT count(*) FROM archive_staging_attempts WHERE owner_kind='proxy_request'
        AND owner_id IN ('${ids.join("','")}') AND historical_retirement IS NOT NULL AND historical_retirement NOT LIKE 'verified:%'))
      FROM conversation_projection_outbox c WHERE c.request_id IN ('${ids.join("','")}')
        AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body'`);
    assert.equal(state.bodies, ids.length);
    if (last !== JSON.stringify(state)) {
      last = JSON.stringify(state);
      console.log(JSON.stringify({ phase: 'cache_cleanup', elapsedMs: Date.now() - start, ...state }));
    }
    if (state.leased === 0 && state.pending === 0 && state.protected === 0) return;
    await delay(2000);
  } while (Date.now() - start < 180_000);
  throw new Error('cache cleanup deadline');
}

export async function business(scope: Scope[], phase: string) {
  assert.equal(scope.length, 13);
  const rows = await history(scope);
  for (const group of [scope.slice(0, 2), scope.slice(2)]) {
    const ids = group.map(x => x.id);
    const facts = await pg(waveSql(ids));
    assertWave(ids, group.map(x => ({ requestId: x.id, keyId: x.fixture.issued.key_id })), facts,
      phase + (ids.length === 11 ? '-responses' : '-handoff'));
    assert(facts.every(r => r.reservation_id === rows.find(h => h.original === r.request_id)?.reservation));
    if (ids.length === 11) assert(facts.every(r => r.protected === 0 && r.leases_clear && r.pending_cleanup === 0));
  }
  const [totals] = await pg(`SELECT json_build_object(
    'requests',(SELECT count(*) FROM request_records),
    'finished',(SELECT count(*) FROM request_events WHERE event_kind='finished'),
    'charges',(SELECT count(*) FROM ledger_entries WHERE kind='usage'))`);
  assert.deepEqual(totals, { requests: 13, finished: 13, charges: 13 });
  console.log(JSON.stringify({ phase, ...totals, historyFinal: rows.length }));
  return rows;
}
