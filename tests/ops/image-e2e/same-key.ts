/** Additional oracles for the manual, single prepaid key wave. No writes or replay. */
import assert from 'node:assert/strict';
import { evidence, object, type prepareImageFixture } from './image-contract.ts';

type Fixture = Awaited<ReturnType<typeof prepareImageFixture>>;
type Row = Record<string, any>;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

// Check the whole fresh account, not only entries selected by successful HTTP replies.
export async function account(pg: { query(sql: string): Promise<Row[]> }, fixture: Fixture,
  checkpoint: 'initial' | 'converged' | 'rechecked' | 'failure') {
  const { tenant, issued: { key_id: key, account_id: id } } = fixture;
  assert(uuid.test(key) && uuid.test(id) && /^image-e2e-[a-f0-9]{32}$/.test(tenant));
  const rows = await pg.query(`WITH ledger AS (
      SELECT * FROM ledger_entries WHERE key_id='${key}' OR account_id='${id}'
    ) SELECT json_build_object(
      'tenant_id',k.tenant_id,'available',a.available_micros,'reserved',a.reserved_micros,
      'key_reserved',b.reserved_micros,'key_usage',b.settled_lifetime_micros,
      'account_usage',s.settled_lifetime_micros,
      'daily',COALESCE((SELECT sum(settled_micros) FROM key_budget_daily_rollups WHERE key_id=k.id),0),
      'keys',(SELECT count(*) FROM key_records WHERE tenant_id=k.tenant_id),
      'requests',(SELECT count(*) FROM request_records WHERE key_id=k.id),
      'facts',(SELECT count(*) FROM request_stats_facts WHERE key_id=k.id),
      'reservations',(SELECT count(*) FROM usage_reservations WHERE key_id=k.id OR account_id=a.id),
      'events',(SELECT count(*) FROM key_budget_usage_events WHERE key_id=k.id OR account_id=a.id),
      'entries',(SELECT count(*) FROM ledger),
      'grants',(SELECT count(*) FROM ledger WHERE kind='grant' AND key_id=k.id AND account_id=a.id
        AND source='initial' AND currency='USD' AND amount_micros=100000000),
      'debits',(SELECT count(*) FROM ledger WHERE kind='usage' AND key_id=k.id AND account_id=a.id
        AND currency='USD' AND amount_micros=-2),
      'balance',(SELECT sum(amount_micros) FROM ledger),
      'reader',(SELECT mode='clickhouse' FROM request_history_state WHERE id=1))
    FROM key_records k JOIN tenants t ON t.id=k.tenant_id
    JOIN credit_accounts a ON a.id=k.account_id AND a.tenant_id=k.tenant_id AND a.principal_id=k.principal_id
    JOIN key_budget_state b ON b.key_id=k.id JOIN account_usage_state s ON s.account_id=a.id
    WHERE k.id='${key}' AND a.id='${id}' AND t.external_id='${tenant}' AND k.currency='USD'
      AND a.currency='USD' AND k.policy_json::jsonb->>'enforcement_mode'='prepaid';`);
  assert.equal(rows.length, 1);
  const { tenant_id, ...totals } = rows[0]!;
  evidence({ phase: 'same_key_account', checkpoint, ...totals });
  assert(uuid.test(tenant_id));
  if (checkpoint !== 'failure') {
    const n = checkpoint === 'initial' ? 0 : 64;
    const cost = n * 2, balance = 100_000_000 - cost;
    assert.deepEqual(totals, { available: balance, reserved: 0, key_reserved: 0, key_usage: cost,
      account_usage: cost, daily: cost, keys: 1, requests: n, facts: n, reservations: n, events: n,
      entries: n + 1, grants: 1, debits: n, balance, reader: true });
  }
  return tenant_id as string;
}

// FINAL resolves revisions, but a second identity (e.g. different created_at)
// must fail. Compare all native heads on this key, not an ID-filtered subset.
export async function history(fixture: Fixture, tenant: string, rows: Row[], checkpoint: string) {
  const { key_id: key } = fixture.issued;
  assert(uuid.test(key) && uuid.test(tenant));
  const response = await fetch('http://127.0.0.1:8123/?readonly=1', {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(10_000),
    body: `SELECT request_id, toString(created_at) AS born, toString(revision) AS rev, snapshot_hash,
        session_id, model, (deleted=0 AND filter_status='success' AND stats_status='success'
          AND cost_micros=2 AND stats_filter_cost_micros=2 AND currency='USD'
          AND input_tokens=2 AND output_tokens=1) AS exact
      FROM request_history_v1 FINAL
      WHERE tenant_id=toUUID('${tenant}') AND key_id=toUUID('${key}') AND source='native'
      LIMIT 65 FORMAT JSONEachRow`,
  });
  assert(response.ok);
  const heads: Row[] = (await response.text()).split('\n').filter(Boolean).map(line => JSON.parse(line));
  const byId = new Map(heads.map(h => [h.request_id, h]));
  const exact = rows.filter(r => {
    const h = byId.get(r.request_id);
    return h?.exact === 1 && h.born === r.created_at && h.rev === r.revision
      && h.snapshot_hash === r.snapshot_hash && h.session_id === r.session_id && h.model === fixture.model;
  }).length;
  evidence({ phase: 'same_key_clickhouse', checkpoint, heads: heads.length, distinct: byId.size, exact });
  assert(heads.length === 64 && byId.size === 64 && exact === 64);
}

// Page once for the entire key, including all cursor tie-breakers. Each sampled
// detail must still prove that its sole request belongs to this listed session.
export async function sessions({ http, key, issued, model }: Fixture, expected: Set<string>) {
  const listed = new Set<string>();
  let cursor = '';
  for (let page = 0; page < 2; page++) {
    const result = object((await http.request(`/self/v1/sessions?limit=32${cursor}`, 'GET', undefined, key)).raw);
    assert.equal(result.sessions.length, 32);
    for (const s of result.sessions) {
      assert(s.key_id === issued.key_id && s.model === model && s.cluster_id === s.session_id && !s.unlinked);
      assert(s.requests === 1 && s.active_requests === 0 && s.errors === 0 && s.last_status === 'success');
      assert(s.input_tokens === 2 && s.output_tokens === 1);
      assert.deepEqual(s.costs, [{ currency: 'USD', cost: '0.000002' }]);
      listed.add(s.session_id);
    }
    const next = result.next_cursor;
    if (page === 1) assert.equal(next, null);
    else {
      const last = result.sessions.at(-1);
      assert(next.before_key_id === issued.key_id && next.before_session_id === last.session_id
        && next.before_last_activity_at === last.last_activity_at);
      cursor = `&${new URLSearchParams(next)}`;
    }
  }
  evidence({ phase: 'same_key_sessions', pages: 2, distinct: listed.size });
  assert.equal(listed.size, 64);
  assert.deepEqual(listed, expected);
}
