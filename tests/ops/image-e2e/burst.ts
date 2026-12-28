/** Explicit manual image exercise. Use the same synthetic identity and readback contract as single requests. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { evidence, runImageContract } from './image-contract.ts';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.E2E_REQUIRE_RETIRED, undefined);
assert.equal(process.env.E2E_FAULT_MODE, undefined);
const size = process.env.IMAGE_WAVE || '16';
assert(['16', '64'].includes(size));
if (size === '64') {
  const { run64 } = await import('./wave64.ts');
  try { await run64(waveSql, assertWave); }
  catch (error) {
    // Do not dump assert operands, upstream bodies or SQL rows.
    const frame = error instanceof Error ? error.stack?.match(/(?:wave64|worker-fairness|burst|image-contract|retirement-contract)\.ts:\d+:\d+/)?.[0] : undefined;
    throw new Error(`64-stream acceptance failed at ${frame ?? 'unknown stage'}`);
  }
} else {
  await run16();
}

async function run16() {
const concurrency = 16;
const barrier = Promise.withResolvers<void>();
let ready = 0;
let start = 0;
const streams = new Map<string, number>();
const elapsed = () => Math.round(performance.now() - start);

const results = await Promise.allSettled(Array.from({ length: concurrency }, async () => {
  try {
    const { requestId, keyId } = await runImageContract({
      verifyPublished: true,
      beforeStream: async () => {
        if (++ready === concurrency) {
          start = performance.now();
          barrier.resolve();
        }
        await barrier.promise;
        assert(start > 0, 'burst cancelled before all identities were ready');
      },
      captured: id => {
        assert(!streams.has(id), 'duplicate stream identity');
        streams.set(id, elapsed());
      },
    });
    return { requestId, keyId, verifiedMs: elapsed() };
  } catch (error) {
    // Do not emit a partial wave or leave peers parked if any fixture cannot be provisioned.
    if (!start) barrier.resolve();
    throw error;
  }
}));

const complete = results.flatMap(r => r.status === 'fulfilled' ? [r.value] : []);
function latency(times: number[]) {
  times.sort((a, b) => a - b);
  return { p95: times[Math.ceil(times.length * 0.95) - 1] ?? null, max: times.at(-1) ?? null };
}
evidence({ phase: 'burst', concurrency, ready, streams: streams.size, verified: complete.length,
  stream_ms: latency([...streams.values()]), verified_ms: latency(complete.map(row => row.verifiedMs)) });

// Inspect the exact wave, including streams whose later readback failed. No request replay.
if (streams.size) {
  const ids = [...streams.keys()];
  const sql = waveSql(ids);
  const read = spawnSync('docker', ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
    '-U', 'token_center', '-d', 'token_center_test', '-c', sql], { encoding: 'utf8', timeout: 15_000 });
  assert.equal(read.status, 0, read.stderr.slice(0, 240));
  const rows = read.stdout.trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
  assertWave(ids, complete, rows);
}
const failure = results.find(r => r.status === 'rejected');
if (failure) throw failure.reason;
assert.equal(streams.size, concurrency);
assert.equal(new Set(complete.map(r => r.keyId)).size, concurrency);
}

function waveSql(ids: string[]) {
  assert(ids.length > 0 && ids.length <= 192);
  for (const id of ids) assert.match(id, /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  const fairness = process.env.IMAGE_WORKER_FAIRNESS === 'true';
  return `BEGIN READ ONLY; SET LOCAL statement_timeout='5s';
    SELECT json_build_object(
      'request_id',r.id,'key_id',r.key_id,'reservation_id',u.id,
      ${size === '64' ? "'operational_ms',o.recorded_at-r.created_at,'settled_ms',u.settled_at-r.created_at,'leases_clear',c.lease_owner IS NULL AND c.terminal_lease_owner IS NULL," : ''}
      ${fairness ? `
      'tenant',r.tenant_id,'account',u.account_id,'created',r.created_at,
      'head',h.head_revision::text,'hash',h.acknowledged_hash,
      'receipt',md5(to_jsonb(u)::text),
      'ledger',(SELECT json_agg(md5(to_jsonb(l)::text) ORDER BY l.id) FROM ledger_entries l WHERE l.source=u.id),
      'charged',u.status='settled' AND u.settled_at IS NOT NULL AND u.actual_micros=2
        AND r.usage_basis='provider_reported' AND r.completed_at IS NOT NULL AND r.status_code=200
        AND r.cost_micros=2 AND r.input_tokens=2 AND r.output_tokens=1 AND r.currency='USD'
        AND o.request_created_at=r.created_at AND o.reservation_id=u.id AND o.account_id=u.account_id AND o.status_code=200
        AND t.reservation_id=u.id AND t.account_id=u.account_id AND t.cost_micros=2 AND t.created_at=r.created_at
        AND t.status_code=200 AND t.currency='USD' AND t.input_tokens=2 AND t.output_tokens=1
        AND m.account_id=u.account_id AND m.key_id=r.key_id AND m.actual_micros=2
        AND (SELECT count(*)=1 AND bool_and(l.amount_micros=-2 AND l.currency='USD' AND l.key_id=r.key_id
              AND l.account_id=u.account_id AND l.idempotency_key='metered-usage:'||u.id)
             FROM ledger_entries l WHERE l.source=u.id AND l.kind='usage'),
      'lifetime',(SELECT settled_lifetime_micros FROM account_usage_state WHERE account_id=u.account_id),
      'deferred',t.projected_at IS NULL AND t.account_projected_at IS NULL AND t.statistics_outcome IS NULL
        AND m.projected_at IS NULL AND f.request_id IS NULL AND t.lease_owner IS NULL AND t.lease_expires_at IS NULL
        AND c.request_id IS NOT NULL AND c.projected_at IS NULL
        AND o.finished_event_pending=(o.finished_event_envelope_json IS NOT NULL)::int
        AND (o.finished_event_envelope_json IS NOT NULL OR p.finished_event_envelope_json IS NOT NULL),
      'account_ack',m.projected_at IS NOT NULL AND t.account_projected_at IS NOT NULL,
      'free',t.lease_owner IS NULL AND t.lease_expires_at IS NULL AND m.lease_owner IS NULL AND m.lease_expires_at IS NULL
        AND c.lease_owner IS NULL AND c.lease_expires_at IS NULL AND c.terminal_lease_owner IS NULL AND c.terminal_lease_expires_at IS NULL,
      'archive_clear',p.archive_event_envelope_json IS NULL,
      'events',(SELECT coalesce(json_agg(json_build_array(e.event_kind,e.event_id,e.event_at)
        ORDER BY e.event_at,e.event_id),'[]') FROM request_events e
        WHERE e.request_id=r.id AND e.key_id=r.key_id AND e.tenant_id=r.tenant_id),
      ` : ''}
      'terminal_ms',t.projected_at-r.created_at,'account_ms',t.account_projected_at-r.created_at,
      'body_ms',c.projected_at-r.created_at,'event_pending',o.finished_event_pending,
      'history_ack',h.head_revision>0 AND h.head_revision=h.acknowledged_revision AND h.acknowledged_hash ~ '^[0-9a-fA-F]{64}$',
      'stats',t.projected_at IS NOT NULL AND t.account_projected_at IS NOT NULL
        AND t.statistics_outcome='applied' AND t.status_code=200 AND t.created_at=r.created_at
        AND t.account_id=u.account_id AND t.reservation_id=u.id
        AND r.completed_at IS NOT NULL AND r.status_code=200 AND f.model=t.model AND t.model=r.model
        AND f.input_tokens=2 AND f.output_tokens=1 AND t.input_tokens=2 AND t.output_tokens=1
        AND f.cost_micros=t.cost_micros AND t.cost_micros=r.cost_micros,
      'finished',o.request_id IS NOT NULL AND o.request_created_at=r.created_at
        AND o.reservation_id=u.id AND o.account_id=u.account_id AND o.status_code=200
        AND p.finished_event_envelope_json IS NULL AND o.finished_event_pending=0
        AND o.finished_event_envelope_json IS NULL AND
        (SELECT count(*) FROM request_events e WHERE e.tenant_id=r.tenant_id AND e.key_id=r.key_id
           AND e.request_id=r.id AND e.event_kind='finished')=1,
      'body',c.projected_at IS NOT NULL AND c.statistics_outcome='session_body',
      -- Fixture: ceil(2 * 10000 / 1M) + ceil(1 * 20000 / 1M) = 2 USD micros.
      'usage',u.status='settled' AND u.settled_at IS NOT NULL AND u.actual_micros=2
        AND u.actual_micros=f.cost_micros AND f.currency='USD' AND
        (SELECT count(*)=1 AND bool_and(l.amount_micros=-2 AND l.currency='USD' AND l.key_id=u.key_id
           AND l.account_id=u.account_id AND l.idempotency_key='metered-usage:'||u.id)
         FROM ledger_entries l WHERE l.source=u.id AND l.kind='usage'),
      'cleanup_stage',c.lease_owner,
      'pending_cleanup',(SELECT count(*) FROM archive_staging_attempts a WHERE a.owner_kind='proxy_request'
         AND a.owner_id=r.id AND a.state IN ('writing','cleanup_pending')),
      'protected',(SELECT count(*) FROM archive_staging_attempts a WHERE a.owner_kind='proxy_request'
         AND a.owner_id=r.id AND a.historical_retirement IS NOT NULL AND a.historical_retirement NOT LIKE 'verified:%')
    )
    FROM request_records r
    JOIN request_record_locators p ON p.id=r.id AND p.key_id=r.key_id AND p.tenant_id=r.tenant_id AND p.created_at=r.created_at
    LEFT JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id
    ${fairness ? 'LEFT JOIN metered_usage_projection_outbox m ON m.reservation_id=u.id' : ''}
    LEFT JOIN terminal_projection_outbox t ON t.request_id=r.id AND t.tenant_id=r.tenant_id AND t.key_id=r.key_id
    LEFT JOIN request_stats_facts f ON f.request_id=r.id AND f.key_id=r.key_id AND f.tenant_id=r.tenant_id AND f.created_at=r.created_at
    LEFT JOIN proxy_operational_terminals o ON o.request_id=r.id AND o.key_id=r.key_id AND o.tenant_id=r.tenant_id
    LEFT JOIN conversation_projection_outbox c ON c.request_id=r.id AND c.tenant_id=r.tenant_id AND c.key_id=r.key_id
    LEFT JOIN request_history_identities h ON h.source='native' AND h.request_id=r.id AND h.tenant_id=r.tenant_id AND h.key_id=r.key_id AND h.created_at=r.created_at
    WHERE r.id IN ('${ids.join("','")}'); ROLLBACK;`;
}

function assertWave(ids: string[], complete: { requestId: string; keyId: string }[], rows: Record<string, any>[], phase = 'burst_readback') {
  for (const row of rows) {
    if (size === '16') evidence({ phase, ...row });
    else {
      const { stats, finished, body, usage, history_ack, protected: protectedCount, event_pending, leases_clear } = row;
      evidence({ phase, lane: ids.indexOf(row.request_id), stats, finished, body, charged_once: usage === true, history_ack,
        pending_cleanup: row.pending_cleanup,
        protected: protectedCount, event_pending, leases_clear });
    }
  }
  assert.equal(rows.length, ids.length);
  assert.deepEqual(new Set(rows.map(r => r.request_id)), new Set(ids));
  assert.equal(new Set(rows.map(r => r.reservation_id).filter(Boolean)).size, ids.length);
  for (const { requestId, keyId } of complete) assert(rows.some(r => r.request_id === requestId && r.key_id === keyId));
  assert(rows.every(r => [r.stats, r.finished, r.body, r.usage, r.history_ack].every(ok => ok === true)));
}
