/** Manual synthetic comparison only. No model traffic, retries or new service limits. */
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { Agent, request } from 'node:http';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { diagnosePublished, evidence, prepareImageFixture, sha256, verifyImageReadback, verifyStream } from './image-contract.ts';
import * as fairness from './worker-fairness.ts';

type Fixture = Awaited<ReturnType<typeof prepareImageFixture>>;
type Row = Record<string, any>;
const parallel = 64;
const waves = 3;
const width = parallel * waves;
const now = () => performance.now();
const mock = 'http://127.0.0.1:18082';
const profile = process.env.IMAGE_PGSS === 'true';
const split = process.env.IMAGE_WORKER_FAIRNESS === 'true';

function distribution(values: number[]) {
  assert(values.length === width || values.length === parallel || (split && values.length === parallel * 2));
  assert(values.every(v => Number.isFinite(v) && v >= 0));
  values.sort((a, b) => a - b);
  return { p50: values[values.length / 2 - 1], p95: values[Math.ceil(values.length * .95) - 1], max: values.at(-1) };
}

// A dedicated HTTP/1.1 lane must reuse its live socket. Never retry a POST.
function exchange(agent: Agent, fixture?: Fixture, onId?: (id: string) => void) {
  return new Promise<{ id: string; body: Buffer; end: number }>((resolve, reject) => {
    const req = request({
      host: '127.0.0.1', port: 18080, agent, signal: AbortSignal.timeout(60_000),
      path: fixture ? '/v1/chat/completions' : '/livez', method: fixture ? 'POST' : 'GET',
      headers: fixture ? {
        authorization: `Bearer ${fixture.key}`, 'x-mtc-conversation-id': fixture.session,
        'content-type': 'application/json', 'accept-encoding': 'identity',
        'content-length': Buffer.byteLength(fixture.requestWire),
      } : {},
    }, res => {
      const id = res.headers['x-mtc-request-id'];
      if (typeof id === 'string' && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id)) onId?.(id);
      const chunks: Buffer[] = [];
      res.on('data', chunk => chunks.push(chunk));
      res.once('error', reject);
      res.once('end', () => {
        if (res.statusCode !== 200) return reject(new Error(`fixture HTTP ${res.statusCode}`));
        if (fixture && (!req.reusedSocket || typeof id !== 'string' || !id))
          return reject(new Error('cold connection or missing request ID'));
        resolve({ end: now(), id: typeof id === 'string' ? id : '', body: Buffer.concat(chunks) });
      });
    });
    req.once('error', reject);
    req.end(fixture?.requestWire);
  });
}

// One long-lived read-only observer; no docker exec/reconnect per sample.
function observer() {
  const child = spawn('psql', ['-XqAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
    '-U', 'token_center', '-d', 'token_center_test'], {
    env: { PATH: process.env.PATH, PGPASSWORD: process.env.E2E_PG_PASSWORD,
      PGCONNECT_TIMEOUT: '5', PGOPTIONS: '-c default_transaction_read_only=on -c statement_timeout=5000'
        + (profile ? ' -c pg_stat_statements.track=none' : '') },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  return {
    async query(sql: string): Promise<Row[]> {
      const timer = setTimeout(() => child.kill(), 15_000);
      try {
        child.stdin.write(`${sql}\n\\echo end-wave\n`);
        const rows: Row[] = [];
        for (;;) {
          const line = await lines.next();
          assert(!line.done, 'PG observer lost');
          if (line.value === 'end-wave') return rows;
          rows.push(JSON.parse(line.value));
        }
      } finally { clearTimeout(timer); }
    },
    close() { child.stdin.end(); },
  };
}

// Only the disposable CI container can install/reset the extension. Send
// commands on stdin and suppress both output streams, including SQL errors.
function resetProfile() {
  assert(process.env.GITHUB_ACTIONS === 'true' && process.env.IMAGE_WAVE === '64');
  const result = spawnSync('docker', ['exec', '-i', 'image-e2e-postgres', 'psql',
    '-XqAt', '-v', 'ON_ERROR_STOP=1', '-U', 'token_center', '-d', 'token_center_test'], {
    input: `SET statement_timeout='5s';
      SET pg_stat_statements.track='none';
      CREATE EXTENSION pg_stat_statements WITH SCHEMA public;
      SELECT public.pg_stat_statements_reset();`,
    stdio: ['pipe', 'ignore', 'ignore'], timeout: 15_000,
  });
  assert.equal(result.status, 0, 'isolated profiling setup/reset failed');
}

// Classify inside PostgreSQL. Only boolean flags for fixed identifiers can
// leave the database; never return a statement, argument or arbitrary label.
async function hotspots(pg: ReturnType<typeof observer>, checkpoint: 'converged' | 'rechecked') {
  const tables = ['request_records', 'request_record_locators', 'proxy_operational_terminals',
    'request_stats_facts', 'terminal_projection_outbox', 'conversation_projection_outbox',
    'request_history_identities', 'request_events', 'usage_reservations', 'ledger_entries',
    'archive_staging_attempts', 'archive_staging', 'conversation_', 'semantic_archive',
    'request_history_', 'account_usage', 'key_usage', 'model_routes', 'upstream_accounts',
    'pg_catalog', 'pg_advisory', 'skip locked', 'returning', 'on conflict',
    'generation_jobs', 'pending_proxy_settlements', 'request_archive_spools',
    'identity_reservation', 'captured_hints_json', 'current_cost_micros',
    'archive_state', 'key_records', 'conversation_observations', 'request_stats',
    'request_finished', 'generation_stats_facts', 'credit_accounts',
    'session_archive_', 'account_projected_at', 'request_identities', 'model_prices',
    'order by', 'limit', 'with ', 'union all', 'values (', 'select count('];
  const rows = await pg.query(`SELECT json_build_object(
      'fingerprint',encode(sha256(convert_to(queryid::text,'UTF8')),'hex'),
      'flags',json_build_array(${tables.map(name => `bool_or(position('${name}' in lower(query)) > 0)`).join(',')}),
      'plans',sum(plans),'total_plan_ms',sum(total_plan_time),
      'calls',sum(calls),'total_exec_ms',sum(total_exec_time),
      'mean_exec_ms',sum(total_exec_time)/sum(calls)::float8,
      'shared_hits',sum(shared_blks_hit),'shared_reads',sum(shared_blks_read),
      'shared_dirtied',sum(shared_blks_dirtied),'shared_writes',sum(shared_blks_written),
      'local_reads',sum(local_blks_read),'local_writes',sum(local_blks_written),
      'temp_reads',sum(temp_blks_read),'temp_writes',sum(temp_blks_written))
    FROM public.pg_stat_statements(true)
    WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
      AND toplevel AND queryid IS NOT NULL AND calls>0
    GROUP BY queryid ORDER BY sum(total_exec_time + total_plan_time) DESC, queryid LIMIT 15;`);
  assert(rows.length > 0 && rows.length <= 15, 'missing PostgreSQL profile');
  const metrics = ['calls', 'plans', 'total_plan_ms', 'total_exec_ms', 'mean_exec_ms', 'shared_hits', 'shared_reads',
    'shared_dirtied', 'shared_writes', 'local_reads', 'local_writes', 'temp_reads', 'temp_writes'];
  const top = rows.map(row => {
    assert(typeof row.fingerprint === 'string' && /^[0-9a-f]{64}$/.test(row.fingerprint));
    assert(metrics.every(k => Number.isFinite(row[k]) && row[k] >= 0) && row.calls > 0);
    assert(Array.isArray(row.flags) && row.flags.length === tables.length);
    return { fingerprint: row.fingerprint, tags: tables.filter((_, i) => row.flags[i] === true),
      ...Object.fromEntries(metrics.map(k => [k, row[k]])) };
  });
  evidence({ phase: 'pgss_since_warmup', checkpoint, top });
}

// Host cgroup v2 counters cover all processes in each fixture container.
function resources() {
  const names = ['service', 'postgres', 'history', 'rustfs'];
  const pids = execFileSync('docker', ['inspect', '--format', '{{.State.Pid}}',
    ...names.map(n => `image-e2e-${n}`)], { encoding: 'utf8', timeout: 5000 }).trim().split('\n');
  const readers = names.map((name, i) => {
    assert.match(pids[i]!, /^[1-9]\d*$/);
    const group = readFileSync(`/proc/${pids[i]}/cgroup`, 'utf8').match(/^0::(\/.+)$/m)?.[1];
    assert(group);
    const read = (file: string) => readFileSync(`/sys/fs/cgroup${group}/${file}`, 'utf8');
    const cpu = () => Number(read('cpu.stat').match(/^usage_usec (\d+)$/m)?.[1]);
    const initial = cpu();
    let peak = 0;
    return () => {
      peak = Math.max(peak, Number(read('memory.current')));
      const cpuMs = (cpu() - initial) / 1000;
      assert(Number.isFinite(cpuMs) && peak > 0);
      return [name, { cpu_ms: cpuMs, sampled_memory_peak_bytes: peak }];
    };
  });
  return () => Object.fromEntries(readers.map(read => read()));
}

export async function run64(waveSql: (ids: string[]) => string,
  assertWave: (ids: string[], complete: { requestId: string; keyId: string }[], rows: Row[], phase?: string) => void) {
  const began = now();
  if (split) assert(await (await fairness.startRole('control')).ready);
  const fixtures: Fixture[] = [];
  for (let i = 0; i < width; i += 4)
    fixtures.push(...await Promise.all(Array.from({ length: 4 }, () => prepareImageFixture())));
  assert.equal(new Set(fixtures.map(f => f.issued.key_id)).size, width);
  const prepared = now();
  const agents = fixtures.slice(0, parallel).map(() => new Agent({ keepAlive: true, maxSockets: 1 }));
  const pg = observer();
  const received = new Map<number, string>();
  let old = new Map<string, Row>();
  let worker: Awaited<ReturnType<typeof fairness.startRole>> | undefined;
  let monitor: ReturnType<typeof fairness.monitor> | undefined;
  let sqlRead = false;
  // Only aggregate the existing samples. These are backend observations,
  // not unique requests or proof that the in-process mutex was acquired.
  const connections = `SELECT json_build_object('total',count(*),'active',count(*) FILTER (WHERE state='active'),
    'bind',count(*) FILTER (WHERE state='active' AND query LIKE 'UPDATE request_records SET response_object = $1 WHERE id = $2 AND tenant_id = $3 AND (($7%'),
    'bind_lock',count(*) FILTER (WHERE state='active' AND wait_event_type='Lock'
      AND query LIKE 'UPDATE request_records SET response_object = $1 WHERE id = $2 AND tenant_id = $3 AND (($7%'),
    'bind_xid',count(*) FILTER (WHERE state='active' AND wait_event_type='Lock' AND wait_event='transactionid'
      AND query LIKE 'UPDATE request_records SET response_object = $1 WHERE id = $2 AND tenant_id = $3 AND (($7%'),
    'unscoped',count(*) FILTER (WHERE state='active' AND query='SELECT id FROM request_records WHERE id=$1 AND created_at=$2 AND tenant_id=$3 AND key_id=$4 FOR UPDATE SKIP LOCKED'),
    'day_scoped',count(*) FILTER (WHERE state='active' AND query LIKE 'SELECT r.id FROM request_records r WHERE r.id=$1 AND r.created_at=$2 AND r.tenant_id=$3 AND r.key_id=$4 AND r.created_at >= % AND r.created_at <= % FOR UPDATE SKIP LOCKED'),
    'lock',count(*) FILTER (WHERE state='active' AND wait_event_type='Lock'))
    FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend' AND pid<>pg_backend_pid();`;
  const waits = (checkpoint: string, observations: Row[]) => {
    const keys = ['bind', 'bind_lock', 'bind_xid', 'unscoped', 'day_scoped', 'lock'];
    evidence({phase: 'handoff_samples', checkpoint, ticks: observations.length,
      backend_samples: Object.fromEntries(keys.map(k => [k, observations.reduce((n, r) => n + r[k], 0)])),
      peak_waiting_binds: Math.max(0, ...observations.map(r => r.bind_lock))});
  };
  const gate = async (action: string) => {
    const res = await fetch(`${mock}/healthz`, { headers: { 'x-image-wave': action }, signal: AbortSignal.timeout(5000) });
    assert.equal(await res.text(), 'ok');
  };
  try {
    await Promise.all(agents.map(agent => exchange(agent)));
    if (profile) resetProfile();
    const [idle] = await pg.query(connections);
    const snapshot = resources();
    const start = now();
    const samples: Row[] = [];
    let nextProgress = 0;
    let measuring = true;
    const observe = async () => {
      do {
        const [row] = await pg.query(connections);
        assert(row);
        samples.push(row);
        snapshot();
        if (monitor && now() >= nextProgress) {
          const rows = await pg.query(fairness.progressSql([...received.values()]));
          monitor.tick(rows, 'live_streams');
          nextProgress = now() + 500;
        }
        if (measuring) await delay(100);
      } while (measuring);
    };
    const attempts: PromiseSettledResult<Awaited<ReturnType<typeof exchange>>>[] = [];
    const started: number[] = [];
    for (let wave = 0; wave < waves; wave++) {
      if (split && wave === 2) {
        const first = attempts.map(result => {
          assert(result.status === 'fulfilled');
          verifyStream(result.value.body);
          return result.value;
        });
        const ids = first.map(r => r.id);
        const keyIds = fixtures.slice(0, first.length).map(f => f.issued.key_id as string);
        const sql = waveSql(ids);
        old = await fairness.backlog(pg, sql, ids, keyIds);
        await diagnose('before_worker', first);
        // Warm the same lanes again after reading the backlog, without retrying a POST.
        await Promise.all(agents.map(agent => exchange(agent)));
        const confirmed = await fairness.backlog(pg, sql, ids, keyIds, true);
        fairness.sameSettlement(old, [...confirmed.values()]);
      } else if (wave) {
        // Deliberately do not drain background work between launches.
        await delay(Math.max(0, start + 2000 * wave - now()));
        const [pending] = await pg.query(`SELECT json_build_object(
          'events',(SELECT count(*) FROM proxy_operational_terminals WHERE finished_event_pending=1),
          'terminals',(SELECT count(*) FROM terminal_projection_outbox WHERE projected_at IS NULL),
          'contents',(SELECT count(*) FROM conversation_projection_outbox WHERE projected_at IS NULL));`);
        evidence({phase:'before_next_wave', wave:wave + 1, ...pending});
      }
      await gate('arm');
      if (split && wave === 2) {
        worker = await fairness.startRole('worker');
        monitor = fairness.monitor(old, worker.at, worker.source);
      }
      started.push(now());
      measuring = true;
      const beginSample = samples.length;
      const sampling = observe().catch(() => false);
      const offset = parallel * wave;
      const results = await Promise.allSettled(agents.map((agent, i) =>
        exchange(agent, fixtures[offset + i], id => received.set(offset + i, id))));
      if (worker) evidence({ phase: 'live_launch', backlog: old.size, live: results.length,
        after_worker_exec_ms: started[wave]! - worker.at, after_worker_spawn_ms: started[wave]! - worker.launched });
      measuring = false;
      await gate('stop');
      attempts.push(...results);
      assert.notEqual(await sampling, false, 'resource sampling failed');
      waits(`wave_${wave + 1}`, samples.slice(beginSample));
      if (results.some(r => r.status === 'rejected')) break;
    }
    const containers = snapshot();
    const report = await fetch(`${mock}/evidence`, { signal: AbortSignal.timeout(5000) });
    const upstream = await report.json() as Row;
    const { traffic, completedChat, spanMs, gates } = JSON.parse(report.headers.get('x-image-traffic') ?? 'null');
    const chatPosts = traffic['POST /chat/completions'] ?? 0;
    const ok = attempts.flatMap(a => a.status === 'fulfilled' ? [a.value] : []);
    const elapsed = Math.max(0, ...ok.map(a => a.end - start));
    evidence({ phase: 'gated_synthetic_delivery', target: width, warm_responses: ok.length,
      prepare_ms: prepared - began, warmup_ms: start - prepared, elapsed_ms: elapsed,
      upstream_peak: upstream.peak_streams, scenario_total: upstream.accepted_total,
      traffic, gates, chat_posts: chatPosts, chat_completed: completedChat,
      pg_baseline: idle, pg_samples: samples.length, pg_peak: Math.max(...samples.map(s => s.total)),
      pg_active_peak: Math.max(...samples.map(s => s.active)), containers });
    const failure = attempts.find(a => a.status === 'rejected');
    if (failure) throw failure.reason;
    if (split) {
      assert(worker && await worker.ready);
      assert.deepEqual(gates, Array.from({ length: waves }, () =>
        ({ required: parallel, admitted: parallel, released: true, failure: null })));
    }
    assert.equal(upstream.peak_streams, parallel);
    assert.equal(chatPosts, width);
    assert.equal(completedChat, width);
    assert.equal(upstream.completed, upstream.accepted_total);
    const observed = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n').map(l => JSON.parse(l).marker_sha256);
    const expected = fixtures.map(f => sha256(`synthetic image e2e ${f.nonce}`));
    assert.equal(new Set(expected).size, width);
    assert.deepEqual(observed.sort(), expected.sort());
    const ids = ok.map(r => r.id);
    assert.equal(new Set(ids).size, width);
    const launch = (i: number) => started[Math.floor(i / parallel)]!;
    const launchById = new Map(ids.map((id,i) => [id, launch(i)]));
    const sql = waveSql(ids);
    const complete = ok.map(({ id, body, end }, i) => {
      verifyStream(body);
      evidence({ phase: 'wave_stream', lane: i, stream_ms: end - launch(i), bytes: body.length });
      return { requestId: id, keyId: fixtures[i]!.issued.key_id as string };
    });
    evidence({ phase: 'wave_throughput', synthetic_rps: width * 1000 / elapsed,
      mock_arrival_span_ms: spanMs,
      bytes_per_second: ok.reduce((sum, r) => sum + r.body.length, 0) * 1000 / elapsed });

    // Poll only these identities. ACK has no timestamp: report the observation
    // upper bound for the final acknowledged head, not an invented commit time.
    const seen = new Map<string, { revision: string; ms: number }>();
    const probe = split ? fairness.progressSql(ids) : `SELECT json_build_object('id',h.request_id,'revision',h.head_revision::text)
      FROM request_history_identities h JOIN terminal_projection_outbox t ON t.request_id=h.request_id
      JOIN conversation_projection_outbox c ON c.request_id=h.request_id
      JOIN proxy_operational_terminals o ON o.request_id=h.request_id
      WHERE h.source='native' AND h.request_id IN ('${ids.join("','")}')
        AND h.head_revision=h.acknowledged_revision AND h.acknowledged_hash ~ '^[0-9a-fA-F]{64}$'
        AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND o.finished_event_pending=0;`;
    const background: Row[] = [];
    const deadline = (worker?.at ?? now()) + 180_000;
    for (let attempt = 0; split ? now() < deadline : attempt < 90; attempt++) {
      const [load] = await pg.query(connections);
      assert(load);
      background.push(load);
      snapshot();
      const progress = await pg.query(probe);
      const rows = monitor ? monitor.tick(progress) : progress;
      for (const row of rows) if (seen.get(row.id)?.revision !== row.revision)
        seen.set(row.id, { revision: row.revision, ms: now() - start });
      if (rows.length === width) break;
      await delay(worker && now() - worker.at < 15_000 ? 500 : 2000);
    }
    const current = monitor ? monitor.tick(await pg.query(probe), 'end_of_drain').length : seen.size;
    waits('drain', background);
    evidence({ phase: 'wave_convergence', observed: current, samples: background.length,
      ...(monitor ? { observed_projection_overlap: monitor.observedOverlap, remaining: width - current } : {}),
      pg_peak: Math.max(...background.map(s => s.total)), pg_active_peak: Math.max(...background.map(s => s.active)),
      cumulative_containers: snapshot() });
    const rows = await pg.query(sql);
    sqlRead = true;
    let final: Row[];
    try {
      assertWave(ids, complete, rows);
      const progress = await pg.query(probe);
      final = monitor ? monitor.tick(progress, 'projected') : progress;
      assert.equal(final.length, width);
      assert.deepEqual(new Set(final.map(r => r.id)), new Set(ids));
    } catch (error) {
      if (split || (rows.length === width && rows.every(r => r.finished === true && r.body === true)))
        await diagnose('projection_check_failed');
      throw error;
    }
    let interleaved = false;
    if (worker && monitor) {
      fairness.sameSettlement(old, rows);
      interleaved = fairness.fairness(old, rows);
      for (const cohort of ['old', 'live']) {
        const batch = rows.filter(r => old.has(r.request_id) === (cohort === 'old'));
        const times = (field: string) => distribution(batch.map(r => r[field]));
        const observed = now();
        evidence({ phase: 'worker_cohort', cohort, requests: batch.length,
          delivery_ms: distribution(ok.filter(r => old.has(r.id) === (cohort === 'old'))
            .map(r => r.end - launchById.get(r.id)!)),
          operational_ms: times('operational_ms'), settled_ms: times('settled_ms'),
          account_ms: times('account_ms'), terminal_ms: times('terminal_ms'), body_ms: times('body_ms'),
          // Pair timestamps within each request before computing percentiles.
          settled_to_account_ms: distribution(batch.map(r => r.account_ms - r.settled_ms)),
          account_to_terminal_ms: distribution(batch.map(r => r.terminal_ms - r.account_ms)),
          terminal_to_body_ms: distribution(batch.map(r => r.body_ms - r.terminal_ms)),
          finished_observed_since_launch_ms: distribution(batch.map(r =>
            monitor!.finished.get(r.request_id)! - launchById.get(r.request_id)!)),
          complete_with_ack_observed_since_worker_ms: distribution(batch.map(r => {
            const first = seen.get(r.request_id);
            return (first?.revision === r.head ? start + first!.ms : observed) - worker!.at;
          })) });
      }
    }
    for (const [wave, at] of started.entries()) {
      const group = rows.filter(r => launchById.get(r.request_id) === at);
      assert.equal(group.length, parallel);
      evidence({phase:'stages_by_wave', wave: wave + 1, offset_ms: at - start,
        delivery_ms:distribution(ok.slice(wave * parallel, (wave + 1) * parallel).map(r=>r.end - at)),
        settled_ms:distribution(group.map(r=>r.settled_ms)),
        account_ms:distribution(group.map(r=>r.account_ms)),
        terminal_ms:distribution(group.map(r=>r.terminal_ms)),
        body_ms:distribution(group.map(r=>r.body_ms))});
    }
    evidence({ phase: 'wave_stages', full_sql: width,
      delivery_ms: distribution(ok.map((r,i) => r.end - launch(i))),
      operational_ms: distribution(rows.map(r => r.operational_ms)),
      settled_ms: distribution(rows.map(r => r.settled_ms)),
      account_ms: distribution(rows.map(r => r.account_ms)),
      terminal_ms: distribution(rows.map(r => r.terminal_ms)),
      body_ms: distribution(rows.map(r => r.body_ms)),
      history_ack_observed_ms: distribution(final.map(r => {
        const first = seen.get(r.id);
        return (first?.revision === r.revision ? start + first.ms : now()) - launchById.get(r.id)!;
      })) });
    if (profile) await hotspots(pg, 'converged');
    const audited = now();
    // Fixed sample, two lanes at a time. Never let one failure hide the rest.
    async function sample<T>(read: (lane: number) => Promise<T>, count = width) {
      const results: PromiseSettledResult<T>[] = [];
      for (let i = 0; i < count; i += 16)
        results.push(...await Promise.allSettled([i, i + 8].map(read)));
      return results;
    }
    async function diagnose(checkpoint: string, items = ok) {
      const samples = await sample(j => diagnosePublished(fixtures[j]!, items[j]!.id, items[j]!.body), items.length);
      for (const [index, result] of samples.entries())
        evidence({ phase: 'wave_detail', checkpoint, lane: index * 8,
          ...(result.status === 'fulfilled' ? result.value : { failed: true }) });
      evidence({ phase: 'wave_semantic', checkpoint, sampled: samples.length,
        exact: samples.filter(r => r.status === 'fulfilled' && r.value.exact).length });
    }
    await diagnose('projected');

    // One shared cleanup budget, not eight independent 90-poll HTTP loops.
    // Clearing leases alone cannot replace dual receipts and exact content.
    const cleanup = `SELECT json_build_object(
        'total',count(*),'leased',count(*) FILTER (WHERE c.lease_owner IS NOT NULL OR c.terminal_lease_owner IS NOT NULL),
        'coverage',count(*) FILTER (WHERE c.lease_owner='semantic-coverage-v2'),
        'retiring',count(*) FILTER (WHERE c.lease_owner='semantic-raw-retire-v1'),
        'protected',count(*) FILTER (WHERE EXISTS (
          SELECT 1 FROM archive_staging_attempts a WHERE a.owner_kind='proxy_request'
          AND a.owner_id=c.request_id AND a.historical_retirement IS NOT NULL
          AND a.historical_retirement NOT LIKE 'verified:%')))
      FROM conversation_projection_outbox c WHERE c.request_id IN ('${ids.join("','")}')
      AND c.projected_at IS NOT NULL AND c.statistics_outcome='session_body';`;
    let cleared = false;
    for (let attempt = 0; attempt < 90 && now() - audited < 180_000; attempt++) {
      const [state] = await pg.query(cleanup);
      assert(state);
      cleared = state.total === width && state.leased === 0 && state.protected === 0;
      if (cleared || attempt % 10 === 0 || attempt === 89)
        evidence({ phase: 'wave_cleanup', attempt, elapsed_ms: now() - audited, ...state });
      if (cleared) break;
      await delay(Math.min(2000, Math.max(0, 180_000 - (now() - audited))));
    }
    if (!cleared) await diagnose('cleanup_timeout');
    if (cleared && split) {
      const before = await pg.query(sql);
      assertWave(ids, complete, before, 'before_strict_samples');
      fairness.verifyFinal(before, old, 'before_strict_samples');
      await fairness.history(pg, before, 'before_strict_samples');
    }
    const strict = cleared ? await sample(j => verifyImageReadback(fixtures[j]!,
      { verifyPublished: true, waveSnapshot: true }, ok[j]!.id, ok[j]!.body)) : [];
    if (strict.some(r => r.status === 'rejected')) await diagnose('strict_failed');
    // Logical retirement releases coverage before the reaper has observed a
    // stable empty prefix. Do not count a verified hold as a cleaned object.
    if (cleared) {
      const physical = `SELECT json_build_object(
        'writing',count(*) FILTER (WHERE state='writing'),
        'pending',count(*) FILTER (WHERE state='cleanup_pending'),
        'cleaned',count(*) FILTER (WHERE state='cleaned'))
        FROM archive_staging_attempts
        WHERE owner_kind='proxy_request' AND owner_id IN ('${ids.join("','")}');`;
      for (let attempt = 0; attempt < 90 && now() - audited < 180_000; attempt++) {
        const [state] = await pg.query(physical);
        assert(state);
        const done = state.writing === 0 && state.pending === 0;
        if (done || attempt % 10 === 0)
          evidence({ phase: 'wave_staging', elapsed_ms: now() - audited, ...state });
        if (done) break;
        await delay(Math.min(2000, Math.max(0, 180_000 - (now() - audited))));
      }
    }
    const recheck = await pg.query(sql);
    evidence({ phase: 'wave_audit', cleared, content_samples: strict.length,
      strict_passed: strict.filter(r => r.status === 'fulfilled').length, content_and_recheck_ms: now() - audited });
    if (profile) await hotspots(pg, 'rechecked');
    assertWave(ids, complete, recheck, 'burst_recheck');
    if (monitor) {
      assert.equal(monitor.tick(await pg.query(probe), 'after_strict_samples').length, width);
      fairness.verifyFinal(recheck, old, 'after_strict_samples');
      fairness.sameSettlement(new Map(rows.map(r => [r.request_id, r])), recheck);
      await fairness.history(pg, recheck, 'after_strict_samples');
    }
    assert(cleared && recheck.every(r => r.protected === 0 && r.leases_clear === true), 'cleanup incomplete');
    assert(recheck.every(r => r.pending_cleanup === 0), 'staging cleanup incomplete');
    assert(strict.length === 8 * waves && strict.every(r => r.status === 'fulfilled'), 'sample proof incomplete');
    if (split) {
      evidence({ phase: 'worker_fairness', revision_sha: process.env.INPUT_SHA,
        old: old.size, live: width - old.size, drained: recheck.length, strict_samples: strict.length,
        observed_projection_overlap: monitor?.observedOverlap, interleaved, accepted: interleaved });
      assert(interleaved, 'the two groups did not overlap in terminal and body completion');
    }
  } catch (error) {
    // Even a non-200 or truncated stream can already own a durable receipt.
    // Read each known ID exactly once, keeping its original lane/key mapping.
    if (!sqlRead) {
      const ids = [...new Set(received.values())];
      evidence({ phase: 'wave_failure_scope', valid_headers: received.size, distinct_ids: ids.length,
        missing_or_invalid: width - received.size });
      if (ids.length) {
        const diagnostic = observer();
        try {
          const rows = await diagnostic.query(waveSql(ids));
          const present = new Set(rows.map(row => row.request_id));
          evidence({ phase: 'wave_missing_rows', count: ids.filter(id => !present.has(id)).length });
          assertWave(ids, [...received].map(([i, requestId]) => ({
            requestId, keyId: fixtures[i]!.issued.key_id as string,
          })), rows, 'burst_failure_readback');
        } catch (readError) {
          throw new AggregateError([error, readError], 'wave and SQL readback failed');
        } finally { diagnostic.close(); }
      }
    }
    throw error;
  } finally {
    worker?.source?.close();
    for (const agent of agents) agent.destroy();
    pg.close();
    await gate('stop');
  }
}
