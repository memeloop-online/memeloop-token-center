/** Manual synthetic comparison only. No model traffic, retries or new service limits. */
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { Agent, request } from 'node:http';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { databasePressure } from './database-pressure.ts';
import { diagnosePublished, evidence, prepareImageFixture, sha256, verifyImageReadback, verifyStream } from './image-contract.ts';
import { prepareLiveCredentials } from './live-credentials.ts';
import { startLiveReads, verifyWriterUsage } from './live-reads.ts';

type Fixture = Awaited<ReturnType<typeof prepareImageFixture>>;
type Row = Record<string, any>;
const width = 64;
const now = () => performance.now();
const mock = 'http://127.0.0.1:18082';
const profile = process.env.IMAGE_PGSS === 'true';

function distribution(values: number[]) {
  assert.equal(values.length, width);
  assert(values.every(v => Number.isFinite(v) && v >= 0));
  values.sort((a, b) => a - b);
  return { p50: values[31], p95: values[60], max: values[63] };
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

// Readers need real published history before writers are released. These POSTs
// are checked in the mock ledger but never counted as measured throughput.
async function prepareReader() {
  const fixture = await prepareImageFixture();
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  try {
    await exchange(agent);
    const { id, body } = await exchange(agent, fixture);
    verifyStream(body);
    await verifyImageReadback(fixture, { linkedSession: true, verifyPublished: true }, id, body);
    return { nonce: fixture.nonce, key: fixture.key, keyId: fixture.issued.key_id as string, requestId: id };
  } finally { agent.destroy(); }
}

export async function run64(waveSql: (ids: string[]) => string,
  assertWave: (ids: string[], complete: { requestId: string; keyId: string }[], rows: Row[], phase?: string) => void) {
  const readers = process.env.IMAGE_LIVE_READS === 'true'
    ? await Promise.all(Array.from({ length: 4 }, prepareReader)) : [];
  const credentials = readers.length ? await prepareLiveCredentials() : undefined;
  const began = now();
  const fixtures: Fixture[] = [];
  for (let i = 0; i < width; i += 4)
    fixtures.push(...await Promise.all(Array.from({ length: 4 }, () => prepareImageFixture())));
  assert.equal(new Set([...fixtures.map(f => f.issued.key_id), ...readers.map(u => u.keyId)]).size,
    width + readers.length);
  const prepared = now();
  const agents = fixtures.map(() => new Agent({ keepAlive: true, maxSockets: 1 }));
  const pg = observer();
  const received = new Map<number, string>();
  let sqlRead = false;
  const pressure = databasePressure(pg.query);
  let reads: ReturnType<typeof startLiveReads> | undefined;
  const gate = async (action: string) => {
    const res = await fetch(`${mock}/healthz`, { headers: { 'x-image-wave': action }, signal: AbortSignal.timeout(5000) });
    assert.equal(await res.text(), 'ok');
  };
  try {
    if (readers.length) {
      reads = startLiveReads({ users: readers });
      await reads.ready;
    }
    await Promise.all(agents.map(agent => exchange(agent)));
    if (profile) resetProfile();
    const idle = await pressure.sample();
    const snapshot = resources();
    await gate('arm');
    const start = now();
    const live = reads;
    if (live) live.begin(() => credentials?.submit('first_stats', live.overlap));
    const samples: Row[] = [];
    let measuring = true;
    const observe = async () => {
      do {
        const row = await pressure.sample();
        assert(row);
        samples.push(row);
        snapshot();
        if (measuring) await delay(100);
      } while (measuring);
    };
    const sampling = observe().catch(() => false);
    const attempts = await Promise.allSettled(agents.map((agent, i) =>
      exchange(agent, fixtures[i], id => received.set(i, id))));
    const delivered = reads?.count() ?? 0;
    measuring = false;
    const containers = snapshot();
    assert.notEqual(await sampling, false, 'resource sampling failed');
    await pressure.checkpoint('delivery');
    await gate('stop');
    const report = await fetch(`${mock}/evidence`, { signal: AbortSignal.timeout(5000) });
    const upstream = await report.json() as Row;
    const { traffic, completedChat: allCompleted, spanMs } = JSON.parse(report.headers.get('x-image-traffic') ?? 'null');
    const chatPosts = (traffic['POST /chat/completions'] ?? 0) - readers.length;
    const completedChat = allCompleted - readers.length;
    const ok = attempts.flatMap(a => a.status === 'fulfilled' ? [a.value] : []);
    const elapsed = Math.max(0, ...ok.map(a => a.end - start));
    evidence({ phase: 'gated_synthetic_delivery', target: width, warm_responses: ok.length,
      prepare_ms: prepared - began, warmup_ms: start - prepared, elapsed_ms: elapsed,
      upstream_peak: upstream.peak_streams, scenario_total: upstream.accepted_total,
      traffic, preload_chats: readers.length, chat_posts: chatPosts, chat_completed: completedChat,
      pg_baseline: idle, pg_samples: samples.length, pg_peak: Math.max(...samples.map(s => s.total)),
      pg_active_peak: Math.max(...samples.map(s => s.active)), containers });
    const failure = attempts.find(a => a.status === 'rejected');
    if (failure) throw failure.reason;
    assert.equal(upstream.peak_streams, width);
    assert.equal(chatPosts, width);
    assert.equal(completedChat, width);
    assert.equal(upstream.completed, upstream.accepted_total);
    const observed = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n').map(l => JSON.parse(l).marker_sha256);
    const expected = [...fixtures, ...readers].map(f => sha256(`synthetic image e2e ${f.nonce}`));
    assert.equal(new Set(expected).size, width + readers.length);
    assert.deepEqual(observed.sort(), expected.sort());
    const ids = ok.map(r => r.id);
    assert.equal(new Set([...ids, ...readers.map(u => u.requestId)]).size, width + readers.length);
    const sql = waveSql(ids);
    const complete = ok.map(({ id, body, end }, i) => {
      verifyStream(body);
      evidence({ phase: 'wave_stream', lane: i, stream_ms: end - start, bytes: body.length });
      return { requestId: id, keyId: fixtures[i]!.issued.key_id as string };
    });
    evidence({ phase: 'wave_throughput', synthetic_rps: width * 1000 / elapsed,
      mock_arrival_span_ms: spanMs,
      bytes_per_second: ok.reduce((sum, r) => sum + r.body.length, 0) * 1000 / elapsed });

    // Poll only these identities. ACK has no timestamp: report the observation
    // upper bound for the final acknowledged head, not an invented commit time.
    const seen = new Map<string, { revision: string; ms: number }>();
    const probe = `SELECT json_build_object('id',h.request_id,'revision',h.head_revision::text)
      FROM request_history_identities h JOIN terminal_projection_outbox t ON t.request_id=h.request_id
      JOIN conversation_projection_outbox c ON c.request_id=h.request_id
      JOIN proxy_operational_terminals o ON o.request_id=h.request_id
      WHERE h.source='native' AND h.request_id IN ('${ids.join("','")}')
        AND h.head_revision=h.acknowledged_revision AND h.acknowledged_hash ~ '^[0-9a-fA-F]{64}$'
        AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND o.finished_event_pending=0;`;
    const background: Row[] = [];
    // A first commit can be isolated. Look for a moving front in both the
    // committed count and the transaction-start marks, not a stale backlog.
    let settled = 0, probes = 0, probeMs = 0;
    let submitted = false;
    const progress: { n: number; latest: number; at: number }[] = [];
    assert(ids.every(id => /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id)));
    // The dispatch claim is keyed by request_id; avoid revisiting request
    // partitions on each probe. Final acceptance still joins the original rows.
    const settlements = `SELECT json_build_object('n',count(*),'latest',max(u.settled_at))
      FROM pending_proxy_settlements p JOIN usage_reservations u
        ON u.id=p.reservation_id AND u.key_id=p.key_id AND u.account_id=p.account_id
      WHERE p.request_id IN ('${ids.join("','")}') AND p.state='applied'
        AND u.status='settled' AND u.settled_at IS NOT NULL;`;
    for (let attempt = 0; attempt < 90; attempt++) {
      const load = await pressure.sample();
      assert(load);
      background.push(load);
      snapshot();
      const rows = await pg.query(probe);
      for (const row of rows) if (seen.get(row.id)?.revision !== row.revision)
        seen.set(row.id, { revision: row.revision, ms: now() - start });
      const next = now() + 2000;
      while (credentials && live && !submitted && settled < width && probes < 32) {
        const windowMs = credentials.settlementWindowMs();
        if (!windowMs) {
          // Check local readiness within the shortest (60 ms) window. No SQL yet.
          if (rows.length === width || now() + 15 >= next) break;
          await delay(15);
          continue;
        }
        const beganProbe = now();
        const [sample] = await pg.query(settlements);
        probes++;
        probeMs += now() - beganProbe;
        assert(sample && Number.isInteger(sample.n) && sample.n >= settled && sample.n <= width);
        settled = sample.n;
        if (settled === width) break;
        if (settled > (progress.at(-1)?.n ?? 0)) {
          const latest = sample.latest;
          assert(Number.isSafeInteger(latest));
          const observed = now();
          // Require two more receipts within one short window after a
          // positive snapshot. Repeated reads of the same total don't count.
          const prior = progress.find(p => observed - p.at <= windowMs && settled - p.n >= 2
            && latest > p.latest && latest - p.latest <= windowMs);
          progress.push({ n: settled, latest, at: beganProbe });
          if (prior) {
            evidence({ phase: 'wave_credential_trigger', settled, pending: width - settled,
              advanced: settled - prior.n, observed_ms: observed - prior.at, mark_span_ms: latest - prior.latest,
              latest_age_ms: Date.now() - latest, window_ms: windowMs });
            submitted = true;
            credentials.submit('first_settlement', live.overlap);
            break;
          }
        }
        // Even before the first commit, leave room for a quarter-window
        // follow-up. Slow back down on a stall without resetting the budget.
        const last = progress.at(-1);
        const interval = last && now() - last.at < windowMs ? Math.ceil(windowMs / 4) : Math.ceil(2 * windowMs / 3);
        if (rows.length === width || probes === 32 || now() + interval >= next) break;
        await delay(interval);
      }
      if (rows.length === width) break;
      await delay(Math.max(0, next - now()));
    }
    if (credentials) evidence({ phase: 'wave_credential_probes', probes, probeMs, settled, submitted,
      advances: progress.length });
    const atProjection = reads?.count() ?? 0;
    const readResult = reads?.stop();
    void credentials?.stop();
    evidence({ phase: 'wave_convergence', observed: seen.size, samples: background.length,
      pg_peak: Math.max(...background.map(s => s.total)), pg_active_peak: Math.max(...background.map(s => s.active)),
      cumulative_containers: snapshot() });
    await pressure.checkpoint('convergence');
    const rows = await pg.query(sql);
    sqlRead = true;
    let final: Row[];
    try {
      assertWave(ids, complete, rows);
      final = await pg.query(probe);
      assert.equal(final.length, width);
    } catch (error) {
      if (rows.length === width && rows.every(r => r.finished === true && r.body === true))
        await diagnose('projection_check_failed');
      throw error;
    }
    evidence({ phase: 'wave_stages', full_sql: width,
      delivery_ms: distribution(ok.map(r => r.end - start)),
      operational_ms: distribution(rows.map(r => r.operational_ms)),
      settled_ms: distribution(rows.map(r => r.settled_ms)),
      account_ms: distribution(rows.map(r => r.account_ms)),
      terminal_ms: distribution(rows.map(r => r.terminal_ms)),
      body_ms: distribution(rows.map(r => r.body_ms)),
      history_ack_observed_ms: distribution(final.map(r => {
        const first = seen.get(r.id);
        return first && first.revision === r.revision ? first.ms : now() - start;
      })) });
    if (profile) await hotspots(pg, 'converged');
    const audited = now();
    // Fixed sample, two lanes at a time. Never let one failure hide the rest.
    async function sample<T>(read: (lane: number) => Promise<T>) {
      const results: PromiseSettledResult<T>[] = [];
      for (let i = 0; i < width; i += 16)
        results.push(...await Promise.allSettled([i, i + 8].map(read)));
      return results;
    }
    async function diagnose(checkpoint: string) {
      const samples = await sample(j => diagnosePublished(fixtures[j]!, ok[j]!.id, ok[j]!.body));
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
      await pressure.sample();
      const [state] = await pg.query(cleanup);
      assert(state);
      cleared = state.total === width && state.leased === 0 && state.protected === 0;
      if (cleared || attempt % 10 === 0 || attempt === 89)
        evidence({ phase: 'wave_cleanup', attempt, elapsed_ms: now() - audited, ...state });
      if (cleared) break;
      await delay(Math.min(2000, Math.max(0, 180_000 - (now() - audited))));
    }
    await pressure.checkpoint('cleanup');
    if (!cleared) await diagnose('cleanup_timeout');
    const strict = cleared ? await sample(j => verifyImageReadback(fixtures[j]!,
      { verifyPublished: true, waveSnapshot: true }, ok[j]!.id, ok[j]!.body)) : [];
    if (strict.some(r => r.status === 'rejected')) await diagnose('strict_failed');
    // Logical retirement releases coverage before the reaper has observed a
    // stable empty prefix. Do not count a verified hold as a cleaned object.
    if (cleared) {
      const physical = `SELECT json_build_object(
        'pending',count(*) FILTER (WHERE state IS DISTINCT FROM 'cleaned'),
        'cleaned',count(*) FILTER (WHERE state='cleaned'))
        FROM archive_staging_attempts
        WHERE owner_kind='proxy_request' AND owner_id IN ('${ids.join("','")}');`;
      for (let attempt = 0; attempt < 90 && now() - audited < 180_000; attempt++) {
        await pressure.sample();
        const [state] = await pg.query(physical);
        assert(state);
        const done = state.pending === 0;
        if (done || attempt % 10 === 0)
          evidence({ phase: 'wave_staging', elapsed_ms: now() - audited, ...state });
        if (done) break;
        await delay(Math.min(2000, Math.max(0, 180_000 - (now() - audited))));
      }
    }
    const recheck = await pg.query(sql);
    await pressure.checkpoint('audit');
    evidence({ phase: 'wave_audit', cleared, content_samples: strict.length,
      strict_passed: strict.filter(r => r.status === 'fulfilled').length, content_and_recheck_ms: now() - audited });
    if (profile) await hotspots(pg, 'rechecked');
    assertWave(ids, complete, recheck, 'burst_recheck');
    assert(cleared && recheck.every(r => r.protected === 0 && r.leases_clear === true), 'cleanup incomplete');
    assert(recheck.every(r => r.pending_cleanup === 0), 'staging cleanup incomplete');
    assert(strict.length === 8 && strict.every(r => r.status === 'fulfilled'), 'sample proof incomplete');
    if (readResult) {
      evidence({ phase: 'wave_live_reads', ...await readResult, during_delivery: delivered,
        during_background: atProjection - delivered });
      assert(delivered > 0 && atProjection > delivered, 'missing live reads during delivery or projection');
      const usage = await verifyWriterUsage(complete.map((identity, i) => ({
        ...identity, key: fixtures[i]!.key, nonce: fixtures[i]!.nonce,
      })));
      assert.equal(usage.verified, width);
      evidence({ phase: 'wave_writer_usage', ...usage });
      await credentials!.verify(rows.map(row => row.settled_at));
    }
  } catch (error) {
    pressure.failure();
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
    await Promise.all([credentials?.stop(), reads?.stop().catch(() => {})]);
    for (const agent of agents) agent.destroy();
    pg.close();
    await gate('stop');
  }
}
