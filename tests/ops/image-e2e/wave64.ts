/** Manual synthetic comparison only. No model traffic, retries or new service limits. */
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { Agent, request } from 'node:http';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { evidence, prepareImageFixture, sha256, verifyImageReadback, verifyStream } from './image-contract.ts';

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

export async function run64(waveSql: (ids: string[]) => string,
  assertWave: (ids: string[], complete: { requestId: string; keyId: string }[], rows: Row[], phase?: string) => void) {
  const began = now();
  const fixtures: Fixture[] = [];
  for (let i = 0; i < width; i += 4)
    fixtures.push(...await Promise.all(Array.from({ length: 4 }, () => prepareImageFixture())));
  assert.equal(new Set(fixtures.map(f => f.issued.key_id)).size, width);
  const prepared = now();
  const agents = fixtures.map(() => new Agent({ keepAlive: true, maxSockets: 1 }));
  const pg = observer();
  const received = new Map<number, string>();
  let sqlRead = false;
  const connections = `SELECT json_build_object('total',count(*),'active',count(*) FILTER (WHERE state='active'))
    FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend' AND pid<>pg_backend_pid();`;
  const gate = async (action: string) => {
    const res = await fetch(`${mock}/healthz`, { headers: { 'x-image-wave': action }, signal: AbortSignal.timeout(5000) });
    assert.equal(await res.text(), 'ok');
  };
  try {
    await Promise.all(agents.map(agent => exchange(agent)));
    if (profile) resetProfile();
    const [idle] = await pg.query(connections);
    const snapshot = resources();
    await gate('arm');
    const start = now();
    const samples: Row[] = [];
    let measuring = true;
    const observe = async () => {
      do {
        const [row] = await pg.query(connections);
        assert(row);
        samples.push(row);
        snapshot();
        if (measuring) await delay(100);
      } while (measuring);
    };
    const sampling = observe().catch(() => false);
    const attempts = await Promise.allSettled(agents.map((agent, i) =>
      exchange(agent, fixtures[i], id => received.set(i, id))));
    measuring = false;
    const containers = snapshot();
    assert.notEqual(await sampling, false, 'resource sampling failed');
    await gate('stop');
    const report = await fetch(`${mock}/evidence`, { signal: AbortSignal.timeout(5000) });
    const upstream = await report.json() as Row;
    const { traffic, completedChat, spanMs } = JSON.parse(report.headers.get('x-image-traffic') ?? 'null');
    const chatPosts = traffic['POST /chat/completions'] ?? 0;
    const ok = attempts.flatMap(a => a.status === 'fulfilled' ? [a.value] : []);
    const elapsed = Math.max(0, ...ok.map(a => a.end - start));
    evidence({ phase: 'gated_synthetic_delivery', target: width, warm_responses: ok.length,
      prepare_ms: prepared - began, warmup_ms: start - prepared, elapsed_ms: elapsed,
      upstream_peak: upstream.peak_streams, scenario_total: upstream.accepted_total,
      traffic, chat_posts: chatPosts, chat_completed: completedChat,
      pg_baseline: idle, pg_samples: samples.length, pg_peak: Math.max(...samples.map(s => s.total)),
      pg_active_peak: Math.max(...samples.map(s => s.active)), containers });
    const failure = attempts.find(a => a.status === 'rejected');
    if (failure) throw failure.reason;
    assert.equal(upstream.peak_streams, width);
    assert.equal(chatPosts, width);
    assert.equal(completedChat, width);
    assert.equal(upstream.completed, upstream.accepted_total);
    const observed = readFileSync('/tmp/mtc-image-e2e-mock.jsonl', 'utf8').trim().split('\n').map(l => JSON.parse(l).marker_sha256);
    const expected = fixtures.map(f => sha256(`synthetic image e2e ${f.nonce}`));
    assert.equal(new Set(expected).size, width);
    assert.deepEqual(observed.sort(), expected.sort());
    const ids = ok.map(r => r.id);
    assert.equal(new Set(ids).size, width);
    const sql = waveSql(ids);
    const complete = ok.map(({ id, body, end }, i) => {
      verifyStream(body);
      evidence({ phase: 'wave_stream', request_id: id, stream_ms: end - start, bytes: body.length, sha256: sha256(body) });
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
        AND h.head_revision=h.acknowledged_revision AND t.projected_at IS NOT NULL
        AND c.projected_at IS NOT NULL AND o.finished_event_pending=0;`;
    const background: Row[] = [];
    for (let attempt = 0; attempt < 90; attempt++) {
      const [load] = await pg.query(connections);
      assert(load);
      background.push(load);
      snapshot();
      const rows = await pg.query(probe);
      for (const row of rows) if (seen.get(row.id)?.revision !== row.revision)
        seen.set(row.id, { revision: row.revision, ms: now() - start });
      if (rows.length === width) break;
      await delay(2000);
    }
    evidence({ phase: 'wave_convergence', observed: seen.size, samples: background.length,
      pg_peak: Math.max(...background.map(s => s.total)), pg_active_peak: Math.max(...background.map(s => s.active)),
      cumulative_containers: snapshot() });
    const rows = await pg.query(sql);
    sqlRead = true;
    assertWave(ids, complete, rows);
    const final = await pg.query(probe);
    assert.equal(final.length, width);
    evidence({ phase: 'wave_stages', full_sql: width,
      delivery_ms: distribution(ok.map(r => r.end - start)),
      operational_ms: distribution(rows.map(r => r.operational_ms)),
      settled_ms: distribution(rows.map(r => r.settled_ms)),
      account_ms: distribution(rows.map(r => r.account_ms)),
      terminal_ms: distribution(rows.map(r => r.terminal_ms)),
      body_ms: distribution(rows.map(r => r.body_ms)),
      history_ack_observed_ms: distribution(final.map(r => {
        const first = seen.get(r.id);
        return first?.revision === r.revision ? first.ms : now() - start;
      })) });
    if (profile) await hotspots(pg, 'converged');
    const audited = now();
    // Fixed, evenly spaced sample chosen by launch index, never by speed.
    for (let i = 0; i < width; i += 16)
      await Promise.all([i, i + 8].map(j => verifyImageReadback(fixtures[j]!, { verifyPublished: true }, ok[j]!.id, ok[j]!.body)));
    assertWave(ids, complete, await pg.query(sql), 'burst_recheck');
    evidence({ phase: 'wave_audit', content_samples: 8, content_and_recheck_ms: now() - audited });
    if (profile) await hotspots(pg, 'rechecked');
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
          evidence({ phase: 'wave_missing_rows', ids: ids.filter(id => !present.has(id)) });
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
    for (const agent of agents) agent.destroy();
    pg.close();
    await gate('stop');
  }
}
