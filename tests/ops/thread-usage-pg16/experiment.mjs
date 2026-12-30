// Dispatch-only successor to c2ab53c7db: one populated PG16 service, no
// application, cloud credential, published port or supplied database URL.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { appendFileSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
assert.equal(process.env.LAB_RUNNER, 'github-hosted');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/thread-locality-1230');
const container = process.env.PG_SERVICE_CONTAINER;
assert.match(container, /^[a-f0-9]{64}$/);
const run = (name, ...args) => execFileSync(name, args, { encoding: 'utf8', timeout: 45000 }).trim();
assert.equal(run('git', 'rev-parse', 'HEAD'), process.env.GITHUB_SHA);
assert.equal(run('git', 'rev-parse', 'HEAD:src'), 'd8a2b9dac47fc04d396c1e8239f62fc1bfff7761');
assert.equal(run('git', 'rev-parse', 'HEAD:migrations'), '5d8ccfed9988d2b02a21878f32c1ad28fd2d86ee');
assert.equal(run('docker', 'inspect', '--format', '{{.Config.Image}}', container), 'postgres:16-alpine');
assert.equal(run('docker', 'port', container), '');

const read = path => readFileSync(path, 'utf8');
const lab = file => read(`tests/ops/thread-usage-pg16/${file}`);
const uuid = c => `${c.repeat(8)}-${c.repeat(4)}-4${c.repeat(3)}-8${c.repeat(3)}-${c.repeat(12)}`;
const scope = {
  tenant: uuid('1'), foreign_tenant: uuid('2'), key_id: uuid('3'),
  sibling: uuid('4'), other_key: uuid('5'), thread: uuid('a'), peer: uuid('c'), absent: uuid('b'),
};
const header = `
SET jit=off;
SET track_io_timing=on;
SET lock_timeout='2s';
SET statement_timeout='5min';
SET max_parallel_workers_per_gather=0;
SET max_parallel_maintenance_workers=0;
SET maintenance_work_mem='256MB';
DO $$ BEGIN
  IF current_setting('server_version_num')::int / 10000 <> 16 OR current_database() <> 'synthetic_threads'
    THEN RAISE EXCEPTION 'Expected isolated PG16 service'; END IF;
END; $$;
SET search_path=thread_lab,pg_catalog;`;
const sql = input => execFileSync('docker', [
  'exec', '-i', container, 'psql', '-XAtq', '-w', '-h', '/var/run/postgresql',
  '-U', 'postgres', '-d', 'synthetic_threads', '-v', 'ON_ERROR_STOP=1',
  ...Object.entries(scope).flatMap(([name, value]) => ['-v', `${name}=${value}`]),
], { input: `${header}\n${input}`, encoding: 'utf8', maxBuffer: 4 * 1024 * 1024,
  timeout: 900000, stdio: ['pipe', 'pipe', 'inherit'] }).trim();

// Use the baseline's actual SQL fragments, bound parameter order and source list.
const binder = read('src/db/session_tasks.rs');
const expression = binder.match(/DatabaseBackend::PostgreSql => \{\s*"([^"]*mtc_session_identity_source[^"]*)"/)[1];
const origins = read('src/conversation.rs').match(/const THREAD_ID_SOURCES:[^=]+=\s*\[([^\]]+)\]/)[1];
const sources = [...origins.matchAll(/"([a-z:._-]+)"/g)].map(m => `'${m[1]}'`);
assert.equal(sources.length, 4);
assert.match(binder, /first_thread = if usage_only \{ 7 \}/);
const expand = text => text.replaceAll('__identity_source__', () => expression);
const fragment = name => read(`src/db/session_tasks/${name}.sql`);
const baseline = expand(fragment('thread_usage_scoped')
  .replace('__eligible_request__', () => fragment('eligible_request'))
  .replaceAll('__member_key__', () => '$2')
  .replace('__usage_totals__', () => fragment('usage_totals'))
  .replaceAll('__threads__', () => '$7'));
assert.doesNotMatch(baseline, /__[a-z_]+__/);
// A is #1848 (a9ff541a94), previously arm B. Keep all seven binds.
const membership = 'i.cluster_id IN (SELECT cluster_id FROM authorized)';
assert.ok(baseline.includes(membership));
const setCheck = baseline.replace(membership, `(${membership}) IS TRUE`);
// B: sort only the authorized IDs before all three primary-key probes.
// No assumption that UUID ordering proves chronology or membership.
const members = `FROM hits i\n    WHERE (${membership}) IS TRUE`;
const ordered = setCheck.replace(members, `FROM (SELECT i.* ${members} ORDER BY i.request_id) i`);
assert.notEqual(ordered, setCheck);
// C: independent of B. Expose the exact open-fact predicate to the planner.
// No row and FALSE both take the eligible branch of the original CASE.
const scoped = setCheck
  .replace('SELECT t.projected_at IS NULL AND t.statistics_outcome IS NULL', 'SELECT TRUE')
  .replace('AND t.key_id = $2)', () => 'AND t.key_id = $2 AND t.projected_at IS NULL AND t.statistics_outcome IS NULL)');
assert.match(scoped, /SELECT TRUE\s+FROM terminal_projection_outbox/);
assert.match(scoped, /AND t\.projected_at IS NULL AND t\.statistics_outcome IS NULL\)/);
const indexes = [...lab('indexes.sql').matchAll(/^CREATE INDEX (thread_pending_\w+)\s+ON\b[^;]+;/gm)];
assert.deepEqual(indexes.map(([, name]) => name), ['thread_pending_settlement_idx', 'thread_pending_fact_idx']);

// As in the earlier PG16 lab, extract the participating tables only. Build
// secondary indexes after the synthetic load to avoid incremental index churn.
const initial = read('migrations/postgres/0001_initial.sql');
const common = name => read(`migrations/common/${name}.sql`);
const statement = (src, start) => src.match(new RegExp(`${start}[^;]+;`))[0];
const mapping = common('0025_conversation_key_clusters');
const rollups = common('0051_session_usage_rollups');
const facts = common('0024_request_stats_rollups');
const coverage = common('0122_portal_cache_coverage');
const idx = common('0147_session_task_relationships');
const tables = [
  ...['key_records', 'conversation_clusters', 'conversation_observations']
    .map(t => statement(initial, `CREATE TABLE IF NOT EXISTS ${t} `)),
  read('migrations/postgres/0009_structured_conversation_hints.sql'),
  common('0016_conversation_upstream_response_ids'),
  statement(mapping, 'CREATE TABLE IF NOT EXISTS conversation_key_clusters '),
  common('0055_semantic_execution_metadata'),
  statement(facts, 'CREATE TABLE request_stats_facts '),
  statement(rollups, 'ALTER TABLE request_stats_facts'),
  statement(common('0099_request_generation_units'), 'ALTER TABLE request_stats_facts'),
  statement(common('0105_openai_audio_metered_requests'), 'ALTER TABLE request_stats_facts'),
  common('0128_pending_proxy_settlements'),
  common('0118_terminal_projection_outbox').split('CREATE TABLE observability_prune_boundaries')[0],
  ...coverage.match(/^ALTER TABLE (?:request_stats_facts|terminal_projection_outbox) [^;]+;/gm),
  common('0133_proxy_operational_terminals'),
].join('\n');
const postCommit = read('src/db/migrations/post_commit_indexes.rs');
const afterLedger = [
  ['terminal_pending_completion_order_idx', 'terminal_projection_outbox', 'completed_at, request_id', '(projected_at IS NULL)'],
  ['terminal_pending_fact_order_idx', 'terminal_projection_outbox', 'completed_at, request_id', "((projected_at IS NULL) AND (statistics_outcome IS NULL) AND (usage_basis = 'provider_reported'::text) AND (error_code = ''::text))"],
  ['terminal_projection_session_idx', 'terminal_projection_outbox', 'session_id'],
  ['pending_unknown_recovery_idx', 'pending_proxy_settlements', 'request_id', "((state = 'pending'::text) AND (unknown_reason IS NOT NULL))"],
].map(([name, table, keys, predicate]) => {
  for (const field of [name, table, keys, predicate].filter(Boolean)) assert.ok(postCommit.includes(field), field);
  return `CREATE INDEX ${name} ON ${table} (${keys})${predicate ? ` WHERE ${predicate}` : ''};`;
});
const secondary = [
  ...read('migrations/postgres/0002_query_indexes.sql').match(/^CREATE INDEX IF NOT EXISTS conversation_(?:clusters|observations)_[^;]+;/gm),
  statement(mapping, 'CREATE INDEX IF NOT EXISTS conversation_key_clusters_page_idx'),
  statement(mapping, 'CREATE INDEX IF NOT EXISTS conversation_observations_key_cluster_page_idx'),
  statement(common('0073_control_list_covering_indexes'), 'CREATE INDEX IF NOT EXISTS conversation_observations_request_list_cover_idx'),
  common('0082_conversation_candidate_indexes'),
  statement(common('0141_usage_analysis_compaction_probe_index'), 'CREATE INDEX IF NOT EXISTS conversation_observations_compacted_probe_idx'),
  ...facts.match(/^CREATE INDEX request_stats_facts_[^;]+;/gm),
  statement(rollups, 'CREATE INDEX request_stats_facts_session_currency_time_idx'),
  statement(common('0068_monitoring_snapshot_outcome_indexes'), 'CREATE INDEX IF NOT EXISTS request_stats_facts_monitoring_outcome_idx'),
  statement(idx, 'CREATE INDEX conversation_observations_explicit_session_idx'),
  statement(idx, 'CREATE INDEX request_stats_facts_session_idx'),
  ...afterLedger,
].join('\n');
const summary = text => {
  console.log(text);
  appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
};
summary('### Scoped PG16 thread — schema 178 fixture / #1848 membership guard\n');
console.log('Loading synthetic tables; no external database.');
sql(`CREATE SCHEMA thread_lab;
SET search_path=thread_lab,pg_catalog;
${tables}
ALTER TABLE conversation_observations SET (autovacuum_enabled=false);
ALTER TABLE terminal_projection_outbox SET (autovacuum_enabled=false);
ALTER TABLE pending_proxy_settlements SET (autovacuum_enabled=false);
${lab('fixture.sql')}`);
console.log('Building baseline indexes and refreshing planner statistics.');
sql(`${secondary}
VACUUM (ANALYZE) key_records, conversation_clusters, conversation_key_clusters,
  conversation_observations, pending_proxy_settlements, terminal_projection_outbox,
  proxy_operational_terminals;
ANALYZE request_stats_facts;
CHECKPOINT;`);
const counts = sql(`SELECT
 (SELECT count(*) FROM conversation_observations),
 (SELECT count(*) FROM request_stats_facts),
 (SELECT count(*) FROM pending_proxy_settlements),
 (SELECT count(*) FROM terminal_projection_outbox),
 (SELECT count(*) FROM pending_proxy_settlements WHERE state='pending' AND unknown_reason IS NOT NULL),
 (SELECT count(*) FROM terminal_projection_outbox WHERE projected_at IS NULL);`);
assert.equal(counts, '900000|2700000|1670000|1870000|240000|480000');
summary(`Observations / facts / settlements / projections / unknown / unprojected: \`${counts}\`.`);
summary(`\nHeap / all-visible pages:\n\n\`\`\`\n${sql(`
 SELECT relname,relpages,relallvisible FROM pg_class
 WHERE relnamespace='thread_lab'::regnamespace AND relkind='r' ORDER BY relname;`)}\n\`\`\`\n`);

// Only 9..31072 have an exact, eligible fact. Counter totals are independent
// of both the SQL templates and the data generator.
const n = 31072n - 8n;
const prompt = n * 150000n + (9n + 31072n) * n / 2n;
const expected = [scope.thread, scope.key_id, 14004, 31073, 1700000031072, n, 1,
  prompt, n * 9001n, n * 45000n, n * 9000n].join('|');
const controls = [
  ['foreign_tenant', 'key_id', 'thread', ''],
  ['tenant', 'other_key', 'thread', ''],
  ['tenant', 'key_id', 'absent', ''],
  ['tenant', 'sibling', 'thread', [scope.thread, scope.sibling, 1, 1, 1700000031074, 1, 0,
    181074, 9001, 45000, 9000].join('|')],
  ['tenant', 'key_id', 'peer', [scope.peer, scope.key_id, 14004, 14004, '', 0, 0, 0, 0, 0, 0].join('|')],
];

// Only shared buffers are cold after the restart, not the hosted VM cache.
async function coldStart() {
  run('docker', 'restart', '--timeout', '30', container);
  assert.equal(run('docker', 'inspect', '--format', '{{.Id}}', container), container);
  for (let i = 0; i < 80; i++) {
    try {
      run('docker', 'exec', container, 'pg_isready', '-q', '-U', 'postgres',
        '-d', 'synthetic_threads', '-h', '/var/run/postgresql');
      return;
    } catch { await delay(250); }
  }
  throw new Error('Isolated PostgreSQL service did not return');
}
const flatten = node => [node, ...(node.Plans ?? []).flatMap(flatten)];
function shape(label, root) {
  console.log('SHAPE', label, JSON.stringify(flatten(root).map(n => ({
    node: n['Node Type'], join: n['Join Type'], name: n['Subplan Name'] ?? n['CTE Name'] ?? n['Relation Name'],
    alias: n.Alias, est: n['Plan Rows'], rows: n['Actual Rows'], loops: n['Actual Loops'],
    match: n['Join Filter'] ?? n['Hash Cond'] ?? (n['CTE Name'] && n.Filter),
    removed: n['Rows Removed by Join Filter'],
  }))));
}
const attempts = [];
const arms = [
  ['A', setCheck],
  ['B', ordered],
  ['C', scoped],
];

// Retain an over-budget measurement and continue to the next arm. Never
// convert a timeout to an empty authorized response or cover up a SQL error.
function batch(prepare, queries) {
  const delimiter = '\n\\echo __state__ :SQLSTATE\n';
  const text = sql(`${prepare}
SET default_transaction_read_only=on;
SET statement_timeout='4500ms';
\\set ON_ERROR_STOP off
${queries.map(q => q + delimiter).join('')}
\\set ON_ERROR_STOP on
SELECT custom_plans,generic_plans FROM pg_prepared_statements WHERE name='usage_lab';`);
  const fields = text.split(/^__state__ (\w{5})\r?$/m).map(s => s.trim());
  const counters = fields.pop().split('|').map(Number);
  assert.equal(fields.length, queries.length * 2);
  const results = queries.map((_, i) => {
    const code = fields[2 * i + 1];
    if (code === '57014') return null;
    assert.equal(code, '00000');
    return fields[i * 2];
  });
  return { results, counters };
}

function measure(label, raw) {
  const [report] = JSON.parse(raw);
  const root = report.Plan;
  assert.equal(root['Actual Rows'], 1);
  shape(label, root);
  const nodes = flatten(root);
  const scans = nodes.filter(n => n['Relation Name'] || n['Index Name']).map(n => ({
    table: n['Relation Name'], index: n['Index Name'], kind: n['Node Type'],
    est: n['Plan Rows'], rows: n['Actual Rows'], loops: n['Actual Loops'],
    heap: n['Heap Fetches'], filter: n['Rows Removed by Filter'],
    hit: n['Shared Hit Blocks'], read: n['Shared Read Blocks'],
  }));
  console.log('ACCESS', label, JSON.stringify(scans));
  const obs = scans.find(s => s.table === 'conversation_observations');
  assert.ok(obs);
  return {
    label, ms: report['Execution Time'], planning: report['Planning Time'],
    hit: root['Shared Hit Blocks'], read: root['Shared Read Blocks'],
    temp: root['Temp Written Blocks'], io: root['I/O Read Time'],
    obs: `${obs.kind} ${obs.index ?? ''}`, heap: obs.heap ?? 'n/a',
    used: scans.filter(s => s.index?.startsWith('thread_') && s.loops > 0).map(s => s.index),
  };
}

const missingChecks = [];
for (const [arm, query] of arms) {
  if (arm === 'C') {
    for (const [ddl] of indexes) sql(ddl);
  }
  const literals = sources;
  const execute = (tenant, key, id) => {
    const args = [`:'${tenant}'`, `:'${key}'`, ...literals, `:'${id}'`];
    return `EXECUTE usage_lab(${args.join(',')});`;
  };
  const target = execute('tenant', 'key_id', 'thread');
  const types = Array(3 + literals.length).fill('text').join(',');
  for (const mode of ['custom', 'generic']) {
    const prepare = `SET plan_cache_mode=force_${mode}_plan;\nPREPARE usage_lab(${types}) AS ${query};`;
    await coldStart();
    const explain = `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) ${target}`;
    const { results, counters } = batch(prepare, [explain, target, explain, target]);
    const [custom, generic] = counters;
    assert.ok(mode === 'custom' ? custom > 0 && generic === 0 : generic > 0 && custom === 0);
    // Preserve the planned shape even if EXPLAIN ANALYZE could not finish.
    const [estimate] = JSON.parse(sql(`${prepare}
SET default_transaction_read_only=on;
SET statement_timeout='4500ms';
EXPLAIN (FORMAT JSON) ${target}`));
    shape(`${arm}/${mode}/planned`, estimate.Plan);
    for (const [i, cache] of ['first', 'repeat'].entries()) {
      const label = `${arm}/${mode}/${cache}`;
      const plan = results[i * 2];
      const actual = results[i * 2 + 1];
      if (actual !== null) assert.equal(actual, expected, label);
      const row = plan === null ? { label } : measure(label, plan);
      row.verified = actual !== null;
      if (actual === null || plan === null) missingChecks.push(label);
      attempts.push(row);
      console.log('MEASURE', JSON.stringify(row));
    }
    const checks = batch(prepare, controls.map(([tenant, key, id]) => execute(tenant, key, id)));
    checks.results.forEach((value, i) => {
      const label = `${arm}/${mode}/control-${i}`;
      if (value === null) missingChecks.push(label);
      else assert.equal(value, controls[i][3], label);
    });
    console.log('CONTROL', arm, mode, checks.results.map(s => s === null ? 'timeout' : 'ok'));
  }
}
assert.equal(attempts.length, 12);
summary(`
A: #1848; B: A with authorized IDs in request order (no DDL); C: A with scoped open predicates and two lab-only partial indexes.
First after PostgreSQL restart (OS cache retained); repeat after full readback.
31,073 observations / 14,004 clusters / ${n} eligible / 1 failed unknown.
SQL only, 4500ms per statement. Exact readback is checked independently.

| Arm | Plan ms | Exec ms | Hit/read | Temp written | Observation access | Heap fetches | Exact |
|---|---:|---:|---:|---:|---|---:|---|
${attempts.map(r => `| ${r.label} | ${r.planning ?? '-'} | ${r.ms ?? 'timeout'} | ${r.hit ?? '-'}/${r.read ?? '-'} | ${r.temp ?? '-'} | ${r.obs ?? '-'} | ${r.heap ?? '-'} | ${r.verified ? 'yes' : 'timeout'} |`).join('\n')}

Timeouts: ${missingChecks.join(', ') || 'none'}. Per-relation access and candidate index use are in ACCESS / MEASURE.
`);
assert.deepEqual(missingChecks, [], 'Incomplete samples: do not declare acceptance');
for (const row of attempts.filter(r => r.label.startsWith('C/'))) {
  for (const [, name] of indexes) assert.ok(row.used.includes(name), `${row.label} did not use ${name}`);
}
