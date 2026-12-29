import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, readFileSync } from 'node:fs';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-thread-ab-1229');
const container = process.env.PG_SERVICE_CONTAINER;
assert.match(container, /^[a-f0-9]{64}$/);
const read = path => readFileSync(path, 'utf8');
function pinned(path, sha256) {
  const source = read(path);
  assert.equal(createHash('sha256').update(source).digest('hex'), sha256, path);
  return source;
}

// Fail closed on any drift from cc88bc1c33, including changes to the binder.
const template = pinned('src/db/session_tasks/thread_usage.sql', 'c84a0f5f21dd932fc840a9a99e57347eab7835c4ae73d410aacddc03b9d27db7');
const binder = pinned('src/db/session_tasks.rs', 'ccc20d3695499be9cf38130a1ad1ba2bedde5b0d79d3172bd74fffe088932163');
const conversation = pinned('src/conversation.rs', 'ecaea485b086265d0f84ea366f21f5537062aef88035524e740c75155fa66728');
const origins = conversation.match(/const THREAD_ID_SOURCES:[^=]+=\s*\[([^\]]+)\]/)[1];
const sources = [...origins.matchAll(/"([a-z:._-]+)"/g)].map(m => m[1]);
const offset = Number(binder.match(/first_thread = if usage_only \{ (\d+) \}/)[1]);
const expression = binder.match(/DatabaseBackend::PostgreSql => \{\s*"([^"]*mtc_session_identity_source[^"]*)"/)[1];
assert.equal(sources.length, 4);
assert.equal(offset, 3 + sources.length);
function bind(source) {
  const sql = source.replace('__identity_source__', () => expression)
    .replaceAll('__threads__', () => `$${offset}`);
  assert.doesNotMatch(sql, /__[a-z_]+__/);
  return sql;
}
const args = [":'tenant'", ":'key_id'", ...sources.map(s => `'${s}'`), ":'thread'"];

// Extract only the relevant real table definitions and lookup indexes.
const initial = read('migrations/postgres/0001_initial.sql');
const lookups = read('migrations/postgres/0002_query_indexes.sql');
const common = name => read(`migrations/common/${name}.sql`);
const mapping = common('0025_conversation_key_clusters');
const facts = common('0024_request_stats_rollups');
const idx = common('0147_session_task_relationships');
const statement = (source, prefix) => source.match(new RegExp(`${prefix}[^;]+;`))[0];
const tables = ['key_records', 'conversation_clusters', 'conversation_observations'];
const ddl = [
  ...tables.map(t => statement(initial, `CREATE TABLE IF NOT EXISTS ${t} `)),
  statement(lookups, 'CREATE INDEX IF NOT EXISTS conversation_clusters_principal_time_idx'),
  statement(lookups, 'CREATE INDEX IF NOT EXISTS conversation_observations_key_time_idx'),
  statement(lookups, 'CREATE INDEX IF NOT EXISTS conversation_observations_cluster_time_idx'),
  read('migrations/postgres/0009_structured_conversation_hints.sql'),
  common('0016_conversation_upstream_response_ids'),
  statement(mapping, 'CREATE TABLE IF NOT EXISTS conversation_key_clusters '),
  statement(mapping, 'CREATE INDEX IF NOT EXISTS conversation_key_clusters_page_idx'),
  statement(mapping, 'CREATE INDEX IF NOT EXISTS conversation_observations_key_cluster_page_idx'),
  common('0055_semantic_execution_metadata'),
  statement(facts, 'CREATE TABLE request_stats_facts '),
  ...facts.match(/^CREATE INDEX request_stats_facts_[^;]+;/gm),
  statement(common('0051_session_usage_rollups'), 'ALTER TABLE request_stats_facts'),
  common('0128_pending_proxy_settlements'),
  common('0118_terminal_projection_outbox').split('CREATE TABLE observability_prune_boundaries')[0],
  statement(idx, 'CREATE INDEX conversation_observations_explicit_session_idx'),
  statement(idx, 'CREATE INDEX request_stats_facts_session_idx'),
].join('\n');

const uuid = c => `${c.repeat(8)}-${c.repeat(4)}-4${c.repeat(3)}-8${c.repeat(3)}-${c.repeat(12)}`;
const scope = {
  tenant: uuid('1'), foreign_tenant: uuid('2'), key_id: uuid('3'),
  sibling: uuid('4'), other_key: uuid('5'), thread: uuid('a'),
};
const types = args.map(() => 'text').join(',');
const execute = (arm, params = args) => `EXECUTE usage_${arm}(${params.join(',')});`;
const samples = ['a', 'b', 'b', 'a', 'a', 'b'];
const mode = i => i < 4 ? 'custom' : 'generic';
const controls = [
  [":'foreign_tenant'", ":'key_id'", ...args.slice(2)], // mismatched key owner
  [":'tenant'", ":'other_key'", ...args.slice(2)], // foreign cluster
  [...args.slice(0, -1), `'${uuid('b')}'`], // no observations
  [":'tenant'", ":'sibling'", ...args.slice(2)], // one same-tenant sibling
];
const cut = '\n\\echo __cut__\n';
const input = `
BEGIN;
SET LOCAL statement_timeout = '30s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL jit = off;
SET LOCAL track_io_timing = on;
DO $$ BEGIN
  IF current_setting('server_version_num')::int / 10000 <> 16 OR current_database() <> 'synthetic_threads'
    THEN RAISE EXCEPTION 'Expected isolated PG16 service'; END IF;
END; $$;
CREATE SCHEMA thread_lab;
SET LOCAL search_path = thread_lab, pg_catalog;
${ddl}
${read('tests/ops/thread-usage-pg16/fixture.sql')}
ANALYZE key_records, conversation_clusters, conversation_key_clusters, conversation_observations,
        pending_proxy_settlements, terminal_projection_outbox, request_stats_facts;
PREPARE usage_a(${types}) AS
${bind(template)};
PREPARE usage_b(${types}) AS
${bind(read('tests/ops/thread-usage-pg16/scoped.sql'))};
${samples.map((arm, i) => `SET LOCAL plan_cache_mode = force_${mode(i)}_plan;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) ${execute(arm)}
${execute(arm)}`).join(cut)}
${cut}
${controls.flatMap(params => ['a', 'b'].map(arm => execute(arm, params))).join(cut)}
ROLLBACK;`;

// The service has no published port. Never use a runner DB URL or host credentials.
const out = execFileSync('docker', [
  'exec', '-i', container, 'psql', '-XAtq', '-w', '-h', '/var/run/postgresql',
  '-U', 'postgres', '-d', 'synthetic_threads', '-v', 'ON_ERROR_STOP=1',
  ...Object.entries(scope).flatMap(([name, value]) => ['-v', `${name}=${value}`]),
], { input, encoding: 'utf8', timeout: 150_000, stdio: ['pipe', 'pipe', 'inherit'] });
const chunks = out.split(/^__cut__\r?$/m).map(s => s.trim());
assert.equal(chunks.length, samples.length + 2 * controls.length);

// Independent exact oracle, including the zero-fact controls and the last settled timestamp.
const n = 31073n;
const prompt = n * 150000n + n * (n + 1n) / 2n;
const completion = n * 9001n;
const expected = [
  scope.thread, scope.key_id, '14004', '31079', String(1700000000000n + n), String(n),
  String(prompt), String(completion), String(n * 45000n), String(n * 9000n),
];
const sibling = [scope.thread, scope.sibling, 1, 1, 1700000031087, 1, 181087, 9001, 45000, 9000].join('|');
assert.deepEqual(chunks.slice(samples.length), ['', '', '', '', '', '', sibling, sibling]);

const probes = ['conversation_clusters', 'conversation_key_clusters', 'pending_proxy_settlements',
  'terminal_projection_outbox', 'request_stats_facts'];
function flatten(node) {
  return [node, ...(node.Plans ?? []).flatMap(flatten)];
}
const rows = samples.map((arm, i) => {
  const lines = chunks[i].split(/\r?\n/);
  assert.deepEqual(lines.pop().split('|'), expected);
  const [report] = JSON.parse(lines.join('\n'));
  const root = report.Plan;
  console.log(`${mode(i)} ${arm}`, JSON.stringify(report, null, 2));
  assert.equal(root['Actual Rows'], 1);
  const nodes = flatten(root);
  const scans = probes.map(name => nodes.filter(node => node['Relation Name'] === name));
  const loops = scans.map(group => group.reduce((sum, node) => sum + node['Actual Loops'], 0));
  const blocks = ['Shared Hit Blocks', 'Shared Read Blocks', 'Temp Read Blocks', 'Temp Written Blocks']
    .map(field => root[field]);
  assert.ok(blocks.every(x => Number.isSafeInteger(x) && x >= 0));
  assert.ok(Number.isFinite(report['Execution Time']));
  return { arm, scans, nodes, loops, blocks, ms: report['Execution Time'] };
});
const summary = `### PG16 synthetic thread usage — exact match, including isolation controls

${expected[2]} clusters, ${expected[3]} observed, ${expected[5]} counted; ${prompt + completion} tokens, cache excluded from addition.

| Plan | Arm | Exec ms | Shared hit/read | Temp read/write | Cluster/link loops | Pending/terminal/fact loops |
|---|---|---:|---:|---:|---:|---:|
${rows.map(({ arm, ms, loops, blocks }, i) =>
    `| ${mode(i)} | ${arm} | ${ms} | ${blocks.slice(0, 2).join('/')} | ${blocks.slice(2).join('/')} | ${loops.slice(0, 2).join('/')} | ${loops.slice(2).join('/')} |`).join('\n')}

Inclusive root buffers, not physical I/O. Dense warm fixture; full plans in the job log.
`;
console.log(summary);
appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);

for (const { scans, nodes, loops } of rows.filter(row => row.arm === 'b')) {
  // Dense observations may scan once. No full lookup-table or queue scan,
  // repeated materialized-set scan, or re-probing ownership per request.
  const observations = nodes.filter(node => node['Relation Name'] === 'conversation_observations');
  assert.equal(observations.length, 1);
  assert.equal(observations[0]['Actual Loops'], 1);
  for (const node of nodes.filter(n => n['Node Type'] === 'CTE Scan')) {
    assert.ok(node['Actual Loops'] <= 1, node['CTE Name']);
  }
  scans.forEach((group, index) => {
    assert.equal(group.length, 1, probes[index]);
    assert.match(group[0]['Index Cond'] ?? '', [/\bid\b/, /cluster_id/, /request_id/, /request_id/, /request_id/][index], probes[index]);
    assert.ok(loops[index] > 0 && loops[index] <= (index < 2 ? 14006 : 31079), probes[index]);
  });
}

// Compare each adjacent pair, including reverse order. Timing is diagnostic;
// a faster noisy sample alone cannot establish a reduction in work.
for (let i = 0; i < rows.length; i += 2) {
  const pair = rows.slice(i, i + 2);
  const a = pair.find(row => row.arm === 'a').blocks;
  const b = pair.find(row => row.arm === 'b').blocks;
  assert.ok(b[0] + b[1] < a[0] + a[1], `${mode(i)}: shared accesses did not fall`);
  assert.ok(b[3] < a[3] && b[2] <= a[2], `${mode(i)}: temp I/O did not improve`);
}
