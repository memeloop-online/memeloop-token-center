import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
assert.equal(process.env.LAB_RUNNER, 'github-hosted');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-thread-ab-1229');
const container = process.env.PG_SERVICE_CONTAINER;
assert.match(container, /^[a-f0-9]{64}$/);
const read = path => readFileSync(path.startsWith('tests/') ? path : `baseline/${path}`, 'utf8');
function pinned(path, sha256) {
  const source = read(path);
  assert.equal(createHash('sha256').update(source).digest('hex'), sha256, path);
  return source;
}

// A: exact 692aec6a1. B: only 82d074dc3's scoped template. Both use
// the baseline binder, source policy and database indexes.
const template = pinned('src/db/session_tasks/thread_usage_scoped.sql', 'f63d640b4aced5b4262033da1fa04613eb432a72bda406af6a2c20fe1c0397e4');
const candidate = pinned('tests/ops/thread-usage-pg16/scoped.sql', '124fd6c4bdc12c7fdde22c8a6e4f5d2dd4cc7edb0c29866aeae3cd5ea61fd2f1');
const eligible = pinned('src/db/session_tasks/eligible_request.sql', '5a4f50bbb99a42e9fffd85e4b70780cee3ebb0ca79cb8cd80b0e4ca2d25b1b6b');
const totals = pinned('src/db/session_tasks/usage_totals.sql', 'f5343b3a965479b78b0c0500f0585ca583481f2d6e98a7a816e018ba10e0511a');
const binder = pinned('src/db/session_tasks.rs', 'ddcefd86c82b75c2d23ba931cd8281da663e67cbc4eede260eb2a824b8b84842');
const indexes = pinned('src/db/migrations/post_commit_indexes.rs', '34a995a94d20c2d8c5f67589df37a075b3e2c7ca2574ee21aae2dd2e1a50eacf');
const conversation = pinned('src/conversation.rs', 'ecaea485b086265d0f84ea366f21f5537062aef88035524e740c75155fa66728');
const origins = conversation.match(/const THREAD_ID_SOURCES:[^=]+=\s*\[([^\]]+)\]/)[1];
const sources = [...origins.matchAll(/"([a-z:._-]+)"/g)].map(m => m[1]);
const offset = Number(binder.match(/first_thread = if usage_only \{ (\d+) \}/)[1]);
const expression = binder.match(/DatabaseBackend::PostgreSql => \{\s*"([^"]*mtc_session_identity_source[^"]*)"/)[1];
assert.equal(sources.length, 4);
assert.equal(offset, 3 + sources.length);
function bind(source) {
  const sql = source.replace('__eligible_request__', () => eligible)
    .replaceAll('__member_key__', () => '$2')
    .replace('__usage_totals__', () => totals)
    .replace('__identity_source__', () => expression)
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
assert.doesNotMatch(indexes, /thread_pending_/);
// 692aec6a1's migration also builds these outside the ledger transaction.
const postCommit = [
  ['terminal_pending_completion_order_idx', 'terminal_projection_outbox', 'completed_at, request_id', '(projected_at IS NULL)'],
  ['terminal_pending_fact_order_idx', 'terminal_projection_outbox', 'completed_at, request_id', "((projected_at IS NULL) AND (statistics_outcome IS NULL) AND (usage_basis = 'provider_reported'::text) AND (error_code = ''::text))"],
  ['terminal_projection_session_idx', 'terminal_projection_outbox', 'session_id'],
  ['pending_unknown_recovery_idx', 'pending_proxy_settlements', 'request_id', "((state = 'pending'::text) AND (unknown_reason IS NOT NULL))"],
].map(([name, table, keys, predicate]) => {
  for (const field of [name, table, keys, predicate].filter(Boolean)) assert.ok(indexes.includes(field), field);
  return `CREATE INDEX ${name} ON ${table} (${keys})${predicate ? ` WHERE ${predicate}` : ''};`;
});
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
  statement(common('0073_control_list_covering_indexes'), 'CREATE INDEX IF NOT EXISTS conversation_observations_request_list_cover_idx'),
  common('0082_conversation_candidate_indexes'),
  statement(common('0141_usage_analysis_compaction_probe_index'), 'CREATE INDEX IF NOT EXISTS conversation_observations_compacted_probe_idx'),
  statement(facts, 'CREATE TABLE request_stats_facts '),
  ...facts.match(/^CREATE INDEX request_stats_facts_[^;]+;/gm),
  statement(common('0068_monitoring_snapshot_outcome_indexes'), 'CREATE INDEX IF NOT EXISTS request_stats_facts_monitoring_outcome_idx'),
  statement(common('0051_session_usage_rollups'), 'ALTER TABLE request_stats_facts'),
  common('0128_pending_proxy_settlements'),
  common('0118_terminal_projection_outbox').split('CREATE TABLE observability_prune_boundaries')[0],
  statement(idx, 'CREATE INDEX conversation_observations_explicit_session_idx'),
  statement(idx, 'CREATE INDEX request_stats_facts_session_idx'),
  ...postCommit,
].join('\n');

const uuid = c => `${c.repeat(8)}-${c.repeat(4)}-4${c.repeat(3)}-8${c.repeat(3)}-${c.repeat(12)}`;
const scope = {
  tenant: uuid('1'), foreign_tenant: uuid('2'), key_id: uuid('3'),
  sibling: uuid('4'), other_key: uuid('5'), thread: uuid('a'), peer: uuid('c'),
};
const types = args.map(() => 'text').join(',');
const execute = (arm, params = args) => `EXECUTE usage_${arm}(${params.join(',')});`;
const samples = ['a', 'b', 'b', 'a'];
const controls = [
  [":'foreign_tenant'", ":'key_id'", ...args.slice(2)], // mismatched key owner
  [":'tenant'", ":'other_key'", ...args.slice(2)], // foreign cluster
  [...args.slice(0, -1), `'${uuid('b')}'`], // no observations
  [":'tenant'", ":'sibling'", ...args.slice(2)], // one same-tenant sibling
  [...args.slice(0, -1), ":'peer'"], // trusted same-key thread sharing every target cluster
];
const cut = '\n\\echo __cut__\n';
const header = `
SET statement_timeout = '90s';
SET lock_timeout = '2s';
SET jit = off;
SET track_io_timing = on;
DO $$ BEGIN
  IF current_setting('server_version_num')::int / 10000 <> 16 OR current_database() <> 'synthetic_threads'
    THEN RAISE EXCEPTION 'Expected isolated PG16 service'; END IF;
END; $$;`;
const prepare = `
PREPARE usage_a(${types}) AS
${bind(template)};
PREPARE usage_b(${types}) AS
${bind(candidate)};`;

// The service has no published port. Never use a runner DB URL or host credentials.
const sql = input => execFileSync('docker', [
  'exec', '-i', container, 'psql', '-XAtq', '-w', '-h', '/var/run/postgresql',
  '-U', 'postgres', '-d', 'synthetic_threads', '-v', 'ON_ERROR_STOP=1',
  ...Object.entries(scope).flatMap(([name, value]) => ['-v', `${name}=${value}`]),
], { input: `${header}\n${input}`, encoding: 'utf8', timeout: 150_000, stdio: ['pipe', 'pipe', 'inherit'] });
const split = out => out.split(/^__cut__\r?$/m).map(s => s.trim());

// Independent exact oracle, including the zero-fact controls and the last settled timestamp.
const n = 31073n;
const prompt = n * 150000n + n * (n + 1n) / 2n;
const completion = n * 9001n;
const expected = [
  scope.thread, scope.key_id, '14004', '31079', String(1700000000000n + n), String(n),
  String(prompt), String(completion), String(n * 45000n), String(n * 9000n),
];
const sibling = [scope.thread, scope.sibling, 1, 1, 1700000031087, 1, 181087, 9001, 45000, 9000].join('|');
function peerExpected(busy) {
  const count = busy ? 0n : 32768n;
  return [scope.peer, scope.key_id, 14004, 32768, busy ? '' : 1700000063858, count,
    count * (150000n + 31090n) + count * (count + 1n) / 2n, count * 9001n,
    count * 45000n, count * 9000n].join('|');
}

// Only the disposable Actions service belonging to this job. Restarting
// PostgreSQL clears shared buffers, NOT the VM's filesystem cache.
const docker = (...args) => execFileSync('docker', args, { encoding: 'utf8', timeout: 45_000 }).trim();
assert.equal(docker('inspect', '--format', '{{.Config.Image}}', container), 'postgres:16-alpine');
assert.equal(docker('port', container), '');
async function coldStart() {
  assert.equal(docker('restart', '--timeout', '30', container), container);
  for (let i = 0; i < 60; i++) {
    try {
      execFileSync('docker', ['exec', container, 'pg_isready', '-q', '-U', 'postgres',
        '-d', 'synthetic_threads', '-h', '/var/run/postgresql'], { stdio: 'ignore', timeout: 5000 });
      return;
    } catch { await delay(250); }
  }
  throw new Error('Isolated PostgreSQL service did not return');
}

const probes = ['conversation_clusters', 'conversation_key_clusters', 'pending_proxy_settlements',
  'terminal_projection_outbox', 'request_stats_facts'];
function flatten(node) {
  return [node, ...(node.Plans ?? []).flatMap(flatten)];
}
const rows = [];
function measure(chunk, series, mode, arm, cache, trial) {
  const lines = chunk.split(/\r?\n/);
  assert.deepEqual(lines.pop().split('|'), expected);
  const [report] = JSON.parse(lines.join('\n'));
  const root = report.Plan;
  const label = { series, mode, arm, cache, trial };
  assert.equal(root['Actual Rows'], 1);
  const nodes = flatten(root);
  const scans = probes.map(name => nodes.filter(node => node['Relation Name'] === name));
  const loops = scans.map(group => group.reduce((sum, node) => sum + node['Actual Loops'], 0));
  const blocks = ['Shared Hit Blocks', 'Shared Read Blocks', 'Temp Read Blocks', 'Temp Written Blocks']
    .map(field => root[field]);
  assert.ok(blocks.every(x => Number.isSafeInteger(x) && x >= 0));
  assert.ok(Number.isFinite(report['Execution Time']));
  const observations = nodes.filter(node => node['Relation Name'] === 'conversation_observations');
  assert.equal(observations.length, 1);
  // One CTE producer. A parallel scan reports per-participant averages,
  // not total rows; only the Gather above it has the exact combined count.
  const hit = nodes.find(n => n['Subplan Name'] === 'CTE hits');
  assert.ok(hit);
  const leaf = observations[0];
  const participants = leaf['Actual Loops'];
  const gather = flatten(hit).find(n => n['Node Type'].startsWith('Gather'));
  assert.equal(hit['Actual Loops'], 1);
  assert.equal(hit['Actual Rows'], 31081);
  if (participants !== 1) {
    assert.equal(leaf['Parallel Aware'], true);
    assert.equal(gather['Actual Loops'], 1);
    assert.ok(participants > 1 && participants <= gather['Workers Launched'] + 1);
  }
  scans.forEach((group, index) => {
    assert.equal(group.length, 1, probes[index]);
    if (index < 2) {
      assert.match(group[0]['Index Cond'] ?? '', [/\bid\b/, /cluster_id/][index]);
      assert.ok(loops[index] > 0 && loops[index] <= 14006);
    }
  });
  const row = { ...label, ms: report['Execution Time'], planning: report['Planning Time'],
    ioMs: root['I/O Read Time'], blocks, loops, est: hit['Plan Rows'], actual: hit['Actual Rows'],
    participants, workers: gather?.['Workers Launched'] ?? 0 };
  rows.push(row);
  console.log('MEASURE', JSON.stringify(row));
  console.log('ACCESS', JSON.stringify(nodes.filter(n => n['Relation Name'] || n['CTE Name']).map(n => ({
    table: n['Relation Name'] ?? n['CTE Name'], scan: n['Node Type'], index: n['Index Name'],
    estimate: n['Plan Rows'], actual: n['Actual Rows'], loops: n['Actual Loops'],
    removed: n['Rows Removed by Filter'], hits: n['Shared Hit Blocks'], reads: n['Shared Read Blocks'],
  }))));
}

for (const series of ['settled', 'backlog']) {
  const busy = series === 'backlog';
  const schema = `lab_${series}`;
  const base = `SET search_path = ${schema}, pg_catalog;`;
  // Fresh identical cardinalities; only the same-key peer's state differs.
  const seeded = sql(`
\\set backlog ${busy}
BEGIN;
CREATE SCHEMA ${schema};
${base}
${ddl}
${read('tests/ops/thread-usage-pg16/fixture.sql')}
SELECT count(*) FILTER (WHERE kind='peer' AND unsettled),
       count(*) FILTER (WHERE kind='peer' AND replacing),
       count(*) FILTER (WHERE kind='peer' AND at_ms=1700000000001),
       count(DISTINCT cluster_id) FILTER (WHERE kind='peer'),
       count(DISTINCT origin) FILTER (WHERE kind='peer'),
       (SELECT count(*) FROM pg_indexes WHERE schemaname='${schema}' AND indexname LIKE 'thread_pending_%')
FROM seed;
COMMIT;
VACUUM (ANALYZE) key_records, conversation_clusters, conversation_key_clusters, conversation_observations,
                 pending_proxy_settlements, terminal_projection_outbox, request_stats_facts;
CHECKPOINT;`).trim();
  assert.equal(seeded, `${busy ? '16384|16384' : '0|0'}|512|14004|4|0`);
  const peer = peerExpected(busy);
  const verified = split(sql(`${base}\n${prepare}\n${controls.flatMap(params =>
    ['a', 'b'].map(arm => execute(arm, params))).join(cut)}`));
  assert.deepEqual(verified, ['', '', '', '', '', '', sibling, sibling, peer, peer]);
  console.log('CONTROLS', series, seeded, 'exact, sibling, foreign, missing and trusted peer passed');
  for (const mode of ['custom', 'generic']) {
    for (const [trial, arm] of samples.entries()) {
      await coldStart();
      const one = `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) ${execute(arm)}
${execute(arm)}`;
      const chunks = split(sql(`${base}
SET plan_cache_mode = force_${mode}_plan;
${prepare}
${one}${cut}${one}${cut}
SELECT custom_plans, generic_plans FROM pg_prepared_statements WHERE name='usage_${arm}';`));
      assert.equal(chunks.length, 3);
      const [custom, generic] = chunks[2].split('|').map(Number);
      assert.ok(mode === 'custom' ? custom > 0 && generic === 0 : custom === 0 && generic > 0);
      measure(chunks[0], series, mode, arm, 'first', trial);
      measure(chunks[1], series, mode, arm, 'repeat', trial);
    }
  }
}
assert.equal(rows.length, 32);
const summary = `### PG16 — 692aec6a1 vs JOIN only (no new indexes)

All samples: ${expected[2]} clusters, ${expected[3]} observed, ${expected[5]} counted, ${prompt + completion} tokens.
Settled vs 16,384 pending settlements + 16,384 unfinished projections on a trusted same-key peer.
First = PG restart, repeat = after EXPLAIN ANALYZE and exact readback. OS page cache retained.
Times are SQL execution, not end-to-end. Measurements include regressions; correctness is asserted separately.

| Peer | Mode | Arm | Cache | ms | Shared hit/read | Temp read/write | Obs est/actual | Cluster/link loops | Pending/terminal/fact loops |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
${rows.map(r => `| ${r.series} | ${r.mode} | ${r.arm} | ${r.cache} | ${r.ms} | ${r.blocks.slice(0,2).join('/')} | ${r.blocks.slice(2).join('/')} | ${r.est}/${r.actual} | ${r.loops.slice(0,2).join('/')} | ${r.loops.slice(2).join('/')} |`).join('\n')}
`;
console.log(summary);
appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
