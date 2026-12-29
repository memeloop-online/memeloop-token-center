import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, readFileSync } from 'node:fs';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-thread-31073-1229');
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
const sql = template.replace('__identity_source__', () => expression)
  .replace('__threads__', () => `$${offset}`);
assert.doesNotMatch(sql, /__[a-z_]+__/);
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
const execute = `EXECUTE thread_usage(${args.join(',')});`;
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
PREPARE thread_usage(${args.map(() => 'text').join(',')}) AS
${sql};
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) ${execute}
${execute}
ROLLBACK;`;

// The service has no published port. Never use a runner DB URL or host credentials.
const out = execFileSync('docker', [
  'exec', '-i', container, 'psql', '-XAtq', '-w', '-h', '/var/run/postgresql',
  '-U', 'postgres', '-d', 'synthetic_threads', '-v', 'ON_ERROR_STOP=1',
  ...Object.entries(scope).flatMap(([name, value]) => ['-v', `${name}=${value}`]),
], { input, encoding: 'utf8', timeout: 150_000, stdio: ['pipe', 'pipe', 'inherit'] });
const lines = out.trim().split(/\r?\n/);
const actual = lines.pop().split('|');
const [report] = JSON.parse(lines.join('\n'));
const root = report.Plan;
console.log(JSON.stringify(report, null, 2));
assert.equal(root['Actual Rows'], 1);
for (const field of ['Shared Hit Blocks', 'Shared Read Blocks', 'Temp Read Blocks', 'Temp Written Blocks']) {
  assert.ok(Number.isSafeInteger(root[field]) && root[field] >= 0, field);
}
assert.ok(Number.isFinite(report['Execution Time']));

// Independent exact oracle, including the zero-fact controls and the last settled timestamp.
const n = 31073n;
const prompt = n * 150000n + n * (n + 1n) / 2n;
const completion = n * 9001n;
assert.deepEqual(actual, [
  scope.thread, scope.key_id, '14004', '31079', String(1700000000000n + n), String(n),
  String(prompt), String(completion), String(n * 45000n), String(n * 9000n),
]);
const summary = `### PG16 synthetic thread usage — exact match

- ${actual[2]} clusters; ${actual[3]} observed; ${actual[5]} counted; last settled ${actual[4]}.
- Input ${actual[6]} + output ${actual[7]} = ${prompt + completion}; cache read ${actual[8]}, write ${actual[9]} (not added).
- First execution after seeding: planning ${report['Planning Time']} ms, execution ${report['Execution Time']} ms.
- Root blocks (inclusive): shared hit ${root['Shared Hit Blocks']}, read ${root['Shared Read Blocks']}; temp read ${root['Temp Read Blocks']}, written ${root['Temp Written Blocks']}.
- Full EXPLAIN JSON in the step log. Synthetic, dense, warm data; shared reads are not physical disk reads.
`;
console.log(summary);
appendFileSync(process.env.GITHUB_STEP_SUMMARY, summary);
