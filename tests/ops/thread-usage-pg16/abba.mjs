import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { appendFileSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-thread-ab-1229');
assert.equal(process.env.LAB_RUNNER, 'github-hosted');
const container = process.env.PG_SERVICE_CONTAINER;
assert.match(container, /^[a-f0-9]{64}$/);
const docker = (...args) => execFileSync('docker', args, { encoding:'utf8', timeout:45_000 }).trim();
assert.equal(docker('inspect', '--format', '{{.Config.Image}}', container), 'postgres:16-alpine');
assert.equal(docker('port', container, '5432/tcp'), '127.0.0.1:15432');
const uuid = c => `${c.repeat(8)}-${c.repeat(4)}-4${c.repeat(3)}-8${c.repeat(3)}-${c.repeat(12)}`;
const scope = {tenant:uuid('1'), foreign_tenant:uuid('2'), key_id:uuid('3'),
  sibling:uuid('4'), other_key:uuid('5'), thread:uuid('a'), peer:uuid('c')};
const sql = input => execFileSync('docker', ['exec','-i',container,'psql','-XAtq','-w',
  '-h','/var/run/postgresql','-U','postgres','-d','synthetic_threads','-v','ON_ERROR_STOP=1',
  ...Object.entries(scope).flatMap(([k,v])=>['-v',`${k}=${v}`])],
  {input,encoding:'utf8',timeout:150_000,stdio:['pipe','pipe','inherit']}).trim();
assert.equal(sql("SELECT current_database(),current_setting('server_version_num')::int/10000"), 'synthetic_threads|16');

const read = path => readFileSync(path, 'utf8');
const common = name => read(`migrations/common/${name}.sql`);
const statement = (source, prefix) => source.match(new RegExp(`${prefix}[^;]+;`))[0];
const initial = read('migrations/postgres/0001_initial.sql');
const lookups = read('migrations/postgres/0002_query_indexes.sql');
const mapping = common('0025_conversation_key_clusters');
const facts = common('0024_request_stats_rollups');
const idx = common('0147_session_task_relationships');
const ddl = [
  ...['key_records','conversation_clusters','conversation_observations']
    .map(t=>statement(initial,`CREATE TABLE IF NOT EXISTS ${t} `)),
  ...['conversation_clusters_principal_time_idx','conversation_observations_key_time_idx',
    'conversation_observations_cluster_time_idx'].map(i=>statement(lookups,`CREATE INDEX IF NOT EXISTS ${i}`)),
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
  common('0133_proxy_operational_terminals'),
  statement(idx, 'CREATE INDEX conversation_observations_explicit_session_idx'),
  statement(idx, 'CREATE INDEX request_stats_facts_session_idx'),
  `CREATE INDEX terminal_pending_completion_order_idx ON terminal_projection_outbox (completed_at, request_id) WHERE projected_at IS NULL;
   CREATE INDEX terminal_pending_fact_order_idx ON terminal_projection_outbox (completed_at, request_id)
     WHERE projected_at IS NULL AND statistics_outcome IS NULL AND usage_basis='provider_reported' AND error_code='';
   CREATE INDEX terminal_projection_session_idx ON terminal_projection_outbox (session_id);
   CREATE INDEX pending_unknown_recovery_idx ON pending_proxy_settlements (request_id) WHERE state='pending' AND unknown_reason IS NOT NULL;
   CREATE TABLE request_history_state AS SELECT 1 AS id,'native'::text AS mode,NULL::text AS verification_json;
   CREATE TABLE tenants AS SELECT :'tenant'::text AS id,'synthetic'::text AS external_id;`,
].join('\n');

const fixture = read(new URL('./fixture.sql', import.meta.url));
const setup = busy => {
  const name = busy ? 'lab_backlog' : 'lab_settled';
  const actual = sql(`\\set backlog ${busy}
BEGIN;
CREATE SCHEMA ${name};
SET search_path = ${name}, pg_catalog;
${ddl}
${fixture}
UPDATE conversation_observations SET explicit_session_id='${uuid('d')}'
  WHERE request_id IN (SELECT request_id FROM seed WHERE kind='other-thread');
UPDATE pending_proxy_settlements SET unknown_reason='authoritative_usage_unavailable',
  state='pending', receipt_id=NULL,receipt_digest=NULL,applied_at=NULL
  WHERE request_id IN (SELECT request_id FROM seed WHERE kind IN ('unknown','other-thread'));
INSERT INTO proxy_operational_terminals
(request_id,request_created_at,tenant_id,key_id,account_id,reservation_id,owner_token,fence,contract_digest,
 receipt_id,operational_digest,status_code,completed_at,duration_ms,response_object,recorded_at)
SELECT request_id,at_ms,tenant_id,key_id,md5(key_id),request_id,'owner',
       CASE WHEN kind='unknown' THEN 'fence' ELSE 'other-fence' END,'digest',request_id,'digest',502,
       at_ms+10,10,'gap://fixture',at_ms+10 FROM seed WHERE kind IN ('unknown','other-thread');
SELECT count(*) FILTER (WHERE kind='peer' AND unsettled),
       count(*) FILTER (WHERE kind='peer' AND replacing),
       count(*) FILTER (WHERE kind='peer' AND at_ms=1700000000001),
       count(DISTINCT cluster_id) FILTER (WHERE kind='peer'),
       count(DISTINCT origin) FILTER (WHERE kind='peer'),
       (SELECT count(*) FROM pg_indexes WHERE schemaname='${name}' AND indexname LIKE 'thread_pending_%')
FROM seed;
COMMIT;
VACUUM (ANALYZE) key_records, conversation_clusters, conversation_key_clusters, conversation_observations,
                 pending_proxy_settlements, terminal_projection_outbox, proxy_operational_terminals, request_stats_facts;
CHECKPOINT;`);
  assert.equal(actual, `${busy ? '16384|16384' : '0|0'}|512|14004|4|0`);
  console.log('FIXTURE', name, actual);
};

const row = (key, thread, clusters, observed, requests, last, input, unknown=0) => [{
  key_id:uuid(key),explicit_session_id:uuid(thread),clusters,observed_requests:observed,requests,
  failed_unknown_requests:unknown,last_activity_at:last,input_tokens:input,output_tokens:requests*9001,
  cached_input_tokens:requests*45000,cache_write_tokens:requests*9000,
}];
const n = 31073, target = row('3','a',14004,31079,n,1700000000000+n,n*150000+n*(n+1)/2,1);
const oracle = busy => {
  const k = busy ? 0 : 32768;
  return {first:target,repeat:target,
    peer:row('3','c',14004,32768,k,busy ? null : 1700000063858,k*(150000+31090)+k*(k+1)/2),
    missing:[], sibling:row('4','a',1,1,1,1700000031087,181087),foreign:[],
    mismatch:row('3','d',1,1,0,null,0)};
};

async function cold() {
  assert.equal(docker('restart','--timeout','30',container),container);
  for (let i=0;i<60;i++) {
    try {
      docker('exec',container,'pg_isready','-h','/var/run/postgresql','-U','postgres','-d','synthetic_threads');
      return;
    } catch { await delay(500); }
  }
  throw new Error('Synthetic PG did not restart');
}

// Only this run's disposable PG service. PG restarts do not evict Linux file cache.
sql("ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements';");
await cold();
sql('CREATE EXTENSION pg_stat_statements;');
const results = [];
const failures = [];
for (const series of ['settled','backlog']) {
  const busy = series === 'backlog';
  setup(busy);
  const expected = oracle(busy);
  for (const [trial,arm] of ['A','B','B','A'].entries()) {
    await cold();
    sql('SELECT pg_stat_reset(); SELECT pg_stat_statements_reset();');
    try {
      const log = execFileSync(`${process.env.RUNNER_TEMP}/thread-${arm}`,[
        '--exact','db::session_tasks::tests::abba::synthetic_http','--nocapture','--test-threads=1'
      ],{env:{...process.env,LAB_SERIES:series},encoding:'utf8',timeout:115_000,stdio:['ignore','pipe','inherit']});
      const samples = [...log.matchAll(/LAB_HTTP (\{[^\n]+\})/g)].map(m=>JSON.parse(m[1]));
      assert.deepEqual(samples.map(s=>s.sample),Object.keys(expected));
      for (const s of samples) assert.deepEqual(s.usage,expected[s.sample],s.sample);
      const times = Object.fromEntries(samples.map(s=>[s.sample,s.us/1000]));
      const io = sql(`SELECT coalesce(sum(heap_blks_read+idx_blks_read),0),
        coalesce(sum(heap_blks_hit+idx_blks_hit),0) FROM pg_statio_user_tables WHERE schemaname='lab_${series}';`);
      const statements = sql(`SELECT CASE WHEN query ~* '^FETCH' THEN 'fetch' ELSE 'scoped' END,
        sum(calls),sum(rows),round(sum(total_exec_time)::numeric,2),round(max(max_exec_time)::numeric,2),
        sum(shared_blks_hit),sum(shared_blks_read)
        FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
          AND (query ~* '^FETCH .*mtc_thread' OR query ~* 'WITH hits AS MATERIALIZED')
        GROUP BY 1;`);
      const row = {series,trial,arm,times,io,statements};
      console.log('ABBA',JSON.stringify(row));
      results.push(row);
    } catch (err) {
      failures.push({series,trial,arm,reason:err.code ?? err.status ?? 'invalid result'});
      console.log('FAILED',JSON.stringify(failures.at(-1)));
    }
  }
}
appendFileSync(process.env.GITHUB_STEP_SUMMARY,`### Bound HTTP thread usage ABBA — ba3f4d1ef vs b99b974a6

PG16 restarted before each arm; OS cache retained. Times in ms. I/O covers all seven probes per arm.
SQL: operation / calls / rows / total ms / worst ms / hits / reads. Only exact oracle matches included.

|Peer|Trial|Arm|PG cold|Repeat|Peer|Reads / hits|SQL|
|---|---|---|---|---|---|---|---|
${results.map(r=>`|${r.series}|${r.trial}|${r.arm}|${r.times.first}|${r.times.repeat}|${r.times.peer}|${r.io.replaceAll('|',' / ')}|${r.statements.replaceAll('|',' / ').replaceAll('\n','; ')}|`).join('\n')}
`);
assert.deepEqual(failures,[]);
assert.equal(results.length,8);
