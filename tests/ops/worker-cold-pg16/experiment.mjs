import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-tenant-cold-1230-ddB99mg2');
const container = process.env.PG_SERVICE_CONTAINER;
assert.match(container, /^[a-f0-9]{64}$/);
const read = path => readFileSync(path, 'utf8');
const source = name => read(`src/db/${name}.rs`);
const literal = (name, start) => start + source(name).split(`"${start}`)[1].split('"')[0];
const render = (sql, args) => sql.replace(/\{(\w+)\}/g, (_, key) => {
  assert.ok(Object.hasOwn(args, key), key);
  return args[key];
});

// Only the referenced relations, their real indexes/constraints, and the final route view.
const tables = new Set(`tenants key_records credential_rotation_replays upstream_accounts
  upstream_credentials upstream_oauth_refresh_leases upstream_oauth_rejected_generations
  upstream_service_probes upstream_account_health upstream_supplier_availability
  upstream_quota_observations plugin_kv plugin_configurations model_routes
  model_route_upstream_accounts provider_groups upstream_account_provider_groups
  route_groups model_route_group_memberships model_route_included_provider_groups
  model_route_excluded_provider_groups model_route_group_catalog_evidence
  upstream_models upstream_model_catalog_snapshots upstream_model_catalog_state
  usage_reservations metered_usage_projection_outbox`.split(/\s+/));
const ddl = [];
for (const version of `p0001 p0002 p0005 p0006 p0008 p0010 p0012 0014 0018 p0020 0032 0038
  0041 0042 0043 p0043 0044 0046 0061 0063 0064 0066 0067 0081 0085 0088 0094 0098
  0105 0108 0120 0123 0126 0134 0136 0149 0161 0166 0177`.split(/\s+/)) {
  const dir = `migrations/${version.startsWith('p') ? 'postgres' : 'common'}`;
  const names = readdirSync(dir).filter(name => name.startsWith(`${version.slice(-4)}_`));
  assert.equal(names.length, 1, version);
  for (const s of read(`${dir}/${names[0]}`).replace(/--[^\n]*/g, '').split(';').map(x => x.trim())) {
    const table = s.match(/^(?:CREATE TABLE (?:IF NOT EXISTS )?|ALTER TABLE |CREATE (?:UNIQUE )?INDEX (?:IF NOT EXISTS )?\w+\s+ON\s+)(\w+)/i)?.[1];
    if (tables.has(table) || s === 'DROP INDEX IF EXISTS key_records_provisioning_idempotency_idx' ||
        (version === '0126' && s.startsWith('CREATE VIEW model_route_eligible_upstream_accounts'))) ddl.push(s);
  }
}
ddl.push(literal('migrations/mod', 'CREATE UNIQUE INDEX IF NOT EXISTS upstream_accounts_oauth_session_idx'));
const analyze = `ANALYZE ${[...tables].join(', ')};`;
const q = source('quota_observations').split('async fn quota_observation_targets(')[1];
const [id, list, provider] = [...q.split('let statement = format!')[0]
  .matchAll(/DatabaseBackend::PostgreSql => "([^"]+)"/g)].map(m => m[1]);
const quota = render(q.match(/"(WITH bound AS \([^"]+LIMIT \$3)"/)[1], {
  plugin_id: id, plugin_list: list, allocation_list: list.replace('$1', () => '$4'), bound_provider: provider,
});
const recovery = `WITH targets AS (${quota.slice(quota.indexOf('SELECT h.upstream_account_id AS id,'))}`;
const oauth = render(literal('providers/oauth', 'WITH due AS ('), {
  ids: '$1,$2,$3', current: 4, percent: 5, priority: 6, expiry: 7, account: 8, count: 9,
});
const [left, right, drivers] = [...source('providers/model_catalog').split('macro_rules! candidates')[1]
  .split('let rows:')[0].matchAll(/"([^"]*)"/g)].map(m => m[1].replace(/\\\n\s*/g, ''));
const usage = 'requests/metered_usage_write';
const statements = {
  quota: ['text,bigint,bigint,text,text', quota],
  recovery: ['text,bigint,bigint,text,text', recovery],
  oauth: ['text,text,text,bigint,bigint,bigint,bigint,text,bigint', oauth],
  catalog: ['text,bigint,bigint,text,bigint', left + drivers + right],
  probes: ['bigint,bigint', literal('upstream_service_probes', 'SELECT a.id FROM upstream_accounts a')],
  issued: ['bigint,bigint', literal('credentials/keys', 'UPDATE key_records SET issued_key_ciphertext = NULL WHERE id IN')],
  rotated: ['bigint,bigint', literal('credentials/keys', 'UPDATE credential_rotation_replays SET response_ciphertext = NULL WHERE idempotency_key IN')],
  metered: ['text,bigint,bigint,bigint', render(literal(usage, 'UPDATE metered_usage_projection_outbox SET lease_owner = $1'), {
    claimable: literal(usage, 'SELECT reservation_id FROM metered_usage_projection_outbox WHERE'),
  })],
  plugin_rows: ['', literal('plugin_configurations', 'SELECT plugin_id, tenant_id, value_json, schema_digest, version, updated_at FROM plugin_configurations ORDER BY')],
};

function report(n, name, result) {
  const root = result.Plan;
  const scans = {};
  let hashKiB = 0, sortKiB = 0, diskKiB = 0;
  function walk(x) {
    if (x['Relation Name'] && x['Actual Loops'] && x['Node Type'] !== 'ModifyTable') {
      const key = `${x['Relation Name']}/${x['Index Name'] || x['Node Type']}`;
      scans[key] = (scans[key] || 0) + x['Actual Loops'] * (x['Actual Rows'] + (x['Rows Removed by Filter'] || 0));
    }
    hashKiB = Math.max(hashKiB, x['Peak Memory Usage'] || 0);
    if (x['Sort Space Type'] === 'Memory') sortKiB = Math.max(sortKiB, x['Sort Space Used']);
    if (x['Sort Space Type'] === 'Disk') diskKiB = Math.max(diskKiB, x['Sort Space Used']);
    for (const child of x.Plans ?? []) walk(child);
  }
  walk(root);
  console.log('MEASURE ' + JSON.stringify({
    n,name,exec:result['Execution Time'],plan:result['Planning Time'],rows:root['Actual Rows'],
    matched:root['Node Type'] === 'ModifyTable' ? root.Plans[0]['Actual Rows'] : undefined,
    hits:root['Shared Hit Blocks'],reads:root['Shared Read Blocks'],readMs:root['I/O Read Time'],
    tempR:root['Temp Read Blocks'],tempW:root['Temp Written Blocks'],hashKiB,sortKiB,diskKiB,scans,
  }));
}
const [base, mixed, dense] = read('tests/ops/worker-cold-pg16/fixture.sql').split(/^-- (?:ADD_UPSTREAMS|DENSE_CONFIG)$/m);
const quotaArgs = `('[]',1700000000000,4,'[]','[]')`;
const args = {
  quota: quotaArgs, recovery: quotaArgs,
  oauth: `('openai-codex','google-antigravity','kimi-oauth',1700000000000,50,0,0,'00000000-0000-0000-0000-000000000000',20)`,
  catalog: `('["openai-codex"]',1700000000000,1699996400000,'',20)`,
  probes: '(1699996400000,10000)', issued: '(1699913600000,1000)', rotated: '(1700000000000,1000)',
  metered: `('00000000-0000-0000-0000-000000000000',1700000300000,1700000000000,32)`, plugin_rows: '',
};
const prepared = Object.entries(statements).map(([name,[types,sql]]) => {
  assert.ok(!sql.includes('undefined') && !sql.includes('{'), name);
  return `PREPARE lab_${name}${types ? '('+types+')' : ''} AS ${sql};`;
}).join('\n');
function probe(phase, name, params = args[name]) {
  return `
SAVEPOINT probe;
\\echo @@@${phase}_${name}
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) EXECUTE lab_${name}${params};
ROLLBACK TO SAVEPOINT probe;
RELEASE SAVEPOINT probe;`;
}
const group = (phase, names) => names.split(' ').map(name => probe(phase,name)).join('\n');
for (const n of [100000,300000]) {
  console.log(`START synthetic population=${n}, tables=${tables.size}, ddl=${ddl.length}`);
  const input = `
\\set population ${n}
BEGIN;
DO $$BEGIN
  IF current_database() <> 'synthetic_tenants' OR current_setting('server_version_num')::int/10000 <> 16
    THEN RAISE EXCEPTION 'unexpected postgres'; END IF;
END$$;
CREATE SCHEMA lab;
SET LOCAL search_path=lab,pg_catalog;
SET LOCAL jit=off;
SET LOCAL max_parallel_workers_per_gather=0;
SET LOCAL track_io_timing=on;
SET LOCAL work_mem='4MB';
SET LOCAL plan_cache_mode=force_custom_plan;
SET LOCAL statement_timeout='90s';
SET LOCAL lock_timeout='500ms';
${ddl.join(';\n')};
${base}
${analyze}
${prepared}
${group('zero','quota oauth catalog probes issued rotated metered')}
${mixed}
${analyze}
${group('mixed','quota recovery oauth catalog probes plugin_rows')}
${probe('strategy','quota',`('["lab"]',1700000000000,4,'["lab"]','[]')`)}
${probe('signed','quota',`('[]',1700000000000,4,'[]','[["openai-codex","lab","lab"]]')`)}
SET LOCAL plan_cache_mode=force_generic_plan;
${group('generic','quota recovery oauth catalog probes metered')}
SET LOCAL plan_cache_mode=force_custom_plan;
${dense}
ANALYZE plugin_kv, plugin_configurations;
${group('dense','probes plugin_rows')}
\\echo @@@reference
EXECUTE lab_quota${quotaArgs};
\\echo @@@candidate
EXECUTE lab_recovery${quotaArgs};
\\echo @@@end
ROLLBACK;`;
  const r = spawnSync('docker', ['exec','-i',container,'psql','-XAtq','-w','-h','/var/run/postgresql',
    '-U','postgres','-d','synthetic_tenants','-v','ON_ERROR_STOP=1'], {
    input, encoding:'utf8', timeout:300000, maxBuffer:64<<20, stdio:['pipe','pipe','inherit'],
  });
  const sections = new Map();
  for (const block of (r.stdout ?? '').split('@@@').slice(1)) {
    const [name,...lines] = block.trim().split('\n');
    const body = lines.join('\n');
    sections.set(name, body);
    if (body && name!=='reference' && name!=='candidate') report(n, name, JSON.parse(body)[0]);
  }
  assert.ifError(r.error);
  assert.equal(r.status, 0);
  assert.ok(sections.has('end'));
  assert.equal(sections.get('reference').split('\n').length, 2);
  assert.equal(sections.get('candidate'), sections.get('reference'));
  console.log(`EQUAL n=${n}: both recovery sources, overlapping leased account excluded, identical ordered rows`);
}
