import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';

assert.equal(process.env.GITHUB_ACTIONS, 'true');
assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/pg16-worker-tenant-ab-1230-Ufo5zsIC');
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
const tables = new Set(`tenants key_records credit_accounts subscription_entitlements entitlement_cycles
  credential_rotation_replays upstream_accounts
  upstream_credentials upstream_oauth_refresh_leases upstream_oauth_rejected_generations
  upstream_service_probes upstream_account_health upstream_supplier_availability
  upstream_quota_observations plugin_kv plugin_configurations model_routes
  model_route_upstream_accounts provider_groups upstream_account_provider_groups
  route_groups model_route_group_memberships model_route_included_provider_groups
  model_route_excluded_provider_groups model_route_group_catalog_evidence
  upstream_models upstream_model_catalog_snapshots upstream_model_catalog_state
  usage_reservations metered_usage_projection_outbox`.split(/\s+/));
const ddl = [];
for (const version of `p0001 p0002 p0005 p0006 p0008 p0010 p0012 0014 0017 0018 p0020 0032 0038
  0041 0042 0043 p0043 0044 0046 0061 0063 0064 0066 0067 0081 0085 0086 0088 0094 0098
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
function quotaSql(prefix) {
  const q = read(`${prefix}src/db/quota_observations.rs`).split('async fn quota_observation_targets(')[1];
  const [id, list, provider] = [...q.split('let statement = format!')[0]
    .matchAll(/DatabaseBackend::PostgreSql => "([^"]+)"/g)].map(m => m[1]);
  return render(q.match(/"(WITH bound AS \([^"]+LIMIT \$3)"/)[1], {
    plugin_id: id, plugin_list: list, allocation_list: list.replace('$1', () => '$4'), bound_provider: provider,
  });
}
function weeklySql(prefix) {
  return read(`${prefix}src/db/billing/entitlements.rs`).split('pub async fn renew_weekly_budgets(')[1]
    .match(/"(SELECT k\.id[^"]+FROM subscription_entitlements e[^"]+)"/)[1];
}
const quota = quotaSql('baseline/'), pinned = quotaSql('');
const weekly = weeklySql('baseline/'), page = weeklySql('');
// Diagnostic control: preserve both identity checks, absent-account semantics,
// and the original cycle predicate; avoid rebuilding a global hash per page.
const lookup = `SELECT e.external_subscription_id AS id,e.id AS cursor_id
                 FROM subscription_entitlements e
                 WHERE e.provider='weekly-budget' AND e.status='active' AND e.id > $2
                 AND (SELECT c.period_end FROM entitlement_cycles c WHERE c.id=e.current_cycle_id) <= $1
                 AND (SELECT k.account_id FROM key_records k WHERE k.id=e.external_subscription_id
                      AND k.status='active' AND k.archived_at IS NULL)=e.account_id
                 AND (SELECT 1 FROM credit_accounts a WHERE a.id=e.account_id AND a.reserved_micros>0) IS NULL
                 ORDER BY e.id LIMIT $3`;
assert.notEqual(pinned, quota);
assert.notEqual(weekly, page);
const statements = {
  pinned: ['text,bigint,bigint,text,text', pinned],
  weekly: ['bigint', weekly],
  weekly_page: ['bigint,text,bigint', page],
  weekly_lookup: ['bigint,text,bigint', lookup],
  quota: ['text,bigint,bigint,text,text', quota],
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
const [base, mixed, , budgets] = read('tests/ops/worker-cold-pg16/fixture.sql')
  .split(/^-- (?:ADD_UPSTREAMS|DENSE_CONFIG|WEEKLY_ONLY)$/m);
const emptyArgs = `('[]',1700000000000,4,'[]','[]')`;
const signedArgs = `('[]',1700000000000,4,'[]','[["openai-codex","lab","lab"]]')`;
const boundArgs = `('["lab"]',1700000000000,8,'["lab"]','[["openai-codex","lab","lab"]]')`;
const equalQuota = (phase, args) => `
\\echo @@@rows_${phase}_old
EXECUTE lab_quota${args};
\\echo @@@rows_${phase}_new
EXECUTE lab_pinned${args};`;
const prepared = Object.entries(statements).map(([name,[types,sql]]) => {
  assert.ok(!sql.includes('undefined') && !sql.includes('{'), name);
  return `PREPARE lab_${name}${types ? '('+types+')' : ''} AS ${sql};`;
}).join('\n');
function probe(phase, name, params) {
  return `
SAVEPOINT probe;
\\echo @@@${phase}_${name}
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON, FORMAT JSON) EXECUTE lab_${name}${params};
ROLLBACK TO SAVEPOINT probe;
RELEASE SAVEPOINT probe;`;
}
const weeklyPair = (phase, at) => probe(phase,'weekly',`(${at})`) +
  probe(phase,'weekly_page',`(${at},'',256)`) + probe(phase,'weekly_lookup',`(${at},'',256)`);
function walkDue(sql) {
  return `
SAVEPOINT walk;
CREATE TEMP TABLE expected_due AS ${weekly.replaceAll('$1','1700000000000')};
CREATE TEMP TABLE visited_due(id text PRIMARY KEY);
DO $walk$
DECLARE
  anchor text := '';
  rec record;
  taken integer;
  rounds integer := 0;
BEGIN
  LOOP
    taken := 0;
    rounds := rounds + 1;
    FOR rec IN EXECUTE $candidate$${sql}$candidate$ USING 1700000000000::bigint,anchor,17::bigint LOOP
      IF rec.cursor_id <= anchor THEN RAISE EXCEPTION 'non-advancing cursor'; END IF;
      anchor := rec.cursor_id;
      INSERT INTO visited_due VALUES(rec.id);
      taken := taken + 1;
      -- Simulate one key still locked on each page; other renewals leave the due set.
      IF taken <> 1 THEN
        UPDATE entitlement_cycles SET period_end=1700000100000 WHERE id=rec.cursor_id;
      END IF;
    END LOOP;
    EXIT WHEN taken < 17;
  END LOOP;
  IF rounds < 2 OR EXISTS (SELECT * FROM expected_due EXCEPT SELECT * FROM visited_due)
     OR EXISTS (SELECT * FROM visited_due EXCEPT SELECT * FROM expected_due)
     OR (SELECT count(*) FROM (${weekly.replaceAll('$1','1700000000000')}) remaining) <>
        (SELECT (count(*) + 16) / 17 FROM expected_due)
  THEN RAISE EXCEPTION 'weekly mismatch'; END IF;
END $walk$;
ROLLBACK TO SAVEPOINT walk;
RELEASE SAVEPOINT walk;`;
}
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
${weeklyPair('none', 1700000000000)}
${mixed}
${analyze}
${probe('empty','quota',emptyArgs)}
${probe('empty','pinned',emptyArgs)}
${probe('signed','quota',signedArgs)}
${probe('signed','pinned',signedArgs)}
${equalQuota('empty',emptyArgs)}
${equalQuota('signed',signedArgs)}
UPDATE upstream_accounts a SET config_json='{"provider_forward":{"package_id":"lab","package_digest":"lab"}}'
FROM suppliers s WHERE s.aid=a.id AND s.oauth AND s.n IN (4,14,19,24,34,39);
UPDATE upstream_accounts a SET config_json='{"provider_forward":{"package_id":"lab","package_digest":"other"}}'
FROM suppliers s WHERE s.aid=a.id AND s.oauth AND s.n=29;
UPDATE model_routes r SET enabled=0,archived_at=CASE WHEN s.n=39 THEN 1700000000000 END
FROM suppliers s WHERE s.aid=r.id AND s.oauth AND s.n IN (34,39);
UPDATE upstream_quota_observations q SET next_refresh_at=0
FROM suppliers s WHERE s.aid=q.upstream_account_id AND s.oauth AND s.n=19;
INSERT INTO model_routes(id,tenant_id,public_model,upstream_account_id,upstream_model,protocol,priority,enabled,created_at,updated_at)
SELECT md5('duplicate')::uuid::text,tid,'other',aid,'lab','openai-chat',2,1,at_ms,at_ms FROM suppliers WHERE n=24 AND oauth;
INSERT INTO model_route_upstream_accounts(tenant_id,model_route_id,upstream_account_id,upstream_model,created_at,catalog_policy)
SELECT tenant_id,id,upstream_account_id,upstream_model,created_at,'explicit_custom' FROM model_routes WHERE public_model='other';
ANALYZE upstream_accounts;
${probe('matched','pinned',signedArgs)}
${probe('matched','quota',signedArgs)}
${equalQuota('matched',signedArgs)}
${equalQuota('both',boundArgs)}
SET LOCAL plan_cache_mode=force_generic_plan;
${probe('generic','quota',signedArgs)}
${probe('generic','pinned',signedArgs)}
${probe('generic_empty','pinned',emptyArgs)}
${equalQuota('generic',boundArgs)}
SET LOCAL plan_cache_mode=force_custom_plan;
${budgets}
ANALYZE credit_accounts, subscription_entitlements, entitlement_cycles;
${weeklyPair('sparse', 1700000000000)}
${weeklyPair('burst', 1700000200000)}
${probe('middle','weekly_page',`(1700000200000,'8',256)`)}
${probe('middle','weekly_lookup',`(1700000200000,'8',256)`)}
${probe('tail','weekly_page',`(1700000200000,'fff',256)`)}
${probe('tail','weekly_lookup',`(1700000200000,'fff',256)`)}
SET LOCAL plan_cache_mode=force_generic_plan;
${probe('generic','weekly_page',`(1700000200000,'',256)`)}
${probe('generic','weekly_lookup',`(1700000200000,'',256)`)}
SET LOCAL plan_cache_mode=force_custom_plan;
${walkDue(page)}
${walkDue(lookup)}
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
    if (body && !name.startsWith('rows_')) {
      const data = JSON.parse(body)[0];
      report(n, name, data);
      const count = {none:0,sparse:n/1000-n/10000,burst:n-n/10000}[name.split('_')[0]];
      if (count !== undefined) assert.equal(data.Plan['Actual Rows'], name.endsWith('_weekly') ? count : Math.min(count,256));
    }
  }
  assert.ifError(r.error);
  assert.equal(r.status, 0);
  assert.ok(sections.has('end'));
  for (const phase of ['empty','signed','matched','both','generic']) {
    const prior = sections.get(`rows_${phase}_old`);
    assert.equal(prior.split('\n').length, ['empty','signed'].includes(phase) ? 2 : 4);
    assert.equal(sections.get(`rows_${phase}_new`), prior);
    const rows = prior.split('\n').map(line=>line.split('|'));
    assert.equal(new Set(rows.map(row=>row[0])).size,rows.length);
    assert.equal(rows.filter(row=>row[5]==='1').length,2);
    assert.equal(rows.filter(row=>row[7]==='1').length,['both','generic'].includes(phase) ? 1 : 0);
  }
  console.log(`EQUAL n=${n}: all 5 quota comparisons, both recovery sources, unique ordered rows`);
  console.log(`EQUAL n=${n}: both paged selectors exactly cover original weekly set under simulated shrink and skip`);
}
