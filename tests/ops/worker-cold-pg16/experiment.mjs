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
const weekly = read('baseline/src/db/billing/entitlements.rs').split('pub async fn renew_weekly_budgets(')[1]
  .match(/"(SELECT k\.id[^"]+FROM subscription_entitlements e[^"]+)"/)[1];
const candidate = source('billing/entitlements').split('pub async fn renew_weekly_budgets(')[1];
const size = Number(candidate.match(/renew_weekly_budgets_paged::<(\d+)>/)[1]);
assert.equal(size,256);
const page = render(candidate.match(/"(WITH page AS MATERIALIZED \([^"]+ORDER BY p\.id)"/)[1],{PAGE:size});
assert.notEqual(weekly, page);
const statements = {
  weekly: ['bigint', weekly],
  weekly_page: ['bigint,text', page],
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
const [allBase, , , budgets] = read('tests/ops/worker-cold-pg16/fixture.sql')
  .split(/^-- (?:ADD_UPSTREAMS|DENSE_CONFIG|WEEKLY_ONLY)$/m);
const base = allBase.split('INSERT INTO credential_rotation_replays')[0];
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
  probe(phase,'weekly_page',`(${at},'')`);
function walkDue(at, shrink) {
  const oracle = weekly.replaceAll('$1',String(at));
  return `
SAVEPOINT walk;
CREATE TEMP TABLE expected_due AS ${oracle};
CREATE TEMP TABLE visited_due(id text PRIMARY KEY);
DO $walk$
DECLARE
  anchor text := '';
  rec record;
  taken integer;
  rounds integer := 0;
  visited integer := 0;
  skipped integer := 0;
  remaining_count integer := 0;
  started timestamptz := clock_timestamp();
BEGIN
  LOOP
    taken := 0;
    rounds := rounds + 1;
    FOR rec IN EXECUTE $candidate$${page}$candidate$ USING ${at}::bigint,anchor LOOP
      IF rec.cursor_id <= anchor THEN RAISE EXCEPTION 'non-advancing cursor'; END IF;
      anchor := rec.cursor_id;
      taken := taken + 1;
      IF rec.id IS NULL THEN skipped := skipped + 1; CONTINUE; END IF;
      INSERT INTO visited_due VALUES(rec.id);
      visited := visited + 1;
      -- Simulate one key still locked on each page; other renewals leave the due set.
      IF ${shrink} AND taken <> 1 THEN
        UPDATE entitlement_cycles SET period_end=1700000100000 WHERE id=rec.cursor_id;
      ELSE
        remaining_count := remaining_count + 1;
      END IF;
    END LOOP;
    EXIT WHEN taken < ${size};
  END LOOP;
  RAISE NOTICE 'WALK shrink=${shrink} pages=% accepted=% skipped=% elapsed_ms=%',rounds,visited,skipped,
    round(extract(epoch FROM (clock_timestamp()-started))*1000,2);
  IF skipped=0 OR visited=0 OR EXISTS (SELECT * FROM expected_due EXCEPT SELECT * FROM visited_due)
     OR EXISTS (SELECT * FROM visited_due EXCEPT SELECT * FROM expected_due)
     OR (SELECT count(*) FROM (${oracle}) remaining) <> remaining_count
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
${budgets}
ANALYZE credit_accounts, subscription_entitlements, entitlement_cycles;
${weeklyPair('sparse', 1700000000000)}
${weeklyPair('burst', 1700000200000)}
${probe('middle','weekly_page',`(1700000200000,'8')`)}
${probe('tail','weekly_page',`(1700000200000,'fff')`)}
SET LOCAL plan_cache_mode=force_generic_plan;
${probe('generic','weekly_page',`(1700000200000,'')`)}
${probe('generic_sparse','weekly_page',`(1700000000000,'')`)}
SET LOCAL plan_cache_mode=force_custom_plan;
${walkDue(1700000000000,true)}
${walkDue(1700000200000,false)}
-- All 256 candidates on page 1 are reserved. Page 2 includes inactive,
-- archived and mismatched keys as well as valid due subscriptions.
CREATE TEMP TABLE boundary AS
  SELECT id,account_id,row_number() OVER (ORDER BY id) AS rn
  FROM subscription_entitlements ORDER BY id LIMIT 270;
UPDATE entitlement_cycles c SET period_end=1699999000000 FROM boundary b WHERE b.id=c.id;
UPDATE credit_accounts a SET reserved_micros=1 FROM boundary b WHERE b.account_id=a.id AND b.rn<=256;
UPDATE key_records k SET status='disabled' FROM boundary b WHERE b.id=k.id AND b.rn=257;
UPDATE key_records k SET archived_at=1699999000000 FROM boundary b WHERE b.id=k.id AND b.rn=258;
UPDATE key_records k SET account_id='other' FROM boundary b WHERE b.id=k.id AND b.rn=259;
${walkDue(1699999000000,false)}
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
      const raw = {none:0,sparse:n/1000,burst:n}[name.split('_')[0]];
      if (count !== undefined) assert.equal(data.Plan['Actual Rows'], name.endsWith('_weekly') ? count : Math.min(raw,size));
    }
  }
  assert.ifError(r.error);
  assert.equal(r.status, 0);
  assert.ok(sections.has('end'));
  console.log(`EQUAL n=${n}: all weekly pages equal original candidates, including simulated shrink and skip`);
}
