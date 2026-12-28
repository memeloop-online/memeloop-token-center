/** PG16 auto_explain from the isolated scheduler contract. Never emit the server log. */
import { readFileSync, writeFileSync } from 'node:fs';

type Plan = Record<string, any>;
function nodes(plan: Plan): Plan[] {
  return [plan, ...(plan.Plans ?? []).flatMap(nodes)];
}

function laneOf(sql: string) {
  if (sql.includes('observed_at DESC, request_id DESC')) return 'recent';
  if (sql.includes('attempts = 0')) return 'fifo';
  if (sql.includes('attempts > 0')) return 'retry';
  if (sql.includes("statistics_outcome = 'session_body'")) return 'rebuild';
  return 'overflow';
}

const log = readFileSync(0, 'utf8');
const failures = new Set<string>();
const plans = [];
// A multiline PostgreSQL stderr record indents continuation lines with
// a tab. Match the JSON closing brace at the original indentation only.
const records = /duration: ([0-9.]+) ms\s+plan:\r?\n([ \t]*)(\{[\s\S]*?\n\2\})/g;
for (const match of log.matchAll(records)) {
  let record: Plan;
  try { record = JSON.parse(match[3]!); }
  catch { failures.add('invalid plan record'); continue; }
  const sql = String(record['Query Text']);
  if (!sql.includes('UPDATE conversation_projection_outbox SET')) continue;
  const lane = laneOf(sql);
  const root = record.Plan;
  const tree = nodes(root);
  const hit = root['Shared Hit Blocks'], read = root['Shared Read Blocks'];
  const locks = tree.filter(n => n['Node Type'] === 'LockRows');
  const locked = locks.reduce((sum, n) => sum + n['Actual Rows'] * n['Actual Loops'], 0);
  const indexes = tree.filter(n => n['Actual Loops'] > 0 && n['Index Name']).map(n => n['Index Name']);
  if (!sql.includes('FOR UPDATE SKIP LOCKED') || !locks.length || !Number.isFinite(locked)) {
    failures.add(`${lane}: missing locking plan`);
  }
  if (!Number.isInteger(hit) || !Number.isInteger(read) || hit + read <= 0) {
    failures.add(`${lane}: missing buffers`);
  }
  if (lane === 'recent' || lane === 'fifo') {
    const expected = lane === 'recent' ? 'conversation_pending_recent_idx' : 'conversation_pending_due_idx';
    if (!indexes.includes(expected)) failures.add(`${lane}: ordered index not executed`);
  }
  // An ordered index walk filtering out the entire prefix is as bad as
  // a table scan. Allow one 128-row page plus loop-average rounding.
  for (const node of tree) {
    if (!node['Actual Loops'] || !/Scan$/.test(node['Node Type'])) continue;
    if (node['Node Type'] === 'Seq Scan') failures.add(`${lane}: sequential scan`);
    const visited = (node['Actual Rows'] + (node['Rows Removed by Filter'] ?? 0)
      + (node['Rows Removed by Index Recheck'] ?? 0)) * node['Actual Loops'];
    if (visited > 256) failures.add(`${lane}: unbounded scan on ${node['Relation Name'] ?? node['Node Type']}`);
  }
  // Root buffers are inclusive: summing all descendants double-counts I/O.
  const seek = sql.includes('> ($6, $7, $8)') || sql.includes('(observed_at, request_id) < ($5, $6)');
  plans.push({ lane, seek, ms: Number(match[1]), hit, read, locked, indexes, plan: root });
}

if (plans.length !== (log.match(/UPDATE conversation_projection_outbox SET/g) ?? []).length) {
  failures.add('incomplete auto_explain capture');
}
for (const lane of ['fifo', 'recent'] as const) {
  const samples = plans.filter(p => p.lane === lane);
  // Turns 0,4,...,28 visit both lanes. FIFO may also revisit a missed page.
  if (samples.length < 8) failures.add(`${lane}: incomplete visits`);
  if (!samples.some(p => p.locked === 1) || !samples.some(p => p.locked === 0)) {
    failures.add(`${lane}: missing successful or gated claim`);
  }
  console.log(JSON.stringify({ lane, samples: samples.length, max_ms: Math.max(...samples.map(p => p.ms)),
    max_shared_blocks: Math.max(...samples.map(p => p.hit + p.read)),
    max_shared_reads: Math.max(...samples.map(p => p.read)),
    locked_rows: samples.reduce((sum, p) => sum + p.locked, 0) }));
}
if (!plans.some(p => p.lane === 'fifo' && p.seek && p.locked === 1)) failures.add('missing FIFO seek');
if (plans.reduce((sum, p) => sum + p.locked, 0) !== 4) failures.add('expected four locked rows');
const observations = readFileSync(process.argv[3]!, 'utf8').match(/body_claim [a-z_0-9= ]+/g) ?? [];
if (!observations.includes('body_claim blocker_row_share=1 skipped=true reclaimed_after_unlock=true')) {
  failures.add('missing lock contention proof');
}
const result = { source: process.env.SOURCE_REVISION, failures: [...failures], observations, plans };
writeFileSync(process.argv[2]!, JSON.stringify(result, null, 2));
if (failures.size) {
  console.error(JSON.stringify(result.failures));
  process.exitCode = 1;
}
