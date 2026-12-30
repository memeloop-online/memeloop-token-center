/** PG16 auto_explain from the isolated scheduler contract. Never emit the server log. */
import { readFileSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

type Plan = Record<string, any>;
function nodes(plan: Plan): Plan[] {
  return [plan, ...(plan.Plans ?? []).flatMap(nodes)];
}

function laneOf(sql: string) {
  if (sql.includes("set_config('statement_timeout'")) return 'budget';
  if (sql.includes('observed_at DESC, request_id DESC')) return 'recent';
  if (sql.includes('attempts = 0')) return 'fifo';
  if (sql.includes('attempts > 0')) return 'retry';
  if (sql.includes("statistics_outcome = 'session_body'")) return 'rebuild';
  return 'overflow';
}

const failures = new Set<string>();
const expected = {
  fifo: 'conversation_pending_due_idx', overflow: 'conversation_pending_due_idx',
  recent: 'conversation_pending_recent_idx', retry: 'conversation_pending_ordinary_retry_idx',
  rebuild: 'conversation_pending_rebuild_idx',
};
let poll = 0;
function summarize(record: Plan, ms: number) {
  const sql = String(record['Query Text']);
  const lane = laneOf(sql);
  if (lane === 'budget') poll++;
  else if (!sql.includes('UPDATE conversation_projection_outbox SET')) return;
  const root = record.Plan;
  const tree = nodes(root);
  const hit = root['Shared Hit Blocks'], read = root['Shared Read Blocks'];
  const locks = tree.filter(n => n['Node Type'] === 'LockRows');
  const locked = locks.reduce((sum, n) => sum + n['Actual Rows'] * n['Actual Loops'], 0);
  const indexes = tree.filter(n => n['Actual Loops'] > 0 && n['Index Name']).map(n => n['Index Name']);
  if (lane !== 'budget' && (!sql.includes('FOR UPDATE SKIP LOCKED') || !locks.length || !Number.isFinite(locked))) {
    failures.add(`${lane}: missing locking plan`);
  }
  if (!Number.isInteger(hit) || !Number.isInteger(read) || (lane !== 'budget' && hit + read <= 0)) {
    failures.add(`${lane}: missing buffers`);
  }
  if (lane !== 'budget' && !indexes.includes(expected[lane])) {
    failures.add(`${lane}: ordered index not executed`);
  }
  let maxScan = 0;
  // An ordered index walk filtering out the entire prefix is as bad as
  // a table scan. Allow one 128-row page plus loop-average rounding.
  for (const node of tree) {
    if (!node['Actual Loops'] || !/Scan$/.test(node['Node Type'])) continue;
    if (node['Node Type'] === 'Seq Scan') failures.add(`${lane}: sequential scan`);
    const visited = (node['Actual Rows'] + (node['Rows Removed by Filter'] ?? 0)
      + (node['Rows Removed by Index Recheck'] ?? 0)) * node['Actual Loops'];
    maxScan = Math.max(maxScan, visited);
    if (visited > 256) failures.add(`${lane}: unbounded scan on ${node['Relation Name'] ?? node['Node Type']}`);
  }
  // Root buffers are inclusive: summing all descendants double-counts I/O.
  const seek = sql.includes('> ($6, $7, $8)') || sql.includes('(observed_at, request_id) < ($5, $6)');
  const revisit = sql.includes('<= ($') || sql.includes('(observed_at, request_id) >= ($');
  const wal = root['WAL Bytes'], cost = root['Total Cost'];
  if (![ms, cost, wal].every(Number.isFinite)) failures.add(`${lane}: missing PG evidence`);
  return { poll, lane, seek, revisit, ms, cost, hit, read, locked, maxScan, indexes,
    dirtied: root['Shared Dirtied Blocks'], written: root['Shared Written Blocks'],
    tempRead: root['Temp Read Blocks'], tempWritten: root['Temp Written Blocks'], wal,
    readMs: root['I/O Read Time'] ?? root['Shared I/O Read Time'] ?? null,
    writeMs: root['I/O Write Time'] ?? root['Shared I/O Write Time'] ?? null };
}

// Thousands of plans: consume stderr a record at a time, discarding SQL,
// parameters and expressions. Only the outer JSON brace has this indent.
const plans: NonNullable<ReturnType<typeof summarize>>[] = [];
let record: string[] | undefined, indent = '', duration = 0, claims = 0;
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  if (line.includes('UPDATE conversation_projection_outbox SET')) claims++;
  const start = /duration: ([0-9.]+) ms\s+plan:\s*$/.exec(line);
  if (start) {
    if (record) failures.add('interrupted plan');
    record = [];
    duration = Number(start[1]);
  } else if (record) {
    if (!record.length) indent = line.match(/^\s*/)?.[0] ?? '';
    record.push(line);
    if (line !== `${indent}}`) continue;
    try {
      const summary = summarize(JSON.parse(record.join('\n')), duration);
      if (summary) plans.push(summary);
    } catch { failures.add('invalid plan record'); }
    record = undefined;
  }
}
if (record || plans.length !== claims + poll) {
  failures.add('incomplete auto_explain capture');
}
const log = readFileSync(process.argv[3]!, 'utf8');
const observations = log.match(/body_claim [a-z_0-9= ]+/g) ?? [];
const segments = observations.filter(s => s.startsWith('body_claim poll=')).map(s =>
  Object.fromEntries([...s.matchAll(/([a-z_]+)=(\d+)/g)].map(m => [m[1]!, Number(m[2])])));
const baseline = JSON.parse(readFileSync(process.argv[4]!, 'utf8'));
if (baseline.product !== 'ef8c3270033bd2ecd8ebef1039065d52c63fe79e'
    || baseline.source !== 'bc72c55788610ae0384b80280657cd9a0b720baa' || baseline.failures.length) {
  failures.add('wrong baseline');
}
// The production method returns only the last turn's leases. Cross-check
// that boundary against both independent PG markers and A's committed edges.
const rounds = segments.flatMap(s => Array.from({ length: s.turns! }, (_, i) => ({
  poll: s.poll! - s.turns! + i + 1, turn: s.turn! + i * s.slots!, slots: s.slots!,
  claimed: i + 1 === s.turns ? s.claimed! : 0,
})));
for (const s of segments) {
  const before = baseline.rounds[s.poll! - 1];
  if (!before || Object.keys(expected).some(lane => before[lane] !== s[lane])) {
    failures.add('forward cursor mismatch');
  }
}
if (rounds.length !== baseline.rounds.length || plans.length !== baseline.plans.length ||
    plans.some((p, i) => (['poll', 'lane', 'seek', 'revisit', 'locked'] as const)
      .some(key => p[key] !== baseline.plans[i][key]))) failures.add('different physical SQL schedule');
if (!rounds.length || poll !== rounds.length || !log.includes('test result: ok. 1 passed; 0 failed; 0 ignored;')) {
  failures.add('incomplete worker run');
}
const schedule = ['fifo', 'recent', 'retry', 'rebuild'];
const grouped = Map.groupBy(plans, p => p.poll);
for (const [i, round] of rounds.entries()) {
  const batch = grouped.get(i + 1) ?? [];
  const before = baseline.rounds[i];
  if (!before || before.turn !== round.turn || before.slots !== round.slots || before.claimed !== round.claimed) {
    failures.add('different lane budget or claim');
  }
  const lanes = new Set<string>(batch.map(p => p.lane));
  const required = Array.from({ length: round.slots! }, (_, n) => schedule[(round.turn! + n) % 4]!);
  if (round.claimed! < round.slots!) required.push('overflow');
  if (round.poll !== i + 1 || batch[0]?.lane !== 'budget' || required.some(lane => !lanes.has(lane))
      || round.claimed !== batch.reduce((n, p) => n + p.locked, 0)) {
    failures.add('missing or misaligned claim statement');
  }
}
function timing(times: number[]) {
  times.sort((a, b) => a - b);
  return { count: times.length, totalMs: times.reduce((a, b) => a + b, 0),
    p50Ms: times[Math.ceil(times.length * .5) - 1], p95Ms: times[Math.ceil(times.length * .95) - 1],
    maxMs: times.at(-1) };
}
for (const lane of ['budget', ...Object.keys(expected)]) {
  const samples = plans.filter(p => p.lane === lane);
  if (!samples.length || (lane !== 'budget' && (!samples.some(p => p.seek) || !samples.some(p => p.revisit)))) {
    failures.add(`${lane}: incomplete visits`);
  }
  console.log(JSON.stringify({ lane, ...timing(samples.map(p => p.ms)),
    hits: samples.reduce((n, p) => n + p.hit, 0), reads: samples.reduce((n, p) => n + p.read, 0),
    walBytes: samples.reduce((n, p) => n + p.wal, 0),
    max_shared_blocks: Math.max(...samples.map(p => p.hit + p.read)),
    max_shared_reads: Math.max(...samples.map(p => p.read)),
    locked_rows: samples.reduce((sum, p) => sum + p.locked, 0) }));
}
if (plans.reduce((sum, p) => sum + p.locked, 0) !== 3) failures.add('expected three locked rows');
const milestones = observations.filter(s => !s.startsWith('body_claim poll='));
for (const s of milestones) console.log(s);
const samples = [];
for (const name of ['old', 'new', 'late']) {
  const completion = (lines: string[]) => lines.find(s => s.startsWith(`body_claim completed=${name} `));
  const a = completion(baseline.milestones);
  const b = completion(milestones);
  const index = Number(b?.match(/poll=(\d+)/)?.[1]);
  const emptyA = Number(a?.match(/empty=(\d+)/)?.[1]);
  const emptyB = Number(b?.match(/empty=(\d+)/)?.[1]);
  if (index !== Number(a?.match(/poll=(\d+)/)?.[1]) || !(emptyB <= emptyA)) {
    failures.add(`changed ${name} claim order or delayed completion`);
  }
  samples.push({ name, physical: index, emptyA, emptyB });
  const hits = grouped.get(index)?.filter(p => p.locked > 0) ?? [];
  const ok = hits.some(p => name === 'old' ? (p.lane === 'fifo' || p.lane === 'overflow') && p.seek
    : p.lane === 'recent' && (name === 'late' ? p.revisit : p.seek && !p.revisit));
  if (!ok) failures.add(`missing ${name} claim path`);
}
const worker = { ...timing(segments.map(s => s.us! / 1000)), empty: segments.filter(s => !s.claimed).length };
const sqlCosts = (rows: typeof plans) => ({
  ...timing(rows.filter(p => p.lane !== 'budget').map(p => p.ms)),
  reads: rows.reduce((n, p) => n + p.read, 0), hits: rows.reduce((n, p) => n + p.hit, 0),
});
const comparison = { samples, physical: rounds.length, emptyA: baseline.worker.empty, emptyB: worker.empty,
  elapsedClaimMsA: baseline.worker.totalMs, elapsedClaimMsB: worker.totalMs,
  sqlA: sqlCosts(baseline.plans), sqlB: sqlCosts(plans) };
if (worker.empty >= baseline.worker.empty) failures.add('no reduction in empty waits');
console.log(JSON.stringify({ worker, comparison }));
const result = { product: process.env.PRODUCT_REVISION, source: process.env.SOURCE_REVISION,
  failures: [...failures], worker, milestones, segments, rounds, plans, comparison };
writeFileSync(process.argv[2]!, JSON.stringify(result));
if (failures.size) {
  console.error(JSON.stringify(result.failures));
  process.exitCode = 1;
}
