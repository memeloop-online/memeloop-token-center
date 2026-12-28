/** Only the isolated GHA fixture. Seed/list outside the measured product transport. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { activeIdentity, auditRoots, backendIdentity } from './retirement-contract.ts';
import { buckets, nodeInventory, placement, stores, type Store } from './root-layout.ts';

const rules = { version: 1, rules: [], defaults: {
  cas_backend_identity: activeIdentity, staging_backend_identity: backendIdentity(buckets.staging),
} };
const hash = (value: string) => createHash('sha256').update(value).digest('hex');
const file = (name: string) => join(process.env.RUNNER_TEMP!, `image-root-${name}`);

function s3(role: Store, operation: string, ...args: string[]) {
  // Seed and inventory out of band; exercise the measured listener for GET.
  const port = operation === 'get-object' ? 19001 : 19000;
  const result = spawnSync('aws', ['s3api', operation, '--endpoint-url', `http://127.0.0.1:${port}`,
    '--region', 'us-east-1', '--bucket', buckets[role], '--no-paginate', '--output', 'json', ...args], {
    encoding: 'utf8', timeout: 15_000, maxBuffer: 2 ** 20,
    env: { PATH: process.env.PATH, AWS_EC2_METADATA_DISABLED: 'true', AWS_PAGER: '',
      AWS_ACCESS_KEY_ID: 'rustfs-test-fixture', AWS_SECRET_ACCESS_KEY: process.env.E2E_S3_PASSWORD,
      AWS_REQUEST_CHECKSUM_CALCULATION: 'when_required', AWS_MAX_ATTEMPTS: '1' },
  });
  assert(result.status === 0);
  return JSON.parse(result.stdout || '{}');
}

function inventory(role: Store) {
  const entries: string[] = [];
  const tokens = new Set<string>();
  const keys = new Set<string>();
  const classes: Record<string, number> = {};
  let token = '', bytes = 0;
  for (;;) {
    const page = s3(role, 'list-objects-v2', '--max-keys', '500', ...(token ? ['--continuation-token', token] : []));
    const objects = page.Contents ?? [];
    assert(Array.isArray(objects) && page.KeyCount === objects.length);
    for (const item of objects) {
      assert(typeof item.Key === 'string' && typeof item.ETag === 'string' && typeof item.LastModified === 'string');
      assert(Number.isSafeInteger(item.Size) && item.Size >= 0);
      assert(!keys.has(item.Key));
      keys.add(item.Key);
      const kind = placement(item.Key);
      classes[kind] = (classes[kind] ?? 0) + 1;
      bytes += item.Size;
      entries.push(JSON.stringify([item.Key, item.Size, item.ETag, item.LastModified]));
    }
    if (page.IsTruncated === false) break;
    token = page.NextContinuationToken;
    assert(page.IsTruncated === true && typeof token === 'string' && token && !tokens.has(token));
    tokens.add(token);
  }
  assert(Number.isSafeInteger(bytes));
  return { count: entries.length, bytes, pages: tokens.size + 1, classes, digest: hash(JSON.stringify(entries.sort())),
    nodeDigest: nodeInventory([...keys].filter(key => placement(key) === 'semanticNode')) };
}

function checkConfiguration() {
  const expected = new Map([['MTC_ARCHIVE_BACKEND', 's3'], ['MTC_ARCHIVE_RESPONSE_WRITE_RULES', JSON.stringify(rules)]]);
  const prefixes = { legacy: 'MTC_S3', active: 'MTC_ARCHIVE_OBJECT_S3',
    historical: 'MTC_ARCHIVE_HISTORICAL_OBJECT_S3', staging: 'MTC_ARCHIVE_STAGING_S3' };
  for (const role of stores) {
    const prefix = prefixes[role];
    expected.set(`${prefix}_ENDPOINT`, 'http://127.0.0.1:19001');
    expected.set(`${prefix}_BUCKET`, buckets[role]);
    expected.set(`${prefix}_REGION`, 'us-east-1');
    expected.set(`${prefix}_ALLOW_HTTP`, 'true');
  }
  // Only project explicitly non-secret configuration; never log env values.
  const filter = [...expected.keys()].map(key => `(eq (index (split . "=") 0) "${key}")`).join(' ');
  const format = `{{range .Config.Env}}{{if or ${filter}}}{{println .}}{{end}}{{end}}`;
  const result = spawnSync('docker', ['inspect', '--format', format, 'image-e2e-service'],
    { encoding: 'utf8', timeout: 5000 });
  assert(result.status === 0);
  const lines = result.stdout.trim().split('\n');
  assert(lines.length === expected.size && [...expected].every(([key, value]) => lines.includes(`${key}=${value}`)));
  console.log(JSON.stringify({ phase: 'root_configuration', matched: true, stores: stores.length }));
}

async function meter() {
  const response = await fetch('http://127.0.0.1:19001/__test__/roots', { signal: AbortSignal.timeout(3000) });
  assert(response.ok);
  const result = await response.json();
  assert(typeof result.epoch === 'string' && result.epoch.length === 36);
  return result;
}

async function main() {
  assert(auditRoots && process.env.RUNNER_TEMP && process.env.E2E_S3_PASSWORD);
  if (process.argv[2] === 'config') return checkConfiguration();
  const seed = process.argv[2] === 'seed';
  assert(seed || process.argv[2] === 'verify');
  const lists = {} as Record<Store, ReturnType<typeof inventory>>;
  for (const role of stores) {
    const source = file(`${role}-marker`);
    if (seed) {
      if (role !== 'active') s3(role, 'create-bucket');
      writeFileSync(source, randomUUID(), { mode: 0o600, flag: 'wx' });
    }
    const marker = readFileSync(source, 'utf8');
    const prefix = role === 'historical' || role === 'active' ? 'archive-primary/v1/' : '';
    const key = `${prefix}fixture/${marker}`;
    if (seed) s3(role, 'put-object', '--key', key, '--body', source);
    const list = lists[role] = inventory(role);
    const destination = file(`${role}-${seed ? 'before' : 'after'}`);
    s3(role, 'get-object', '--key', key, destination);
    assert(readFileSync(destination, 'utf8') === marker && list.classes.marker === 1);
    if (seed) assert(list.count === 1 && list.bytes === Buffer.byteLength(marker));
    console.log(JSON.stringify({ phase: seed ? 'root_seed' : 'root_list', role, count: list.count,
      bytes: list.bytes, pages: list.pages, classes: list.classes, marker_read: true }));
  }
  const stats = await meter();
  const classified = stats.unclassified === 0 && stores.every(s => stats.traffic[s].markers === (seed ? 1 : 2));
  if (seed) {
    assert(classified && stores.every(s => stats.traffic[s].writes === 0));
    writeFileSync(file('baseline'), JSON.stringify({ epoch: stats.epoch, lists }), { mode: 0o600, flag: 'wx' });
    appendFileSync(process.env.GITHUB_ENV!, `MTC_ARCHIVE_RESPONSE_WRITE_RULES=${JSON.stringify(rules)}\n`);
    return;
  }
  const before = JSON.parse(readFileSync(file('baseline'), 'utf8'));
  const observed = before.epoch === stats.epoch && classified;
  let passed = observed && stats.misplaced === 0;
  for (const role of stores) {
    const list = lists[role], initial = before.lists[role], traffic = stats.traffic[role];
    const frozen = role === 'historical' || role === 'legacy';
    const unchanged = initial.digest === list.digest && initial.count === list.count && initial.bytes === list.bytes;
    console.log(JSON.stringify({ phase: 'root_inventory', role, count: list.count, bytes: list.bytes, unchanged,
      old_write_attempts: observed && frozen ? traffic.writes : null, historical_probes: stats.oldReads,
      transport: observed ? 'observed' : 'unknown', attempts: traffic.attempts, stored: traffic.stored,
      product_reads: traffic.reads, misplaced: stats.misplaced }));
    if (frozen) passed &&= unchanged && traffic.writes === 0 && traffic.reads > 0;
    passed &&= !list.classes.other && !list.classes.unqualified;
    if (role === 'active') {
      const matched = list.nodeDigest === stats.nodeDigest && list.classes.semanticNode === stats.nodeReads;
      console.log(JSON.stringify({ phase: 'root_semantic_nodes', written: stats.nodeWrites,
        read_after_write: stats.nodeReads, inventory_matches: matched }));
      passed &&= matched && stats.nodeWrites > 0 && stats.nodeReads === stats.nodeWrites && traffic.stored.semanticNode > 0;
    } else passed &&= !list.classes.semanticNode;
  }
  const { active, staging } = stats.traffic;
  assert(passed && active.stored.cas > 0 && active.stored.primary > 0 && staging.stored.staging > 0);
}

try { await main(); }
catch {
  console.error('Isolated root proof failed or unknown; no zero-write claim');
  process.exitCode = 1;
}
