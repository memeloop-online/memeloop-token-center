/** Only the isolated GHA fixture. Seed/list outside the measured product transport. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { activeIdentity, auditRoots } from './retirement-contract.ts';

const bucket = 'image-e2e-old';
const hash = (value: string) => createHash('sha256').update(value).digest('hex');
const file = (name: string) => join(process.env.RUNNER_TEMP!, `image-root-${name}`);

function s3(operation: string, ...args: string[]) {
  const result = spawnSync('aws', ['s3api', operation, '--endpoint-url', 'http://127.0.0.1:19000',
    '--region', 'us-east-1', '--bucket', bucket, '--no-paginate', '--output', 'json', ...args], {
    encoding: 'utf8', timeout: 15_000, maxBuffer: 2 ** 20,
    env: { PATH: process.env.PATH, AWS_EC2_METADATA_DISABLED: 'true', AWS_PAGER: '',
      AWS_ACCESS_KEY_ID: 'rustfs-test-fixture', AWS_SECRET_ACCESS_KEY: process.env.E2E_S3_PASSWORD,
      AWS_REQUEST_CHECKSUM_CALCULATION: 'when_required', AWS_MAX_ATTEMPTS: '1' },
  });
  assert(result.status === 0);
  return JSON.parse(result.stdout || '{}');
}

function inventory() {
  const entries: string[] = [];
  const tokens = new Set<string>();
  let token = '', bytes = 0;
  for (;;) {
    const page = s3('list-objects-v2', ...(token ? ['--continuation-token', token] : []));
    const objects = page.Contents ?? [];
    assert(Array.isArray(objects) && page.KeyCount === objects.length);
    for (const item of objects) {
      assert(typeof item.Key === 'string' && typeof item.ETag === 'string' && typeof item.LastModified === 'string');
      assert(Number.isSafeInteger(item.Size) && item.Size >= 0);
      bytes += item.Size;
      entries.push(JSON.stringify([item.Key, item.Size, item.ETag, item.LastModified]));
    }
    if (page.IsTruncated === false) break;
    token = page.NextContinuationToken;
    assert(page.IsTruncated === true && typeof token === 'string' && token && !tokens.has(token));
    tokens.add(token);
  }
  assert(Number.isSafeInteger(bytes));
  return { count: entries.length, bytes, digest: hash(JSON.stringify(entries.sort())) };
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
  const seed = process.argv[2] === 'seed';
  assert(seed || process.argv[2] === 'verify');
  if (seed) {
    s3('create-bucket');
    const marker = randomUUID();
    writeFileSync(file('marker'), marker, { mode: 0o600, flag: 'wx' });
    s3('put-object', '--key', `archive-primary/v1/fixture/${marker}`, '--body', file('marker'));
  }
  const marker = readFileSync(file('marker'), 'utf8');
  const list = inventory();
  s3('get-object', '--key', `archive-primary/v1/fixture/${marker}`, file(seed ? 'before' : 'after'));
  const intact = readFileSync(file(seed ? 'before' : 'after'), 'utf8') === marker;
  const stats = await meter();
  if (seed) {
    assert(intact && list.count === 1 && list.bytes === Buffer.byteLength(marker));
    assert(stats.oldWrites === 0 && stats.unclassified === 0 && stats.written === 0);
    writeFileSync(file('baseline'), JSON.stringify({ epoch: stats.epoch, list }), { mode: 0o600, flag: 'wx' });
    const rules = { version: 1, rules: [], defaults: { cas_backend_identity: activeIdentity, staging_backend_identity: activeIdentity } };
    appendFileSync(process.env.GITHUB_ENV!, `MTC_ARCHIVE_RESPONSE_WRITE_RULES=${JSON.stringify(rules)}\n`);
    console.log(JSON.stringify({ phase: 'root_seed', count: list.count, bytes: list.bytes }));
    return;
  }
  const before = JSON.parse(readFileSync(file('baseline'), 'utf8'));
  const observed = before.epoch === stats.epoch && stats.unclassified === 0;
  const unchanged = intact && before.list.digest === list.digest && before.list.count === list.count && before.list.bytes === list.bytes;
  console.log(JSON.stringify({ phase: 'root_inventory', count: list.count, bytes: list.bytes, unchanged,
    old_write_attempts: observed ? stats.oldWrites : null, historical_probes: stats.oldReads,
    transport: observed ? 'observed' : 'unknown' }));
  assert(observed && unchanged && stats.oldWrites === 0 && stats.oldReads > 0);
}

try { await main(); }
catch {
  console.error('Isolated root proof failed or unknown; no zero-write claim');
  process.exitCode = 1;
}
