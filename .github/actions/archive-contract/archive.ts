import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';

const canonical = 'conversation-canonical-test';
const multipart = 'rustfs_multipart_cas_promotion_and_restart_reconstruction';
const suite = process.env.ARCHIVE_SUITE ?? 'standalone';
assert(['standalone', 'lib', 'full'].includes(suite));

function bucket(method: string, name = process.env.MTC_RUSTFS_TEST_BUCKET) {
  execFileSync('curl', [
    '--fail', '--silent', '--show-error', '--retry', '59', '--retry-delay', '2',
    '--retry-connrefused', '--retry-max-time', '120',
    '--aws-sigv4', 'aws:amz:us-east-1:s3',
    '--user', `${process.env.RUSTFS_ACCESS_KEY}:${process.env.RUSTFS_SECRET_KEY}`,
    '--request', method, `${process.env.MTC_RUSTFS_TEST_ENDPOINT}/${name}`,
  ], { stdio: ['ignore', 'ignore', 'inherit'] });
}

function ignored(names: string[], env = {}) {
  const features = suite === 'standalone' ? [] : ['--all-features'];
  const args = ['test', '--locked', ...features, '--lib', '--', '--ignored', '--test-threads=1',
    '--color=never', '--format=pretty', ...names];
  const result = spawnSync('cargo', args, { env: { ...process.env, ...env }, encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'] });
  if (result.error) throw result.error;
  process.stdout.write(result.stdout);
  assert.equal(result.status, 0);
  const passed = [...result.stdout.matchAll(/^test .*::(\w+) \.\.\. ok$/gm)].map(match => match[1]);
  assert.deepEqual(passed.sort(), [...names].sort(), 'Expected each RustFS case to run once');
}

export function compileTests() {
  execFileSync('cargo', ['test', '--locked', '--no-run', '--lib', '--test', 'proxy_atomic_postgres'], { stdio: 'inherit' });
}

async function serializedArchiveTests() {
  // Both recovery tests already run in this group. Require each named pass
  // here rather than accepting two arbitrary passes from a second Cargo run.
  const group = 'db::requests::conversations::archive_readiness_tests';
  const recovery = 'semantic_coverage_recovers_committed_archive_and_failed_put';
  const expected = ['postgres', 'sqlite'].map(db => `test ${group}::${db}_${recovery} ... ok`);
  const args = ['test', '--locked', '--lib', '--', '--test-threads=1', '--color=never', '--format=pretty',
    'db::request_pool::tests', 'archive::session_body_archive', group];
  console.log('cargo', ...args);
  const suite = spawn('cargo', args,
    { stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(suite, 'close');
  const passed: string[] = [];
  let clean = false;
  for await (const line of createInterface({ input: suite.stdout })) {
    console.log(line);
    clean ||= /^test result: ok\. \d+ passed; 0 failed;/.test(line);
    if (line.startsWith('test ') && line.includes(recovery)) passed.push(line);
  }
  assert.equal((await closed)[0], 0);
  assert(clean, 'Expected a successful serialized archive suite');
  assert.deepEqual(passed.sort(), expected, 'Expected one PostgreSQL and one SQLite recovery pass');
}

export async function beforeRestart() {
  bucket('PUT');
  bucket('PUT', canonical);
  if (suite === 'standalone') await serializedArchiveTests();
  ignored([
    'actual_put_is_not_cancelled_when_ram_wakes_and_lost_ack_keeps_source',
    'credited_spill_observation_distinguishes_workspace_pressure_from_put_ack',
    'real_s3_small_spill_uses_one_put_and_large_boundary_keeps_multipart',
    'real_s3_small_spill_lost_ack_retains_source_and_routes_both_backends',
    'training_cas_real_s3_configuration_and_reader',
  ]);
  if (suite !== 'full') {
    execFileSync('cargo', ['test', '--locked', ...(suite === 'lib' ? ['--all-features'] : []),
      '--test', 'proxy_atomic_postgres', 'postgres_proxy_conversation_content_wait_does_not_hold_session_lock'], { stdio: 'inherit' });
  }
  ignored(['rustfs_archive_writes_canonical_cas_and_preserves_old_sources'], { MTC_RUSTFS_TEST_CANONICAL_BUCKET: canonical });
  ignored([multipart]);
}

export function afterRestart() {
  bucket('GET');
  ignored([multipart], { MTC_RUSTFS_RESTORE_ONLY: '1' });
  ignored(['postgres_semantic_reference_external_read_and_source_token_contract',
    'postgres_semantic_payload_v2_recovers_without_duplicate_finance']);
}
