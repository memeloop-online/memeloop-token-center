import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';

const canonical = 'conversation-canonical-test';
const multipart = 'rustfs_multipart_cas_promotion_and_restart_reconstruction';

function bucket(method: string, name = process.env.MTC_RUSTFS_TEST_BUCKET) {
  execFileSync('curl', [
    '--fail', '--silent', '--show-error', '--retry', '59', '--retry-delay', '2',
    '--retry-connrefused', '--retry-max-time', '120',
    '--aws-sigv4', 'aws:amz:us-east-1:s3',
    '--user', `${process.env.RUSTFS_ACCESS_KEY}:${process.env.RUSTFS_SECRET_KEY}`,
    '--request', method, `${process.env.MTC_RUSTFS_TEST_ENDPOINT}/${name}`,
  ], { stdio: ['ignore', 'ignore', 'inherit'] });
}

function test(args: string[], env = {}) {
  console.log('cargo test --locked', ...args);
  execFileSync('cargo', ['test', '--locked', ...args], { env: { ...process.env, ...env }, stdio: 'inherit' });
}

function ignored(name: string, env = {}) {
  test(['--lib', name, '--', '--ignored'], env);
}

export function compileTests() {
  test(['--no-run', '--lib', '--test', 'proxy_atomic_postgres']);
}

export async function beforeRestart() {
  bucket('PUT');
  bucket('PUT', canonical);
  test(['--lib', '--', '--test-threads=1', 'db::request_pool::tests',
    'archive::session_body_archive', 'db::requests::conversations::archive_readiness_tests']);
  ignored('actual_put_is_not_cancelled_when_ram_wakes_and_lost_ack_keeps_source');
  ignored('credited_spill_observation_distinguishes_workspace_pressure_from_put_ack');
  ignored('real_s3_small_spill_uses_one_put_and_large_boundary_keeps_multipart');
  ignored('real_s3_small_spill_lost_ack_retains_source_and_routes_both_backends');
  const recovery = spawn('cargo', ['test', '--locked', '--lib',
    'semantic_coverage_recovers_committed_archive_and_failed_put', '--', '--test-threads=1'],
    { stdio: ['ignore', 'pipe', 'inherit'] });
  const closed = once(recovery, 'close');
  let bothDatabases = false;
  for await (const line of createInterface({ input: recovery.stdout })) {
    console.log(line);
    bothDatabases ||= /\b2 passed; 0 failed/.test(line);
  }
  assert.equal((await closed)[0], 0);
  assert(bothDatabases, 'Expected SQLite and PostgreSQL recovery tests');
  test(['--test', 'proxy_atomic_postgres', 'postgres_proxy_conversation_content_wait_does_not_hold_session_lock']);
  ignored('training_cas_real_s3_configuration_and_reader');
  ignored('rustfs_archive_writes_canonical_cas_and_preserves_old_sources', { MTC_RUSTFS_TEST_CANONICAL_BUCKET: canonical });
  ignored(multipart);
}

export function afterRestart() {
  bucket('GET');
  ignored(multipart, { MTC_RUSTFS_RESTORE_ONLY: '1' });
  ignored('postgres_semantic_reference_external_read_and_source_token_contract');
  ignored('postgres_semantic_payload_v2_recovers_without_duplicate_finance');
}
