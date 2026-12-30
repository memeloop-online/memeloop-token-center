// Disposable empty GHA fixture only: reuse the normal installation/proof CLI.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
const image = process.env.E2E_HISTORY_IMAGE === '1';
if (image) assert.equal(process.env.GITHUB_ACTIONS, 'true');
const run = (...args: string[]) => {
  const command = ['request-history', ...args];
  if (image) {
    return execFileSync('docker', ['exec', 'image-e2e-service', '/usr/local/bin/memeloop-token-center', ...command], {stdio:'inherit'});
  }
  return execFileSync(process.env.E2E_BINARY!, command, {stdio:'inherit'});
};
const sql = (query: string) => execFileSync('psql', ['-h','127.0.0.1','-U','token_center','-d','token_center_test','-Atc',query], {encoding:'utf8',env:{...process.env,PGPASSWORD:process.env.E2E_PG_PASSWORD}}).trim();
assert.equal(sql('SELECT count(*) FROM request_records'), '0', 'installer is restricted to an empty fixture');
run('start');
// Complete the existing installation checkpoints only in this proven-empty DB.
run('backfill','--page-size','16');
assert.equal(sql("SELECT count(*) FROM request_history_backfill WHERE done=0"),'0');
run('drain','--page-size','16');
const owner = randomUUID();
run('baseline-source','--owner',owner,'--page-size','16','--max-seconds','120');
const epoch = sql('SELECT epoch FROM request_history_delivery_control WHERE id=1');
assert.match(epoch,/^\d+$/);
run('resume-delivery','--owner',owner,'--epoch',epoch);
run('verify');
assert.equal(sql("SELECT CASE WHEN verified_revision IS NOT NULL AND (verification_json::jsonb->>'cutover_ready')='true' THEN 1 ELSE 0 END FROM request_history_state WHERE id=1"),'1','normal verification must persist a cutover-ready receipt');
if (image && process.env.IMAGE_READER_HANDOFF === 'true') {
  assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'), 'shadow');
  console.log(JSON.stringify({fixture_installation:'empty_pg_shadow',capture:'normal',baseline:'proved',reader:'shadow'}));
  process.exit(0);
}
run('switch');
assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'), 'clickhouse');
console.log(JSON.stringify({fixture_installation:'empty_pg_clickhouse_reader',capture:'normal',baseline:'proved',reader:'clickhouse'}));
