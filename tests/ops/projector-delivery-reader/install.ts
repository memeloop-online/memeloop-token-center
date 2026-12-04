// Disposable empty GHA fixture only: reuse the normal installation/proof CLI.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
const binary = process.env.E2E_BINARY!;
const run = (...args: string[]) => execFileSync(binary, ['request-history', ...args], {stdio:'inherit'});
const sql = (query: string) => execFileSync('psql', ['-h','127.0.0.1','-U','token_center','-d','token_center_test','-Atc',query], {encoding:'utf8',env:{...process.env,PGPASSWORD:process.env.E2E_PG_PASSWORD}}).trim();
assert.equal(sql('SELECT count(*) FROM request_records'), '0', 'installer is restricted to an empty fixture');
run('start');
run('drain','--page-size','16');
const owner = randomUUID();
run('baseline-source','--owner',owner,'--page-size','16','--max-seconds','120');
const epoch = sql('SELECT epoch FROM request_history_delivery_control WHERE id=1');
assert.match(epoch,/^\d+$/);
run('resume-delivery','--owner',owner,'--epoch',epoch);
run('switch');
assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'), 'clickhouse');
console.log(JSON.stringify({fixture_installation:'empty_pg_clickhouse_reader',capture:'normal',baseline:'proved',reader:'clickhouse'}));
