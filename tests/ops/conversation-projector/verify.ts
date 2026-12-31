import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { client, decode, object, keyPolicy, segment, verifyStream } from '../image-e2e/image-contract.ts';

const token = process.env.E2E_SERVICE_TOKEN!;
const control = client('http://127.0.0.1:18081', token);
const gateway = client('http://127.0.0.1:18080', token);
const nonce = randomUUID().replaceAll('-', '');
const tenant = `projector-${nonce}`, model = `${tenant}-model`, session = `${tenant}-session`;
const combined = process.env.E2E_COMBINED_HISTORY === '1';
const sql = (query: string) => combined
  ? execFileSync('psql', ['-h','127.0.0.1','-U','token_center','-d','token_center_test','-Atc',query], {encoding:'utf8',env:{...process.env,PGPASSWORD:process.env.E2E_PG_PASSWORD}}).trim()
  : execFileSync('docker', ['exec', '--env', `PGPASSWORD=${process.env.E2E_PG_PASSWORD}`, 'image-e2e-postgres', 'psql', '-U', 'token_center', '-d', 'token_center_test', '-Atc', query], { encoding: 'utf8' }).trim();
let delivery: ReturnType<typeof spawn> | undefined;
function startDelivery() {
  delivery = spawn(process.env.E2E_BINARY!, ['request-history','deliver-incremental','--enabled','--page-size','16'], {env:process.env,stdio:['ignore','inherit','inherit']});
}
async function stopDelivery() {
  const active = delivery; assert(active);
  active.kill('SIGINT');
  await Promise.race([new Promise<void>((resolve,reject) => active.once('exit',code => code === 0 ? resolve() : reject(new Error(`delivery exit ${code}`)))), delay(35_000).then(() => {throw new Error('delivery shutdown deadline');})]);
}

const upstream = await control.post('/internal/v1/upstreams', { tenant_external_id: tenant, name: model, driver: 'http-json', config: { base_url: 'http://127.0.0.1:18082/scenario/normal', network_scope: 'private' }, credential: { type: 'none' } });
const route = await control.post('/internal/v1/model-routes', { tenant_external_id: tenant, public_model: model, upstream_account_ids: [upstream.id], upstream_model: model, protocol: 'openai', priority: 0, custom_model_confirmed: true });
await control.post(`/internal/v1/prices/USD/${model}`, { input_per_million: '0.01', output_per_million: '0.02' });
const policy = { ...keyPolicy, max_concurrency: 4, tokens_per_minute: 1000000, enforcement_mode: 'prepaid' };
const issued = await control.post('/internal/v1/keys', { tenant_external_id: tenant, principal_external_id: tenant, alias: 'synthetic projector', currency: 'USD', initial_balance: '100', route_ids: [route.id], policy });
const other = await control.post('/internal/v1/keys', { tenant_external_id: `other-${nonce}`, principal_external_id: `other-${nonce}`, alias: 'other', currency: 'USD', initial_balance: '100', route_ids: [], policy });
const question = `synthetic text ${nonce}`;
const turns = [
  [{ role: 'user', content: question }],
  [{ role: 'user', content: question }, { role: 'assistant', content: 'synthetic answer' }, { role: 'user', content: [{ type: 'text', text: `synthetic image ${nonce}` }, { type: 'image_url', image_url: { url: `data:image/png;base64,${Buffer.from('synthetic-media').toString('base64')}` } }] }],
];
const ids: string[] = [];
const expectedAnswers: string[] = [];
const expectedWires: Buffer[] = [];
async function clickHouseNativeCount() {
  const endpoint = new URL(process.env.MTC_REQUEST_HISTORY_URL!);
  assert.equal(endpoint.hostname,'127.0.0.1','joint proof is restricted to the disposable loopback ClickHouse');
  const response = await fetch(endpoint,{method:'POST',body:`SELECT count() FROM request_history_v1 FINAL WHERE source='native' AND deleted=0 AND request_id IN ('${ids.join("','")}') FORMAT TabSeparated`});
  assert.equal(response.status,200);
  return (await response.text()).trim();
}
for (const messages of turns) {
  const response = await fetch('http://127.0.0.1:18080/v1/chat/completions', { method: 'POST', headers: { authorization: `Bearer ${issued.key}`, 'content-type': 'application/json', 'x-mtc-conversation-id': session }, body: JSON.stringify({ model, messages, stream: true, max_tokens: 1, benchmark: { mode: 'stream', bytes: 4096, chunk_bytes: 4096, delay_ms: 0 } }), signal: AbortSignal.timeout(60_000) });
  if (response.status !== 200) throw new Error(`synthetic gateway status ${response.status}: ${await response.text()}`);
  assert.equal(response.status, 200);
  const body = Buffer.from(await response.arrayBuffer());
  verifyStream(body);
  expectedWires.push(body);
  expectedAnswers.push(decode(body).split(/\r?\n/).filter(line => line.startsWith('data: ') && line !== 'data: [DONE]').map(line => JSON.parse(line.slice(6))).flatMap(frame => (frame.choices ?? []).map((choice: any) => choice.delta?.content ?? '')).join(''));
  assert(expectedAnswers.at(-1)!.trim().length > 0);
  const id = response.headers.get('x-mtc-request-id')!;
  assert.match(id, /^[0-9a-f-]{36}$/); ids.push(id);
}
// Both complete responses returned while the archive worker was absent.
assert.equal(new Set(ids).size, 2);
const scope = `request_id IN ('${ids.join("','")}')`;
async function waitForBoth(query: string, label: string) {
  for (let attempt = 0; attempt < 100; attempt++) {
    if (sql(query) === '2') return;
    await delay(250);
  }
  assert.equal(sql(query), '2', label);
}
// SSE EOF can precede the asynchronous settlement commit.
await waitForBoth(`SELECT count(DISTINCT request_id) FROM terminal_projection_outbox
  WHERE ${scope} AND completed_at IS NOT NULL`, 'both terminal receipts must commit');
assert.equal(sql(`SELECT count(*) FROM conversation_observations WHERE request_id IN ('${ids.join("','")}')`), '0');
const pendingTerminals = () => sql(`SELECT count(*) FROM (
  SELECT request_id FROM proxy_operational_terminals WHERE finished_event_pending=1
  UNION SELECT id FROM request_record_locators WHERE finished_event_envelope_json IS NOT NULL
) pending WHERE request_id IN ('${ids.join("','")}')`);
const deferred = process.env.MTC_DEFERRED_REQUEST_EVENTS === 'terminal';
if (deferred) {
  assert.equal(pendingTerminals(), '2', 'both requests should start with deferred completion events');
}
function eventSnapshot() {
  return ids.map(id => {
    const events: [string, string][] = JSON.parse(sql(`SELECT json_agg(
      json_build_array(event_kind,event_id) ORDER BY event_at,event_id)
      FROM request_events WHERE request_id='${id}'
      AND event_kind IN ('started','finished','projected')`));
    // Finance and semantic archive each publish one projected notification.
    assert.deepEqual(events.map(([kind]) => kind), ['started','finished','projected','projected'], id);
    assert.equal(new Set(events.map(([, eventId]) => eventId)).size, 4, id);
    return events;
  });
}
const laneSnapshot = () => sql("SELECT 'metered',count(*),coalesce(sum(attempts),0) FROM metered_usage_projection_outbox UNION ALL SELECT 'plugin',count(*),coalesce(sum(consecutive_failures),0) FROM plugin_service_data_snapshots");
sql("INSERT INTO plugin_service_data_snapshots (runtime_revision,plugin_id,endpoint_id,endpoint_revision,next_attempt_at) VALUES (0,'unrelated-fixture','pending','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',0)");
const untouched = laneSnapshot();
let projector: ReturnType<typeof spawn> | undefined;
function start() {
  projector = spawn(process.env.E2E_BINARY!, ['serve', '--role', 'conversation-projector'], { env: { ...process.env, MTC_LISTEN: '127.0.0.1:18083', MTC_RUN_MIGRATIONS_ON_START: 'false', MTC_PLUGIN_DIR: '/synthetic-unavailable-plugin-root', MTC_PLUGIN_INVENTORY_FILE: '/synthetic-unavailable-inventory.json' }, stdio: ['ignore', 'inherit', 'inherit'] });
}
async function stop() {
  const active = projector;
  assert(active, 'projector has not been started');
  active.kill('SIGTERM');
  await Promise.race([new Promise<void>((resolve, reject) => active.once('exit', (code) => code === 0 ? resolve() : reject(new Error(`projector exit ${code}`)))), delay(35_000).then(() => { throw new Error('projector shutdown timed out'); })]);
}
// The receipt may still name the original staging object. The consumer follows
// the durable raw-capture marker to CAS; gate that exact published CAS object.
const tenantId = sql(`SELECT tenant_id FROM request_records WHERE id='${ids[0]}'`);
assert.match(tenantId,/^[0-9a-f-]{36}$/);
let slowObject = '';
for (let attempt = 0; attempt < 60; attempt++) {
  try {
    const raw = execFileSync('curl', ['--config', '-', '--fail', '--silent', '--aws-sigv4', 'aws:amz:us-east-1:s3', `http://127.0.0.1:19001/image-e2e/tenants/${tenantId}/raw/v1/${ids[0]}/request.json`], { input: `user = "rustfs-test-fixture:${process.env.E2E_S3_PASSWORD}"\n`, encoding: 'utf8', stdio: ['pipe','pipe','pipe'] });
    slowObject = JSON.parse(raw).object_locator;
    if (slowObject) break;
  } catch {}
  await delay(500);
}
assert(slowObject && slowObject.startsWith(`tenants/${tenantId}/cas/`));
assert.equal((await fetch(`http://127.0.0.1:19001/__slow__/arm/${encodeURIComponent(`/image-e2e/${slowObject}`)}`)).status, 204);
const slowStatus = async () => (await fetch('http://127.0.0.1:19001/__slow__/status')).json();
async function startBehindEventFence() {
  assert(combined, 'cursor fence needs the isolated PostgreSQL service');
  assert.equal(sql(`SELECT count(*) FROM request_stats_facts WHERE ${scope}`), '0');
  // Same two-int transaction lock as db/requests/lifecycle.rs. Keep stdin
  // open until both facts commit; a dead test cannot retain the lock.
  const cursor = spawn('psql', ['-XqAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
    '-U', 'token_center', '-d', 'token_center_test'], {
    env: {...process.env, PGPASSWORD:process.env.E2E_PG_PASSWORD, PGAPPNAME:tenant},
    stdio:['pipe','ignore','inherit'],
  });
  const exited = once(cursor, 'exit');
  const namespace = 0x4d54_4345;
  const held = () => sql(`SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING(pid)
    WHERE a.application_name='${tenant}' AND l.locktype='advisory' AND l.granted
      AND l.classid=${namespace} AND l.objid=1 AND l.objsubid=2`);
  try {
    cursor.stdin.write(`BEGIN; SET LOCAL lock_timeout='5s';
      SET LOCAL idle_in_transaction_session_timeout='60s';
      SELECT pg_advisory_xact_lock(${namespace},1);\n`);
    for (let n=0; n<60 && held() !== '1' && cursor.exitCode === null; n++) await delay(100);
    assert.equal(held(), '1', 'failed to acquire the event cursor');
    start();
    await waitForBoth(`SELECT count(DISTINCT t.request_id) FROM terminal_projection_outbox t
      JOIN request_stats_facts f USING(request_id,tenant_id,key_id,created_at)
      WHERE ${scope} AND t.statistics_outcome='applied' AND t.projected_at IS NULL
        AND f.cost_micros=t.cost_micros AND f.input_tokens=t.input_tokens AND f.output_tokens=t.output_tokens`,
      'both usage facts must commit independently of the blocked event cursor');
    assert.equal(pendingTerminals(), '2');
    assert.equal(sql(`SELECT count(*) FROM request_events WHERE ${scope} AND event_kind IN ('finished','projected')`), '0');
    assert.equal(sql(`SELECT count(*) FROM conversation_projection_outbox WHERE ${scope} AND projected_at IS NOT NULL`), '0');
    assert.equal(sql(`SELECT count(*) FROM conversation_observations WHERE ${scope}`), '0');
    assert.equal((await slowStatus()).entered, 0, 'body GET crossed the event fence');
    assert.equal(held(), '1');
  } finally {
    cursor.stdin.end('ROLLBACK;\n');
    assert.equal((await exited)[0], 0, 'cursor holder failed');
  }
}
try {
  if (deferred) await startBehindEventFence();
  else start();
  let slowEntered = false, smallCompletedWhileSlow = false;
  for (let attempt = 0; attempt < 55; attempt++) {
    assert.equal(projector?.exitCode, null, 'dedicated role bootstrap or process failed');
    const status = await slowStatus();
    slowEntered ||= status.entered === 1;
    if (!smallCompletedWhileSlow && status.entered === 1 && status.completed === 0
        && sql(`SELECT count(*) FROM conversation_projection_outbox WHERE request_id='${ids[1]}' AND projected_at IS NOT NULL`) === '1') {
      // The slow request has committed finance but cannot yet publish its body.
      const prefix = sql(`SELECT event_id FROM request_events WHERE request_id='${ids[0]}' AND event_kind='projected'`);
      if ((await slowStatus()).completed === 0) {
        assert.match(prefix, /^[0-9a-f-]{36}$/, 'exactly one financial event before body completion');
        smallCompletedWhileSlow = true;
      }
    }
    if (status.completed === 1) break;
    await delay(1000);
  }
  const finalStatus = await slowStatus();
  assert(slowEntered && smallCompletedWhileSlow, `small object must progress while selected slow object remains in flight: ${JSON.stringify({slowEntered,smallCompletedWhileSlow,finalStatus})}`);
  assert.equal(finalStatus.completed,1, 'slow real-object GET must finish exactly once');
  // The proxy observes HTTP finish before the consumer commits its transaction.
  await waitForBoth(`SELECT count(DISTINCT request_id) FROM conversation_projection_outbox
    WHERE ${scope} AND projected_at IS NOT NULL AND statistics_outcome='session_body'`,
    'both semantic projections must commit before history delivery');
  assert.equal(pendingTerminals(), '0', 'projector must drain completion events without a broad Worker');
  const eventsBefore = eventSnapshot();
  if (combined) {
    assert.equal(sql('SELECT mode FROM request_history_state WHERE id=1'),'clickhouse');
    assert.equal(sql(`SELECT count(*) FROM conversation_projection_outbox WHERE request_id IN ('${ids.join("','")}') AND projected_at IS NOT NULL`),'2');
    const pendingCluster = sql(`SELECT DISTINCT conversation_cluster_id FROM request_records WHERE id IN ('${ids.join("','")}')`);
    assert.match(pendingCluster,/^[0-9a-f-]{36}$/);
    // PG may expose the session directory before CH has any request snapshots.
    const beforeDelivery = object((await gateway.request(`/self/v1/sessions/${segment(pendingCluster)}`,'GET',undefined,issued.key)).raw);
    assert.equal(beforeDelivery.session_id,pendingCluster);
    assert.equal(beforeDelivery.requests.filter((row:any)=>ids.includes(row.request_id)).length,0,'installed ClickHouse detail reader must not see undelivered request IDs');
    assert.equal(await clickHouseNativeCount(),'0','both native IDs must be absent from ClickHouse before delivery');
    startDelivery();
  }

  let rows: any[] = [];
  let cluster = '';
  for (let attempt = 0; attempt < 60; attempt++) {
    assert.equal(projector?.exitCode, null);
    if (combined) assert.equal(delivery?.exitCode,null);
    const listing = object((await gateway.request('/self/v1/sessions?limit=100', 'GET', undefined, issued.key)).raw);
    for (const entry of listing.sessions ?? []) {
      const detail = object((await gateway.request(`/self/v1/sessions/${segment(entry.session_id)}`, 'GET', undefined, issued.key)).raw);
      if (ids.every(id => detail.requests?.some((row: any) => row.request_id === id))) { rows = detail.requests; cluster = entry.session_id; }
    }
    if (cluster && sql(`SELECT count(*) FROM conversation_projection_outbox WHERE request_id IN ('${ids.join("','")}') AND projected_at IS NOT NULL`) === '2') break;
    await delay(1000);
  }
  assert(cluster, 'both turns must belong to one session');
  assert.equal(sql(`SELECT count(*) FROM terminal_projection_outbox WHERE request_id IN ('${ids.join("','")}') AND projected_at IS NOT NULL`), '2', 'terminal receipts remain unprojected');
  assert.equal(sql(`SELECT count(*) FROM conversation_projection_outbox WHERE request_id IN ('${ids.join("','")}') AND projected_at IS NOT NULL AND attempts=1`), '2', 'body must complete exactly once without cancellation retries');
  const dialoguePath = `/self/v1/sessions/${segment(cluster)}/requests/${ids[1]}/dialogue`;
  const dialogue = object((await gateway.request(dialoguePath, 'GET', undefined, issued.key)).raw);
  assert.equal(dialogue.session_id, cluster);
  assert((dialogue.turns ?? []).some((turn: any) => turn.role === 'user' && (turn.parts ?? []).some((part: any) => part.text === question)), 'dialogue request prefix must remain readable');
  const contextPath = `/self/v1/sessions/${segment(cluster)}/requests/${ids[1]}/context`;
  let context: any;
  for (let attempt = 0; attempt < 60; attempt++) {
    context = object((await gateway.request(contextPath, 'GET', undefined, issued.key)).raw);
    if (context.response?.state === 'ready') break;
    await delay(1000);
  }
  assert.equal(context.session_id, cluster);
  assert.equal(context.request_id, ids[1]);
  assert.equal(context.response?.state, 'ready', 'normal context endpoint must expose the derived assistant response');
  assert.equal(context.response.text, expectedAnswers[1], 'assistant body must equal the real streamed provider output');
  assert(context.response.text_cursor && context.response.node_id && context.response.total_chars > 0);
  const content = object((await gateway.request(`${contextPath}/content?${new URLSearchParams({ cursor: context.response.text_cursor })}`, 'GET', undefined, issued.key)).raw);
  assert.equal(content.content, expectedAnswers[1]);
  for (const path of [contextPath, `${contextPath}/content?${new URLSearchParams({ cursor: context.response.text_cursor })}`, dialoguePath]) {
    const denied = await fetch(`http://127.0.0.1:18080${path}`, { headers: { authorization: `Bearer ${other.key}` } });
    assert([403,404].includes(denied.status));
  }
  if (combined) {
    const firstPath = `/self/v1/sessions/${segment(cluster)}/requests/${ids[0]}/context`;
    let first: any;
    for (let attempt=0;attempt<60;attempt++) {
      first=object((await gateway.request(firstPath,'GET',undefined,issued.key)).raw);
      if (first.response?.state==='ready') break;
      await delay(1000);
    }
    assert.equal(first.session_id,cluster); assert.equal(first.request_id,ids[0]);
    assert.equal(first.response?.state,'ready'); assert.equal(first.response.text,expectedAnswers[0]);
    const denied=await fetch(`http://127.0.0.1:18080${firstPath}`,{headers:{authorization:`Bearer ${other.key}`}});
    assert([403,404].includes(denied.status));
  }
  const selected = rows.filter(row => ids.includes(row.request_id));
  assert.equal(selected.length, 2);
  if (combined) assert.equal(await clickHouseNativeCount(),'2','both native IDs must exist after incremental delivery');
  assert.deepEqual([...selected].sort((a,b) => a.created_at - b.created_at || a.request_id.localeCompare(b.request_id)).map(row => row.request_id), ids);
  for (const id of ids) {
    for (const side of ['request', 'response']) {
      const archive = await gateway.request(`/self/v1/requests/${id}/archive/${side}`, 'GET', undefined, issued.key);
      assert.equal(archive.status, 200);
      if (combined && side==='response') assert.deepEqual(archive.raw,expectedWires[ids.indexOf(id)],'raw response must retain the complete provider stream');
      const denied = await fetch(`http://127.0.0.1:18080/self/v1/requests/${id}/archive/${side}`, { headers: { authorization: `Bearer ${other.key}` } });
      assert([403,404].includes(denied.status));
    }
  }
  // Read the normal immutable semantic manifest and its authorized media cursor.
  const semanticPath = `/self/v1/sessions/${segment(cluster)}/requests/${ids[1]}/semantic-view`;
  let semantic: any;
  for (let attempt = 0; attempt < 60; attempt++) {
    semantic = object((await gateway.request(semanticPath, 'GET', undefined, issued.key)).raw);
    if (semantic.status === 'published') break;
    await delay(1000);
  }
  assert.equal(semantic.status, 'published');
  assert(!JSON.stringify(semantic).includes('data:image/'));
  let foundMedia = false;
  let page = semantic;
  while (true) {
    for (const item of page.instances ?? []) {
      const parts = object((await gateway.request(`${semanticPath}?${new URLSearchParams({ parts_cursor: item.atom_cursor })}`, 'GET', undefined, issued.key)).raw);
      for (const part of parts.parts ?? []) {
        const media = part.media?.read_cursor;
        if (media) {
          const response = await gateway.request(`${semanticPath}?${new URLSearchParams({ media_cursor: media })}`, 'GET', undefined, issued.key);
          assert.deepEqual(response.raw, Buffer.from('synthetic-media'));
          const deniedMedia = await fetch(`http://127.0.0.1:18080${semanticPath}?${new URLSearchParams({ media_cursor: media })}`, { headers: { authorization: `Bearer ${other.key}` } });
          assert([403,404].includes(deniedMedia.status));
          foundMedia = true;
        }
      }
    }
    if (!page.next_cursor) break;
    page = object((await gateway.request(`${semanticPath}?${new URLSearchParams({ cursor: page.next_cursor })}`, 'GET', undefined, issued.key)).raw);
  }
  assert(foundMedia, 'authorized archived image must be readable through a cursor');
  const denied = await fetch(`http://127.0.0.1:18080/self/v1/sessions/${segment(cluster)}`, { headers: { authorization: `Bearer ${other.key}` } });
  assert([403,404].includes(denied.status));
  assert(!JSON.stringify(selected).includes('data:image/'), 'session listing must not embed image payload');
  const archiveSnapshot = () => sql(`SELECT request_id,projected_at,attempts FROM conversation_projection_outbox WHERE request_id IN ('${ids.join("','")}') ORDER BY request_id`);
  const before = archiveSnapshot();
  const financialSnapshot = () => sql(`SELECT coalesce(string_agg(to_jsonb(l)::text,E'\n' ORDER BY l.id),'') FROM ledger_entries l WHERE l.source IN (SELECT reservation_id FROM request_records WHERE id IN ('${ids.join("','")}'))`);
  const financialBefore = financialSnapshot();
  if (combined) assert.equal(sql(`SELECT count(*) FROM ledger_entries WHERE kind='usage' AND source IN (SELECT reservation_id FROM request_records WHERE id IN ('${ids.join("','")}'))`),'2');

  await stop(); start(); await delay(6000); await stop();
  assert.deepEqual(eventSnapshot(), eventsBefore, 'projector restart changed ordered event IDs');
  if (combined) {
    await stopDelivery(); startDelivery(); await delay(6000);
    const listing=object((await gateway.request('/self/v1/sessions?limit=100','GET',undefined,issued.key)).raw);
    const matching=listing.sessions.filter((entry:any)=>entry.session_id===cluster); assert.equal(matching.length,1);
    const detail=object((await gateway.request(`/self/v1/sessions/${segment(cluster)}`,'GET',undefined,issued.key)).raw);
    assert.equal(detail.requests.filter((row:any)=>ids.includes(row.request_id)).length,2);
    for (const [index,id] of ids.entries()) {
      const current=object((await gateway.request(`/self/v1/sessions/${segment(cluster)}/requests/${id}/context`,'GET',undefined,issued.key)).raw);
      assert.equal(current.response.text,expectedAnswers[index]);
    }
    await stopDelivery();
    assert.deepEqual(eventSnapshot(), eventsBefore, 'delivery restart changed ordered event IDs');
    assert.equal(await clickHouseNativeCount(),'2','delivery restart duplicated native identities');
    assert.equal(financialSnapshot(),financialBefore,'delivery/restart changed financial receipts');
  }
  assert.equal(archiveSnapshot(), before, 'restart must not reclaim completed receipts');
  assert.equal(laneSnapshot(), untouched, 'unrelated lanes changed');
  assert.equal(sql("SELECT count(*) FROM session_generated_titles WHERE attempts <> 0 OR state NOT IN ('pending','waiting_config')"), '0', 'title lane ran');
  assert(Number(sql('SELECT count(*) FROM session_generated_titles')) > 0, 'title sentinel was not enqueued');
  // These same authorized objects remain readable as selected prior-run history.
  const prior = object((await gateway.request(semanticPath, 'GET', undefined, issued.key)).raw);
  assert.equal(prior.status, 'published');
  assert.equal(sql(`SELECT count(*) FROM conversation_observations WHERE request_id IN ('${ids.join("','")}')`), '2');
  console.log(JSON.stringify({ contract: 'conversation-projector', requests: ids.length, broad_worker_processes: 0, paused_hot_path: 'passed', pg_projection: 'passed', archive_acl: 'passed', restart: 'idempotent', other_lanes: 'unchanged', clickhouse: combined ? 'installed_reader_hidden_before_delivery_visible_after' : 'not_exercised' }));
} finally {
  if (delivery?.exitCode === null) await stopDelivery();
  if (projector?.exitCode === null) await stop();
}
