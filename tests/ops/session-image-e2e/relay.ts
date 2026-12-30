// Manual, disposable signed-image contract. Only the two loopback accounts answer inference.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { client, evidence, HttpFailure, keyPolicy, object } from '../image-e2e/image-contract.ts';
import { launchBrowser, serve, withOperator } from './browser.ts';
import { credentialWrites } from './credential.ts';
import { gaps, gapStream } from './credential-gaps.ts';
import type { Page } from '../../../web/node_modules/playwright/index.d.ts';

const tenant = `relay-${randomUUID()}`, foreign = `other-${randomUUID()}`;
const model = 'joint-model', shared = 'original-relay', direct = 'individual-relay';
const api = '/internal/v1', scope = `?tenant_external_id=${tenant}`;
const http = client('http://127.0.0.1:18080', process.env.E2E_SERVICE_TOKEN!);
const get = async (path: string, token?: string) =>
  JSON.parse((await http.request(path, 'GET', undefined, token, 5000)).raw.toString('utf8'));
const sides = ['alpha', 'beta'];
const hits: string[] = [];
const gapMode = process.env.MTC_CREDENTIAL_GAPS === '1';
let stage = 'setup', writes = 0;
const mock = createServer(async (req, res) => {
  const [, side, ...path] = req.url!.split('/');
  res.setHeader('content-type', 'application/json');
  // Model discovery also schedules pricing refresh. No remote catalog can set a rate.
  if (req.method === 'GET' && req.url === '/prices') { res.writeHead(404).end('{}'); return; }
  if (req.method === 'GET' && sides.includes(side!) && path.join('/') === 'v1/models') {
    res.end(JSON.stringify({ object: 'list', data: [{ id: model, object: 'model' }] }));
    return;
  }
  hits.push(side!);
  try {
    assert(req.method === 'POST' && sides.includes(side!));
    const chunks: Buffer[] = [];
    for await (const part of req) chunks.push(part);
    const body = object(Buffer.concat(chunks));
    assert(body.model === model && !req.headers.authorization);
    if (gapMode && path.join('/') === 'v1/responses') {
      res.setHeader('content-type', 'text/event-stream');
      res.end(gapStream(body));
      return;
    }
    assert(path.join('/') === 'v1/chat/completions' && !body.stream);
    res.end(JSON.stringify({ id: `chatcmpl-${randomUUID()}`, object: 'chat.completion', model,
      created: Math.floor(Date.now() / 1000), usage: { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 },
      choices: [{ index: 0, message: { role: 'assistant', content: side }, finish_reason: 'stop' }] }));
  } catch { res.writeHead(400).end('{}'); }
});

async function account(name: string) {
  const { id } = await http.post(`${api}/upstreams`, { tenant_external_id: tenant, name, driver: 'http-json',
    config: { network_scope: 'private', base_url: `http://127.0.0.1:18082/${name}` }, credential: { type: 'none' } });
  // Account creation already dispatches discovery. Never issue a second sync.
  const deadline = performance.now() + 15_000;
  while (performance.now() < deadline) {
    const catalog = await get(`${api}/upstreams/${id}/models${scope}`);
    if (catalog.status === 'ready') {
      assert.deepEqual(catalog.models.map((m: {id: string}) => m.id), [model]);
      return id as string;
    }
    await delay(250);
  }
  assert.fail('catalog unavailable');
}

type Row = Record<string, any>;
async function issue(group: Row) {
  const key = await http.post(`${api}/keys`, { tenant_external_id: tenant, principal_external_id: group.name,
    alias: group.name, currency: 'USD', initial_balance: '0', route_ids: [], route_group_ids: [group.id], policy: keyPolicy });
  assert(key.key && key.key_id);
  return key;
}

async function grants(key: Row, group: Row, route?: Row) {
  const routing = await get(`${api}/keys/${key.key_id}/routing${scope}`);
  assert.deepEqual(routing.route_ids, []);
  assert.deepEqual(routing.route_group_ids, [group.id]);
  assert.deepEqual(routing.effective_route_ids, route ? [route.id] : []);
  const catalog = await get('/v1/models', key.key);
  assert.deepEqual(catalog.data.map((m: Row) => m.id), route ? [route.public_model] : []);
}

const expected: Row[] = [];
async function dispatch(key: Row, route: Row, ids: string[]) {
  const before = hits.length;
  const response = await http.request('/v1/chat/completions', 'POST', {
    model: route.public_model, messages: [{ role: 'user', content: 'synthetic' }], stream: false, max_tokens: 8,
  }, key.key, 15_000);
  const id = response.headers.get('x-mtc-request-id');
  assert(id && !expected.some(row => row.id === id));
  assert.equal(response.status, 200);
  assert.equal(hits.length, before + 1);
  const side = sides.indexOf(hits[before]!);
  assert(side >= 0);
  assert.equal(object(response.raw).choices[0].message.content, sides[side]);
  expected.push({ id, key: key.key_id, route: route.id, account: ids[side], ok: true });
  return side;
}

async function snapshot() {
  const [routes, groups]: Row[][] = await Promise.all([get(`${api}/model-routes${scope}`), get(`${api}/route-groups${scope}`)]);
  return { routes, groups };
}

async function edit(page: Page, source: Row, group: Row, ids: string[], selected: number, arm: () => void) {
  await page.locator('.app-navigation a[href="/routes"]').click();
  const panel = page.locator('[data-group-kind="route"]');
  const open = () => panel.getByRole('listitem').filter({ hasText: group.name }).click();
  await open();
  const picker = panel.getByRole('combobox', { name: 'Shared model and upstream account' });
  const add = panel.getByRole('button', { name: 'Add one account from a shared model' });
  const choices = ids.map(id => `${source.id}:${id}`);
  await picker.waitFor();
  assert.deepEqual((await picker.locator('option').evaluateAll(options =>
    options.map(o => o.getAttribute('value')).filter(Boolean))).sort(), [...choices].sort());
  await picker.selectOption(choices[selected]!);
  const [catalog] = await Promise.all([
    page.waitForResponse(r => new URL(r.url()).pathname === `${api}/upstream-models`), add.click(),
  ]);
  const query = new URL(catalog.url()).searchParams;
  assert.equal(catalog.status(), 200);
  assert.equal(query.get('tenant_external_id'), tenant);
  assert.deepEqual(query.getAll('account_ids'), [ids[selected]]);
  const coverage = await catalog.json();
  assert.equal(coverage.eligible_account_count, 1);
  assert(coverage.data.some((m: Row) => m.id === model && m.supported_account_count === 1 && m.complete_coverage));
  const form = page.getByRole('region', { name: 'Create relay model', exact: true });
  const name = form.getByRole('textbox', { name: /Client request name/ });
  assert.equal(await name.inputValue(), '');
  assert.equal(await form.getByRole('combobox', { name: 'Upstream model name' }).inputValue(), model);
  await name.fill(direct);
  const journey = page.locator('.create-journey');
  const save = form.getByRole('button', { name: 'Create relay model', exact: true });
  stage = 'cancel-replacement';
  const before = await snapshot();
  await journey.locator('[data-workspace-toggle]').click();
  await picker.selectOption(choices[1 - selected]!);
  await add.click();
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel', exact: true }).click();
  await journey.getByRole('button', { name: 'Create relay model', exact: true }).click();
  assert.equal(await name.inputValue(), direct);
  assert.equal(writes, 0);
  assert.deepEqual(await snapshot(), before);
  stage = 'save';
  arm();
  const [created] = await Promise.all([
    page.waitForResponse(r => r.request().method() === 'POST' && new URL(r.url()).pathname === `${api}/model-routes`),
    save.click(),
  ]);
  assert.equal(created.status(), 201);
  const { id } = await created.json();
  assert(id && id !== source.id);
  await page.getByText('Relay model created', { exact: true }).waitFor();
  const member = panel.getByRole('button', { name: `Remove ${direct}`, exact: true });
  await member.waitFor();
  stage = 'reopen';
  await page.reload({ waitUntil: 'domcontentloaded' });
  const chip = panel.locator('.selection-chip-hierarchy');
  await panel.getByRole('listitem').filter({ hasText: 'Original pool' }).click();
  await chip.getByText(shared, { exact: true }).waitFor();
  await chip.getByText(/^Shared candidates · 2 accounts · /).waitFor();
  await open();
  await member.waitFor();
  await chip.getByText(`Single account · ${sides[selected]}`, { exact: true }).waitFor();
  assert.equal(await chip.count(), 1);
  const row = page.locator(`[data-route-id="${id}"]`);
  await row.getByText(direct, { exact: true }).waitFor();
  await row.getByRole('button', { name: 'Edit', exact: true }).click();
  const reopened = page.getByRole('region', { name: `Edit ${direct}`, exact: true });
  await reopened.getByRole('button', { name: `Remove ${sides[selected]}`, exact: true }).waitFor();
  await reopened.getByRole('button', { name: `Remove ${group.name}`, exact: true }).waitFor();
  assert.equal(await reopened.getByRole('button', { name: `Remove ${sides[1 - selected]}`, exact: true }).count(), 0);
  assert.equal(await reopened.getByRole('combobox', { name: 'Upstream model name' }).inputValue(), model);
  return id as string;
}

// Match the actual mock hit, selected route and key to every charge, including zero-valued entries.
async function billing() {
  assert.equal(expected.length, 3);
  const sql = `BEGIN READ ONLY; SET LOCAL statement_timeout='2s';
    SELECT json_build_object(
      'records',json_agg(json_build_object('id',r.id,'key',r.key_id,'route',r.model_route_id,'account',r.upstream_account_id,
        'ok',u.status='settled' AND u.settled_at IS NOT NULL AND u.actual_micros=0
          AND r.status_code=200 AND r.completed_at IS NOT NULL AND r.cost_micros=0
          AND f.input_tokens=2 AND f.output_tokens=1 AND f.cost_micros=0 AND f.currency='USD'
          AND l.amount_micros=0 AND l.currency='USD' AND l.account_id=u.account_id AND l.key_id=u.key_id
          AND l.idempotency_key='metered-usage:'||u.id)),
      'reservations',(SELECT count(*) FROM usage_reservations),
      'settled',(SELECT count(*) FROM usage_reservations WHERE status='settled'),
      'entries',(SELECT count(*) FROM ledger_entries WHERE kind='usage'),
      'micros',(SELECT sum(abs(amount_micros)) FROM ledger_entries WHERE kind='usage'))
    FROM request_records r
    LEFT JOIN usage_reservations u ON u.id=r.reservation_id AND u.key_id=r.key_id
    LEFT JOIN request_stats_facts f ON f.request_id=r.id AND f.key_id=r.key_id
      AND f.tenant_id=r.tenant_id AND f.created_at=r.created_at
    LEFT JOIN ledger_entries l ON l.source=u.id AND l.kind='usage'; ROLLBACK;`;
  const deadline = performance.now() + 20_000;
  do {
    const result = object(execFileSync('docker', ['exec', 'image-e2e-postgres', 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
      '-U', 'token_center', '-d', 'token_center_test', '-c', sql], { timeout: 5000, stdio: 'pipe' }));
    if (result.records?.length === 3 && result.records.every((r: Row) => r.ok)) {
      for (const row of expected) assert.deepEqual(result.records.find((r: Row) => r.id === row.id), row);
      const { reservations, settled, entries, micros } = result;
      assert.deepEqual([reservations, settled, entries, micros], [3, 3, 3, 0]);
      return { settled, micros };
    }
    await delay(500);
  } while (performance.now() < deadline);
  assert.fail('incomplete settlement');
}

async function verify(oidc: Awaited<ReturnType<typeof serve>>) {
  // The empty tenant has no upstream to create it implicitly. OIDC grants require an active tenant.
  stage = 'empty-tenant';
  assert.notEqual(foreign, tenant);
  const empty = await http.request(`${api}/tenant-management`, 'POST', { external_id: foreign });
  assert.equal(empty.status, 201);
  const createdTenant = object(empty.raw);
  assert.equal(createdTenant.external_id, foreign);
  assert.equal(createdTenant.status, 'active');
  stage = 'accounts';
  const ids = [await account(sides[0]!), await account(sides[1]!)];
  assert(ids.every(Boolean) && ids[0] !== ids[1]);
  const group = (name: string) => http.post(`${api}/route-groups`, { tenant_external_id: tenant, name });
  const original = await group('Original pool'), target = await group('Target pool');
  const base = { tenant_external_id: tenant, upstream_model: model, protocol: 'openai', priority: 0 };
  const source = await http.post(`${api}/model-routes`, { ...base, public_model: shared,
    upstream_account_ids: ids, route_group_ids: [original.id] });
  for (const name of [model, shared, direct]) {
    await http.post(`${api}/prices/USD/${name}`, { input_per_million: '0', output_per_million: '0' });
  }
  stage = 'baseline';
  const oldKey = await issue(original), newKey = await issue(target);
  await grants(oldKey, original, source);
  await grants(newKey, target);
  // Choose the other account so accidental reuse of the original first winner cannot pass.
  const selected = 1 - (await dispatch(oldKey, source, ids));
  const initial = await snapshot();
  assert.equal(initial.routes.length, 1);
  const prior = initial.routes[0]!;
  assert.equal(prior.id, source.id);
  assert.deepEqual([...prior.candidate_upstream_account_ids].sort(), [...ids].sort());
  assert.deepEqual(initial.groups.find(g => g.id === original.id)?.member_ids, [source.id]);
  assert.deepEqual(initial.groups.find(g => g.id === target.id)?.member_ids, []);

  stage = 'login';
  const browser = await launchBrowser(oidc);
  const reads = ['requests:read', 'providers:read', 'routes:read', 'keys:read'];
  let created: string;
  try {
    let armed = false;
    const payload = { ...base, public_model: direct, upstream_account_ids: [ids[selected]], upstream_models_by_account: {},
      route_group_ids: [target.id], route_group_names: [], context_window: null, granted_credential_ids: [],
      included_provider_group_ids: [], excluded_provider_group_ids: [],
      custom_model_confirmed: false, custom_model_confirmed_accounts: [] };
    const owner = await withOperator(browser, oidc, 0, tenant, http, [...reads, 'routes:write'], page => {
      stage = 'pick';
      return edit(page, source, target, ids, selected, () => { armed = true; });
    }, request => {
      if (!armed || writes || new URL(request.url()).search) return false;
      try { if (!isDeepStrictEqual(request.postDataJSON(), payload)) return false; } catch { return false; }
      writes++;
      return true;
    });
    assert.equal(writes, 1);
    created = owner.result;
    stage = 'tenant-isolation';
    await withOperator(browser, oidc, 1, foreign, http, reads, async page => {
      const results = await page.evaluate(async paths => {
        const options = { cache: 'no-store', redirect: 'error' } as const;
        const own = await fetch(paths[0]!, options);
        const denied = await fetch(paths[1]!, options);
        return [own.status, await own.json(), denied.status];
      }, [foreign, tenant].map(t => `${api}/route-groups?tenant_external_id=${t}`));
      assert.deepEqual(results, [200, [], 403]);
    });
    for (const path of ['/authorize', '/token']) assert.equal(oidc.receipts.filter(r => r.path === path).length, 2);
  } finally { await browser.close(); }
  stage = 'isolation';
  const { routes, groups } = await snapshot();
  assert.equal(routes.length, 2);
  assert.equal(groups.length, 2);
  assert.deepEqual(routes.find(r => r.id === source.id), prior);
  assert.deepEqual(groups.find(g => g.id === original.id), initial.groups.find(g => g.id === original.id));
  assert.deepEqual(groups.find(g => g.id === target.id)?.member_ids, [created]);
  const route = routes.find(r => r.id === created);
  assert(route && route.enabled && route.public_model === direct && route.upstream_model === model);
  assert.deepEqual(route.upstream_account_ids, [ids[selected]]);
  assert.deepEqual(route.candidate_upstream_account_ids, [ids[selected]]);
  assert.deepEqual(route.route_group_ids, [target.id]);
  assert.deepEqual(route.granted_credential_ids, []);
  await grants(newKey, target, route);
  await grants(oldKey, original, source);
  stage = 'dispatch';
  assert.equal(await dispatch(newKey, route, ids), selected);
  await dispatch(oldKey, source, ids);
  stage = 'billing';
  const result = await billing();
  assert.equal(hits.length, 3);
  stage = 'credential-login';
  const writer = await launchBrowser(oidc);
  try {
    const { result: credential } = await withOperator(writer, oidc, 2, tenant, http,
      [...reads, 'schemas:read', 'keys:write', 'credits:write'], page =>
        credentialWrites(page, oidc.origin, tenant, { id: target.id, name: target.name }, async (key, suspended) => {
          if (suspended) {
            await assert.rejects(get('/v1/models', key.key), err => err instanceof HttpFailure && err.status === 401);
          } else await grants(key, target, route);
        }, name => { stage = `credential-${name}`; }));
    for (const path of ['/authorize', '/token']) assert.equal(oidc.receipts.filter(r => r.path === path).length, 3);
    await grants(oldKey, original, source);
    await grants(newKey, target, route);
    assert.equal(hits.length, 3);
    assert.deepEqual(await billing(), result);
    return { ...result, credential };
  } finally { await writer.close(); }
}

async function verifyGaps(oidc: Awaited<ReturnType<typeof serve>>) {
  const id = await account('alpha');
  const group = await http.post(`${api}/route-groups`, { tenant_external_id: tenant, name: 'Synthetic gap pool' });
  await http.post(`${api}/model-routes`, { tenant_external_id: tenant, public_model: shared, upstream_model: model,
    protocol: 'openai', priority: 0, upstream_account_ids: [id], route_group_ids: [group.id] });
  // Only the new, disposable tenant: synthetic USD at 1 micro/token, no paid provider.
  for (const name of [model, shared]) {
    await http.post(`${api}/prices/USD/${name}`, { input_per_million: '1', output_per_million: '1' });
  }
  const browser = await launchBrowser(oidc);
  try {
    const { result } = await withOperator(browser, oidc, 0, tenant, http,
      ['requests:read', 'providers:read', 'routes:read', 'keys:read', 'schemas:read', 'keys:write', 'credits:write'],
      page => gaps(page, http, tenant, group.id, shared, step => { stage = step; }));
    assert.deepEqual(hits, ['alpha', 'alpha', 'alpha']);
    for (const path of ['/authorize', '/token']) assert.equal(oidc.receipts.filter(r => r.path === path).length, 1);
    evidence({ phase: 'gaps', stage: 'pages', ...result });
  } finally { await browser.close(); }
}

try {
  assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch');
  assert.equal(process.env.RUNNER_ENVIRONMENT, 'github-hosted');
  assert.equal(process.env.GITHUB_REF, 'refs/heads/experiment/isolated-account-browser-1230');
  await new Promise<void>((resolve, reject) => mock.once('error', reject).listen(18082, '127.0.0.1', resolve));
  const oidc = await serve(gapMode ? 1 : 3, true);
  if (gapMode) await verifyGaps(oidc).finally(() => oidc.close());
  else {
    const result = await verify(oidc).finally(() => oidc.close());
    evidence({ phase: 'relay', ok: true, logins: 3, writes, hits: hits.length, ...result });
  }
} catch (err) {
  evidence({ phase: gapMode ? 'gaps' : 'relay', ok: false, stage, status: err instanceof HttpFailure ? err.status : undefined,
    frame: err instanceof Error ? err.stack?.match(/(?:relay|credential(?:-gaps)?|browser|image-contract)\.ts:\d+:\d+/)?.[0] : undefined });
  process.exitCode = 1;
} finally { mock.close(); }
