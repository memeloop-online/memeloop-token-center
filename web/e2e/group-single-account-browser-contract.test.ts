import assert from 'node:assert/strict';
import test from 'node:test';
import type { Page } from 'playwright';
import { useBrowserFixture } from './support/fixture-origin.js';

const fixture = useBrowserFixture('group-single-account');
function readyFixture() {
  const ready = fixture();
  if (process.env.MTC_REQUIRE_BROWSER === '1') assert.ok(ready.browser, 'Chromium is required for model group creation');
  return ready;
}
const source = {
  id: 'shared', tenant_external_id: 'alpha', public_model: 'shared-name', upstream_model: 'default-model',
  protocol: 'anthropic', enabled: true, priority: 20, context_window: 8192, created_at: 1, updated_at: 1, grant_revision: 7,
  upstream_account_ids: ['first'], upstream_models_by_account: { first: 'first-model' },
  candidate_upstream_account_ids: ['first', 'second'], included_provider_group_ids: ['pool'], excluded_provider_group_ids: ['omit'],
  route_group_ids: ['original'], granted_credential_ids: ['not-inherited'],
  custom_model_confirmed: true, custom_model_confirmed_accounts: ['first'],
};
const group = (id: string, member_ids: string[]) => ({
  id, name: id, member_ids, member_count: member_ids.length, tenant_external_id: 'alpha', created_at: 1, updated_at: 1 + member_ids.length,
});

async function mockCatalog(page: Page, oneActive: boolean, catalogReady: Promise<void>) {
  const writes: Array<{ method: string; path: string; body: unknown }> = [];
  const queries: string[] = [];
  const rows: object[] = [source];
  const targetMembers: string[] = [];
  const accounts = ['first', 'second'].map((id, index) => ({
    id, tenant_external_id: 'alpha', name: `Account ${id}`, driver: 'example', created_at: 2 - index, updated_at: 2,
    status: oneActive && index === 0 ? 'disabled' : 'active',
  }));
  await page.route('**/internal/v1/**', async route => {
    const request = route.request();
    const { pathname: path, searchParams: params } = new URL(request.url());
    const method = request.method();
    if (method !== 'GET') {
      const body = request.postDataJSON();
      writes.push({ method, path, body });
      if (method !== 'POST' || path !== '/internal/v1/model-routes') return route.abort();
      const created = { ...body, id: 'new-route', enabled: true, created_at: 2, updated_at: 2, grant_revision: 1 };
      // controlListPages validates descending (created_at, id) even on a short first page.
      rows.unshift(created);
      if (body.route_group_ids?.includes('target')) targetMembers.push(created.id);
      return route.fulfill({ status: 201, json: created });
    }
    if (path === '/internal/v1/upstream-models') {
      const account = params.get('account_ids') ?? '';
      queries.push(account);
      await catalogReady;
      return route.fulfill({ json: {
        data: [{ id: account === 'first' ? 'first-model' : 'default-model', protocol: 'anthropic', complete_coverage: true, supported_account_count: 1, eligible_account_count: 1 }],
        eligible_account_count: 1, unknown_account_count: 0, stale_account_count: 0,
      } });
    }
    const responses: Record<string, unknown> = {
      '/internal/v1/upstreams': accounts,
      '/internal/v1/provider-types': [{ id: 'example', display_name: 'Example', protocols: ['openai', 'anthropic'] }],
      '/internal/v1/model-routes': rows,
      '/internal/v1/route-groups': [group('original', ['shared']), group('target', targetMembers)],
      '/internal/v1/provider-groups': [group('pool', ['second']), group('omit', [])],
      '/internal/v1/plugins/group-routing-strategies': [],
      '/internal/v1/keys': [],
      '/internal/v1/stats/model-requests': {
        authority: 'native_admission_snapshot', dimension: 'tenant_model', coverage: 'complete', tenant_external_id: 'alpha',
        from_created_at: Number(params.get('from_created_at')), to_created_at: Number(params.get('to_created_at')),
        observed_model_counts: [], missing_model_requests: 0,
      },
    };
    if (!Object.hasOwn(responses, path)) return route.abort();
    return route.fulfill({ json: responses[path] });
  });
  return { writes, queries };
}

test('a shared candidate opens a fresh route for exactly one account and the selected group', { timeout: 30_000 }, async context => {
  const { browser, origin } = readyFixture();
  if (!browser) return context.skip('Chromium runtime required');
  const page = await browser.newPage();
  page.setDefaultTimeout(5_000);
  page.setDefaultNavigationTimeout(10_000);
  let step = 'load the group editor';
  let releaseCatalog!: () => void;
  const catalogReady = new Promise<void>(resolve => { releaseCatalog = resolve; });
  try {
    const { writes, queries } = await mockCatalog(page, false, catalogReady);
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/group-single-account.html`);
    step = 'select the target group and shared account';
    const groupPanel = page.locator('[data-group-kind="route"]');
    await groupPanel.getByRole('listitem').filter({ hasText: 'target' }).click();
    const select = groupPanel.getByRole('combobox', { name: 'Shared model and upstream account' });
    const add = groupPanel.getByRole('button', { name: 'Add one account from a shared model' });
    await select.waitFor();
    assert.equal(await add.isDisabled(), true);
    const label = await select.locator('option').filter({ hasText: 'Account first' }).innerText();
    assert.match(label, /shared-name.*first-model.*anthropic/);
    await select.selectOption({ label });
    assert.deepEqual(writes, []);
    step = 'open the draft and request the selected account catalog';
    const [catalog] = await Promise.all([
      page.waitForRequest(request => new URL(request.url()).pathname === '/internal/v1/upstream-models'),
      add.click(),
    ]);
    assert.equal(new URL(catalog.url()).searchParams.get('account_ids'), 'first');
    step = 'check the prefill and pending catalog gate';
    const form = page.getByRole('region', { name: 'Create relay model' });
    await form.getByRole('note').filter({ hasText: 'shared-name' }).waitFor();
    const name = form.getByRole('textbox', { name: /Client request name/ });
    assert.equal(await name.inputValue(), '');
    assert.equal(await form.getByRole('combobox', { name: 'Upstream model name' }).inputValue(), 'first-model');
    assert.equal(await form.getByRole('combobox', { name: 'Protocol', exact: true }).inputValue(), 'anthropic');
    await name.fill('direct-name');
    const save = form.getByRole('button', { name: 'Create relay model', exact: true });
    assert.equal(await save.isDisabled(), true, 'the shared model cannot confer custom model consent');
    assert.deepEqual(writes, []);
    step = 'verify the catalog and submit the new relay model';
    releaseCatalog();
    const [created] = await Promise.all([
      page.waitForResponse(response => response.request().method() === 'POST' && new URL(response.url()).pathname === '/internal/v1/model-routes'),
      save.click(),
    ]);
    assert.equal(created.status(), 201);
    step = 'refresh the model list after creation';
    await page.getByText('Relay model created', { exact: true }).waitFor();
    await page.locator('[data-route-id="new-route"]').getByText('direct-name', { exact: true }).waitFor();
    step = 'resolve the new member in the target group';
    await groupPanel.getByRole('button', { name: 'Remove direct-name', exact: true }).waitFor();
    step = 'check the only catalog query and write payload';
    assert.deepEqual(queries, ['first']);
    assert.deepEqual(writes, [{ method: 'POST', path: '/internal/v1/model-routes', body: {
      tenant_external_id: 'alpha', public_model: 'direct-name', upstream_model: 'first-model', protocol: 'anthropic',
      upstream_account_ids: ['first'], upstream_models_by_account: {}, priority: 0, context_window: null,
      route_group_ids: ['target'], route_group_names: [], granted_credential_ids: [],
      included_provider_group_ids: [], excluded_provider_group_ids: [],
      custom_model_confirmed: false, custom_model_confirmed_accounts: [],
    } }]);
  } catch (error) {
    context.diagnostic(`Shared account creation failed at: ${step}`);
    throw error;
  } finally { releaseCatalog(); await page.close(); }
});

test('a sole active source needs no picker and cancelling replacement keeps the closed draft', { timeout: 30_000 }, async context => {
  const { browser, origin } = readyFixture();
  if (!browser) return context.skip('Chromium runtime required');
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  try {
    const { writes } = await mockCatalog(page, true, Promise.resolve());
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.goto(`${origin}/e2e/fixtures/group-single-account.html`);
    const picker = page.locator('[data-group-kind="route"] .shared-route-account');
    const add = picker.getByRole('button', { name: '从共享候选单独添加账号' });
    await add.waitFor();
    assert.equal(await picker.getByRole('combobox').count(), 0);
    assert.match(await picker.innerText(), /Account second.*default-model/);
    assert.equal(await picker.evaluate(node => node.scrollWidth <= node.clientWidth), true);
    await add.click();
    const journey = page.locator('.create-journey');
    const name = journey.getByRole('textbox', { name: /客户端请求名/ });
    await journey.getByRole('note').filter({ hasText: '共享模型「shared-name」' }).waitFor();
    assert.equal(await journey.getByRole('combobox', { name: '上游模型名' }).inputValue(), 'default-model');
    await name.fill('pending-name');
    await journey.locator('[data-workspace-toggle]').click();
    await add.click();
    await page.getByRole('dialog').getByRole('button', { name: '取消' }).click();
    await journey.getByRole('button', { name: '创建中转模型', exact: true }).click();
    assert.equal(await name.inputValue(), 'pending-name');
    assert.deepEqual(writes, []);
  } finally { await page.close(); }
});
