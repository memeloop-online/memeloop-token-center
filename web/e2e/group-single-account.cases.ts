import assert from 'node:assert/strict';
import type { TestContext } from 'node:test';
import type { Browser, Page } from 'playwright';

type RouteFixture = { browser: Browser | undefined; fixtureUrl: string };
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

async function mockCatalog(page: Page, oneActive: boolean, catalogReady: Promise<void>, withSingle = false) {
  const writes: Array<{ method: string; path: string; body: unknown }> = [];
  const queries: string[] = [];
  const rows: object[] = [source];
  if (withSingle) rows.unshift({
    ...source, id: 'single', public_model: 'single-name', created_at: 2,
    candidate_upstream_account_ids: ['first'], included_provider_group_ids: [], excluded_provider_group_ids: [], route_group_ids: [],
  });
  const targetMembers: string[] = [];
  const accounts = ['first', 'second'].map((id, index) => ({
    id, tenant_external_id: 'alpha', name: `Account ${id}`, driver: 'example', created_at: 2 - index, updated_at: 2,
    status: oneActive && index === 0 ? 'disabled' : 'active', credential_generation: 3,
  }));
  await page.route('**/internal/v1/**', async route => {
    const request = route.request();
    const { pathname: path, searchParams: params } = new URL(request.url());
    const method = request.method();
    if (method !== 'GET') {
      const body = request.postDataJSON();
      writes.push({ method, path, body });
      if (withSingle && method === 'PUT' && path === '/internal/v1/route-groups/original/members')
        return route.fulfill({ json: group('original', body.member_ids) });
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
      '/internal/v1/provider-types': [{ id: 'example', display_name: 'Example', protocols: ['openai', 'anthropic'], quota_capabilities: { read: true } }],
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

export async function createFromSharedCandidate(context: TestContext, { browser, fixtureUrl }: RouteFixture) {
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
    await page.goto(fixtureUrl);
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
}

export async function cancelSoleAccountReplacement(context: TestContext, { browser, fixtureUrl }: RouteFixture) {
  if (!browser) return context.skip('Chromium runtime required');
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  try {
    const { writes } = await mockCatalog(page, true, Promise.resolve());
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.goto(fixtureUrl);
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
}

export async function inspectMemberQuota(context: TestContext, { browser, fixtureUrl }: RouteFixture) {
  if (!browser) return context.skip('Chromium runtime required');
  const page = await browser.newPage({ timezoneId: 'UTC' });
  page.setDefaultTimeout(5_000);
  page.setDefaultNavigationTimeout(10_000);
  try {
    const { writes } = await mockCatalog(page, false, Promise.resolve(), true);
    const reads: string[] = [];
    const reset = Date.UTC(new Date().getUTCFullYear() + 1, 0, 1, 18);
    const timed = {
      upstream_model: 'first-model', credential_generation: 3, transport_revision: 2, state: 'exhausted_until',
      dispatch_eligible: false, reason: 'supplier_timed_restriction', next_check_hint: reset + 3_600_000,
    };
    await page.route('**/internal/v1/upstreams/**', route => {
      const request = route.request();
      const url = new URL(request.url());
      reads.push(`${request.method()} ${url.pathname}${url.search}`);
      const n = reads.length;
      if (n === 8) return route.fulfill({ status: 403, json: { error: { code: 'forbidden' } } });
      const failed = n === 5 || n === 6;
      const stale = n === 4 || failed;
      return route.fulfill({ json: {
        contract_version: 'upstream_quota_v1', upstream_account_id: 'first', tenant_external_id: 'alpha', provider: 'example',
        status: failed ? 'error' : 'ready', error_code: failed ? 'quota_timeout' : null, freshness: stale ? 'stale' : 'fresh',
        stale, observed_at: Date.now() - 2_000, stale_after: Date.now() + (stale ? -1_000 : 60_000),
        routing_availability: n === 6 ? null : [
          { ...timed, upstream_model: 'default-model' }, { ...timed, credential_generation: 2 },
          { ...timed, transport_revision: 1 },
          ...(n === 2 ? [] : [{ ...timed, next_check_hint: n === 3 ? Date.now() - 1_000 : n === 5 ? reset + 7_200_000 : timed.next_check_hint }]),
        ],
        windows: [{ id: 'daily', label: 'Daily', period_seconds: 86_400, reset_is_estimated: false,
          limit_reached: reads.length === 1, limit: 80, remaining: reads.length === 1 ? 0 : 50,
          reset_at: reads.length === 3 ? Date.now() - 1_000 : reset }],
      } });
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.goto(fixtureUrl);
    const panel = page.locator('[data-group-kind="route"]');
    const view = panel.getByRole('button', { name: '查看额度', exact: true });
    const save = panel.getByRole('button', { name: '保存成员', exact: true });
    await panel.getByText(/共享候选 · 2 个账号/).waitFor();
    assert.equal(await view.count(), 0);
    await panel.getByRole('combobox', { name: '中转模型成员' }).click();
    await panel.getByRole('option', { name: /single-name/ }).click();
    await page.keyboard.press('Escape');
    await view.waitFor();
    assert.deepEqual(reads, []);
    await view.click();
    const status = panel.locator('.route-member-quota [role="status"]');
    await status.filter({ hasText: '已达额度上限' }).waitFor();
    const evidence = await status.innerText();
    assert.match(evidence, /已用 100%/);
    assert.match(evidence, /建议复查：北京时间 .* 0?3:00:00.*本地时间 .* 19:00:00/);
    assert.match(evidence, /重置于 北京时间 .* 0?2:00:00.*本地时间 .* 18:00:00/);
    assert.equal(await save.isEnabled(), true);
    await view.click();
    await status.filter({ hasText: '已用 37.5%' }).waitFor();
    const partial = await status.innerText();
    assert.match(partial, /重置于 北京时间 .* 0?2:00:00.*本地时间 .* 18:00:00/);
    assert.doesNotMatch(partial, /已达额度上限|尚不能确认|受限|可调用/);
    await view.click();
    await status.filter({ hasText: '尚不能确认当前额度限制。' }).waitFor();
    assert.equal(await status.innerText(), '尚不能确认当前额度限制。');
    await view.click();
    await status.filter({ hasText: /建议复查：北京时间 .* 0?3:00:00/ }).waitFor();
    assert.doesNotMatch(await status.innerText(), /已用|重置于/);
    await view.click();
    await status.filter({ hasText: '额度读取失败' }).waitFor();
    assert.match(await status.innerText(), /建议复查：北京时间 .* 0?4:00:00/);
    assert.doesNotMatch(await status.innerText(), /已用|重置于/);
    await view.click();
    await status.filter({ hasText: /^额度读取失败，请重试。$/ }).waitFor();
    await view.click();
    await status.filter({ hasText: '建议复查' }).waitFor();
    await view.click();
    await status.filter({ hasText: '无权读取' }).waitFor();
    assert.doesNotMatch(await status.innerText(), /建议复查|已用|重置于/);
    assert.deepEqual(reads, Array(8).fill('GET /internal/v1/upstreams/first/quota?tenant_external_id=alpha&trigger=manual'));
    assert.deepEqual(writes, []);
    await save.click();
    await panel.getByText('组成员已保存', { exact: true }).waitFor();
    assert.deepEqual(writes, [{ method: 'PUT', path: '/internal/v1/route-groups/original/members', body: {
      tenant_external_id: 'alpha', member_ids: ['shared', 'single'], expected_updated_at: 2,
    } }]);
  } finally { await page.close(); }
}
