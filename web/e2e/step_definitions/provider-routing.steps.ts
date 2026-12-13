import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Given, Then, When } from '@cucumber/cucumber';
import type { Locator, Page, Request, Response } from 'playwright';
import type { RequestListResponse } from '../../src/types.js';
import { baseURL, eventually, model, requestJson, runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { assertWindowedRequestCount } from '../support/windowed-table.js';
import { appPreferenceControls, openAppRoute } from './app-route.support.js';
import { openIndividualAuthorization } from './form-disclosure.support.js';

import { addTypedFilterCondition, assertAttribute, assertContains, assertCount, assertExactText, assertNoCount, assertNoHorizontalOverflow, assertNotContains, assertUsageTotalTokens, assertValue, assertVisible, catalogModelSearch, connectOperator, credentialGroupObservations, groupedModel, metric, openCatalogModelPicker, openTypedFilterDialog, operatorTrafficPanel, uuidPattern } from './dogfood.support.js';
When('上游授权方式包含 Codex、Claude、Copilot 和 Cursor 且仅显示产品接入方式', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await connectOperator(this, 'dark');
  // Let Chromium send the original request so its own Fetch Metadata reaches
  // the real session guard. APIRequestContext forwarding cannot supply it.
  const providerTypesResponse = page.waitForResponse(response =>
    response.url() === new URL('/internal/v1/provider-types', runtime.oidc!.origin).toString()
    && response.request().method() === 'GET'
    && response.request().frame() === page.mainFrame());
  await page.evaluate(`fetch('/internal/v1/provider-types', {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error'
  }).then(response => response.arrayBuffer()).then(() => undefined)`);
  const response = await providerTypesResponse;
  const originalRequest = response.request();
  const originalHeaders = await originalRequest.allHeaders();
  assert.equal(new URL(originalRequest.frame().url()).origin, runtime.oidc!.origin);
  assert.equal(originalRequest.resourceType(), 'fetch');
  assert.equal(originalHeaders.authorization, undefined);
  assert.ok(originalHeaders.cookie, 'authenticated browser request must carry its session cookie');
  assert.equal(response.status(), 200, 'native authenticated provider-types response must succeed');
  const providerTypes: unknown = await response.json();
  assert.ok(Array.isArray(providerTypes), 'provider-types success DTO must be an array');
  providerTypes.push({
    id: 'browser-dual-method',
    display_name: 'Browser dual method',
    protocols: ['openai'],
    modalities: ['text'],
    config_schema: { type: 'object', additionalProperties: false, properties: {} },
    credential_schema: {
      oneOf: [
        { title: 'API key', type: 'object', properties: { type: { const: 'api_key' }, value: { type: 'string' } } },
        { title: 'OAuth', type: 'object', properties: { type: { const: 'oauth' }, access_token: { type: 'string' } } },
      ],
    },
    oauth_adapter: {
      api_version: 'oauth-adapter-v1',
      flow_kind: 'openai_device',
      login_url: 'https://authorization.example.test/start',
      poll_url: 'https://authorization.example.test/poll',
      refresh_url: 'https://authorization.example.test/refresh',
    },
    source: 'browser-contract',
  });
  await page.route('**/internal/v1/provider-types', async (route) => {
    const request = route.request();
    const headers = await request.allHeaders();
    assert.equal(new URL(request.url()).origin, runtime.oidc!.origin);
    assert.equal(new URL(request.frame().url()).origin, runtime.oidc!.origin);
    assert.equal(request.method(), 'GET');
    assert.equal(request.resourceType(), 'fetch');
    assert.equal(headers.authorization, undefined);
    assert.ok(headers.cookie, 'enhanced provider-types request must retain its session cookie');
    await route.fulfill({ status: 200, json: providerTypes });
  });
  await page.route('**/internal/v1/oauth/codex/start', async (route) => {
    assert.equal(route.request().method(), 'POST');
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({
      driver: 'openai-codex',
      verification_url: new URL('/ui-assets/token-center-icon-32.png?oauth-login=1', baseURL).toString(),
      user_code: 'SAFE-CODE',
      session_token: 'browser-codex-session',
      expires_at: Date.now() + 600_000,
      poll_after_seconds: 5,
      security_notice: 'only_continue_if_you_started_this_login',
    }) });
  });
  await page.route('**/internal/v1/oauth/codex/poll', async (route) => {
    assert.equal(route.request().method(), 'POST');
    assert.deepEqual(route.request().postDataJSON(), { session_token: 'browser-codex-session' });
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ status: 'pending' }) });
  });
});
Then('控制台提供有效 favicon', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const href = await page.locator('link[rel="icon"]').getAttribute('href');
  assert.equal(href, '/ui-assets/token-center-icon-32.png');
  const response = await fetch(new URL(href, baseURL));
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type') ?? '', /image\/png/);
  assert.ok((await response.arrayBuffer()).byteLength > 100);
});

Then('请求列表的完整筛选和错误下钻均可用', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();

  const usageOrigin = new URL(page.url()).origin;
  const isUsageProjection = (response: Response, projection: string) => {
    const url = new URL(response.url());
    return url.origin === usageOrigin && url.pathname === '/internal/v1/usage-analysis'
      && response.request().method() === 'GET' && url.searchParams.get('projection') === projection;
  };
  const usageResponse = page.waitForResponse(response => isUsageProjection(response, 'overview'));
  // The overview starts its precise rate read only after becoming usable.
  // Finish both real reads before this scenario leaves Usage for Requests.
  const outputRateResponse = page.waitForResponse(response => isUsageProjection(response, 'output_rate'));
  await openAppRoute(page, 'operator', 'usage');
  const overview = await usageResponse;
  assert.equal(overview.status(), 200);
  await assertUsageTotalTokens(page, overview);
  const outputRate = await outputRateResponse;
  assert.equal(outputRate.status(), 200);
  const scope = (url: string) => {
    const params = new URL(url).searchParams;
    params.delete('projection');
    params.sort();
    return params.toString();
  };
  assert.equal(scope(outputRate.url()), scope(overview.url()), 'rate and overview must use the same tenant, period and filters');
  assert.equal(await outputRate.finished(), null, 'the precise rate response body must finish before navigation');
  await outputRate.json();
  await assertVisible(page.locator('.usage-metrics'));
  await assertNoCount(page.locator('.usage-metrics [role="status"]'));
  await assertNoCount(page.locator('#usage-panel-overview .notice.warning[role="status"]'));
  await assertNoCount(page.locator('.notice.error'));

  await openAppRoute(page, 'operator', 'requests');
  await assertVisible(page.getByRole('heading', { name: '实时请求', exact: true }));
  const requestPanel = operatorTrafficPanel(page);
  const requestMetrics = requestPanel.locator('.request-traffic-metrics .metric');
  await assertCount(requestMetrics, 4);
  const requestMetricLabels = await requestMetrics.locator('.metric-label').allTextContents();
  assert.deepEqual(requestMetricLabels, ['总词元', '本地结算 ⓘ', '缓存率', '平均延迟']);
  assert.ok(!requestMetricLabels.includes('失败') && !requestMetricLabels.includes('请求数'), 'request metrics must not retain obsolete failure or request-count cards');
  const builder = requestPanel.locator('.typed-filter-builder');
  await assertWindowedRequestCount(requestPanel.locator('.request-table'), 51);
  const dialog = await openTypedFilterDialog(builder);

  const protocol = await addTypedFilterCondition(dialog, 'protocol');
  const protocolValues = await protocol.getByLabel('值').locator('option').evaluateAll((options) =>
    options.map((option) => (option as HTMLOptionElement).value));
  assert.deepEqual(protocolValues, ['openai', 'anthropic', 'openai-image', 'audio-transcription', 'generation']);
  await protocol.getByLabel('值').selectOption('openai');

  const modelCondition = await addTypedFilterCondition(dialog, 'model');
  const modelNamesResponse = page.waitForResponse((response) => new URL(response.url()).pathname === '/internal/v1/filter-model-names'
    && response.request().method() === 'GET');
  const catalog = await openCatalogModelPicker(modelCondition);
  assert.equal((await modelNamesResponse).status(), 200);
  await catalogModelSearch(catalog).fill(model);
  await catalog.getByRole('option').filter({ hasText: model }).first().click();

  const keyAlias = await addTypedFilterCondition(dialog, 'key_alias');
  await keyAlias.getByLabel('操作符').selectOption('contains');
  // The alias value editor is the shared credential combobox named by the
  // field itself; free typed text commits on blur, keeping contains semantics.
  const keyAliasValue = keyAlias.getByLabel('客户端凭据', { exact: true });
  await keyAliasValue.fill('Browser');
  await keyAliasValue.blur();
  await assertValue(keyAliasValue, 'Browser');
  const principal = await addTypedFilterCondition(dialog, 'principal');
  await principal.getByLabel('操作符').selectOption('contains');
  await principal.getByLabel('值').fill('browser-e2e');
  const route = await addTypedFilterCondition(dialog, 'route_id');
  await route.getByLabel('值').fill(seed.routeId);
  const upstream = await addTypedFilterCondition(dialog, 'upstream_account_id');
  await upstream.getByLabel('值').selectOption(seed.upstreamId);
  const minimumCost = await addTypedFilterCondition(dialog, 'cost_micros');
  await minimumCost.getByLabel('操作符').selectOption('greater_than_or_equal');
  await minimumCost.getByLabel('值').fill('0');
  const maximumCost = await addTypedFilterCondition(dialog, 'cost_micros');
  await maximumCost.getByLabel('操作符').selectOption('less_than_or_equal');
  await maximumCost.getByLabel('值').fill('1000000000');

  const firstFilterResponse = page.waitForResponse((response) => response.url().endsWith('/internal/v1/requests/query') && response.request().method() === 'POST');
  await dialog.getByRole('button', { name: '应用筛选', exact: true }).click();
  const firstFilter = await firstFilterResponse;
  assert.equal(firstFilter.status(), 200, await firstFilter.text());
  const firstAst = (firstFilter.request().postDataJSON() as { ast: { conditions: Array<{ field: string; operator: string; value: { value: string | number } }> } }).ast;
  assert.deepEqual(firstAst.conditions.map((condition) => [condition.field, condition.operator, condition.value.value]), [
    ['protocol', 'equals', 'openai'], ['model', 'equals', model], ['key_alias', 'contains', 'Browser'],
    ['principal', 'contains', 'browser-e2e'], ['route_id', 'equals', seed.routeId], ['upstream_account_id', 'equals', seed.upstreamId],
    ['cost_micros', 'greater_than_or_equal', 0], ['cost_micros', 'less_than_or_equal', 1_000_000_000],
  ]);
  const priced = await firstFilter.json() as RequestListResponse;
  assert.equal(priced.requests.length, 50);
  assert.equal(priced.next_cursor, null);
  assert.ok(priced.requests.every((request) => request.status_code === 200 && request.cost !== null),
    'numeric cost bounds must include only the fifty financially known requests');
  assert.deepEqual(await assertWindowedRequestCount(requestPanel.locator('.request-table'), 50), priced.requests.map(request => request.request_id));

  const errorDialog = await openTypedFilterDialog(builder);
  const costConditions = errorDialog.locator('.typed-filter-row').filter({
    has: page.locator('[data-filter-field="cost_micros"]'),
  });
  assert.equal(await costConditions.count(), 2);
  await costConditions.first().getByRole('button', { name: '删除', exact: true }).click();
  await costConditions.first().getByRole('button', { name: '删除', exact: true }).click();
  const status = await addTypedFilterCondition(errorDialog, 'status');
  await status.getByLabel('值').selectOption('error');
  const errorCode = await addTypedFilterCondition(errorDialog, 'error_code');
  await errorCode.getByLabel('值').fill('http_429');
  const errorFilterResponse = page.waitForResponse((response) => response.url().endsWith('/internal/v1/requests/query') && response.request().method() === 'POST');
  await errorDialog.getByRole('button', { name: '应用筛选', exact: true }).click();
  const errorFilter = await errorFilterResponse;
  assert.equal(errorFilter.status(), 200, await errorFilter.text());
  const errorAst = (errorFilter.request().postDataJSON() as { ast: { conditions: Array<{ field: string; value: { value: string } }> } }).ast;
  assert.deepEqual(errorAst.conditions.slice(0, -2), firstAst.conditions.slice(0, -2),
    'error drilldown removes only the numeric cost bounds, retaining all identity filters');
  assert.deepEqual(errorAst.conditions.slice(-2).map((condition) => [condition.field, condition.value.value]), [['status', 'error'], ['error_code', 'http_429']]);
  const rejected = await errorFilter.json() as RequestListResponse;
  assert.equal(rejected.requests.length, 1);
  assert.equal(rejected.next_cursor, null);
  assert.equal(rejected.requests[0].status_code, 429);
  assert.equal(rejected.requests[0].completed_at, null);
  assert.equal(rejected.requests[0].cost, null);
  assert.equal(rejected.requests[0].operational_terminal?.financial_state, 'unknown');
  assert.ok(!priced.requests.some((request) => request.request_id === rejected.requests[0].request_id),
    'unknown cost must not have matched a minimum cost of zero');
  assert.deepEqual(await assertWindowedRequestCount(requestPanel.locator('.request-table'), 1), rejected.requests.map(request => request.request_id));
  await assertContains(requestPanel.locator('tbody'), '429');
  await assertContains(requestPanel.locator('tbody'), '已记录原因: 上游服务在响应开始时返回了错误状态');
  assert.doesNotMatch(await requestPanel.locator('tbody').innerText(), /http_429/);
  await requestPanel.getByRole('button', { name: /请求详情$/ }).click();
  const requestDrawer = page.getByRole('dialog');
  await assertContains(requestDrawer, '429');
  await requestDrawer.getByRole('button', { name: '技术详情', exact: true }).click();
  await assertContains(requestDrawer, 'mock observable rate limit');
  await requestDrawer.getByRole('button', { name: '关闭', exact: true }).click();

  const clearedResponse = page.waitForResponse((response) => {
    const request = response.request();
    const url = new URL(response.url());
    return url.origin === (runtime.oidc?.origin ?? baseURL.origin) && url.pathname === '/internal/v1/requests/query'
      && request.method() === 'POST' && request.postDataJSON()?.tenant_external_id === tenant
      && request.postDataJSON()?.ast?.conditions?.length === 0;
  });
  await builder.getByRole('button', { name: '清除', exact: true }).click();
  const cleared = await clearedResponse;
  assert.equal(cleared.status(), 200);
  assert.equal(await cleared.finished(), null);
  const restored = await cleared.json() as RequestListResponse;
  assert.equal(restored.requests.length, 51);
  assert.equal(restored.next_cursor, null);
  assert.deepEqual(await assertWindowedRequestCount(requestPanel.locator('.request-table'), 51), restored.requests.map(request => request.request_id));
});

Then('租户边界和未认证请求在解析正文前生效', async function () {
  const seed = runtime.requireSeed();
  const crossTenant = await fetch(new URL('/internal/v1/stats?tenant_external_id=another-tenant', baseURL), {
    headers: { Authorization: `Bearer ${seed.serviceCredential}` },
  });
  assert.equal(crossTenant.status, 403);

  const malformedWithoutAuthentication = await fetch(new URL('/internal/v1/keys', baseURL), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: '{malformed-json',
  });
  assert.equal(malformedWithoutAuthentication.status, 401);
});

When('管理员维护统一上游和模型路由', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const bulkQuotaReads = new Set<Promise<void>>();
  const accountIds = [seed.upstreamId, seed.otherUpstreamId];
  if (runtime.oidcOAuthAccount) accountIds.push(runtime.oidcOAuthAccount.id);
  const quotaPaths = accountIds.map(id => `/internal/v1/upstreams/${id}/quota`);
  const startedQuotaReads = new Map(quotaPaths.map(path => [path, 0]));
  const trackBulkQuotaRead = (request: Request) => {
    const url = new URL(request.url());
    if (request.method() !== 'GET' || url.origin !== (runtime.oidc?.origin ?? baseURL.origin) || !startedQuotaReads.has(url.pathname)
      || url.searchParams.get('tenant_external_id') !== tenant
      || url.searchParams.get('fresh') !== 'true' || url.searchParams.get('trigger') !== 'bulk') return;
    startedQuotaReads.set(url.pathname, startedQuotaReads.get(url.pathname)! + 1);
    const completed = (async () => {
      const response = await request.response();
      assert.ok(response, 'an initiated bulk quota read must return before leaving the account page');
      assert.equal(response.status(), 200);
      assert.equal(await response.finished(), null, 'bulk quota response must complete before navigation');
    })();
    void completed.catch(() => undefined);
    bulkQuotaReads.add(completed);
  };
  page.on('request', trackBulkQuotaRead);
  const expectQuotaBatch = (expectedPaths: readonly string[]) => {
    const before = new Map(startedQuotaReads);
    return async () => {
      await eventually(() => {
        for (const path of expectedPaths) assert.ok(startedQuotaReads.get(path)! > before.get(path)!,
          'each expected seeded account must start its own quota read');
      });
      while (bulkQuotaReads.size) {
        const batch = [...bulkQuotaReads];
        for (const completed of batch) bulkQuotaReads.delete(completed);
        await Promise.all(batch);
      }
      const count = [...startedQuotaReads.values()].reduce((sum, value) => sum + value, 0);
      const toolbar = page.locator('.quota-read-toolbar');
      await assertExactText(toolbar.getByRole('status'), `已完成 ${expectedPaths.length} / ${expectedPaths.length}，结果见各账号`);
      assert.equal(await toolbar.getByRole('button', { name: '刷新全部上游额度', exact: true }).isEnabled(), true);
      assert.equal([...startedQuotaReads.values()].reduce((sum, value) => sum + value, 0), count,
        'the completed UI batch must not start another read while sealing navigation');
      return count;
    };
  };
  const assertQuotaBatchClosed = (count: number) => assert.equal(
    [...startedQuotaReads.values()].reduce((sum, value) => sum + value, 0), count,
    'navigation must not leave an unobserved new quota batch behind');
  const firstQuotaBatch = expectQuotaBatch(quotaPaths);
  const groupListRequests: string[] = [];
  const trackGroupList = (request: Request) => {
    const url = new URL(request.url());
    if (request.method() === 'GET' && url.pathname === '/internal/v1/transport-proxy-groups') groupListRequests.push(url.pathname);
  };
  page.on('request', trackGroupList);
  const proxyAccess = page.waitForResponse(response => response.request().method() === 'GET'
    && new URL(response.url()).pathname === '/internal/v1/transport-proxy-groups/access');

  await openAppRoute(page, 'operator', 'providers');
  const proxyAccessResponse = await proxyAccess;
  assert.equal(proxyAccessResponse.status(), 200);
  assert.equal(new URL(proxyAccessResponse.url()).search, '');
  assert.deepEqual(await proxyAccessResponse.json(), { can_manage: false });
  if ((page.viewportSize()?.width ?? 1280) < 900) {
    const menu = page.locator('.app-mobile-menu');
    if (await menu.getAttribute('aria-expanded') !== 'true') await menu.click();
  }
  const proxyGroupsLink = page.locator('.app-navigation a[href="/proxy-groups"]');
  const firstQuotaCount = await firstQuotaBatch();
  await assertNoCount(proxyGroupsLink);
  // A tenant operator cannot navigate to global proxy groups. A saved URL
  // must resolve to the first permitted page without mounting the workspace.
  const bookmarked = await page.goto(new URL('/proxy-groups', page.url()).href);
  assert.equal(bookmarked?.status(), 200);
  await page.waitForURL(url => url.pathname === '/');
  await page.locator('.overview-trends .overview-trend-grid').waitFor();
  assertQuotaBatchClosed(firstQuotaCount);
  const proxyGroups = page.locator('.proxy-groups-page');
  await assertNoCount(proxyGroupsLink);
  await assertNoCount(proxyGroups);
  assert.equal(await page.locator('.app-navigation a[href="/"]').getAttribute('aria-current'), 'page');
  await assertNoCount(proxyGroups.getByRole('button', { name: '新建代理组', exact: true }));
  await assertNoCount(proxyGroups.locator('form'));
  assert.deepEqual(groupListRequests, []);
  const returnedQuotaBatch = expectQuotaBatch(quotaPaths);
  await openAppRoute(page, 'operator', 'providers');
  await assertVisible(page.locator('.provider-list'));
  assert.equal(new URL(page.url()).pathname, '/providers');
  await returnedQuotaBatch();
  const onboarding = page.locator('.create-journey');
  await onboarding.locator('[data-workspace-toggle]').click();
  await assertVisible(onboarding.getByRole('button', { name: 'API 凭据', exact: true }));
  await assertVisible(onboarding.getByRole('button', { name: '账户授权', exact: true }));
  await onboarding.locator('[data-workspace-toggle]').click();
  await assertVisible(page.getByText('Browser mock upstream', { exact: true }));
  const providerAccount = page.locator(`.provider-account[data-upstream-id="${seed.upstreamId}"]`);
  await assertContains(providerAccount, 'API 凭据');
  await assertContains(providerAccount, '1 条路由');
  await providerAccount.getByRole('button', { name: '管理账号', exact: true }).click();
  const providerWorkspace = page.locator(`[id="provider-details-${seed.upstreamId}"]`);
  await assertVisible(providerWorkspace);
  assert.equal(await page.locator('.provider-list').isVisible(), false);
  await providerWorkspace.getByRole('button', { name: '近期可用性', exact: true }).click();
  const accountSettings = providerWorkspace.getByRole('region', { name: '账号设置与授权操作', exact: true });
  await assertVisible(accountSettings);
  const healthPath = `/internal/v1/upstreams/${seed.upstreamId}/health`;
  let manualHealthPosts = 0;
  await page.route((url) => url.pathname === healthPath, async (route) => {
    if (route.request().method() === 'POST') manualHealthPosts += 1;
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        account_id: seed.upstreamId,
        status: 'unhealthy',
        error_code: 'rate_limited',
        source: 'connection_probe',
        checked_at: Date.UTC(2026, 0, 1),
        latency_ms: 12,
      }),
    });
  });
  await accountSettings.getByRole('button', { name: '运行主动健康检查', exact: true }).click();
  assert.equal(manualHealthPosts, 1);
  const manualHealth = providerWorkspace.locator('.provider-manual-health');
  await assertContains(manualHealth, '上游限流中');
  await assertContains(manualHealth, 'rate_limited');
  await assertNoCount(manualHealth.locator('.status.ok'));
  const disabledProvider = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'PATCH'
      && url.pathname === `/internal/v1/upstreams/${seed.upstreamId}`;
  });
  await providerWorkspace.getByRole('button', { name: '危险操作', exact: true }).click();
  const disabledQuotaBatch = expectQuotaBatch(quotaPaths.filter(path => path !== quotaPaths[0]));
  await providerWorkspace.getByRole('button', { name: '停用', exact: true }).click();
  assert.equal((await disabledProvider).status(), 200);
  await assertContains(providerWorkspace, '已停用');
  await assertNotContains(providerWorkspace, '上游限流中');
  await providerWorkspace.getByRole('button', { name: '返回账号列表', exact: true }).click();
  await assertNoCount(providerWorkspace);
  await page.locator('[data-resource-list-status-filter]').getByRole('button', { name: /显示非正常状态/ }).click();
  await assertContains(providerAccount, '已停用');
  await assertNotContains(providerAccount, '上游限流中');
  await disabledQuotaBatch();
  await providerAccount.getByRole('button', { name: '管理账号', exact: true }).click();
  await providerWorkspace.getByRole('button', { name: '危险操作', exact: true }).click();
  const enabledQuotaBatch = expectQuotaBatch(quotaPaths);
  await providerWorkspace.getByRole('button', { name: '启用', exact: true }).click();
  await assertContains(providerWorkspace, '正常');
  await providerWorkspace.getByRole('button', { name: '返回账号列表', exact: true }).click();
  await assertNoCount(providerWorkspace);
  const enabledAccountStatus = providerAccount.locator('.provider-directory-summary > .status');
  await assertVisible(enabledAccountStatus);
  await assertExactText(enabledAccountStatus, '已启用');
  const finalQuotaCount = await enabledQuotaBatch();
  await onboarding.locator('[data-workspace-toggle]').click();
  await onboarding.getByRole('button', { name: '账户授权', exact: true }).click();
  await assertContains(onboarding.getByLabel('服务提供商'), 'OpenAI Codex');

  const leaveAuthorization = page.getByRole('dialog', { name: '请确认操作', exact: true });
  assertQuotaBatchClosed(finalQuotaCount);
  await Promise.all([
    openAppRoute(page, 'operator', 'routes'),
    (async () => {
      await assertVisible(leaveAuthorization);
      await assertExactText(leaveAuthorization.locator('p'), '离开授权页？授权可能尚未完成。已提交的请求会继续处理，结果可能仍未确认。返回后先检查账号状态。结果未确认时，先不要再提交一次。');
      assert.equal(new URL(page.url()).pathname, '/providers');
      await leaveAuthorization.getByRole('button', { name: '确认继续', exact: true }).click();
    })(),
  ]);
  await assertNoCount(leaveAuthorization);
  assertQuotaBatchClosed(finalQuotaCount);
  page.off('request', trackBulkQuotaRead);
  page.off('request', trackGroupList);
  assert.deepEqual(groupListRequests, [], 'tenant operator must never probe the global-only group list');
  const routeRow = page.locator('tbody tr').filter({ hasText: model });
  await assertContains(routeRow, 'Browser mock upstream');
  await routeRow.getByRole('button', { name: '编辑', exact: true }).click();
  const routeEditor = page.locator('.create-journey');
  const synchronizedModels = page.waitForResponse((response) => response.url().includes(`/internal/v1/upstreams/${seed.upstreamId}/models/sync`) && response.request().method() === 'POST');
  await routeEditor.getByRole('button', { name: '同步模型', exact: true }).click();
  assert.equal((await synchronizedModels).status(), 200);
  await assertContains(routeEditor.locator('.catalog-status'), '已同步 1 个候选提供商的模型目录');
  const catalogSearch = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return url.pathname === '/internal/v1/upstream-models' && url.searchParams.get('q') === 'mock-provider-model-v2';
  });
  await routeEditor.getByLabel('上游模型').fill('mock-provider-model-v2');
  const catalogResponse = await catalogSearch;
  assert.equal(catalogResponse.status(), 200);
  assert.equal(new URL(catalogResponse.url()).searchParams.get('account_ids'), seed.upstreamId);
  const catalog = await catalogResponse.json() as { data: Array<{ id: string }> };
  assert.ok(catalog.data.some((catalogModel) => catalogModel.id === 'mock-provider-model-v2'));
  await routeEditor.locator('.shared-model-popover').getByRole('option').filter({ hasText: 'mock-provider-model-v2' }).first().click();
  const updatedRoute = page.waitForResponse((response) => response.url().endsWith(`/internal/v1/model-routes/${seed.routeId}`) && response.request().method() === 'PUT');
  await routeEditor.getByRole('button', { name: '保存', exact: true }).click();
  const updatedRouteResponse = await updatedRoute;
  assert.equal(updatedRouteResponse.status(), 200, await updatedRouteResponse.text());
  const routeUpdated = page.getByRole('status').filter({ hasText: '路由已更新' });
  await assertVisible(routeUpdated);
  await assertContains(routeUpdated, '路由已更新');
  await assertContains(routeRow, 'mock-provider-model-v2');
  await routeRow.getByRole('button', { name: '停用', exact: true }).click();
  await page.locator('[data-resource-list-status-filter]').getByRole('button', { name: /显示非正常状态/ }).click();
  await assertContains(routeRow, '已停用');
  await routeRow.getByRole('button', { name: '启用', exact: true }).click();
  await assertContains(routeRow, '已启用');
});

Then('中英文新增上游使用面向操作的产品文案', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await openAppRoute(page, 'operator', 'providers');
  const onboarding = page.locator('.create-journey');
  await assertVisible(page.getByRole('heading', { name: '上游服务', exact: true }));
  await onboarding.locator('[data-workspace-toggle]').click();
  await assertVisible(onboarding.getByRole('heading', { name: '新增上游', exact: true }));
  await assertContains(onboarding, '修改连接或凭据会影响使用该账号的模型请求。');
  await assertVisible(onboarding.getByRole('button', { name: 'API 凭据', exact: true }));
  await onboarding.getByLabel('服务提供商').click();
  await assertVisible(onboarding.getByRole('option', { name: /Browser dual method/ }));
  await page.keyboard.press('Escape');
  await onboarding.getByRole('button', { name: '账户授权', exact: true }).click();
  await assertVisible(onboarding.getByLabel('服务提供商'));
  await onboarding.getByLabel('服务提供商').click();
  for (const provider of ['Browser dual method', 'Cursor', 'Anthropic Claude', 'GitHub Copilot', 'OpenAI Codex']) {
    await assertVisible(onboarding.getByRole('option', { name: new RegExp(`^${provider}`) }));
  }
  await onboarding.getByRole('option', { name: /^OpenAI Codex/ }).click();
  await appPreferenceControls(page).getByRole('button', { name: 'English', exact: true }).click();
  await onboarding.getByLabel('Service provider').click();
  for (const provider of ['Browser dual method', 'Cursor', 'Anthropic Claude', 'GitHub Copilot', 'OpenAI Codex']) {
    await assertVisible(onboarding.getByRole('option', { name: new RegExp(`^${provider}`) }));
  }
  await page.keyboard.press('Escape');
  await appPreferenceControls(page).getByRole('button', { name: '中文', exact: true }).click();
  await onboarding.getByLabel('连接名称').fill('codex-primary');
  assert.equal(await onboarding.getByRole('button', { name: '开始登录', exact: true }).isEnabled(), true, 'Codex supports the server default egress');
  await onboarding.getByRole('checkbox', { name: '使用账号网络代理', exact: true }).check();
  assert.equal(await onboarding.getByRole('button', { name: '开始登录', exact: true }).isDisabled(), true, 'the selected proxy waits for a valid address');
  await onboarding.locator('.upstream-proxy-editor input').fill('socks5h://10.0.0.10:1080');
  await onboarding.getByRole('button', { name: '开始登录', exact: true }).click();
  const deviceAuthorization = onboarding.locator('.device-authorization');
  await assertContains(deviceAuthorization, '在 OpenAI 页面确认本次登录');
  await assertContains(deviceAuthorization, 'SAFE-CODE');
  const loginUrl = new URL('/ui-assets/token-center-icon-32.png?oauth-login=1', baseURL).toString();
  const copyLogin = onboarding.getByRole('button', { name: '复制登录地址', exact: true });
  const openLogin = onboarding.getByRole('link', { name: '打开授权页', exact: true });
  await assertAttribute(openLogin, 'href', loginUrl);
  await assertAttribute(openLogin, 'target', '_blank');
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write']);
  await copyLogin.click();
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), loginUrl);
  const popupPromise = page.context().waitForEvent('page');
  await openLogin.click();
  const popup = await popupPromise;
  await popup.waitForURL(/token-center-icon-32\.png\?oauth-login=1$/);
  await popup.close();
  await assertNoCount(onboarding.getByRole('button', { name: '检查授权结果', exact: true }));
  const polledCodex = page.waitForResponse((response) => response.url().endsWith('/internal/v1/oauth/codex/poll') && response.request().method() === 'POST');
  assert.equal((await polledCodex).status(), 200);
  await assertNotContains(page.locator('body'), 'CPA');
  await assertNotContains(page.locator('body'), 'Bridge');
  await assertNotContains(page.locator('body'), '订阅桥接');
  await assertNotContains(page.locator('body'), '插件 OAuth Adapter');

  await appPreferenceControls(page).getByRole('button', { name: 'English', exact: true }).click();
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await assertVisible(onboarding.getByRole('heading', { name: 'Add upstream', exact: true }));
  await assertContains(onboarding, 'Connection or credential changes affect model requests using that account.');
  await assertVisible(onboarding.getByRole('button', { name: 'API credential', exact: true }));
  await assertVisible(onboarding.getByRole('button', { name: 'Account authorization', exact: true }));
  await assertVisible(onboarding.getByLabel('Service provider'));
  await assertContains(onboarding.getByLabel('Service provider'), 'OpenAI Codex');
  assert.equal(await onboarding.getByLabel('Service provider').isDisabled(), true, 'an in-progress authorization keeps its selected provider locked');
  await assertContains(deviceAuthorization, 'Confirm this login on OpenAI');
  await assertNotContains(page.locator('body'), 'CPA');
  await assertNotContains(page.locator('body'), 'Bridge');
  await assertNotContains(page.locator('body'), 'Subscription bridge');
  await assertNotContains(page.locator('body'), 'Plugin OAuth adapter');
});

When('管理员用键盘创建提供商组和路由组', { timeout: 120_000 }, async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await openAppRoute(page, 'operator', 'routes');
  await assertVisible(page.locator('.group-manager[data-group-kind="provider"]'));
  await assertVisible(page.locator('.group-manager[data-group-kind="route"]'));
  const providerGroups = page.locator('.group-manager[data-group-kind="provider"]');
  await providerGroups.getByLabel('组名称').first().fill('主力提供商');
  const createdProviderGroup = page.waitForResponse((response) => response.url().endsWith('/internal/v1/provider-groups') && response.request().method() === 'POST');
  await providerGroups.getByRole('button', { name: '创建组', exact: true }).click();
  const providerGroupResponse = await createdProviderGroup;
  assert.equal(providerGroupResponse.status(), 201);
  const providerGroup = await providerGroupResponse.json() as { id: string };
  const memberInput = providerGroups.getByRole('combobox', { name: '提供商成员', exact: true });
  await memberInput.fill('Browser mock');
  await memberInput.press('ArrowDown');
  await memberInput.press('Enter');
  await assertContains(providerGroups.locator('.selection-chip'), 'Browser mock upstream');
  await memberInput.press('Backspace');
  await assertNoCount(providerGroups.locator('.selection-chip'));
  await memberInput.fill('Browser mock');
  await memberInput.press('Enter');
  await memberInput.press('Escape');
  await assertAttribute(memberInput, 'aria-expanded', 'false');
  const savedProviderMembers = page.waitForResponse((response) => response.url().includes('/internal/v1/provider-groups/') && response.url().endsWith('/members') && response.request().method() === 'PUT');
  await providerGroups.getByRole('button', { name: '保存成员', exact: true }).click();
  const providerMembersResponse = await savedProviderMembers;
  assert.equal(providerMembersResponse.status(), 200);
  const providerMembersPayload = providerMembersResponse.request().postDataJSON() as Record<string, unknown>;
  assert.deepEqual(Object.keys(providerMembersPayload).sort(), ['expected_updated_at', 'member_ids', 'tenant_external_id']);
  assert.deepEqual(providerMembersPayload.member_ids, [seed.upstreamId]);

  await connectOperator(this, 'dark');
  await openAppRoute(page, 'operator', 'routes');
  const reloadedProviderGroups = page.locator('.group-manager[data-group-kind="provider"]');
  await assertContains(reloadedProviderGroups, '主力提供商');
  await assertContains(reloadedProviderGroups.locator('.selection-chip'), 'Browser mock upstream');

  const staleCredentialId = '00000000-0000-4000-8000-000000000001';
  let staleLookupStarted!: () => void;
  const staleLookupRequest = new Promise<void>((resolve) => { staleLookupStarted = resolve; });
  let releaseStaleLookup!: () => void;
  const staleLookupRelease = new Promise<void>((resolve) => { releaseStaleLookup = resolve; });
  let targetLookupStarted!: () => void;
  const targetLookupRequest = new Promise<void>((resolve) => { targetLookupStarted = resolve; });
  let releaseTargetFailure!: () => void;
  const targetFailureRelease = new Promise<void>((resolve) => { releaseTargetFailure = resolve; });
  let targetAttempts = 0;
  await page.route('**/internal/v1/keys?*', async (route) => {
    const keyId = new URL(route.request().url()).searchParams.get('key_id');
    if (keyId === staleCredentialId) {
      staleLookupStarted();
      await staleLookupRelease;
      try {
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify([{ key_id: staleCredentialId, alias: 'stale form result' }]),
        });
      } catch {
        // Unmounting the owning form aborts the browser request before this
        // deliberately late response is released.
      }
      return;
    }
    if (keyId !== seed.clientKeyId) {
      await route.fallback();
      return;
    }
    targetAttempts += 1;
    if (targetAttempts === 1) {
      targetLookupStarted();
      await targetFailureRelease;
      await route.fulfill({
        status: 503,
        contentType: 'application/json',
        body: JSON.stringify({ error: { message: '凭据查询暂时不可用' } }),
      });
      return;
    }
    await route.continue();
  });

  const existingRoute = page.locator('tbody tr').filter({ hasText: model });
  await existingRoute.getByRole('button', { name: '编辑', exact: true }).click();
  const staleEditor = page.locator('.create-journey');
  await openIndividualAuthorization(staleEditor, 'credential');
  const staleCredentialField = staleEditor.locator('.multi-combobox').filter({
    has: page.getByRole('combobox', { name: '授权给具体凭据', exact: true }),
  });
  const staleInput = staleCredentialField.getByRole('combobox', { name: '授权给具体凭据', exact: true });
  await staleInput.fill(staleCredentialId);
  await staleLookupRequest;
  await assertContains(staleCredentialField.getByRole('status'), '正在查找凭据');
  const staleRequestFailed = page.waitForEvent('requestfailed', (request) => new URL(request.url()).searchParams.get('key_id') === staleCredentialId);
  await staleEditor.locator('[data-workspace-toggle]').click();
  releaseStaleLookup();
  await staleRequestFailed;
  await assertNoCount(page.getByText('stale form result', { exact: true }));

  const routeEditor = page.locator('.create-journey');
  await routeEditor.locator('[data-workspace-toggle]').click();
  await routeEditor.getByLabel('公开模型').fill(groupedModel);
  await routeEditor.getByRole('button', { name: '按上游组选择与排除', exact: true }).click();
  const includeProviders = routeEditor.getByRole('combobox', { name: '包含提供商组', exact: true });
  await includeProviders.fill('主力');
  const groupCatalog = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('include_provider_group_ids') === providerGroup.id
      && !url.searchParams.has('q');
  });
  await includeProviders.press('Enter');
  await assertContains(includeProviders.locator('..').locator('.selection-chip'), '主力提供商');
  const groupCatalogResponse = await groupCatalog;
  assert.equal(groupCatalogResponse.status(), 200);
  const groupedCatalog = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('include_provider_group_ids') === providerGroup.id
      && url.searchParams.get('q') === 'mock-provider-model';
  });
  await routeEditor.getByLabel('上游模型').fill('mock-provider-model');
  const groupedCatalogResponse = await groupedCatalog;
  assert.equal(groupedCatalogResponse.status(), 200);
  const groupedCatalogBody = await groupedCatalogResponse.json() as { data: Array<{ id: string }> };
  assert.ok(groupedCatalogBody.data.some((catalogModel) => catalogModel.id === 'mock-provider-model'));
  const createRouteButton = routeEditor.getByRole('button', { name: '创建路由', exact: true });
  await eventually(async () => assert.equal(await createRouteButton.isEnabled(), true), 10_000, 'group-only route did not become valid after catalog search');
  const routeAccess = routeEditor.getByRole('button', { name: '3. 模型访问授权', exact: true });
  if (await routeAccess.getAttribute('aria-expanded') === 'false') await routeAccess.click();
  const routeGroupInput = routeEditor.getByRole('combobox', { name: '所属路由组', exact: true });
  await routeGroupInput.fill('默认路由');
  const routeGroupListId = await routeGroupInput.getAttribute('aria-controls');
  assert.ok(routeGroupListId);
  await assertContains(routeEditor.locator(`#${routeGroupListId}`).getByRole('option'), '创建路由组“默认路由”');
  await routeGroupInput.press('Enter');
  await openIndividualAuthorization(routeEditor, 'credential');
  const exactCredentialField = routeEditor.locator('.multi-combobox').filter({
    has: page.getByRole('combobox', { name: '授权给具体凭据', exact: true }),
  });
  const exactCredentials = exactCredentialField.getByRole('combobox', { name: '授权给具体凭据', exact: true });
  await exactCredentials.fill(seed.clientKeyId);
  await targetLookupRequest;
  await assertContains(exactCredentialField.getByRole('status'), '正在查找凭据');
  await assertNotContains(exactCredentialField, '没有匹配项');
  releaseTargetFailure();
  await assertContains(exactCredentialField.getByRole('alert'), '凭据查询暂时不可用');
  const retriedExactCredential = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/keys'
      && url.searchParams.get('key_id') === seed.clientKeyId
      && response.status() === 200;
  });
  await exactCredentialField.getByRole('button', { name: '重试', exact: true }).click();
  await retriedExactCredential;
  const exactCredentialOption = exactCredentialField.getByRole('option').filter({ hasText: seed.clientKeyId });
  await assertCount(exactCredentialOption, 1);
  await exactCredentials.press('ArrowDown');
  await eventually(async () => {
    const activeCredentialId = await exactCredentials.getAttribute('aria-activedescendant');
    assert.ok(activeCredentialId);
    assert.equal(await exactCredentialOption.getAttribute('id'), activeCredentialId);
  }, 10_000, 'exact credential did not become the active keyboard option');
  await exactCredentials.press('Enter');
  await exactCredentials.press('Escape');
  const createdRoute = page.waitForResponse((response) => response.url().endsWith('/internal/v1/model-routes') && response.request().method() === 'POST');
  await createRouteButton.click();
  const createdRouteResponse = await createdRoute;
  assert.equal(createdRouteResponse.status(), 201);
  const createdRoutePayload = createdRouteResponse.request().postDataJSON() as Record<string, unknown>;
  assert.equal(Object.hasOwn(createdRoutePayload, 'upstream_account_id'), false);
  assert.deepEqual(createdRoutePayload.upstream_account_ids, []);
  assert.deepEqual(createdRoutePayload.included_provider_group_ids, [providerGroup.id]);
  assert.deepEqual(createdRoutePayload.route_group_names, ['默认路由']);
  assert.deepEqual(createdRoutePayload.granted_credential_ids, [seed.clientKeyId]);
  assert.equal(createdRoutePayload.custom_model_confirmed, false);
  const routeRow = page.locator('tbody tr').filter({ hasText: groupedModel });
  await assertVisible(routeRow);

  await connectOperator(this, 'dark');
  await openAppRoute(page, 'operator', 'routes');
  const reloadedRouteGroups = page.locator('.group-manager[data-group-kind="route"]');
  await assertContains(reloadedRouteGroups, '默认路由');
  await assertContains(reloadedRouteGroups.locator('.selection-chip'), groupedModel);
});

Then('提供商组参与路由候选而路由组参与凭据授权', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await openAppRoute(page, 'operator', 'credentials');
  const credential = page.locator('.managed-resource').filter({ has: page.locator(`b[title*="${seed.clientKeyId}"]`) });
  const openedRouting = page.waitForResponse((response) => response.url().includes(`/internal/v1/keys/${seed.clientKeyId}/routing`) && response.request().method() === 'GET');
  await credential.getByRole('button', { name: '更多操作', exact: true }).click();
  await page.getByRole('menuitem', { name: '编辑', exact: true }).click();
  const openedRoutingResponse = await openedRouting;
  assert.equal(openedRoutingResponse.status(), 200, `${openedRoutingResponse.request().method()} ${openedRoutingResponse.url()} ${await openedRoutingResponse.text()}`);
  const routing = page.locator('.credential-active-editor .routing-editor');
  await assertVisible(routing);
  // `has` is evaluated relative to each field: do not embed the routing
  // ancestor again, or an existing selected chip becomes unlocatable.
  const routeGroupField = routing.locator('.multi-combobox').filter({ has: page.getByRole('combobox', { name: '路由组', exact: true }) });
  const routeGroupInput = routeGroupField.getByRole('combobox', { name: '路由组', exact: true });
  const selectedRouteGroups = routeGroupField.locator('.selection-chip-label');
  await routeGroupInput.fill('默认路由');
  await routeGroupInput.press('Enter');
  await assertCount(selectedRouteGroups, 1);
  await assertExactText(selectedRouteGroups, '默认路由');
  const routingSaved = page.waitForResponse((response) => response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/routing`) && response.request().method() === 'PUT');
  await page.locator('.credential-active-editor .inline-editor').getByRole('button', { name: '保存', exact: true }).click();
  const routingSavedResponse = await routingSaved;
  assert.equal(routingSavedResponse.status(), 200);
  const routingPayload = routingSavedResponse.request().postDataJSON() as Record<string, unknown>;
  assert.equal(Object.hasOwn(routingPayload, 'expected_updated_at'), false);
  assert.equal(typeof routingPayload.expected_grant_revision, 'number');
  assert.ok(Array.isArray(routingPayload.route_group_ids));
  assert.equal(routingPayload.route_group_ids.length, 1, 'saving the selected group must persist exactly one group grant');
  await credential.getByRole('button', { name: '更多操作', exact: true }).click();
  await page.getByRole('menuitem', { name: '编辑', exact: true }).click();
  await assertContains(selectedRouteGroups, '默认路由');
  await assertContains(routing, '已保存授权关联');
  await assertContains(routing, '能否用上，看账号和路由当时的状态');

  const credentialRoutingPath = `/internal/v1/keys/${seed.clientKeyId}/routing?tenant_external_id=${encodeURIComponent(tenant)}`;
  const current = await requestJson<{ route_ids: string[]; route_group_ids: string[]; grant_revision: number }>(credentialRoutingPath, { credential: seed.serviceCredential });
  assert.deepEqual(current.route_group_ids, routingPayload.route_group_ids, 'the reopened selected chip corresponds to the authoritative persisted group grant');
  await requestJson(`/internal/v1/keys/${seed.clientKeyId}/routing`, {
    method: 'PUT',
    credential: seed.serviceCredential,
    body: { tenant_external_id: tenant, route_ids: current.route_ids, route_group_ids: [], expected_grant_revision: current.grant_revision },
  });
  const staleSave = page.waitForResponse((response) => response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/routing`) && response.request().method() === 'PUT');
  await routeGroupField.locator('.selection-chip button').click();
  await page.locator('.credential-active-editor .inline-editor').getByRole('button', { name: '保存', exact: true }).click();
  assert.equal((await staleSave).status(), 409);
  await assertContains(page.locator('.create-journey').getByRole('alert'), '你的草稿已保留');
  await assertNoCount(selectedRouteGroups);
  await page.locator('.create-journey [data-workspace-toggle]').click();
  await credential.getByRole('button', { name: '更多操作', exact: true }).click();
  await page.getByRole('menuitem', { name: '编辑', exact: true }).click();
  await assertVisible(routeGroupInput);
  await assertNoCount(selectedRouteGroups);
  await routeGroupInput.fill('默认路由');
  await routeGroupInput.press('Enter');
  const retrySave = page.waitForResponse((response) => response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/routing`) && response.request().method() === 'PUT');
  await page.locator('.credential-active-editor .inline-editor').getByRole('button', { name: '保存', exact: true }).click();
  const retryResponse = await retrySave;
  assert.equal(retryResponse.status(), 200);
  const retryPayload = retryResponse.request().postDataJSON() as Record<string, unknown>;
  assert.deepEqual(retryPayload.route_group_ids, routingPayload.route_group_ids, 'retry regrants the same explicitly selected group, not catalog options');
  assert.deepEqual(retryPayload.route_ids, current.route_ids, 'group changes must preserve existing individual route grants');
});

When('管理员创建凭据组并按组筛选凭据', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const [routing, models] = await Promise.all([
    requestJson(`/internal/v1/keys/${seed.clientKeyId}/routing?tenant_external_id=${encodeURIComponent(tenant)}`, { credential: seed.serviceCredential }),
    requestJson('/v1/models', { credential: seed.clientCredential }),
  ]);
  credentialGroupObservations.set(this, { routing, models });
  await page.locator('.credential-group-workspace').getByRole('button', { name: '凭据组', exact: true }).click();
  const credentialGroups = page.locator('.group-manager[data-group-kind="credential"]');
  await assertNoCount(page.locator('.group-manager[data-group-kind="provider"]'));
  await assertNoCount(page.locator('.group-manager[data-group-kind="route"]'));
  await credentialGroups.getByLabel('组名称').first().fill('测试凭据');
  const createdCredentialGroup = page.waitForResponse((response) => response.url().endsWith('/internal/v1/credential-groups') && response.request().method() === 'POST');
  await credentialGroups.getByRole('button', { name: '创建组', exact: true }).click();
  assert.equal((await createdCredentialGroup).status(), 201);
  const memberInput = credentialGroups.getByRole('combobox', { name: '凭据成员', exact: true });
  await memberInput.fill(seed.clientKeyId);
  await memberInput.press('ArrowDown');
  await memberInput.press('Enter');
  await memberInput.press('Escape');
  await assertAttribute(memberInput, 'aria-expanded', 'false');
  const savedMembers = page.waitForResponse((response) => response.url().includes('/internal/v1/credential-groups/') && response.url().endsWith('/members') && response.request().method() === 'PUT');
  await credentialGroups.getByRole('button', { name: '保存成员', exact: true }).click();
  const credentialMembersResponse = await savedMembers;
  assert.equal(credentialMembersResponse.status(), 200);
  const credentialMembersPayload = credentialMembersResponse.request().postDataJSON() as Record<string, unknown>;
  assert.deepEqual(Object.keys(credentialMembersPayload).sort(), ['expected_updated_at', 'member_ids', 'tenant_external_id']);
  assert.deepEqual(credentialMembersPayload.member_ids, [seed.clientKeyId]);
  await connectOperator(this, 'dark');
  await openAppRoute(page, 'operator', 'credentials');
  await page.getByLabel('按凭据组筛选').selectOption({ label: '测试凭据' });
  await assertCount(page.locator('.managed-resource').filter({ has: page.locator(`b[title*="${seed.clientKeyId}"]`) }), 1);
  await assertNoCount(page.locator('.managed-resource').filter({ has: page.locator(`b[title*="${seed.otherClientKeyId}"]`) }));
});

Then('凭据组只用于分类且不改变凭据授权或可用模型', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const before = credentialGroupObservations.get(this);
  assert.ok(before, '应在修改凭据组前记录路由权限');
  const [routingAfter, modelsAfter] = await Promise.all([
    requestJson(`/internal/v1/keys/${seed.clientKeyId}/routing?tenant_external_id=${encodeURIComponent(tenant)}`, { credential: seed.serviceCredential }),
    requestJson('/v1/models', { credential: seed.clientCredential }),
  ]);
  assert.deepEqual(routingAfter, before.routing, '凭据组成员变更不应改变路由授权摘要');
  assert.deepEqual(modelsAfter, before.models, '凭据组成员变更不应改变可用模型');
  await page.getByLabel('按凭据组筛选').selectOption('all');
  const credential = page.locator('.managed-resource').filter({ has: page.locator(`b[title*="${seed.clientKeyId}"]`) });
  await credential.getByRole('button', { name: '更多操作', exact: true }).click();
  await page.getByRole('menuitem', { name: '编辑', exact: true }).click();
  const routing = page.locator('.credential-active-editor .routing-editor');
  await assertVisible(routing);
  await assertContains(routing, '已保存授权关联');
  await assertContains(routing, '能否用上，看账号和路由当时的状态');
  await assertContains(routing, '默认路由');
  await assertNotContains(routing, '测试凭据');
  const routeGroupInput = routing.getByRole('combobox', { name: '路由组', exact: true });
  await routeGroupInput.fill('不存在的权限组');
  await assertNotContains(routing.locator('.combobox-popover'), '创建');
  await routeGroupInput.press('Escape');
  await openAppRoute(page, 'operator', 'routes');
  const routeRow = page.locator('tbody tr').filter({ hasText: model });
  await routeRow.getByRole('button', { name: '编辑', exact: true }).click();
  const routeEditor = page.locator('.create-journey');
  await assertNotContains(routeEditor, '测试凭据');
  await assertNoCount(routeEditor.getByLabel('凭据组'));
});
