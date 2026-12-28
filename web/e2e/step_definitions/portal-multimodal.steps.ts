import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { waitForIndividualAuthorization } from './form-authorization.support.js';
import { readFile } from 'node:fs/promises';
import { Given, Then, When } from '@cucumber/cucumber';
import type { Locator, Page } from 'playwright';
import type { RequestListResponse, RequestView, SelfStats } from '../../src/types.js';
import { emptyRequestFilters, requestsPath, statsPath, type RequestFilters } from '../../src/self/requestPaths.js';
import { baseURL, eventually, generationMockCounts, model, requestJson, runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { assertWindowedRequestCount, revealWindowedTableRow } from '../support/windowed-table.js';
import { setAppPreference, openAppRoute, openPersonalIdentity } from './app-route.support.js';
import { addTypedFilterCondition, assertAttribute, assertContains, assertCount, assertExactText, assertGenerationDownload, assertNoCount, assertNoHorizontalOverflow, assertValue, assertVisible, catalogModelSearch, clientCredentialInput, connectOperator, enterPortalOverview, generationTableFor, metric, multimodalObservations, openCatalogModelPicker, openTypedFilterDialog, operatorTrafficPanel, requestEventFixture, realtimeReconnectObservations, requireMultimodalObservation, sseRequestEvent, submitPortalGeneration, uuidPattern, waitForGenerationStatus } from './dogfood.support.js';

const operatorGenerationCancellations = new WeakMap<DogfoodWorld, { status: number; body: { status: string } }>();

async function completeSelfRequestQuery(page: Page, filters: RequestFilters, action: () => Promise<unknown>): Promise<{ requests: RequestView[]; stats: SelfStats }> {
  const waitFor = (path: string) => {
    const expected = new URL(path, baseURL);
    return page.waitForResponse((response) => {
      const request = response.request();
      const url = new URL(response.url());
      return url.origin === (runtime.oidc?.origin ?? baseURL.origin)
        && url.pathname === expected.pathname
        && url.search === expected.search
        && request.method() === 'GET';
    });
  };
  const [requests, stats] = await Promise.all([
    waitFor(requestsPath(filters)),
    waitFor(statsPath(filters)),
    action(),
  ]);
  for (const response of [requests, stats]) {
    assert.equal(response.status(), 200, 'the self-service request query must succeed');
    assert.equal(await response.finished(), null, 'the self-service request query must finish before the next filter change');
  }
  return { requests: await requests.json() as RequestView[], stats: await stats.json() as SelfStats };
}

async function rejectInvalidSelfCredential(page: Page, action: () => Promise<unknown>): Promise<void> {
  const rejected = page.waitForResponse((response) => {
    const request = response.request();
    const url = new URL(response.url());
    return url.origin === (runtime.oidc?.origin ?? baseURL.origin) && url.pathname === '/self/v1/key' && request.method() === 'GET';
  });
  const consoleError = page.waitForEvent('console', (message) =>
    message.type() === 'error' && message.text().includes('401 (Unauthorized)'));
  const [response] = await Promise.all([rejected, consoleError, action()]);
  assert.equal(response.status(), 401, 'the invalid self-service credential must be rejected');
  assert.equal(await response.finished(), null, 'the invalid credential response must finish before continuing');
}

async function completeOperatorRequestQuery(page: Page, scopedTenant: string, action: () => Promise<unknown>): Promise<RequestListResponse> {
  // A heading or selected option updates before the replacement query settles.
  // This SSE cursor scenario changes scopes sequentially; request cancellation
  // races are covered separately and must not be mistaken for stream failures.
  const completed = page.waitForResponse((response) => {
    const request = response.request();
    const url = new URL(response.url());
    return url.origin === (runtime.oidc?.origin ?? baseURL.origin)
      && url.pathname === '/internal/v1/requests/query'
      && request.method() === 'POST'
      && request.postDataJSON()?.tenant_external_id === scopedTenant;
  });
  const [response] = await Promise.all([completed, action()]);
  assert.equal(response.status(), 200, 'the tenant-scoped request query must succeed');
  assert.equal(await response.finished(), null, 'the tenant-scoped request query must finish before the next scope change');
  await eventually(
    async () => assert.equal(await operatorTrafficPanel(page).locator('.typed-filter-actions button').first().isEnabled(), true),
    10_000,
    'the request query did not leave its loading state',
  );
  return await response.json() as RequestListResponse;
}

When('下游用户以中文亮色主题在手机视口打开自助门户', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await this.open('/portal', { theme: 'light', locale: 'zh-CN', viewport: { width: 375, height: 812 } });
  await clientCredentialInput(page).fill(seed.clientCredential);
  await enterPortalOverview(page);
});

Then('自助门户显示自己的 51 条请求和分页统计', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await assertExactText(metric(page, '总请求'), '51');
  await assertExactText(metric(page, '成功率'), '98.04%');
  await assertExactText(metric(page, '失败'), '1');
  await assertExactText(metric(page, '词元用量'), '600');
  await assertContains(metric(page, '可用余额 (USD)'), '$');
  await assertExactText(metric(page, '本地结算'), '—');
  await assertVisible(page.getByRole('heading', { name: 'Browser E2E credential', exact: true }));
  await assertVisible(page.getByText(model, { exact: true }).first());
  await assertWindowedRequestCount(page.locator('.self-history .request-table'), 5);

  await setAppPreference(page, 'en');
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await assertExactText(metric(page, 'Tokens'), '600');
  await assertContains(metric(page, 'Available balance (USD)'), '$');
  await assertExactText(metric(page, 'Local settlement'), '—');
  await setAppPreference(page, 'zh-CN');
  await assertAttribute(page.locator('html'), 'lang', 'zh-CN');
});

Then('自助门户显示自己的余额、速率、并发和预算快照', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const snapshot = page.getByRole('heading', { name: '当前额度与限流状态', exact: true }).locator('..');
  await assertVisible(snapshot);
  await assertContains(snapshot, '可用余额 (USD)');
  await assertContains(snapshot, 'RPM');
  await assertContains(snapshot, 'TPM');
  await assertContains(snapshot, '并发');
  await assertContains(snapshot, '每日额度');
  await assertContains(snapshot, '每周额度');
  await assertContains(snapshot, '总可用额度');
});

When('下游用户筛选失败请求并打开详情', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  // Release the real stats request only after the list can be used.
  await page.route('**/self/v1/stats*', async route => {
    await page.locator('.self-history .request-table').waitFor({ state: 'visible' });
    await route.continue();
  }, { times: 1 });
  await completeSelfRequestQuery(page, emptyRequestFilters,
    () => openAppRoute(page, 'portal', 'requests'));
  // This scenario tests filters and invalid credentials; polling has its own contract.
  // Stop future ticks and settle an existing read before the first filter change.
  const refresh = page.locator('.self-request-refresh');
  await refresh.getByRole('slider').press('Home');
  await assertAttribute(refresh.locator('[data-refresh-state]'), 'data-refresh-state', 'manual');
  await eventually(async () => assert.equal(await refresh.getByRole('button', { name: '刷新', exact: true }).isEnabled(), true));
  const filters = page.locator('.self-request-filter-panel');
  await filters.getByRole('button', { name: /^筛选/ }).click();
  await filters.getByRole('button', { name: '高级筛选' }).click();
  await filters.getByLabel('上游 ID').fill(seed.upstreamId);
  await filters.getByLabel('中转模型 ID').fill(seed.routeId);
  await filters.getByLabel('最低费用').fill('0');
  await filters.getByLabel('最高费用').fill('1000');
  const priced = await completeSelfRequestQuery(page, {
    ...emptyRequestFilters,
    upstreamAccountId: seed.upstreamId,
    routeId: seed.routeId,
    minCost: '0',
    maxCost: '1000',
  }, () => filters.getByRole('button', { name: '应用筛选' }).click());
  assert.equal(priced.stats.summary.total_requests, 50);
  assert.equal(priced.stats.summary.successful_requests, 50);
  assert.equal(priced.stats.summary.failed_requests, 0);
  assert.ok(priced.stats.summary.total_cost !== null && Number(priced.stats.summary.total_cost) > 0,
    'the known-only selection must retain its real positive settlement');
  assert.equal(priced.requests.length, 50);
  assert.ok(priced.requests.every((request) => request.status_code === 200 && request.cost !== null));
  await assertExactText(metric(page, '总请求'), '50');
  assert.deepEqual(await assertWindowedRequestCount(page.locator('.self-history .request-table'), 50), priced.requests.map(request => request.request_id));
  await assertNoCount(page.getByRole('button', { name: '按 http_429 筛选请求' }));
  await filters.getByLabel('最低费用').fill('');
  await filters.getByLabel('最高费用').fill('');
  const unpriced = await completeSelfRequestQuery(page, {
    ...emptyRequestFilters,
    upstreamAccountId: seed.upstreamId,
    routeId: seed.routeId,
  }, () => filters.getByRole('button', { name: '应用筛选' }).click());
  assert.equal(unpriced.stats.summary.total_requests, 51);
  assert.equal(unpriced.stats.summary.successful_requests, 50);
  assert.equal(unpriced.stats.summary.failed_requests, 1);
  assert.equal(unpriced.stats.summary.total_cost, null);
  assert.deepEqual(unpriced.stats.summary.costs, [],
    'partial known USD cost must not be presented as the complete USD total');
  await assertExactText(metric(page, '总请求'), '51');
  assert.deepEqual(await assertWindowedRequestCount(page.locator('.self-history .request-table'), 50), unpriced.requests.map(request => request.request_id));
  const rejected = await completeSelfRequestQuery(page, {
    ...emptyRequestFilters,
    status: 'error',
    errorCode: 'http_429',
  }, () => page.getByRole('button', { name: '按 http_429 筛选请求' }).click());
  assert.equal(rejected.requests.length, 1);
  assert.equal(rejected.requests[0].completed_at, null);
  assert.equal(rejected.requests[0].cost, null);
  assert.equal(rejected.requests[0].operational_terminal?.financial_state, 'unknown');
  assert.equal(rejected.stats.summary.total_requests, 1);
  assert.equal(rejected.stats.summary.failed_requests, 1);
  assert.equal(rejected.stats.summary.total_cost, null);
  assert.ok(!priced.requests.some((request) => request.request_id === rejected.requests[0].request_id));
  await assertValue(filters.getByLabel('状态'), 'error');
  await assertValue(filters.getByLabel('错误码'), 'http_429');
  assert.deepEqual(await assertWindowedRequestCount(page.locator('.self-history .request-table'), 1), rejected.requests.map(request => request.request_id));
  await assertContains(page.locator('.self-history tbody'), '429');
  await assertContains(page.locator('.self-history tbody'), '已记录原因: 上游服务在响应开始时返回了错误状态');
  assert.doesNotMatch(await page.locator('.self-history tbody').innerText(), /http_429/);
  await page.locator('.self-history').getByRole('button', { name: /请求详情$/ }).click();
});

Then('只能看到自己的错误正文且清除筛选后可加载完整历史', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const drawer = page.getByRole('dialog');
  await assertContains(drawer, '429');
  await assertContains(drawer, 'mock observable rate limit');
  await drawer.getByRole('button', { name: '关闭', exact: true }).click();

  const filters = page.locator('.self-request-filter-panel');
  await completeSelfRequestQuery(page, emptyRequestFilters,
    () => filters.getByRole('button', { name: '清除筛选', exact: true }).click());
  await assertWindowedRequestCount(page.locator('.self-history .request-table'), 50);
  await page.getByRole('button', { name: '加载更早请求', exact: true }).click();
  await assertWindowedRequestCount(page.locator('.self-history .request-table'), 51);
  await assertNoCount(page.locator('.notice.error'));
  await assertAttribute(page.locator('html'), 'data-theme', 'light');
  await assertNoHorizontalOverflow(page);
});

Then('下游凭据不能读取管理资源或选择另一个凭据身份', async function () {
  const seed = runtime.requireSeed();
  const forbiddenManagementRead = await fetch(new URL('/internal/v1/tenants', baseURL), {
    headers: { Authorization: `Bearer ${seed.clientCredential}` },
  });
  assert.ok([401, 403].includes(forbiddenManagementRead.status));

  const cannotSelectAnotherCredential = await fetch(new URL(`/self/v1/stats?key_id=${seed.otherClientKeyId}`, baseURL), {
    headers: { Authorization: `Bearer ${seed.clientCredential}` },
  });
  assert.equal(cannotSelectAnotherCredential.status, 200);
  const body = await cannotSelectAnotherCredential.json() as { key_id: string };
  assert.equal(body.key_id, seed.clientKeyId);
});

When('下游用户输入无效凭据并切换英文', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.getByRole('button', { name: '清空凭据', exact: true }).click();
  await clientCredentialInput(page).fill('invalid-browser-test-credential');
  await rejectInvalidSelfCredential(page,
    () => page.getByRole('button', { name: '进入', exact: true }).click());
  await assertContains(page.getByRole('alert'), '凭据无效或已失效');
  assert.equal(await page.locator('.app-sidebar, .app-mobile-preferences').count(), 0);
  await page.locator('.public-landing-header').getByRole('button', { name: 'English', exact: true }).click();
  await rejectInvalidSelfCredential(page,
    () => page.getByRole('button', { name: 'Continue', exact: true }).click());
});

Then('中英文都显示安全的无效凭据提示且浏览器没有失败', async function (this: DogfoodWorld) {
  await assertContains(this.requirePage().getByRole('alert'), 'invalid or no longer active');
  assert.ok(this.consoleErrors.length > 0, 'invalid credentials must produce unauthorized resource responses');
  assert.ok(
    this.consoleErrors.every((message) =>
      message.includes('Failed to load resource') && message.includes('401 (Unauthorized)')),
    `unexpected console error while checking invalid credentials: ${JSON.stringify(this.consoleErrors)}`,
  );
  this.consoleErrors.splice(0);
  this.assertNoBrowserFailures();
});

When('管理员以中文亮色主题打开模型计费', async function (this: DogfoodWorld) {
  await connectOperator(this, 'light', runtime.requireSeed().globalServiceCredential, 'visible');
  const page = this.requirePage();
  await openAppRoute(page, 'operator', 'pricing');
  await assertVisible(page.getByRole('heading', { name: '多模态生成价格', exact: true }));
});

Then('多模态模型 {string} 以 {string} 计费并显示价格 {string}', async function (
  this: DogfoodWorld,
  priceModel: string,
  unit: string,
  price: string,
) {
  const page = this.requirePage();
  const pricingPanel = page.locator('article.panel').filter({ has: page.getByRole('heading', { name: '多模态生成价格', exact: true }) });
  const row = pricingPanel.locator('tbody tr').filter({ hasText: priceModel });
  await assertContains(row, unit);
  await assertContains(row, price);
  this.assertNoBrowserFailures();
});

When('管理员通过可见表单保存 CNY 多模态价格', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const modelName = 'browser-cny-image-model';
  const manualPricing = page.locator('.manual-pricing');
  await manualPricing.getByRole('button', { name: '设置模型价格', exact: true }).click();
  await manualPricing.locator('.manual-pricing-body > label select').nth(1).selectOption('CNY');
  await manualPricing.getByLabel('类型').selectOption('generation');
  await manualPricing.getByRole('combobox', { name: '模型', exact: true }).fill(modelName);
  await manualPricing.getByLabel('计费单位').selectOption('image');
  await manualPricing.getByLabel('单位价格').fill('0.88');
  const responsePromise = page.waitForResponse((response) => response.url().includes(`/internal/v1/generation-prices/CNY/${modelName}`) && response.request().method() === 'POST');
  await manualPricing.getByRole('button', { name: '保存手动价格', exact: true }).click();
  assert.equal((await responsePromise).status(), 200);
  await assertValue(page.getByLabel('查看币种', { exact: true }), 'CNY');
});

Then('CNY 价格立即可见且切回 USD 后不会混入', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const pricingPanel = page.locator('article.panel').filter({ has: page.getByRole('heading', { name: '多模态生成价格', exact: true }) });
  const cnyRow = pricingPanel.locator('tbody tr').filter({ hasText: 'browser-cny-image-model' });
  await assertContains(cnyRow, '¥0.88');
  const usdResponse = page.waitForResponse((response) => response.url().includes('/internal/v1/generation-prices?currency=USD'));
  await page.getByLabel('查看币种', { exact: true }).selectOption('USD');
  assert.equal((await usdResponse).status(), 200);
  await assertNoCount(pricingPanel.locator('tbody tr').filter({ hasText: 'browser-cny-image-model' }));
  this.assertNoBrowserFailures();
});

When('管理员通过可见生成任务页查看排队任务详情并取消', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const jobId = '019f0000-0000-7000-8000-000000000099';
  const job = {
    job_id: jobId,
    created_at: Date.now(),
    updated_at: Date.now(),
    completed_at: null,
    model: 'browser-operator-generation',
    driver: 'comfyui',
    billing_unit: 'job',
    status: 'queued',
    can_cancel: true,
    upstream_job_id: null,
    estimated_units: 1,
    billed_units: null,
    cost: '0',
    error_code: null,
    result: null,
    assets: [],
    tenant_external_id: tenant,
    key_id: '019f0000-0000-7000-8000-000000000098',
    key_alias: 'Browser operator job key',
    currency: 'USD',
  };
  await page.route('**/internal/v1/generations?**', async (route) => {
    assert.equal(new URL(route.request().url()).searchParams.get('tenant_external_id'), tenant);
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([job]) });
  });
  await page.route('**/internal/v1/generations/' + jobId + '?**', async (route) => {
    const url = new URL(route.request().url());
    assert.equal(url.searchParams.get('tenant_external_id'), tenant);
    if (route.request().method() === 'DELETE') {
      const body = { ...job, status: 'cancelled', can_cancel: false, completed_at: Date.now() };
      operatorGenerationCancellations.set(this, { status: 200, body });
      await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });
      return;
    }
    assert.equal(route.request().method(), 'GET');
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(job) });
  });
  const quarantineReads: string[] = [];
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/internal/v1/image-generation-quarantine') quarantineReads.push(request.url());
  });
  await connectOperator(this, 'light', seed.globalServiceCredential, 'visible');
  await openAppRoute(page, 'operator', 'generations');
  const panel = page.locator('.operator-generations');
  await assertContains(panel, 'browser-operator-generation');
  await panel.getByRole('button', { name: '详情', exact: true }).click();
  await assertVisible(page.getByRole('dialog'));
  await assertContains(page.getByRole('dialog'), jobId);
  const cancellationResponse = page.waitForResponse((response) => response.url().includes(`/internal/v1/generations/${jobId}?`) && response.request().method() === 'DELETE');
  const drawerCancel = page.locator('.drawer').getByRole('button', { name: '取消', exact: true });
  await drawerCancel.click();
  const confirmation = page.getByRole('dialog', { name: '请确认操作', exact: true });
  await assertVisible(confirmation);
  assert.equal(await confirmation.evaluate(element => !!element.closest('.drawer-owned-portals') && !element.closest('[inert], [aria-hidden="true"]')), true, 'confirmation stays in its initiating drawer, not the isolated page');
  assert.equal(await panel.evaluate(element => !!element.closest('[inert]')), true, 'background remains isolated while nested confirmation is active');
  await confirmation.getByRole('button', { name: '取消', exact: true }).focus();
  await page.keyboard.press('Shift+Tab');
  assert.equal(await confirmation.getByRole('button', { name: '确认继续', exact: true }).evaluate(element => document.activeElement === element), true);
  await page.keyboard.press('Escape');
  await confirmation.waitFor({ state: 'detached' });
  assert.equal(await page.locator('.drawer').count(), 1, 'confirmation Escape must not close the parent drawer');
  assert.equal(await drawerCancel.evaluate(element => document.activeElement === element), true, 'cancel returns focus to the initiating drawer action');
  await drawerCancel.click();
  await assertVisible(confirmation);
  await confirmation.getByRole('button', { name: '确认继续', exact: true }).click();
  assert.equal((await cancellationResponse).status(), 200);
  assert.deepEqual(quarantineReads, [], 'ordinary generation management must not automatically query privileged quarantine data');
});

Then('生成任务取消请求包含明确租户且页面显示已取消', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const cancellation = operatorGenerationCancellations.get(this);
  assert.equal(cancellation?.status, 200);
  assert.equal(cancellation?.body.status, 'cancelled');
  await assertContains(page.locator('.drawer').getByRole('status'), '已取消');
  await page.locator('.drawer').getByRole('button', { name: '关闭', exact: true }).click();
  await page.locator('.drawer').waitFor({ state: 'detached' });
  const cancellationStatus = page.getByRole('status').filter({ hasText: '已取消' });
  await assertCount(cancellationStatus, 1);
  const panel = page.locator('.operator-generations');
  assert.equal(await panel.evaluate(element => !!element.closest('[inert], [aria-hidden="true"]')), false, 'closing restores the generation page after the confirmed action');
  await assertContains(panel, '已取消');
  this.assertNoBrowserFailures();
});

When('管理员通过真实控件创建多模态上游、价格、路由和凭据', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const mockBaseUrl = runtime.mockOrigin;
  const imageModel = 'browser-ui-comfy-image';
  const videoModel = 'browser-ui-seedance-video';

  await connectOperator(this, 'light', seed.globalServiceCredential, 'visible');
  await openAppRoute(page, 'operator', 'providers');
  const onboarding = page.locator('.create-journey');
  // Successful refresh keeps the workspace and its form state mounted. Open
  // the disclosure only when it is currently collapsed.
  if (!(await onboarding.getAttribute('data-open') === 'true')) {
    await onboarding.locator('[data-workspace-toggle]').click();
  }
  await onboarding.getByLabel('服务提供商').click();
  await onboarding.getByRole('option', { name: /^ComfyUI/ }).click();
  const comfyForm = onboarding.locator('form');
  await comfyForm.locator('#root_name').fill('Browser UI ComfyUI');
  await comfyForm.locator('#root_config_base_url').fill(mockBaseUrl);
  await comfyForm.getByRole('group', { name: '其他可选设置', exact: true }).waitFor();
  await comfyForm.locator('#root_config_network_scope').selectOption('public');
  await comfyForm.locator('#root_config_workflow_id').fill('browser-workflow-v1');
  const workflowEditor = comfyForm.getByLabel('工作流模板', { exact: true });
  await assertVisible(workflowEditor);
  await workflowEditor.fill(JSON.stringify({
    '5': { class_type: 'EmptyLatentImage', inputs: { width: { $mtc_param: 'width' }, height: { $mtc_param: 'height' }, batch_size: 1 } },
    '9': { class_type: 'SaveImage', inputs: { filename_prefix: { $mtc_param: 'prompt' }, images: ['5', 0] } },
  }, null, 2));
  await comfyForm.getByLabel('下游参数 Schema', { exact: true }).fill(JSON.stringify({
    type: 'object',
    additionalProperties: false,
    required: ['prompt', 'width', 'height'],
    properties: {
      prompt: { type: 'string', minLength: 1, maxLength: 2000 },
      width: { type: 'integer', minimum: 64, maximum: 2048, default: 512 },
      height: { type: 'integer', minimum: 64, maximum: 2048, default: 512 },
    },
  }, null, 2));
  const comfyResponsePromise = page.waitForResponse((response) => response.url().endsWith('/internal/v1/upstreams') && response.request().method() === 'POST');
  await comfyForm.getByRole('button', { name: '添加上游', exact: true }).click();
  const comfyResponse = await comfyResponsePromise;
  assert.equal(comfyResponse.status(), 201, await comfyResponse.text());
  const comfyUpstream = await comfyResponse.json() as { id: string };
  assert.match(comfyUpstream.id, uuidPattern);
  await assertVisible(page.locator('.provider-account').filter({ hasText: 'Browser UI ComfyUI' }));

  if (!(await onboarding.getAttribute('data-open') === 'true')) {
    await onboarding.locator('[data-workspace-toggle]').click();
  }
  await onboarding.getByLabel('服务提供商').click();
  await onboarding.getByRole('option', { name: /^Volcengine Seedance/ }).click();
  const providerForm = onboarding.locator('form');
  await providerForm.locator('#root_name').fill('Browser UI Seedance');
  await providerForm.locator('#root_config_base_url').fill(mockBaseUrl);
  const credentialType = providerForm.locator('#root_credential__oneof_select');
  if (await credentialType.count()) await credentialType.selectOption({ index: 1 });
  await providerForm.locator('#root_credential_value').fill('browser-seedance-secret-not-real');
  const upstreamResponsePromise = page.waitForResponse(
    (response) => response.url().endsWith('/internal/v1/upstreams') && response.request().method() === 'POST',
    { timeout: 10_000 },
  ).catch(() => undefined);
  await providerForm.locator('button[type="submit"]').click();
  await page.waitForTimeout(100);
  if (await providerForm.locator('.schema-errors').count()) {
    throw new Error(`Seedance browser form validation failed: ${await providerForm.locator('.schema-errors').innerText()}`);
  }
  const upstreamResponse = await upstreamResponsePromise;
  if (!upstreamResponse) {
    const fields = await providerForm.locator('input, select, textarea').evaluateAll((elements) => elements.map((element) => ({
      id: element.id,
      value: (element as HTMLInputElement).value,
      disabled: (element as HTMLInputElement).disabled,
    })));
    throw new Error(`Seedance browser form did not submit: fields=${JSON.stringify(fields)} console=${JSON.stringify(this.consoleErrors)}`);
  }
  assert.equal(upstreamResponse.status(), 201);
  const seedanceUpstream = await upstreamResponse.json() as { id: string };
  assert.match(seedanceUpstream.id, uuidPattern);
  await assertVisible(page.locator('.provider-account').filter({ hasText: 'Browser UI Seedance' }));

  // Leaving the directory cancels its in-flight quota reads. Let the refresh
  // triggered by account creation finish so actual request errors stay visible.
  await page.locator('.quota-read-toolbar [role="status"]').filter({ hasText: /^正在刷新/ })
    .waitFor({ state: 'hidden' });
  await openAppRoute(page, 'operator', 'routes');
  const routeForm = page.locator('.create-journey');
  await routeForm.locator('[data-workspace-toggle]').click();
  await routeForm.getByLabel('客户端请求名').fill(imageModel);
  await routeForm.getByLabel('协议').selectOption('generation');
  const imageUpstreamPicker = routeForm.getByRole('combobox', { name: '上游账号', exact: true });
  await imageUpstreamPicker.fill('Browser UI ComfyUI');
  const imageScopeCatalog = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('account_ids') === comfyUpstream.id
      && !url.searchParams.has('q');
  });
  await routeForm.getByRole('option', { name: /Browser UI ComfyUI/ }).click();
  assert.equal((await imageScopeCatalog).status(), 200);
  await assertVisible(routeForm.locator('.selection-chip').filter({ hasText: 'Browser UI ComfyUI' }));
  const imageCatalogResponsePromise = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('account_ids') === comfyUpstream.id
      && url.searchParams.get('q') === 'browser-workflow-v1';
  }, { timeout: 10_000 });
  await routeForm.getByLabel('上游模型名').fill('browser-workflow-v1');
  const imageCatalogResponse = await imageCatalogResponsePromise;
  assert.equal(imageCatalogResponse.status(), 200, await imageCatalogResponse.text());
  assert.deepEqual((await imageCatalogResponse.json()).data, [], 'the workflow model is manually entered, not offered by the catalog');
  assert.equal(await routeForm.locator('.model-combobox input[type="checkbox"]').count(), 0);
  const createImageRouteButton = routeForm.getByRole('button', { name: '创建中转模型', exact: true });
  await eventually(async () => assert.equal(await createImageRouteButton.isEnabled(), true), 30_000,
    'the image route did not become valid after selecting its upstream model');
  const imageRouteResponsePromise = page.waitForResponse((response) => response.url().endsWith('/internal/v1/model-routes') && response.request().method() === 'POST');
  await createImageRouteButton.click();
  const imageRouteResponse = await imageRouteResponsePromise;
  assert.equal(imageRouteResponse.request().postDataJSON().custom_model_confirmed, true, 'manual workflow entry records explicit custom intent');
  assert.deepEqual(imageRouteResponse.request().postDataJSON().upstream_account_ids, [comfyUpstream.id]);
  assert.equal(imageRouteResponse.status(), 201, await imageRouteResponse.text());
  const imageRoute = await imageRouteResponse.json() as { id: string };
  assert.match(imageRoute.id, uuidPattern);
  await assertContains(page.getByRole('status').filter({ hasText: '中转模型已创建' }), '中转模型已创建');
  await assertCount(page.getByRole('status').filter({ hasText: '中转模型已创建' }), 1);

  // Reopen a persisted custom route through the real editor. Its saved consent
  // must not survive a candidate change, even when the original scope returns.
  await page.getByRole('row').filter({ hasText: imageModel }).getByRole('button', { name: '编辑', exact: true }).click();
  const imageEditor = page.locator('.create-journey');
  assert.equal(await imageEditor.locator('.model-combobox input[type="checkbox"]').count(), 0);
  const editSave = imageEditor.getByRole('button', { name: '保存', exact: true });
  await eventually(async () => assert.equal(await editSave.isEnabled(), true), 10_000);
  const editCandidates = imageEditor.getByRole('combobox', { name: '上游账号', exact: true });
  await editCandidates.fill('Browser UI Seedance');
  await editCandidates.press('Enter');
  await eventually(async () => assert.equal(await editSave.isEnabled(), false), 10_000);
  assert.equal(await editSave.isEnabled(), false, 'changing accounts must clear persisted custom consent');
  await imageEditor.getByRole('button', { name: '移除 Browser UI Seedance', exact: true }).click();
  assert.equal(await editSave.isEnabled(), false, 'returning to the saved account set must not revive consent');
  const editedModel = imageEditor.getByRole('combobox', { name: '上游模型名', exact: true });
  await editedModel.fill('');
  assert.equal(await editSave.isEnabled(), false, 'an empty model cannot authorize submission');
  await editedModel.fill('browser-workflow-v1');
  assert.equal(await editSave.isEnabled(), true, 'entering the model again records a new scoped choice');
  const editedImageResponse = page.waitForResponse((response) => response.url().endsWith(`/internal/v1/model-routes/${imageRoute.id}`) && response.request().method() === 'PUT');
  await editSave.click();
  const editResponse = await editedImageResponse;
  assert.equal(editResponse.status(), 200, await editResponse.text());
  assert.equal(editResponse.request().postDataJSON().custom_model_confirmed, true);
  assert.deepEqual(editResponse.request().postDataJSON().upstream_account_ids, [comfyUpstream.id]);
  await assertContains(page.getByRole('status').filter({ hasText: '中转模型已更新' }), '中转模型已更新');
  await assertCount(page.getByRole('status').filter({ hasText: '中转模型已更新' }), 1);

  await routeForm.locator('[data-workspace-toggle]').click();
  await routeForm.getByLabel('客户端请求名').fill(videoModel);
  await routeForm.getByLabel('协议').selectOption('generation');
  const upstreamPicker = routeForm.getByRole('combobox', { name: '上游账号', exact: true });
  await upstreamPicker.fill('Browser UI Seedance');
  const videoScopeCatalog = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('account_ids') === seedanceUpstream.id
      && !url.searchParams.has('q');
  });
  await routeForm.getByRole('option', { name: /Browser UI Seedance/ }).click();
  assert.equal((await videoScopeCatalog).status(), 200);
  await assertVisible(routeForm.locator('.selection-chip').filter({ hasText: 'Browser UI Seedance' }));
  const videoCatalogResponsePromise = page.waitForResponse((response) => {
    const url = new URL(response.url());
    return response.request().method() === 'GET'
      && url.pathname === '/internal/v1/upstream-models'
      && url.searchParams.get('account_ids') === seedanceUpstream.id
      && url.searchParams.get('q') === 'seedance-browser-v1';
  }, { timeout: 10_000 });
  await routeForm.getByLabel('上游模型名').fill('seedance-browser-v1');
  const videoCatalogResponse = await videoCatalogResponsePromise;
  assert.equal(videoCatalogResponse.status(), 200, await videoCatalogResponse.text());
  assert.deepEqual((await videoCatalogResponse.json()).data, [], 'the video model is manually entered, not offered by the catalog');
  assert.equal(await routeForm.locator('.model-combobox input[type="checkbox"]').count(), 0);
  const createVideoRouteButton = routeForm.getByRole('button', { name: '创建中转模型', exact: true });
  await eventually(async () => assert.equal(await createVideoRouteButton.isEnabled(), true), 30_000,
    'the video route did not become valid after selecting its upstream model');
  const routeResponsePromise = page.waitForResponse((response) => response.url().endsWith('/internal/v1/model-routes') && response.request().method() === 'POST');
  await createVideoRouteButton.click();
  const routeResponse = await routeResponsePromise;
  assert.equal(routeResponse.request().postDataJSON().custom_model_confirmed, true, 'manual video model entry records explicit custom intent');
  assert.deepEqual(routeResponse.request().postDataJSON().upstream_account_ids, [seedanceUpstream.id]);
  assert.equal(routeResponse.status(), 201);
  const videoRoute = await routeResponse.json() as { id: string };
  assert.match(videoRoute.id, uuidPattern);
  await assertContains(page.getByRole('status').filter({ hasText: '中转模型已创建' }), '中转模型已创建');
  await assertCount(page.getByRole('status').filter({ hasText: '中转模型已创建' }), 1);

  await openAppRoute(page, 'operator', 'pricing');
  const manualPricing = page.locator('.manual-pricing');
  await manualPricing.getByRole('button', { name: '设置模型价格', exact: true }).click();
  await manualPricing.getByLabel('类型').selectOption('generation');
  await manualPricing.getByRole('combobox', { name: '模型', exact: true }).fill(imageModel);
  await manualPricing.getByLabel('计费单位').selectOption('job');
  await manualPricing.getByLabel('单位价格').fill('0.2');
  const imagePriceResponsePromise = page.waitForResponse((response) => response.url().includes(`/internal/v1/generation-prices/USD/${imageModel}`) && response.request().method() === 'POST');
  await manualPricing.getByRole('button', { name: '保存手动价格', exact: true }).click();
  assert.equal((await imagePriceResponsePromise).status(), 200);
  await manualPricing.getByRole('combobox', { name: '模型', exact: true }).fill(videoModel);
  await manualPricing.locator('.manual-pricing-body > label select').nth(1).selectOption('USD');
  await manualPricing.getByLabel('计费单位').selectOption('second');
  await manualPricing.getByLabel('单位价格').fill('0.1');
  const priceResponsePromise = page.waitForResponse((response) => response.url().includes(`/internal/v1/generation-prices/USD/${videoModel}`) && response.request().method() === 'POST');
  await manualPricing.getByRole('button', { name: '保存手动价格', exact: true }).click();
  assert.equal((await priceResponsePromise).status(), 200);
  // The success notice precedes the two price reads. The save button returns
  // after both lists refresh, so navigation won't cancel either request.
  await manualPricing.getByRole('button', { name: '保存手动价格', exact: true }).waitFor();
  await assertContains(page.getByRole('status').filter({ hasText: '价格已保存' }), '价格已保存');
  await assertCount(page.getByRole('status').filter({ hasText: '价格已保存' }), 1);

  await openAppRoute(page, 'operator', 'credentials');
  const credentialPanel = page.locator('.create-journey');
  await credentialPanel.locator('[data-workspace-toggle]').click();
  const credentialForm = credentialPanel.locator('form');
  await credentialForm.locator('#root_alias').fill('Browser multimodal credential');
  await credentialPanel.getByRole('group', { name: '用量与预算', exact: true }).waitFor();
  await credentialForm.locator('#root_currency').selectOption('USD');
  await credentialForm.locator('#root_initial_balance').fill('10');
  await assertNoCount(credentialForm.locator('#root_policy_allowed_models'));
  await waitForIndividualAuthorization(credentialPanel, 'model');
  // The picker can open before its directory arrives, and a key with no grants is valid.
  const routePicker = credentialPanel.locator('.multi-combobox').filter({
    has: page.getByRole('combobox', { name: '单独授权的中转模型', exact: true }),
  });
  for (const model of [imageModel, videoModel]) {
    await routePicker.getByRole('combobox').fill(model);
    await routePicker.getByRole('option').filter({ hasText: model }).click();
    await assertVisible(routePicker.locator('.selection-chip').filter({ hasText: model }));
  }
  const keyResponsePromise = page.waitForResponse((response) => response.url().endsWith('/internal/v1/keys') && response.request().method() === 'POST');
  await credentialForm.getByRole('button', { name: '创建凭据', exact: true }).click();
  const keyResponse = await keyResponsePromise;
  assert.equal(keyResponse.status(), 201);
  assert.deepEqual(keyResponse.request().postDataJSON().route_ids, [imageRoute.id, videoRoute.id]);
  const created = await keyResponse.json() as { key: string; key_id: string };
  assert.match(created.key_id, uuidPattern);
  const oneTimeSecret = page.locator('.one-time code');
  await assertExactText(oneTimeSecret, created.key);
  const blocker = await requestJson<{ key: string; key_id: string }>('/internal/v1/keys', {
    method: 'POST', credential: seed.globalServiceCredential,
    body: {
      tenant_external_id: tenant,
      principal_external_id: 'browser-multimodal-worker-blocker',
      alias: 'Browser worker blocker fixture',
      currency: 'USD',
      initial_balance: '1',
      policy: {},
      route_ids: [imageRoute.id],
      route_group_ids: [],
    },
  });
  multimodalObservations.set(this, {
    blockerCredential: blocker.key,
    clientCredential: created.key,
    clientKeyId: created.key_id,
    imageModel,
    videoModel,
    generationResponses: [],
  });
  this.assertNoBrowserFailures();
});

When('普通凭据用户通过中文亮色门户创建图片和两种视频任务', { timeout: 120_000 }, async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  page.on('response', (response) => {
    const url = new URL(response.url());
    if (url.origin !== new URL(runtime.oidc?.origin ?? baseURL).origin) return;
    if (!url.pathname.startsWith('/self/v1/generations')
      && url.pathname !== '/v1/images/generations'
      && url.pathname !== '/v1/videos/generations') return;
    void response.text().then(
      (body) => observation.generationResponses.push(body),
      () => observation.generationResponses.push('__response_body_read_failed__'),
    );
  });
  await this.open('/portal', { theme: 'light', locale: 'zh-CN', viewport: { width: 390, height: 844 } });
  await clientCredentialInput(page).fill(observation.clientCredential);
  await enterPortalOverview(page);
  await openAppRoute(page, 'portal', 'generate');
  await assertVisible(page.getByRole('heading', { name: '创建多模态任务', exact: true }));
  const { request: imageRequest } = await submitPortalGeneration(page, 'image', observation.imageModel, '画一个明亮的橙色圆形', '5', { 宽度: '512', 高度: '512' });
  assert.deepEqual(imageRequest, {
    model: observation.imageModel,
    input: { parameters: { width: 512, height: 512, prompt: '画一个明亮的橙色圆形' } },
  });
  await openAppRoute(page, 'portal', 'generations');
  await waitForGenerationStatus(page, observation.imageModel, '已成功');
  await eventually(async () => {
    assert.deepEqual(await generationMockCounts(), { image: 1, video: 0 });
  }, 10_000, 'mock upstream did not receive exactly one image generation');
  await openAppRoute(page, 'portal', 'generate');
  const { request: seedanceRequest } = await submitPortalGeneration(page, 'video', observation.videoModel, '一只狐狸跑过草地', '5');
  assert.deepEqual(seedanceRequest, {
    model: observation.videoModel,
    input: { duration: 5, content: [{ type: 'text', text: '一只狐狸跑过草地' }] },
  });
  const { request: comfyVideoRequest } = await submitPortalGeneration(
    page, 'video', observation.imageModel, '一只机械鸟掠过城市', '60', { 宽度: '640', 高度: '360' }, false,
  );
  assert.deepEqual(comfyVideoRequest, {
    model: observation.imageModel,
    input: { parameters: { width: 640, height: 360, prompt: '一只机械鸟掠过城市' } },
  });
  await openAppRoute(page, 'portal', 'generations');
});

Then('门户自动轮询到图片和视频成功并显示准确计费', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  const imageRow = await waitForGenerationStatus(page, observation.imageModel, '已成功');
  const videoRow = await waitForGenerationStatus(page, observation.videoModel, '已成功');
  await assertContains(imageRow, '$0.2');
  await assertContains(imageRow, '1');
  await assertContains(videoRow, '$0.5');
  await assertContains(videoRow, '5');
  assert.deepEqual(await generationMockCounts(), { image: 2, video: 1 });
  await assertAttribute(page.locator('html'), 'data-theme', 'light');
});

Then('上游短期签名只保存在受保护引用中且不出现在公开响应或媒体归档中', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  const canary = 'never-persist';
  await eventually(() => assert.ok(observation.generationResponses.length >= 4, 'expected browser generation submission and polling responses'));
  const responseBodies = [...observation.generationResponses];
  assert.ok(!responseBodies.includes('__response_body_read_failed__'), 'a generation response body could not be inspected');
  assert.ok(responseBodies.every((body) => !body.includes(canary)), 'provider canary leaked through a browser generation response');
  assert.ok(!(await page.content()).includes(canary), 'provider canary leaked into the rendered portal DOM');

  const jobs = await requestJson<Array<{ job_id: string; model: string }>>('/self/v1/generations?limit=100', {
    credential: observation.clientCredential,
  });
  const video = jobs.find((job) => job.model === observation.videoModel);
  assert.ok(video, 'successful browser video generation was missing from self-service history');
  const detail = await requestJson<unknown>(`/self/v1/generations/${video.job_id}`, {
    credential: observation.clientCredential,
  });
  assert.ok(!JSON.stringify(detail).includes(canary), 'provider canary leaked through self-service generation detail');

  // The fixture scans the database and archive tree within the Cucumber step deadline.
  const persistenceResponse = await fetch(`${runtime.mockOrigin}/__e2e/never-persist-state`);
  assert.equal(persistenceResponse.status, 200);
  const persistence = await persistenceResponse.json() as {
    database: boolean; archive: boolean;
    references: Array<{ job_id: string; key_id: string; owner_matches: boolean; plaintext: boolean; public_clean: boolean }>;
  };
  assert.equal(persistence.database, true);
  assert.equal(persistence.archive, false);
  assert.deepEqual(persistence.references, [{
    job_id: video.job_id,
    key_id: observation.clientKeyId,
    owner_matches: true,
    plaintext: true,
    public_clean: true,
  }]);
});

Then('用户通过真实下载控件取得代理图片和视频', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  await assertGenerationDownload(page, observation.imageModel, 'browser-result.png', 'browser-png-asset');
  await assertGenerationDownload(page, observation.videoModel, 'video.mp4', 'browser-video-asset');
  this.assertNoBrowserFailures();
});

When('用户通过门户创建并取消排队中的图片任务', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  const blockerId = `browser-worker-blocker-${randomUUID()}`;
  const rows = generationTableFor(page).locator('tbody tr').filter({ hasText: observation.imageModel });
  let released = false;
  try {
    const blocker = await requestJson<{ job_id: string }>('/v1/images/generations', {
      method: 'POST', credential: observation.blockerCredential,
      body: {
        model: observation.imageModel,
        input: { parameters: { prompt: blockerId, width: 512, height: 512 } },
      },
    });
    await eventually(async () => {
      assert.ok(blocker.job_id);
      const response = await fetch(`${runtime.mockOrigin}/__e2e/blocker-active?id=${blockerId}`, { signal: AbortSignal.timeout(1_000) });
      assert.equal(response.status, 200);
      assert.equal((await response.json() as { active: boolean }).active, true);
    }, 10_000, 'the deterministic fixture did not occupy the single generation worker');
    await openAppRoute(page, 'portal', 'generate');
    const { jobId } = await submitPortalGeneration(page, 'image', observation.imageModel, '这个任务将在排队时取消', '5', { 宽度: '512', 高度: '512' });
    await openAppRoute(page, 'portal', 'generations');
    await rows.getByRole('button', { name: '取消任务', exact: true }).click();
    const confirmation = page.getByRole('dialog', { name: '请确认操作', exact: true });
    await assertVisible(confirmation);
    const [response] = await Promise.all([
      page.waitForResponse(r => new URL(r.url()).pathname === `/self/v1/generations/${jobId}` && r.request().method() === 'DELETE'),
      confirmation.getByRole('button', { name: '确认继续', exact: true }).click(),
    ]);
    assert.equal(response.status(), 200, '任务应在 worker 获取 lease 之前由真实门户控件取消');
    const cancelled = await response.json();
    assert.equal(cancelled.job_id, jobId);
    assert.equal(cancelled.status, 'cancelled');
  } finally {
    // Preserve the original step error if cleanup also fails.
    released = await fetch(`${runtime.mockOrigin}/__e2e/blocker-release?id=${blockerId}`, { method: 'POST', signal: AbortSignal.timeout(1_000) })
      .then(async response => response.ok && (await response.json() as { released: boolean }).released)
      .catch(() => false);
  }
  assert.equal(released, true, 'the generation worker must remain blocked until cancellation');
  const row = rows.first();
  await assertContains(row, '已取消');
  await assertContains(row, '$0');
  // DELETE updates the row independently of any in-flight list poll.
  await assertVisible(page.getByRole('button', { name: '刷新生成任务', exact: true }));
  await assertContains(row, '已取消');
  assert.deepEqual(await generationMockCounts(), { image: 2, video: 1 });
});

Then('取消任务不扣费且请求统计反映多模态用量', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await openAppRoute(page, 'portal', 'overview');
  await assertContains(metric(page, '可用余额 (USD)'), '$9.1');
  await assertContains(metric(page, '本地结算'), '$0.9');
  await assertExactText(metric(page, '总请求'), '4');
});

Then('普通凭据在英文暗色主题下仍无法访问管理端', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireMultimodalObservation(this);
  await setAppPreference(page, 'en');
  await setAppPreference(page, 'dark');
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await assertAttribute(page.locator('html'), 'data-theme', 'dark');
  await eventually(async () => {
    assert.deepEqual(await page.evaluate(() => ({
      locale: localStorage.getItem('mtc-locale'),
      theme: localStorage.getItem('mtc-theme'),
    })), { locale: 'en', theme: 'dark' });
  });
  assert.ok(this.context);
  const operatorPage = await this.context.newPage();
  operatorPage.on('console', (message) => { if (message.type() === 'error') this.consoleErrors.push(message.text()); });
  operatorPage.on('pageerror', (reason) => this.consoleErrors.push(reason.message));
  await operatorPage.goto('/system-settings');
  await page.close();
  this.page = operatorPage;
  await assertAttribute(operatorPage.locator('html'), 'lang', 'en');
  await assertAttribute(operatorPage.locator('html'), 'data-theme', 'dark');
  const signOut = operatorPage.getByRole('button', { name: 'Sign out', exact: true });
  const signIn = operatorPage.getByRole('link', { name: 'Sign in', exact: true });
  const account = operatorPage.locator('.app-account');
  await account.or(signIn).waitFor({ state: 'attached' });
  if (await account.count()) {
    await openPersonalIdentity(operatorPage);
    const logout = operatorPage.waitForResponse(response => response.request().method() === 'POST'
      && new URL(response.url()).pathname === '/operator/auth/logout');
    await signOut.click();
    assert.equal((await logout).status(), 204);
  }
  await signIn.waitFor();
  const denied = await operatorPage.evaluate(async (credential) => {
    const response = await fetch('/internal/v1/tenants', {
      credentials: 'omit', cache: 'no-store', headers: { Authorization: `Bearer ${credential}` },
    });
    return response.status;
  }, observation.clientCredential);
  assert.equal(denied, 401, 'a portal client credential cannot authorize management');
  await assertNoCount(operatorPage.locator('form.operator-credential'));
  await assertNoCount(operatorPage.locator('.tenant-picker'));
  assert.ok(this.consoleErrors.every(message => message.includes('401 (Unauthorized)')),
    'only the expected management rejection may reach the console');
  this.consoleErrors.splice(0);
  this.assertNoBrowserFailures();
});

When('浏览器模拟实时请求流断线超过五秒并重放最后事件', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const eventAt = Date.now();
  const baseline = requestEventFixture(
    '019f0000-0000-7000-8000-000000000001',
    '019f0000-0000-7000-9000-000000000001',
    eventAt,
    'browser-sse-baseline',
  );
  const missingOne = requestEventFixture(
    '019f0000-0000-7000-8000-000000000002',
    '019f0000-0000-7000-9000-000000000002',
    eventAt,
    'browser-sse-missing-one',
  );
  const missingTwo = requestEventFixture(
    '019f0000-0000-7000-8000-000000000003',
    '019f0000-0000-7000-9000-000000000003',
    eventAt,
    'browser-sse-missing-two',
  );
  const connectionUrls: string[] = [];
  let tenantConnections = 0;
  let firstClosedAt = 0;
  let secondDeliveredAt = 0;

  await page.route('**/internal/v1/request-events**', async (route) => {
    const requestUrl = new URL(route.request().url());
    if (requestUrl.searchParams.get('tenant_external_id') !== tenant) {
      await route.continue();
      return;
    }
    connectionUrls.push(requestUrl.toString());
    tenantConnections += 1;
    if (tenantConnections === 1) {
      await route.fulfill({ status: 200, contentType: 'text/event-stream', body: sseRequestEvent(baseline) });
      firstClosedAt = Date.now();
      return;
    }
    if (tenantConnections === 2) {
      await new Promise((resolve) => setTimeout(resolve, 6_000));
      await route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body: [baseline, missingOne, missingTwo].map(sseRequestEvent).join(''),
      });
      secondDeliveredAt = Date.now();
      return;
    }
    // Keep this reconnect contract isolated from real fixture events that may finish
    // asynchronously in an earlier scenario. An empty successful tail preserves the
    // last mocked cursor while still exercising close/reconnect and tab resets.
    await route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' });
  });

  await connectOperator(this, 'dark', runtime.requireSeed().globalServiceCredential, 'visible');
  const snapshot = await completeOperatorRequestQuery(page, tenant, () => openAppRoute(page, 'operator', 'requests'));
  await eventually(() => assert.ok(connectionUrls.length >= 3), 15_000, 'realtime stream did not reconnect after the mocked close');
  const expectedIds = new Set([...snapshot.requests.map(request => request.request_id), baseline.request_id, missingOne.request_id, missingTwo.request_id]);
  const table = operatorTrafficPanel(page).locator('.request-table');
  // The third connection acknowledges receipt, while the refresh batch still
  // owns publication. Traverse only after its three head insertions have landed:
  // a stable record keeps focus when its numeric row index changes on insertion.
  const publishedIds = await assertWindowedRequestCount(table, expectedIds.size);
  assert.deepEqual(new Set(publishedIds), expectedIds);
  for (const event of [baseline, missingOne, missingTwo]) {
    const row = table.locator('tbody tr[data-window-key]').filter({ hasText: event.model });
    await revealWindowedTableRow(table, row);
    assert.equal(await row.count(), 1);
  }

  realtimeReconnectObservations.set(this, {
    connectionUrls,
    disconnectedForMs: secondDeliveredAt - firstClosedAt,
    finalCursorId: missingTwo.event_id,
    finalRowCount: publishedIds.length,
  });
});

Then('控制台使用双游标只补齐缺失请求且正常关闭和切页均不报错', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = realtimeReconnectObservations.get(this);
  assert.ok(observation, 'realtime reconnect observation is missing');
  assert.ok(observation.disconnectedForMs > 5_000, `mocked disconnect lasted only ${observation.disconnectedForMs}ms`);

  const firstReconnect = new URL(observation.connectionUrls[1]);
  assert.ok(Number.isSafeInteger(Number(firstReconnect.searchParams.get('after_event_at'))));
  assert.equal(firstReconnect.searchParams.get('after_event_id'), '019f0000-0000-7000-8000-000000000001');
  const caughtUpReconnect = new URL(observation.connectionUrls[2]);
  assert.equal(caughtUpReconnect.searchParams.get('after_event_id'), observation.finalCursorId);
  assert.ok(Number.isSafeInteger(Number(caughtUpReconnect.searchParams.get('after_event_at'))));

  assert.ok(observation.finalRowCount >= 3, 'the caught-up request table must contain all mocked events');
  await assertWindowedRequestCount(operatorTrafficPanel(page).locator('.request-table'), observation.finalRowCount);
  for (const eventModel of ['browser-sse-baseline', 'browser-sse-missing-one', 'browser-sse-missing-two']) {
    await revealWindowedTableRow(operatorTrafficPanel(page).locator('.request-table'), operatorTrafficPanel(page).locator('tbody tr[data-window-key]').filter({ hasText: eventModel }));
    await assertCount(operatorTrafficPanel(page).locator('tbody tr').filter({ hasText: eventModel }), 1);
  }
  await assertNoCount(page.locator('.notice.error'));

  const connectionsBeforeTabChange = observation.connectionUrls.length;
  await openAppRoute(page, 'operator', 'usage');
  await completeOperatorRequestQuery(page, tenant, () => openAppRoute(page, 'operator', 'requests'));
  await eventually(
    () => assert.ok(observation.connectionUrls.length > connectionsBeforeTabChange),
    10_000,
    'realtime stream did not reconnect after returning to the traffic tab',
  );
  const afterAbort = new URL(observation.connectionUrls.at(-1)!);
  assert.equal(afterAbort.searchParams.get('after_event_id'), observation.finalCursorId);
  assert.equal(afterAbort.searchParams.get('after_event_at'), caughtUpReconnect.searchParams.get('after_event_at'), 'switching pages preserves both parts of the last accepted stream cursor');
  await assertNoCount(page.locator('.notice.error'));
  await assertWindowedRequestCount(operatorTrafficPanel(page).locator('.request-table'), observation.finalRowCount);

  const requestPanel = operatorTrafficPanel(page);
  const builder = requestPanel.locator('.typed-filter-builder');
  const dialog = await openTypedFilterDialog(builder);
  const modelCondition = await addTypedFilterCondition(dialog, 'model');
  const modelNamesResponse = page.waitForResponse((response) => new URL(response.url()).pathname === '/internal/v1/filter-model-names'
    && response.request().method() === 'GET');
  const catalog = await openCatalogModelPicker(modelCondition);
  assert.equal((await modelNamesResponse).status(), 200);
  await catalogModelSearch(catalog).fill(model);
  await catalog.getByRole('option').filter({ hasText: model }).first().click();
  await completeOperatorRequestQuery(page, tenant, () => dialog.getByRole('button', { name: '应用筛选', exact: true }).click());
  await assertVisible(page.getByRole('heading', { name: '筛选结果', exact: true }));
  const connectionsBeforeFilterReset = observation.connectionUrls.length;
  await completeOperatorRequestQuery(page, tenant, () => builder.getByRole('button', { name: '清除', exact: true }).click());
  await eventually(
    () => assert.ok(observation.connectionUrls.length > connectionsBeforeFilterReset),
    10_000,
    'realtime stream did not restart after clearing filters',
  );
  const afterFilterReset = new URL(observation.connectionUrls.at(-1)!);
  // Filtering affects the rendered snapshot, not the bounded background
  // stream. Clearing filters therefore preserves the durable replay cursor.
  assert.equal(afterFilterReset.searchParams.get('after_event_id'), observation.finalCursorId);
  assert.ok(Number.isSafeInteger(Number(afterFilterReset.searchParams.get('after_event_at'))));

  const tenantPicker = page.locator('.tenant-picker select');
  const alternateTenant = (await tenantPicker.locator('option').evaluateAll(
    (options, selectedTenant) => options.map((option) => option.getAttribute('value')).find((value) => value && value !== selectedTenant),
    tenant,
  ))!;
  await completeOperatorRequestQuery(page, alternateTenant, () => tenantPicker.selectOption(alternateTenant));
  await assertValue(tenantPicker, alternateTenant);
  const connectionsBeforeTenantReset = observation.connectionUrls.length;
  await completeOperatorRequestQuery(page, tenant, () => tenantPicker.selectOption(tenant));
  await assertValue(tenantPicker, tenant);
  await eventually(
    () => assert.ok(observation.connectionUrls.length > connectionsBeforeTenantReset),
    10_000,
    'realtime stream did not restart after changing tenants',
  );
  const afterTenantReset = new URL(observation.connectionUrls.at(-1)!);
  assert.equal(afterTenantReset.searchParams.has('after_event_at'), false);
  assert.equal(afterTenantReset.searchParams.has('after_event_id'), false);
  await assertNoCount(page.locator('.notice.error'));
  this.assertNoBrowserFailures();
});
