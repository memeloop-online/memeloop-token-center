import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { Given, Then, When } from '@cucumber/cucumber';
import type { Locator, Page } from 'playwright';
import { baseURL, eventually, model, requestJson, runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';

import { setAppPreference, openAppRoute, openUsageDimension } from './app-route.support.js';
import { waitForDirectoryReads } from './operator-directory.support.js';
import { openScopedSettings, signOutOperator, withCredentialListRead } from './dogfood.support.js';
import { addTypedFilterCondition, applyUsageTypedFilter, assertAttribute, assertContains, assertCount, assertExactText, assertNoCount, assertNoHorizontalOverflow, assertNotContains, assertOperatorTenantScope, assertUsageTotalTokens, assertValue, assertVisible, catalogModelSearch, clientCredentialInput, clearStrictUsageFilters, clearUsageFilters, connectOperator, credentialGroupObservations, emptyUsageFixture, groupedModel, localizationUsageFixture, metric, nextStrictUsageUrl, openCatalogModelPicker, openTypedFilterDialog, requireStrictUsageObservation, strictDimensionUsageFixture, strictUsageObservations, usageDimension, usageFilterBuilder, uuidPattern, type StrictUsageObservation } from './dogfood.support.js';

Given('dogfood 服务已有隔离租户、统一上游、请求记录和多模态价格', function () {
  runtime.requireSeed();
});

When('管理员和下游用户验证凭据记忆与手动清空', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await connectOperator(this, 'dark');
  await assertNoCount(page.locator('form.operator-credential'));
  await page.locator('.app-sidebar .app-account').waitFor({ state: 'attached' });
  this.expectSessionReadCancellation();
  await page.reload();
  await assertNoCount(page.locator('form.operator-credential'));
  await page.locator('.app-sidebar .app-account').waitFor({ state: 'attached' });
  await assertOperatorTenantScope(page, tenant, 'hidden');

  await this.open('/portal', { theme: 'light', locale: 'zh-CN', viewport: { width: 375, height: 812 } });
  await clientCredentialInput(page).fill(seed.clientCredential);
  await page.getByRole('button', { name: '进入', exact: true }).click();
  await assertNoCount(clientCredentialInput(page));
  await assertContains(page.locator('.console-context'), 'Browser E2E credential');
  await assertContains(page.locator('.console-context'), '已连接');
  this.expectSessionReadCancellation();
  await page.reload();
  await assertNoCount(clientCredentialInput(page));
  await assertContains(page.locator('.console-context'), 'Browser E2E credential');
  await page.getByRole('button', { name: '清空凭据', exact: true }).click();
  await assertValue(clientCredentialInput(page), '');
  await assertNoCount(page.locator('.console-context'));
  assert.deepEqual(await page.evaluate(() => ({
    operator: localStorage.getItem('mtc.operator.service-credential.v1'),
    self: localStorage.getItem('mtc.self.client-credential.v1'),
  })), { operator: null, self: null });
  this.expectSessionReadCancellation();
  await page.reload();
  await assertValue(clientCredentialInput(page), '');
  await assertNoCount(page.locator('.console-context'));

  await openScopedSettings(page, () => this.open('/system-settings', { theme: 'dark', locale: 'zh-CN' }));
  await assertNoCount(page.locator('form.operator-credential'));
  await assertOperatorTenantScope(page, tenant, 'hidden');
  await signOutOperator(this);
  this.expectSessionReadCancellation();
  await page.reload();
  await page.getByRole('link', { name: '登录', exact: true }).waitFor();
  const anonymous = await page.evaluate(async () => (await fetch('/operator/auth/session', { credentials: 'same-origin', cache: 'no-store' })).status);
  assert.equal(anonymous, 401);
  await assertNoCount(page.locator('.tenant-picker'));
  assert.deepEqual(await page.evaluate(() => ({
    operator: localStorage.getItem('mtc.operator.service-credential.v1'),
    self: localStorage.getItem('mtc.self.client-credential.v1'),
  })), { operator: null, self: null });
});

Then('凭据不回显但刷新会自动恢复认证且清空后不再恢复', function (this: DogfoodWorld) {
  this.assertNoBrowserFailures();
});

When('管理员以中文暗色主题连接控制台', async function (this: DogfoodWorld) {
  await connectOperator(this, 'dark');
});

Then('下游凭据表单使用本地化校验且模型计费可见', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await withCredentialListRead(page, () => openAppRoute(page, 'operator', 'credentials'), { status: 'active' });
  const createPanel = page.locator('.create-journey');
  await assertVisible(createPanel.locator('[data-workspace-toggle]'));
  assert.equal(await createPanel.locator('.credential-route-preview').count(), 0, 'the unopened create form must not mount a second account directory');
  await Promise.all([
    waitForDirectoryReads(page, { phase: 'open credential creation', directoryReads: new Map() }),
    createPanel.locator('[data-workspace-toggle]').click(),
  ]);
  const createButton = page.getByRole('button', { name: '创建凭据', exact: true });
  await assertVisible(createButton);
  await createButton.click();
  await assertContains(page.locator('.schema-errors'), '请修正');
  await assertNotContains(page.locator('.schema-errors'), 'is required');

  await openAppRoute(page, 'operator', 'pricing');
  await assertVisible(page.getByRole('heading', { name: '模型计费', exact: true }));
  await assertVisible(page.getByText(model, { exact: true }).first());
  await assertContains(page.locator('.pricing-summary'), 'models.dev → LiteLLM → OpenRouter');
});

Then('管理员在原值读取期间保存别名后凭据原值不变且可查看当前限制状态', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await openAppRoute(page, 'operator', 'credentials');
  const resource = page.locator('.managed-resource').filter({ has: page.locator(`b[title*="${seed.clientKeyId}"]`) });
  await assertContains(resource, 'Browser E2E credential');

  const openCredentialEditor = async () => {
    await resource.getByRole('button', { name: '编辑', exact: true }).click();
    const editor = page.locator('.credential-active-editor .inline-editor').filter({ hasText: '编辑' });
    // Saving closes this editor. Its grant preview names the seeded account
    // only after both directory reads finish, independently of the copy read.
    await assertVisible(editor.locator('.credential-route-preview').filter({ hasText: seed.upstreamName }));
    return editor;
  };
  // Hold only the initial read so saving the alias must work before it returns.
  const copyURL = new URL(`/internal/v1/keys/${seed.clientKeyId}/copy`, page.url()).href;
  let releaseRead!: () => void;
  const gate = new Promise<void>(resolve => { releaseRead = resolve; });
  await page.route(copyURL, async route => {
    await gate;
    await route.continue();
  }, { times: 1 });
  try {
    const pendingRead = page.waitForRequest(copyURL);
    const editor = await openCredentialEditor();
    const read = await pendingRead;
    assert.equal(read.method(), 'POST');
    await editor.getByRole('textbox', { name: '凭据别名', exact: true }).fill('Browser E2E renamed credential');
    await assertVisible(editor.getByRole('textbox', { name: '凭据原值', exact: true, disabled: true }));
    const renameResponse = page.waitForResponse((response) =>
      response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/alias`) &&
      response.request().method() === 'PATCH');
    // Saving disables the editor and supersedes only this outstanding read.
    this.expectedCredentialSupersessionAborts.add(read);
    await editor.getByRole('button', { name: '保存', exact: true }).click();
    const renamed = await renameResponse;
    assert.equal(renamed.status(), 200);
    assert.deepEqual(Object.keys(renamed.request().postDataJSON()), ['alias']);
    assert.equal((await renamed.json()).key_id, seed.clientKeyId);
    await assertContains(resource, 'Browser E2E renamed credential');
  } finally {
    releaseRead();
  }

  const limitsResponse = page.waitForResponse((response) =>
    response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/limits`) &&
    response.request().method() === 'GET');
  await resource.getByRole('button', { name: '当前额度状态', exact: true }).click();
  const limits = await limitsResponse;
  assert.equal(limits.status(), 200);
  const snapshot = await limits.json();
  assert.equal(snapshot.key_id, seed.clientKeyId);
  assert.equal(snapshot.currency, 'USD');
  assert.ok(snapshot.rpm && snapshot.tpm && snapshot.concurrency);
  await assertVisible(page.locator('.credential-active-editor').getByRole('heading', { name: '当前额度与限流状态', exact: true }));
  await assertContains(page.locator('.credential-active-editor'), 'RPM');
  await assertContains(page.locator('.credential-active-editor'), 'TPM');
  await assertContains(page.locator('.credential-active-editor'), '并发');
  await assertContains(page.locator('.credential-active-editor'), '每日额度');

  await page.locator('.create-journey [data-workspace-toggle]').click();
  const restoreEditor = await openCredentialEditor();
  const original = restoreEditor.getByRole('textbox', { name: '凭据原值', exact: true, disabled: false });
  await assertVisible(original);
  assert.ok((await original.inputValue()) === seed.clientCredential, 'renaming preserved the original credential');
  await restoreEditor.getByRole('textbox', { name: '凭据别名', exact: true }).fill('Browser E2E credential');
  const restoreResponse = page.waitForResponse((response) =>
    response.url().endsWith(`/internal/v1/keys/${seed.clientKeyId}/alias`) &&
    response.request().method() === 'PATCH');
  await restoreEditor.getByRole('button', { name: '保存', exact: true }).click();
  assert.equal((await restoreResponse).status(), 200);
  await assertContains(resource, 'Browser E2E credential');
});

Then('插件配置由 Schema 渲染并可保存租户覆盖', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await openAppRoute(page, 'operator', 'plugins');
  const plugin = page.locator('.managed-resource').filter({ hasText: 'browser-configuration' });
  await plugin.getByRole('button', { name: '查看与编辑配置', exact: true }).click();
  await assertContains(plugin, '插件默认值');
  await plugin.getByLabel('Mode').selectOption('configured');
  const saveResponse = page.waitForResponse((response) =>
    response.url().endsWith('/internal/v1/plugins/browser-configuration/configuration')
      && response.request().method() === 'PUT');
  await plugin.getByRole('button', { name: '保存', exact: true }).click();
  assert.equal((await saveResponse).status(), 200);
  const savedConfiguration = plugin.getByRole('status').filter({ hasText: '已保存 browser-configuration 的配置' });
  await assertCount(savedConfiguration, 1);
  await assertVisible(savedConfiguration);
  await assertContains(savedConfiguration, '已保存 browser-configuration 的配置');
  await assertContains(plugin, '租户配置');
});

When('管理员切换为亮色英文界面和手机视口', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await setAppPreference(page, 'light');
  await assertAttribute(page.locator('html'), 'data-theme', 'light');
  await assertAttribute(page.locator('meta[name="theme-color"]'), 'content', '#f4f7f5');
  await setAppPreference(page, 'en');
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await page.setViewportSize({ width: 375, height: 812 });
});

Then('英文导航、主题色和响应式布局均正确且浏览器没有失败', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await openAppRoute(page, 'operator', 'pricing');
  await assertVisible(page.getByRole('heading', { name: 'Model pricing', exact: true }));
  await assertNoHorizontalOverflow(page);
  this.assertNoBrowserFailures();
});

When('管理员进入请求统计', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const usageResponse = page.waitForResponse((response) => response.url().includes('/internal/v1/usage-analysis?')
    && new URL(response.url()).searchParams.get('projection') === 'overview');
  await openAppRoute(page, 'operator', 'usage');
  await assertVisible(page.getByRole('heading', { name: '用量分析', exact: true }));
  await assertUsageTotalTokens(page, await usageResponse);
});

Then('总览、趋势、模型、客户端凭据、会话、上游账户和热力图七个视图都有真实数据', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const names = ['总览', '趋势分析', '维度分析', '用量热力图'];
  for (const name of names) await assertVisible(page.getByRole('tab', { name, exact: true }));

  await assertContains(page.getByRole('tabpanel'), '成功率');

  await page.getByRole('tab', { name: '趋势分析', exact: true }).click();
  const throughputChart = page.locator('.usage-echart').filter({ has: page.locator('canvas') }).first();
  await assertVisible(throughputChart);
  await assertAttribute(throughputChart, 'aria-label', '请求数: 成功, 失败');
  assert.ok(await page.locator('.usage-chart-table tbody tr').count() > 0, 'trend must expose its real data table');

  await openUsageDimension(page, '模型');
  await assertContains(page.getByRole('tabpanel'), model);

  await openUsageDimension(page, '客户端凭据');
  await assertContains(page.getByRole('tabpanel'), 'Browser E2E credential');

  await openUsageDimension(page, '会话');
  await assertContains(page.getByRole('tabpanel'), 'Browser E2E credential');
  assert.ok(await usageDimension(page, '会话').locator('tbody tr').count() > 0, 'session dimension must contain data rows');

  await openUsageDimension(page, '上游账户');
  await assertContains(page.getByRole('tabpanel'), 'Browser mock upstream');
  assert.ok(await usageDimension(page, '上游账户').locator('tbody tr').count() > 0, 'upstream dimension must contain data rows');

  await openUsageDimension(page, '协议');
  await assertContains(page.getByRole('tabpanel'), 'OpenAI');

  await openUsageDimension(page, '状态');
  await assertContains(page.getByRole('tabpanel'), '成功');

  await page.getByRole('tab', { name: '用量热力图', exact: true }).click();
  const heatmap = page.locator('.usage-echart-heatmap');
  await assertVisible(heatmap);
  await assertAttribute(heatmap, 'aria-label', '按星期和 UTC 小时显示的请求量热力图');
  const heatmapCanvases = heatmap.locator('canvas');
  assert.ok(await heatmapCanvases.count() > 0, 'heatmap must create at least one canvas layer');
  assert.ok(await heatmapCanvases.evaluateAll((elements) => elements.every((element) => {
    const canvas = element as HTMLCanvasElement;
    return canvas.width > 0 && canvas.height > 0;
  })), 'every heatmap canvas layer must be rendered');

  await page.getByRole('tab', { name: '总览', exact: true }).click();
});

Then('模型、客户端凭据、上游和状态过滤都作用于真实统计 API', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await applyUsageTypedFilter(page, 'model', async (row) => {
    const modelNamesResponse = page.waitForResponse((response) => new URL(response.url()).pathname === '/internal/v1/filter-model-names'
      && response.request().method() === 'GET');
    const catalog = await openCatalogModelPicker(row);
    assert.equal((await modelNamesResponse).status(), 200);
    await catalogModelSearch(catalog).fill(model);
    await catalog.getByRole('option').filter({ hasText: model }).first().click();
  }, 'model', model);
  await clearUsageFilters(page);
  await applyUsageTypedFilter(page, 'key_id', async (row) => row.getByLabel('值', { exact: true }).fill(seed.clientKeyId), 'key_id', seed.clientKeyId);
  await clearUsageFilters(page);
  await applyUsageTypedFilter(page, 'upstream_account_id', async (row) => { await row.locator('[data-filter-field="upstream_account_id"] select').selectOption(seed.upstreamId); }, 'upstream_account_id', seed.upstreamId);
  await clearUsageFilters(page);
  await applyUsageTypedFilter(page, 'status', async (row) => { await row.locator('[data-filter-field="status"] select').selectOption('success'); }, 'status', 'success');
  await clearUsageFilters(page);
  await applyUsageTypedFilter(page, 'status', async (row) => { await row.locator('[data-filter-field="status"] select').selectOption('error'); }, 'status', 'error');
  await clearUsageFilters(page);
});

When('浏览器提供严格且权重可区分的请求统计维度 fixture', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation: StrictUsageObservation = { requestUrls: [] };
  strictUsageObservations.set(this, observation);
  await page.route('**/internal/v1/usage-analysis?**', async (route) => {
    const requestUrl = new URL(route.request().url());
    observation.requestUrls.push(requestUrl.toString());
    const status = requestUrl.searchParams.get('status');
    const upstream = requestUrl.searchParams.get('upstream_account_id');
    const protocol = requestUrl.searchParams.get('protocol');
    const keyId = requestUrl.searchParams.get('key_id');
    if ((status && !['success', 'error'].includes(status))
      || (upstream && upstream !== 'unassigned' && !uuidPattern.test(upstream))
      || (protocol && !['openai', 'anthropic', 'openai-image', 'audio-transcription', 'generation'].includes(protocol))
      || (keyId && !uuidPattern.test(keyId))) {
      await route.fulfill({
        status: 400,
        contentType: 'application/json',
        body: JSON.stringify({ error: { code: 'invalid_filter', message: 'strict usage filter fixture rejected a non-public filter value' } }),
      });
      return;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify(strictDimensionUsageFixture(requestUrl.searchParams)),
    });
  });
  await connectOperator(this, 'dark');
  await openAppRoute(page, 'operator', 'usage');
  await assertExactText(metric(page, '总词元'), '204');
  await openUsageDimension(page, '状态');
  await eventually(async () => {
    const labels = await page.locator('.usage-filter-link').allTextContents();
    assert.ok(labels.includes('失败'), `strict usage fixture dimension buttons: ${JSON.stringify(labels)}`);
  });
});

Then('点击失败状态 bucket 使用 error 并仅显示失败结果', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observation = requireStrictUsageObservation(this);
  const requestsBeforeClick = observation.requestUrls.length;
  const statusPanel = usageDimension(page, '状态');
  const failureBucket = statusPanel.locator('.usage-filter-link').filter({ hasText: '失败' });
  await failureBucket.click();
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), '状态');
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), 'error');
  const requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'status', value: 'error' });
  assert.equal(requestUrl.searchParams.get('status'), 'error');
  assert.notEqual(requestUrl.searchParams.get('status'), 'failure');
  await assertCount(statusPanel.locator('tbody tr'), 1);
  await assertExactText(statusPanel.locator('tbody tr td').nth(1), '5');
  await assertContains(statusPanel, '失败');
  await assertNoCount(statusPanel.locator('.usage-filter-link').filter({ hasText: '成功' }));
});

Then('点击未分配上游使用 unassigned 并仅显示无上游结果', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '上游账户');
  const upstreamPanel = usageDimension(page, '上游账户');
  const observation = requireStrictUsageObservation(this);
  const requestsBeforeClick = observation.requestUrls.length;
  const unassignedBucket = upstreamPanel.locator('.usage-filter-link').filter({ hasText: '未分配上游' });
  await unassignedBucket.click();
  const requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'upstream_account_id', value: 'unassigned' });
  assert.equal(requestUrl.searchParams.get('upstream_account_id'), 'unassigned');
  await assertCount(upstreamPanel.locator('tbody tr'), 1);
  await assertExactText(upstreamPanel.locator('tbody tr td').nth(1), '6');
  await assertContains(upstreamPanel, '未分配上游');
  await assertNotContains(upstreamPanel, 'Browser mock upstream');
});

Then('模型、凭据别名、协议和错误码 bucket 使用精确公开过滤值', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  const observation = requireStrictUsageObservation(this);

  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '模型');
  let requestsBeforeClick = observation.requestUrls.length;
  await usageDimension(page, '模型').locator('.usage-filter-link').filter({ hasText: model }).click();
  let requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'model', value: model });
  assert.equal(requestUrl.searchParams.get('model'), model);
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), model);

  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '客户端凭据');
  requestsBeforeClick = observation.requestUrls.length;
  const credentialBucket = usageDimension(page, '客户端凭据')
    .locator('.usage-filter-link').filter({ hasText: 'Browser E2E credential' });
  await credentialBucket.click();
  requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'key_id', value: seed.clientKeyId });
  assert.equal(requestUrl.searchParams.get('key_id'), seed.clientKeyId);
  assert.match(requestUrl.searchParams.get('key_id') ?? '', uuidPattern);
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), seed.clientKeyId);

  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '协议');
  requestsBeforeClick = observation.requestUrls.length;
  await usageDimension(page, '协议').locator('.usage-filter-link').filter({ hasText: 'OpenAI' }).click();
  requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'protocol', value: 'openai' });
  assert.equal(requestUrl.searchParams.get('protocol'), 'openai');
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), 'openai');

  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '错误码');
  requestsBeforeClick = observation.requestUrls.length;
  const errorBucket = usageDimension(page, '错误码')
    .locator('.usage-filter-link').filter({ hasText: 'strict_fixture_error' });
  await errorBucket.click();
  requestUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'error_code', value: 'strict_fixture_error' });
  assert.equal(requestUrl.searchParams.get('error_code'), 'strict_fixture_error');
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), 'strict_fixture_error');
  const errorPanel = usageDimension(page, '错误码');
  await assertCount(errorPanel.locator('tbody tr'), 1);
  await assertExactText(errorPanel.locator('tbody tr td').nth(1), '5');
});

Then('真实上游 UUID 和清除过滤保持可用且中英文亮暗主题无回归', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const seed = runtime.requireSeed();
  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '上游账户');
  let upstreamPanel = usageDimension(page, '上游账户');
  const observation = requireStrictUsageObservation(this);
  const requestsBeforeClick = observation.requestUrls.length;
  const assignedBucket = upstreamPanel.locator('.usage-filter-link').filter({ hasText: seed.upstreamName });
  await assignedBucket.click();
  const assignedUrl = await nextStrictUsageUrl(observation, requestsBeforeClick, { section: 'dimensions', parameter: 'upstream_account_id', value: seed.upstreamId });
  assert.equal(assignedUrl.searchParams.get('upstream_account_id'), seed.upstreamId);
  assert.match(assignedUrl.searchParams.get('upstream_account_id') ?? '', uuidPattern);
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), seed.upstreamId);
  await assertCount(upstreamPanel.locator('tbody tr'), 1);
  await assertExactText(upstreamPanel.locator('tbody tr td').nth(1), '11');
  await assertContains(upstreamPanel, seed.upstreamName);
  await assertNotContains(upstreamPanel, '未分配上游');

  await clearStrictUsageFilters(this, 204);
  await openUsageDimension(page, '上游账户');
  upstreamPanel = usageDimension(page, '上游账户');
  await assertContains(usageFilterBuilder(page).locator('.typed-filter-chips'), '未应用筛选条件');
  await assertCount(upstreamPanel.locator('tbody tr'), 2);
  await assertContains(upstreamPanel, seed.upstreamName);
  await assertContains(upstreamPanel, '未分配上游');

  await setAppPreference(page, 'en');
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await openUsageDimension(page, 'Upstream accounts');
  await assertVisible(page.locator('.usage-filter-link').filter({ hasText: 'Unassigned' }));
  await assertAttribute(page.locator('html'), 'data-theme', 'dark');
  await setAppPreference(page, 'light');
  await assertAttribute(page.locator('html'), 'data-theme', 'light');
  await setAppPreference(page, 'dark');
  await assertAttribute(page.locator('html'), 'data-theme', 'dark');
  await assertNoHorizontalOverflow(page);
  this.assertNoBrowserFailures();
});

Then('趋势下钻使用 UTC 毫秒完整闭区间', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.getByRole('tab', { name: '趋势分析', exact: true }).click();
  const responsePromise = page.waitForResponse((response) => {
    if (!response.url().includes('/internal/v1/usage-analysis?')) return false;
    const url = new URL(response.url());
    return url.searchParams.get('projection') === 'overview' && url.searchParams.get('granularity') === 'auto';
  });
  const chart = page.locator('.usage-chart-card').first();
  await chart.getByRole('tab', { name: '数据', exact: true }).click();
  await chart.locator('.usage-chart-table tbody button').first().click();
  const response = await responsePromise;
  assert.equal(response.status(), 200);
  const requestURL = new URL(response.url());
  const from = Number(requestURL.searchParams.get('from_created_at'));
  const to = Number(requestURL.searchParams.get('to_created_at'));
  assert.ok(Number.isSafeInteger(from) && Number.isSafeInteger(to));
  assert.equal(from % 3_600_000, 0, 'hour drilldown must start on a UTC hour boundary');
  assert.equal(to - from, 3_600_000 - 1, 'hour drilldown must include the complete final millisecond');

  await page.getByRole('tab', { name: '总览', exact: true }).click();
  await assertUsageTotalTokens(page, response);
});

Then('中文指标显示万、亿、万亿、USD 与 CNY 并保留精确值', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.route('**/internal/v1/usage-analysis?**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(localizationUsageFixture()) });
  });
  const overview = page.waitForResponse(response => response.url().includes('/internal/v1/usage-analysis?')
    && new URL(response.url()).searchParams.get('projection') === 'overview');
  await page.getByRole('button', { name: '刷新', exact: true }).click();
  await assertUsageTotalTokens(page, await overview);
  const exactMetric = (label: string) => metric(page, label).locator('.metric-exact');
  await assertExactText(metric(page, '总词元'), '1万亿');
  await assertAttribute(exactMetric('总词元'), 'title', '1,000,100,111,300');
  await assertExactText(metric(page, '生成计费单位'), '1.23万');
  await assertAttribute(exactMetric('生成计费单位'), 'title', '12,345');
  await assertExactText(metric(page, '缓存词元'), '73');
  const costs = page.locator('.usage-cost-lines');
  await assertContains(costs, '¥2.5');
  await assertContains(costs, 'US$1.25');

  await page.getByRole('tab', { name: '趋势分析', exact: true }).click();
  await assertCount(page.locator('.usage-chart-card .usage-echart canvas'), 3);
  const trendTable = page.locator('.usage-chart-card').first().locator('.usage-chart-table');
  await page.locator('.usage-chart-card').first().getByRole('tab', { name: '数据', exact: true }).click();
  await assertContains(trendTable, '1万亿');
  await assertContains(trendTable, '18.5 ms');
  await assertContains(trendTable, '25 ms');
  await assertContains(trendTable, '¥2.5');
  await assertContains(trendTable, 'US$1.25');
  await page.getByRole('tab', { name: '总览', exact: true }).click();
});

When('管理员将请求统计切换为英文', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await setAppPreference(page, 'en');
  await assertAttribute(page.locator('html'), 'lang', 'en');
  await assertVisible(page.locator('.app-navigation a[href="/usage"]'));
  await page.getByRole('tab', { name: 'Overview', exact: true }).click();
});

Then('英文大数使用紧凑 K、M、B 或 T 且 tooltip 保留精确值并可切换亮暗主题', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const exactMetric = (label: string) => metric(page, label).locator('.metric-exact');
  await assertExactText(metric(page, 'Total tokens'), '1T');
  await assertAttribute(exactMetric('Total tokens'), 'title', '1,000,100,111,300');
  await assertExactText(metric(page, 'Generation billing units'), '12.35K');
  await assertAttribute(exactMetric('Generation billing units'), 'title', '12,345');
  await assertExactText(metric(page, 'Cached tokens'), '73');
  await assertAttribute(page.locator('html'), 'data-theme', 'dark');
  await setAppPreference(page, 'light');
  await assertAttribute(page.locator('html'), 'data-theme', 'light');
  await assertAttribute(page.locator('meta[name="theme-color"]'), 'content', '#f4f7f5');
  await setAppPreference(page, 'dark');
  await assertAttribute(page.locator('html'), 'data-theme', 'dark');
  await assertAttribute(page.locator('meta[name="theme-color"]'), 'content', '#071014');
});

Then('浏览器没有控制台错误或失败请求', function (this: DogfoodWorld) {
  this.assertNoBrowserFailures();
});

When('请求统计 API 返回空数据', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.route('**/internal/v1/usage-analysis?**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(emptyUsageFixture()) });
  });
  await openAppRoute(page, 'operator', 'usage');
  await assertExactText(metric(page, '总词元'), '0');
});

Then('七个统计视图呈现明确空态', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  for (const dimension of ['模型', '客户端凭据', '会话', '上游账户', '协议', '状态', '错误码']) {
    await openUsageDimension(page, dimension);
    await assertVisible(page.getByText('此维度暂无数据', { exact: true }));
  }
  await page.getByRole('tab', { name: '趋势分析', exact: true }).click();
  await assertCount(page.getByText('当前范围没有可绘制的数据', { exact: true }), 3);
  await page.getByRole('tab', { name: '用量热力图', exact: true }).click();
  await assertVisible(page.getByText('暂无热力图数据', { exact: true }));
});

When('请求统计 API 返回 500', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await page.unroute('**/internal/v1/usage-analysis?**');
  await page.route('**/internal/v1/usage-analysis?**', async (route) => {
    await route.fulfill({
      status: 500,
      contentType: 'application/json',
      body: JSON.stringify({ error: { code: 'synthetic_failure', message: 'synthetic usage failure' } }),
    });
  });
  await page.getByRole('button', { name: '刷新', exact: true }).click();
});

Then('页面呈现安全错误且不保留过期统计', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await assertContains(page.getByRole('alert'), 'synthetic usage failure');
  await assertNoCount(page.locator('.usage-tab-panel'));
  const expectedConsoleError = this.consoleErrors.findIndex((message) =>
    message.includes('Failed to load resource') && message.includes('500 (Internal Server Error)'));
  assert.notEqual(expectedConsoleError, -1, 'the deliberately mocked HTTP 500 must be visible to the browser');
  this.consoleErrors.splice(expectedConsoleError, 1);
  const expectedServerError = this.serverErrorPaths.indexOf('/internal/v1/usage-analysis');
  assert.notEqual(expectedServerError, -1, 'the deliberately mocked HTTP 500 must retain its safe path diagnostic');
  this.serverErrorPaths.splice(expectedServerError, 1);
  this.assertNoBrowserFailures();
});
