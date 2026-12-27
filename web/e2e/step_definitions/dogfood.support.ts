import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { openPersonalIdentity } from './app-route.support.js';
import type { Locator, Page, Response } from 'playwright';
import { totalTokens } from '../../src/charts/usageCharts.js';
import { formatMetricDisplay } from '../../src/format.js';
import type { OperatorUsageAnalysis } from '../../src/types.js';
import { baseURL, eventually, model, runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { requestEventFixture } from '../support/request-event-fixture.js';
export { requestEventFixture } from '../support/request-event-fixture.js';

export async function withCredentialListRead(
  page: Page,
  action: () => Promise<void>,
  { search, status }: { search?: string; status?: string } = {},
) {
  const origin = new URL(page.url()).origin;
  const [response] = await Promise.all([
    page.waitForResponse(response => {
      const url = new URL(response.url());
      return response.request().method() === 'GET' && url.origin === origin
        && url.pathname === '/internal/v1/keys'
        && url.searchParams.get('tenant_external_id') === tenant
        && url.searchParams.get('search') === (search ?? null)
        && url.searchParams.get('status') === (status ?? null)
        && !url.searchParams.has('key_id') && !url.searchParams.has('before_id');
    }),
    action(),
  ]);
  assert.equal(response.status(), 200);
  assert.equal(await response.finished(), null);
}

export interface RealtimeReconnectObservation {
  connectionUrls: string[];
  disconnectedForMs: number;
  finalCursorId: string;
  finalRowCount: number;
}
export interface StrictUsageObservation {
  requestUrls: string[];
}
export interface MultimodalObservation {
  blockerCredential: string;
  clientCredential: string;
  clientKeyId: string;
  imageModel: string;
  videoModel: string;
  generationResponses: string[];
}
export interface CredentialGroupObservation {
  routing: unknown;
  models: unknown;
}

export const realtimeReconnectObservations = new WeakMap<DogfoodWorld, RealtimeReconnectObservation>();
export const strictUsageObservations = new WeakMap<DogfoodWorld, StrictUsageObservation>();
export const multimodalObservations = new WeakMap<DogfoodWorld, MultimodalObservation>();
export const credentialGroupObservations = new WeakMap<DogfoodWorld, CredentialGroupObservation>();
export const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
export const groupedModel = 'browser-group-routed-model';

type TenantPickerExpectation = 'hidden' | 'visible';

/**
 * A scoped single-tenant credential authenticates directly into its tenant and
 * deliberately has no selector. Multi-tenant credentials retain the selector
 * so every read and write has an explicit tenant scope.
 */
export async function assertOperatorTenantScope(
  page: Page,
  expectedTenant: string,
  pickerExpectation: TenantPickerExpectation,
): Promise<Locator | undefined> {
  const tenantPicker = page.locator('.tenant-picker select');
  await eventually(async () => {
    const count = await tenantPicker.count();
    assert.equal(
      count,
      pickerExpectation === 'visible' ? 1 : 0,
      `tenant picker must be ${pickerExpectation} for this credential scope`,
    );
    if (pickerExpectation === 'visible') {
      const options = await tenantPicker.locator('option').allTextContents();
      assert.ok(options.includes(expectedTenant), `tenant picker options ${JSON.stringify(options)} do not include ${expectedTenant}`);
      return;
    }
    assert.equal(await page.locator('.tenant-scope-switcher').count(), 0, `single tenant ${expectedTenant} must not render a scope picker`);
  });
  return pickerExpectation === 'visible' ? tenantPicker : undefined;
}

export async function enterPortalOverview(page: Page) {
  const origin = new URL(page.url()).origin;
  // Login validates the key once; the overview then reads a fresh balance.
  let keyReads = 0;
  const reads = ['/self/v1/key', '/self/v1/key/limits', '/self/v1/stats', '/self/v1/requests'].map(async path => {
    const response = await page.waitForResponse(response => {
      const url = new URL(response.url());
      if (response.request().method() !== 'GET' || url.origin !== origin || url.pathname !== path) return false;
      return path !== '/self/v1/key' || ++keyReads === 2;
    });
    assert.equal(response.status(), 200, path);
    assert.equal(await response.finished(), null, path);
  });
  await Promise.all([...reads, page.getByRole('button', { name: '进入', exact: true }).click()]);
  await assertVisible(page.locator('.self-overview .self-limit-snapshot'));
}

export function clientCredentialInput(scope: Page | Locator): Locator {
  return scope.getByLabel(/^(客户端凭据|Client credential)$/, { exact: true });
}

// A hidden picker and even a visible sign-out button do not prove that the
// restored scoped session has finished both reads before its cookie is revoked.
export async function openScopedSettings(page: Page, navigate: () => Promise<unknown>): Promise<void> {
  // A same-URL reload can still have responses in flight from the old page.
  // Bind to requests made after the new main document has committed.
  const reads = page.waitForEvent('framenavigated', frame => {
    const url = new URL(frame.url());
    return frame === page.mainFrame() && url.origin === runtime.oidc?.origin && url.pathname === '/system-settings';
  }).then(() => Promise.all(['/internal/v1/model-picker-options', '/internal/v1/filter-assistant/settings']
    .map(path => page.waitForRequest(request => {
      const url = new URL(request.url());
      return request.method() === 'GET' && url.origin === runtime.oidc?.origin
        && url.pathname === path && url.searchParams.get('tenant_external_id') === tenant
        && (path !== '/internal/v1/model-picker-options' || url.searchParams.get('selection_kind') === 'route');
    }))));
  const [requests] = await Promise.all([reads, navigate()]);
  for (const request of requests) {
    const response = await request.response();
    assert.ok(response, 'authenticated settings request must complete');
    assert.equal(response.status(), 200);
    assert.ifError(await response.finished());
  }
}

export async function signOutOperator(world: DogfoodWorld): Promise<void> {
  const page = world.requirePage();
  await openPersonalIdentity(page);
  const logout = page.waitForResponse(response => response.request().method() === 'POST'
    && new URL(response.url()).pathname === '/operator/auth/logout');
  world.expectSessionReadCancellation();
  await page.getByRole('button', { name: /^(退出登录|Sign out)$/, exact: true }).click();
  assert.equal((await logout).status(), 204);
  await page.getByRole('link', { name: /^(登录|Sign in)$/, exact: true }).waitFor();
}

export async function connectOperator(
  world: DogfoodWorld,
  theme: 'dark' | 'light',
  credential?: string,
  pickerExpectation: TenantPickerExpectation = 'hidden',
): Promise<void> {
  const page = world.requirePage();
  const seed = runtime.requireSeed();
  const expectedCredential = credential ?? seed.serviceCredential;
  assert.ok(runtime.oidc, 'operator journeys require the existing real HTTPS OIDC fixture');
  assert.ok(world.context);
  assert.ok(expectedCredential === seed.serviceCredential || expectedCredential === seed.globalServiceCredential,
    'only the two explicitly granted synthetic management identities can enter operator journeys');
  await world.context.addCookies([{
    name: 'synthetic_identity',
    value: expectedCredential === seed.globalServiceCredential ? 'global-admin' : 'tenant-admin',
    url: runtime.oidc.issuer,
    secure: true, httpOnly: true, sameSite: 'Lax',
  }]);
  await world.open('/system-settings', { theme, locale: 'zh-CN' });
  const signIn = page.getByRole('link', { name: /^(登录|Sign in)$/, exact: true });
  // A context may already hold this identity after an ordinary page reload.
  const account = page.locator('.app-sidebar .app-account');
  await signIn.or(account).waitFor({ state: 'attached' });
  if (await account.count()) {
    await signOutOperator(world);
  }
  if (await signIn.isVisible()) {
    const callback = page.waitForResponse(response => new URL(response.url()).pathname === '/operator/auth/callback');
    await signIn.click();
    assert.equal((await callback).status(), 303);
  }
  await account.waitFor({ state: 'attached' });
  const session = await page.evaluate(async () => {
    const response = await fetch('/operator/auth/session', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
    return { status: response.status, value: await response.json() as { session_epoch: string } };
  });
  assert.equal(session.status, 200);
  assert.ok(session.value.session_epoch);
  world.expectSessionReadCancellation();
  const navigate = () => page.goto('/system-settings');
  if (pickerExpectation === 'hidden') await openScopedSettings(page, navigate);
  else await navigate();
  const tenantPicker = await assertOperatorTenantScope(page, tenant, pickerExpectation);
  if (tenantPicker && await tenantPicker.inputValue() !== tenant) {
    const scopedReload = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return response.request().method() === 'GET'
        // The helper opens the settings route, whose tenant-scoped resource
        // load is the bounded route query rather than the traffic page's
        // request list.
        && url.pathname === '/internal/v1/model-picker-options'
        && url.searchParams.get('tenant_external_id') === tenant
        && url.searchParams.get('selection_kind') === 'route';
    });
    await tenantPicker.selectOption(tenant);
    assert.equal((await scopedReload).status(), 200);
  }
  if (tenantPicker) await assertValue(tenantPicker, tenant);
  await assertNoCount(page.locator('.notice.error'));
}

export function requireMultimodalObservation(world: DogfoodWorld): MultimodalObservation {
  const observation = multimodalObservations.get(world);
  assert.ok(observation, 'the browser multimodal fixture was not created');
  return observation;
}

export function generationTableFor(page: Page): Locator {
  return page.locator('.self-generations');
}

export function operatorTrafficPanel(page: Page): Locator {
  return page.locator('article.panel').filter({ has: page.locator('.typed-filter-builder') });
}

export async function submitPortalGeneration(
  page: Page,
  kind: 'image' | 'video',
  generationModel: string,
  prompt: string,
  duration = '5',
  parameters: Record<string, string> = {},
  expectsDuration = kind === 'video',
): Promise<{ request: unknown; jobId: string }> {
  const panel = page.locator('.generation-create');
  const kindSelect = panel.getByLabel('生成类型');
  await kindSelect.selectOption(kind);
  await assertValue(kindSelect, kind);
  const modelInput = panel.locator('.shared-model-picker .model-picker-trigger');
  const promptInput = panel.getByLabel('提示词');
  await modelInput.click();
  const catalog = panel.locator('.shared-model-popover');
  await catalog.getByRole('combobox').fill(generationModel);
  await catalog.getByRole('option').filter({ hasText: generationModel }).first().click();
  await assertContains(modelInput, generationModel);
  await promptInput.fill(prompt);
  await assertValue(promptInput, prompt);
  const durationInput = panel.getByLabel('时长（秒）');
  if (expectsDuration) {
    await assertVisible(durationInput);
    await durationInput.fill(duration);
    await assertValue(durationInput, duration);
  } else {
    await assertNoCount(durationInput);
  }
  if (Object.keys(parameters).length) await assertVisible(panel.getByRole('heading', { name: '任务参数', exact: true }));
  for (const [label, value] of Object.entries(parameters)) {
    const schemaProperty = label === '宽度' ? 'width' : label === '高度' ? 'height' : '';
    const field = schemaProperty ? panel.locator('#root_' + schemaProperty) : panel.getByLabel(label, { exact: true });
    await field.fill(value);
  }
  const endpoint = kind === 'video' ? '/v1/videos/generations' : '/v1/images/generations';
  const submit = panel.getByRole('button', { name: '开始生成', exact: true });
  await eventually(async () => {
    assert.equal(await submit.isEnabled(), true, `${kind} generation submit must be enabled`);
  });
  const requestPromise = page.waitForRequest(
    (request) => request.url().endsWith(endpoint) && request.method() === 'POST',
    { timeout: 10_000 },
  );
  const responsePromise = page.waitForResponse((response) => response.url().endsWith(endpoint) && response.request().method() === 'POST');
  await submit.click();
  const request = await requestPromise;
  assert.equal(new URL(request.url()).pathname, endpoint);
  const response = await responsePromise;
  assert.equal(response.status(), 202);
  const { job_id: jobId } = await response.json() as { job_id: string };
  assert.match(jobId, uuidPattern);
  await assertContains(panel.getByRole('status'), '任务已创建');
  return { request: request.postDataJSON(), jobId };
}

export async function waitForGenerationStatus(page: Page, generationModel: string, status: string): Promise<Locator> {
  const row = generationTableFor(page).locator('tbody tr').filter({ hasText: generationModel }).first();
  await eventually(async () => assert.ok(((await row.textContent()) ?? '').includes(status)), 45_000,
    `${generationModel} did not reach ${status} through portal polling`);
  return row;
}

export async function assertGenerationDownload(page: Page, generationModel: string, filename: string, expectedBody: string): Promise<void> {
  const row = generationTableFor(page).locator('tbody tr').filter({ hasText: generationModel }).first();
  await row.getByRole('button', { name: `查看 ${generationModel} 生成任务`, exact: true }).click();
  const drawer = page.getByRole('dialog');
  const downloadPromise = page.waitForEvent('download');
  const assetRequestPromise = page.waitForRequest((request) => new URL(request.url()).pathname.includes('/self/v1/generations/') && new URL(request.url()).pathname.includes('/assets/'));
  await drawer.getByRole('button', { name: '下载文件', exact: true }).click();
  const assetRequest = await assetRequestPromise;
  const assetResponse = await assetRequest.response();
  assert.ok(assetResponse, `generation asset request did not receive a response: ${assetRequest.failure()?.errorText ?? 'unknown failure'}`);
  assert.equal(assetResponse.status(), 200, `generation asset request failed: ${await assetResponse.text()}`);
  const download = await downloadPromise;
  assert.equal(download.suggestedFilename(), filename);
  const path = await download.path();
  assert.ok(path, 'Playwright did not persist the generated asset download');
  assert.equal((await readFile(path)).toString('utf8'), expectedBody);
  await drawer.getByRole('button', { name: '关闭', exact: true }).click();
}

export function sseRequestEvent(event: ReturnType<typeof requestEventFixture>): string {
  return `id: ${event.event_id}\nevent: request.${event.event_kind}\ndata: ${JSON.stringify(event)}\n\n`;
}

export function metric(page: Page, label: string): Locator {
  return page.locator('.metric').filter({ hasText: label }).locator('strong');
}

export async function assertUsageTotalTokens(page: Page, response: Response) {
  const payload = await response.json() as Pick<OperatorUsageAnalysis, 'summary'>;
  const display = formatMetricDisplay(totalTokens(payload.summary), 'zh-CN');
  const totalMetric = metric(page, '总词元');
  await assertExactText(totalMetric, display.text);
  await assertAttribute(totalMetric.locator('.metric-exact'), 'title', display.title ?? display.text);
  // The overview starts its output_rate read only after rendering the totals.
  // Changing tabs or filters while the TPS card is loading aborts that read.
  await assertVisible(metric(page, '平均 TPS').locator('.metric-exact'));
}

export async function assertVisible(locator: Locator): Promise<void> {
  await locator.first().waitFor({ state: 'visible', timeout: 10_000 });
}

export async function assertContains(locator: Locator, expected: string): Promise<void> {
  await eventually(async () => {
    const text = (await locator.first().textContent()) ?? '';
    assert.ok(text.includes(expected), `expected ${JSON.stringify(text)} to contain ${JSON.stringify(expected)}`);
  });
}

export async function assertNotContains(locator: Locator, expected: string): Promise<void> {
  await eventually(async () => {
    const text = (await locator.first().textContent()) ?? '';
    assert.ok(!text.includes(expected), `expected ${JSON.stringify(text)} not to contain ${JSON.stringify(expected)}`);
  });
}

export async function assertExactText(locator: Locator, expected: string): Promise<void> {
  await eventually(async () => {
    assert.equal(((await locator.first().textContent()) ?? '').trim(), expected);
  });
}

export async function assertCount(locator: Locator, expected: number): Promise<void> {
  await eventually(async () => assert.equal(await locator.count(), expected));
}

export async function assertNoCount(locator: Locator): Promise<void> {
  await eventually(async () => {
    const count = await locator.count();
    assert.equal(count, 0, `expected no matches, found: ${JSON.stringify(await locator.allTextContents())}`);
  });
}

export async function assertValue(locator: Locator, expected: string): Promise<void> {
  await eventually(async () => assert.equal(await locator.inputValue(), expected));
}

export async function assertAttribute(locator: Locator, name: string, expected: string): Promise<void> {
  await eventually(async () => assert.equal(await locator.first().getAttribute(name), expected));
}

export function usageFilterBuilder(page: Page): Locator {
  return page.locator('.usage-page .typed-filter-builder');
}

export async function openTypedFilterDialog(builder: Locator): Promise<Locator> {
  await builder.getByRole('button', { name: '筛选', exact: true }).click();
  const dialog = builder.getByRole('dialog', { name: '筛选请求', exact: true });
  await assertVisible(dialog);
  return dialog;
}

export async function addTypedFilterCondition(dialog: Locator, field: string): Promise<Locator> {
  const rows = dialog.locator('.typed-filter-row');
  const index = await rows.count();
  await dialog.getByRole('button', { name: '添加条件', exact: true }).click();
  const row = rows.nth(index);
  await row.getByLabel('字段').selectOption(field);
  // Selecting a field replaces the row's value control.  Confirm the React
  // update before callers address the model input rendered by it.
  await assertValue(row.getByLabel('字段'), field);
  return row;
}

/** Open the editable model picker and return its input and catalog container. */
export async function openCatalogModelPicker(row: Locator): Promise<Locator> {
  const picker = row.locator('.typed-filter-model-picker');
  await assertVisible(picker);
  await picker.getByRole('combobox').click();
  const catalog = picker.getByRole('dialog', { name: '模型目录', exact: true });
  await assertVisible(catalog);
  return picker;
}

export function catalogModelSearch(picker: Locator): Locator {
  return picker.getByRole('combobox');
}

export async function applyUsageTypedFilter(
  page: Page,
  field: string,
  setValue: (row: Locator, dialog: Locator) => Promise<void>,
  parameter: string,
  expectedValue: string,
): Promise<void> {
  const dialog = await openTypedFilterDialog(usageFilterBuilder(page));
  const row = await addTypedFilterCondition(dialog, field);
  await setValue(row, dialog);
  const responsePromise = page.waitForResponse((response) => {
    if (!response.url().includes('/internal/v1/usage-analysis?')) return false;
    const url = new URL(response.url());
    // Lock the primary overview read: the output_rate sample carries the same
    // filter parameters but only a zero placeholder summary.
    if (url.searchParams.get('projection') !== 'overview') return false;
    return url.searchParams.get(parameter) === expectedValue;
  });
  await dialog.getByRole('button', { name: '应用筛选', exact: true }).click();
  const response = await responsePromise;
  assert.equal(response.status(), 200);
  await page.getByRole('tab', { name: '总览', exact: true }).click();
  await assertUsageTotalTokens(page, response);
}

export async function clearUsageFilters(page: Page): Promise<void> {
  const builder = usageFilterBuilder(page);
  // Clear lives in the builder actions above the dialog and only renders
  // while a filter is active; the dialog itself no longer offers it.
  const clear = builder.getByRole('button', { name: '清除', exact: true });
  await assertVisible(clear);
  // The token assertion reads the overview summary, so make overview the
  // visible tab before clearing; its refetch is then the observed response.
  await page.getByRole('tab', { name: '总览', exact: true }).click();
  const responsePromise = page.waitForResponse((response) => {
    if (!response.url().includes('/internal/v1/usage-analysis?')) return false;
    const query = new URL(response.url()).searchParams;
    if (query.get('projection') !== 'overview') return false;
    return !query.has('model') && !query.has('key_id') && !query.has('upstream_account_id') && !query.has('status');
  });
  await clear.click();
  const response = await responsePromise;
  assert.equal(response.status(), 200);
  await assertUsageTotalTokens(page, response);
  await assertNoCount(builder.getByRole('button', { name: '清除', exact: true }));
}

export function usageDimension(page: Page, heading: string) {
  return page.locator('.usage-dimension').filter({ hasText: heading }).first();
}

export function requireStrictUsageObservation(world: DogfoodWorld) {
  const observation = strictUsageObservations.get(world);
  assert.ok(observation, 'strict usage fixture observation is missing');
  return observation;
}

export interface StrictUsageExpectation {
  /** Primary section of the visible tab; never the output_rate sample. */
  section: string;
  parameter?: string;
  value?: string;
}

export async function nextStrictUsageUrl(observation: StrictUsageObservation, previousCount: number, expectation: StrictUsageExpectation) {
  let matched = '';
  await eventually(
    () => {
      const candidate = observation.requestUrls.slice(previousCount).find((raw) => {
        const url = new URL(raw);
        if (url.searchParams.get('projection') !== expectation.section) return false;
        return expectation.parameter === undefined || url.searchParams.get(expectation.parameter) === expectation.value;
      });
      assert.ok(candidate, `recorded after #${previousCount}: ${JSON.stringify(observation.requestUrls.slice(previousCount))}`);
      matched = candidate;
    },
    10_000,
    `strict usage fixture did not receive the projection=${expectation.section} request`,
  );
  return new URL(matched);
}

/** Primary section refetched by the currently visible usage tab. */
async function currentUsagePrimarySection(page: Page): Promise<string> {
  const tabId = await page.locator('.usage-tabs [role="tab"][aria-selected="true"]').getAttribute('id');
  const tab = (tabId ?? 'usage-tab-overview').replace('usage-tab-', '');
  if (tab === 'trend') return 'trends';
  if (tab === 'dimensions') {
    // The picker mirrors the `dimensions` order in UsageAnalysis; only the
    // sessions dimension reads its own section.
    const pressed = page.locator('.usage-dimension-picker [aria-pressed="true"]');
    const index = await pressed.evaluate((element) => Array.prototype.indexOf.call(element.parentElement?.children ?? [], element));
    return index === 2 ? 'sessions' : 'dimensions';
  }
  return tab;
}

export async function clearStrictUsageFilters(world: DogfoodWorld, expectedTotalTokens: number) {
  const page = world.requirePage();
  const observation = requireStrictUsageObservation(world);
  const builder = usageFilterBuilder(page);
  // Clear lives in the builder actions above the dialog and only renders
  // while a filter is active; the dialog itself no longer offers it.
  const clear = builder.getByRole('button', { name: '清除', exact: true });
  await assertVisible(clear);
  const section = await currentUsagePrimarySection(page);
  const previousCount = observation.requestUrls.length;
  await clear.click();
  const requestUrl = await nextStrictUsageUrl(observation, previousCount, { section });
  assert.equal(requestUrl.searchParams.has('status'), false);
  assert.equal(requestUrl.searchParams.has('upstream_account_id'), false);
  assert.equal(requestUrl.searchParams.has('model'), false);
  assert.equal(requestUrl.searchParams.has('key_id'), false);
  assert.equal(requestUrl.searchParams.has('protocol'), false);
  assert.equal(requestUrl.searchParams.has('error_code'), false);
  await page.getByRole('tab', { name: /^(总览|Overview)$/ }).click();
  await assertExactText(metric(page, '总词元'), String(expectedTotalTokens));
}

export function usageMetrics(overrides: Record<string, unknown> = {}) {
  return {
    requests: 111_227,
    success: 111_226,
    failed: 1,
    input_tokens: 100_000_000,
    output_tokens: 111_227,
    cached_input_tokens: 0,
    cache_write_tokens: 0,
    generation_units: 0,
    avg_duration_ms: 18.5,
    p95_duration_ms: 25,
    costs: [{ currency: 'CNY', cost: '2.5' }, { currency: 'USD', cost: '1.25' }],
    ...overrides,
  };
}

export function localizationUsageFixture() {
  const bucketStart = Date.UTC(2026, 7, 16, 12);
  const summary = usageMetrics({ cached_input_tokens: 73, cache_write_tokens: 1_000_000_000_000, generation_units: 12_345 });
  return {
    from_created_at: bucketStart,
    to_created_at: bucketStart + 3_600_000 - 1,
    granularity: 'hour',
    time_zone: 'UTC',
    p95_is_approximate: true,
    p95_method: 'fixed_histogram_upper_bound_capped_60000ms',
    upstream_grouping: 'stable_account',
    summary,
    generation_units_by_modality: [{ modality: 'image', currency: 'USD', units: 12_345 }],
    generation_units_by_billing_unit: [{ billing_unit: 'image', currency: 'USD', units: 12_345 }],
    time_series: [{ bucket_start: bucketStart, ...summary }],
    by_model: [{ id: model, label: model, ...summary }],
    by_key: [{ id: runtime.requireSeed().clientKeyId, label: 'Browser E2E credential', ...summary }],
    by_session: [{ id: 'unlinked:browser-e2e', label: 'Unlinked', key_id: runtime.requireSeed().clientKeyId, key_alias: 'Browser E2E credential', unlinked: true, ...summary }],
    by_upstream: [{ id: runtime.requireSeed().upstreamId, label: runtime.requireSeed().upstreamName, ...summary }],
    by_protocol: [{ id: 'openai', label: 'openai', ...summary }],
    by_status: [
      { id: 'success', label: 'success', ...summary, requests: 111_226, success: 111_226, failed: 0 },
      { id: 'error', label: 'failed', ...usageMetrics({ requests: 1, success: 0, failed: 1 }) },
    ],
    errors: [{ id: 'http_429', label: 'http_429', ...usageMetrics({ requests: 1, success: 0, failed: 1 }) }],
    heatmap: [{ hour_of_week: 12, ...summary }],
  };
}

export function strictDimensionUsageFixture(query: URLSearchParams) {
  const seed = runtime.requireSeed();
  const status = query.get('status');
  const upstream = query.get('upstream_account_id');
  const errorCode = query.get('error_code');
  let requests = 17;
  let success = 12;
  let failed = 5;
  let statuses = [
    { id: 'success', label: 'success', ...dimensionUsageMetrics(12, 12, 0) },
    { id: 'error', label: 'failed', ...dimensionUsageMetrics(5, 0, 5) },
  ];
  let upstreams = [
    { id: seed.upstreamId, label: seed.upstreamName, ...dimensionUsageMetrics(11, 8, 3) },
    { id: 'unassigned', label: 'Unassigned', ...dimensionUsageMetrics(6, 4, 2) },
  ];
  if (status === 'error') {
    requests = 5; success = 0; failed = 5;
    statuses = [{ id: 'error', label: 'failed', ...dimensionUsageMetrics(5, 0, 5) }];
    upstreams = [
      { id: seed.upstreamId, label: seed.upstreamName, ...dimensionUsageMetrics(3, 0, 3) },
      { id: 'unassigned', label: 'Unassigned', ...dimensionUsageMetrics(2, 0, 2) },
    ];
  } else if (status === 'success') {
    requests = 12; success = 12; failed = 0;
    statuses = [{ id: 'success', label: 'success', ...dimensionUsageMetrics(12, 12, 0) }];
    upstreams = [
      { id: seed.upstreamId, label: seed.upstreamName, ...dimensionUsageMetrics(8, 8, 0) },
      { id: 'unassigned', label: 'Unassigned', ...dimensionUsageMetrics(4, 4, 0) },
    ];
  } else if (errorCode === 'strict_fixture_error') {
    requests = 5; success = 0; failed = 5;
    statuses = [{ id: 'error', label: 'failed', ...dimensionUsageMetrics(5, 0, 5) }];
    upstreams = [
      { id: seed.upstreamId, label: seed.upstreamName, ...dimensionUsageMetrics(3, 0, 3) },
      { id: 'unassigned', label: 'Unassigned', ...dimensionUsageMetrics(2, 0, 2) },
    ];
  } else if (errorCode) {
    requests = 0; success = 0; failed = 0;
    statuses = [];
    upstreams = [];
  } else if (upstream === 'unassigned') {
    requests = 6; success = 4; failed = 2;
    statuses = [
      { id: 'success', label: 'success', ...dimensionUsageMetrics(4, 4, 0) },
      { id: 'error', label: 'failed', ...dimensionUsageMetrics(2, 0, 2) },
    ];
    upstreams = [{ id: 'unassigned', label: 'Unassigned', ...dimensionUsageMetrics(6, 4, 2) }];
  } else if (upstream) {
    requests = 11; success = 8; failed = 3;
    statuses = [
      { id: 'success', label: 'success', ...dimensionUsageMetrics(8, 8, 0) },
      { id: 'error', label: 'failed', ...dimensionUsageMetrics(3, 0, 3) },
    ];
    upstreams = [{ id: seed.upstreamId, label: seed.upstreamName, ...dimensionUsageMetrics(11, 8, 3) }];
  }
  const summary = dimensionUsageMetrics(requests, success, failed);
  const from = Number(query.get('from_created_at'));
  const to = Number(query.get('to_created_at'));
  const bucketStart = Math.floor((Number.isSafeInteger(from) ? from : Date.now()) / 3_600_000) * 3_600_000;
  return {
    from_created_at: Number.isSafeInteger(from) ? from : bucketStart,
    to_created_at: Number.isSafeInteger(to) ? to : bucketStart + 3_600_000 - 1,
    granularity: 'hour',
    time_zone: 'UTC',
    p95_is_approximate: true,
    p95_method: 'fixed_histogram_upper_bound_capped_60000ms',
    upstream_grouping: 'stable_account',
    summary,
    time_series: [{ bucket_start: bucketStart, ...summary }],
    by_model: [{ id: model, label: model, ...summary }],
    by_key: [{ id: seed.clientKeyId, label: 'Browser E2E credential', ...summary }],
    by_session: [{ id: 'unlinked:browser-e2e', label: 'Unlinked', key_id: seed.clientKeyId, key_alias: 'Browser E2E credential', unlinked: true, ...summary }],
    by_upstream: upstreams,
    by_protocol: [{ id: 'openai', label: 'openai', ...summary }],
    by_status: statuses,
    errors: failed ? [{ id: 'strict_fixture_error', label: 'strict_fixture_error', ...dimensionUsageMetrics(failed, 0, failed) }] : [],
    heatmap: [{ hour_of_week: 12, ...summary }],
  };
}

export function dimensionUsageMetrics(requests: number, success: number, failed: number) {
  return usageMetrics({
    requests,
    success,
    failed,
    input_tokens: requests * 10,
    output_tokens: requests * 2,
    avg_duration_ms: requests ? 20 : null,
    p95_duration_ms: requests ? 40 : null,
    costs: requests ? [{ currency: 'USD', cost: (requests / 100).toFixed(2) }] : [],
  });
}

export function emptyUsageFixture() {
  const empty = usageMetrics({
    requests: 0,
    success: 0,
    failed: 0,
    input_tokens: 0,
    output_tokens: 0,
    avg_duration_ms: null,
    p95_duration_ms: null,
    costs: [],
  });
  return {
    from_created_at: Date.UTC(2026, 7, 16),
    to_created_at: Date.UTC(2026, 7, 16, 23, 59, 59, 999),
    granularity: 'hour',
    time_zone: 'UTC',
    p95_is_approximate: true,
    p95_method: 'fixed_histogram_upper_bound_capped_60000ms',
    upstream_grouping: 'stable_account',
    summary: empty,
    time_series: [],
    by_model: [],
    by_key: [],
    by_session: [],
    by_upstream: [],
    by_protocol: [],
    by_status: [],
    errors: [],
    heatmap: [],
  };
}

export async function assertNoHorizontalOverflow(page: Page): Promise<void> {
  const layout = await page.evaluate(() => {
    const viewport = document.documentElement.clientWidth;
    const overflowers = Array.from(document.querySelectorAll<HTMLElement>('body *')).map((element) => {
      const bounds = element.getBoundingClientRect();
      return {
        element: `${element.tagName.toLowerCase()}${element.id ? `#${element.id}` : ''}${Array.from(element.classList).map((name) => `.${name}`).join('')}`,
        left: Math.round(bounds.left),
        right: Math.round(bounds.right),
        width: Math.round(bounds.width),
        scrollWidth: element.scrollWidth,
      };
    }).filter((item) => item.left < 0 || item.right > viewport || item.width > viewport).slice(0, 12);
    return {
      viewport,
      innerWidth: window.innerWidth,
      visualViewport: window.visualViewport?.width,
      mobile480: window.matchMedia('(width <= 480px)').matches,
      mobile900: window.matchMedia('(width <= 900px)').matches,
      document: document.documentElement.scrollWidth,
      overflowers,
    };
  });
  assert.ok(layout.document <= layout.viewport, JSON.stringify(layout, null, 2));
}
