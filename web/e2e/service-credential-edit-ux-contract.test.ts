import assert from 'node:assert/strict';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test, { type TestContext } from 'node:test';

import { chromium } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

declare global {
  interface Window {
    credentialFixture: {
      calls: string[];
      requests: Array<{
        method: string;
        path: string;
        cache?: RequestCache;
        credentials?: RequestCredentials;
        referrerPolicy?: ReferrerPolicy;
        hasSignal: boolean;
        body?: string;
      }>;
      releaseIssue: (token: string) => void;
      releaseServiceEdit: (status: number) => void;
      releaseClientEdit: (status: number) => void;
      releaseRoutingResponse: (status: number) => void;
      releaseCredentialScopeA: () => void;
      releaseCredentialCursor: () => void;
      createdObjectUrls: string[];
      revokedObjectUrls: string[];
    };
  }
}

async function editFixturePage(context: TestContext, query: string) {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    context.skip('a local Chromium runtime is required');
    return undefined;
  }
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  context.after(() => server.close());
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  context.after(() => browser.close());
  const page = await browser.newPage();
  context.after(() => page.close());
  await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
  await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/operator-credential-workspace.html?${query}`);
  if (new URLSearchParams(query).has('suspended')) await page.locator('[data-resource-list-status-filter] button').click();
  await page.getByText('Existing service credential', { exact: true }).waitFor();
  return page;
}

test('service credential edit plan sends only changed sections through PATCH', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit');
  if (!page) return;
  const plans = await page.evaluate(async () => {
    const modulePath = '/src/operator/serviceCredentialScopes.ts';
    const { serviceCredentialUpdatePlan } = await import(modulePath);
    const current = { name: 'Existing service credential', scopes: ['keys:read'], tenant_external_id: 'tenant-a' };
    const globalCurrent = { ...current, tenant_external_id: null };
    return {
      unchanged: serviceCredentialUpdatePlan(current, { name: 'Existing service credential', scopes: ['keys:read'], tenant: 'tenant-a' }),
      nameOnly: serviceCredentialUpdatePlan(current, { name: '  统计报表集成  ', scopes: ['keys:read'], tenant: 'tenant-a' }),
      scopesOnly: serviceCredentialUpdatePlan(current, { name: 'Existing service credential', scopes: ['requests:read', 'keys:read', 'keys:read'], tenant: 'tenant-a' }),
      toGlobal: serviceCredentialUpdatePlan(current, { name: 'Existing service credential', scopes: ['keys:read'], tenant: '' }),
      toTenant: serviceCredentialUpdatePlan(globalCurrent, { name: 'Existing service credential', scopes: ['keys:read'], tenant: 'tenant-a' }),
      emptyName: serviceCredentialUpdatePlan(current, { name: '   ', scopes: ['keys:read'], tenant: 'tenant-a' }),
      emptyScopes: serviceCredentialUpdatePlan(current, { name: 'Existing service credential', scopes: [], tenant: 'tenant-a' }),
      unknownScope: serviceCredentialUpdatePlan(current, { name: 'Existing service credential', scopes: ['analytics:read'], tenant: 'tenant-a' }),
    };
  });
  assert.deepEqual(plans, {
    unchanged: { status: 'unchanged' },
    nameOnly: { status: 'ready', payload: { name: '统计报表集成' } },
    scopesOnly: { status: 'ready', payload: { scopes: ['requests:read', 'keys:read'] } },
    toGlobal: { status: 'ready', payload: { tenant_external_id: null } },
    toTenant: { status: 'ready', payload: { tenant_external_id: 'tenant-a' } },
    emptyName: { status: 'invalid' },
    emptyScopes: { status: 'invalid' },
    unknownScope: { status: 'invalid' },
  });
});

test('service credential edit panel shares the create form and saves through PATCH', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit');
  if (!page) return;
  const row = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  await row.getByRole('button', { name: '编辑', exact: true }).click();

  const form = page.locator('form.service-credential-create');
  const title = page.getByRole('heading', { name: /编辑服务凭据/ });
  await title.waitFor();
  const back = page.locator('.service-credential-edit-workspace > .journey-heading').getByRole('button', { name: '返回', exact: true });
  const [backBox, titleBox] = await Promise.all([back.boundingBox(), title.boundingBox()]);
  assert.ok(backBox && titleBox && backBox.x < titleBox.x, 'Back stays at the editor’s top-left in the shared journey heading');
  const name = form.getByRole('textbox', { name: '名称', exact: true });
  assert.equal(await name.inputValue(), 'Existing service credential');
  const tenant = form.getByRole('combobox', { name: '租户范围', exact: true });
  assert.equal(await tenant.inputValue(), 'tenant-a');
  const tenantOptions = await tenant.locator('option').allTextContents();
  assert.deepEqual(tenantOptions, ['全局范围', 'tenant-a', 'tenant-b'], 'the picker lists an explicit global option and the visible tenants');
  assert.equal(await form.getByRole('checkbox', { name: '读取客户端凭据 (keys:read)' }).isChecked(), true);
  assert.equal(await form.getByRole('checkbox', { name: '读取请求与用量 (requests:read)' }).isChecked(), false);
  const hints = await form.locator('.service-credential-scope-hint').allTextContents();
  assert.ok(hints.length > 20, 'the edit panel reuses the create scope selector with inline capability descriptions');

  await name.fill('统计报表集成');
  await form.getByRole('checkbox', { name: '读取请求与用量 (requests:read)' }).check();
  const artifacts = fileURLToPath(new URL('../e2e-artifacts/upstream-availability', import.meta.url));
  mkdirSync(artifacts, { recursive: true });
  for (const width of [1440, 390] as const) {
    await page.setViewportSize({ width, height: 900 });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'the open edit form has no horizontal overflow');
    await page.screenshot({ path: join(artifacts, `service-credential-edit-form-zh-CN-${width}.png`), fullPage: true });
  }
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByText('已更新 统计报表集成。', { exact: true }).waitFor();
  for (const width of [1440, 390] as const) {
    await page.setViewportSize({ width, height: 900 });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'the successful edit state has no horizontal overflow');
    await page.screenshot({ path: join(artifacts, `service-credential-edit-success-zh-CN-${width}.png`), fullPage: true });
  }
  const firstPatch = await page.evaluate(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').map((request) => JSON.parse(request.body ?? '{}')));
  assert.deepEqual(firstPatch, [{ name: '统计报表集成', scopes: ['keys:read', 'requests:read'] }], 'an untouched tenant binding is omitted so the server preserves it');
  await page.getByText('统计报表集成', { exact: true }).waitFor();

  await page.locator('.credential-compact-row', { hasText: '统计报表集成' }).getByRole('button', { name: '编辑', exact: true }).click();
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByText('没有需要保存的修改。', { exact: true }).waitFor();
  assert.equal(await page.evaluate(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').length), 1, 'an unchanged draft never issues a write');

  await tenant.selectOption({ label: '全局范围' });
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByText('已更新 统计报表集成。', { exact: true }).waitFor();
  const patches = await page.evaluate(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').map((request) => JSON.parse(request.body ?? '{}')));
  assert.deepEqual(patches.at(-1), { tenant_external_id: null }, 'selecting the global option sends an explicit null, never an inferred one');
  await page.locator('.credential-compact-row', { hasText: '统计报表集成' }).getByRole('button', { name: '编辑', exact: true }).click();
  await back.click();
  await page.getByRole('button', { name: '创建服务凭据表单', exact: true }).waitFor();
});

test('a pending service edit can return and a late result cannot close another edit', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&second-service&late-edit');
  if (!page) return;
  const firstRow = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  await firstRow.getByRole('button', { name: '编辑', exact: true }).click();
  const firstForm = page.locator('.service-credential-edit-workspace form.service-credential-create');
  await firstForm.getByRole('textbox', { name: '名称', exact: true }).fill('待保存的服务身份');
  await firstForm.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').length === 1);

  const back = page.locator('.service-credential-edit-workspace > .journey-heading').getByRole('button', { name: '返回', exact: true });
  assert.equal(await back.isEnabled(), true, 'a pending save must not disable the shared Back entry');
  await back.click();
  const secondRow = page.locator('.credential-compact-row', { hasText: 'Other service credential' });
  await secondRow.getByRole('button', { name: '编辑', exact: true }).click();
  const secondForm = page.locator('.service-credential-edit-workspace form.service-credential-create');
  const secondName = secondForm.getByRole('textbox', { name: '名称', exact: true });
  await secondName.fill('保留的新编辑草稿');
  const loadsBeforeRelease = await page.evaluate(() => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/service-tokens')).length);
  await page.evaluate(() => window.credentialFixture.releaseServiceEdit(200));
  await page.waitForFunction((count) => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/service-tokens')).length > count, loadsBeforeRelease);

  assert.equal(await secondForm.isVisible(), true, 'late success for service A cannot close service B');
  assert.equal(await secondName.inputValue(), '保留的新编辑草稿', 'late success for service A cannot replace service B’s draft');
  assert.equal(await page.getByText('已更新 待保存的服务身份。', { exact: true }).count(), 0, 'late success cannot publish into another editor');
  await back.click();
  await page.locator('.credential-compact-row', { hasText: '待保存的服务身份' }).getByRole('button', { name: '编辑', exact: true }).waitFor();
});

test('a late service edit refresh failure stays on the list and preserves a replacement draft', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&second-service&late-edit&fail-service-refresh');
  if (!page) return;
  const firstRow = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  await firstRow.getByRole('button', { name: '编辑', exact: true }).click();
  const firstForm = page.locator('.service-credential-edit-workspace form.service-credential-create');
  await firstForm.getByRole('textbox', { name: '名称', exact: true }).fill('待保存后刷新失败的服务身份');
  await firstForm.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').length === 1);
  await page.locator('.service-credential-edit-workspace > .journey-heading').getByRole('button', { name: '返回', exact: true }).click();

  const secondRow = page.locator('.credential-compact-row', { hasText: 'Other service credential' });
  await secondRow.getByRole('button', { name: '编辑', exact: true }).click();
  const secondForm = page.locator('.service-credential-edit-workspace form.service-credential-create');
  const replacementName = secondForm.getByRole('textbox', { name: '名称', exact: true });
  await replacementName.fill('保留的新编辑草稿');
  await page.evaluate(() => window.credentialFixture.releaseServiceEdit(200));

  const listError = page.locator('.management-layout > article').getByText('fixture service refresh failed', { exact: false });
  await listError.waitFor({ state: 'attached' });
  assert.equal(await secondForm.isVisible(), true, 'the late save and its failed list refresh cannot close the replacement editor');
  assert.equal(await replacementName.inputValue(), '保留的新编辑草稿', 'the failed refresh cannot replace the replacement draft');
  assert.equal(await secondForm.getByText('fixture service refresh failed', { exact: false }).count(), 0, 'the list refresh error does not become an error in the replacement editor');
  assert.equal(await page.getByText('已更新 待保存后刷新失败的服务身份。', { exact: true }).count(), 0, 'a returned editor does not publish completion into the replacement workspace');
});

test('a late service edit failure preserves a new create draft and one-time plaintext', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&late-edit');
  if (!page) return;
  const firstRow = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  await firstRow.getByRole('button', { name: '编辑', exact: true }).click();
  const firstForm = page.locator('.service-credential-edit-workspace form.service-credential-create');
  await firstForm.getByRole('textbox', { name: '名称', exact: true }).fill('待保存的服务身份');
  await firstForm.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').length === 1);
  const back = page.locator('.service-credential-edit-workspace > .journey-heading').getByRole('button', { name: '返回', exact: true });
  assert.equal(await back.isEnabled(), true);
  await back.click();

  await page.getByRole('button', { name: '创建服务凭据表单', exact: true }).click();
  const createForm = page.locator('form.service-credential-create');
  const createName = createForm.getByRole('textbox', { name: '名称', exact: true });
  await createName.fill('保留的新创建草稿');
  await createForm.getByRole('checkbox', { name: '读取请求与用量 (requests:read)' }).check();
  await createForm.getByRole('button', { name: '创建服务凭据', exact: true }).click();
  await page.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'POST' && request.path === '/internal/v1/service-tokens').length === 1);
  await page.evaluate(() => window.credentialFixture.releaseIssue('mts_service_secret_while_edit_pending'));
  await page.getByText('mts_service_secret_while_edit_pending', { exact: true }).waitFor();

  await page.evaluate(() => window.credentialFixture.releaseServiceEdit(503));
  await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  assert.equal(await createName.inputValue(), '保留的新创建草稿', 'late edit failure cannot reset the new create draft');
  assert.equal(await page.getByText('mts_service_secret_while_edit_pending', { exact: true }).isVisible(), true, 'late edit failure cannot clear the one-time plaintext');
  assert.equal(await page.getByText('fixture late service edit failed', { exact: false }).count(), 0, 'late edit failure cannot publish an error into the replacement form');
});

test('a transient service edit failure preserves the draft and retries the same PATCH', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&transient');
  if (!page) return;
  const row = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  await row.getByRole('button', { name: '编辑', exact: true }).click();
  const form = page.locator('form.service-credential-create');
  const name = form.getByRole('textbox', { name: '名称', exact: true });
  await name.fill('故障恢复后的统计集成');
  await form.getByRole('checkbox', { name: '读取请求与用量 (requests:read)' }).check();
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByRole('alert').getByText('fixture credential service temporarily unavailable', { exact: false }).waitFor();
  assert.equal(await name.inputValue(), '故障恢复后的统计集成', 'a 503 keeps the edited name in the open form');
  assert.equal(await form.getByRole('checkbox', { name: '读取请求与用量 (requests:read)' }).isChecked(), true, 'a 503 keeps the edited scopes');
  assert.equal(await page.locator('input[type="password"]').count(), 0, 'a server outage does not turn into a credential-login prompt');

  await page.evaluate(() => { document.documentElement.dataset.serviceEditAvailable = 'true'; });
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByText('已更新 故障恢复后的统计集成。', { exact: true }).waitFor();
  const patches = await page.evaluate(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').map((request) => JSON.parse(request.body ?? '{}')));
  assert.deepEqual(patches, [
    { name: '故障恢复后的统计集成', scopes: ['keys:read', 'requests:read'] },
    { name: '故障恢复后的统计集成', scopes: ['keys:read', 'requests:read'] },
  ], 'retry repeats the preserved draft without adding a tenant or another write');
});

test('a real 403 retires service credential write affordances with the capability boundary', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&forbidden');
  if (!page) return;
  const row = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  const edit = row.getByRole('button', { name: '编辑', exact: true });
  assert.equal(await edit.isEnabled(), true, 'a selected tenant alone no longer proves writability');
  await edit.click();
  const form = page.locator('form.service-credential-create');
  await form.getByRole('textbox', { name: '名称', exact: true }).fill('被拒绝的改名');
  await form.getByRole('button', { name: '保存修改', exact: true }).click();
  await page.getByRole('alert').getByText('当前凭据没有服务凭据写入权限', { exact: false }).waitFor();
  await page.getByRole('alert').getByText('fixture global service_tokens:write required', { exact: false }).waitFor();
  assert.equal(await form.getByRole('button', { name: '保存修改', exact: true }).isEnabled(), false, 'the open editor stops offering the denied save');
  await page.locator('.service-credential-edit-workspace > .journey-heading').getByRole('button', { name: '返回', exact: true }).click();
  assert.equal(await row.getByRole('button', { name: '编辑', exact: true }).isEnabled(), false, 'the observed 403 disables further edit affordances');
  assert.equal(await row.getByRole('button', { name: '轮换服务凭据', exact: true }).isEnabled(), false, 'the observed 403 disables other write affordances');
  assert.equal(await page.evaluate(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH').length), 1, 'the denial was one real attempt, not a loop');
});

test('a suspended service credential keeps Resume available without offering rotation', { timeout: 60_000 }, async (context) => {
  const page = await editFixturePage(context, 'scenario=service-edit&suspended');
  if (!page) return;
  const row = page.locator('.credential-compact-row', { hasText: 'Existing service credential' });
  assert.equal(await row.getByRole('button', { name: '轮换服务凭据', exact: true }).isEnabled(), false, 'the backend’s active-only rotation rule is represented before a request');
  assert.equal(await row.getByRole('button', { name: '启用服务凭据', exact: true }).isEnabled(), true, 'a credential-state restriction never latches a global write denial');
  assert.equal(await row.getByRole('button', { name: '编辑', exact: true }).isEnabled(), true, 'suspended credentials remain editable without reactivating them');
});
