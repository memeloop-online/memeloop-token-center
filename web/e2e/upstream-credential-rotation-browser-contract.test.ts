import assert from 'node:assert/strict';
import { editProviderAccount } from './support/provider-account-navigation.js';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';
import { isUpstreamModelCatalog } from '../src/operator/managedModelSync.js';
import { quotaBatchFixtureResponse } from './support/quota-batch.js';
import { builtinApiKeyCredential } from './fixtures/builtin-api-key-credential.js';

const labels = {
  'zh-CN': { details: '管理账号', manage: '账号设置与授权操作', rotate: '更换凭据', title: '更换 rotation@example.org 的凭据', back: '取消', close: '关闭', key: '新 API 密钥', submit: '保存', invalid: '请填写所有必填项，并检查标记出的字段。', failed: '未能确认替换结果。请检查网络和账号状态后再重试。', saved: '新凭据已保存。系统后续将使用新凭据连接此账号。', settings: '编辑 rotation@example.org', permission: '没有替换此账号凭据的权限。请联系管理员确认租户范围和提供商管理权限。', old: '旧密钥或令牌仍在提供商处有效', oauth: 'OAuth 授权令牌', token: '访问令牌', expiry: '到期时间' },
  en: { details: 'Manage account', manage: 'Account settings and authorization', rotate: 'Replace credential', title: 'Replace credential for rotation@example.org', back: 'Cancel', close: 'Close', key: 'New API key', submit: 'Save', invalid: 'Complete all required fields and check the highlighted fields.', failed: 'Could not confirm the replacement. Check the connection and account status before retrying.', saved: 'The new credential is saved. The system will use it for subsequent connections to this account.', settings: 'Edit rotation@example.org', permission: 'You do not have permission to replace this account’s credential. Ask an administrator to check the tenant scope and provider management permission.', old: 'The old key or token stays valid at the provider', oauth: 'OAuth token', token: 'Access token', expiry: 'Expiry' },
};

test('a blank direct HTTP API key creates a disabled account and first entry never enables it', { timeout: 120_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['zh-CN', 'en'] as const) {
      const zh = locale === 'zh-CN';
      const copy = labels[locale];
      const page = await browser.newPage({ viewport: { width: zh ? 390 : 1440, height: 1000 } });
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      const account = { id: 'pending-fixture', name: 'Pending connection', tenant_external_id: 'fixture-a', driver: 'http-json', auth_kind: 'api_key', connection_method: 'api_key', credential_generation: 0, credential_expires_at: null, status: 'disabled', can_rotate: true, can_refresh: false, can_reauthorize: false, route_count: 0, config: { base_url: 'https://provider.example.invalid' }, created_at: 1, updated_at: 1 };
      const provider = { id: account.driver, display_name: 'Fixture provider', source: 'builtin', protocols: ['openai'], modalities: ['text'], config_schema: { type: 'object', additionalProperties: false, required: ['base_url'], properties: { base_url: { type: 'string' } } }, credential_schema: { oneOf: [
        { title: 'No authentication', type: 'object', additionalProperties: false, required: ['type'], properties: { type: { const: 'none' } } },
        builtinApiKeyCredential,
        { ...builtinApiKeyCredential, title: 'API key through an account proxy', required: ['type', 'value', 'proxy_url'], properties: { ...builtinApiKeyCredential.properties, type: { const: 'api_key_proxy' }, proxy_url: { type: 'string', writeOnly: true } } },
      ] } };
      const writes: { method: string; path: string; body: Record<string, unknown> }[] = [];
      let releaseList!: () => void;
      const listGate = new Promise<void>(resolve => { releaseList = resolve; });
      let firstRefresh = true;
      await page.route('**/*', async route => {
        const request = route.request(); const url = new URL(request.url());
        assert.equal(url.origin, origin);
        if (!url.pathname.startsWith('/internal/')) return route.continue();
        if (request.method() !== 'GET') {
          writes.push({ method: request.method(), path: url.pathname, body: request.postDataJSON() });
          if (request.method() === 'POST' && url.pathname === '/internal/v1/upstreams') return route.fulfill({ status: 201, json: account });
          if (request.method() === 'PUT' && url.pathname === `/internal/v1/upstreams/${account.id}/credential`) {
            account.credential_generation = 1; account.updated_at = 2;
            return route.fulfill({ json: account });
          }
          return route.fulfill({ status: 400, json: {} });
        }
        if (url.pathname === '/internal/v1/provider-types') return route.fulfill({ json: [provider] });
        if (url.pathname === '/internal/v1/upstreams') {
          if (writes.length && firstRefresh) {
            firstRefresh = false;
            await listGate;
            if (zh) return route.fulfill({ status: 503, json: { error: { message: 'Fixture refresh failed' } } });
          }
          return route.fulfill({ json: writes.length ? [account] : [] });
        }
        if (url.pathname.endsWith('/models')) return route.fulfill({ json: { account_id: account.id, credential_generation: account.credential_generation, status: 'unknown', last_attempt_at: null, last_success_at: null, expires_at: null, error_code: null, models: [], disabled_models: [] } });
        return route.fulfill({ json: [] });
      });
      await page.goto(`${origin}/e2e/fixtures/authorization-code.html?full-page`);
      const create = page.locator('.create-journey');
      await create.locator('[data-workspace-toggle]').click();
      await create.locator('#root_name').fill(account.name);
      await create.locator('#root_config_base_url').fill(account.config.base_url);
      await create.getByText(zh ? '留空可先保存停用的账号' : 'Leave blank to save a disabled account', { exact: false }).waitFor();
      const key = create.locator('#root_credential_value');
      assert.equal(await key.getAttribute('required'), null);
      await key.fill('fixture-cleared-key'); await key.fill('');
      const detail = page.locator('.provider-detail-workspace');
      const pending = zh ? '已停用 · API 密钥待填写' : 'Disabled · API key needed';
      const form = page.locator('.upstream-credential-rotation');
      const invalid = form.getByRole('alert').filter({ hasText: copy.invalid });
      try {
        await Promise.all([
          page.waitForRequest(request => request.method() === 'GET' && new URL(request.url()).pathname === '/internal/v1/upstreams'),
          create.locator('button[type="submit"]').click(),
        ]);
        await detail.getByText(pending, { exact: true }).waitFor();
        await detail.getByRole('button', { name: zh ? '危险操作' : 'Danger zone', exact: true }).click();
        assert.equal(await detail.getByRole('button', { name: zh ? '删除' : 'Remove', exact: true }).isEnabled(), true,
          'a confirmed creation must release account actions before the directory refresh completes');
        if (zh) {
          await detail.getByRole('button', { name: '填写 API 密钥', exact: true }).click();
          await form.getByRole('button', { name: copy.submit, exact: true }).click();
          await invalid.waitFor();
        }
      } finally { releaseList(); }
      if (zh) {
        const failure = page.getByRole('alert').filter({ hasText: '账号已保存。重新读取列表即可查看。' });
        await failure.waitFor();
        assert.equal(await invalid.isVisible(), true, 'a late list failure preserves the new action error');
        const [retry] = await Promise.all([
          page.waitForResponse(response => response.request().method() === 'GET' && new URL(response.url()).pathname === '/internal/v1/upstreams'),
          failure.getByRole('button', { name: '重试', exact: true }).click(),
        ]);
        assert.equal(retry.status(), 200);
        await failure.waitFor({ state: 'detached' });
      }
      await page.locator('.mtc-resource-boundary[aria-busy="false"]').filter({ has: detail.or(form) }).waitFor();
      if (zh) {
        assert.equal(await invalid.isVisible(), true, 'a successful retry only clears directory feedback');
        await form.getByRole('button', { name: copy.back, exact: true }).click();
      }
      assert.deepEqual(writes, [{ method: 'POST', path: '/internal/v1/upstreams', body: {
        name: account.name, driver: account.driver, tenant_external_id: account.tenant_external_id, config: account.config, credential: { type: 'api_key', pending: true },
      } }]);
      await detail.getByRole('button', { name: zh ? '返回账号列表' : 'Back to account list', exact: true }).click();
      await page.locator('[data-resource-list-status-filter] button').click();
      await page.locator('.provider-directory-row').getByText(pending, { exact: true }).waitFor();
      await page.getByRole('button', { name: copy.details, exact: true }).click();
      const danger = detail.getByRole('button', { name: zh ? '危险操作' : 'Danger zone', exact: true });
      const enable = detail.getByRole('button', { name: zh ? '启用' : 'Enable', exact: true });
      await danger.click();
      assert.equal(await enable.isDisabled(), true);
      assert.equal(await detail.locator('[data-inline-edit-trigger]').count(), 0);
      await detail.getByRole('button', { name: zh ? '填写 API 密钥' : 'Add API key', exact: true }).click();
      await form.getByRole('heading', { name: zh ? `填写 ${account.name} 的 API 密钥` : `Add API key for ${account.name}`, exact: true }).waitFor();
      assert.equal(await form.getByRole('combobox').count(), 0);
      assert.equal(await form.locator('.secret-input input').count(), 1);
      assert.equal(await form.getByText(copy.old, { exact: false }).count(), 0);
      const save = form.getByRole('button', { name: copy.submit, exact: true });
      await save.click();
      await form.getByRole('alert').filter({ hasText: copy.invalid }).waitFor();
      assert.equal(writes.length, 1);
      await form.locator('.secret-input input').fill('fixture-first-key');
      await save.click();
      await detail.getByText(zh ? 'API 密钥已保存。账号仍处于停用状态' : 'API key saved. The account is still disabled', { exact: false }).waitFor();
      assert.equal(writes.length, 2);
      assert.equal(writes[1].method, 'PUT');
      assert.equal(writes[1].path, `/internal/v1/upstreams/${account.id}/credential`);
      const credential = writes[1].body.credential as Record<string, unknown>;
      assert.equal(credential.type, 'api_key');
      assert.equal(credential.value, 'fixture-first-key');
      assert.ok(Object.keys(credential).every(name => ['type', 'value', 'header', 'prefix'].includes(name)));
      assert.equal(await detail.getByText(pending, { exact: true }).count(), 0);
      assert.equal(await detail.locator('[data-inline-edit-trigger]').count(), 1);
      await detail.getByRole('button', { name: copy.rotate, exact: true }).waitFor();
      await danger.click();
      assert.equal(await enable.isEnabled(), true);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('rotation explains replacement, uses Fluent controls, restores its parent and validates only mocked credentials', { timeout: 120_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['zh-CN', 'en'] as const) {
      const copy = labels[locale];
      const page = await browser.newPage({ viewport: { width: 390, height: 1000 } });
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      const account = { id: 'rotation-fixture', name: 'rotation@example.org', tenant_external_id: 'fixture-a', driver: 'http-json', auth_kind: 'api_key', connection_method: 'api_key', credential_generation: 1, credential_expires_at: null, status: 'active', can_rotate: true, can_refresh: false, can_reauthorize: false, route_count: 0, config: { base_url: 'https://provider.example.invalid' }, created_at: 1, updated_at: 2 };
      const writes: { path: string; method: string; body: unknown; idempotency?: string }[] = [];
      let responseStatus = 503;
      await page.route('**/*', async route => {
        const request = route.request(); const url = new URL(request.url());
        assert.equal(url.origin, origin, 'the fixture must never contact a real provider');
        if (!url.pathname.startsWith('/internal/')) return route.continue();
        if (url.pathname.includes('monitoring') || url.pathname.includes('availability')) return route.fulfill({ status: 503, json: { error: { message: 'Fixture statistics unavailable' } } });
        if (request.method() === 'POST' && url.pathname === '/internal/v1/upstreams/quota/batch') return route.fulfill({ json: quotaBatchFixtureResponse(request.postDataJSON(), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }]) });
        if (request.method() !== 'GET') {
          writes.push({ path: url.pathname, method: request.method(), body: request.postDataJSON(), idempotency: request.headers()['idempotency-key'] });
          assert.equal(url.pathname, '/internal/v1/upstreams/rotation-fixture/credential');
          assert.equal(request.method(), 'PUT');
          if (responseStatus === 200) {
            account.credential_generation = 2;
            account.updated_at = 3;
            return route.fulfill({ json: account });
          }
          return route.fulfill({ status: responseStatus, json: { error: { message: 'must-not-expose-fixture-secret' } } });
        }
        if (url.pathname === '/internal/v1/upstreams') return route.fulfill({ json: [account] });
        if (url.pathname.endsWith('/models')) {
          assert.equal(url.pathname, `/internal/v1/upstreams/${account.id}/models`);
          assert.equal(url.searchParams.get('tenant_external_id'), account.tenant_external_id);
          const snapshot = { account_id: account.id, credential_generation: account.credential_generation, status: 'unknown', last_attempt_at: null, last_success_at: null, expires_at: null, error_code: null, models: [], disabled_models: [] };
          assert.ok(isUpstreamModelCatalog(snapshot), 'the fixture uses the actual catalog response contract');
          return route.fulfill({ json: snapshot });
        }
        if (url.pathname === '/internal/v1/provider-types') return route.fulfill({ json: [{ id: 'http-json', display_name: 'Fixture provider', source: 'builtin', protocols: ['openai'], modalities: ['text'], config_schema: { type: 'object', properties: { base_url: { type: 'string' } } }, credential_schema: { oneOf: [
          { title: 'API key', type: 'object', additionalProperties: false, required: ['type', 'value'], properties: { type: { const: 'api_key' }, value: { type: 'string', minLength: 1, writeOnly: true }, header: { type: 'string', default: 'authorization' }, prefix: { type: 'string', default: 'Bearer ' } } },
          { title: 'OAuth', type: 'object', additionalProperties: false, required: ['type', 'access_token'], properties: { type: { const: 'oauth' }, access_token: { type: 'string', minLength: 1, writeOnly: true }, refresh_token: { type: 'string', writeOnly: true }, expires_at: { type: 'integer' } } },
        ] } }] });
        return route.fulfill({ json: [] });
      });
      await page.goto(`${origin}/e2e/fixtures/authorization-code.html?full-page`);
      await page.getByRole('button', { name: copy.details, exact: true }).click();
      await page.getByRole('region', { name: copy.manage, exact: true }).waitFor();
      const trigger = page.getByRole('button', { name: copy.rotate, exact: true });
      await trigger.focus(); await page.keyboard.press('Enter');
      const form = page.locator('.upstream-credential-rotation');
      assert.equal(await page.locator('.provider-detail-workspace').count(), 0, 'rotation replaces the account workspace');
      await form.getByRole('heading', { name: copy.title, exact: true }).waitFor();
      assert.equal(await form.getByRole('heading', { name: copy.title }).evaluate(element => element === document.activeElement), true);
      await form.getByText(copy.old, { exact: false }).waitFor();
      assert.equal(await form.getByText(/providers:write/).count(), 0);
      assert.equal(await form.getByRole('checkbox').count(), 0, 'replacement requires no acknowledgement');
      assert.equal(await form.getByRole('button', { name: copy.submit, exact: true }).isDisabled(), false);
      for (const width of [390, 1440]) {
        await page.setViewportSize({ width, height: 1000 });
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        const buttonHeights = await form.locator('.journey-heading .fui-Button, .journey-actions .fui-Button').evaluateAll(buttons => buttons.map(button => button.getBoundingClientRect().height));
        assert.equal(new Set(buttonHeights).size, 1, `heights=${buttonHeights.join(',')} at width=${width}`);
        assert.ok(buttonHeights[0] >= (width <= 600 ? 44 : 40), `rotation close and action buttons share the journey touch target: heights=${buttonHeights.join(',')} at width=${width}`);
        assert.equal(await form.locator('.secret-input input').first().inputValue(), '', 'review screenshots contain no entered secret');
        const screenshotRoot = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
        await mkdir(screenshotRoot, { recursive: true });
        await page.screenshot({ path: `${screenshotRoot}/credential-rotation-${locale}-${width}.png`, fullPage: true });
      }
      const selector = form.getByRole('combobox');
      await selector.selectOption({ label: copy.oauth });
      await form.getByLabel(copy.token, { exact: false }).first().waitFor();
      assert.equal(await form.locator('.secret-input input').count(), 2);
      await form.getByLabel(copy.token, { exact: false }).first().fill('synthetic-stale-access-token');
      const expiry = form.getByLabel(copy.expiry, { exact: false });
      assert.equal(await expiry.evaluate(input => input.closest('.fui-Input') !== null && input.getAttribute('type') === 'number'), true, 'expiry uses the shared Fluent number input');
      await expiry.fill('1893456000000');
      await selector.selectOption({ index: 1 });
      const secret = form.locator('.secret-input input').first();
      await secret.press('Enter');
      await form.getByRole('alert').filter({ hasText: copy.invalid }).waitFor();
      assert.equal(writes.length, 0);
      await secret.fill('synthetic-rotation-secret');
      await form.getByLabel(locale === 'zh-CN' ? '认证请求头' : 'Authentication header', { exact: true }).fill('authorization');
      await form.getByLabel(locale === 'zh-CN' ? '认证前缀' : 'Authentication prefix', { exact: true }).fill('Bearer ');
      assert.ok(await secret.getAttribute('aria-describedby'));
      const describedBy = (await secret.getAttribute('aria-describedby'))!.split(' ');
      assert.equal(await page.evaluate(ids => ids.some(id => document.getElementById(id)?.textContent?.includes('API') || document.getElementById(id)?.textContent?.includes('provider') || document.getElementById(id)?.textContent?.includes('提供商')), describedBy), true);
      await form.getByRole('button', { name: copy.submit, exact: true }).click();
      await form.getByRole('alert').filter({ hasText: copy.failed }).waitFor();
      assert.equal(writes.length, 1, 'a valid key and Save submit once without acknowledgement');
      assert.equal(await form.getByRole('checkbox').count(), 0);
      assert.equal(await page.getByRole('dialog').count(), 0, 'replacement opens no confirmation dialog');
      assert.equal(await secret.inputValue(), 'synthetic-rotation-secret', 'failed saves preserve the draft');
      assert.deepEqual(writes[0].body, { credential: { type: 'api_key', value: 'synthetic-rotation-secret', header: 'authorization', prefix: 'Bearer ' } });
      assert.ok(writes[0].idempotency);
      assert.equal(await page.getByText('must-not-expose-fixture-secret').count(), 0);
      responseStatus = 403;
      await form.getByRole('button', { name: copy.submit }).click();
      await form.getByRole('alert').filter({ hasText: copy.permission }).waitFor();
      responseStatus = 200;
      await form.getByRole('button', { name: copy.submit }).click();
      await form.waitFor({ state: 'detached' });
      await page.getByText(copy.saved, { exact: true }).waitFor();
      assert.equal(await page.locator('.provider-directory-row').isVisible(), false);
      const catalog = page.locator('.provider-detail-workspace .provider-model-catalog');
      await catalog.getByText(locale === 'zh-CN' ? '待同步 · 0 个模型' : 'Ready to sync · 0 models', { exact: true }).waitFor();
      assert.equal(await catalog.getByRole('alert').count(), 0, 'a saved credential does not make a valid unsynced catalog a read failure');
      for (const width of [390, 1440]) {
        await page.setViewportSize({ width, height: 1000 });
        const screenshotRoot = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
        await page.screenshot({ path: `${screenshotRoot}/credential-rotation-saved-${locale}-${width}.png`, fullPage: true });
      }
      assert.equal(await trigger.isVisible(), true);
      assert.equal(await trigger.evaluate(element => element === document.activeElement), true);
      await trigger.click();
      assert.equal(await form.locator('.secret-input input').first().inputValue(), '', 'reopening never retains a submitted secret');
      await form.getByRole('button', { name: copy.close }).click();
      assert.equal(await trigger.isVisible(), true);
      await editProviderAccount(page, 'rotation-fixture');
      await trigger.click();
      await form.getByRole('button', { name: copy.back, exact: true }).focus(); await page.keyboard.press('Enter');
      await page.locator('.provider-detail-workspace').getByRole('heading', { name: 'rotation@example.org', exact: true }).waitFor();
      assert.equal(await trigger.evaluate(element => element === document.activeElement), true);
      assert.equal(await page.locator('.provider-detail-workspace').count(), 1, 'nested back returns only the account workspace');
      assert.equal(await page.locator('.provider-edit-workspace').count(), 0);
      assert.equal(writes.length, 3, 'back and close never write credentials or start OAuth');
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
