import { proxyCheckbox } from './support/provider-proxy-options.js';
import assert from 'node:assert/strict';
import { credentialProxySelection } from './fixtures/transport-proxy-entities.js';
import { editProviderAccount, manageProviderAccount } from './support/provider-account-navigation.js';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { authorizationJourneyCopy } from '../src/operator/authorizationJourneyCopy.js';
import { providerConnectionCopy } from '../src/operator/providerConnectionCopy.js';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';
import { isUpstreamModelCatalog } from '../src/operator/managedModelSync.js';
import { quotaBatchFixtureResponse } from './support/quota-batch.js';

const copy = {
  'zh-CN': {
    start: '开始登录', openAuthorization: '打开授权页', check: '检查授权结果', countdown: /秒后可检查/,
    method: '账户授权', reauthorize: '重新登录', backToSetup: '返回登录设置', reload: '重新读取账号列表',
    savedListUnavailable: '账号已保存。重新读取列表即可查看。',
    expired: '本次登录已过期。请返回登录设置后重新开始。',
    hint: '请在 Kimi 页面完成确认，系统会自动检测授权结果。', validUntil: /有效期至/,
    security: '在 Kimi 页面确认本次登录', openaiSecurity: /在 OpenAI 页面确认本次登录/,
  },
  en: {
    start: 'Start login', openAuthorization: 'Open authorization', check: 'Check authorization', countdown: /Check in \d+s/,
    method: 'Account authorization', reauthorize: 'Sign in again', backToSetup: 'Back to login setup', reload: 'Reload account list',
    savedListUnavailable: 'Account saved. Reload the list to view it.',
    expired: 'This login expired. Return to login setup to start again.',
    hint: 'Confirm on Kimi. The system checks authorization automatically.', validUntil: /Valid until/,
    security: 'Confirm this login on Kimi', openaiSecurity: /Confirm this login on OpenAI/,
  },
} as const;

test('Kimi display-name editing saves metadata alone and keeps unknown identity and connection state clear', { timeout: 180_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['zh-CN', 'en'] as const) {
      const page = await browser.newPage({ viewport: { width: 390, height: 1000 } });
      await page.addInitScript(value => { localStorage.setItem('mtc-locale', value); localStorage.setItem('mtc-theme', 'light'); }, locale);
      const chinese = locale === 'zh-CN';
      const text = providerConnectionCopy(locale);
      const config = { base_url: 'https://api.kimi.com/coding/', _transport_proxy_binding: { revision: 42 } };
      let account = { id: 'synthetic-kimi-rename', tenant_id: 'synthetic-tenant-a', tenant_external_id: 'fixture-a', driver: 'kimi-oauth', name: 'My Kimi', auth_kind: 'oauth', connection_method: 'oauth', status: 'active', credential_generation: 3, credential_expires_at: 1, created_at: 1, updated_at: 4, route_count: 2, config, can_reauthorize: true, can_refresh: true, can_rotate: false, can_update_transport_proxy: true, has_proxy: true, proxy_scheme: 'socks5h', proxy_remote_dns: true };
      const provider = { id: 'kimi-oauth', display_name: 'Kimi', source: 'builtin', protocols: ['anthropic'], modalities: ['text'], config_schema: {
        type: 'object', additionalProperties: false, required: ['base_url', 'network_scope', 'reservation_token_bounds'], properties: {
          base_url: { const: config.base_url, readOnly: true }, network_scope: { const: 'public', readOnly: true },
          reservation_token_bounds: { type: 'object', default: {}, additionalProperties: { type: 'integer', minimum: 1 } },
        },
      }, credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } }, oauth_adapter: { flow_kind: 'kimi_device' } };
      const writes: Record<string, unknown>[] = [];
      const staleAccount = { ...account };
      let staleRefreshes = 0;
      let privateReadsAfterRename = 0;
      const errors: string[] = [];
      page.on('pageerror', error => errors.push(error.message));
      let failNextSave = true;
      let holdNextSave = false;
      let releaseSave: (() => void) | undefined;
      await page.route('**/*', async route => {
        const request = route.request(), url = new URL(request.url());
        assert.equal(url.origin, origin, 'all requests stay in the synthetic fixture');
        if (!url.pathname.startsWith('/internal/')) return route.continue();
        if (request.method() === 'POST' && url.pathname === '/internal/v1/upstreams/quota/batch') return route.fulfill({ json: quotaBatchFixtureResponse(request.postDataJSON(), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }]) });
        if (request.method() !== 'GET') {
          assert.equal(request.method(), 'PUT', 'renaming never starts OAuth or refreshes authorization');
          assert.equal(url.pathname, '/internal/v1/upstreams/synthetic-kimi-rename');
          const body = request.postDataJSON();
          writes.push(body);
          assert.deepEqual(Object.keys(body).sort(), ['expected_updated_at', 'name', 'tenant_external_id']);
          assert.equal(body.tenant_external_id, 'fixture-a');
          assert.equal(body.expected_updated_at, account.updated_at);
          if (failNextSave) { failNextSave = false; return route.fulfill({ status: 409, json: { error: { message: 'Synthetic revision conflict' } } }); }
          const updated = { ...account, name: body.name, updated_at: account.updated_at + 1 };
          if (holdNextSave) await new Promise<void>(resolve => { releaseSave = resolve; });
          else account = updated;
          assert.deepEqual(updated.config, config);
          assert.equal(updated.credential_generation, 3);
          return route.fulfill({ json: { id: updated.id, name: updated.name, updated_at: updated.updated_at, tenant_id: updated.tenant_id, tenant_external_id: updated.tenant_external_id } });
        }
        if (url.pathname === '/internal/v1/provider-types') return route.fulfill({ json: [provider] });
        if (url.pathname === '/internal/v1/upstreams') {
          if (url.searchParams.get('tenant_external_id') === 'fixture-b') return route.fulfill({ json: [] });
          if (writes.length === 2 && staleRefreshes === 0) {
            staleRefreshes++;
            return route.fulfill({ json: [staleAccount] });
          }
          return route.fulfill({ json: [account] });
        }
        if (url.pathname.endsWith('/models')) {
          assert.equal(url.pathname, `/internal/v1/upstreams/${account.id}/models`);
          assert.equal(url.searchParams.get('tenant_external_id'), account.tenant_external_id);
          const snapshot = { account_id: account.id, credential_generation: account.credential_generation, status: 'unknown', last_attempt_at: null, last_success_at: null, expires_at: null, error_code: null, models: [], disabled_models: [] };
          assert.ok(isUpstreamModelCatalog(snapshot), 'the fixture uses the actual catalog response contract');
          return route.fulfill({ json: snapshot });
        }
        if (url.pathname === `/internal/v1/upstreams/${account.id}/transport-proxy`) {
          if (account.updated_at > staleAccount.updated_at) privateReadsAfterRename++;
          return route.fulfill({ json: { account_id: account.id, proxy_url: 'socks5h://10.0.0.15:1080', supported: true, updated_at: account.updated_at, credential_generation: account.credential_generation, selection: credentialProxySelection(account) } });
        }
        return route.fulfill({ json: [] });
      });
      await page.goto(`${origin}/e2e/fixtures/authorization-code.html?full-page&scope-controls&app-shell`);
      await page.locator('.app-context-bar').waitFor();
      const accountWorkspace = await manageProviderAccount(page, account.id);
      const configureProxy = accountWorkspace.getByRole('button', { name: chinese ? '配置网络代理' : 'Configure network proxy', exact: true });
      await configureProxy.waitFor();
      await accountWorkspace.getByRole('button', { name: copy[locale].reauthorize, exact: true }).click();
      const reauthorization = page.locator('.provider-reauthorization-workspace');
      await reauthorization.getByText('My Kimi', { exact: true }).waitFor();
      assert.equal(await reauthorization.getByLabel(chinese ? '连接名称' : 'Connection name', { exact: false }).count(), 0);
      await reauthorization.getByRole('button', { name: text.editDisplayName, exact: true }).click();
      assert.equal(await page.getByRole('dialog').count(), 0, 'opening settings before login does not discard an authorization session');
      assert.equal(writes.length, 0, 'reauthorization-to-settings navigation starts no OAuth request');
      const editor = page.locator('.provider-edit-workspace');
      await editor.getByText(text.editHint, { exact: true }).waitFor();
      await editor.getByText(text.providerIdentity, { exact: true }).waitFor();
      await editor.getByText(text.kimiIdentityUnavailable, { exact: true }).waitFor();
      const name = editor.getByLabel(text.displayName, { exact: false });
      const save = editor.locator('.rjsf > button[type="submit"]');
      for (const invalid of ['', 'x'.repeat(201)]) {
        await name.fill(invalid);
        await save.click();
        assert.equal(writes.length, 0, 'invalid display names never reach the API');
        await editor.locator('.schema-errors').waitFor();
        assert.equal(await editor.locator('.schema-errors li > code').first().innerText(), text.displayName, 'validation uses the localized schema title');
      }
      await name.fill('Kimi OAuth 0142');
      await editor.locator('.schema-errors').waitFor({ state: 'detached' });
      assert.equal(await editor.locator('.schema-field-error').count(), 0, 'correcting the name clears field validation before submission');
      assert.equal(writes.length, 0, 'correcting validation does not submit the draft');
      await editor.locator('.provider-model-catalog').getByText(chinese ? '待同步 · 0 个模型' : 'Ready to sync · 0 models', { exact: true }).waitFor();
      assert.equal(await editor.locator('.provider-model-catalog [role="alert"]').count(), 0, 'the unsynced catalog fixture has a valid response shape');
      await editor.locator('[data-workspace-toggle]').click();
      const discard = page.getByRole('dialog');
      await discard.waitFor();
      await discard.getByRole('button', { name: chinese ? '取消' : 'Cancel', exact: true }).click();
      await discard.waitFor({ state: 'detached' });
      assert.equal(await name.inputValue(), 'Kimi OAuth 0142', 'dirty confirmation retains the name draft');
      assert.deepEqual(await editor.locator('.rjsf fieldset.mtc-form-section > legend').allTextContents(),
        [text.identity, text.network, chinese ? '高级网络与用量设置' : 'Advanced network and usage settings', text.authentication, text.routing], 'the complete editor starts with account and connection, not the model catalog');
      assert.equal(await editor.evaluate(element => {
        const form = element.querySelector('.rjsf')!;
        const catalog = element.querySelector('.provider-model-catalog')!;
        const notes = element.querySelector('.upstream-notes-editor')!;
        return Boolean(form.compareDocumentPosition(catalog) & Node.DOCUMENT_POSITION_FOLLOWING)
          && Boolean(catalog.compareDocumentPosition(notes) & Node.DOCUMENT_POSITION_FOLLOWING);
      }), true, 'models and separately saved notes follow the account form in reading and keyboard order');
      for (const width of [320, 390, 1440]) for (const theme of ['light', 'dark']) {
        await page.setViewportSize({ width, height: 1000 });
        await page.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
        await page.waitForFunction(() => matchMedia('(min-width: 901px)').matches || document.querySelector('.app-sidebar')!.getBoundingClientRect().right <= 0);
        assert.equal(await editor.getByRole('button', { name: text.signInAgain, exact: true }).isEnabled(), true);
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        assert.equal(await editor.locator('button:visible').evaluateAll(buttons => buttons.every(button => {
          const bounds = button.getBoundingClientRect();
          return bounds.width > 0 && bounds.height >= 40 && bounds.left >= 0 && bounds.right <= innerWidth;
        })), true, 'all full-page buttons have usable targets and remain inside the viewport');
        const screenshots = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
        await mkdir(screenshots, { recursive: true });
        const actions = await editor.locator('button:visible').evaluateAll(buttons => buttons.map(button => ({
          label: button.textContent, disabled: (button as HTMLButtonElement).disabled,
          color: getComputedStyle(button).color, background: getComputedStyle(button).backgroundColor,
        })));
        await writeFile(`${screenshots}/kimi-rename-${locale}-${width}-${theme}.json`, JSON.stringify(actions, null, 2));
        await page.screenshot({ path: `${screenshots}/kimi-rename-${locale}-${width}-${theme}.png`, fullPage: true });
      }
      const rejectedSave = page.waitForResponse(response => response.request().method() === 'PUT' && response.status() === 409);
      await save.click(); await rejectedSave;
      await editor.getByText('Synthetic revision conflict', { exact: true }).waitFor();
      assert.equal(await name.inputValue(), 'Kimi OAuth 0142', 'a failed save retains the draft');
      const screenshots = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
      await page.screenshot({ path: `${screenshots}/kimi-save-conflict-${locale}.png`, fullPage: true });
      const staleList = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/upstreams' && response.request().method() === 'GET');
      await save.click();
      await staleList;
      const details = page.locator('.provider-detail-workspace');
      await details.getByRole('heading', { name: 'Kimi OAuth 0142', exact: true }).waitFor();
      assert.equal(await details.getByRole('heading', { name: 'My Kimi', exact: true }).count(), 0, 'a stale list refresh cannot replace the confirmed rename heading');
      await page.screenshot({ path: `${screenshots}/kimi-saved-heading-${locale}.png`, fullPage: true });
      assert.deepEqual(writes, [
        { name: 'Kimi OAuth 0142', tenant_external_id: 'fixture-a', expected_updated_at: 4 },
        { name: 'Kimi OAuth 0142', tenant_external_id: 'fixture-a', expected_updated_at: 4 },
      ]);
      await details.getByText(text.kimiIdentityUnavailable, { exact: true }).waitFor();
      assert.equal(await details.locator('.provider-account-identity time').getAttribute('datetime'), new Date(account.credential_expires_at).toISOString());
      assert.equal(staleRefreshes, 1);
      assert.equal(await configureProxy.count(), 0, 'an older directory revision cannot grant private proxy access after a rename');
      assert.equal(privateReadsAfterRename, 0);
      assert.equal(await details.getByText(chinese ? '访问令牌已过期' : 'Access token expired', { exact: true }).count(), 1, 'renaming preserves the expired access-token status');
      const edit = details.getByRole('button', { name: chinese ? '编辑' : 'Edit', exact: true });
      assert.equal(await edit.evaluate(button => document.activeElement === button), true, 'successful save returns focus to account editing');
      await details.getByRole('region', { name: chinese ? '账号设置与授权操作' : 'Account settings and authorization', exact: true }).waitFor();
      await details.getByRole('button', { name: copy[locale].reauthorize, exact: true }).click();
      await reauthorization.getByText('Kimi OAuth 0142', { exact: true }).waitFor();
      await reauthorization.getByRole('button', { name: text.editDisplayName, exact: true }).click();
      await editor.getByRole('heading', { name: new RegExp('Kimi OAuth 0142') }).waitFor();
      assert.equal(await name.inputValue(), 'Kimi OAuth 0142', 'reauthorization and settings reuse the confirmed account name');
      await page.screenshot({ path: `${screenshots}/kimi-reopened-heading-${locale}.png`, fullPage: true });
      await page.reload();
      await manageProviderAccount(page, account.id);
      await configureProxy.waitFor();
      await details.locator('.provider-proxy-value input').waitFor();
      assert.ok(privateReadsAfterRename > 0, 'the current account revision restores authorized proxy reads');
      await details.getByRole('button', { name: chinese ? '编辑' : 'Edit', exact: true }).click();
      await editor.getByRole('heading', { name: new RegExp('Kimi OAuth 0142') }).waitFor();
      await name.fill('Late old-scope name');
      holdNextSave = true;
      const started = page.waitForRequest(request => request.method() === 'PUT');
      await save.click(); await started;
      await page.getByRole('button', { name: 'Switch tenant', exact: true }).click();
      const completed = page.waitForResponse(response => response.request().method() === 'PUT');
      assert.ok(releaseSave); releaseSave(); await completed;
      assert.equal(await page.locator('.provider-edit-workspace').count(), 0, 'late save cannot reopen a previous-scope editor');
      assert.equal(await page.locator('.provider-detail-workspace').count(), 0, 'late save cannot restore a previous-scope account');
      assert.equal(await page.getByText(chinese ? '已更新 Late old-scope name' : 'Updated Late old-scope name', { exact: true }).count(), 0);
      assert.deepEqual(errors, []);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('Kimi device login is explicit, respects poll intervals and expiry, and preserves account identity and scope', { timeout: 120_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const url = `http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html?full-page&scope-controls`;
  const browser = await chromium.launch({ headless: true });
  const account = { id: 'original-kimi', tenant_external_id: 'fixture-a', driver: 'kimi-oauth', name: 'My Kimi', auth_kind: 'oauth', connection_method: 'oauth', status: 'active', credential_generation: 3, credential_expires_at: null, created_at: 1, updated_at: 4, route_count: 2, config: {}, can_reauthorize: true, has_proxy: false };
  const provider = { id: 'kimi-oauth', display_name: 'Kimi', source: 'builtin', protocols: ['anthropic'], modalities: ['text'], config_schema: { type: 'object' }, credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } }, oauth_adapter: { flow_kind: 'kimi_device' } };
  const initialTime = new Date('2026-09-14T12:00:00Z');
  async function open(options: { reauthorize?: boolean; locale?: keyof typeof copy; omitExpiry?: boolean; manageOnly?: boolean; expiredAuthorization?: boolean } = {}) {
    const locale = options.locale ?? 'zh-CN';
    const text = { ...copy[locale], start: options.reauthorize ? providerConnectionCopy(locale).signInAgain : copy[locale].start };
    const page = await browser.newPage({ viewport: { width: 390, height: 1000 } });
    const pageErrors: string[] = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    page.setDefaultTimeout(5_000);
    await page.clock.install({ time: initialTime });
    await page.addInitScript((value) => localStorage.setItem('mtc-locale', value), locale);
    const writes: { path: string; body: Record<string, unknown> }[] = [];
    const state = { saved: false, failList: false, polls: 0, holdStart: false, holdList: false, listReads: 0 };
    let releaseStart: (() => void) | undefined;
    let releaseList: (() => void) | undefined;
    await page.route('**/internal/v1/**', async route => {
      const request = route.request(), path = new URL(request.url()).pathname;
      if (request.method() === 'POST' && path === '/internal/v1/upstreams/quota/batch') return route.fulfill({ json: quotaBatchFixtureResponse(request.postDataJSON(), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }]) });
      if (request.method() !== 'GET') {
        assert.equal(request.method(), 'POST');
        assert.ok(['/internal/v1/oauth/kimi/start', '/internal/v1/oauth/kimi/poll'].includes(path), 'no approval, refresh, reset or other write is allowed');
        writes.push({ path, body: request.postDataJSON() });
        if (path.endsWith('/start')) {
          if (state.holdStart) await new Promise<void>(resolve => { releaseStart = resolve; });
          return route.fulfill({ json: { driver: 'kimi-oauth', verification_url: 'https://www.kimi.com/device?user_code=MOCK-KIMI', user_code: 'MOCK-KIMI', session_token: 'mock-kimi-session', ...(options.omitExpiry ? {} : { expires_at: initialTime.getTime() + 120_000 }), poll_after_seconds: 5, security_notice: 'only_continue_if_you_started_this_login' } });
        }
        state.polls += 1;
        assert.deepEqual(request.postDataJSON(), { session_token: 'mock-kimi-session' });
        if (state.polls === 1) return route.fulfill({ status: 202, json: { status: 'pending', retry_after_seconds: 10 } });
        state.saved = true;
        return route.fulfill({ status: options.reauthorize ? 200 : 201, json: account });
      }
      if (path === '/internal/v1/provider-types') return route.fulfill({ json: [provider] });
      if (path === '/internal/v1/upstreams') {
        state.listReads += 1;
        if (state.saved && state.holdList) await new Promise<void>(resolve => { releaseList = resolve; });
        return route.fulfill(state.saved && state.failList ? { status: 503, json: { error: { message: 'mock list read unavailable' } } } : { json: options.reauthorize || state.saved ? [{ ...account, credential_expires_at: options.expiredAuthorization && !state.saved ? initialTime.getTime() - 1000 : null }] : [] });
      }
      return route.fulfill({ json: [] });
    });
    await page.goto(url);
    if (options.manageOnly) return { page, pageErrors, writes, state, text, releaseStart: () => { assert.ok(releaseStart); releaseStart(); }, releaseList: () => { assert.ok(releaseList); releaseList(); } };
    if (options.reauthorize) {
      await editProviderAccount(page, 'original-kimi');
      await page.getByRole('button', { name: text.reauthorize, exact: true }).click();
    } else {
      await page.locator('.create-journey [data-workspace-toggle]').click();
      await page.locator('.authorization-form').waitFor();
      assert.equal(await page.getByRole('button', { name: text.method, exact: true }).count(), 0);
    }
    return { page, pageErrors, writes, state, text, releaseStart: () => { assert.ok(releaseStart); releaseStart(); }, releaseList: () => { assert.ok(releaseList); releaseList(); } };
  }
  try {
    // Prepare the cold fixture graph before the first timed navigation. The
    // browser still loads and runs the real providers page with its own clock.
    assert.ok(await server.transformRequest('/e2e/fixtures/authorization-code.tsx'));
    await server.waitForRequestsIdle();
    for (const locale of ['zh-CN', 'en'] as const) {
      const chinese = locale === 'zh-CN';
      const journey = await open({ locale, reauthorize: true, manageOnly: true, expiredAuthorization: true });
      const { page, pageErrors, writes, text } = journey;
      const row = page.locator('.provider-directory-row');
      const manage = row.getByRole('button', { name: chinese ? '管理账号' : 'Manage account', exact: true });
      await manage.waitFor();
      assert.equal(await manage.count(), 1);
      assert.equal(await row.getByRole('button', { name: /^(编辑|Edit|查看详情|View details)$/ }).count(), 0, 'the list has one account workspace entry');
      assert.equal(await row.getByText(chinese ? '访问令牌已过期' : 'Access token expired', { exact: true }).count(), 1);
      assert.equal(await row.locator('.status.ok').count(), 0, 'active does not imply valid authorization');
      await manage.click();
      const details = page.locator('.provider-detail-workspace');
      const edit = details.getByRole('button', { name: chinese ? '编辑' : 'Edit', exact: true });
      await edit.click();
      await page.locator('.provider-edit-workspace [data-workspace-toggle]').click();
      await details.waitFor();
      assert.equal(await edit.evaluate(button => document.activeElement === button), true, 'closing the editor returns focus inside the account workspace');
      await details.getByRole('button', { name: chinese ? '返回账号列表' : 'Back to account list', exact: true }).click();
      assert.equal(await details.count(), 0);
      assert.equal(await manage.evaluate(button => document.activeElement === button), true, 'back returns focus to the single list entry');
      assert.equal(await row.getByRole('button', { name: text.reauthorize, exact: true }).count(), 0, 'expiry alone does not require reauthorization');
      await manage.click();
      await details.getByRole('button', { name: text.reauthorize, exact: true }).click();
      const workspace = page.locator('.provider-reauthorization-workspace');
      const help = authorizationJourneyCopy(locale, 'kimi-oauth');
      await workspace.getByText(help.purpose, { exact: true }).waitFor();
      await workspace.locator('.provider-account-identity').getByText(help.identityHelp, { exact: true }).waitFor();
      assert.equal(await workspace.getByLabel(chinese ? '连接名称' : 'Connection name', { exact: false }).count(), 0);
      await workspace.getByText('My Kimi', { exact: true }).waitFor();
      await workspace.getByRole('button', { name: providerConnectionCopy(locale).editDisplayName, exact: true }).waitFor();
      await workspace.getByRole('button', { name: help.back, exact: true }).click();
      await details.waitFor();
      assert.equal(await details.getByRole('button', { name: text.reauthorize, exact: true }).evaluate(button => document.activeElement === button), true);
      assert.equal(await row.isVisible(), false, 'nested back returns to the account, with the directory inactive');
      assert.equal(writes.length, 0, 'navigation never starts login or changes routes');
      assert.deepEqual(pageErrors, [], 'unavailable non-critical statistics never crash account navigation');
      await page.close();
      const unknown = await open({ locale, reauthorize: true, manageOnly: true });
      await unknown.page.locator('.provider-directory-row').waitFor();
      assert.equal(await unknown.page.locator('.provider-directory-row .status.ok').count(), 0);
      assert.match(await unknown.page.locator('.provider-directory-row').innerText(), chinese ? /有效期未知/ : /expiry unknown/);
      await unknown.page.close();
    }
    for (const reauthorize of [false, true]) {
      const { page, writes, state, text, releaseList } = await open({ reauthorize });
      assert.equal(await page.getByRole('button', { name: text.start, exact: true }).isEnabled(), true, 'Kimi permits direct login without a proxy');
      if (reauthorize) {
        assert.equal(await page.getByRole('group', { name: '代理设置（可选）', exact: true }).count(), 0);
        assert.equal(await page.getByRole('checkbox', { name: '使用账号网络代理' }).count(), 0, 'reauthorization reuses the stored transport');
      } else {
        assert.equal(await (await proxyCheckbox(page)).isChecked(), false);
      }
      await page.getByRole('button', { name: text.start, exact: true }).click();
      await page.getByText('MOCK-KIMI', { exact: true }).waitFor();
      if (reauthorize) assert.equal(await page.getByRole('button', { name: providerConnectionCopy('zh-CN').editDisplayName, exact: true }).isDisabled(), true, 'active login cannot be discarded to rename');
      assert.deepEqual(writes[0].body, { tenant_external_id: 'fixture-a', account_name: reauthorize ? 'My Kimi' : 'Kimi', ...(reauthorize ? { upstream_account_id: 'original-kimi' } : {}) });
      const link = page.getByRole('link', { name: text.openAuthorization, exact: true });
      assert.equal(await link.getAttribute('href'), 'https://www.kimi.com/device?user_code=MOCK-KIMI');
      assert.equal(await link.getAttribute('target'), '_blank');
      assert.equal(await link.getAttribute('rel'), 'noopener noreferrer');
      assert.equal(await page.getByText(text.openaiSecurity).count(), 0, 'Kimi never shows Codex-specific copy');
      assert.match(await page.getByText(text.security, { exact: false }).first().textContent() ?? '', /Kimi/);
      await page.getByText(text.hint, { exact: false }).waitFor();
      assert.equal(await page.getByText(text.validUntil).count(), 1, 'an advertised expiry is shown as a local time');
      assert.equal(await page.getByRole('button', { name: text.check, exact: true }).count(), 0);
      const firstPoll = page.waitForResponse(response => response.url().endsWith('/oauth/kimi/poll'));
      await page.clock.fastForward(6_000);
      await firstPoll;
      await page.getByText('请在提供商页面完成登录；系统会自动检测结果并保存连接，无需手动检查。', { exact: true }).first().waitFor();
      assert.equal(state.polls, 1);
      await page.clock.fastForward(9_000);
      assert.equal(state.polls, 1, 'the server slow-down interval is honored');
      state.failList = true;
      await page.clock.fastForward(1_000);
      await page.getByText(text.savedListUnavailable, { exact: true }).waitFor();
      assert.equal(state.polls, 2); assert.equal(writes.filter(write => write.path.endsWith('/start')).length, 1);
      state.failList = false;
      state.holdList = true;
      const readsBeforeRetry = state.listReads;
      const retryRead = page.waitForRequest(request => new URL(request.url()).pathname === '/internal/v1/upstreams');
      await page.getByRole('button', { name: text.reload, exact: true }).click();
      await retryRead;
      assert.equal(await page.getByRole('button', { name: text.reload, exact: true }).isDisabled(), true, 'retry cannot queue duplicate reads');
      const picker = page.locator('.authorization-form .model-picker-trigger');
      if (reauthorize) assert.equal(await picker.count(), 0, 'reauthorization cannot switch providers');
      else assert.equal(await picker.isDisabled(), true, 'provider stays locked while the saved account list is loading');
      if (reauthorize) assert.equal(await page.locator('.authorization-form input[maxlength="200"]').count(), 0);
      else assert.equal(await page.locator('.authorization-form input[maxlength="200"]').isDisabled(), true);
      assert.equal(await page.getByRole('button', { name: text.start, exact: true }).isDisabled(), true);
      assert.equal(state.listReads, readsBeforeRetry + 1);
      state.holdList = false;
      releaseList();
      await page.getByRole('button', { name: text.reload, exact: true }).waitFor({ state: 'hidden' });
      assert.equal(state.polls, 2, 'list retry never exchanges credentials again');
      await page.close();
    }
    const expired = await open();
    await expired.page.getByRole('button', { name: expired.text.start, exact: true }).click();
    await expired.page.getByText('MOCK-KIMI', { exact: true }).waitFor();
    const screenshots = fileURLToPath(new URL('../e2e-artifacts/upstream-availability', import.meta.url)); await mkdir(screenshots, { recursive: true });
    for (const width of [390, 1440]) {
      await expired.page.setViewportSize({ width, height: 1000 });
      assert.equal(await expired.page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'no horizontal overflow');
      await expired.page.screenshot({ path: `${screenshots}/kimi-device-${width}.png` });
    }
    await expired.page.clock.fastForward(121_000);
    await expired.page.getByText(expired.text.expired, { exact: true }).waitFor();
    assert.equal(await expired.page.getByText('MOCK-KIMI', { exact: true }).count(), 0);
    assert.equal(await expired.page.getByRole('link', { name: expired.text.openAuthorization, exact: true }).count(), 0);
    await expired.page.getByRole('button', { name: expired.text.backToSetup, exact: true }).click();
    assert.equal(expired.writes.length, 1, 'returning to settings does not automatically start another login');
    await expired.page.close();
    const english = await open({ locale: 'en', omitExpiry: true });
    assert.equal(await (await proxyCheckbox(english.page, 'en')).isChecked(), false);
    await english.page.getByRole('button', { name: english.text.start, exact: true }).click();
    await english.page.getByText('MOCK-KIMI', { exact: true }).waitFor();
    await english.page.getByText(english.text.security, { exact: false }).first().waitFor();
    await english.page.getByText(english.text.hint, { exact: false }).waitFor();
    assert.equal(await english.page.getByText(english.text.validUntil).count(), 0, 'a missing expires_at never renders a validity time');
    assert.equal(await english.page.getByText(/Invalid Date/).count(), 0, 'a missing expires_at never renders an invalid date');
    assert.equal(english.state.polls, 0, 'poll_after_seconds is honored without an expiry');
    const englishFirstPoll = english.page.waitForResponse(response => response.url().endsWith('/oauth/kimi/poll'));
    await english.page.clock.fastForward(300_000);
    await englishFirstPoll;
    await english.page.getByText('Finish signing in on the provider page. The system checks automatically and saves the connection; no manual check is needed.', { exact: true }).first().waitFor();
    assert.equal(await english.page.getByText(english.text.expired).count(), 0, 'a missing expires_at never expires the login');
    assert.equal(await english.page.getByText('MOCK-KIMI', { exact: true }).count(), 1);
    await english.page.clock.fastForward(10_000);
    await english.page.getByText('Saved upstream connection My Kimi.', { exact: true }).waitFor();
    assert.equal(await english.page.locator('.create-journey').getAttribute('data-open'), 'false');
    await english.page.locator('#provider-details-original-kimi').waitFor();
    assert.equal(await english.page.getByText('Upstream original-kimi is ready', { exact: true }).count(), 0);
    assert.equal(english.state.polls, 2);
    await english.page.close();
    const englishExpired = await open({ locale: 'en' });
    await englishExpired.page.getByRole('button', { name: englishExpired.text.start, exact: true }).click();
    await englishExpired.page.getByText('MOCK-KIMI', { exact: true }).waitFor();
    await englishExpired.page.clock.fastForward(121_000);
    await englishExpired.page.getByText(englishExpired.text.expired, { exact: true }).waitFor();
    await englishExpired.page.getByRole('button', { name: englishExpired.text.backToSetup, exact: true }).click();
    await englishExpired.page.getByRole('button', { name: englishExpired.text.start, exact: true }).waitFor();
    assert.equal(englishExpired.writes.length, 1);
    await englishExpired.page.close();
    for (const scopeButton of ['Switch tenant', 'Switch credential']) {
      const scoped = await open(); scoped.state.holdStart = true;
      const started = scoped.page.waitForRequest(request => request.url().endsWith('/oauth/kimi/start'));
      await scoped.page.getByRole('button', { name: scoped.text.start, exact: true }).click(); await started;
      await scoped.page.getByRole('button', { name: scopeButton, exact: true }).click();
      const completed = scoped.page.waitForResponse(response => response.url().endsWith('/oauth/kimi/start'));
      scoped.releaseStart(); await completed;
      await scoped.page.locator('.create-journey [data-workspace-toggle]').click();
      await scoped.page.locator('.authorization-form').waitFor();
      assert.equal(await scoped.page.getByText('MOCK-KIMI', { exact: true }).count(), 0, 'late previous-scope login cannot restore a session');
      assert.equal(scoped.writes.length, 1);
      await scoped.page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
