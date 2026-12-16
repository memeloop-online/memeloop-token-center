import assert from 'node:assert/strict';
import { networkProxyCopy } from '../src/operator/NetworkProxyCopy.js';
import { editProviderAccount } from './support/provider-account-navigation.js';
import { quotaBatchFixtureResponse } from './support/quota-batch.js';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

declare global {
  interface Window {
    claudeCompletionFixture: { calls: number; aborted: boolean; hasSignal: boolean; release?: (success: boolean, error?: { message: string; code: string; authorization_code?: string; state?: string; session_token?: string }, status?: number) => void };
  }
}

for (const locale of ['zh-CN', 'en'] as const) test(`Claude reauthorization safely explains failures, locks completion and ignores abandoned responses (${locale})`, { timeout: 60_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const chinese = locale === 'zh-CN';
    const page = await browser.newPage();
    await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
    const account = { id: 'claude-reauthorization-fixture', name: 'Fixture Claude account', tenant_id: 'fixture-tenant-id', tenant_external_id: 'fixture-a', driver: 'anthropic-claude', auth_kind: 'oauth', connection_method: 'oauth', status: 'active', credential_generation: 2, credential_expires_at: null, created_at: 1, updated_at: 3, route_count: 0, config: {}, can_refresh: true, can_rotate: false, can_reauthorize: true, can_update_transport_proxy: false };
    let accountReads = 0;
    let starts = 0;
    await page.route('**/*', async route => {
      const request = route.request(); const url = new URL(request.url());
      if (url.origin !== origin) return route.abort();
      if (!url.pathname.startsWith('/internal/')) return route.continue();
      if (request.method() === 'GET') {
        if (url.pathname === '/internal/v1/provider-types') return route.fulfill({ json: [{ id: 'anthropic-claude', display_name: 'Fixture Claude', source: 'builtin', protocols: ['anthropic'], modalities: ['text'], config_schema: { type: 'object' }, credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } }, oauth_adapter: { flow_kind: 'claude_manual_pkce' } }] });
        if (url.pathname === '/internal/v1/upstreams') { accountReads++; return route.fulfill({ json: [account] }); }
        return route.fulfill({ json: [] });
      }
      if (url.pathname === '/internal/v1/upstreams/quota/batch') return route.fulfill({ json: quotaBatchFixtureResponse(request.postDataJSON(), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }]) });
      assert.equal(url.pathname, '/internal/v1/oauth/claude/start');
      assert.equal(request.method(), 'POST');
      assert.equal(request.postDataJSON().upstream_account_id, account.id);
      starts++;
      return route.fulfill({ json: { session_token: 'synthetic-claude-session', login_url: `${origin}/mock-provider`, expires_at: Date.now() + 600_000 } });
    });
    await page.goto(`${origin}/e2e/fixtures/authorization-code.html?full-page`);
    await editProviderAccount(page, account.id);
    const reauthorize = page.getByRole('button', { name: chinese ? '重新授权' : 'Authorize again', exact: true });
    await reauthorize.click();
    assert.equal(await page.locator('.provider-detail-workspace').count(), 0, 'reauthorization has no mounted parallel account details');
    await page.evaluate(account => {
      const previous = window.fetch;
      const state = window.claudeCompletionFixture = { calls: 0, aborted: false, hasSignal: false } as Window['claudeCompletionFixture'];
      window.fetch = async (input, init) => {
        const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
        if (url.pathname !== '/internal/v1/oauth/claude/complete') return previous(input, init);
        state.calls++;
        state.hasSignal = Boolean(init?.signal);
        init?.signal?.addEventListener('abort', () => { state.aborted = true; }, { once: true });
        return new Promise<Response>(resolve => {
          state.release = (success, error, status = 400) => resolve(new Response(JSON.stringify(success ? { ...account, credential_generation: 3 } : { error }), { status: success ? 200 : status }));
        });
      };
    }, account);
    const workspace = page.locator('.provider-reauthorization-workspace');
    const complete = workspace.getByRole('button', { name: chinese ? '完成授权' : 'Complete authorization', exact: true });
    const code = workspace.locator('.manual-authorization input');
    const start = workspace.getByRole('button', { name: chinese ? '开始登录' : 'Start login', exact: true });
    const close = workspace.getByRole('button', { name: chinese ? '关闭' : 'Close', exact: true });
    const accountHeading = page.locator('.provider-detail-workspace').getByRole('heading', { name: 'Fixture Claude account', exact: true });
    const mismatch = chinese
      ? '授权结果与本次登录会话不匹配。请从本次提供商登录页面重新复制完整的授权结果；若已无法获取，请关闭并重新打开授权表单开始登录。'
      : 'The authorization result does not match this login session. Copy the complete result from this provider login again; if it is no longer available, close and reopen the authorization form to start login again.';
    const unknown = chinese
      ? '授权结果暂时无法确认。请关闭表单并检查账号状态；如仍需授权，重新打开表单后重试或重新开始登录。'
      : 'The authorization result cannot be confirmed yet. Close the form and check the account status; if authorization is still needed, reopen the form to retry or start login again.';
    const knownFailure = { message: 'invalid request: OAuth state did not match', code: 'invalid_request', authorization_code: 'synthetic-error-code-canary', state: 'synthetic-error-state-canary', session_token: 'synthetic-error-token-canary' };
    const unknownFailure = { ...knownFailure, message: 'synthetic-error-message-canary code=synthetic-error-code-canary state=synthetic-error-state-canary session_token=synthetic-error-token-canary', code: 'synthetic-error-code-canary' };
    await start.click();
    await code.fill('synthetic-code#synthetic-state');
    await complete.evaluate(button => { (button as HTMLButtonElement).click(); (button as HTMLButtonElement).click(); });
    await page.waitForFunction(() => window.claudeCompletionFixture.calls > 0);
    assert.equal(await page.evaluate(() => window.claudeCompletionFixture.calls), 1);
    assert.equal(await complete.isDisabled(), true);
    assert.equal(await code.isDisabled(), true);
    await page.evaluate(error => window.claudeCompletionFixture.release?.(false, error), knownFailure);
    await workspace.getByText(mismatch, { exact: true }).waitFor();
    assert.equal(await workspace.getByRole('alert').innerText(), mismatch);
    assert.doesNotMatch(await page.locator('body').innerHTML(), /synthetic-error-(?:message|code|state|token)-canary|invalid request: OAuth state did not match/);
    assert.equal(await complete.isEnabled(), true);
    await complete.click();
    await page.waitForFunction(() => window.claudeCompletionFixture.calls === 2);
    await page.evaluate(error => window.claudeCompletionFixture.release?.(false, error, 409), unknownFailure);
    await workspace.getByText(unknown, { exact: true }).waitFor();
    assert.equal(await workspace.getByRole('alert').innerText(), unknown);
    assert.doesNotMatch(await page.locator('body').innerHTML(), /synthetic-error-(?:message|code|state|token)-canary/);
    assert.equal(await complete.isEnabled(), true);
    await complete.click();
    await page.waitForFunction(() => window.claudeCompletionFixture.calls === 3);
    await close.click();
    await workspace.waitFor({ state: 'detached' });
    await accountHeading.waitFor();
    assert.equal(await page.locator('.provider-detail-workspace').count(), 1, 'reauthorization returns to the account alone');
    assert.equal(await page.locator('.provider-edit-workspace').count(), 0);
    const readsBeforeLateResponse = accountReads;
    await page.evaluate(() => window.claudeCompletionFixture.release?.(true));
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(accountReads, readsBeforeLateResponse, 'an abandoned completion cannot refresh or navigate the parent');
    assert.equal(await accountHeading.count(), 1);
    assert.equal(await page.evaluate(() => window.claudeCompletionFixture.aborted && window.claudeCompletionFixture.hasSignal), true);
    await reauthorize.click();
    await start.click();
    await code.fill('synthetic-next-code#synthetic-state');
    await complete.click();
    await page.waitForFunction(() => window.claudeCompletionFixture.calls === 4);
    await close.click();
    await workspace.waitFor({ state: 'detached' });
    await accountHeading.waitFor();
    await reauthorize.click();
    await workspace.waitFor();
    await page.evaluate(error => window.claudeCompletionFixture.release?.(false, error), knownFailure);
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await workspace.getByRole('alert').count(), 0, 'an abandoned failure cannot overwrite the reopened authorization workspace');
    assert.equal(accountReads, readsBeforeLateResponse, 'an abandoned failure cannot refresh the parent');
    assert.equal(await start.isEnabled(), true);
    assert.equal(await page.getByText(mismatch, { exact: true }).count(), 0);
    assert.doesNotMatch(await page.locator('body').innerHTML(), /synthetic-error-(?:message|code|state|token)-canary/);
    await start.click();
    await code.fill('synthetic-final-code#synthetic-state');
    await complete.click();
    await page.waitForFunction(() => window.claudeCompletionFixture.calls === 5);
    await page.evaluate(() => window.claudeCompletionFixture.release?.(true));
    await workspace.waitFor({ state: 'detached' });
    await accountHeading.waitFor();
    const accountWorkspace = page.locator('.provider-detail-workspace');
    const successNotice = accountWorkspace.getByText(chinese ? '已登录，账号授权已更新。' : 'Signed in. Account authorization updated.', { exact: true });
    await successNotice.waitFor();
    assert.equal(await successNotice.count(), 1);
    assert.equal(accountReads, readsBeforeLateResponse + 1);
    assert.equal(starts, 3, 'completion retries and abandoned responses never start another authorization session');
    const screenshotRoot = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
    await mkdir(screenshotRoot, { recursive: true });
    for (const width of [390, 1440]) {
      await page.setViewportSize({ width, height: 1000 });
      await page.screenshot({ path: `${screenshotRoot}/claude-reauthorization-saved-${locale}-${width}.png`, fullPage: true });
    }
  } finally { await browser.close(); await server.close(); }
});

test('reauthorization saves its proxy in place, copies device codes, polls automatically and returns one level', { timeout: 120_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['zh-CN', 'en'] as const) {
      const chinese = locale === 'zh-CN';
      const page = await browser.newPage({ viewport: { width: 390, height: 1000 } });
      await page.clock.install();
      await page.context().grantPermissions(['clipboard-read', 'clipboard-write']);
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      let account = { id: 'reauthorization-fixture', name: 'reauthorize@example.org', tenant_external_id: 'fixture-a', driver: 'openai-codex', auth_kind: 'oauth', connection_method: 'oauth', status: 'active', credential_generation: 2, credential_expires_at: null, created_at: 1, updated_at: 3, route_count: 0, config: { base_url: 'https://provider.example.invalid' }, can_reauthorize: true, can_update_transport_proxy: true, can_bind_transport_group: true, has_proxy: true, proxy_scheme: 'socks5h', proxy_remote_dns: true };
      let proxy = 'socks5h://10.0.0.8:1080';
      let selectionVersion = 0;
      let proxyId = 'exit-8';
      const selection = () => ({ configuration_revision: selectionVersion, account_id: account.id, tenant_external_id: account.tenant_external_id, selection_version: selectionVersion, binding_version: selectionVersion, credential_generation: account.credential_generation, account_updated_at: account.updated_at, desired: { mode: 'manual', proxy_id: proxyId, group_id: null, plugin_id: null, plugin_version: null, config: {} }, applied: { pending: false } });
      let pollCount = 0;
      let failPoll = true;
      let failStart = true;
      let expiredRecovery = false;
      const writes: { path: string; body: Record<string, unknown> }[] = [];
      await page.route('**/*', async route => {
        const request = route.request(); const url = new URL(request.url());
        assert.equal(url.origin, origin, 'no live OAuth or external account traffic');
        if (!url.pathname.startsWith('/internal/')) return route.continue();
        if (request.method() === 'GET') {
          if (url.pathname.includes('monitoring') || url.pathname.includes('availability')) return route.fulfill({ status: 503, json: { error: { message: 'Fixture statistics unavailable' } } });
          if (url.pathname === '/internal/v1/provider-types') return route.fulfill({ json: [{ id: 'openai-codex', display_name: 'Fixture Codex', source: 'builtin', protocols: ['openai'], modalities: ['text'], config_schema: { type: 'object', properties: { base_url: { type: 'string' } } }, credential_schema: { type: 'object', properties: { type: { const: 'oauth' } } }, oauth_adapter: { flow_kind: 'openai_device' } }] });
          if (url.pathname === '/internal/v1/upstreams') return route.fulfill({ json: [account] });
          if (url.pathname === '/internal/v1/transport-proxies') return route.fulfill({ json: { items: [8, 9].map(id => ({ id: `exit-${id}`, name: `Fixture exit ${id}`, version: 1, tenant_external_id: account.tenant_external_id, address: { scheme: 'socks5h', host: `10.0.0.${id}`, port: 1080, remote_dns: true, has_auth: false }, probe: { enabled: false, target_url: 'https://example.invalid/', interval_ms: 60000, attempts: 1 }, active_health: { status: 'unknown', checked_at: null, latency_ms: null, scope: 'process' }, created_at: 1, updated_at: 1 })) } });
          if (url.pathname === '/internal/v1/transport-proxy-groups') return route.fulfill({ json: { items: [] } });
          if (url.pathname === '/internal/v1/transport-proxy-strategies') return route.fulfill({ json: { items: [{ id: 'manual', version: '1', schema: { type: 'object', properties: {} }, default: {} }] } });
          if (url.pathname === `/internal/v1/upstreams/${account.id}/transport-proxy`) {
            assert.equal(url.searchParams.get('tenant_external_id'), account.tenant_external_id);
            const snapshot = selection();
            return route.fulfill({ json: { account_id: snapshot.account_id, credential_generation: snapshot.credential_generation, updated_at: snapshot.account_updated_at, proxy_url: proxy, selected_member_id: snapshot.desired.proxy_id, source: 'manual', configuration_state: 'applied', selection: snapshot } });
          }
          return route.fulfill({ json: [] });
        }
        if (url.pathname === '/internal/v1/upstreams/quota/batch') return route.fulfill({ json: quotaBatchFixtureResponse(request.postDataJSON(), [{ id: account.id, tenant: account.tenant_external_id, driver: account.driver }]) });
        const body = request.postDataJSON(); writes.push({ path: url.pathname, body });
        if (url.pathname.endsWith('/transport-proxy-selection')) {
          assert.equal(request.method(), 'PUT');
          assert.equal(url.pathname, '/internal/v1/upstreams/reauthorization-fixture/transport-proxy-selection');
          assert.deepEqual(body, { tenant_external_id: 'fixture-a', expected_selection_version: 0, expected_binding_version: 0, expected_credential_generation: 2, expected_updated_at: 3, mode: 'manual', proxy_id: 'exit-9', config: {} });
          proxy = 'socks5h://10.0.0.9:1080'; proxyId = 'exit-9'; selectionVersion++;
          account = { ...account, credential_generation: 3, updated_at: 4, can_bind_transport_group: chinese, can_update_transport_proxy: chinese };
          return route.fulfill({ status: 202, json: selection() });
        }
        assert.equal(request.method(), 'POST');
        if (url.pathname === '/internal/v1/oauth/codex/start') {
          assert.equal(body.upstream_account_id, account.id);
          assert.equal('proxy_url' in body, false, 'reauthorization uses the saved account proxy');
          if (failStart) { failStart = false; return route.fulfill({ status: 503, json: { error: { message: 'do-not-display-raw-proxy-address' } } }); }
          return route.fulfill({ json: { session_id: '00000000-0000-4000-8000-000000000001', session_token: 'synthetic-device-session', user_code: 'FIXTURE-CODE', verification_url: `${origin}/mock-provider`, poll_after_seconds: 5, expires_at: Date.now() + 600_000 } });
        }
        assert.equal(url.pathname, '/internal/v1/oauth/codex/poll');
        assert.deepEqual(body, { session_id: '00000000-0000-4000-8000-000000000001' });
        pollCount += 1;
        if (expiredRecovery) return route.fulfill({ status: 400, json: { error: { message: 'OAuth login expired or failed' } } });
        if (failPoll) { failPoll = false; return route.fulfill({ status: 503, json: { error: { message: 'do-not-display-raw-provider-error' } } }); }
        if (pollCount === 2) return route.fulfill({ status: 202, json: { status: 'pending', retry_after_seconds: 10 } });
        account = { ...account, credential_generation: 4, updated_at: 5, can_bind_transport_group: true, can_update_transport_proxy: true };
        return route.fulfill({ json: { ...account, can_bind_transport_group: undefined } });
      });
      await page.goto(`${origin}/e2e/fixtures/authorization-code.html?full-page`);
      await editProviderAccount(page, 'reauthorization-fixture');
      const reauthorize = page.getByRole('button', { name: chinese ? '重新授权' : 'Authorize again', exact: true });
      await reauthorize.click();
      const workspace = page.locator('.provider-reauthorization-workspace');
      assert.equal(await page.locator('.provider-detail-workspace').count(), 0);
      const screenshotRoot = fileURLToPath(new URL('../e2e-artifacts/ui-system/account-workspace', import.meta.url));
      await mkdir(screenshotRoot, { recursive: true });
      await page.screenshot({ path: `${screenshotRoot}/reauthorization-${locale}-390.png`, fullPage: true });
      const start = workspace.getByRole('button', { name: chinese ? '开始登录' : 'Start login', exact: true });
      assert.equal(writes.length, 0, 'opening an already-authorized account never starts OAuth');
      const networkCopy = networkProxyCopy(locale);
      const proxyInput = workspace.getByLabel(chinese ? /^固定出口\s*\*?$/ : /^Fixed exit\s*\*?$/);
      await proxyInput.selectOption('exit-9');
      assert.equal(await start.isDisabled(), true);
      await workspace.getByText(chinese ? '正在编辑网络代理。请先保存或取消代理编辑，再开始登录。' : 'You are editing the network proxy. Save or cancel proxy editing before starting login.', { exact: true }).waitFor();
      await workspace.getByRole('button', { name: networkCopy.savePolicy, exact: true }).click();
      await start.click({ trial: true });
      if (chinese) {
        await proxyInput.waitFor();
        assert.equal(await proxyInput.inputValue(), 'exit-9');
      } else {
        await workspace.locator('.network-proxy-policy-workspace').waitFor({ state: 'detached' });
        assert.equal(await workspace.locator('.provider-proxy-value input').count(), 0, 'revocation also removes the private URL editor');
      }
      assert.equal(await workspace.getByText(chinese ? '正在编辑网络代理。' : 'You are editing the network proxy.', { exact: false }).count(), 0, 'proxy editing hint clears once the proxy is saved');
      assert.equal(writes.filter(write => write.path.endsWith('/transport-proxy-selection')).length, 1, 'policy save is immediate and does not start login');
      await workspace.getByRole('button', { name: chinese ? '关闭' : 'Close', exact: true }).click();
      await page.locator('.provider-detail-workspace').getByRole('heading', { name: 'reauthorize@example.org', exact: true }).waitFor();
      assert.equal(await page.locator('.provider-detail-workspace').count(), 1);
      assert.equal(await page.locator('.provider-edit-workspace').count(), 0);
      await page.waitForFunction(() => document.activeElement?.getAttribute('data-reauthorization-trigger') === 'reauthorization-fixture');
      const returnedFocus = await reauthorize.evaluate(button => ({
        restored: button === document.activeElement,
        activeTag: document.activeElement?.tagName,
        activeClass: document.activeElement?.className,
        activeRole: document.activeElement?.getAttribute('role'),
        activeLabel: document.activeElement?.getAttribute('aria-label'),
        activeParent: document.activeElement?.parentElement?.className,
        activeAction: document.activeElement?.getAttribute('data-reauthorization-trigger'),
        targetAction: button.getAttribute('data-reauthorization-trigger'),
      }));
      assert.equal(returnedFocus.restored, true, `reauthorization return focus ${locale}: ${JSON.stringify(returnedFocus)}`);
      await page.screenshot({ path: `${screenshotRoot}/reauthorization-parent-${locale}-390.png`, fullPage: true });
      await reauthorize.click();
      await start.click();
      await workspace.getByText(chinese ? '未能获取登录会话。请检查此账号的网络代理和出口连接，然后重试。' : 'Could not obtain a login session. Check this account’s proxy and egress, then retry.').waitFor();
      assert.equal(await workspace.getByText('FIXTURE-CODE', { exact: true }).count(), 0);
      assert.equal(await workspace.getByText('do-not-display-raw-proxy-address').count(), 0);
      assert.equal(writes.filter(write => write.path.endsWith('/start')).length, 1, 'failed start does not implicitly retry');
      await start.click();
      await workspace.getByText('FIXTURE-CODE', { exact: true }).waitFor();
      const copyCode = workspace.getByRole('button', { name: chinese ? '复制设备验证码' : 'Copy device code', exact: true });
      await copyCode.focus(); await page.keyboard.press('Space');
      assert.equal(await page.evaluate(() => navigator.clipboard.readText()), 'FIXTURE-CODE');
      await page.evaluate("Object.defineProperty(navigator.clipboard, 'writeText', { configurable: true, value: () => Promise.reject(new Error('fixture-denied')) })");
      await copyCode.click();
      await workspace.getByText(chinese ? '复制失败，请选择验证码后手动复制。' : 'Copy failed. Select the device code and copy it manually.').waitFor();
      assert.equal(await workspace.getByRole('button', { name: chinese ? '检查授权结果' : 'Check authorization', exact: true }).count(), 0);
      for (const width of [390, 1440]) {
        await page.setViewportSize({ width, height: 1000 });
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        const heights = await workspace.locator('.oauth-login-link-actions .fui-Button, .device-code-actions .fui-Button').evaluateAll(buttons => buttons.map(button => button.getBoundingClientRect().height));
        assert.equal(new Set(heights).size, 1, 'copy code, copy login link, and open login link share button sizing');
      }
      const failed = page.waitForResponse(response => response.url().endsWith('/oauth/codex/poll'));
      await page.clock.fastForward(6_000); await failed;
      await workspace.getByText(chinese ? '当前网络出口暂时无法确认授权状态。系统会自动重试；请检查代理连接，不要重复开始登录。' : 'The current network connection cannot confirm authorization yet. The system will retry automatically; check the proxy connection and do not start another login.').waitFor();
      assert.equal(await workspace.getByText('do-not-display-raw-provider-error').count(), 0);
      assert.equal(pollCount, 1);
      const stored = await page.evaluate(() => sessionStorage.getItem('mtc-codex-device-recovery'));
      assert.ok(stored?.includes('00000000-0000-4000-8000-000000000001'));
      assert.ok(!stored?.includes('synthetic-device-session') && !stored?.includes('FIXTURE-CODE'), 'only a non-secret recovery reference is persisted');
      const pending = page.waitForResponse(response => response.url().endsWith('/oauth/codex/poll'));
      await page.reload(); await pending;
      await workspace.getByText(chinese ? '请在提供商页面完成登录；系统会自动检测结果并保存连接，无需手动检查。' : 'Finish signing in on the provider page. The system checks automatically and saves the connection; no manual check is needed.', { exact: true }).first().waitFor();
      await page.clock.fastForward(9_000); assert.equal(pollCount, 2);
      await page.clock.fastForward(1_000);
      await workspace.waitFor({ state: 'detached' });
      await page.getByText(chinese ? '已登录，账号授权已更新。' : 'Signed in. Account authorization updated.', { exact: true }).waitFor();
      await page.locator('.provider-detail-workspace').waitFor();
      await page.locator('.provider-detail-workspace .network-proxy-policy-workspace').waitFor();
      assert.equal(await page.locator('.provider-detail-workspace .provider-proxy-value').count(), 0, 'the same-version account listing restores policy access after a receipt without list permissions');
      assert.equal(await page.locator('.provider-directory-row').isVisible(), false);
      for (const width of [390, 1440]) {
        await page.setViewportSize({ width, height: 1000 });
        if (width === 390) {
          const titleLayout = await page.locator('.provider-detail-navigation h2').evaluate(heading => {
            const parent = heading.parentElement!;
            const title = heading.getBoundingClientRect();
            const container = parent.getBoundingClientRect();
            const action = heading.closest('.provider-detail-workspace')!.querySelector('nav button')!.getBoundingClientRect();
            const text = document.createRange();
            text.selectNodeContents(heading);
            return { titleWidth: title.width, containerWidth: container.width, titleLeft: title.left, titleTop: title.top, actionLeft: action.left, actionBottom: action.bottom, lines: text.getClientRects().length };
          });
          assert.ok(titleLayout.titleWidth <= titleLayout.containerWidth, 'the account name stays inside the narrow-screen workspace navigation');
          assert.ok(titleLayout.actionBottom <= titleLayout.titleTop + 1, 'the return action stays above the account name');
          assert.ok(titleLayout.actionLeft <= titleLayout.titleLeft + 1, 'the return action stays at the top left');
          assert.equal(titleLayout.lines, 1, 'the real reauthorization account name is not squeezed onto an orphan final-character line');
        }
        await page.screenshot({ path: `${screenshotRoot}/codex-reauthorization-saved-${locale}-${width}.png`, fullPage: true });
      }
      assert.equal(await page.evaluate(() => sessionStorage.getItem('mtc-codex-device-recovery')), null);
      assert.equal(writes.filter(write => write.path.endsWith('/start')).length, 2);
      assert.equal(pollCount, 3);
      await page.clock.fastForward(60_000); assert.equal(pollCount, 3, 'successful login stops polling');
      await reauthorize.click();
      await workspace.getByRole('button', { name: chinese ? '关闭' : 'Close', exact: true }).click();
      await page.waitForFunction(() => document.activeElement?.getAttribute('data-reauthorization-trigger') === 'reauthorization-fixture');
      assert.equal(await reauthorize.evaluate(element => element === document.activeElement), true);
      assert.equal(writes.filter(write => write.path.endsWith('/start')).length, 2, 'reopening and closing never repeats login');
      expiredRecovery = true;
      await page.evaluate(() => sessionStorage.setItem('mtc-codex-device-recovery', JSON.stringify({ session_id: '00000000-0000-4000-8000-000000000001', tenant: 'fixture-a', account_id: 'reauthorization-fixture', expires_at: Date.now() - 1000 })));
      await page.reload();
      await workspace.getByText(chinese ? '本次登录已过期。请返回登录设置后重新开始。' : 'This login expired. Return to login setup to start again.', { exact: true }).waitFor();
      const expiredPolls = pollCount;
      await page.clock.fastForward(60_000);
      assert.equal(pollCount, expiredPolls, 'an expired pending session stops status polling');
      assert.equal(writes.filter(write => write.path.endsWith('/start')).length, 2, 'expiry never starts another OAuth session');
      assert.equal(await page.evaluate(() => sessionStorage.getItem('mtc-codex-device-recovery')), null);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
