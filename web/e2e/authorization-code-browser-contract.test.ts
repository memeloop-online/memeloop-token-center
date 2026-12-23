import { openProxyOptions } from './support/provider-proxy-options.js';
import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

test('plugin first OAuth start sends the chosen tenant group snapshot without individual proxy authority', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createIsolatedFixtureServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    const starts: Record<string, unknown>[] = [];
    await page.route('**/internal/v1/transport-proxy-groups**', async route => {
      assert.equal(route.request().method(), 'GET');
      const url = new URL(route.request().url());
      if (url.pathname.endsWith('/access')) return route.fulfill({ json: { can_manage: true } });
      assert.equal(url.searchParams.get('tenant_external_id'), 'fixture-a');
      return route.fulfill({ json: { items: [{ id: 'fixture-group', tenant_external_id: 'fixture-a', name: 'Shared network', version: 7, bound_account_count: 0, members: [{ id: 'fixture-member', label: 'Existing exit', scheme: 'socks5h', remote_dns: true, has_auth: true }] }] } });
    });
    await page.route('**/internal/v1/oauth/**', async route => {
      assert.ok(route.request().url().endsWith('/authorization-code/start'), 'no completion or token exchange before user login');
      starts.push(route.request().postDataJSON());
      return route.fulfill({ json: { login_url: 'https://login.example.invalid/authorize', session_token: 'fixture-session', expires_at: Date.now() + 600_000 } });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html?groups`);
    const start = page.getByRole('button', { name: '开始登录', exact: true });
    const singleProxy = await openProxyOptions(page);
    await singleProxy.check();
    await page.getByLabel(/^代理地址/).fill('socks5h://fixture-only@10.0.0.8:1080');
    await page.getByLabel('目标代理组', { exact: true }).selectOption('fixture-group');
    assert.equal(await singleProxy.isChecked(), false);
    assert.equal(await page.getByLabel(/^代理地址/).count(), 0);
    assert.equal(await start.isDisabled(), true);
    await page.getByLabel('起始出口', { exact: true }).selectOption('fixture-member');
    await start.click();
    await page.getByRole('link', { name: '打开授权页', exact: true }).waitFor();
    assert.equal(starts.length, 1);
    assert.equal(starts[0].tenant_external_id, 'fixture-a');
    assert.equal(starts[0].provider_driver, 'fixture-plugin');
    assert.deepEqual(starts[0].transport_proxy_group, { group_id: 'fixture-group', expected_group_version: 7, initial_member_id: 'fixture-member' });
    for (const field of ['proxy_url', 'proxy_network_scope', 'client', 'upstream_account_id']) assert.equal(field in starts[0], false);
    assert.doesNotMatch(await page.locator('body').innerText(), /fixture-only|fixture-session/);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth), false);
  } finally { await browser.close(); await server.close(); }
});

test('selected OAuth group fails closed during refresh and after exit removal, then scope change clears the draft', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createIsolatedFixtureServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    let groupReads = 0;
    let starts = 0;
    let releaseRefresh!: () => void;
    const refreshGate = new Promise<void>(resolve => { releaseRefresh = resolve; });
    await page.route('**/internal/v1/transport-proxy-groups**', async route => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith('/access')) return route.fulfill({ json: { can_manage: true } });
      if (url.searchParams.get('tenant_external_id') === 'fixture-b') return route.fulfill({ json: { items: [] } });
      groupReads++;
      if (groupReads === 2) await refreshGate;
      return route.fulfill({ json: { items: [{ id: 'fixture-group', tenant_external_id: 'fixture-a', name: 'Shared network', version: groupReads, bound_account_count: 0, members: [{ id: groupReads === 1 ? 'original-member' : 'replacement-member', label: 'Existing exit', scheme: 'socks5h', remote_dns: true, has_auth: false }] }] } });
    });
    await page.route('**/internal/v1/oauth/**', async route => { starts++; return route.fulfill({ status: 500, json: {} }); });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html?groups`);
    const start = page.getByRole('button', { name: '开始登录', exact: true });
    await openProxyOptions(page);
    await page.getByLabel('目标代理组', { exact: true }).selectOption('fixture-group');
    await page.getByLabel('起始出口', { exact: true }).selectOption('original-member');
    assert.equal(await start.isEnabled(), true);
    await page.getByRole('button', { name: '刷新配置', exact: true }).click();
    assert.equal(await page.getByLabel('目标代理组', { exact: true }).isDisabled(), true);
    assert.equal(await start.isDisabled(), true);
    releaseRefresh();
    await page.getByLabel('起始出口', { exact: true }).locator('option[value="replacement-member"]').waitFor({ state: 'attached' });
    assert.equal(await start.isDisabled(), true, 'removed selected exit never falls back to direct or a different exit');
    assert.equal(starts, 0);
    const nextGroups = page.waitForResponse(response => {
      const url = new URL(response.url());
      return url.pathname.endsWith('/transport-proxy-groups') && url.searchParams.get('tenant_external_id') === 'fixture-b';
    });
    await page.getByRole('button', { name: 'Switch scope', exact: true }).click();
    assert.equal((await nextGroups).ok(), true);
    await openProxyOptions(page);
    await page.getByLabel('目标代理组', { exact: true }).waitFor();
    assert.equal(await page.getByLabel('目标代理组', { exact: true }).inputValue(), '');
    assert.equal(await start.isEnabled(), true, 'new tenant has a separate direct draft');
    assert.equal(starts, 0);
  } finally { await browser.close(); await server.close(); }
});

test('plugin OAuth uses default client, full callback once, safe errors and isolated scope', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createIsolatedFixtureServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.context().grantPermissions(['clipboard-read', 'clipboard-write']);
    let starts = 0; let completes = 0; let reads = 0; let tokenCalls = 0; let continuations = 0;
    await page.route('**/internal/v1/upstreams', async route => {
      assert.equal(route.request().method(), 'GET'); reads++;
      return route.fulfill({ status: reads === 1 ? 503 : 200, json: [] });
    });
    await page.route('**/internal/v1/oauth/**', async route => {
      const body = route.request().postDataJSON();
      if (route.request().url().endsWith('/start')) {
        starts++; assert.equal(body.provider_driver, 'fixture-plugin'); assert.equal('client' in body, false);
        assert.equal(body.tenant_external_id, starts === 3 ? 'fixture-b' : 'fixture-a', 'reload restores the fixture’s initial tenant');
        if (starts <= 2) {
          assert.equal(body.proxy_url, 'socks5h://10.0.0.8:1080');
          assert.equal(body.proxy_network_scope, 'private');
        } else assert.equal('proxy_url' in body, false, 'direct login omits proxy fields after scope reset');
        if (starts === 1) return route.fulfill({ status: 409, json: { error: { message: 'default OAuth client configuration is not provisioned' } } });
        return route.fulfill({ json: { driver: 'fixture-plugin', login_url: 'https://login.example.invalid/authorize', session_token: 'fixture-session-secret', expires_at: Date.now() + 600_000, recovery_expires_at: Date.now() + 87_000_000 } });
      }
      assert.ok(route.request().url().endsWith('/complete')); completes++;
      if (body.callback_url === '') {
        continuations++;
        assert.equal(body.session_token, 'fixture-session-secret');
        assert.deepEqual(Object.keys(body).sort(), ['callback_url', 'session_token']);
        // Fixture mirrors the backend's no-code continuation: no token-endpoint dispatch.
        if (continuations === 1) return route.fulfill({ status: 409, json: { error: { message: 'no issued result yet' } } });
        return route.fulfill({ status: 201, json: { id: 'fixture-account', name: 'Fixture OAuth' } });
      }
      tokenCalls++;
      assert.equal(body.callback_url, 'http://localhost:8080/callback?code=fixture-code&state=fixture-state');
      if (completes === 2) return route.fulfill({ status: 201, json: { id: 'fixture-account', name: 'Fixture OAuth' } });
      if (completes === 3) return route.fulfill({ status: 202, json: { status: 'pending', retry_after_seconds: 5 } });
      return route.fulfill({ status: 502, json: { error: { message: 'must-not-display-sensitive-token' } } });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html`);
    const start = page.getByRole('button', { name: '开始登录', exact: true });
    assert.equal(await start.isEnabled(), true, 'plugin OAuth starts directly when the current network can reach the provider');
    await (await openProxyOptions(page)).check();
    const proxy = page.getByLabel(/^代理地址/);
    assert.equal(await start.isDisabled(), true);
    await proxy.fill('socks5h://10.0.0.8:1080');
    assert.equal(await start.isEnabled(), true);
    await start.click(); await page.getByRole('alert').waitFor();
    assert.equal(await page.getByRole('alert').innerText(), 'OAuth 客户端配置待管理员完成，请联系管理员。');
    await start.click(); await page.getByLabel('完整回调地址', { exact: true }).waitFor();
    const copyLogin = page.getByRole('button', { name: '复制登录地址', exact: true });
    const openLogin = page.getByRole('link', { name: '打开授权页', exact: true });
    assert.equal(await openLogin.getAttribute('href'), 'https://login.example.invalid/authorize');
    assert.equal(await openLogin.getAttribute('target'), '_blank');
    await copyLogin.click();
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), 'https://login.example.invalid/authorize');
    await page.getByLabel('完整回调地址', { exact: true }).fill('http://localhost:8080/callback?code=fixture-code&state=fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('alert').waitFor();
    assert.equal(completes, 1); assert.doesNotMatch(await page.locator('body').innerText(), /must-not-display|fixture-code|fixture-session-secret/);
    assert.match(await page.locator('body').innerText(), /可继续接入至/);
    assert.equal(await page.getByRole('button', { name: '完成授权', exact: true }).count(), 0);
    const artifacts = `${root}/e2e-artifacts/oauth-authorization-code`; await mkdir(artifacts, { recursive: true });
    await page.screenshot({ path: `${artifacts}/mobile-safe-error.png`, fullPage: true });
    await page.getByRole('button', { name: 'Switch scope' }).click();
    await start.waitFor();
    assert.equal(await (await openProxyOptions(page)).isChecked(), false, 'scope change resets the individual proxy');
    assert.equal(await page.getByLabel('完整回调地址', { exact: true }).count(), 0);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth), false);
    assert.equal(reads, 0, 'uncertain exchange does not automatically read or retry');
    await start.click();
    await page.getByLabel('完整回调地址', { exact: true }).fill('http://localhost:8080/callback?code=fixture-code&state=fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByText('账号已保存。重新读取账号列表即可查看。', { exact: true }).waitFor();
    assert.equal(reads, 1, 'successful account creation automatically refreshes the account list');
    assert.match(await page.locator('body').innerText(), /可继续接入至/);
    assert.equal(completes, 2);
    await page.getByRole('button', { name: '检查账号列表', exact: true }).click();
    await page.getByTestId('account-reads').filter({ hasText: '2' }).waitFor();
    assert.equal(completes, 2, 'retrying a failed list read never exchanges the code again');
    assert.equal(await page.getByRole('alert').count(), 0);
    await page.reload(); await start.click();
    await page.getByLabel('完整回调地址', { exact: true }).fill('http://localhost:8080/callback?code=fixture-code&state=fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByText('登录正在处理。请稍后查看账号列表。', { exact: true }).waitFor();
    assert.equal(reads, 2, 'pending exchange leaves account refresh to an explicit read-only check');
    assert.match(await page.locator('body').innerText(), /可继续接入至/);
    assert.equal(completes, 3);
    await page.getByRole('button', { name: '检查账号列表', exact: true }).click();
    await page.getByTestId('account-reads').filter({ hasText: '1' }).waitFor();
    assert.equal(completes, 3, 'checking a pending exchange never posts complete again');
    assert.equal(tokenCalls, 3);
    await page.clock.setFixedTime(new Date(Date.now() + 11 * 60_000));
    await page.getByRole('button', { name: '继续完成接入', exact: true }).click();
    await page.getByText('接入进度仍在确认中。请先检查账号列表，或在截止时间前再次继续。', { exact: true }).waitFor();
    assert.equal(tokenCalls, 3, 'unissued continuation must not call the token endpoint');
    assert.equal(continuations, 1, 'passing the initial ten-minute deadline does not destroy continuation state');
    await page.getByRole('button', { name: '继续完成接入', exact: true }).click();
    await page.getByText('账号已创建；可在上游列表查看状态和代理配置。', { exact: true }).waitFor();
    assert.equal(tokenCalls, 3, 'issued continuation must not exchange the original code again');
    assert.equal(continuations, 2);
    assert.equal(await page.getByRole('button', { name: '继续完成接入', exact: true }).count(), 0);
  } finally { await browser.close(); await server.close(); }
});

test('fragment-manual providers paste code#state into the same bounded once-only completion', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createIsolatedFixtureServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    let completes = 0;
    await page.route('**/internal/v1/upstreams', route => route.fulfill({ json: [] }));
    await page.route('**/internal/v1/oauth/**', async route => {
      const body = route.request().postDataJSON();
      if (route.request().url().endsWith('/start')) {
        return route.fulfill({ json: { driver: 'fixture-plugin', login_url: 'https://login.example.invalid/authorize', session_token: 'fixture-session-secret', expires_at: Date.now() + 600_000, recovery_expires_at: Date.now() + 87_000_000 } });
      }
      assert.ok(route.request().url().endsWith('/complete')); completes++;
      assert.equal(body.callback_url, 'fixture-code#fixture-state', 'the pasted code#state travels in the existing bounded field');
      assert.deepEqual(Object.keys(body).sort(), ['callback_url', 'session_token']);
      return route.fulfill({ status: 201, json: { id: 'fixture-account', name: 'Fixture OAuth' } });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html?fragment=1`);
    await page.getByRole('button', { name: '开始登录', exact: true }).click();
    const paste = page.getByLabel('提供商页面显示的授权码', { exact: true });
    await paste.waitFor();
    assert.equal(await page.getByLabel('完整回调地址', { exact: true }).count(), 0, 'fragment providers never ask for a callback URL');
    const finish = page.getByRole('button', { name: '完成授权', exact: true });
    assert.equal(await finish.isDisabled(), true);
    await paste.fill('code-only-without-state');
    assert.equal(await finish.isDisabled(), true, 'shape validation reuses the existing disabled protection');
    await paste.fill('fixture-code#fixture-state');
    assert.equal(await finish.isEnabled(), true);
    await finish.click();
    await page.getByText('账号已创建；可在上游列表查看状态和代理配置。', { exact: true }).waitFor();
    assert.equal(completes, 1);
    assert.doesNotMatch(await page.locator('body').innerText(), /fixture-code|fixture-session-secret/);
  } finally { await browser.close(); await server.close(); }
});

test('an exact pre-exchange fragment rejection keeps the same session paste-ready without replay', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createIsolatedFixtureServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    let starts = 0; let completes = 0; let continuations = 0;
    await page.route('**/internal/v1/upstreams', route => route.fulfill({ json: [] }));
    await page.route('**/internal/v1/oauth/**', async route => {
      const body = route.request().postDataJSON();
      if (route.request().url().endsWith('/start')) {
        starts++;
        return route.fulfill({ json: { driver: 'fixture-plugin', login_url: 'https://login.example.invalid/authorize', session_token: 'fixture-session-secret', expires_at: Date.now() + 600_000, recovery_expires_at: Date.now() + 87_000_000 } });
      }
      assert.ok(route.request().url().endsWith('/complete')); completes++;
      assert.equal(body.session_token, 'fixture-session-secret', 'the corrected paste reuses the same session');
      if (body.callback_url === '') { continuations++; return route.fulfill({ status: 409, json: { error: { message: 'no issued result yet' } } }); }
      if (body.callback_url === 'stale-code#stale-state') {
        return route.fulfill({ status: 400, json: { error: { code: 'invalid_request', message: 'invalid request: OAuth completion must be code#state' } } });
      }
      assert.equal(body.callback_url, 'fixture-code#fixture-state');
      return route.fulfill({ status: 201, json: { id: 'fixture-account', name: 'Fixture OAuth' } });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/authorization-code.html?fragment=1`);
    await page.getByRole('button', { name: '开始登录', exact: true }).click();
    const paste = page.getByLabel('提供商页面显示的授权码', { exact: true });
    await paste.fill('stale-code#stale-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('alert').waitFor();
    assert.match(await page.getByRole('alert').innerText(), /与本次登录会话不匹配/);
    assert.doesNotMatch(await page.getByRole('alert').innerText(), /拒绝|rejected|提供商未接受/);
    await paste.waitFor();
    assert.equal(await paste.inputValue(), '', 'the rejected paste secret is cleared');
    assert.equal(await page.getByRole('link', { name: '打开授权页', exact: true }).count(), 1, 'the original login link stays available');
    assert.equal(await page.getByRole('button', { name: '开始登录', exact: true }).count(), 0, 'no duplicate login is offered');
    await paste.fill('fixture-code#fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByText('账号已创建；可在上游列表查看状态和代理配置。', { exact: true }).waitFor();
    assert.equal(starts, 1); assert.equal(completes, 2); assert.equal(continuations, 0);
    assert.doesNotMatch(await page.locator('body').innerText(), /stale-code|fixture-code|fixture-session-secret/);
  } finally { await browser.close(); await server.close(); }
});
