import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

test('Antigravity reauthorization preserves the account and consumes identity-mismatched sessions without replay', { timeout: 60_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer!.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 1000 }, hasTouch: true });
    await page.clock.setFixedTime(new Date('2026-09-15T00:00:00Z'));
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    let starts = 0; let completes = 0; let reads = 0;
    const errors: string[] = []; page.on('pageerror', error => errors.push(error.message));
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (!url.pathname.startsWith('/internal/')) return route.continue();
      if (url.pathname === '/internal/v1/upstreams') {
        assert.equal(route.request().method(), 'GET'); reads++;
        return route.fulfill({ json: [] });
      }
      assert.equal(route.request().method(), 'POST');
      const body = route.request().postDataJSON();
      if (url.pathname.endsWith('/authorization-code/start')) {
        starts++;
        assert.deepEqual(body, { tenant_external_id: 'fixture-a', account_name: 'Original account', provider_driver: 'google-antigravity', upstream_account_id: 'original-account' });
        return route.fulfill({ json: { driver: 'google-antigravity', login_url: 'https://login.example.invalid/authorize', session_token: 'fixture-session', expires_at: Date.now() + 600_000, recovery_expires_at: Date.now() + 86_400_000 } });
      }
      assert.equal(url.pathname, '/internal/v1/oauth/authorization-code/complete'); completes++;
      assert.equal(body.session_token, 'fixture-session');
      if (completes === 1) {
        assert.equal(body.callback_url, 'http://localhost/callback?code=fixture-code&state=fixture-state');
        return route.fulfill({ status: 409, json: { error: { code: 'oauth_identity_mismatch', message: 'must-not-display-secret' } } });
      }
      if (completes === 2) {
        assert.equal(body.callback_url, 'http://localhost/callback?code=fixture-code&state=fixture-state');
        return route.fulfill({ status: 409, json: { error: { message: 'no issued result yet' } } });
      }
      assert.equal(body.callback_url, '', 'recoverable continuation never resends the code');
      return route.fulfill({ status: 200, json: { id: 'original-account', name: 'Original account', credential_generation: 5 } });
    });
    const path = `${origin}/e2e/fixtures/authorization-code.html`;
    await page.goto(`${path}?reauthorize=legacy`);
    await page.getByRole('status').filter({ hasText: '保持账号连接唯一' }).waitFor();
    assert.equal(await page.getByRole('button', { name: '开始登录', exact: true }).count(), 0);
    await page.goto(`${path}?reauthorize=other`);
    await page.getByRole('button', { name: '开始登录', exact: true }).waitFor();
    assert.doesNotMatch(await page.locator('body').innerText(), /Google|保持账号连接唯一/);
    assert.match(await page.locator('body').innerText(), /原来的身份登录/);
    assert.equal(starts, 0, 'inspecting eligibility never starts a session');
    await page.goto(`${path}?reauthorize=eligible`);
    assert.equal(await page.getByLabel('上游名称', { exact: true }).count(), 0);
    await page.getByText('Original account', { exact: true }).waitFor();
    assert.equal(await page.getByRole('checkbox', { name: '使用账号网络代理', exact: true }).count(), 0);
    assert.match(await page.locator('body').innerText(), /原来的 Google 身份/);
    const start = page.getByRole('button', { name: '开始登录', exact: true });
    await start.click();
    const callback = page.getByLabel('完整回调地址', { exact: true });
    await callback.fill('http://localhost/callback?code=fixture-code&state=fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: '登录身份与原账号不同' }).waitFor();
    assert.equal(await page.getByRole('button', { name: '继续完成重新授权', exact: true }).count(), 0);
    assert.equal(await callback.count(), 0);
    assert.equal(await start.count(), 0, 'a rejected session requires explicit draft reset before another start');
    assert.equal(completes, 1); assert.equal(reads, 0);
    assert.doesNotMatch(await page.locator('body').innerText(), /must-not-display-secret|fixture-code|fixture-session/);
    await page.getByRole('button', { name: '清除登录草稿', exact: true }).click();
    await page.getByRole('dialog').getByRole('button', { name: '确认继续', exact: true }).click();
    await start.click(); await callback.fill('http://localhost/callback?code=fixture-code&state=fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: '原账号的重新授权状态待确认' }).waitFor();
    await page.getByRole('button', { name: '继续完成重新授权', exact: true }).click();
    await page.getByRole('status').filter({ hasText: '原账号已重新授权' }).waitFor();
    assert.equal(starts, 2); assert.equal(completes, 3); assert.equal(reads, 1);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
    assert.deepEqual(errors, []);
  } finally { await browser.close(); await server.close(); }
});

test('Claude plugin login, original-account reauthorization and terminal identity mismatch use only the shared fragment flow', { timeout: 60_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer!.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 1000 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    let starts = 0; let completes = 0; let reads = 0;
    const errors: string[] = []; page.on('pageerror', error => errors.push(error.message));
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (!url.pathname.startsWith('/internal/')) return route.continue();
      if (url.pathname === '/internal/v1/upstreams') { reads++; return route.fulfill({ json: [] }); }
      const body = route.request().postDataJSON();
      if (url.pathname.endsWith('/authorization-code/start')) {
        starts++;
        if (starts === 3) {
          assert.equal(body.provider_driver, 'anthropic-claude');
          assert.equal(body.account_name, 'Claude Code subscription');
          assert.equal(body.tenant_external_id, 'fixture-a');
          assert.equal(body.upstream_account_id, undefined);
          assert.ok(body.provider_config);
        } else {
          assert.deepEqual(body, { tenant_external_id: 'fixture-a', account_name: 'Original account', provider_driver: 'anthropic-claude', upstream_account_id: 'original-account' });
        }
        return route.fulfill({ json: { driver: 'anthropic-claude', login_url: 'https://login.example.invalid/authorize', session_token: `fixture-session-${starts}`, expires_at: Date.now() + 600_000, recovery_expires_at: Date.now() + 86_400_000 } });
      }
      assert.equal(url.pathname, '/internal/v1/oauth/authorization-code/complete'); completes++;
      assert.equal(body.session_token, `fixture-session-${starts}`);
      if (starts === 2) {
        assert.equal(body.callback_url, 'other-code#other-state');
        return route.fulfill({ status: 409, json: { error: { code: 'oauth_identity_mismatch', message: 'Identity mismatch' } } });
      }
      if (starts === 3) {
        assert.equal(body.callback_url, 'new-code#new-state');
        return route.fulfill({ json: { id: 'new-account', name: 'Claude Code subscription', credential_generation: 1 } });
      }
      if (body.callback_url === 'stale-code#stale-state') {
        return route.fulfill({ status: 400, json: { error: { code: 'invalid_request', message: 'invalid request: OAuth completion must be code#state' } } });
      }
      if (completes === 2) {
        assert.equal(body.callback_url, 'fixture-code#fixture-state');
        return route.fulfill({ status: 202, json: { status: 'pending', retry_after_seconds: 5 } });
      }
      assert.equal(body.callback_url, '', 'continue the issued session without replaying the pasted code');
      return route.fulfill({ status: 200, json: { id: 'original-account', name: 'Original account', credential_generation: 5 } });
    });
    const path = `${origin}/e2e/fixtures/authorization-code.html?fragment=1&subscription=1`;
    await page.goto(`${path}&reauthorize=other`);
    const start = page.getByRole('button', { name: '开始登录', exact: true });
    await start.waitFor();
    assert.doesNotMatch(await page.locator('body').innerText(), /Google/);
    await start.click();
    const paste = page.getByLabel('提供商页面显示的授权码', { exact: true });
    await paste.fill('stale-code#stale-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: '与本次登录会话不匹配' }).waitFor();
    await paste.waitFor();
    assert.equal(await paste.inputValue(), '');
    await paste.fill('fixture-code#fixture-state');
    await page.getByRole('button', { name: '完成授权', exact: true }).click();
    await page.getByRole('button', { name: '继续完成重新授权', exact: true }).click();
    await page.getByRole('status').filter({ hasText: '原账号已重新授权' }).waitFor();
    assert.equal(starts, 1); assert.equal(completes, 3); assert.equal(reads, 1);
    assert.doesNotMatch(await page.locator('body').innerText(), /stale-code|fixture-code|fixture-session/);
    await page.reload();
    await start.click();
    await paste.fill('other-code#other-state');
    const finish = page.getByRole('button', { name: '完成授权', exact: true });
    await finish.click();
    await page.getByRole('alert').filter({ hasText: '登录身份与原账号不同' }).waitFor();
    assert.equal(await paste.count(), 0);
    assert.equal(await finish.count(), 0);
    assert.equal(await page.getByRole('button', { name: '继续完成重新授权' }).count(), 0);
    assert.equal(completes, 4); assert.equal(reads, 1);
    await page.goto(path);
    await start.click();
    await paste.fill('new-code#new-state');
    await finish.click();
    await page.getByRole('status').filter({ hasText: '账号已创建' }).waitFor();
    await page.getByTestId('account-reads').filter({ hasText: '1' }).waitFor();
    assert.equal(starts, 3); assert.equal(completes, 5); assert.equal(reads, 2);
    assert.doesNotMatch(await page.locator('body').innerText(), /other-code|new-code|fixture-session/);
    assert.deepEqual(errors, []);
  } finally { await browser.close(); await server.close(); }
});
