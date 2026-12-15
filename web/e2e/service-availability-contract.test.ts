import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createServer } from 'vite';

test('service notice preserves shell, distinguishes dependency failures and historical write evidence', { timeout: 60_000 }, async (context) => {
  const executablePath = chromium.executablePath();
  if (!existsSync(executablePath)) {
    assert.notEqual(process.env.MTC_REQUIRE_BROWSER, '1', 'CI requires Chromium');
    context.skip('Chromium unavailable');
    return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    for (const locale of ['en', 'zh-CN']) {
      const page = await browser.newPage();
      await page.addInitScript((value) => { localStorage.setItem('mtc-locale', value); }, locale);
      const origin: string = `http://127.0.0.1:${address.port}`;
      await page.context().addCookies([{ name: 'browser-session', value: 'valid', url: origin, httpOnly: true, sameSite: 'Lax' }]);
      let loginRequests = 0;
      let statusRequests = 0;
      await page.route('**/login-proof', async (route) => {
        loginRequests += 1;
        await route.fulfill({ contentType: 'text/html', body: 'Login required' });
      });
      let status = 503;
      let body: object = { status: 'not_ready', error: { code: 'database_storage_full' } };
      await page.route('**/ui-assets/service-status', async (route) => {
        statusRequests += 1;
        const headers = await route.request().allHeaders();
        assert.equal(headers.authorization, undefined);
        if (!headers.cookie?.split('; ').includes('browser-session=valid')) {
          await route.fulfill({ status: 302, headers: { location: `${origin}/login-proof` } });
          return;
        }
        await route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) });
      });
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/service-availability.html`);
      const notice = page.locator('.fui-MessageBar');
      await notice.waitFor();
      assert.equal(await notice.getAttribute('role'), 'alert');
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      assert.match(await notice.innerText(), locale === 'en' ? /full storage/i : /存储空间已满/);
      assert.match(await notice.innerText(), locale === 'en' ? /do not need to re-enter/ : /无需重新填写/);
      for (const width of [320, 1440]) {
        await page.setViewportSize({ width, height: 900 });
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth), true);
      }
      body = { status: 'not_ready', error: { code: 'database_unavailable' } };
      await notice.getByRole('button').click();
      await page.waitForFunction(() => /cannot be verified|无法确认数据和权限/.test(document.querySelector('.fui-MessageBar')?.textContent ?? ''));
      status = 200;
      body = { status: 'degraded', checks: { database: 'ok', archive: 'failed' } };
      await notice.getByRole('button').click();
      await notice.getByText(/archive check failed|归档读写检查异常/i).waitFor();
      assert.equal(await notice.getAttribute('role'), 'status');
      await page.setViewportSize({ width: 320, height: 640 });
      assert.equal(await page.locator('main > .fui-MessageBar:first-child').count(), 1);
      assert.equal(await notice.evaluate(node => node.scrollWidth <= node.clientWidth), true);
      await page.screenshot({ path: fileURLToPath(new URL(`../e2e-artifacts/account-mobile/archive-${locale}-320.png`, import.meta.url)), animations: 'disabled' });
      body = { status: 'degraded', checks: { archive: 'ok' } };
      await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
      await notice.getByText(/temporarily unknown|暂时无法确认服务状态/).waitFor();
      body = { status: 'ready', checks: { database: 'ok' }, last_database_error: { code: 'database_storage_full', observed_at: 1_792_068_000 } };
      await notice.getByRole('button').click();
      await page.waitForFunction(() => /Writes have not been verified|写入尚未验证/.test(document.querySelector('.fui-MessageBar p')?.textContent ?? ''));
      const paragraphs = notice.locator('p');
      assert.match(await paragraphs.first().innerText(), locale === 'en' ? /current database read check passed/ : /当前数据库读取检查通过/);
      assert.match(await paragraphs.nth(1).innerText(), locale === 'en' ? /^History:.*full storage/ : /^历史记录：.*存储空间已满/);
      assert.equal(await notice.locator('time').count(), 1);
      body = { status: 'ready', last_database_error: { code: 'database_unavailable', observed_at: 1_792_068_000 } };
      await notice.getByRole('button').click();
      await page.waitForFunction(() => /read status is unknown|读取状态尚未确认/.test(document.querySelector('.fui-MessageBar p')?.textContent ?? ''));
      assert.match(await paragraphs.nth(1).innerText(), locale === 'en' ? /^History:.*connection was unavailable/ : /^历史记录：.*连接不可用/);
      body = { status: 'ready', checks: { database: 'ok' }, last_database_error: null };
      await notice.getByRole('button').click();
      await notice.waitFor({ state: 'detached' });
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      // A valid same-origin session produces ready JSON and a quiet shell.
      // An expired session must show unknown here without following login.
      await page.context().clearCookies();
      const beforeReload = statusRequests;
      await page.reload();
      await notice.waitFor();
      assert.equal(await notice.locator('p').innerText(), locale === 'en'
        ? 'Service status is temporarily unknown.' : '暂时无法确认服务状态。');
      assert.ok(statusRequests > beforeReload);
      assert.equal(loginRequests, 0, 'status fetch must stop at the authentication redirect');
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      assert.equal(page.url(), `${origin}/e2e/fixtures/service-availability.html`);
      await page.context().addCookies([{ name: 'browser-session', value: 'valid', url: origin, httpOnly: true, sameSite: 'Lax' }]);
      const readyResponse = page.waitForResponse(response => response.url() === `${origin}/ui-assets/service-status` && response.status() === 200);
      await notice.getByRole('button').click();
      await readyResponse;
      await notice.waitFor({ state: 'detached' });
      assert.equal(loginRequests, 0);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
