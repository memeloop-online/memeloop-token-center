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
      const checkedAt = 1_792_068_060;
      let body: object = { status: 'not_ready', error: { code: 'database_storage_full' } };
      await page.route('**/ui-assets/service-status', async (route) => {
        statusRequests += 1;
        const headers = await route.request().allHeaders();
        assert.equal(headers.authorization, undefined);
        if (!headers.cookie?.split('; ').includes('browser-session=valid')) {
          await route.fulfill({ status: 302, headers: { location: `${origin}/login-proof` } });
          return;
        }
        await route.fulfill({ status, headers: { date: new Date(checkedAt * 1000).toUTCString() },
          contentType: 'application/json', body: JSON.stringify(body) });
      });
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/service-availability.html`);
      const notice = page.locator('.fui-MessageBar');
      const refresh = notice.getByRole('button', { name: locale === 'en' ? 'Refresh status' : '刷新状态' });
      await notice.waitFor();
      assert.equal(await notice.getAttribute('role'), 'alert');
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      assert.match(await notice.innerText(), locale === 'en' ? /storage is full/i : /存储空间已满/);
      assert.match(await notice.innerText(), locale === 'en' ? /cannot be saved.*Contact your administrator/ : /无法保存更改.*请联系管理员/);
      for (const width of [1440, 320]) {
        await page.setViewportSize({ width, height: 900 });
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth), true);
      }
      body = { status: 'not_ready', error: { code: 'database_unavailable' } };
      await refresh.click();
      await page.waitForFunction(() => /cannot be verified|无法确认数据和权限/.test(document.querySelector('.fui-MessageBar')?.textContent ?? ''));
      body = { status: 'not_ready', error: { code: 'application_initialization_failed' } };
      await refresh.click();
      await notice.getByText(/failed to start|服务启动失败/).waitFor();
      body = { status: 'not_ready', error: { code: 'unknown_failure' } };
      await refresh.click();
      await notice.getByText(/temporarily unknown|暂时无法确认服务状态/).waitFor();
      status = 200;
      body = { status: 'degraded', checks: { database: 'ok', database_write: 'recently_verified', archive: 'failed' } };
      await refresh.click();
      await notice.getByText(/archive check failed|归档检查失败/i).waitFor();
      assert.equal(await notice.getAttribute('role'), 'status');
      await page.setViewportSize({ width: 320, height: 640 });
      assert.equal(await page.locator('main > .fui-MessageBar:first-child').count(), 1);
      assert.equal(await notice.evaluate(node => node.scrollWidth <= node.clientWidth), true);
      await page.screenshot({ path: fileURLToPath(new URL(`../e2e-artifacts/account-mobile/archive-${locale}-320.png`, import.meta.url)), animations: 'disabled' });
      body = { status: 'degraded', checks: { archive: 'ok' } };
      await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
      await notice.getByText(/temporarily unknown|暂时无法确认服务状态/).waitFor();
      const history = { code: 'database_storage_full', observed_at: checkedAt - 60 };
      body = { status: 'ready', checks: { database: 'ok' }, last_database_error: history };
      await refresh.click();
      await notice.getByText(/Database reads are working now|当前数据库读取正常/).waitFor();
      assert.equal(await notice.getAttribute('role'), 'status');
      assert.match(await notice.innerText(), locale === 'en' ? /check before submitting/i : /避免重复提交/);
      const time = notice.locator('time');
      await time.waitFor();
      assert.equal(await time.getAttribute('datetime'), new Date(history.observed_at * 1000).toISOString());
      assert.match(await notice.innerText(), locale === 'en' ? /full storage/ : /存储空间已满/);
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth), true);
      body = { status: 'ready', checks: { database: 'ok', database_write: 'recently_verified' }, last_database_error: history };
      await refresh.click();
      await notice.waitFor({ state: 'detached' });
      status = 503;
      body = { status: 'not_ready', checks: { database: 'failed', database_write: 'recently_verified' },
        error: { code: 'database_unavailable' }, last_database_error: history };
      await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
      await notice.getByText(/cannot be verified|无法确认数据和权限/).waitFor();
      assert.equal(await notice.getAttribute('role'), 'alert');
      // A different replica, or a new incident in the same second, has no such proof.
      status = 200;
      body = { status: 'ready', checks: { database: 'ok', database_write: 'unknown' }, last_database_error: history };
      await refresh.click();
      await notice.getByText(/Database reads are working now|当前数据库读取正常/).waitFor();
      assert.equal(await time.isVisible(), true);
      body = { status: 'ready', checks: { database: 'ok', database_write: 'unknown' },
        last_database_error: { ...history, observed_at: checkedAt + 1 } };
      await refresh.click();
      await notice.getByText(/Time unknown|时间无法确认/).waitFor();
      assert.equal(await time.count(), 0);
      body = { status: 'ready', last_database_error: { code: 'database_unavailable', observed_at: history.observed_at + 30 } };
      await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
      await notice.getByText(/read status is unknown|无法确认数据库读取状态/).waitFor();
      assert.match(await notice.innerText(), locale === 'en' ? /connection was unavailable/ : /连接不可用/);
      body = { status: 'ready', checks: { database: 'ok' }, last_database_error: { ...history, observed_at: history.observed_at - 600 } };
      await refresh.click();
      await notice.waitFor({ state: 'detached' });
      body = { status: 'ready', checks: { database: 'ok' }, last_database_error: null };
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      // A valid same-origin session produces ready JSON and a quiet shell.
      // An expired session must show unknown here without following login.
      await page.context().clearCookies();
      const beforeReload = statusRequests;
      await page.reload();
      await notice.waitFor();
      assert.equal(await notice.locator('p').innerText(), locale === 'en'
        ? 'Service status is temporarily unknown. Refresh the status in a moment.' : '暂时无法确认服务状态。请稍后刷新状态。');
      assert.ok(statusRequests > beforeReload);
      assert.equal(loginRequests, 0, 'status fetch must stop at the authentication redirect');
      await page.getByRole('heading', { name: 'Existing application shell' }).waitFor();
      assert.equal(page.url(), `${origin}/e2e/fixtures/service-availability.html`);
      await page.context().addCookies([{ name: 'browser-session', value: 'valid', url: origin, httpOnly: true, sameSite: 'Lax' }]);
      const readyResponse = page.waitForResponse(response => response.url() === `${origin}/ui-assets/service-status` && response.status() === 200);
      await refresh.click();
      await readyResponse;
      await notice.waitFor({ state: 'detached' });
      assert.equal(loginRequests, 0);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
