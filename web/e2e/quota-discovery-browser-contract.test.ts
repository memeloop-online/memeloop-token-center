import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { createServer } from 'vite';

test('quota reset appears only for a supported, implemented capability', { timeout: 60_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const base = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    const errors: string[] = [];
    const forbiddenRequests: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    await page.route('**/*', (route) => {
      const url = new URL(route.request().url());
      if (url.origin !== base || url.pathname.startsWith('/internal/')) {
        forbiddenRequests.push(url.pathname);
        return route.abort();
      }
      return route.continue();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${base}/e2e/fixtures/quota-discovery.html`);
    await page.locator('[data-state="snapshot"]').getByRole('region', { name: 'Quota reset', exact: true }).waitFor();
    const noExpiry = page.locator('[data-state="no-expiry"]');
    assert.equal(await noExpiry.getByRole('region', { name: 'Quota reset', exact: true }).count(), 1, 'reset support is independent of expiry disclosure');
    assert.equal(await noExpiry.locator('[data-reset-credit-expiry]').count(), 0, 'a provider name cannot imply expiry support');
    assert.equal(await page.locator('[data-state="declared-expiry"] [data-reset-credit-expiry="unknown"]').count(), 1, 'declared expiry support preserves unknown values for other providers');
    for (const state of ['pending', 'failed', 'snapshot']) {
      const section = page.locator(`[data-state="${state}"]`);
      assert.equal(await section.getByRole('region', { name: 'Quota reset', exact: true }).count(), state === 'snapshot' ? 1 : 0);
      assert.equal(await section.getByRole('button', { name: 'Quota reset options', exact: true }).count(), 0);
      const reset = section.getByRole('button', { name: 'Reset upstream quota', exact: true });
      if (state !== 'snapshot') { assert.equal(await reset.count(), 0); continue; }
      assert.equal(await reset.isEnabled(), false);
      if (state === 'snapshot') {
        await section.getByText('The operation status has not loaded yet. This check did not start another reset.', { exact: true }).waitFor();
        assert.equal(await section.getByRole('button', { name: 'Check operation status', exact: true }).isEnabled(), true);
      }
    }
    for (const theme of ['light', 'dark']) {
      await page.setViewportSize({ width: 390, height: 844 });
      await page.evaluate((value) => { document.documentElement.dataset.theme = value; }, theme);
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth));
    }
    assert.deepEqual(forbiddenRequests, []);
    assert.deepEqual(errors, []);
  } finally {
    await browser.close();
    await server.close();
  }
});
