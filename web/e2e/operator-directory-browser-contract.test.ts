import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createServer } from 'vite';
import { localChromiumExecutable } from './support/browser-executable.js';

declare global {
  interface Window {
    directoryFixture: { calls: string[]; release: (path: string, status?: number) => void };
  }
}

test('real Operator gates prefetched directory on tenants and keeps core usable while directory waits', { timeout: 120_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    return context.skip('Chromium required');
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    for (const held of ['tenants', 'plugins']) {
      const page = await browser.newPage({ locale: 'en-US' });
      await page.addInitScript(({ held }) => {
        localStorage.setItem('mtc-locale', 'en');
        let epoch = '';
        const pending = new Map<string, (status: number) => void>();
        const fixture = window.directoryFixture = { calls: [] as string[], release: (path: string, status = 200) => { pending.get(path)?.(status); pending.delete(path); } };
        let installed = window.fetch.bind(window);
        Object.defineProperty(window, 'fetch', {
          configurable: true,
          get: () => installed,
          set: (delegate: typeof fetch) => {
            installed = async (input, init) => {
              const path = new URL(String(input), location.origin).pathname;
              fixture.calls.push(path);
              const response = await delegate(input, init);
              if (path === '/operator/auth/session' && response.ok) epoch = (await response.clone().json()).session_epoch;
              const responseEpoch = epoch;
              if (path === `/internal/v1/${held}`) {
                const status = await new Promise<number>(resolve => pending.set(path, resolve));
                if (status !== 200) return new Response(null, { status });
              }
              if (path === '/internal/v1/plugins') {
                const headers = new Headers(response.headers);
                headers.set('x-mtc-operator-session-epoch', responseEpoch);
                return new Response(await response.text(), { status: response.status, headers });
              }
              return response;
            };
          },
        });
      }, { held });
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/operator-degraded-access.html?view=plugin--fixture--missing`);
      await page.waitForFunction(() => window.directoryFixture.calls.includes('/internal/v1/plugins') && window.directoryFixture.calls.includes('/internal/v1/tenants'));
      assert.equal(await page.evaluate(() => window.directoryFixture.calls.filter(path => path === '/internal/v1/plugins').length), 1);
      if (held === 'tenants') {
        assert.equal(await page.getByText('This page is not in the current extension directory.', { exact: true }).count(), 0);
        assert.deepEqual(await page.evaluate(() => window.directoryFixture.calls.filter(path => path.includes('ui-modules') || path.includes('/plugins/'))), []);
        await page.evaluate(() => window.directoryFixture.release('/internal/v1/tenants'));
        await page.getByText('This page is not in the current extension directory.', { exact: true }).waitFor();
      } else {
        await page.getByText('Loading extension pages…', { exact: true }).waitFor();
        // Tenant-validated shell is mounted even while the directory is pending.
        await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
        await page.evaluate(() => window.directoryFixture.release('/internal/v1/plugins', 403));
        await page.getByText('The extension directory is unavailable. Try again.', { exact: false }).waitFor();
        assert.equal(await page.getByRole('button', { name: 'Sign out', exact: true }).count(), 1);
      }
      assert.equal(await page.evaluate(() => window.directoryFixture.calls.filter(path => path === '/internal/v1/plugins').length), 1);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
