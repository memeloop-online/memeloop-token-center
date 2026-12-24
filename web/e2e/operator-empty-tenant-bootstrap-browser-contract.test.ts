import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';
import { operatorFixtureSession, operatorFixtureSessionHeaders } from './support/operator-session-fixture.js';

// Exercise the real Operator and lazy pages; only the HTTP boundary is mocked.
// Real empty-database acceptance remains a separate deployment check.
test('confirmed empty tenant scope allows global plugin management and first tenant creation', { timeout: 60_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    context.skip('Chromium not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer!.address();
  assert.ok(address && typeof address === 'object');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => {
      localStorage.setItem('mtc-locale', 'en');
    });
    const calls: string[] = [];
    const tenants: { external_id: string; status: string }[] = [];
    await page.route('**/internal/v1/**', async (route) => {
      const url = new URL(route.request().url());
      const method = route.request().method();
      calls.push(`${method} ${url.pathname}${url.search}`);
      if (url.pathname === '/internal/v1/tenants') return route.fulfill({ headers: operatorFixtureSessionHeaders, json: tenants });
      if (url.pathname === '/internal/v1/tenant-management') {
        if (method === 'POST') {
          const tenant = { external_id: route.request().postDataJSON().external_id, status: 'active' };
          tenants.push(tenant);
          return route.fulfill({ json: tenant });
        }
        return route.fulfill({ json: tenants });
      }
      if (url.pathname === '/internal/v1/plugins/runtime-access') return route.fulfill({ json: { can_view_runtime: true, can_manage_runtime: true } });
      if (url.pathname === '/internal/v1/plugin-runtime') return route.fulfill({ json: { current: null, candidates: [] } });
      if (url.pathname === '/internal/v1/plugin-runtime/history') return route.fulfill({ json: { runtime_enabled: true, installation_enabled: true, installations: [], revisions: [], audit: [] } });
      if (url.pathname === '/internal/v1/plugin-runtime/installer-network') return route.fulfill({ json: method === 'PUT' ? route.request().postDataJSON() : { mode: 'default' } });
      if (url.pathname === '/internal/v1/plugins') return route.fulfill({ headers: operatorFixtureSessionHeaders, json: [{ id: 'first', version: '1.0.0', wit_version: '0.2.0', capabilities: [], contributions: { configuration: { default: {}, schema: { type: 'object' } }, service_data: [{ id: 'summary' }], operator_ui: ['plugins', 'tenants'].map(target_route => ({ id: `${target_route}-summary`, slot: 'operator.page.before', target_route, label: 'Tenant extension', icon: 'chart', renderer: 'typed_data_v1', data_endpoint: 'summary' })) } }] });
      if (url.pathname === '/internal/v1/plugins/first/configuration') return route.fulfill({ json: { source: 'tenant', scope_version: 1, value: {} } });
      return route.fulfill({ status: 500, json: { error: 'Unexpected tenant resource request' } });
    });
    await page.goto(`http://127.0.0.1:${address.port}/?view=plugins`);
    await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
    assert.equal(await page.getByRole('heading', { name: 'Plugin settings', exact: true }).count(), 0);
    await page.getByRole('button', { name: 'Download network', exact: true }).click();
    await page.getByRole('combobox', { name: /^Download network/ }).selectOption('group');
    await page.getByText('Select a tenant to use its proxy groups.', { exact: true }).waitFor();
    assert.equal(await page.getByRole('combobox', { name: /^Proxy group/ }).isDisabled(), true);
    assert.equal(calls.some(call => call.includes('/groups') || call.includes('/configuration') || call.includes('/data/')), false);
    await page.getByRole('combobox', { name: /^Download network/ }).selectOption('custom');
    await page.getByLabel('Proxy URL', { exact: true }).fill('http://proxy.example:8080');
    await page.getByRole('button', { name: 'Save network', exact: true }).click();
    await page.getByText('Download network saved.', { exact: true }).waitFor();
    assert.equal(await page.getByRole('button', { name: 'Read release', exact: true }).isEnabled(), true);
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    await page.getByLabel('Tenant ID', { exact: true }).waitFor();
    assert.equal(calls.some(call => call.includes('/data/')), false, 'global tenant creation must not mount tenant plugin extensions');
    await page.getByLabel('Tenant ID', { exact: true }).fill('first-tenant');
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    await page.waitForFunction(() => localStorage.getItem('mtc.operator.tenant.v1') === 'first-tenant');
    assert.equal(calls.filter(call => call === 'POST /internal/v1/tenant-management').length, 1, 'the first tenant is submitted once');
    // Reload through a real application route after discovery selects the new tenant.
    await page.goto(`http://127.0.0.1:${address.port}/?view=plugins`);
    const configurationRead = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/plugins/first/configuration');
    await page.getByRole('button', { name: 'View and edit configuration', exact: true }).click();
    await configurationRead;
    assert.ok(calls.includes('GET /internal/v1/plugins/first/configuration?tenant_external_id=first-tenant'));
    assert.equal(calls.includes('GET /internal/v1/plugins/first/configuration'), false);
  } finally {
    await browser.close();
    await server.close();
  }
});

for (const view of ['plugins', 'tenants', 'providers', 'service-credentials', 'system-settings']) {
  test(`pending or failed initial tenant discovery never mounts ${view} resources`, { timeout: 45_000 }, async (context) => {
    if (!existsSync(chromium.executablePath())) {
      if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
      context.skip('Chromium not installed'); return;
    }
    const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
    await server.listen();
    const address = server.httpServer!.address();
    assert.ok(address && typeof address === 'object');
    const browser = await chromium.launch({ headless: true });
    let release = () => {};
    const gate = new Promise<void>(resolve => { release = resolve; });
    try {
      const page = await browser.newPage();
      await page.addInitScript(() => {
        localStorage.setItem('mtc-locale', 'en');
      });
      const calls: string[] = [];
      const writes: string[] = [];
      const discovery = ['/internal/v1/plugins', '/internal/v1/tenants'];
      const assertDiscoveryOnly = () => {
        assert.deepEqual(writes, [], 'initial discovery must remain read-only');
        assert.deepEqual([...new Set(calls)].sort(), discovery, 'only session-bound directory reads may overlap tenant discovery');
      };
      let unavailable = true;
      await page.route('**/internal/v1/**', async route => {
        const path = new URL(route.request().url()).pathname;
        calls.push(path);
        if (route.request().method() !== 'GET') writes.push(path);
        if (path === '/internal/v1/plugins') return route.fulfill({ headers: operatorFixtureSessionHeaders, json: [] });
        if (path === '/internal/v1/tenants') {
          await gate;
          return unavailable
            ? route.fulfill({ status: 503, json: { error: 'Discovery unavailable' } })
            : route.fulfill({ headers: operatorFixtureSessionHeaders, json: [] });
        }
        return route.fulfill({ json: [] });
      });
      const discoveryStarted = Promise.all(discovery.map(path => page.waitForRequest(request => new URL(request.url()).pathname === path)));
      await page.goto(`http://127.0.0.1:${address.port}/?view=${view}`);
      await discoveryStarted;
      assert.equal(await page.locator('[id^="operator-panel-"], .app-sidebar').count(), 0);
      assertDiscoveryOnly();
      assert.equal(await page.getByText('No tenants are available to this credential.', { exact: true }).count(), 0, 'loading is not an empty scope');
      release();
      await page.getByRole('alert').filter({ hasText: 'temporarily unavailable' }).waitFor();
      assertDiscoveryOnly();
      assert.equal(await page.getByText('No tenants are available to this credential.', { exact: true }).count(), 0, 'failed discovery is not an empty scope');
      unavailable = false;
      await page.getByRole('alert').getByRole('button', { name: 'Retry', exact: true }).click();
      if (view === 'system-settings') await page.locator('.app-appearance').waitFor();
      else await page.locator('.console-context').getByText('No tenants are available to this credential.', { exact: true }).waitFor();
      if (view === 'tenants' || view === 'providers') await page.getByLabel('Tenant ID', { exact: true }).waitFor();
      if (view === 'plugins') await page.getByText('Create a tenant to configure plugins.', { exact: true }).waitFor();
      const allowed = new Set(['/internal/v1/tenants', '/internal/v1/plugins', view === 'service-credentials' ? '/internal/v1/service-tokens' : view === 'plugins' ? '/internal/v1/plugins/runtime-access' : '/internal/v1/tenant-management']);
      assert.deepEqual(calls.filter(path => !allowed.has(path)), [], 'confirmed empty discovery must not enable tenant-scoped resources');
    } finally {
      release();
      await browser.close();
      await server.close();
    }
  });
}

test('a service-only account opens service credentials without reading unrelated directories', { timeout: 45_000 }, async context => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    context.skip('Chromium not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer!.address();
  assert.ok(address && typeof address === 'object');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ locale: 'zh-CN', colorScheme: 'dark' });
    const calls: string[] = [];
    await page.route('**/operator/auth/session', route => route.fulfill({ json: { ...operatorFixtureSession, scopes: ['service_tokens:read'] } }));
    await page.route('**/internal/v1/**', route => {
      calls.push(new URL(route.request().url()).pathname);
      return route.fulfill({ json: [] });
    });
    const list = page.waitForRequest(request => new URL(request.url()).pathname === '/internal/v1/service-tokens');
    await page.goto(`http://127.0.0.1:${address.port}/providers`);
    await list;
    await page.waitForURL('**/service-credentials');
    const links = page.locator('.app-sidebar nav a[href^="/"]');
    assert.equal(await page.locator('.app-sidebar nav a[target="_blank"][href^="https://"]').count(), 1);
    assert.deepEqual(await links.evaluateAll(nodes => nodes.map(node => node.getAttribute('href'))), ['/identity', '/service-credentials', '/system-settings']);
    await page.locator('#operator-panel-service-credentials').waitFor();
    assert.equal(await page.locator('.identity-workspace').count(), 0);
    await page.locator('.app-account').click();
    await page.waitForURL('**/identity');
    await page.locator('.app-navigation a[href="/identity"][aria-current="page"]').waitFor();
    await page.locator('.identity-session-details').waitFor();
    assert.equal(await page.locator('.identity-workspace button:not([role=tab])').count(), 1);
    await page.locator('.app-navigation a[href="/system-settings"]').click();
    await page.locator('.app-appearance').waitFor();
    assert.equal(await page.locator('.system-settings').count(), 0);
    const preferences = page.locator('.app-appearance');
    assert.deepEqual(await page.evaluate(() => [document.documentElement.lang, document.documentElement.dataset.theme, localStorage.getItem('mtc-theme'), localStorage.getItem('mtc-locale')]), ['zh-CN', 'dark', null, null]);
    await preferences.getByLabel('语言', { exact: true }).selectOption('en');
    await preferences.getByLabel('Color theme', { exact: true }).selectOption('light');
    await page.reload();
    await preferences.getByLabel('Language', { exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => [document.documentElement.lang, document.documentElement.dataset.theme]), ['en', 'light']);
    await preferences.getByLabel('Color theme', { exact: true }).selectOption('auto');
    await page.waitForFunction(() => document.documentElement.dataset.theme === 'dark');
    await page.emulateMedia({ colorScheme: 'light' });
    await page.waitForFunction(() => document.documentElement.dataset.theme === 'light');
    assert.deepEqual([...new Set(calls)], ['/internal/v1/service-tokens']);
  } finally {
    await browser.close();
    await server.close();
  }
});
