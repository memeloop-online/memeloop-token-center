import assert from 'node:assert/strict';
import { setTimeout as pause } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium, type BrowserContext, type Page } from 'playwright';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';
import { operatorFixturePlugin } from './support/navigation-fixture-server.js';
import { localChromiumExecutable } from './support/browser-executable.js';
import { operatorFixtureSession } from './support/operator-session-fixture.js';

// Synthetic HTTP identities and modules exercise real React consumers. This is
// intentionally separate from official installer / signed-package acceptance.
const epoch = (generation: number) => `00000000-0000-4000-8000-${String(generation).padStart(12, '0')}`;
const pluginRoute = 'plugin--directory-contract--workspace';
function manifest(generation: number) {
  return [{ id: 'directory-contract', version: '1.0.0', wit_version: '0.2.0', capabilities: [], contributions: {
    operator_ui: [{ id: 'workspace', slot: 'operator.sidebar.tab', category: { id: 'monitoring' }, route: 'workspace', label: `Directory workspace ${generation}`, icon: 'plug', renderer: 'component_v1', module_entry: 'assets/operator-ui.mjs', module_sha256: `sha256:${'a'.repeat(64)}`, component_id: 'workspace' }],
    service_data: [{ id: 'health' }],
  } }];
}
const moduleSource = `export function activateOperatorUi({ React, defineOperatorUiPackage }) {
  function Workspace({ api, tenantExternalId }) {
    const [status, setStatus] = React.useState('pending');
    React.useEffect(() => {
      const controller = new AbortController();
      api.loadServiceData('health', controller.signal).then(value => setStatus(value.data.status), () => setStatus('failed'));
      return () => controller.abort();
    }, [api]);
    return React.createElement('div', { 'data-testid': 'directory-workspace' }, React.createElement('span', null, tenantExternalId + ':' + status));
  }
  return defineOperatorUiPackage({ apiVersion: 'operator-ui-package-v1', pluginId: 'directory-contract', compatiblePluginVersions: ['1.0.0'], components: { workspace: Workspace } });
}`;
function deferred() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}
async function httpFixture(context: BrowserContext) {
  const state = {
    generation: 1, signedIn: true, directoryStatus: 200, directoryMismatch: false, emptyDirectory: false,
    holdTenants: undefined as ReturnType<typeof deferred> | undefined,
    holdDirectory: undefined as ReturnType<typeof deferred> | undefined,
    calls: [] as Array<{ path: string; generation: number; tenant: string | null; authorization: boolean }>,
    modules: 0,
  };
  await context.route('**/ui-assets/operator-login-mode', route => route.fulfill({ json: { unified: true, operator_origin: new URL(route.request().url()).origin } }));
  await context.route('**/operator/auth/**', async route => {
    const path = new URL(route.request().url()).pathname;
    state.calls.push({ path, generation: state.generation, tenant: null, authorization: Boolean(route.request().headers().authorization) });
    if (path.endsWith('/logout')) { state.signedIn = false; return route.fulfill({ status: 204 }); }
    return route.fulfill(state.signedIn ? { json: { ...operatorFixtureSession, session_epoch: epoch(state.generation) } } : { status: 401 });
  });
  await context.route('**/ui-assets/plugins/**', async route => {
    state.modules++;
    await route.fulfill({ contentType: 'text/javascript', body: moduleSource });
  });
  await context.route('**/internal/v1/**', async route => {
    const url = new URL(route.request().url());
    const generation = state.generation;
    state.calls.push({ path: url.pathname, generation, tenant: url.searchParams.get('tenant_external_id'), authorization: Boolean(route.request().headers().authorization) });
    const headers = { 'x-mtc-operator-session-epoch': epoch(generation) };
    if (url.pathname === '/internal/v1/tenant-management') return route.fulfill({ headers, json: [] });
    if (url.pathname === '/internal/v1/tenants') {
      const gate = state.holdTenants;
      state.holdTenants = undefined;
      await gate?.promise;
      return route.fulfill({ headers, json: [{ external_id: `alpha-${generation}` }, { external_id: `north-${generation}` }] });
    }
    if (url.pathname === '/internal/v1/plugins') {
      const gate = state.holdDirectory;
      state.holdDirectory = undefined;
      const status = state.directoryStatus;
      const mismatch = state.directoryMismatch;
      await gate?.promise;
      return route.fulfill({ status, headers: mismatch ? { 'x-mtc-operator-session-epoch': epoch(generation + 1) } : headers, json: status === 200 ? (state.emptyDirectory ? [] : manifest(generation)) : { error: { message: 'Directory denied' } } });
    }
    if (url.pathname === '/internal/v1/plugins/directory-contract/data/health') {
      return route.fulfill({ json: { data: { status: `ready-${generation}` }, partial: false, provenance: { plugin_id: 'directory-contract', endpoint_id: 'health', origin: 'https://example.com', fetched_at: Date.now(), source: 'component', freshness: 'fresh', last_attempt_at: Date.now(), next_attempt_at: Date.now() + 30_000, consecutive_failures: 0 } } });
    }
    if (url.pathname.startsWith('/internal/v1/plugin-runtime')) return route.fulfill({ status: 403, json: { error: { message: 'Runtime management is outside this directory-read fixture' } } });
    if (url.pathname === '/internal/v1/model-picker-options') return route.fulfill({ json: { contract_version: 'model_picker_projection_v1', data: [], next_cursor: null } });
    if (url.pathname === '/internal/v1/filter-assistant/settings') return route.fulfill({ json: null });
    return route.fulfill({ json: [] });
  });
  return state;
}
const catalogCalls = (state: Awaited<ReturnType<typeof httpFixture>>) => state.calls.filter(call => call.path === '/internal/v1/plugins').length;
async function observed(predicate: () => boolean) {
  for (let count = 0; count < 400; count++) {
    if (predicate()) return;
    await pause(25);
  }
  assert.fail('Expected bounded HTTP fixture observation');
}
async function painted(page: Page) {
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}

test('session directory handoff reaches actual shell, module and tenant-scoped bridge consumers', { timeout: 240_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    return context.skip('Chromium required');
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', plugins: [operatorFixturePlugin('/e2e/fixtures/operator-directory.html')], server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  const url = (view = pluginRoute) => `http://127.0.0.1:${address.port}/operator?view=${view}`;
  try {
    for (const scenario of ['generation-entry', 'tenant-gate', 'directory-gate', 'refresh-scope', 'logout-late', 'two-tabs', 'epoch-mismatch', 'directory-denied', 'directory-empty']) {
      await context.test(scenario, async () => {
        const session = await browser.newContext({ locale: 'en-US' });
        await session.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
        const state = await httpFixture(session);
        const gate = deferred();
        if (scenario === 'tenant-gate') state.holdTenants = gate;
        if (['directory-gate', 'logout-late', 'two-tabs', 'epoch-mismatch'].includes(scenario)) state.holdDirectory = gate;
        if (scenario === 'epoch-mismatch') state.directoryMismatch = true;
        if (scenario === 'directory-denied') state.directoryStatus = 403;
        if (scenario === 'directory-empty') state.emptyDirectory = true;
        const page = await session.newPage();
        try {
          if (scenario === 'generation-entry') {
            const [plugin] = manifest(1);
            const [workspace] = plugin.contributions.operator_ui;
            const { icon, renderer, module_entry, module_sha256, component_id } = workspace;
            const installed = [{ ...plugin, contributions: { ...plugin.contributions, operator_ui: [
              { ...workspace, category: { id: 'studio', label: 'Studio' } },
              { icon, renderer, module_entry, module_sha256, component_id, label: 'Job actions', id: 'jobs',
                slot: 'operator.page.before', target_route: 'generations', component_props: { navigationCategory: 'studio' } },
            ] } }];
            await page.route('**/internal/v1/plugins', request => request.fulfill({
              headers: { 'x-mtc-operator-session-epoch': epoch(1) }, json: installed,
            }));
            await page.goto(url('generations'));
            const jobs = page.getByRole('link', { name: 'Generation jobs', exact: true });
            const tab = page.getByRole('tab', { name: 'Generation jobs', exact: true });
            await page.getByTestId('directory-workspace').waitFor();
            await page.locator('.operator-generations').waitFor();
            assert.equal(await jobs.getAttribute('aria-current'), 'page');
            assert.equal(await page.locator('.app-nav-section').filter({ has: jobs }).locator('h2').textContent(), 'Studio');
            assert.equal(await tab.count(), 0);
            await observed(() => state.calls.some(call => call.path === '/internal/v1/generations' && call.tenant === 'alpha-1'));
            for (const label of ['Requests', 'Sessions']) {
              await page.getByRole('link', { name: label, exact: true }).click();
              await page.locator('.request-workspace-tabs').getByRole('tab', { name: label, selected: true }).waitFor();
              assert.equal(await tab.count(), 0);
            }
            await jobs.click();
            await page.locator('.operator-generations').waitFor();
            await page.unroute('**/internal/v1/plugins');
            state.emptyDirectory = true;
            await page.reload();
            await tab.waitFor();
            await page.locator('.operator-generations').waitFor();
            assert.equal(await tab.getAttribute('aria-selected'), 'true');
            assert.equal(await jobs.count(), 0);
            assert.equal(await page.getByRole('link', { name: 'Requests', exact: true }).getAttribute('aria-current'), 'page');
            return;
          }
          await page.goto(url());
          // HTTP request counters are observed outside React; no production state is written.
          if (scenario === 'tenant-gate') {
            await observed(() => catalogCalls(state) === 1);
            assert.equal(catalogCalls(state), 1);
            assert.equal(await page.getByRole('link', { name: 'Directory workspace 1', exact: true }).count(), 0);
            assert.equal(state.modules, 0);
            assert.equal(state.calls.some(call => call.path.includes('/data/')), false);
            gate.release();
            await page.getByTestId('directory-workspace').getByText('alpha-1:ready-1', { exact: true }).waitFor();
          } else if (scenario === 'directory-gate') {
            await page.getByText('Loading extension pages…', { exact: true }).waitFor();
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
            assert.equal(state.modules, 0);
            assert.equal(catalogCalls(state), 1);
            // Core navigation and tenant UI work before the directory resolves.
            await page.getByRole('link', { name: 'Identity management', exact: true }).click();
            await page.locator('.tenant-picker select').selectOption('north-1');
            gate.release();
            await page.getByRole('link', { name: 'Directory workspace 1', exact: true }).click();
            await page.getByTestId('directory-workspace').getByText('north-1:ready-1', { exact: true }).waitFor();
          } else if (scenario === 'refresh-scope') {
            await page.getByTestId('directory-workspace').getByText('alpha-1:ready-1', { exact: true }).waitFor();
            assert.equal(catalogCalls(state), 1);
            await page.locator('.tenant-picker select').selectOption('north-1');
            await page.getByTestId('directory-workspace').getByText('north-1:ready-1', { exact: true }).waitFor();
            assert.deepEqual(state.calls.filter(call => call.path.endsWith('/data/health')).map(call => call.tenant), ['alpha-1', 'north-1']);
            assert.equal(catalogCalls(state), 1, 'tenant selection does not reload a session-wide directory');
            await Promise.all([
              page.waitForResponse(response => {
                const url = new URL(response.url());
                return response.request().method() === 'GET' && url.pathname === '/internal/v1/tenants' && url.searchParams.has('limit') && response.ok();
              }),
              page.evaluate(() => window.dispatchEvent(new Event('focus'))),
            ]);
            await painted(page);
            assert.equal(catalogCalls(state), 1, 'same-epoch validation does not reload directory');
            await page.getByRole('link', { name: 'Plugins', exact: true }).click();
            await Promise.all([page.waitForResponse('**/internal/v1/plugins'), page.getByRole('button', { name: 'Refresh plugin catalog', exact: true }).click()]);
            assert.equal(catalogCalls(state), 2);
            state.directoryStatus = 403;
            await Promise.all([page.waitForResponse('**/internal/v1/plugins'), page.getByRole('button', { name: 'Refresh plugin catalog', exact: true }).click()]);
            assert.equal(catalogCalls(state), 3);
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
          } else if (scenario === 'logout-late') {
            await page.getByText('Loading extension pages…', { exact: true }).waitFor();
            await Promise.all([page.waitForResponse('**/operator/auth/logout'), page.getByRole('button', { name: 'Sign out', exact: true }).click()]);
            gate.release();
            await painted(page);
            assert.equal(state.modules, 0);
            assert.equal(await page.getByRole('link', { name: 'Directory workspace 1', exact: true }).count(), 0);
          } else if (scenario === 'two-tabs') {
            await page.getByText('Loading extension pages…', { exact: true }).waitFor();
            const other = await session.newPage();
            await other.goto(url('tenants'));
            await Promise.all([other.waitForResponse('**/operator/auth/logout'), other.getByRole('button', { name: 'Sign out', exact: true }).click()]);
            // Shared-cookie revocation is observed through the existing focus revalidation.
            await page.evaluate(() => window.dispatchEvent(new Event('focus')));
            await observed(() => state.calls.filter(call => call.path === '/operator/auth/session').length >= 3);
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor({ state: 'hidden' });
            state.generation = 2; state.signedIn = true;
            await other.goto(url('tenants'));
            await other.getByRole('link', { name: 'Directory workspace 2', exact: true }).waitFor();
            await page.evaluate(() => window.dispatchEvent(new Event('focus')));
            await page.getByTestId('directory-workspace').getByText('alpha-2:ready-2', { exact: true }).waitFor();
            gate.release();
            await painted(page);
            assert.equal(await page.getByRole('link', { name: 'Directory workspace 1', exact: true }).count(), 0);
            assert.equal(await page.getByTestId('directory-workspace').textContent(), 'alpha-2:ready-2');
            assert.equal(state.calls.filter(call => call.path.endsWith('/data/health') && call.generation === 1).length, 0);
          } else if (scenario === 'directory-denied' || scenario === 'directory-empty') {
            await page.getByText(scenario === 'directory-denied' ? 'The extension directory is unavailable. Try again.' : 'This page is not in the current extension directory.', { exact: false }).waitFor();
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
            assert.equal(catalogCalls(state), 1);
            assert.equal(state.modules, 0);
            if (scenario === 'directory-denied') {
              state.directoryStatus = 200;
              await page.getByRole('button', { name: 'Retry', exact: true }).click();
              await page.getByTestId('directory-workspace').getByText('alpha-1:ready-1', { exact: true }).waitFor();
              assert.equal(catalogCalls(state), 2, 'explicit retry performs one new checked read');
            }
          } else {
            // Deliver the stale response to an established shell, independently
            // of the relative arrival order of the tenant and directory reads.
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
            await observed(() => catalogCalls(state) === 1);
            gate.release();
            await observed(() => catalogCalls(state) === 2);
            await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor({ state: 'hidden' });
            await painted(page);
            assert.equal(catalogCalls(state), 2);
            assert.equal(state.modules, 0);
            assert.equal(await page.getByRole('link', { name: 'Directory workspace 1', exact: true }).count(), 0);
            assert.ok(state.calls.filter(call => call.path === '/operator/auth/session').length <= 2, 'mismatch recovery remains bounded');
          }
          assert.equal(state.calls.some(call => call.authorization), false, 'all consumers use the same browser session');
        } finally { gate.release(); await session.close(); }
      });
    }
  } finally { await browser.close(); await server.close(); }
});
