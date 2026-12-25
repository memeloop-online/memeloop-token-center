import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import { chromium } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

const webRoot = fileURLToPath(new URL('..', import.meta.url));

declare global {
  interface Window {
    routeLoadingFixture: {
      calls: string[];
      aborted: string[];
      release: (name: string) => void;
      routeWrites: Array<Record<string, unknown>>;
    };
  }
}

test('route credentials stay off the list critical path and load inside an opened form', { timeout: 30_000 }, async (context) => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for the route loading CI gate');
    return context.skip('a local Chromium runtime is required for route loading behavior assertions');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html`);
    await page.getByText('fixture-public-model', { exact: true }).waitFor();
    const initialCalls = await page.evaluate(() => window.routeLoadingFixture.calls);
    const initialRouteCalls = initialCalls.filter((call) => new URL(call, 'http://fixture').pathname === '/internal/v1/model-routes');
    const initialKeyCalls = initialCalls.filter((call) => new URL(call, 'http://fixture').pathname === '/internal/v1/keys');
    assert.equal(initialRouteCalls.length, 1, 'route list must have a one-request critical path');
    assert.equal(initialKeyCalls.length, 0, 'credential inventory must stay off the initial route-list path');

    await page.locator('.create-journey [data-workspace-toggle]').click();
    await page.waitForFunction(() => window.routeLoadingFixture.calls.some((call) => {
      const url = new URL(call, location.origin);
      return url.pathname === '/internal/v1/keys' && !url.searchParams.has('key_id');
    }));
    let openedCalls = await page.evaluate(() => window.routeLoadingFixture.calls);
    assert.equal(openedCalls.filter((call) => new URL(call, 'http://fixture').pathname === '/internal/v1/keys').length, 1,
      'opening create performs one authoritative credential inventory read');

    await page.getByRole('group', { name: '3. Model access', exact: true }).waitFor();
    await page.getByRole('group', { name: 'Individual credential grants (0)', exact: true }).waitFor();
    const credentialField = page.locator('.create-journey .multi-combobox').filter({
      has: page.getByRole('combobox', { name: 'Grant to specific credentials', exact: true }),
    });
    await page.evaluate(() => { document.documentElement.dataset.theme = 'light'; });
    await credentialField.getByRole('combobox').fill('00000000-0000-4000-8000-000000000001');
    await credentialField.getByRole('alert').waitFor();
    openedCalls = await page.evaluate(() => window.routeLoadingFixture.calls);
    const exactCalls = openedCalls.filter((call) => {
      const url = new URL(call, 'http://fixture');
      return url.pathname === '/internal/v1/keys' && url.searchParams.has('key_id');
    });
    assert.equal(exactCalls.length, 1, 'a UUID query in the opened form performs one bounded exact lookup');
    const colors = await credentialField.evaluate((field) => {
      const textReference = document.createElement('span');
      textReference.style.color = 'var(--picker-text)';
      const actionReference = document.createElement('button');
      actionReference.className = 'secondary';
      field.append(textReference, actionReference);
      const semanticText = getComputedStyle(textReference).color;
      const semanticAction = getComputedStyle(actionReference).color;
      textReference.remove();
      actionReference.remove();
      return {
        semanticText,
        semanticAction,
        alert: getComputedStyle(field.querySelector<HTMLElement>('[role="alert"]')!).color,
        retry: getComputedStyle(field.querySelector<HTMLElement>('button.secondary')!).color,
      };
    });
    assert.equal(colors.alert, colors.semanticText, 'light-theme error uses the readable picker text token');
    assert.equal(colors.retry, colors.semanticAction, 'light-theme retry uses the existing secondary-action token');
  } finally {
    await browser.close();
    await server.close();
  }
});


test('route account choices retain the scoped account beyond the first server page', { timeout: 30_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-accounts`);
    await page.getByText('fixture-public-model', { exact: true }).waitFor();
    await page.locator('.route-list-source-name').filter({ hasText: 'Last page account' }).waitFor();
    const reads = await page.evaluate(() => window.routeLoadingFixture.calls.filter(path => path.startsWith('/internal/v1/upstreams?')));
    assert.equal(reads.length, 2);
    const next = new URL(reads[1]!, 'https://fixture.invalid').searchParams;
    assert.equal(next.get('tenant_external_id'), 'tenant-route-loading');
    assert.equal(next.get('before_id'), 'account-002');
    assert.equal(next.get('before_created_at'), '42');
  } finally { await browser.close(); await server.close(); }
});


test('route first page and route groups render independently while edits preserve existing grants', { timeout: 45_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-routes&hold-route-tail&hold-candidates&hold-route-groups&preserve-edit-grants`);

    const firstRow = page.locator('[data-route-id="tenant-route-loading-route-000"]');
    await firstRow.getByText('fixture-public-model', { exact: true }).waitFor();
    await page.waitForFunction(() => window.routeLoadingFixture.calls.some((call) => call.includes('before_created_at')));
    assert.equal(await firstRow.getByText('fixture-public-model', { exact: true }).count(), 1, 'the first page is visible while the second page is still pending');
    assert.equal(await page.locator('.route-list-source-name').filter({ hasText: 'Fixture account' }).count(), 0, 'candidate accounts are still pending');

    await firstRow.getByRole('button', { name: 'Edit', exact: true }).click();
    const editor = page.getByRole('region', { name: 'Edit fixture-public-model', exact: true });
    await editor.waitFor();
    const publicModel = editor.getByRole('textbox', { name: /^Client request name/ });
    await publicModel.fill('Edited while catalogs load');

    await page.evaluate(() => window.routeLoadingFixture.release('route-groups'));
    await page.locator('[data-group-kind="route"]').getByText('Existing route group', { exact: true }).waitFor();
    assert.equal(await publicModel.inputValue(), 'Edited while catalogs load', 'a delayed route-group list does not replace the open edit draft');

    await page.evaluate(() => window.routeLoadingFixture.release('candidates'));
    const sourceName = page.locator('.route-list-source-name').filter({ hasText: 'Fixture account' });
    await page.waitForFunction(() => [...document.querySelectorAll('.route-list-source-name')].some(node => node.textContent?.includes('Fixture account')));
    assert.equal((await sourceName.textContent())?.includes('Fixture account'), true, 'the candidate catalog arrived while the edit panel covers the route list');
    assert.equal(await publicModel.inputValue(), 'Edited while catalogs load', 'a delayed candidate catalog does not replace the open edit draft');

    await page.evaluate(() => window.routeLoadingFixture.release('route-tail'));
    await page.waitForFunction(() => document.querySelector('.model-route-list')?.getAttribute('aria-rowcount') === '102');
    assert.equal(await publicModel.inputValue(), 'Edited while catalogs load', 'routes from later pages do not replace the open edit draft');

    await publicModel.fill('Last page route model');
    const preview = editor.getByRole('region', { name: 'Configured priorities (not actual routing order)' });
    await editor.getByText(/authorization, account health, session preferences, and group strategies/).waitFor();
    const priority = editor.getByRole('spinbutton', { name: 'Priority', exact: true });
    const groups = preview.getByRole('listitem');
    await groups.getByText('Tied', { exact: true }).waitFor();
    assert.equal(await groups.count(), 1);
    assert.equal(await groups.locator(':scope > div').count(), 2);
    await groups.getByText('Current draft', { exact: true }).waitFor();
    await priority.fill('10');
    await groups.nth(1).getByText('Current draft', { exact: true }).waitFor();
    assert.equal(await groups.count(), 2);
    assert.equal(await preview.getByText('Tied', { exact: true }).count(), 0);
    await priority.fill('-10');
    await groups.first().getByText('Current draft', { exact: true }).waitFor();
    await publicModel.fill('Edited while catalogs load');
    await preview.waitFor({ state: 'detached' });
    await editor.getByRole('button', { name: 'Save', exact: true }).click();
    await page.waitForFunction(() => window.routeLoadingFixture.routeWrites.length === 1);
    const saved = await page.evaluate(() => window.routeLoadingFixture.routeWrites[0]);
    assert.equal(saved?.public_model, 'Edited while catalogs load');
    assert.equal(saved?.priority, -10);
    assert.deepEqual(saved?.route_group_ids, ['existing-route-group']);
    assert.deepEqual(saved?.granted_credential_ids, ['00000000-0000-4000-8000-000000000042']);

    await page.waitForFunction(() => window.routeLoadingFixture.calls.filter((call) => call.includes('before_created_at')).length >= 2);
    await page.evaluate(() => window.routeLoadingFixture.release('route-tail'));
    await page.getByRole('textbox', { name: 'Search client request names or upstream model names', exact: true }).fill('Last page route model');
    await page.locator('[data-route-id="tenant-route-loading-route-100"]').waitFor();
    assert.equal(await page.locator('.model-route-list tbody tr[data-route-id]').count(), 1, 'complete search still reaches the final route page');
  } finally { await browser.close(); await server.close(); }
});


test('route group auto-selection waits for the complete route catalog while manual selection remains available', { timeout: 45_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  const url = `http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-routes&hold-route-tail&auto-select-strategy`;
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(url);
    await page.locator('[data-route-id="tenant-route-loading-route-000"]').waitFor();
    const strategy = page.getByRole('combobox', { name: 'Group routing strategy', exact: true });
    await strategy.locator('option[value="quota-order"]').waitFor({ state: 'attached' });
    await strategy.selectOption('quota-order');
    const quota = page.getByRole('combobox', { name: 'Quota to prioritize', exact: true });
    await quota.locator('option').filter({ hasText: 'Weekly quota' }).waitFor({ state: 'attached' });
    await page.waitForFunction(() => !document.querySelector('.schema-resource-choice [role="status"]'));
    await page.waitForTimeout(100);
    assert.equal(await quota.inputValue(), '', 'a single quota derived from the first route page must not be auto-selected');

    await page.evaluate(() => window.routeLoadingFixture.release('route-tail'));
    await page.waitForFunction(() => document.querySelector('.model-route-list')?.getAttribute('aria-rowcount') === '102');
    await quota.locator('option').filter({ hasText: '5-hour quota' }).waitFor({ state: 'attached' });
    await page.waitForFunction(() => !document.querySelector('.schema-resource-choice [role="status"]'));
    assert.equal(await quota.inputValue(), '', 'a completed multi-account catalog must remain an explicit choice');
    await page.close();

    const manual = await browser.newPage();
    await manual.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await manual.goto(url);
    await manual.locator('[data-route-id="tenant-route-loading-route-000"]').waitFor();
    const manualStrategy = manual.getByRole('combobox', { name: 'Group routing strategy', exact: true });
    await manualStrategy.locator('option[value="quota-order"]').waitFor({ state: 'attached' });
    await manualStrategy.selectOption('quota-order');
    const partialQuota = manual.getByRole('combobox', { name: 'Quota to prioritize', exact: true });
    await partialQuota.locator('option').filter({ hasText: 'Weekly quota' }).waitFor({ state: 'attached' });
    await partialQuota.selectOption({ label: 'Codex · Weekly quota' });
    assert.notEqual(await partialQuota.inputValue(), '', 'an operator may explicitly choose a visible partial-catalog option');
  } finally { await browser.close(); await server.close(); }
});


test('route pagination failure stays visible through editing and retries to the complete catalog', { timeout: 45_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-routes&fail-route-tail-until-retry`);
    const firstRow = page.locator('[data-route-id="tenant-route-loading-route-000"]');
    await firstRow.getByText('fixture-public-model', { exact: true }).waitFor();
    const notice = page.getByRole('alert').filter({ hasText: 'Fixture route tail failed' });
    await notice.waitFor();

    await firstRow.getByRole('button', { name: 'Edit', exact: true }).click();
    const editor = page.getByRole('region', { name: 'Edit fixture-public-model', exact: true });
    const publicModel = editor.getByRole('textbox', { name: /^Client request name/ });
    await publicModel.fill('Draft preserved during retry');
    assert.equal(await notice.isVisible(), true, 'opening and editing a route must not clear the pagination failure');

    await notice.getByRole('button', { name: 'Retry', exact: true }).click();
    await page.waitForFunction(() => document.querySelector('.model-route-list')?.getAttribute('aria-rowcount') === '102');
    assert.equal(await notice.count(), 0, 'a successful complete retry clears the persistent failure');
    assert.equal(await publicModel.inputValue(), 'Draft preserved during retry');
  } finally { await browser.close(); await server.close(); }
});


test('route focus waits for its later page and tenant switches abort pending route and group reads', { timeout: 45_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const focused = await browser.newPage();
    await focused.addInitScript(() => {
      localStorage.setItem('mtc-locale', 'en');
      sessionStorage.setItem('mtc-route-focus-v1', JSON.stringify({ tenant: 'tenant-route-loading', routeId: 'tenant-route-loading-route-100' }));
    });
    await focused.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-routes&hold-route-tail`);
    await focused.locator('[data-route-id="tenant-route-loading-route-000"]').waitFor();
    await focused.waitForFunction(() => window.routeLoadingFixture.calls.some((call) => call.includes('before_created_at')));
    await focused.evaluate(() => window.routeLoadingFixture.release('route-tail'));
    await focused.waitForFunction(() => document.activeElement?.getAttribute('data-route-id') === 'tenant-route-loading-route-100');
    await focused.close();

    const switched = await browser.newPage();
    await switched.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await switched.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?paged-routes&hold-route-tail&hold-route-groups&tenant-switch`);
    await switched.locator('[data-route-id="tenant-route-loading-route-000"]').waitFor();
    await switched.waitForFunction(() => {
      const calls = window.routeLoadingFixture.calls;
      return calls.some((call) => call.includes('before_created_at')) && calls.some((call) => call.startsWith('/internal/v1/route-groups?'));
    });
    await switched.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await switched.locator('[data-route-id="tenant-route-switched-route-000"]').waitFor();
    await switched.waitForFunction(() => {
      const aborted = window.routeLoadingFixture.aborted;
      return aborted.some((call) => call.startsWith('/internal/v1/model-routes?') && call.includes('before_created_at'))
        && aborted.some((call) => call.startsWith('/internal/v1/route-groups?'));
    });
    assert.equal(await switched.locator('[data-route-id^="tenant-route-loading-"]').count(), 0, 'aborted tenant data never publishes after the switch');
    await switched.evaluate(() => { window.routeLoadingFixture.release('route-tail'); window.routeLoadingFixture.release('route-groups'); });
    await switched.waitForTimeout(100);
    assert.equal(await switched.locator('[data-route-id^="tenant-route-loading-"]').count(), 0);
  } finally { await browser.close(); await server.close(); }
});


test('route first catalog failure clears the section loading state and retries', { timeout: 45_000 }, async context => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    return context.skip('Chromium runtime required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-loading.html?fail-catalog-until-retry`);
    const notice = page.getByRole('alert').filter({ hasText: 'Fixture catalog failed' });
    await notice.waitFor();
    await page.locator('[data-route-id="route-loading-fixture"]').waitFor();
    assert.equal(await page.locator('.mtc-loading-progress[data-loading-active]').count(), 0, 'a failed first catalog read must stop the section loading state');
    await notice.getByRole('button', { name: 'Retry', exact: true }).click();
    await notice.waitFor({ state: 'detached' });
    await page.waitForFunction(() => window.routeLoadingFixture.calls.filter(call => new URL(call, 'http://fixture').pathname === '/internal/v1/provider-types').length >= 2);
    await page.waitForFunction(() => !document.querySelector('.mtc-loading-progress[data-loading-active]'));
    assert.equal(await page.locator('.mtc-loading-progress[data-loading-active]').count(), 0, 'a successful catalog retry returns to a settled loading state');
  } finally { await browser.close(); await server.close(); }
});
