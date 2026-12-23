import assert from 'node:assert/strict';
import { mkdirSync } from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import { chromium, type Page } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { translationCatalogs } from '../src/i18n.js';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

const webRoot = fileURLToPath(new URL('..', import.meta.url));

async function waitForInitialServiceCredential(page: Page, scenario: 'service-plaintext' | 'service-scope-aba') {
  const credential = page.getByText('Existing service credential', { exact: true });
  try {
    await credential.waitFor();
  } catch (reason) {
    const directory = join(webRoot, 'e2e-artifacts/ui-system/loading/credential-visibility');
    mkdirSync(directory, { recursive: true });
    const ancestors = await credential.evaluate((element) => {
      const chain: Element[] = [];
      for (let ancestor: Element | null = element; ancestor; ancestor = ancestor.parentElement) chain.push(ancestor);
      return chain.map((ancestor) => {
        const style = getComputedStyle(ancestor);
        const bounds = ancestor.getBoundingClientRect();
        return {
          tag: ancestor.tagName, classes: [...ancestor.classList], hidden: ancestor.hasAttribute('hidden'),
          ariaHidden: ancestor.getAttribute('aria-hidden'), display: style.display, visibility: style.visibility,
          contentVisibility: style.contentVisibility, overflow: style.overflow, fontSize: style.fontSize,
          gridTemplateColumns: style.gridTemplateColumns, minWidth: style.minWidth, flex: style.flex,
          bounds: { x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height },
        };
      });
    }).catch((error: unknown) => ({ capture_error: error instanceof Error ? error.message : String(error) }));
    await writeFile(join(directory, `${scenario}.json`), JSON.stringify({
      evidence_kind: 'synthetic', integrated_sha: process.env.GITHUB_SHA ?? null, scenario,
      failure: reason instanceof Error ? reason.message : String(reason), ancestors,
    }, null, 2));
    await page.screenshot({ path: join(directory, `${scenario}.png`), fullPage: true }).catch(() => undefined);
    throw reason;
  }
}

declare global {
  interface Window {
    releaseServiceDirectoryPage: (status: number) => void;
    credentialFixture: {
      calls: string[];
      requests: Array<{
        method: string;
        path: string;
        cache?: RequestCache;
        credentials?: RequestCredentials;
        referrerPolicy?: ReferrerPolicy;
        hasSignal: boolean;
        body?: string;
      }>;
      releaseIssue: (token: string) => void;
      releaseServiceEdit: (status: number) => void;
      releaseClientEdit: (status: number) => void;
      releaseRoutingResponse: (status: number) => void;
      releaseCredentialScopeA: () => void;
      releaseCredentialCursor: () => void;
      createdObjectUrls: string[];
      revokedObjectUrls: string[];
    };
  }
}

async function calls(page: import('playwright').Page) {
  return page.evaluate(() => window.credentialFixture.calls);
}

async function nextPaint(page: import('playwright').Page) {
  await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}

test('credential route access retries incomplete catalogs and finds models beyond the first page', { timeout: 60_000 }, async (context) => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium is required');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer!.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&route-pages&route-page-failure`);
    await page.getByText('Research workspace', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'More actions', exact: true }).click();
    await page.getByRole('menuitem', { name: 'Edit', exact: true }).click();
    const editor = page.locator('.inline-editor .routing-editor');
    await editor.getByRole('button', { name: 'Individual model grants (1)', exact: true }).click();
    const input = editor.getByRole('combobox', { name: 'Individual relay models', exact: true });
    await input.fill('gpt-6-astra');
    await editor.getByRole('alert').first().waitFor();
    assert.equal(await page.getByText('No matches', { exact: true }).count(), 0, 'a failed second page is not a search miss');
    await page.evaluate(() => { document.documentElement.dataset.routeCatalogAvailable = 'true'; });
    await editor.getByRole('button', { name: 'Retry', exact: true }).first().click();
    await editor.locator('.selection-chip').filter({ hasText: 'Spark disabled' }).waitFor();
    await input.fill('gpt-6-astra');
    const astra = page.getByRole('option').filter({ hasText: 'gpt-6-astra' });
    await astra.waitFor();
    assert.match(await astra.innerText(), /Personal Kimi/, 'the older model identifies its account');
    const routeCalls = (await calls(page)).filter(path => path.startsWith('/internal/v1/model-routes'));
    assert.equal(routeCalls.length, 7, 'first page, four automatic 503 attempts, then a complete two-page retry; searching does not refetch');
    await astra.click();
    await input.press('Escape');
    await page.locator('.inline-editor.form-panel').getByRole('button', { name: 'Save', exact: true }).click();
    await page.waitForFunction(() => window.credentialFixture.requests.some(request => request.method === 'PUT' && request.path.endsWith('/key-form/routing')));
    const saved = await page.evaluate(() => window.credentialFixture.requests.find(request => request.method === 'PUT' && request.path.endsWith('/key-form/routing'))!);
    assert.deepEqual(JSON.parse(saved.body!).route_ids, ['00000000-0000-4000-8000-000000000004', '00000000-0000-4000-8000-000000000006'], 'adding an older model preserves the existing disabled grant');
  } finally { await browser.close(); await server.close(); }
});

test('credential workspaces isolate loads and preserve issued service plaintext', { timeout: 120_000 }, async (context) => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for the credential workspace CI gate');
    return context.skip('a local Chromium runtime is required for credential workspace behavior assertions');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  const fixture = (scenario: string) => `http://127.0.0.1:${address.port}/e2e/fixtures/operator-credential-workspace.html?scenario=${scenario}`;
  try {
    const allTenants = await browser.newPage();
    await allTenants.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await allTenants.goto(fixture('all-tenants'));
    await allTenants.getByText('All tenant client', { exact: true }).waitFor();
    await allTenants.getByText('Tenant: tenant-visible', { exact: false }).waitFor();
    const allTenantBalance = allTenants.getByText('Available:', { exact: false });
    assert.equal(await allTenantBalance.count(), 1);
    assert.doesNotMatch(await allTenantBalance.innerText(), /9,223,372,036,854/, 'a large prepaid balance stays compact in the row');
    assert.match(await allTenantBalance.getAttribute('title') ?? '', /9,223,372,036,854\.775807/, 'the complete prepaid balance remains available in the tooltip');
    assert.equal(await allTenants.getByText('key-all', { exact: true }).count(), 0, 'technical credential IDs are not part of the list reading path');
    await allTenants.getByRole('button', { name: 'More actions', exact: true }).click();
    assert.equal(await allTenants.getByRole('menuitem', { name: 'Edit', exact: true }).isDisabled(), true);
    const limits = allTenants.getByRole('menuitem', { name: 'Current limit state', exact: true });
    assert.equal(await limits.isDisabled(), false, 'stable key ID permits a read-only limit lookup without selecting a tenant');
    await limits.click();
    await allTenants.waitForFunction(() => window.credentialFixture.calls.some((call) => call.endsWith('/keys/key-all/limits')));
    assert.equal((await calls(allTenants)).some((call) => call.startsWith('/internal/v1/model-routes')), false, 'all-tenant key review must not fetch route editors');

    const routeFailure = await browser.newPage();
    await routeFailure.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await routeFailure.goto(fixture('route-failure'));
    await routeFailure.getByText('Route failure client', { exact: true }).waitFor();
    await routeFailure.getByRole('alert').getByText('route catalog unavailable', { exact: true }).waitFor();
    assert.equal(await routeFailure.getByText('Route failure client', { exact: true }).count(), 1, 'a route error cannot hide a successfully loaded key page');

    const clientCopy = await browser.newPage();
    await clientCopy.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await clientCopy.goto(fixture('client-copy'));
    await clientCopy.getByText('Copyable client', { exact: true }).waitFor();
    await clientCopy.getByText(translationCatalogs.en['policy.unlimited'], { exact: true }).waitFor();
    await clientCopy.getByRole('button', { name: 'More actions', exact: true }).click();
    await clientCopy.getByRole('menuitem', { name: 'Current limit state', exact: true }).click();
    const unlimitedSnapshot = clientCopy.locator('.limit-snapshot');
    await unlimitedSnapshot.getByText('Unlimited', { exact: true }).waitFor();
    await unlimitedSnapshot.getByRole('heading', { name: 'Recorded costs', exact: true }).waitFor();
    assert.equal(await unlimitedSnapshot.getByText('RPM', { exact: true }).count(), 0);
    await clientCopy.locator('.create-journey [data-workspace-toggle]').getByText('Close', { exact: true }).click();
    await clientCopy.getByRole('button', { name: 'Copy credential', exact: true }).click();
    const copyPanel = clientCopy.locator('.credential-secret-priority');
    await copyPanel.getByText('mtc_client_copied', { exact: true }).waitFor();
    await clientCopy.getByRole('status').filter({ hasText: 'Copyable client credential is ready. Select the value or use Copy credential.' }).waitFor();
    assert.equal(await clientCopy.getByRole('dialog').count(), 0, 'copy is a direct, confirmation-free action');
    assert.equal(await clientCopy.locator('html').getAttribute('data-copied-fixture-credential'), null, 'fetching a credential never writes it to the clipboard implicitly');
    await copyPanel.getByRole('button', { name: 'Copy credential', exact: true }).click();
    await clientCopy.getByRole('status').filter({ hasText: 'Copied Copyable client credential.' }).waitFor();
    assert.equal(await clientCopy.locator('html').getAttribute('data-copied-fixture-credential'), 'true', 'the explicit panel copy uses the original value, not the credential ID');
    const copyRequest = await clientCopy.evaluate(() => window.credentialFixture.requests.find((request) => request.path.endsWith('/keys/key-copy/copy')));
    assert.deepEqual(copyRequest, {
      method: 'POST',
      path: '/internal/v1/keys/key-copy/copy',
      cache: 'no-store',
      credentials: 'same-origin',
      referrerPolicy: 'no-referrer',
      hasSignal: true,
    });
    assert.equal(await clientCopy.evaluate(() => window.credentialFixture.requests.some(request => request.path.endsWith('/rotate'))), false, 'copy never rotates the credential');
    await copyPanel.getByRole('button', { name: 'Close', exact: true }).click();
    await clientCopy.getByRole('button', { name: 'More actions', exact: true }).click();
    await clientCopy.getByRole('menuitem', { name: 'Edit', exact: true }).click();
    const valueEditor = clientCopy.getByRole('region', { name: 'Credential value', exact: true });
    const actualValue = valueEditor.getByLabel('Original credential value', { exact: true });
    await actualValue.waitFor();
    await clientCopy.waitForFunction(() => document.querySelector<HTMLInputElement>('[aria-label="Credential value"] input')?.value === 'mtc_client_copied');
    assert.equal(await actualValue.getAttribute('type'), 'text', 'opening Edit reads the actual value without revealing or copying');
    await actualValue.fill('mtc_client_known_original');
    await valueEditor.getByRole('button', { name: 'Save credential', exact: true }).click();
    await clientCopy.getByRole('status').filter({ hasText: 'Credential saved and read back.' }).first().waitFor();
    await clientCopy.waitForFunction(() => document.querySelector<HTMLInputElement>('[aria-label="Credential value"] input')?.value === 'mtc_client_known_original');
    assert.equal(await actualValue.inputValue(), 'mtc_client_known_original');
    await clientCopy.waitForFunction(() => window.credentialFixture.requests.some(request => request.method === 'PUT' && request.path === '/internal/v1/keys/key-copy/credential'));
    assert.equal(await clientCopy.getByText('mtc_client_known_original', { exact: true }).count(), 0, 'a submitted original never enters the credential list');
    const manualCopy = await browser.newPage();
    await manualCopy.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await manualCopy.goto(`${fixture('client-copy')}&clipboard-failure`);
    await manualCopy.getByText('Copyable client', { exact: true }).waitFor();
    await manualCopy.getByRole('button', { name: 'Copy credential', exact: true }).click();
    await manualCopy.getByText('mtc_client_copied', { exact: true }).waitFor();
    await manualCopy.locator('.credential-secret-priority').getByRole('button', { name: 'Copy credential', exact: true }).click();
    await manualCopy.getByRole('alert').filter({ hasText: 'Clipboard access is unavailable. Select the value above and copy it manually.' }).waitFor();
    assert.equal(await manualCopy.locator('.credential-revealed-value').evaluate((element) => getComputedStyle(element).userSelect), 'all', 'the revealed original remains selectable when clipboard access is unavailable');
    assert.equal(await manualCopy.getByRole('dialog').count(), 0);
    await manualCopy.close();

    for (const [mode, expected] of [
      ['missing-original', 'Submit the current credential value before copying.'],
      ['suspended', 'This credential is suspended. Enable it to copy.'],
      ['revoked', 'This credential has been revoked.'],
    ] as const) {
      const unavailableCopy = await browser.newPage();
      await unavailableCopy.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      await unavailableCopy.goto(`${fixture('client-copy')}&${mode}`);
      const disabledCopy = unavailableCopy.getByRole('button', { name: 'Copy credential', exact: true });
      await disabledCopy.waitFor();
      assert.equal(await disabledCopy.isDisabled(), true);
      await disabledCopy.locator('..').focus();
      await unavailableCopy.getByRole('tooltip').filter({ hasText: expected }).waitFor();
      assert.equal(await unavailableCopy.evaluate(() => window.credentialFixture.requests.some(request => request.path.endsWith('/keys/key-copy/copy'))), false, `${mode} never submits a copy request`);
      await unavailableCopy.close();
    }

    const race = await browser.newPage();
    await race.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await race.goto(fixture('scope-race'));
    await race.waitForFunction(() => window.credentialFixture.calls.some((call) => call.includes('tenant_external_id=tenant-a')));
    await race.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await race.getByText('Scope B client', { exact: true }).waitFor();
    await race.evaluate(() => window.credentialFixture.releaseCredentialScopeA());
    await nextPaint(race);
    assert.equal(await race.getByText('Scope A client', { exact: true }).count(), 0, 'a late aborted scope cannot overwrite the replacement scope or release its request identity');

    const lock = await browser.newPage();
    await lock.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await lock.goto(fixture('scope-lock'));
    await lock.waitForFunction(() => window.credentialFixture.calls.some((call) => call.includes('tenant_external_id=tenant-a')));
    await lock.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await lock.getByText('Scope B 101', { exact: true }).waitFor();
    const loadMore = lock.locator('.load-more button');
    await loadMore.click();
    await lock.waitForFunction(() => window.credentialFixture.calls.some((call) => call.startsWith('/internal/v1/keys?') && call.includes('before_id=')));
    await lock.evaluate(() => window.credentialFixture.releaseCredentialScopeA());
    await nextPaint(lock);
    assert.equal(await loadMore.isDisabled(), true, 'the stale scope cannot release the active cursor request identity');
    assert.equal(await lock.getByText('Scope A client', { exact: true }).count(), 0, 'the old scope remains invisible while a replacement cursor page is pending');
    await lock.evaluate(() => window.credentialFixture.releaseCredentialCursor());
    await lock.getByText('Scope B older client', { exact: true }).waitFor();
    const cursorCalls = (await calls(lock)).filter((call) => call.startsWith('/internal/v1/keys?') && call.includes('before_id='));
    assert.equal(cursorCalls.length, 1, 'the stale scope cannot release the active cursor request for a second load');
    await Promise.all([allTenants.close(), routeFailure.close(), clientCopy.close(), race.close(), lock.close()]);

    const filters = await browser.newPage();
    await filters.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await filters.goto(fixture('client-filter'));
    await filters.getByText('Recent client', { exact: true }).waitFor();
    const initialKeyQuery = (await calls(filters)).find(call => new URL(call, 'http://fixture.invalid').pathname === '/internal/v1/keys');
    assert.ok(initialKeyQuery);
    assert.equal(new URL(initialKeyQuery, 'http://fixture.invalid').searchParams.get('status'), 'active', 'the initial request filters active credentials before pagination');
    await filters.getByRole('searchbox').fill('100%_literal');
    await filters.getByText('Matching older client', { exact: true }).waitFor();
    assert.equal(await filters.getByText('Recent client', { exact: true }).count(), 0, 'search replaces the page with a server-filtered result, not a local match');
    await filters.getByRole('combobox', { name: 'Status', exact: true }).selectOption('revoked');
    await filters.waitForFunction(() => window.credentialFixture.calls.some(call => new URL(call, location.origin).searchParams.get('status') === 'revoked'));
    await filters.getByRole('combobox', { name: 'Status', exact: true }).selectOption('all');
    await filters.waitForFunction(() => window.credentialFixture.calls.some(call => {
      const url = new URL(call, location.origin);
      return url.pathname === '/internal/v1/keys' && url.searchParams.get('search') === '100%_literal' && !url.searchParams.has('status');
    }));
    assert.equal((await calls(filters)).filter(call => call.startsWith('/internal/v1/model-routes')).length, 1, 'search does not refetch unrelated route catalogs');
    await filters.close();

    const lifecycle = await browser.newPage();
    await lifecycle.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await lifecycle.goto(fixture('client-lifecycle'));
    await lifecycle.getByText('Manual workspace', { exact: true }).waitFor();
    const source = lifecycle.getByRole('combobox', { name: 'Created via', exact: true });
    assert.equal(await source.inputValue(), 'all');
    assert.deepEqual(await source.locator('option').evaluateAll(options => options.map(option => option.getAttribute('value')).sort()), ['all', 'api', 'manual', 'unknown']);
    await lifecycle.getByText('API workspace', { exact: true }).waitFor();
    const initialList = (await calls(lifecycle)).find(call => call.startsWith('/internal/v1/keys?'));
    assert.ok(initialList);
    const initialFilters = new URL(initialList, 'http://fixture.invalid').searchParams;
    assert.equal(initialFilters.get('tenant_external_id'), 'default');
    assert.equal(initialFilters.get('status'), 'active');
    assert.equal(initialFilters.has('creation_source'), false);
    await source.selectOption('manual');
    await lifecycle.getByText('API workspace', { exact: true }).waitFor({ state: 'hidden' });
    await lifecycle.getByText('Manual workspace', { exact: true }).waitFor();
    await source.selectOption('api');
    await lifecycle.getByText('API workspace', { exact: true }).waitFor();
    await lifecycle.getByText('Manual workspace', { exact: true }).waitFor({ state: 'hidden' });
    await source.selectOption('all');
    await lifecycle.getByText('Manual workspace', { exact: true }).waitFor();
    await lifecycle.getByText('API workspace', { exact: true }).waitFor();
    await lifecycle.getByRole('button', { name: 'Select current page', exact: true }).click();
    await lifecycle.getByRole('button', { name: 'Delete selected (2)', exact: true }).click();
    await lifecycle.getByRole('dialog').getByRole('button', { name: 'Cancel', exact: true }).click();
    assert.equal((await calls(lifecycle)).some(call => call === '/internal/v1/keys/delete'), false, 'cancel never submits deletion');
    await lifecycle.getByRole('button', { name: 'Delete selected (2)', exact: true }).click();
    await lifecycle.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await lifecycle.getByRole('status').filter({ hasText: '2 credentials deleted.' }).waitFor();
    assert.equal(await lifecycle.getByText('Manual workspace', { exact: true }).count(), 0);
    const deletions = await lifecycle.evaluate(() => window.credentialFixture.requests.filter(request => request.path === '/internal/v1/keys/delete'));
    assert.equal(deletions.length, 1);
    assert.deepEqual(JSON.parse(deletions[0]!.body!), { tenant_external_id: 'default', key_ids: ['key-manual', 'key-api'] });
    await lifecycle.close();

    const plaintext = await browser.newPage();
    plaintext.setDefaultTimeout(10_000);
    await plaintext.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await plaintext.goto(fixture('service-plaintext'));
    await waitForInitialServiceCredential(plaintext, 'service-plaintext');
    await plaintext.getByRole('button', { name: 'Create service credential form', exact: true }).click();
    const plaintextForm = plaintext.locator('form.service-credential-create');
    await plaintextForm.getByRole('textbox', { name: 'Name', exact: true }).fill('Plaintext integration');
    assert.equal(await plaintextForm.getByRole('textbox', { name: 'Tenant scope', exact: true }).inputValue(), 'tenant-a');
    await plaintextForm.getByRole('button', { name: 'Select read-only statistics only', exact: true }).click();
    assert.equal(await plaintextForm.getByRole('checkbox', { name: 'Read requests and usage (requests:read)', exact: true }).isChecked(), true);
    assert.equal(await plaintextForm.getByRole('checkbox', { name: 'Manage client credentials (keys:write)', exact: true }).isChecked(), false);
    const create = plaintext.getByRole('button', { name: 'Create service credential', exact: true });
    await create.evaluate((button) => {
      (button as HTMLButtonElement).click();
      (button as HTMLButtonElement).click();
    });
    await plaintext.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'POST' && request.path === '/internal/v1/service-tokens').length === 1);
    await plaintext.evaluate(() => window.credentialFixture.releaseIssue('mts_service_secret_first'));
    await plaintext.getByText('mts_service_secret_first', { exact: true }).waitFor();
    const oneTimePanel = plaintext.locator('aside.one-time');
    assert.equal(await oneTimePanel.getAttribute('role'), null, 'rendering plaintext must not announce it as a live region');
    assert.equal(await oneTimePanel.locator('code').evaluate((element) => element.closest('[role="status"], [aria-live]') === null), true);
    await oneTimePanel.getByRole('button', { name: 'Copy credential', exact: true }).click();
    await plaintext.getByRole('alert').getByText('Copy failed. Use download or select the credential above manually.', { exact: true }).waitFor();
    assert.equal(await plaintext.locator('textarea').count(), 0, 'a throwing clipboard fallback clears and removes its plaintext node');
    const secretWrites = await plaintext.evaluate(() => window.credentialFixture.requests.filter(request => request.method !== 'GET' && request.path.includes('/service-tokens')).map(request => request.path));
    assert.deepEqual(secretWrites, ['/internal/v1/service-tokens'], 'copying the current receipt must not retrieve, rotate, or issue a credential');
    await plaintext.getByRole('button', { name: 'Download credential', exact: true }).click();
    await plaintext.waitForFunction(() => window.credentialFixture.createdObjectUrls.length === 1 && window.credentialFixture.revokedObjectUrls[0] === window.credentialFixture.createdObjectUrls[0]);
    assert.equal(await create.isDisabled(), true, 'visible plaintext blocks another service credential issuance');
    assert.equal(await plaintext.getByRole('button', { name: 'Rotate service credential', exact: true }).isDisabled(), true, 'visible plaintext blocks rotation from replacing it');
    plaintext.once('dialog', (dialog) => void dialog.accept());
    await plaintext.getByRole('button', { name: 'Close', exact: true }).click();
    await plaintext.getByText('mts_service_secret_first', { exact: true }).waitFor({ state: 'detached' });
    await plaintext.waitForFunction(() => Array.from(document.querySelectorAll('button')).some((button) => button.textContent === 'Create service credential' && !button.disabled));
    assert.equal(await create.isDisabled(), false, 'confirmed dismissal clears plaintext and releases issuance controls');
    assert.equal(await plaintext.getByRole('button', { name: 'Rotate service credential', exact: true }).isDisabled(), false);

    const aba = await browser.newPage();
    aba.setDefaultTimeout(10_000);
    await aba.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await aba.goto(fixture('service-scope-aba'));
    await waitForInitialServiceCredential(aba, 'service-scope-aba');
    await aba.getByRole('button', { name: 'Create service credential form', exact: true }).click();
    const abaForm = aba.locator('form.service-credential-create');
    await abaForm.getByRole('textbox', { name: 'Name', exact: true }).fill('Scoped integration');
    await abaForm.getByRole('button', { name: 'Select read-only statistics only', exact: true }).click();
    const abaCreate = aba.getByRole('button', { name: 'Create service credential', exact: true });
    await abaCreate.click();
    await aba.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'POST' && request.path === '/internal/v1/service-tokens').length === 1);
    await aba.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await aba.getByText('Tenant tenant-b', { exact: true }).waitFor();
    await aba.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await aba.getByText('Tenant tenant-a', { exact: true }).waitFor();
    await aba.evaluate(() => window.credentialFixture.releaseIssue('mts_service_secret_stale'));
    await nextPaint(aba);
    assert.equal(await aba.getByText('mts_service_secret_stale', { exact: true }).count(), 0, 'an old response cannot reappear after an A-B-A scope transition');
    await aba.getByRole('button', { name: 'Create service credential form', exact: true }).click();
    await aba.getByRole('button', { name: 'Create service credential', exact: true }).waitFor();
    assert.equal(await abaCreate.isDisabled(), false, 'scope cleanup releases the stale operation guard');
    await abaForm.getByRole('textbox', { name: 'Name', exact: true }).fill('Current integration');
    await abaForm.getByRole('button', { name: 'Select read-only statistics only', exact: true }).click();
    await abaCreate.click();
    await aba.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'POST' && request.path === '/internal/v1/service-tokens').length === 2);
    await aba.evaluate(() => window.credentialFixture.releaseIssue('mts_service_secret_current'));
    await aba.getByText('mts_service_secret_current', { exact: true }).waitFor();

    // Exercise the actual page and shipped schemas on this same server.
    for (const locale of ['en', 'zh-CN'] as const) {
      const client = await browser.newPage({ viewport: { width: 390, height: 844 } });
      client.setDefaultTimeout(5_000);
      await client.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await client.goto(`${fixture('client-form')}&account-catalog-failure`);
      const english = locale === 'en';
      const modeLabel = english ? 'Metering and limit mode' : '计量与限额模式';
      await client.getByText(english ? 'Research workspace' : '研发工作区', { exact: true }).waitFor();
      await client.getByRole('button', { name: english ? 'More actions' : '更多操作', exact: true }).click();
      await client.getByRole('menuitem', { name: english ? 'Edit' : '编辑', exact: true }).click();
      const edit = client.locator('.inline-editor.form-panel');
      const principal = edit.getByRole('textbox', { name: english ? 'Principal' : '用户主体', exact: true });
      assert.equal(await principal.count(), 0, 'the editable form no longer repeats the read-only principal');
      const editBack = client.locator('.create-journey > .journey-heading [data-workspace-toggle]');
      assert.equal(await editBack.innerText(), english ? 'Back' : '返回');
      const [backBox, titleBox] = await Promise.all([editBack.boundingBox(), client.locator('.create-journey > .journey-heading h2').boundingBox()]);
      assert.ok(backBox && titleBox && backBox.x < titleBox.x, 'client editing uses the same top-left Back navigation');
      const renamedAlias = english ? 'Research workspace renamed' : '研发工作区改名';
      await edit.getByRole('textbox', { name: english ? 'Credential alias' : '凭据别名', exact: true }).fill(renamedAlias);
      const editMode = edit.getByRole('combobox', { name: modeLabel, exact: true });
      await edit.locator('#root_max_concurrency').focus();
      await client.keyboard.press('Tab');
      assert.equal(await editMode.evaluate(element => document.activeElement === element), true);
      const editedMode = 'metered_unlimited';
      await editMode.selectOption(editedMode);
      if (!english) {
        const editArtifacts = fileURLToPath(new URL('../e2e-artifacts/upstream-availability', import.meta.url));
        mkdirSync(editArtifacts, { recursive: true });
        for (const width of [1440, 390] as const) {
          await client.setViewportSize({ width, height: 900 });
          await client.screenshot({ path: join(editArtifacts, `client-credential-edit-form-zh-CN-${width}.png`), fullPage: true });
        }
        await client.setViewportSize({ width: 390, height: 844 });
      }
      await edit.getByRole('button', { name: english ? 'Save' : '保存', exact: true }).click();
      await nextPaint(client);
      assert.deepEqual(await edit.locator('.schema-errors').allTextContents(), [], 'valid policy must submit without schema validation errors');
      await client.waitForFunction(() => window.credentialFixture.requests.some(request => request.method === 'PUT' && request.path.endsWith('/key-form/policy')));
      await edit.waitFor({ state: 'hidden' });
      const policyRequest = await client.evaluate(() => window.credentialFixture.requests.find(request => request.method === 'PUT' && request.path.endsWith('/key-form/policy'))!);
      assert.equal(JSON.parse(policyRequest.body!).enforcement_mode, editedMode);
      assert.equal(JSON.parse(policyRequest.body!).daily_budget, null);
      const aliasRequest = await client.evaluate(() => window.credentialFixture.requests.find(request => request.method === 'PATCH' && request.path.endsWith('/key-form/alias')));
      assert.deepEqual(JSON.parse(aliasRequest!.body!), { alias: renamedAlias }, 'renaming never rewrites the principal binding');
      assert.equal(await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'PUT' && request.path.endsWith('/routing')).length), 0, 'an untouched routing section is never rewritten');
      await client.getByText(english ? 'Saved changes to Research workspace renamed.' : '已保存对 研发工作区改名 的修改。', { exact: true }).waitFor();

      await client.getByRole('button', { name: english ? 'More actions' : '更多操作', exact: true }).click();
      await client.getByRole('menuitem', { name: english ? 'Edit' : '编辑', exact: true }).click();
      const reopenedEdit = client.locator('.inline-editor.form-panel');
      const existingRouting = reopenedEdit.locator('.routing-editor');
      await existingRouting.getByRole('region', { name: english ? 'Authorization scope preview' : '授权范围预览' }).getByText(/Spark disabled/, { exact: false }).waitFor();
      await existingRouting.getByRole('button', { name: english ? 'Individual model grants (1)' : '单独授权模型（1）', exact: true }).click();
      assert.match(await existingRouting.locator('.selection-chip').innerText(), /Spark disabled/, 'an unavailable existing grant stays selected');
      assert.equal(await existingRouting.locator('.selection-chip button').isEnabled(), true, 'the existing disabled grant remains explicitly removable');
      await reopenedEdit.getByRole('button', { name: english ? 'Save' : '保存', exact: true }).click();
      await client.getByText(english ? 'No changes to save.' : '没有需要保存的修改。', { exact: true }).waitFor();
      assert.equal(await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'PUT' && request.path.endsWith('/routing')).length), 0, 'an unchanged draft never rewrites grants');
      await existingRouting.locator('.selection-chip button').click();
      await reopenedEdit.getByRole('button', { name: english ? 'Save' : '保存', exact: true }).click();
      await client.waitForFunction(() => window.credentialFixture.requests.some(request => request.method === 'PUT' && request.path.endsWith('/key-form/routing')));
      const savedRouting = await client.evaluate(() => window.credentialFixture.requests.find(request => request.method === 'PUT' && request.path.endsWith('/key-form/routing'))!);
      assert.deepEqual(JSON.parse(savedRouting.body!).route_ids, [], 'an explicit removal of an unavailable grant persists');

      const create = client.locator('.create-journey');
      await create.locator(':scope > .journey-heading [data-workspace-toggle]').click();
      const retryCatalog = create.getByRole('button', { name: english ? 'Retry account catalog' : '重试读取目录', exact: true });
      await retryCatalog.waitFor();
      // Restore the mock service only after the visible editor shows failure.
      // Earlier editor mounts must not consume a one-shot failure intended here.
      await client.evaluate(() => { document.documentElement.dataset.accountCatalogAvailable = 'true'; });
      await retryCatalog.click();
      await retryCatalog.waitFor({ state: 'hidden' });
      const routes = create.getByRole('combobox', { name: english ? 'Individual relay models' : '单独授权的中转模型', exact: true });
      const groups = create.getByRole('combobox', { name: english ? 'Model groups' : '模型组', exact: true });
      await groups.waitFor();
      assert.equal(await routes.isVisible(), false, 'route groups are the primary authorization choice; direct model grants remain available on demand');
      await create.getByRole('button', { name: english ? 'Individual model grants (0)' : '单独授权模型（0）', exact: true }).click();
      await routes.fill('Spark disabled');
      assert.equal(await client.getByRole('option').count(), 0, 'unselected disabled routes are absent, not a wall of unusable search results');
      await routes.press('Enter');
      assert.equal(await create.locator('.selection-chip').count(), 0, 'disabled routes cannot become implicit new grants');
      await client.mouse.move(0, 0);
      await routes.fill('');
      await routes.press('ArrowUp');
      assert.match(await routes.evaluate(input => document.getElementById(input.getAttribute('aria-activedescendant')!)?.textContent ?? ''), /Team Kimi/, 'ArrowUp reaches the last available account route');
      await routes.press('ArrowDown');
      assert.match(await routes.evaluate(input => document.getElementById(input.getAttribute('aria-activedescendant')!)?.textContent ?? ''), /Team Kimi/, 'ArrowDown stays on an available account route');
      await routes.fill('Research model');
      await client.getByRole('option').filter({ hasText: 'Personal Kimi' }).waitFor();
      assert.equal(await client.getByRole('option').count(), 2, 'seven inactive copies are hidden while the two active accounts stay distinct');
      assert.equal(await client.getByRole('option').filter({ hasText: 'Personal Kimi' }).locator('span').textContent(), 'Research model', 'distinct account descriptions and inactive history do not add technical suffixes');
      await routes.fill('Personal Kimi');
      await routes.press('ArrowDown');
      await routes.press('Enter');
      await routes.press('Escape');
      await groups.fill('Research group');
      await groups.press('ArrowDown');
      await groups.press('Enter');
      await groups.press('Escape');
      const preview = create.getByRole('region', { name: english ? 'Authorization scope preview' : '授权范围预览' });
      await preview.getByText('Research model', { exact: true }).waitFor();
      assert.match(await preview.innerText(), /Personal Kimi/, 'the model-first preview still identifies its authorized account');
      assert.equal(await preview.getByRole('listitem').count(), 1, 'direct and group grants share one preview row with both sources');
      assert.match(await preview.innerText(), /Research group/);
      assert.match(await preview.innerText(), english ? /Direct grant/ : /直接授权/);
      assert.equal(await preview.getByText(/Team Kimi/).count(), 0, 'a dedicated route and its group must not authorize the other account');
      assert.equal(await create.getByRole('link', { name: /dedicated relay model|专用中转模型/ }).getAttribute('href'), '/routes');
      assert.equal(await create.locator('.schema-array').count(), 0, 'routing IDs have one named control each');
      assert.equal(await create.getByText('Unsupported field schema', { exact: false }).count(), 0);
      await create.locator('#root_alias').fill('Created client');
      await create.getByRole('button', { name: english ? 'Bind an existing principal (optional)' : '绑定已有主体（可选）', exact: true }).click();
      await create.getByRole('combobox', { name: english ? 'Principal' : '用户主体', exact: true }).fill('fixture-principal');
      await create.getByRole('button', { name: english ? 'Usage and budget' : '用量与预算', exact: true }).click();
      const createMode = create.getByRole('combobox', { name: modeLabel, exact: true });
      await create.locator('#root_policy_max_concurrency').focus();
      await client.keyboard.press('Tab');
      assert.equal(await createMode.evaluate(element => document.activeElement === element), true);
      await client.keyboard.press('Shift+Tab');
      assert.equal(await create.locator('#root_policy_max_concurrency').evaluate(element => document.activeElement === element), true);
      const createdMode = english ? 'prepaid' : 'metered_unlimited';
      await createMode.selectOption(createdMode);
      for (const theme of ['light', 'dark']) {
        await client.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
        assert.equal(await client.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        assert.equal(await createMode.evaluate(element => getComputedStyle(element).fontSize), '16px');
      }
      const artifacts = fileURLToPath(new URL('../e2e-artifacts/upstream-availability', import.meta.url));
      mkdirSync(artifacts, { recursive: true });
      await create.screenshot({ path: `${artifacts}/credential-workspace-${locale}-mobile.png` });
      await client.setViewportSize({ width: 1440, height: 900 });
      for (const theme of ['light', 'dark']) {
        await client.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
        assert.equal(await client.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        await create.screenshot({ path: `${artifacts}/credential-route-scope-${locale}-${theme}-wide.png` });
      }
      await create.locator('button[type="submit"]').click();
      await client.getByText('mtc_fixture_created', { exact: true }).waitFor();
      await client.getByText(english ? 'Saved and available to copy again from the list.' : '凭据已保存，可从列表再次复制。', { exact: true }).waitFor();
      const createRequests = await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys'));
      assert.equal(createRequests.length, 1);
      assert.equal(await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'PUT' && request.path === '/internal/v1/keys/key-created/credential').length), 0, 'creation persists the original in its own transaction without a second credential write');
      const body = JSON.parse(createRequests[0].body!);
      assert.equal(body.tenant_external_id, 'tenant-a');
      assert.equal(body.principal_external_id, 'fixture-principal');
      assert.equal(body.alias, 'Created client');
      assert.equal(body.policy.enforcement_mode, createdMode);
      assert.deepEqual(body.route_ids, ['00000000-0000-4000-8000-000000000001']);
      assert.deepEqual(body.route_group_ids, ['00000000-0000-4000-8000-000000000002']);
      assert.equal('route_ids' in body.policy || 'route_group_ids' in body.policy, false);
      client.once('dialog', dialog => dialog.accept());
      await client.getByRole('button', { name: english ? 'Close' : '关闭', exact: true }).click();
      const existingRow = client.getByRole('group', { name: english ? 'Research workspace' : '研发工作区', exact: true });
      await existingRow.getByRole('button', { name: english ? 'More actions' : '更多操作', exact: true }).click();
      await client.getByRole('menuitem', { name: english ? 'Rotate credential' : '轮换凭据', exact: true }).click();
      await client.getByRole('dialog').getByRole('button', { name: english ? 'Confirm and continue' : '确认继续', exact: true }).click();
      await client.getByText('mtc_fixture_rotated', { exact: true }).waitFor();
      assert.equal(await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-form/rotate').length), 1, 'rotation is one business write');
      assert.equal(await client.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'PUT' && request.path === '/internal/v1/keys/key-form/credential').length), 0, 'rotation persists the original in its own transaction without a second credential write');
      await client.close();
    }
    const policies = await browser.newPage();
    await policies.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await policies.goto(`${fixture('client-form')}&multiple-policies=1`);
    const openPolicy = async (alias: string) => {
      await policies.locator('.credential-compact-row').filter({ has: policies.getByText(alias, { exact: true }) }).getByRole('button', { name: 'More actions', exact: true }).click();
      await policies.getByRole('menuitem', { name: 'Edit', exact: true }).click();
      await policies.locator('.inline-editor #root_max_concurrency').waitFor();
    };
    await openPolicy('Other workspace');
    await policies.locator('#root_max_concurrency').fill('7');
    await policies.locator('.create-journey [data-workspace-toggle]').click();
    await openPolicy('Research workspace');
    await policies.locator('#root_max_concurrency').fill('3');
    await policies.locator('.inline-editor').getByRole('button', { name: 'Save', exact: true }).click();
    await policies.locator('.inline-editor').waitFor({ state: 'hidden' });
    await openPolicy('Other workspace');
    assert.equal(await policies.locator('#root_max_concurrency').inputValue(), '7', 'saving one credential policy must retain another credential’s unsaved draft');
    const policyWrites = await policies.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'PUT' && request.path.endsWith('/policy')));
    assert.equal(policyWrites.length, 1);
    assert.equal(policyWrites[0].path, '/internal/v1/keys/key-form/policy');
    assert.equal(JSON.parse(policyWrites[0].body!).max_concurrency, 3);
    await policies.close();

    const pagedCatalog = await browser.newPage();
    await pagedCatalog.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await pagedCatalog.goto(`${fixture('client-form')}&paged-route-catalog`);
    await pagedCatalog.getByText('Research workspace', { exact: true }).waitFor();
    await pagedCatalog.waitForFunction(() => window.credentialFixture.calls.some((call) => call.startsWith('/internal/v1/model-routes?') && call.includes('before_created_at=')), undefined, { timeout: 10_000 });
    await pagedCatalog.getByRole('button', { name: 'More actions', exact: true }).click();
    await pagedCatalog.getByRole('menuitem', { name: 'Edit', exact: true }).click();
    const pagedRouting = pagedCatalog.locator('.inline-editor .routing-editor');
    const pagedPreview = pagedRouting.getByRole('region', { name: 'Authorization scope preview' });
    await pagedPreview.getByText(/Spark disabled/, { exact: false }).waitFor();
    assert.equal(await pagedPreview.getByText(/Unknown relay model/).count(), 0, 'a grant stored beyond the first catalog page resolves its route name once paging completes');
    await pagedRouting.getByRole('button', { name: 'Individual model grants (1)', exact: true }).click();
    assert.match(await pagedRouting.locator('.selection-chip').innerText(), /Spark disabled/, 'the paged-in grant stays selected under its own name');
    await pagedCatalog.close();

    const exactCatalog = await browser.newPage();
    await exactCatalog.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await exactCatalog.goto(`${fixture('client-form')}&paged-route-catalog-exact`);
    await exactCatalog.getByText('Research workspace', { exact: true }).waitFor();
    await exactCatalog.waitForFunction(() => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/model-routes?') && call.includes('before_created_at=')).length === 2, undefined, { timeout: 10_000 });
    await exactCatalog.getByRole('button', { name: 'More actions', exact: true }).click();
    await exactCatalog.getByRole('menuitem', { name: 'Edit', exact: true }).click();
    const exactRouting = exactCatalog.locator('.inline-editor .routing-editor');
    const exactPreview = exactRouting.getByRole('region', { name: 'Authorization scope preview' });
    await exactPreview.getByText(/Spark disabled/, { exact: false }).waitFor();
    assert.equal(await exactPreview.getByText(/Unknown relay model/).count(), 0, 'a catalog sized to an exact page multiple still resolves every grant');
    await exactCatalog.close();

    const stuckCatalog = await browser.newPage();
    await stuckCatalog.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await stuckCatalog.goto(`${fixture('client-form')}&paged-route-catalog-stuck`);
    await stuckCatalog.getByText('Research workspace', { exact: true }).waitFor();
    await stuckCatalog.getByRole('alert').filter({ hasText: 'Existing relay models could not be loaded completely. Try again.' }).first().waitFor();
    const stuckReads = await stuckCatalog.evaluate(() => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/model-routes?')).length);
    assert.equal(stuckReads, 2, 'a non-advancing cursor fails after the repeated page instead of paging forever');
    await stuckCatalog.close();
  } catch (error) {
    context.diagnostic(error instanceof Error ? error.stack ?? error.message : String(error));
    throw error;
  } finally {
    await browser.close();
    await server.close();
  }
});


test('pending client credential edits return immediately and late results stay outside replacement forms', { timeout: 90_000 }, async context => {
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
  const fixture = `http://127.0.0.1:${address.port}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&multiple-policies&late-client-edit`;
  try {
    for (const outcome of [200, 503] as const) {
      const page = await browser.newPage();
      await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      await page.goto(fixture);
      await page.getByText('Research workspace', { exact: true }).waitFor();
      const firstRow = page.getByRole('group', { name: 'Research workspace', exact: true });
      await firstRow.getByRole('button', { name: 'More actions', exact: true }).click();
      await page.getByRole('menuitem', { name: 'Edit', exact: true }).click();
      const firstEdit = page.locator('.credential-edit-panel');
      await firstEdit.getByRole('textbox', { name: 'Credential alias', exact: true }).fill('Pending research rename');
      await firstEdit.getByRole('button', { name: 'Save', exact: true }).click();
      await page.waitForFunction(() => window.credentialFixture.requests.filter((request) => request.method === 'PATCH' && request.path.endsWith('/key-form/alias')).length === 1);

      const journeyToggle = page.locator('.create-journey > .journey-heading [data-workspace-toggle]');
      assert.equal(await journeyToggle.innerText(), 'Back');
      assert.equal(await journeyToggle.isEnabled(), true, 'a pending credential edit must keep the shared Back entry available');
      await journeyToggle.click();
      if (outcome === 200) {
        const secondRow = page.getByRole('group', { name: 'Other workspace', exact: true });
        await secondRow.getByRole('button', { name: 'More actions', exact: true }).click();
        await page.getByRole('menuitem', { name: 'Edit', exact: true }).click();
        const secondEdit = page.locator('.credential-edit-panel');
        const secondAlias = secondEdit.getByRole('textbox', { name: 'Credential alias', exact: true });
        await secondAlias.fill('Preserved replacement draft');
        const loadsBeforeRelease = await page.evaluate(() => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/keys?')).length);
        await page.evaluate(() => window.credentialFixture.releaseClientEdit(200));
        await page.waitForFunction((count) => window.credentialFixture.calls.filter((call) => call.startsWith('/internal/v1/keys?')).length > count, loadsBeforeRelease);
        assert.equal(await secondEdit.isVisible(), true, 'late success for credential A cannot close credential B');
        assert.equal(await secondAlias.inputValue(), 'Preserved replacement draft', 'late success for credential A cannot replace credential B’s draft');
        assert.equal(await page.getByText('Saved changes to Pending research rename.', { exact: true }).count(), 0, 'late success cannot publish into credential B’s editor');
        await journeyToggle.click();
        const renamed = page.getByRole('group', { name: 'Pending research rename', exact: true });
        await renamed.waitFor();
        await renamed.getByRole('button', { name: 'More actions', exact: true }).click();
        assert.equal(await page.getByRole('menuitem', { name: 'Edit', exact: true }).isEnabled(), true, 'the completed edit releases its own row action');
      } else {
        const create = page.locator('.create-journey');
        await create.locator(':scope > .journey-heading [data-workspace-toggle]').click();
        await create.getByRole('button', { name: 'Bind an existing principal (optional)', exact: true }).click();
        await create.getByRole('combobox', { name: 'Principal', exact: true }).fill('fixture-replacement-principal');
        await create.locator('#root_alias').fill('Preserved new client form');
        await create.locator('button[type="submit"]').click();
        await page.getByText('mtc_fixture_created', { exact: true }).waitFor();
        await page.evaluate(() => window.credentialFixture.releaseClientEdit(503));
        await nextPaint(page);
        assert.equal(await page.getByText('mtc_fixture_created', { exact: true }).isVisible(), true, 'a late edit failure cannot clear a newly issued one-time plaintext');
        assert.equal(await page.getByText('fixture late client edit failed', { exact: false }).count(), 0, 'a late edit failure cannot publish into the replacement journey');
        assert.equal(await page.locator('#root_alias').inputValue(), 'Preserved new client form', 'the new client form draft remains mounted behind the one-time display');
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('service credential tenant filtering waits for complete pages and fences cancelled scope reads', { timeout: 60_000 }, async context => {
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
    for (const outcome of ['success', 'failure', 'cancel'] as const) {
      const page = await browser.newPage();
      await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/operator-credential-workspace.html?scenario=service-scope-aba&paged-service-directory`);
      await page.waitForFunction(() => window.credentialFixture.requests.filter(read => read.path.startsWith('/internal/v1/service-tokens?')).length === 2);
      assert.equal(await page.getByText('Existing service credential', { exact: true }).count(), 0);
      const reads = await page.evaluate(() => window.credentialFixture.requests.filter(read => read.path.startsWith('/internal/v1/service-tokens?')));
      assert.equal(reads.every(read => read.hasSignal && read.method === 'GET'), true);
      const next = new URL(reads[1]!.path, 'https://fixture.invalid').searchParams;
      assert.equal(next.get('before_created_at'), '42');
      assert.equal(next.get('before_id'), 'service-101');
      assert.equal(next.has('tenant_external_id'), false, 'global service read permission remains server-owned');
      if (outcome === 'cancel') {
        await page.getByRole('button', { name: 'Switch tenant', exact: true }).click();
        await page.waitForFunction(() => window.credentialFixture.requests.filter(read => read.path.startsWith('/internal/v1/service-tokens?')).length === 4);
        await page.evaluate(() => { window.releaseServiceDirectoryPage(200); window.releaseServiceDirectoryPage(200); });
        await page.getByText('Other tenant 200', { exact: true }).waitFor();
        await nextPaint(page);
        assert.equal(await page.getByText('Existing service credential', { exact: true }).count(), 0, 'late tenant-a read cannot replace tenant-b results');
      } else {
        await page.evaluate(status => window.releaseServiceDirectoryPage(status), outcome === 'success' ? 200 : 503);
        if (outcome === 'success') await page.getByText('Existing service credential', { exact: true }).waitFor();
        else {
          await page.getByRole('alert').filter({ hasText: 'Fixture later service page unavailable' }).waitFor();
          assert.equal(await page.locator('.credential-compact-row').count(), 0, 'failed complete read cannot publish a partial directory');
        }
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
