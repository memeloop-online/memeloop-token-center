import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test, { type TestContext } from 'node:test';

import { chromium, type Page } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';
import { operatorFixturePlugin } from './support/navigation-fixture-server.js';

declare global {
  interface Window {
    degradedStartup?: { unified: boolean; modeUnavailable: boolean };
    degradedFixture: { calls: string[]; mode: 'ok' | 'outage' | 'forbidden' | 'management-denied' };
    degradedOidc: { logoutRequests: Array<{ method: string; credentials: RequestCredentials | undefined; cache: RequestCache | undefined; redirect: RequestRedirect | undefined; authorization: boolean }>; logoutResponses: number; deferLogout: boolean; failLogout: boolean; networkLogout: boolean; releaseLogout: (status: number) => void; replaceSession: () => void };
  }
}

const webRoot = fileURLToPath(new URL('..', import.meta.url));
const credentialA = 'mts_degraded_fixture_alpha';
const credentialB = 'mts_degraded_fixture_beta';
const storageKey = 'mtc.operator.service-credential.v1';

async function requireChromium(context: TestContext) {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for the degraded-access browser contract');
    context.skip('a local Chromium runtime is required for degraded-access browser assertions');
    return undefined;
  }
  return executablePath;
}

async function openFixture(executablePath: string) {
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', plugins: [operatorFixturePlugin('/e2e/fixtures/operator-degraded-access.html')], server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
  return { server, browser, page, port: address.port };
}

function fixtureUrl(port: number, view: string, seeded = true) {
  return `http://127.0.0.1:${port}/operator?view=${view}${seeded ? '' : '&seeded=0'}`;
}

async function setMode(page: Page, mode: Window['degradedFixture']['mode']) {
  await page.evaluate((next) => { window.degradedFixture.mode = next; }, mode);
}

async function fixtureCalls(page: Page) {
  return page.evaluate(() => window.degradedFixture.calls);
}

function savedCredential(page: Page) {
  return page.evaluate((key) => localStorage.getItem(key), storageKey);
}

function tenantRow(page: Page, tenantId: string) {
  return page.locator('.tenant-manager .managed-resource').filter({
    has: page.locator('.managed-resource-header b', { hasText: new RegExp(`^${tenantId}$`) }),
  });
}

async function archiveTenant(page: Page, tenantId: string) {
  await tenantRow(page, tenantId).getByRole('button', { name: 'Archive', exact: true }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Archive', exact: true }).click();
}

async function openTenantManager(page: Page, port: number, seeded = true) {
  await page.goto(fixtureUrl(port, 'tenants', seeded));
  await page.getByRole('heading', { name: 'Tenant management', exact: true }).waitFor();
  await page.locator('.tenant-list').waitFor();
}

test('unified operator login uses the browser session and clears stale token storage', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1`);
    await page.waitForFunction(() => window.degradedFixture.calls.includes('GET /internal/v1/tenants [owser]'));
    assert.equal(await savedCredential(page), null);
    assert.equal(await page.locator('input[type=password]').count(), 0);
  } finally {
    await browser.close();
    await server.close();
  }
});

test('outage retry revalidates in place and keeps the mounted page and its unsubmitted draft', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await openTenantManager(page, port);
    await page.getByLabel('Tenant ID', { exact: true }).fill('draft-keep');
    await setMode(page, 'outage');
    await archiveTenant(page, 'north');
    const fault = page.getByRole('alert').filter({ hasText: 'temporarily unavailable' });
    await fault.waitFor();
    await fault.getByRole('button', { name: 'Retry', exact: true }).waitFor();
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'draft-keep', 'the outage must keep the mounted form and its draft');
    assert.equal((await fixtureCalls(page)).filter((call) => call.startsWith('GET /internal/v1/tenant-management')).length, 2, 'mount and archive each read the management list once');
    await setMode(page, 'ok');
    await fault.getByRole('button', { name: 'Retry', exact: true }).click();
    await fault.waitFor({ state: 'detached' });
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'draft-keep', 'retry must revalidate the session in place instead of remounting the page');
    assert.equal((await fixtureCalls(page)).filter((call) => call.startsWith('GET /internal/v1/tenant-management')).length, 2, 'a successful retry must not remount the tenant page');
    assert.equal((await fixtureCalls(page)).filter((call) => call === 'GET /internal/v1/tenants [alpha]').length, 3, 'mount, failed refresh and retry each hit the baseline read once');
  } finally {
    await browser.close();
    await server.close();
  }
});

test('tenant selection keeps the fault and its retry until a read succeeds', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await openTenantManager(page, port);
    await setMode(page, 'outage');
    await page.getByLabel('Tenant ID', { exact: true }).fill('east');
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    const fault = page.getByRole('alert').filter({ hasText: 'temporarily unavailable' });
    await fault.waitFor();
    await page.locator('.tenant-picker select').selectOption('north');
    assert.equal(await page.locator('.tenant-picker select').inputValue(), 'north');
    assert.equal(await page.getByRole('alert').filter({ hasText: 'temporarily unavailable' }).count(), 1, 'switching tenants must not erase the fault');
    await fault.getByRole('button', { name: 'Retry', exact: true }).waitFor();
    await setMode(page, 'ok');
    await page.getByLabel('Tenant ID', { exact: true }).fill('west');
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    await fault.waitFor({ state: 'detached' });
    assert.equal(await page.locator('.tenant-picker select').inputValue(), 'north', 'the explicit scope choice survives the recovery read');
    assert.equal((await fixtureCalls(page)).filter((call) => call === 'POST /internal/v1/tenant-management [alpha]').length, 2);
  } finally {
    await browser.close();
    await server.close();
  }
});

test('a rejected replacement candidate never disturbs the validated session', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(fixtureUrl(port, 'system-settings'));
    await page.getByRole('heading', { name: 'Management access', exact: true }).waitFor();
    await page.locator('.settings-access-card .status.ok').waitFor();
    await page.getByLabel('Service credential', { exact: true }).fill(credentialB);
    await page.getByRole('button', { name: 'Replace credential', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: 'Credential rejected' }).waitFor();
    assert.equal(await savedCredential(page), credentialA, 'a failed candidate must not evict the validated saved credential');
    await page.locator('.settings-access-card .status.ok').waitFor();
    assert.equal((await fixtureCalls(page)).filter((call) => call.includes('[_beta]')).length, 1, 'the candidate is tried exactly once and never reused');
    await openTenantManager(page, port);
    assert.ok((await fixtureCalls(page)).some((call) => call === 'GET /internal/v1/tenant-management [alpha]'), 'the validated identity keeps authorizing management reads');
  } finally {
    await browser.close();
    await server.close();
  }
});

test('a baseline 403 deauthorizes the console while a scoped API 403 stays local', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await openTenantManager(page, port);
    await setMode(page, 'forbidden');
    await archiveTenant(page, 'north');
    const denial = page.getByRole('alert').filter({ hasText: 'Operator role revoked' });
    await denial.waitFor();
    assert.equal(await denial.getByRole('button', { name: 'Retry' }).count(), 0, 'a definitive denial must not pose as a retryable outage');
    await page.getByRole('heading', { name: 'Management access', exact: true }).waitFor();
    assert.equal(await page.locator('.tenant-manager').count(), 0, 'a denied identity no longer authorizes management pages');
    assert.equal(await page.locator('.tenant-picker select').count(), 0, 'scope controls hide once authorization is gone');
    assert.equal(await savedCredential(page), credentialA, 'a denial keeps the saved credential for inspection or explicit clear');
    assert.equal(await page.locator('.settings-access-card .status.ok').count(), 0, 'a retained credential must not show Connected after baseline authorization is denied');
    assert.equal(await page.getByText('Connected', { exact: true }).count(), 0, 'the denied access card must not claim a connected session');
    await page.getByRole('button', { name: 'Clear credential', exact: true }).waitFor();
    assert.equal((await fixtureCalls(page)).filter((call) => call === 'GET /internal/v1/tenants [alpha]').length, 2, 'the denial answers once without an outage retry loop');
    assert.equal((await fixtureCalls(page)).filter((call) => call.startsWith('GET /internal/v1/tenant-management')).length, 2, 'no management read runs after deauthorization');

    await setMode(page, 'ok');
    await page.getByLabel('Service credential', { exact: true }).fill(credentialA);
    await page.getByRole('button', { name: 'Replace credential', exact: true }).click();
    await denial.waitFor({ state: 'detached' });
    await page.goto(fixtureUrl(port, 'system-settings'));
    await page.locator('.settings-access-card .status.ok').getByText('Connected', { exact: true }).waitFor();
    assert.equal(await savedCredential(page), credentialA, 'successful authorization keeps the same saved credential');

    await openTenantManager(page, port);
    await setMode(page, 'management-denied');
    await page.getByLabel('Tenant ID', { exact: true }).fill('east');
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    await page.locator('.tenant-manager').getByRole('alert').filter({ hasText: 'Tenant management scope missing' }).waitFor();
    assert.equal(await page.getByRole('heading', { name: 'Management access' }).count(), 0, 'a scoped API denial must not sign the session out');
    assert.equal(await page.locator('.tenant-picker select').inputValue(), 'default', 'the validated scope survives a narrow API denial');
    assert.equal(await savedCredential(page), credentialA);
  } finally {
    await browser.close();
    await server.close();
  }
});

test('an unproven candidate is never promoted or stored on a definitive rejection', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(fixtureUrl(port, 'tenants', false));
    await page.getByRole('heading', { name: 'Management access', exact: true }).waitFor();
    await setMode(page, 'forbidden');
    await page.getByLabel('Service credential', { exact: true }).fill(credentialA);
    await page.getByRole('button', { name: 'Connect', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: 'Operator role revoked' }).waitFor();
    assert.equal(await page.locator('.tenant-manager').count(), 0, 'a denied candidate never reaches management pages');
    assert.equal(await page.getByRole('button', { name: 'Retry' }).count(), 0, 'a definitive denial offers no outage retry');
    assert.equal(await savedCredential(page), null, 'a denied candidate is never stored');
    await setMode(page, 'ok');
    await page.getByLabel('Service credential', { exact: true }).fill('mts_degraded_fixture_gamma');
    await page.getByRole('button', { name: 'Connect', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: 'Credential rejected' }).waitFor();
    assert.equal(await page.locator('.tenant-manager').count(), 0);
    assert.equal(await savedCredential(page), null, 'a rejected candidate is never stored');
  } finally {
    await browser.close();
    await server.close();
  }
});


test('unified sign-in requires a click and an unavailable session read offers retry', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    let loginGets = 0;
    await page.route('**/operator/auth/login', async route => {
      assert.equal(route.request().method(), 'GET');
      assert.equal(new URL(route.request().url()).origin, `http://127.0.0.1:${port}`);
      loginGets += 1;
      await route.fulfill({ contentType: 'text/html', body: '<h1>Synthetic identity sign-in</h1>' });
    });
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1&session=anonymous`);
    const login = page.getByRole('link', { name: 'Sign in', exact: true });
    await login.waitFor();
    assert.equal(loginGets, 0);
    assert.equal(await login.getAttribute('href'), '/operator/auth/login');
    assert.equal(await page.getByText('This account does not have access to the admin center.', { exact: false }).count(), 0, 'anonymous 401 cannot imply an unbound identity');
    await login.click();
    await page.getByRole('heading', { name: 'Synthetic identity sign-in' }).waitFor();
    assert.equal(loginGets, 1);
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1&mode=outage`);
    const fault = page.getByRole('alert').filter({ hasText: 'temporarily unavailable' });
    await fault.waitFor();
    assert.equal(await page.getByRole('link', { name: 'Sign in', exact: true }).count(), 0);
    await setMode(page, 'ok');
    await fault.getByRole('button', { name: 'Retry', exact: true }).click();
    await page.locator('.tenant-list').waitFor();
    assert.equal(loginGets, 1, 'retry revalidates without redirecting to sign-in');
    // Server login configuration stays fixed when the app canonicalizes the URL.
    await page.addInitScript(() => { window.degradedStartup = { unified: true, modeUnavailable: true }; });
    const unavailableUrl = `${fixtureUrl(port, 'tenants')}&unified=1&login-mode=unavailable`;
    await page.goto(unavailableUrl);
    const retryConfiguration = page.getByRole('button', { name: 'Retry sign-in', exact: true });
    await retryConfiguration.waitFor();
    assert.equal(await retryConfiguration.count(), 1);
    assert.equal(await page.locator('[aria-busy="true"]').count(), 0, 'a completed configuration failure is no longer a pending authentication read');
    await page.waitForFunction(() => [...document.querySelectorAll('[data-page-loading-announcement]')].every(node => !node.textContent?.trim()));
    assert.equal(await page.getByRole('link', { name: 'Sign in', exact: true }).count(), 0, 'unknown login configuration cannot infer an anonymous session');
    await page.waitForURL(`http://127.0.0.1:${port}/operator?view=tenants`);
    const retryUrl = page.url();
    await retryConfiguration.focus();
    await Promise.all([page.waitForNavigation({ waitUntil: 'domcontentloaded' }), page.keyboard.press('Enter')]);
    await retryConfiguration.waitFor();
    assert.equal(page.url(), retryUrl, 'keyboard retry reloads the canonical page without an authentication redirect');
    assert.equal(loginGets, 1);
  } finally { await browser.close(); await server.close(); }
});

test('unified sign-out is single-flight and freezes same-session refresh until 204 clears drafts', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(`${fixtureUrl(port, 'system-settings')}&unified=1`);
    await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
    assert.equal(await page.getByRole('button', { name: 'Sign out', exact: true }).count(), 1, 'settings renders the common sign-out exactly once');
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1`);
    await page.locator('.tenant-list').waitFor();
    assert.equal(await page.getByRole('button', { name: 'Sign out', exact: true }).count(), 1, 'ordinary management pages also expose sign-out exactly once');
    await page.getByLabel('Tenant ID', { exact: true }).fill('sign-out-draft');
    const baseline = (await fixtureCalls(page)).filter(call => call.startsWith('GET /internal/v1/tenants ')).length;
    await page.evaluate(() => { window.degradedOidc.deferLogout = true; });
    const signOut = page.getByRole('button', { name: 'Sign out', exact: true });
    await signOut.evaluate(button => { (button as HTMLButtonElement).click(); (button as HTMLButtonElement).click(); });
    await page.waitForFunction(() => window.degradedOidc.logoutRequests.length === 1);
    assert.equal(await signOut.isDisabled(), true);
    await archiveTenant(page, 'north');
    await tenantRow(page, 'north').waitFor({ state: 'detached' });
    assert.equal((await fixtureCalls(page)).filter(call => call.startsWith('GET /internal/v1/tenants ')).length, baseline, 'same-identity refresh cannot supersede the pending sign-out');
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'sign-out-draft');
    assert.deepEqual(await page.evaluate(() => window.degradedOidc.logoutRequests), [{ method: 'POST', credentials: 'same-origin', cache: 'no-store', redirect: 'error', authorization: false }]);
    await page.evaluate(() => window.degradedOidc.releaseLogout(204));
    await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
    assert.equal(await page.locator('.tenant-manager').count(), 0);
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).count(), 0);
    assert.equal(await savedCredential(page), null);
  } finally { await browser.close(); await server.close(); }
});

test('failed sign-out keeps the validated page and draft and allows retry', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    for (const failure of ['http', 'network'] as const) {
      await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1`);
      await page.locator('.tenant-list').waitFor();
      await page.getByLabel('Tenant ID', { exact: true }).fill('retained-draft');
      await page.evaluate(mode => { window.degradedOidc.failLogout = mode === 'http'; window.degradedOidc.networkLogout = mode === 'network'; }, failure);
      const signOut = page.getByRole('button', { name: 'Sign out', exact: true });
      await signOut.click();
      await page.getByRole('alert').filter({ hasText: 'Could not sign out. Try again.' }).waitFor();
      assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'retained-draft');
      assert.equal(await page.getByRole('link', { name: 'Sign in', exact: true }).count(), 0);
      assert.equal(await signOut.isEnabled(), true);
      await page.evaluate(() => { window.degradedOidc.failLogout = false; window.degradedOidc.networkLogout = false; });
      await signOut.click();
      await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
      assert.equal(await page.locator('.tenant-manager').count(), 0);
      assert.equal(await page.evaluate(() => window.degradedOidc.logoutRequests.length), 2);
    }
  } finally { await browser.close(); await server.close(); }
});

test('same-session retry stays disabled during sign-out and cannot discard its successful 204', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1`);
    await page.locator('.tenant-list').waitFor();
    await page.getByLabel('Tenant ID', { exact: true }).fill('same-session-draft');
    await setMode(page, 'outage');
    await archiveTenant(page, 'north');
    const fault = page.getByRole('alert').filter({ hasText: 'temporarily unavailable' });
    await fault.waitFor();
    const baseline = (await fixtureCalls(page)).filter(call => call.startsWith('GET /internal/v1/tenants ')).length;
    await page.evaluate(() => { window.degradedOidc.deferLogout = true; });
    await page.getByRole('button', { name: 'Sign out', exact: true }).click();
    await page.waitForFunction(() => window.degradedOidc.logoutRequests.length === 1);
    const retry = fault.getByRole('button', { name: 'Retry', exact: true });
    assert.equal(await retry.isDisabled(), true);
    await setMode(page, 'ok');
    await retry.evaluate(button => (button as HTMLButtonElement).click());
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'same-session-draft');
    await page.evaluate(() => window.degradedOidc.releaseLogout(204));
    await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
    assert.equal((await fixtureCalls(page)).filter(call => call.startsWith('GET /internal/v1/tenants ')).length, baseline, 'same-session retry does not issue tenant discovery while sign-out owns the session');
    assert.equal(await page.locator('.tenant-manager').count(), 0);
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).count(), 0);
    assert.equal(await page.evaluate(() => window.degradedOidc.logoutRequests.length), 1);
  } finally { await browser.close(); await server.close(); }
});

test('a late sign-out response from an unmounted console cannot clear a replacement browser session', { timeout: 60_000 }, async (context) => {
  const executablePath = await requireChromium(context);
  if (!executablePath) return;
  const { server, browser, page, port } = await openFixture(executablePath);
  try {
    await page.goto(`${fixtureUrl(port, 'tenants')}&unified=1`);
    await page.locator('.tenant-list').waitFor();
    await setMode(page, 'outage');
    await archiveTenant(page, 'north');
    const fault = page.getByRole('alert').filter({ hasText: 'temporarily unavailable' });
    await fault.waitFor();
    await page.evaluate(() => { window.degradedOidc.deferLogout = true; });
    const signOut = page.getByRole('button', { name: 'Sign out', exact: true });
    await signOut.click();
    await page.waitForFunction(() => window.degradedOidc.logoutRequests.length === 1);
    await setMode(page, 'ok');
    await page.evaluate(() => window.degradedOidc.replaceSession());
    await tenantRow(page, 'replacement').waitFor();
    await page.evaluate(() => window.degradedOidc.releaseLogout(204));
    await page.waitForFunction(() => window.degradedOidc.logoutResponses === 1);
    await page.waitForFunction(() => {
      const button = [...document.querySelectorAll('button')].find(value => value.textContent === 'Sign out');
      return button && !button.disabled;
    });
    assert.equal(await page.locator('.tenant-manager').count(), 1);
    await tenantRow(page, 'replacement').waitFor();
    assert.equal(await page.getByRole('link', { name: 'Sign in', exact: true }).count(), 0);
  } finally { await browser.close(); await server.close(); }
});
