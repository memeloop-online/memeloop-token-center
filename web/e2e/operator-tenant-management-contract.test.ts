import assert from 'node:assert/strict';
import test, { after, before, describe, type TestContext } from 'node:test';

import { chromium, type Page } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { fixtureOrigin } from './support/fixture-origin.js';
import { operatorFixturePlugin } from './support/navigation-fixture-server.js';
import { captureNavigationIdentity, seedNavigationIdentity } from './support/navigation-identity-artifacts.js';

declare global {
  interface Window {
    tenantFixture: { calls: string[]; holdNext?: boolean; release?: () => void };
  }
}

const getOrigin = fixtureOrigin(['tenant-management'], [operatorFixturePlugin('/e2e/fixtures/tenant-management.html')]);
const screenshotWidths = [320, 390, 768, 1024, 1440, 1920, 2560] as const;

// Share only the server and browser process. Each browser.newPage() owns a fresh context.
let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
let origin: string;
before(async () => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for tenant management');
    return;
  }
  origin = await getOrigin();
  browser = await chromium.launch({ executablePath, headless: true });
}, { timeout: 30_000 });
after(async () => { await browser?.close(); }, { timeout: 30_000 });

function fixture(origin: string, scenario: 'default' | 'multiple' | 'large' | 'denied' | 'empty' | 'slow' | 'management-denied' | 'management-error' | 'background-refresh' | 'services-denied' | 'services-empty', view = 'tenants') {
  return `${origin}/operator?scenario=${scenario}&view=${view}`;
}

async function fixtureCalls(page: Page) {
  return page.evaluate(() => window.tenantFixture.calls);
}

function tenantRow(page: Page, tenantId: string) {
  return page.locator('.tenant-manager .managed-resource').filter({
    has: page.locator('.managed-resource-header b', { hasText: new RegExp(`^${tenantId}$`) }),
  });
}

function recordIdentityProgress(context: TestContext, page: Page) {
  const started = Date.now();
  let phase = 'opening fixture';
  page.on('pageerror', error => context.diagnostic(`identity page error (${phase}): ${error.message}`));
  context.signal.addEventListener('abort', () => { void page.close().catch(() => {}); }, { once: true });
  context.after(() => context.diagnostic(`last identity phase: ${phase}`));
  return (next: string) => { phase = next; context.diagnostic(`${next} (${Date.now() - started}ms)`); };
}

test('tenant management has one sidebar route and single-default scope stays implicit through refresh and history', { timeout: 30_000 }, async context => {
  if (!browser) return context.skip('a local Chromium runtime is required for tenant navigation assertions');
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  try {
    const progress = recordIdentityProgress(context, page);
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(fixture(origin, 'default', 'overview'));
    const tenantLink = page.getByRole('link', { name: 'Identity management', exact: true });
    const serviceLink = page.locator('[aria-labelledby="app-nav-section-system"]').getByRole('link', { name: 'Service credentials', exact: true });
    const personalLink = page.locator('[aria-labelledby="app-nav-section-identity"]').getByRole('link', { name: 'Personal settings', exact: true });
    await personalLink.click();
    const session = page.getByRole('region', { name: 'Current session', exact: true });
    await session.getByText('No groups', { exact: true }).waitFor();
    await session.getByText('Not provided by the identity provider', { exact: true }).waitFor();
    await session.getByText('Read tenants', { exact: true }).waitFor();
    assert.equal(await session.getByText('No roles', { exact: true }).count(), 0);
    assert.equal(await personalLink.getAttribute('aria-current'), 'page');
    await page.goBack();
    await page.locator('.app-main-content[data-route="overview"]').waitFor();
    progress('sidebar: enter tenant management');
    await tenantLink.click();
    await page.getByRole('heading', { name: 'Tenant management', exact: true }).waitFor();
    assert.equal(await page.getByRole('link', { name: 'Identity management', exact: true }).count(), 1);
    assert.equal(await tenantLink.getAttribute('aria-current'), 'page');
    assert.equal(await page.locator('.tenant-scope-switcher').count(), 0, 'a sole default tenant must not render scope controls');
    assert.equal(await session.count(), 0);
    const firstManagementPage = 'GET /internal/v1/tenant-management?limit=100';
    assert.ok((await fixtureCalls(page)).includes(firstManagementPage));
    assert.equal(new URL(page.url()).pathname, '/tenants');
    assert.equal(await serviceLink.getAttribute('href'), '/service-credentials');
    await page.getByLabel('Tenant ID', { exact: true }).fill('keep-this-draft');
    progress('dirty tab: request and cancel service credentials');
    await serviceLink.click();
    await page.getByRole('dialog').waitFor();
    assert.equal(new URL(page.url()).pathname, '/tenants');
    assert.equal(await tenantLink.getAttribute('aria-current'), 'page');
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'keep-this-draft');
    assert.equal((await fixtureCalls(page)).some(call => call.includes('/internal/v1/service-tokens')), false, 'the pending tab must not mount or fetch before confirmation');
    await page.keyboard.press('Escape');
    await page.getByRole('dialog').waitFor({ state: 'detached' });
    assert.equal(new URL(page.url()).pathname, '/tenants');
    assert.equal(await tenantLink.getAttribute('aria-current'), 'page');
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), 'keep-this-draft', 'cancelling retains the mounted form and its draft');
    progress('dirty tab: confirm service credentials and wait for its visible list');
    await serviceLink.click();
    await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.getByRole('heading', { name: 'Service credential management', exact: true }).waitFor();
    await page.locator('.credential-compact-list').waitFor();
    assert.equal(new URL(page.url()).pathname, '/service-credentials');
    assert.equal(await serviceLink.getAttribute('aria-current'), 'page');
    assert.equal(await tenantLink.getAttribute('aria-current'), null);
    assert.equal(await page.locator('.identity-workspace').count(), 0);
    assert.equal(await page.locator('.tenant-manager').count(), 0, 'discard confirmation must unmount tenant business state, not hide it');
    const serviceCallsBeforeTenants = (await fixtureCalls(page)).filter(call => call.includes('/internal/v1/service-tokens')).length;
    progress('clean tab: return to tenants without the discarded draft');
    await tenantLink.click();
    await page.locator('.tenant-list').waitFor();
    assert.equal(new URL(page.url()).pathname, '/tenants');
    assert.equal(await page.getByRole('dialog').count(), 0, 'a discarded draft must not leave a stale navigation guard');
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), '', 'reopening the discarded panel creates a clean form');
    assert.equal(await tenantLink.getAttribute('aria-current'), 'page');
    assert.equal(await page.locator('.credential-compact-list').count(), 0, 'inactive service credential nodes must be removed');
    assert.equal((await fixtureCalls(page)).filter(call => call.includes('/internal/v1/service-tokens')).length, serviceCallsBeforeTenants, 'an inactive service panel must not fetch');

    progress('reload tenant route');
    await page.reload();
    await page.getByRole('heading', { name: 'Tenant management', exact: true }).waitFor();
    await page.locator('.tenant-list').waitFor();
    const lifecycleCallsBeforeBack = (await fixtureCalls(page)).filter((call) => call === firstManagementPage).length;
    progress('Back: service credentials');
    await page.goBack();
    await page.locator('.credential-compact-list').waitFor();
    assert.equal(await page.locator('.tenant-manager').count(), 0);
    assert.equal((await fixtureCalls(page)).filter((call) => call === firstManagementPage).length, lifecycleCallsBeforeBack, 'Back to services must not fetch inactive tenants');
    progress('Back: tenant management');
    await page.goBack();
    await page.locator('.tenant-list').waitFor();
    assert.equal(await page.getByLabel('Tenant ID', { exact: true }).inputValue(), '');
    assert.equal((await fixtureCalls(page)).filter((call) => call === firstManagementPage).length, lifecycleCallsBeforeBack + 1, 'Back to tenants remounts only the selected entity');
    progress('Back: overview');
    await page.goBack();
    await page.waitForURL(url => url.pathname === '/' && url.search === '');
    await page.locator('.tenant-manager').waitFor({ state: 'detached' });
    assert.equal((await fixtureCalls(page)).filter((call) => call === firstManagementPage).length, lifecycleCallsBeforeBack + 1, 'leaving identity must not fetch tenant CRUD');
    progress('sidebar and history contract complete');
  } finally {
    context.diagnostic('sidebar cleanup: closing page');
    await page.close();
    context.diagnostic('sidebar cleanup complete');
  }
});

test('100k tenants: bounded scope discovery, independent paging and exact lookup', { timeout: 30_000 }, async context => {
  if (!browser) return context.skip('Chromium required');
  const page = await browser.newPage();
  try {
    await page.addInitScript(() => {
      localStorage.setItem('mtc-locale', 'en');
      if (!localStorage.getItem('mtc.operator.tenant.v1')) localStorage.setItem('mtc.operator.tenant.v1', 'tenant-099999');
    });
    await page.goto(fixture(origin, 'large'));
    const picker = page.locator('.tenant-picker select');
    const scope = page.locator('.tenant-scope-switcher');
    const manager = page.locator('.tenant-manager');
    const discovery = async () => (await fixtureCalls(page)).filter(call => call.startsWith('GET /internal/v1/tenants?'));
    const initial = [
      'GET /internal/v1/tenants?limit=100',
      'GET /internal/v1/tenants?limit=100&after_external_id=tenant-000099',
      'GET /internal/v1/tenants?external_id=tenant-099999',
    ];
    await tenantRow(page, 'tenant-000000').waitFor();
    assert.deepEqual(await discovery(), initial);
    assert.equal(await picker.inputValue(), 'tenant-099999');
    assert.equal(await picker.locator('option').count(), 201);
    await scope.getByRole('button', { name: 'Next page' }).click();
    await picker.locator('option[value="tenant-000200"]').waitFor({ state: 'attached' });
    assert.equal(await picker.inputValue(), 'tenant-099999');
    assert.equal(await picker.locator('option').count(), 101);
    assert.equal((await discovery()).length, 4);
    await manager.getByRole('button', { name: 'Next page' }).click();
    await tenantRow(page, 'tenant-000100').waitFor();
    await manager.getByRole('button', { name: 'Previous page' }).click();
    await tenantRow(page, 'tenant-000000').waitFor();
    await manager.getByRole('textbox', { name: 'Find tenant by ID' }).fill('tenant-099998');
    await manager.getByRole('button', { name: 'Find tenant by ID' }).click();
    await tenantRow(page, 'tenant-099998').getByRole('button', { name: 'Restore' }).waitFor();
    assert.equal(await picker.inputValue(), 'tenant-099999');
    assert.equal((await discovery()).length, 4, 'management navigation never changes the active scope');
    const find = async (id: string) => {
      await scope.getByRole('textbox', { name: 'Switch tenant by ID' }).fill(id);
      await scope.getByRole('button', { name: 'Switch tenant by ID' }).click();
    };
    await find('wrong');
    await scope.getByRole('alert').waitFor();
    assert.equal(await picker.inputValue(), 'tenant-099999', 'a nonmatching exact reply cannot switch scope');
    await find('tenant-099998');
    await scope.getByText('No matching tenant is available. Check the tenant ID.').waitFor();
    assert.equal(await picker.inputValue(), 'tenant-099999', 'archived tenants are not selectable');
    await find('tenant-088888');
    await page.waitForFunction(() => localStorage.getItem('mtc.operator.tenant.v1') === 'tenant-088888');
    assert.equal(await picker.inputValue(), 'tenant-088888');
    await page.evaluate(() => window.dispatchEvent(new Event('focus')));
    await picker.locator('option[value="tenant-000000"]').waitFor({ state: 'attached' });
    assert.deepEqual((await discovery()).slice(7), [...initial.slice(0, 2), 'GET /internal/v1/tenants?external_id=tenant-088888']);
    assert.equal(await picker.inputValue(), 'tenant-088888');
    assert.ok((await fixtureCalls(page)).every(call => call.startsWith('GET ')));
    await page.evaluate(() => localStorage.setItem('mtc.operator.tenant.v1', 'tenant-099998'));
    await page.goto(fixture(origin, 'large', 'credentials'));
    await scope.getByText('No matching tenant is available. Check the tenant ID.').waitFor();
    assert.equal(await picker.inputValue(), '', 'a missing remembered tenant never silently selects the first credential owner');
    assert.deepEqual(await discovery(), [...initial.slice(0, 2), 'GET /internal/v1/tenants?external_id=tenant-099998']);
    assert.equal((await fixtureCalls(page)).some(call => call.includes('/internal/v1/keys')), false);
  } finally { await page.close(); }
});

test('multi-tenant scope exposes tenant CRUD, dependency refusal, authorization boundaries, and screenshot widths', { timeout: 30_000 }, async (context) => {
  if (!browser) return context.skip('a local Chromium runtime is required for tenant lifecycle assertions');
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  let denied: Page | undefined;
  try {
    await seedNavigationIdentity(page, 'en', true);
    await page.goto(fixture(origin, 'multiple'));
    await page.getByRole('heading', { name: 'Tenant management', exact: true }).waitFor();
    await page.getByRole('link', { name: 'Personal settings', exact: true }).click();
    const session = page.getByRole('region', { name: 'Current session', exact: true });
    await session.getByRole('heading', { name: 'Other permissions', level: 4, exact: true }).waitFor();
    await session.getByText('fixture:unlisted', { exact: true }).waitFor();
    await page.goBack();
    await page.locator('.tenant-list').waitFor();
    await page.evaluate(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.reload();
    const chineseScope = page.getByRole('combobox', { name: '租户范围', exact: true });
    await chineseScope.waitFor();
    assert.equal(await chineseScope.locator('option[value="default"]').innerText(), '默认');
    await tenantRow(page, '默认').waitFor();
    await chineseScope.selectOption('default');
    assert.equal(await chineseScope.inputValue(), 'default', 'localized display never changes the selected external ID');
    assert.equal(await page.locator('.app-brand').innerText().then(text => text.includes('Token Center')), true, 'the product brand remains unchanged');
    await page.getByLabel('租户标识', { exact: true }).fill('尚未保存的租户');
    await chineseScope.selectOption('north');
    await page.getByRole('dialog').waitFor();
    await page.keyboard.press('Escape');
    assert.equal(await chineseScope.inputValue(), 'default');
    assert.equal(await page.getByLabel('租户标识', { exact: true }).inputValue(), '尚未保存的租户');
    await page.getByLabel('租户标识', { exact: true }).fill('');
    await page.evaluate(() => localStorage.setItem('mtc-locale', 'en'));
    await page.reload();
    await page.getByRole('heading', { name: 'Tenant management', exact: true }).waitFor();
    const scope = page.getByRole('combobox', { name: 'Tenant scope', exact: true });
    await scope.selectOption('north');
    assert.equal(await scope.inputValue(), 'north');

    await page.getByLabel('Tenant ID', { exact: true }).fill('west');
    await page.getByRole('button', { name: 'Add tenant', exact: true }).click();
    await tenantRow(page, 'west').waitFor();

    let north = tenantRow(page, 'north');
    await north.getByRole('button', { name: 'Rename', exact: true }).click();
    const renameDialog = page.getByRole('dialog', { name: 'Rename tenant', exact: true });
    await renameDialog.getByLabel('Tenant ID', { exact: true }).fill('north-renamed');
    await renameDialog.getByRole('button', { name: 'Rename', exact: true }).click();
    await tenantRow(page, 'north-renamed').waitFor();
    north = tenantRow(page, 'north-renamed');

    await north.getByRole('button', { name: 'Archive', exact: true }).click();
    const archiveDialog = page.getByRole('dialog', { name: 'Archive tenant', exact: true });
    await archiveDialog.waitFor();
    await page.keyboard.press('Escape');
    assert.equal(await page.getByRole('dialog', { name: 'Archive tenant', exact: true }).count(), 0, 'Escape must dismiss the tenant action dialog');
    await north.getByRole('button', { name: 'Archive', exact: true }).click();
    await page.getByRole('dialog', { name: 'Archive tenant', exact: true }).getByRole('button', { name: 'Archive', exact: true }).click();
    await page.getByRole('button', { name: 'Show Archived (1)', exact: true }).waitFor();
    assert.equal(await tenantRow(page, 'north-renamed').count(), 0, 'archived tenants must be hidden by default');
    await page.getByRole('button', { name: 'Show Archived (1)', exact: true }).click();
    north = tenantRow(page, 'north-renamed');
    await north.getByRole('button', { name: 'Restore', exact: true }).waitFor();
    await north.getByRole('button', { name: 'Restore', exact: true }).click();
    await page.getByRole('dialog', { name: 'Restore tenant', exact: true }).getByRole('button', { name: 'Restore', exact: true }).click();
    await north.getByRole('button', { name: 'Archive', exact: true }).waitFor();
    await north.getByRole('button', { name: 'Archive', exact: true }).click();
    await page.getByRole('dialog', { name: 'Archive tenant', exact: true }).getByRole('button', { name: 'Archive', exact: true }).click();
    await north.getByRole('button', { name: 'Delete', exact: true }).click();
    await page.getByRole('dialog', { name: 'Delete tenant', exact: true }).getByRole('button', { name: 'Delete', exact: true }).click();
    await page.getByRole('alert').getByText('Tenant still owns resources', { exact: true }).waitFor();

    const calls = await fixtureCalls(page);
    for (const method of ['POST /internal/v1/tenant-management', 'PATCH /internal/v1/tenant-management/north', 'POST /internal/v1/tenant-management/north-renamed/archive', 'POST /internal/v1/tenant-management/north-renamed/restore', 'DELETE /internal/v1/tenant-management/north-renamed']) {
      assert.ok(calls.some((call) => call === method), `missing tenant lifecycle request: ${method}`);
    }

    for (const width of screenshotWidths) {
      await page.setViewportSize({ width, height: 900 });
      const layout = await page.evaluate(() => ({ document: document.documentElement.clientWidth, scroll: document.documentElement.scrollWidth }));
      assert.ok(layout.scroll <= layout.document, `${width}px tenant fixture must not overflow`);
    }
    await captureNavigationIdentity(page, 'identity', 'tenant-lifecycle', 'en');

    denied = await browser.newPage({ viewport: { width: 1024, height: 720 } });
    await denied.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await denied.goto(fixture(origin, 'denied'));
    await denied.getByRole('alert').getByText('This account does not have access to the admin center. Ask an administrator for access.', { exact: true }).waitFor();
    assert.equal(await denied.getByRole('link', { name: 'Sign in', exact: true }).count(), 0);
    assert.equal(await denied.getByRole('button', { name: 'Sign out', exact: true }).count(), 1);
    assert.equal((await fixtureCalls(denied)).some((call) => call.includes('/internal/v1/tenant-management')), false, 'an unauthorized credential cannot load tenant CRUD');
  } finally {
    await Promise.all([page.close(), denied?.close()]);
  }
});

describe('independent management routes retain deep links, denial boundaries and bilingual screenshots', () => {
  for (const locale of ['zh-CN', 'en']) {
    for (const scenario of ['default', 'slow', 'management-denied', 'management-error', 'background-refresh', 'services-denied', 'services-empty'] as const) {
      test(`${locale}: ${scenario}`, { timeout: 30_000 }, async context => {
        if (!browser) return context.skip('a Chromium runtime is required for identity navigation assertions');
        const page = await browser.newPage();
        const progress = recordIdentityProgress(context, page);
        context.after(async () => {
          progress(`${locale} ${scenario}: closing page`);
          await page.close();
          progress(`${locale} ${scenario}: page closed`);
        });
        progress(`${locale} ${scenario}: open deep link`);
        await seedNavigationIdentity(page, locale);
        const view = scenario.startsWith('services-') ? 'service-credentials' : 'tenants';
        await page.goto(fixture(origin, scenario, view));
        const group = view === 'tenants' ? 'identity' : 'system';
        const title = view === 'tenants' ? locale === 'en' ? 'Identity management' : '身份管理' : locale === 'en' ? 'Service credentials' : '服务凭据';
        const selectedLink = page.locator(`[aria-labelledby="app-nav-section-${group}"]`).getByRole('link', { name: title, exact: true });
        await page.locator(`#operator-panel-${view}`).waitFor();
        assert.equal(await selectedLink.getAttribute('aria-current'), 'page');
        assert.equal(await page.locator('.app-navigation a[href="/identity"]').getAttribute('aria-label'), locale === 'en' ? 'Personal settings' : '个人设置');
        if (scenario === 'slow') await page.waitForFunction(() => Boolean(window.tenantFixture.release));
        else if (scenario === 'management-denied') await page.getByRole('alert').getByText('Tenant management denied', { exact: true }).waitFor();
        else if (scenario === 'management-error') await page.getByRole('alert').getByText('Tenant management temporarily unavailable', { exact: true }).waitFor();
        else if (scenario === 'services-denied') await page.getByRole('alert').getByText('Service credential access denied', { exact: false }).waitFor();
        else if (scenario === 'services-empty') await page.locator('.credential-compact-list').waitFor();
        else await page.locator('.tenant-list').waitFor();
        if (scenario === 'background-refresh') {
          await page.evaluate(() => { window.tenantFixture.holdNext = true; });
          await page.getByLabel(locale === 'en' ? 'Tenant ID' : '租户标识', { exact: true }).fill('west');
          await page.getByRole('button', { name: locale === 'en' ? 'Add tenant' : '新增租户', exact: true }).click();
          await page.waitForFunction(() => Boolean(window.tenantFixture.release));
          assert.equal(await tenantRow(page, locale === 'en' ? 'default' : '默认').isVisible(), true, 'background lifecycle refresh retains the previous real tenant list');
          assert.equal(await tenantRow(page, 'west').count(), 0, 'held refresh cannot publish the new list early');
        }
        assert.equal(await page.locator('.identity-workspace').count(), 0);
        if (view === 'service-credentials') assert.equal(await page.locator('.tenant-manager').count(), 0);
        else assert.equal(await page.locator('.credential-compact-list').count(), 0);
        const calls = await fixtureCalls(page);
        if (view === 'tenants') assert.equal(calls.some(call => call.includes('/internal/v1/service-tokens')), false, 'tenant access must not fetch service credentials before that tab is opened');
        else assert.equal(calls.some(call => call.includes('/internal/v1/tenant-management')), false, 'service credential access must not load tenant management');
        const artifactScenario = scenario === 'default' ? 'ready' : scenario === 'slow' ? 'initial-loading'
          : scenario.endsWith('-denied') ? 'permission-failure' : scenario === 'management-error' ? 'error'
            : scenario === 'services-empty' ? 'empty' : scenario;
        progress(`${locale} ${scenario}: state assertions passed; capture both viewports`);
        await captureNavigationIdentity(page, scenario === 'services-denied' ? 'identity-service-credentials' : 'identity', artifactScenario, locale);
        if (scenario === 'slow' || scenario === 'background-refresh') {
          await page.evaluate(() => window.tenantFixture.release?.());
          await page.locator('.tenant-list').waitFor();
          if (scenario === 'background-refresh') await tenantRow(page, 'west').waitFor();
        }
        progress(`${locale} ${scenario}: refresh preserves the selected identity entity`);
        await page.setViewportSize({ width: 1440, height: 1000 });
        await page.reload();
        await page.locator(`#operator-panel-${view}`).waitFor();
        assert.equal(await selectedLink.getAttribute('aria-current'), 'page');
        progress(`${locale} ${scenario}: contract complete`);
      });
    }
  }
});
