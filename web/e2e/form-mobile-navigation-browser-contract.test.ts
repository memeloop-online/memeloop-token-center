import assert from 'node:assert/strict';
import { editProviderAccount } from './support/provider-account-navigation.js';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { fixtureOrigin } from './support/fixture-origin.js';
import { fixtureAssets } from './support/fixture-assets.js';

const getOrigin = fixtureOrigin(['form-journey'], [fixtureAssets()]);

test('mobile navigation closes before editing and uses an opaque surface', { timeout: 60_000 }, async () => {
  const root = fileURLToPath(new URL('..', import.meta.url));
  const origin = await getOrigin();
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 320, height: 1000 } });
    await page.route('**/*', route => {
      const request = route.request(), url = new URL(request.url());
      return url.origin === origin && request.method() === 'GET' && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
    });
    await page.addInitScript(() => { localStorage.setItem('mtc-locale', 'zh-CN'); document.documentElement.dataset.theme = 'light'; });
    await page.goto(`${origin}/e2e/fixtures/form-journey.html?view=routes&workflows=1`);
    await page.getByRole('button', { name: '打开导航', exact: true }).click();
    await page.evaluate(() => { document.documentElement.dataset.theme = 'light'; });
    assert.equal(await page.locator('.app-sidebar').evaluate(element => getComputedStyle(element).backgroundColor), 'rgb(248, 251, 249)');
    await page.getByRole('link', { name: '上游服务', exact: true }).click();
    await page.waitForFunction(() => document.querySelector('.app-sidebar')!.getBoundingClientRect().right <= 0);
    assert.equal(await page.locator('.app-sidebar').evaluate(element => getComputedStyle(element).visibility), 'hidden');
    assert.equal(await page.locator('.app-stage').evaluate(element => (element as HTMLElement).inert), false);
    await page.setViewportSize({ width: 1024, height: 1000 });
    const toggle = page.locator('.app-sidebar-collapse');
    const label = page.locator('.app-nav-item[aria-current="page"] span').first();
    await label.waitFor({ state: 'visible' });
    await toggle.click();
    await label.waitFor({ state: 'hidden' });
    await toggle.click();
    await label.waitFor({ state: 'visible' });
    assert.equal(await page.evaluate(() => localStorage.getItem('mtc-sidebar-collapsed')), 'false');
    await toggle.click();
    await label.waitFor({ state: 'hidden' });
    await page.evaluate(() => {
      const save = Storage.prototype.setItem;
      Storage.prototype.setItem = function (key, value) {
        if (key !== 'mtc-sidebar-collapsed') return save.call(this, key, value);
        Storage.prototype.setItem = save;
        throw new DOMException('Storage full', 'QuotaExceededError');
      };
    });
    await toggle.click();
    await label.waitFor({ state: 'visible' });
    assert.equal(await toggle.getAttribute('aria-expanded'), 'true');
    assert.equal(await page.evaluate(() => localStorage.getItem('mtc-sidebar-collapsed')), 'true');
    await toggle.click();
    await label.waitFor({ state: 'hidden' });
    await toggle.click();
    await label.waitFor({ state: 'visible' });
    assert.equal(await page.evaluate(() => localStorage.getItem('mtc-sidebar-collapsed')), 'false');
    await page.setViewportSize({ width: 390, height: 844 });
    const menu = page.getByRole('button', { name: '打开导航', exact: true });
    await menu.click();
    await page.waitForFunction(() => document.activeElement?.closest('.app-sidebar') != null);
    await page.locator('.app-nav-backdrop').click({ position: { x: 360, y: 350 } });
    await menu.waitFor();
    assert.ok(await menu.evaluate(element => document.activeElement === element), 'backdrop dismissal restores focus to the menu');
    await page.setViewportSize({ width: 320, height: 1000 });
    await editProviderAccount(page);
    assert.equal(await page.getByRole('heading', { name: '编辑 研发订阅', exact: true }).count(), 1);
    assert.equal(await page.locator('.create-journey input:not([type="hidden"])').evaluateAll(elements => elements.filter(element => (element as HTMLInputElement).value.includes('chatgpt.com')).length), 0);
    assert.equal(await page.locator('.create-journey code').filter({ hasText: 'https://chatgpt.com/backend-api/codex' }).count(), 1);
    await page.getByLabel(/^固定出口\s*\*?$/).click({ trial: true });
    assert.equal(await page.locator('.provider-edit-workspace legend').filter({ hasText: '1. 上游身份与认证' }).count(), 0);
    assert.equal(await page.locator('.provider-edit-workspace .upstream-connection').evaluate(element => getComputedStyle(element).borderTopWidth), '0px');
    assert.equal(await page.locator('.provider-edit-workspace .inline-editor').evaluate(element => getComputedStyle(element).backgroundColor), 'rgba(0, 0, 0, 0)');
    assert.equal(await page.locator('.provider-edit-workspace .rjsf > button[type="submit"]').evaluate(element => element.classList.contains('fui-Button')), true);
    await page.locator('.create-journey [data-workspace-toggle]').click({ trial: true });
    const artifacts = `${root}/e2e-artifacts/provider-edit-refinement`;
    await mkdir(artifacts, { recursive: true });
    await page.screenshot({ path: `${artifacts}/provider-edit-appshell-light-320.png`, fullPage: true });
    await page.setViewportSize({ width: 1440, height: 1000 });
    assert.ok(await page.locator('.provider-edit-workspace').evaluate(element => element.getBoundingClientRect().width <= 720));
    await page.locator('.create-journey input').first().focus();
    const layout = await page.evaluate(() => ({ scrollY, headerTop: document.querySelector('.app-context-bar')!.getBoundingClientRect().top, skipBottom: document.querySelector('.app-skip-link')!.getBoundingClientRect().bottom, focusTop: document.activeElement!.getBoundingClientRect().top }));
    assert.ok(layout.skipBottom <= 0, 'unfocused skip link remains outside viewport');
    assert.ok(layout.focusTop >= 64, 'focused editor input is below the sticky header');
    await page.screenshot({ path: `${artifacts}/provider-edit-desktop-viewport.png`, fullPage: false });
    await page.getByLabel(/^固定出口\s*\*?$/).selectOption('exit-10');
    const providerSave = page.locator('.provider-edit-workspace .rjsf > button[type="submit"]');
    const closeEditor = page.locator('.create-journey [data-workspace-toggle]');
    assert.equal(await providerSave.isEnabled(), false, 'upstream save cannot discard a separately edited proxy');
    assert.equal(await closeEditor.isEnabled(), false, 'closing cannot discard an active proxy edit');
    await page.getByRole('status').filter({ hasText: '网络代理需要单独保存' }).waitFor();
    const proxy = page.getByLabel(/^固定出口\s*\*?$/);
    await proxy.selectOption('');
    assert.equal(await page.getByRole('button', { name: '保存账号策略', exact: true }).isEnabled(), false);
    assert.equal(await providerSave.isEnabled(), false, 'invalid proxy drafts cannot be bypassed by the upstream save');
    await page.locator('.provider-edit-workspace .rjsf').evaluate(element => (element as HTMLFormElement).requestSubmit());
    assert.equal(await page.evaluate(() => window.formJourneyWrites), 0, 'form submission also guards against discarding proxy drafts');
    await proxy.selectOption('exit-10');
    assert.equal(await page.getByRole('button', { name: '保存账号策略', exact: true }).isEnabled(), true);
    // Only inspect the draft. Never activate either proxy or provider save.
    for (const width of [320, 1440]) {
      await page.setViewportSize({ width, height: 1000 });
      await page.evaluate(() => { document.documentElement.dataset.theme = 'dark'; });
      await page.waitForFunction(() => matchMedia('(min-width: 901px)').matches || document.querySelector('.app-sidebar')!.getBoundingClientRect().right <= 0);
      await page.screenshot({ path: `${artifacts}/provider-proxy-dark-${width}.png`, fullPage: true });
    }
    console.log('desktop viewport geometry', layout);
    await page.locator('.network-proxy-policy-workspace').getByRole('button', { name: '取消修改', exact: true }).click();
    assert.equal(await providerSave.isEnabled(), true, 'explicit cancellation restores the independent upstream save');
    assert.equal(await closeEditor.isEnabled(), true);
    assert.equal(await page.evaluate(() => window.formJourneyWrites), 0);
  } finally { await browser.close(); }
});
