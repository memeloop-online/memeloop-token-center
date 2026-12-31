import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { fixtureOrigin } from './support/fixture-origin.js';

// Both SPA routes also use index.html. Vite merges this entry with the fixture's.
const getOrigin = fixtureOrigin(['portal-shared-design'], [{
  name: 'portal-spa-entry',
  config: () => ({ optimizeDeps: { entries: ['index.html'] } }),
}]);

test('Public entry isolates deployment HTML and keeps the requested workspace behind sign-in', { timeout: 60000 }, async () => {
  const origin = await getOrigin();
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 360, height: 800 }, locale: 'en-US', colorScheme: 'light' });
    // Only this page receives the custom deployment metadata.
    await page.route(url => url.origin === origin && ['/requests', '/portal'].includes(url.pathname), async route => {
      const response = await route.fetch();
      const body = (await response.text()).replace('<head>', `<head>
        <meta name="application-name" content="Fixture &amp; Co">
        <link rel="icon" href="/fixture-icon.svg">
        <meta name="mtc-landing-html" content="&lt;p&gt;Custom introduction&lt;/p&gt;&lt;script&gt;parent.document.title=123&lt;/script&gt;">`);
      await route.fulfill({ response, body });
    });
    const workspace = page.locator('.app-sidebar, .app-main-content, .app-mobile-menu, [role="tabpanel"]');
    await page.route('**/operator/auth/session', route => route.fulfill({ status: 401, json: {} }));
    await page.goto(`${origin}/requests`);
    const link = page.locator('a[href^="/operator/auth/login"]');
    await link.waitFor();
    assert.equal(await page.locator('.public-landing-header strong').textContent(), 'Fixture & Co');
    assert.equal(await page.locator('.public-landing-header img').getAttribute('src'), '/fixture-icon.svg');
    assert.equal(new URL((await link.getAttribute('href'))!, origin).searchParams.get('return_to'), '/requests');
    assert.equal(await workspace.count(), 0);
    await page.goto(`${origin}/portal?view=generate`);
    const frame = page.locator('.public-landing iframe');
    await page.frameLocator('.public-landing iframe').getByText('Custom introduction').waitFor();
    assert.equal(await frame.getAttribute('sandbox'), '');
    assert.notEqual(await page.title(), '123');
    assert.equal(await workspace.count(), 0);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await page.route('**/self/v1/key', route => route.fulfill({ json: { key_id: 'fixture', alias: 'Fixture', credential_generation: 1, currency: 'USD' } }));
    await page.route('**/v1/models', route => route.fulfill({ json: { data: [] } }));
    await page.locator('.self-sign-in input').fill('fixture-client-token');
    await page.locator('.self-sign-in button[type="submit"]').click();
    await page.locator('.app-main-content[data-route="generate"]').waitFor();
    await page.getByText(/No image or video generation models|没有可用的图片或视频生成模型/).waitFor();
    assert.equal(await page.locator('.generation-create select, .generation-create button').count(), 0);
    assert.equal(await page.locator('.public-landing').count(), 0);
    await page.locator('.clear-credential').click();
    await page.locator('.self-sign-in').waitFor();
    assert.equal(await workspace.count(), 0);
    assert.equal(page.url(), `${origin}/portal?view=generate`);

    // Deny access before even the inline theme bootstrap runs.
    const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.addInitScript(() => {
      Object.defineProperty(window, 'localStorage', {
        get() { throw new DOMException('Storage blocked', 'SecurityError'); },
      });
    });
    await page.setViewportSize({ width: 1024, height: 800 });
    await page.reload();
    await page.locator('.self-sign-in input').fill('fixture-client-token');
    await page.locator('.self-sign-in button[type="submit"]').click();
    const label = page.locator('.app-nav-item[aria-current="page"] span').first();
    await label.waitFor({ state: 'visible' });
    assert.deepEqual(await page.evaluate(() => [document.documentElement.lang, document.documentElement.dataset.theme]), ['en', 'light']);
    await page.getByRole('button', { name: 'Collapse sidebar', exact: true }).click();
    await label.waitFor({ state: 'hidden' });
    await page.getByRole('button', { name: 'Expand sidebar', exact: true }).click();
    await label.waitFor({ state: 'visible' });
    assert.deepEqual(errors, []);
  } finally { await browser.close(); }
});

test('a late image submission cannot clear the video draft', { timeout: 60000 }, async () => {
  const origin = await getOrigin();
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.route('**/self/v1/key', route => route.fulfill({ json: { key_id: 'fixture', credential_generation: 1, currency: 'USD' } }));
    const model = { id: 'fixture-model', modalities: ['image', 'video'],
      generation_schema: { type: 'object', properties: { prompt: { type: 'string' }, style: { type: 'string' } } } };
    await page.route('**/v1/models', route => route.fulfill({ json: { data: [model] } }));
    let release!: () => void;
    const pending = new Promise<void>(resolve => { release = resolve; });
    const endpoint = '**/v1/images/generations';
    await page.route(endpoint, async route => { await pending; await route.fulfill({ json: { id: 'fixture-job' } }); });
    await page.goto(`${origin}/portal?view=generate`);
    await page.locator('.self-sign-in input').fill('fixture-client-token');
    await page.locator('.self-sign-in button[type="submit"]').click();
    const panel = page.locator('.generation-create');
    const kind = panel.locator('select');
    const prompt = panel.locator('textarea');
    await kind.selectOption('video');
    await panel.locator('input[type="number"]').fill('12');
    await prompt.fill('first draft');
    await kind.selectOption('image');
    assert.equal(await prompt.inputValue(), 'first draft');
    await panel.locator('.model-picker-trigger').click();
    await page.getByRole('option', { name: /fixture-model/ }).click();
    const style = panel.locator('#root_style');
    await style.fill('first style');
    await Promise.all([page.waitForRequest(endpoint), panel.locator('button[type="submit"]').click()]);
    assert.equal(await panel.locator('.model-picker-trigger').isDisabled(), true);
    assert.equal(await prompt.isDisabled(), true);
    assert.equal(await style.isDisabled(), true);
    assert.equal(await kind.isEnabled(), true);
    await kind.selectOption('video');
    assert.equal(await panel.locator('input[type="number"]').inputValue(), '5');
    await panel.locator('.model-picker-trigger').click();
    await page.getByRole('option', { name: /fixture-model/ }).click();
    assert.equal(await style.inputValue(), '');
    await style.fill('new style');
    await prompt.fill('new video draft');
    const response = page.waitForResponse(endpoint);
    release();
    await (await response).finished();
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await prompt.inputValue(), 'new video draft');
    assert.equal(await style.inputValue(), 'new style');
    assert.equal(await panel.locator('.notice.success').count(), 0);
  } finally { await browser.close(); }
});

test('Portal shares Fluent controls, surfaces and metric styling across themes', { timeout: 60000 }, async () => {
  const base = `${await getOrigin()}/e2e/fixtures/portal-shared-design.html`;
  const browser = await chromium.launch({ headless: true });
  const shots = fileURLToPath(new URL('../e2e-artifacts/ui-system/portal', import.meta.url)); await mkdir(shots, { recursive: true });
  const key = { key_id: 'fixture-key', alias: 'Shared design account', currency: 'USD', credential_generation: 1, created_at: 1, available_balance: '9223372036691.748787', policy: { enforcement_mode: 'prepaid', requests_per_minute: 60, tokens_per_minute: 6000, max_concurrency: 4, daily_budget: null, weekly_budget: null, lifetime_budget: null } };
  const budget = { limit: null, settled: '0', reserved: '0', remaining: null, reset_at: null };
  try {
    for (const theme of ['light', 'dark']) for (const width of [390, 1440]) {
      const page = await browser.newPage({ viewport: { width, height: 1000 } });
      const errors: string[] = []; page.on('pageerror', error => errors.push(error.message));
      await page.addInitScript(() => { localStorage.setItem('mtc-locale', 'en'); });
      await page.route('**/self/v1/**', route => {
        assert.equal(route.request().method(), 'GET', 'fixture allows no writes');
        const path = new URL(route.request().url()).pathname;
        const json = path.endsWith('/limits') ? { ...key, captured_at: 1, reserved_balance: '0', rpm: { limit: 60, used: 2, remaining: 58, reset_at: 1 }, tpm: { limit: 6000, used: 20, remaining: 5980, reset_at: 1 }, concurrency: { limit: 4, active: 0, remaining: 4 }, daily_budget: budget, weekly_budget: budget, lifetime_budget: budget } : path.endsWith('/key') ? key : path.includes('/stats') ? { key_id: key.key_id, summary: { total_requests: 12, successful_requests: 10, failed_requests: 2, input_tokens: 1000, output_tokens: 500, total_cost: '0.000001', costs: [] }, by_model: [], by_day: [], errors: [] } : [];
        return route.fulfill({ json });
      });
      await page.goto(base);
      await page.evaluate(theme => { document.documentElement.dataset.theme = theme; }, theme);
      const input = page.locator('.self-sign-in .fui-Input input');
      await input.fill('fixture-only-client-token');
      assert.equal(await input.getAttribute('type'), 'password');
      await page.locator('.credential-visibility').click(); assert.equal(await input.getAttribute('type'), 'text');
      await page.locator('.credential-visibility').click(); assert.equal(await input.getAttribute('type'), 'password');
      await page.locator('.self-sign-in button[type="submit"]').click();
      await page.locator('.self-overview .self-account-summary').waitFor();
      await page.locator('.self-overview .self-limit-snapshot').waitFor();
      assert.equal(await page.locator('.self-overview-caption').innerText(), 'Last 24 hours');
      await page.locator('.self-overview-recent .panel-title').getByText(/All time/).waitFor();
      assert.equal(await page.locator('.self-account-summary h2').innerText(), key.alias);
      assert.match(await page.locator('.self-limit-snapshot').innerText(), /Unlimited/);
      const balance = await page.locator('.self-account-summary .metric-value').evaluate(value => {
        const range = document.createRange();
        range.selectNodeContents(value.querySelector('span') ?? value);
        return { width: value.getBoundingClientRect().width, lines: range.getClientRects().length };
      });
      assert.ok(balance.width > 200 && balance.lines > 0 && balance.lines <= 2, `${theme} ${width}: ${JSON.stringify(balance)}`);
      assert.equal(await page.locator('.self-overview > .mtc-data-surface').count(), 3);
      assert.equal(await page.locator('.self-overview > .panel').count(), 0, 'surface is reused, not nested in a second panel');
      assert.equal(await page.locator('.self-overview-metrics .metric').count(), 5);
      const metric = page.locator('.self-overview-metrics .metric').first();
      assert.equal(await metric.evaluate(el => el.classList.contains('analytics-metric')), true, 'Portal metrics reuse the shared analytics metric primitive');
      assert.equal(await metric.evaluate(el => getComputedStyle(el).borderTopWidth), '0px', 'Analytics metrics use the shared borderless surface');
      assert.equal(await metric.evaluate(el => getComputedStyle(el).borderTopLeftRadius), '8px', 'Analytics metrics retain the shared surface radius');
      assert.equal(await metric.evaluate(el => getComputedStyle(el).backgroundColor), theme === 'light' ? 'rgb(243, 247, 248)' : 'rgb(18, 40, 43)', 'Analytics metric surface follows the selected theme');
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
      assert.equal(await page.getByText('fixture-only-client-token', { exact: true }).count(), 0);
      await page.screenshot({ path: `${shots}/${theme}-${width}.png`, fullPage: true });
      assert.deepEqual(errors, []);
      await page.close();
    }
    const page = await browser.newPage();
    await page.goto(`${base}?navigation`);
    const tabs = page.getByRole('tab');
    await tabs.first().focus(); await page.keyboard.press('ArrowRight');
    assert.equal(await tabs.nth(1).evaluate(el => document.activeElement === el), true);
    await page.keyboard.press('Enter');
    await page.waitForFunction(() => document.querySelector('[data-testid="route"]')?.textContent === 'requests');
    await page.close();
  } finally { await browser.close(); }
});
