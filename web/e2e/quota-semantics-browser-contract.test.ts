import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

test('failed quota refresh labels retained zeroes as historical and hides unobserved zeroes', { timeout: 30_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(5_000);
    await page.clock.install({ time: new Date('2026-09-14T12:30:00Z') });
    const forbiddenRequests: string[] = [];
    const pageErrors: string[] = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin || url.pathname.startsWith('/internal/')) {
        forbiddenRequests.push(url.pathname); return route.abort();
      }
      return route.continue();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/quota-semantics.html`);

    const kimi = page.locator('[data-case="kimi-choice"]');
    const kimiSummary = kimi.locator('.quota-summary');
    const choice = kimi.getByRole('combobox', { name: 'Allowance shown in summaries' });
    assert.match(await kimiSummary.innerText(), /Weekly limit.*10% used/);
    await choice.selectOption('limit-0');
    await page.waitForFunction(() => document.querySelector('[data-case="kimi-choice"] .quota-summary')?.textContent?.includes('80% used'));
    assert.match(await kimiSummary.innerText(), /5-hour limit.*80% used/);
    assert.match(await page.locator('[data-case="kimi-other-account"] .quota-summary').innerText(), /Weekly limit.*10% used/);
    await page.reload();
    assert.equal(await choice.inputValue(), 'limit-0');
    assert.match(await kimiSummary.innerText(), /5-hour limit.*80% used/);
    await choice.selectOption('');
    await page.waitForFunction(() => document.querySelector('[data-case="kimi-choice"] .quota-summary')?.textContent?.includes('10% used'));

    await page.evaluate(() => {
      Reflect.set(window, 'quotaOriginalSetItem', Storage.prototype.setItem);
      Storage.prototype.setItem = () => { throw new DOMException('Storage unavailable', 'QuotaExceededError'); };
    });
    try {
      await choice.selectOption('limit-0');
      await page.waitForFunction(() => document.querySelector('[data-case="kimi-choice"] .quota-summary')?.textContent?.includes('80% used'));
    } finally {
      await page.evaluate(() => { Storage.prototype.setItem = Reflect.get(window, 'quotaOriginalSetItem'); });
    }
    await choice.selectOption('');
    await page.waitForFunction(() => document.querySelector('[data-case="kimi-choice"] .quota-summary')?.textContent?.includes('10% used'));

    const longWindows = page.locator('[data-case="kimi-long-windows"]');
    assert.match(await longWindows.locator('.quota-summary').innerText(), /Kimi Coding usage · Total limit · 30% used/);
    assert.equal(await longWindows.locator('.quota-summary-reset').count(), 0, 'a total window has no inferred reset');
    for (const period of ['Total limit', 'Calendar month limit']) {
      const window = longWindows.locator('.upstream-quota-window').filter({ hasText: period });
      assert.equal(await window.locator('.upstream-quota-window-reset').innerText(), 'Reset time unknown');
    }
    assert.match(await longWindows.innerText(), /Weekly limit/);
    assert.match(await longWindows.innerText(), /5-hour limit/);
    assert.doesNotMatch(await longWindows.innerText(), /30-day|Estimated reset/);
    assert.match(await page.locator('[data-case="kimi-exhausted"] .quota-summary').innerText(), /5-hour limit · 100% used/, 'an exhausted window leads the overview');

    const summary = page.locator('[data-case="summary"]');
    assert.match(await summary.innerText(), /Codex usage · 5-hour limit · 51% used/);
    assert.equal(await summary.getByRole('meter').getAttribute('aria-valuenow'), '51');
    assert.match(await summary.getByRole('meter').getAttribute('aria-valuetext') ?? '', /51% used/);
    await summary.locator('[tabindex="0"]').focus();
    const windows = page.getByRole('tooltip').filter({ hasText: 'Weekly limit' });
    await windows.waitFor();
    assert.match(await windows.innerText(), /20%/);
    assert.match(await windows.innerText(), /Codex code review/);
    assert.match(await windows.innerText(), /—/);
    assert.equal(await windows.locator('[data-quota-window-reset]').count(), 3, 'each usage window owns its reset-time row');
    const primaryReset = await page.evaluate(() => new Date(Date.UTC(2030, 0, 2, 10)).toLocaleString('en'));
    const secondaryReset = await page.evaluate(() => new Date(Date.UTC(2030, 0, 3, 11)).toLocaleString('en'));
    assert.equal(await windows.locator('[data-quota-window-reset="code:primary_window"]').innerText(), `Resets ${primaryReset}`);
    assert.equal(await windows.locator('[data-quota-window-reset="code:secondary_window"]').innerText(), `Estimated reset ${secondaryReset}`);
    assert.equal(await windows.locator('[data-quota-window-reset="code_review:primary_window"]').innerText(), 'Reset time unknown');
    const knownCredit = windows.locator('[data-reset-credit-expiry="known"]');
    assert.match(await knownCredit.innerText(), /Next reset opportunity expires:/);
    await page.keyboard.press('Escape');
    await windows.waitFor({ state: 'hidden' });
    await page.locator('[data-case="summary-no-expiry"] [tabindex="0"]').focus();
    await windows.waitFor();
    assert.equal(await windows.locator('[data-reset-credit-expiry]').count(), 0, 'an undeclared credit expiry stays hidden even when the response includes credits');
    assert.equal(await windows.locator('[data-quota-window-reset]').count(), 3, 'usage window reset times remain independent');
    await page.keyboard.press('Escape');
    for (const [name, state, message] of [
      ['summary-credit-unknown', 'unknown', 'Reset opportunity expiry unknown'],
      ['summary-credit-none', 'none', 'No unexpired reset opportunities'],
    ] as const) {
      await page.locator(`[data-case="${name}"] [tabindex="0"]`).focus();
      const expiry = page.getByRole('tooltip').locator(`[data-reset-credit-expiry="${state}"]`);
      await expiry.waitFor();
      assert.equal(await expiry.innerText(), message);
      await page.keyboard.press('Escape');
    }
    assert.match(await page.locator('[data-case="summary-retained"]').innerText(), /Refresh failed · last observed Codex usage · 5-hour limit 0% used/);
    assert.equal(await page.locator('[data-case="summary-unobserved"]').getByRole('meter').count(), 0);
    const expiring = page.locator('[data-case="summary-expiring"]');
    assert.doesNotMatch(await expiring.innerText(), /Last observed/);
    await page.clock.fastForward(6_000);
    await page.waitForFunction(() => document.querySelector('[data-case="summary-expiring"]')?.textContent?.includes('Last observed'));

    const retained = page.locator('[data-case="retained"]');
    const retainedText = await retained.innerText();
    assert.match(retainedText, /Codex usage · 5-hour limit/);
    assert.match(retainedText, /Last observed balance 0/);
    assert.match(retainedText, /Last observed · may be outdated/);
    assert.match(retainedText, /This refresh failed/);
    assert.doesNotMatch(retainedText, /code:primary_window|codex_usage/);
    assert.equal(await retained.locator('meter').count(), 1);
    const retainedCredits = retained.locator('[data-quota-extra-credits] [tabindex="0"]');
    assert.match(await retainedCredits.innerText(), /^Last observed balance 0/);
    await retainedCredits.focus();
    const creditExplanation = page.getByRole('tooltip').filter({ hasText: 'Last observed: Upstream reports extra credits' });
    await creditExplanation.waitFor();
    assert.match(await creditExplanation.innerText(), /Extra credits are counted apart from plan windows/);
    await page.keyboard.press('Escape');
    const unmapped = page.locator('[data-case="unmapped"]');
    assert.match(await unmapped.innerText(), /Codex additional usage · 5-hour limit/);
    assert.doesNotMatch(await unmapped.innerText(), /bengalfox|balance 0/i, 'an internal feature is not a model name; unsourced zero is not a balance');
    assert.doesNotMatch(await page.locator('[data-case="missing-balance"]').innerText(), /balance/i, 'a credits source without its balance field does not imply a zero balance');

    await retained.locator('[data-quota-evidence="code:primary_window"]').click();
    const evidence = page.getByRole('tooltip').filter({ hasText: /OpenAI Codex usage endpoint · Raw window ID: code:primary_window · Raw source: codex_usage/ });
    await evidence.waitFor();

    const unobserved = page.locator('[data-case="unobserved"]');
    const unobservedText = await unobserved.innerText();
    assert.match(unobservedText, /without a confirmed quota observation/);
    assert.doesNotMatch(unobservedText, /Last observed balance|Upstream balance|Codex usage · Weekly limit/);
    assert.equal(await unobserved.locator('meter').count(), 0);
    assert.equal(await unobserved.locator('.upstream-quota-window-heading strong').count(), 0);
    assert.deepEqual(forbiddenRequests, []);
    assert.deepEqual(pageErrors, []);
    const artifacts = fileURLToPath(new URL('../e2e-artifacts/upstream-quota/', import.meta.url));
    await mkdir(artifacts, { recursive: true });
    for (const theme of ['light', 'dark']) {
      await page.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
      await summary.locator('[tabindex="0"]').click();
      await windows.waitFor();
      await page.screenshot({ path: `${artifacts}/quota-summary-${theme}.png` });
      assert.equal(await summary.locator('meter').count(), 0, 'themed Fluent component, not a browser-colored native meter');
      await page.keyboard.press('Escape');
    }
  } finally { await browser.close(); await server.close(); }
});
