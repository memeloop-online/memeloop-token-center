import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { createServer } from 'vite';

declare global { interface Window { quotaObservedAt?: number; quotaReads: number; quotaWrites: number; quotaPrepares: number; quotaConfirms: number; quotaStatuses: number; quotaReconciles: number; quotaCurrents: number; releaseQuotaRead?: () => void } }

test('upstream themes and mock-only quota demand, consent and reconciliation contract', { timeout: 90_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const root = fileURLToPath(new URL('..', import.meta.url));
  const server = await createServer({ root, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const base = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const fixedNow = new Date('2026-09-15T00:00:00Z');
    const page = await browser.newPage();
    await page.clock.install({ time: fixedNow });
    await page.clock.pauseAt(fixedNow);
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    await page.route('**/*', (route) => {
      const url = new URL(route.request().url());
      return url.origin !== base || url.pathname.startsWith('/internal/') ? route.abort() : route.continue();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    const url = `${base}/e2e/fixtures/upstream-ux-static.html`;
    const artifacts = join(root, 'e2e-artifacts', 'upstream-quota');
    await mkdir(artifacts, { recursive: true });
    await page.goto(url);
    assert.equal(await page.getByLabel('Base URL', { exact: true }).getAttribute('readonly'), '');
    const attempts = page.getByLabel('Connect attempts', { exact: true });
    await attempts.waitFor();
    const policy = page.locator('.network-proxy-policy-workspace');
    const proxy = policy.getByLabel(/^Fixed exit\s*\*?$/);
    await proxy.selectOption('');
    assert.equal(await policy.getByRole('button', { name: 'Save account policy', exact: true }).isEnabled(), false);
    await proxy.selectOption('static-exit-2');
    assert.equal(await policy.getByRole('button', { name: 'Save account policy', exact: true }).isEnabled(), true);
    // Discard this local selection. The fixture rejects every write.
    await policy.getByRole('button', { name: 'Cancel changes', exact: true }).click();
    assert.equal(await proxy.inputValue(), 'static-exit-1');
    await page.getByText('Historical snapshot', { exact: true }).waitFor();
    assert.equal(await page.getByRole('meter').count(), 1, 'unknown usage never renders a zero/full meter');
    assert.equal(await page.getByRole('button', { name: 'Reset upstream quota', exact: true }).isEnabled(), false);
    for (const [theme, width] of [['light', 1440], ['dark', 390]] as const) {
      await page.evaluate((value) => { document.documentElement.dataset.theme = value; }, theme);
      const styles = await page.evaluate(() => {
        const border = getComputedStyle(document.querySelector('.upstream-connection')!);
        const label = getComputedStyle(document.querySelector('.upstream-connection dt')!);
        return { border: border.borderTopColor, width: border.borderTopWidth, style: border.borderTopStyle, muted: label.color };
      });
      assert.deepEqual(styles, { border: theme === 'light' ? 'rgb(195, 213, 219)' : 'rgb(61, 105, 113)', width: '1px', style: 'solid', muted: theme === 'light' ? 'rgb(82, 105, 112)' : 'rgb(145, 170, 176)' });
      await attempts.focus();
      // The proxy editor was closed with a pointer click. Re-enter through the
      // keyboard: programmatic focus alone correctly does not imply :focus-visible.
      await page.keyboard.press('Tab');
      await page.keyboard.press('Shift+Tab');
      const focus = await attempts.evaluate(element => {
        const style = getComputedStyle(element);
        return { active: document.activeElement === element, width: Number.parseFloat(style.outlineWidth), style: style.outlineStyle, color: style.outlineColor };
      });
      assert.equal(focus.active, true);
      assert.ok(focus.width >= 2, 'connect attempts retains a visible keyboard focus indicator');
      assert.equal(focus.style, 'solid');
      assert.notEqual(focus.color, 'rgba(0, 0, 0, 0)');
        await page.setViewportSize({ width, height: 900 });
        const overflow = await page.evaluate(() => ({
          viewport: document.documentElement.clientWidth,
          width: document.documentElement.scrollWidth,
          elements: Array.from(document.body.querySelectorAll<HTMLElement>('*')).flatMap(element => {
            const rect = element.getBoundingClientRect();
            return rect.width > 0 && (rect.left < 0 || rect.right > document.documentElement.clientWidth)
              ? [{ tag: element.tagName, className: element.className, left: rect.left, right: rect.right, width: rect.width }]
              : [];
          }).slice(0, 12),
        }));
        assert.ok(overflow.width <= overflow.viewport, `upstream layout overflow ${theme}/${width}: ${JSON.stringify(overflow)}`);
        await page.screenshot({ path: join(artifacts, `upstream-quota-${theme}-${width}.png`), fullPage: true });
    }
    // Exercise the real UpstreamQuota, with fetch replaced by the strict local fixture.
    const quotaUrl = `${base}/e2e/fixtures/upstream-quota.html?mode=unknown`;
    await page.goto(quotaUrl);
    const history = page.getByRole('button', { name: 'Quota cycle history', exact: true });
    await history.waitFor();
    assert.equal(await page.evaluate(() => window.quotaReads), 0);
    await history.click();
    const cycles = page.locator('.upstream-quota-window');
    await cycles.first().getByText('Used: 0%', { exact: true }).waitFor();
    assert.equal(await cycles.count(), 4);
    await page.getByText(/by model and currency include only records processed so far\. Reporting delays/).waitFor();
    await cycles.nth(1).getByText('No costs reported yet. This does not mean zero cost.').waitFor();
    const observed = await page.evaluate(() => {
      if (window.quotaObservedAt === undefined) throw new Error('Missing quota history fixture observation');
      return new Date(window.quotaObservedAt).toLocaleString('en');
    });
    await cycles.first().getByText(`Last observation in cycle: ${observed}`, { exact: true }).waitFor();
    assert.equal(await cycles.getByText(/^Supplier-reported cycle end:/).count(), 4);
    assert.equal(await cycles.getByText(/^(Resets |Last observation before reset:)/).count(), 0);
    const changed = await cycles.nth(2).innerText();
    assert.match(changed, /Reported weekly windows overlap\. The actual reset time is unknown\./);
    assert.match(changed, /First observed balance: 42%/);
    assert.match(changed, /Weekly quota remaining at the same observation: .*28%/);
    assert.match(await cycles.last().innerText(), /gap between recorded weekly windows/);
    assert.match(await cycles.first().innerText(), /First observed balance: 95% · Weekly remaining then: .*42%/);
    assert.equal(await cycles.getByText('First observation in cycle: Unknown', { exact: true }).count(), 2);
    assert.match(await cycles.first().innerText(), /Weekly quota remaining at the same observation: .*25%/);
    assert.match(await cycles.last().innerText(), /Weekly quota remaining at the same observation: Unknown/);
    assert.match(await cycles.last().innerText(), /Used: Unknown/);
    assert.equal(await page.getByText('alpha · 0 USD · Requests: 0', { exact: true }).count(), 2);
    assert.equal(await page.getByText('alpha · 0.000001 EUR · Requests: 2', { exact: true }).count(), 2);
    assert.equal(await page.getByText('beta · 0.25 EUR · Requests: 3', { exact: true }).count(), 2);
    assert.equal(await page.getByText(/Requests: 4/).count(), 0);
    await page.getByRole('button', { name: 'Previous 7 days' }).click();
    await page.getByText('No completed cycles recorded for this range.').waitFor();
    assert.equal(await cycles.count(), 0);
    await history.click();
    assert.equal(await page.evaluate(() => window.quotaReads), 2);
    await page.goto(quotaUrl);
    const view = page.getByRole('button', { name: 'View quota', exact: true });
    await view.waitFor();
    assert.deepEqual(await page.evaluate(() => [window.quotaReads, window.quotaWrites]), [0, 0]);
    await view.click();
    await page.locator('.upstream-quota-windows').getByText('Codex usage · 5-hour limit', { exact: true }).waitFor();
    assert.equal(await page.getByRole('region', { name: 'Quota reset', exact: true }).count(), 1, 'one flat reset section owns explanation and action');
    const reset = page.getByRole('button', { name: 'Reset upstream quota', exact: true });
    await page.waitForFunction(() => window.quotaCurrents === 1 && !document.querySelector<HTMLButtonElement>('.upstream-quota-reset-action button')?.disabled);
    await reset.hover();
    assert.deepEqual(await page.evaluate(() => [window.quotaReads, window.quotaPrepares, window.quotaConfirms, window.quotaWrites]), [1, 0, 0, 0]);
    assert.equal(await page.evaluate(() => window.quotaCurrents), 1, 'one DB-only read recovers an unresolved operation after refresh');
    await reset.click();
    const dialog = page.getByRole('dialog');
    await dialog.waitFor();
    assert.match(await dialog.innerText(), /quota-account.*1 upstream reset credit/s);
    assert.equal(await dialog.getByRole('button', { name: 'Cancel', exact: true }).evaluate((node) => node === document.activeElement), true);
    await page.screenshot({ path: join(artifacts, 'upstream-quota-confirm-mobile.png'), fullPage: true });
    await dialog.getByRole('button', { name: 'Cancel', exact: true }).click();
    await dialog.waitFor({ state: 'hidden' });
    await page.getByRole('button', { name: 'Continue reset confirmation', exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => [window.quotaPrepares, window.quotaConfirms, window.quotaWrites]), [1, 0, 1], 'cancel permits only non-consuming preparation');
    assert.equal(await reset.count(), 0, 'cancelled preparation remains locked');
    // Re-entering the page recovers the durable prepared operation without its
    // confirmation secret, while keeping the exact deadline and live countdown visible.
    await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=prepared-current`);
    await view.click();
    await page.getByRole('button', { name: 'Previous operation details', exact: true }).click();
    const recoveredExpiry = page.locator('[data-reset-operation-expiry]');
    await recoveredExpiry.waitFor();
    const exactPreparedExpiry = await page.evaluate(() => new Date(Date.now() + 120_000).toLocaleString('en'));
    assert.equal(await recoveredExpiry.innerText(), `Confirmation expires ${exactPreparedExpiry} · Expires in 2m`);
    assert.deepEqual(await page.evaluate(() => [window.quotaCurrents, window.quotaPrepares, window.quotaConfirms]), [1, 0, 0], 'page re-entry only recovers the prepared operation');
    assert.equal(await page.getByRole('button', { name: 'Continue reset confirmation', exact: true }).count(), 0, 'the confirmation secret is never recovered from durable state');
    await page.clock.fastForward(61_000);
    await page.getByText(/Expires in less than 1 min/, { exact: false }).waitFor();
    await page.clock.fastForward(65_000);
    await page.waitForFunction(() => !document.querySelector<HTMLButtonElement>('.upstream-quota-reset-action button')?.disabled);
    await reset.waitFor();
    assert.deepEqual(await page.evaluate(() => [window.quotaPrepares, window.quotaConfirms]), [0, 0], 'expired preparation unlocks automatically without consuming a credit');
    // A failed status read has an explicit retry; a settled reset refreshes all
    // displayed values and permits a separately confirmed future reset.
    await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=status-retry`);
    await view.click();
    await page.getByRole('button', { name: 'Check operation status', exact: true }).click();
    await page.waitForFunction(() => window.quotaCurrents === 2);
    await page.waitForFunction(() => !document.querySelector<HTMLButtonElement>('.upstream-quota-reset-action button')?.disabled);
    assert.equal(await reset.isEnabled(), true);
    await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=reset-settled`);
    await view.click();
    await reset.click();
    await dialog.getByRole('button', { name: 'Cancel', exact: true }).click();
    await page.getByRole('button', { name: 'Continue reset confirmation', exact: true }).click();
    await dialog.waitFor();
    assert.equal(await page.evaluate(() => window.quotaConfirms), 0, 'resuming canceled preparation still requires explicit confirmation');
    await dialog.getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.waitForFunction(() => window.quotaReads === 2 && window.quotaConfirms === 1);
    assert.equal(await reset.isEnabled(), true, 'a settled accepted operation no longer locks this account');
    assert.deepEqual(await page.getByRole('meter').evaluateAll(nodes => nodes.map(node => node.getAttribute('value'))), ['0', '0']);
    assert.match(await page.locator('.upstream-quota').innerText(), /20\.00/);
    assert.match(await page.locator('.upstream-quota-reset').innerText(), /1/);
    await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=reset-settled-busy`);
    await view.click();
    await page.getByRole('button', { name: 'Refresh quota', exact: true }).click();
    await page.waitForFunction(() => typeof window.releaseQuotaRead === 'function');
    await reset.click();
    await dialog.getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.waitForFunction(() => window.quotaConfirms === 1);
    assert.equal(await page.evaluate(() => window.quotaReads), 2, 'a reset queues a refresh behind the pre-reset read');
    await page.evaluate(() => window.releaseQuotaRead?.());
    await page.waitForFunction(() => window.quotaReads === 3);
    assert.deepEqual(await page.getByRole('meter').evaluateAll(nodes => nodes.map(node => node.getAttribute('value'))), ['0', '0'], 'the late pre-reset response is followed by a fresh quota read');
    // Fresh mount starts an independent operation; only explicit confirmation consumes.
    await page.goto(quotaUrl);
    await view.click();
    await page.getByRole('region', { name: 'Quota reset', exact: true }).waitFor();
    await reset.click();
    await dialog.getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    const reconcile = page.getByRole('button', { name: 'Reconcile upstream quota (read only)', exact: true });
    await reconcile.waitFor();
    assert.deepEqual(await page.evaluate(() => [window.quotaPrepares, window.quotaConfirms]), [1, 1]);
    await reconcile.click();
    await page.waitForFunction(() => window.quotaReconciles === 1 && !document.querySelector<HTMLButtonElement>('.upstream-quota-reset-action button')?.disabled);
    assert.deepEqual(await page.evaluate(() => [window.quotaPrepares, window.quotaConfirms, window.quotaStatuses, window.quotaReconciles, window.quotaWrites]), [1, 1, 0, 1, 3], 'inspection never repeats preparation or consumption');
    assert.equal(await reset.count(), 0);
    // A driver with no quota adapter is an explicit product limitation, not
    // evidence that the supplier has no quota or that reset is unsupported.
    // Keep the useful read result and omit the empty reset-action surface.
    await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=unsupported`);
    await view.click();
    await page.getByText('Quota for this account cannot be viewed here. Check it with the model service provider.', { exact: true }).waitFor();
    assert.equal(await page.getByRole('region', { name: 'Quota reset', exact: true }).count(), 0);
    assert.deepEqual(await page.evaluate(() => [window.quotaReads, window.quotaWrites, window.quotaPrepares, window.quotaConfirms]), [1, 0, 0, 0]);
    // Read failures are mock-only; no reset/prepare/reconcile calls are made.
    for (const [mode, message] of [
      ['stale-error', 'Quota connection configuration validation failed. Check this account’s network proxy and destination access policy configuration.'],
      ['rate-limited', 'The supplier rate-limited quota reading. This read did not succeed; retry manually later.'],
      ['permission', 'Your current credential cannot read upstream quota for this tenant. Check your sign-in and read permissions.'],
    ]) {
      await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=${mode}`);
      await view.click();
      await page.getByRole('alert').getByText(message, { exact: true }).waitFor();
      if (mode !== 'permission') {
        await page.locator('.upstream-quota-windows').getByText('Codex usage · 5-hour limit', { exact: true }).waitFor();
        await page.getByText(/This refresh failed\. The values below are the last successful observation from .+ and may be outdated\. Retry manually for current quota\./).waitFor();
        assert.equal(await page.getByRole('meter').count(), 1);
      }
      assert.equal(await page.getByText('fixture-sensitive-message-must-not-render').count(), 0);
      assert.deepEqual(await page.evaluate(() => [window.quotaReads, window.quotaWrites, window.quotaPrepares, window.quotaConfirms, window.quotaReconciles]), [1, 0, 0, 0, 0]);
    }
    for (const [locale, theme, width] of [['en', 'light', 1440], ['zh-CN', 'dark', 390]] as const) {
      await page.clock.setFixedTime(new Date('2026-09-15T00:00:00Z'));
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await page.goto(`${base}/e2e/fixtures/upstream-quota.html?mode=kimi&units=1`);
      await page.getByRole('button', { name: locale === 'en' ? 'View quota' : '查看额度', exact: true }).click();
      await page.getByText(locale === 'en' ? 'Remaining 100%' : '剩余 100%', { exact: true }).waitFor();
      await page.getByText(locale === 'en' ? 'Remaining 75%' : '剩余 75%', { exact: true }).waitFor();
      assert.equal(await page.getByText(/100 \/ 100/).count(), 0, 'unitless normalized values never look like an absolute allowance');
      assert.equal(await page.locator('.upstream-quota-reset').count(), 0, 'unsupported reset capability has no empty section or action');
      await page.getByText(locale === 'en' ? 'Remaining 25 / 100 requests' : '剩余 25 / 100 请求', { exact: true }).waitFor();
      await page.getByText(locale === 'en' ? 'Remaining 25 / 100 tokens' : '剩余 25 / 100 词元', { exact: true }).waitFor();
      await page.getByText(`${locale === 'en' ? 'Remaining' : '剩余'} 25 / 100 Vendor Compute Units`, { exact: true }).waitFor();
      await page.getByText(locale === 'en' ? 'Resets in 7d' : '距重置 7天', { exact: true }).waitFor();
      const exactDate = await page.evaluate(locale => new Date('2026-09-22T00:00:00Z').toLocaleString(locale), locale);
      await page.getByText(`${locale === 'en' ? 'Resets' : '重置于'} ${exactDate}`, { exact: true }).waitFor();
      assert.equal(await page.locator('.upstream-quota-window').count(), 5);
      assert.equal(await page.locator('.upstream-quota-window meter').count(), 5);
      assert.deepEqual(await page.evaluate(() => [window.quotaReads, window.quotaWrites, window.quotaPrepares, window.quotaConfirms]), [1, 0, 0, 0]);
      await page.setViewportSize({ width, height: 900 });
      await page.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
      await page.screenshot({ path: join(artifacts, `kimi-percent-${locale}-${width}.png`), fullPage: true });
    }
    assert.deepEqual(errors, []);
  } finally {
    await browser.close();
    await server.close();
  }
});
