import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium, type Browser, type Page } from 'playwright';
import { createServer } from 'vite';
import { checkAnalyticsTimezone } from './analytics-timezone.js';

test('analytics browser behavior', { timeout: 60000 }, async context => {
  const executablePath=process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH??chromium.executablePath();
  if(!existsSync(executablePath)){if(process.env.MTC_REQUIRE_BROWSER==='1')throw new Error('Chromium required');return context.skip('Chromium required');}
  const server=await createServer({root:fileURLToPath(new URL('..',import.meta.url)),configFile:false,logLevel:'silent',server:{host:'127.0.0.1',port:0}});
  context.after(() => server.close());
  await server.listen();
  const address=server.httpServer!.address();assert.ok(address&&typeof address!=='string');
  const browser=await chromium.launch({executablePath,headless:true});
  context.after(() => browser.close());
  const origin = `http://127.0.0.1:${address.port}`;
  await context.test('analytics background exposes actual indexed buckets through pointer, keyboard and touch',
    { timeout: 30000 }, () => checkAnalyticsInteraction(browser, `${origin}/e2e/fixtures/analytics-interaction.html`));
  await context.test('UTC bucket epochs display in the browser zone while local day queries keep their real boundaries',
    { timeout: 30000 }, async () => {
      for (const zone of ['Asia/Shanghai', 'UTC']) await checkAnalyticsTimezone(browser, origin, zone);
    });
});

async function checkAnalyticsInteraction(browser: Browser, origin: string) {
  // Each page owns its context, input devices and cleanup. Join both even on failure.
  const results = await Promise.allSettled([
    checkAnalyticsDevice(browser, origin, false),
    checkAnalyticsDevice(browser, origin, true),
  ]);
  const errors = results.flatMap(result => result.status === 'rejected' ? [result.reason] : []);
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, 'Analytics interactions failed on both devices');
}

async function checkAnalyticsDevice(browser: Browser, origin: string, touch: boolean) {
  const page = await browser.newPage({ hasTouch: touch });
  try {
    await page.goto(origin);
    const metric = page.getByRole('slider', { name: 'Requests', exact: true });
    await metric.waitFor();
    const visibleTooltips = (targetPage: Page) => targetPage.locator('[role="tooltip"]:visible');
    const bucket = (index: number, value: string) => metric.and(page.locator(
      `:focus[aria-valuenow="${index}"][aria-valuetext$="UTC · Requests: ${value}"]`,
    ));
    // Escape leaves the first value in ARIA, but removes the active cursor.
    const firstBucket = bucket(1, '2').filter({ has: page.locator('.analytics-metric-cursor') });
    const value = touch ? '5' : '10';
    // Only accept a visible portal while the same bucket is selected on this page.
    const trend = page.locator('body').filter({ has: bucket(touch ? 4 : 3, value) })
      .locator('[role="tooltip"]:visible').filter({ hasText: `Requests: ${value}` });
    for (const theme of ['light', 'dark']) {
      await page.evaluate(theme => { document.documentElement.dataset.theme = theme; }, theme);
      for (const width of [390, 1440, 2560]) {
        await page.setViewportSize({ width, height: 1000 });
        await metric.focus();
        await page.keyboard.press('Home');
        const layout = await firstBucket.evaluate(card => {
          const { x, y, width, height } = card.getBoundingClientRect();
          return {
            x, y, width, height,
            overflow: document.documentElement.scrollWidth > innerWidth,
            shell: card.closest('.app-main-content')!.getBoundingClientRect().width,
            usage: card.closest('.usage-page')!.getBoundingClientRect().width,
          };
        });
        assert.ok(layout.width > 0 && layout.height > 0, `${theme} ${width}: Requests must have a hit area`);
        assert.equal(layout.overflow, false, `${theme} ${width}: horizontal overflow`);
        if (width === 2560) {
          assert.ok(layout.shell > 2500, 'analytics must not retain 2048px shell cap');
          assert.ok(layout.usage > 2400, 'late operator CSS must not restore the 1360px inner page cap');
        }
        const y = layout.y + layout.height * .7;
        if (touch) {
          await page.touchscreen.tap(layout.x + layout.width - 4, y);
        } else {
          await page.keyboard.press('ArrowRight');
          await bucket(2, '—').waitFor({ state: 'visible' });
          await page.mouse.move(layout.x + layout.width * .7, y);
        }
        await trend.waitFor({ state: 'visible' });
        await page.keyboard.press('Escape');
        await visibleTooltips(page).waitFor({ state: 'hidden' });
        // A resize must not move a hovered card under the pointer during the next Home.
        if (!touch) await page.mouse.move(1, 1);
      }
    }
    const assertSettlementDetail = async (targetPage: Page, action: 'pointer' | 'keyboard' | 'touch') => {
      const settlement = targetPage.getByRole('slider', { name: 'Local settlement' });
      const notice = settlement.locator('.metric-label span[tabindex]');
      await targetPage.mouse.move(1, 1);
      await settlement.focus();
      await targetPage.keyboard.press('Escape');
      if (action === 'pointer') await notice.hover();
      if (action === 'keyboard') {
        await targetPage.keyboard.press('Tab');
        await targetPage.waitForFunction(() => document.activeElement?.matches('.analytics-metric[aria-label="Local settlement"] .metric-label span[tabindex]') ?? false);
      }
      if (action === 'touch') await notice.tap();
      await targetPage.waitForFunction(() => {
        const trigger = document.querySelector<HTMLElement>('.analytics-metric[aria-label="Local settlement"] .metric-label span[tabindex]');
        const ids = trigger?.getAttribute('aria-describedby')?.split(/\s+/) ?? [];
        return ids.some(id => document.getElementById(id)?.getAttribute('role') === 'tooltip');
      });
      const describedBy = await notice.getAttribute('aria-describedby');
      assert.ok(describedBy);
      const tooltipId = await targetPage.evaluate(() => {
        const trigger = document.querySelector<HTMLElement>('.analytics-metric[aria-label="Local settlement"] .metric-label span[tabindex]');
        return (trigger?.getAttribute('aria-describedby') ?? '').split(/\s+/).find(id => document.getElementById(id)?.getAttribute('role') === 'tooltip') ?? '';
      });
      assert.ok(tooltipId);
      const tooltip = targetPage.locator(`[role="tooltip"][id=${JSON.stringify(tooltipId)}]`);
      await tooltip.waitFor({ state: 'visible' });
      assert.equal(await visibleTooltips(targetPage).count(), 1, `${action}: detail must not also expose a trend tooltip`);
      const tooltipText = await tooltip.textContent() ?? '';
      assert.match(tooltipText, /保守上限|conservative ceiling|settlement ceiling/i);
      assert.match(tooltipText, /供应商记录|provider records/i);
      assert.equal(await settlement.locator('.metric-value').textContent(), '$0.123456');
      await targetPage.keyboard.press('Escape');
      await tooltip.waitFor({ state: 'hidden' });
    };
    if (touch) {
      await assertSettlementDetail(page, 'touch');
    } else {
      assert.equal(await page.getByRole('slider').count(), 3, 'missing series must not invent samples');
      const zero = page.getByRole('slider', { name: 'All zero' });
      await zero.focus();
      assert.match(await zero.getAttribute('aria-valuetext') ?? '', /: 0$/);
      await assertSettlementDetail(page, 'pointer');
      await assertSettlementDetail(page, 'keyboard');
    }
  } finally {
    await page.close();
  }
}
