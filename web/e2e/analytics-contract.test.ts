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
  const page=await browser.newPage();
  const touchPage=await browser.newPage({hasTouch:true});
  try {
    await Promise.all([page.goto(origin), touchPage.goto(origin)]);
    const metric=page.getByRole('slider',{name:'Requests'});await metric.waitFor();
    const touchMetric=touchPage.getByRole('slider',{name:'Requests'});await touchMetric.waitFor();
    // React commits the selected bucket asynchronously and Fluent keeps hidden tooltip portals mounted.
    // Wait for the committed value and scope tooltip checks to visible content before sending the next input.
    const waitForMetricValue = async (targetPage: Page, suffix: string) => {
      await targetPage.waitForFunction((expected: string) => document.querySelector<HTMLElement>('[role="slider"][aria-label="Requests"]')?.getAttribute('aria-valuetext')?.endsWith(expected) ?? false, suffix);
    };
    const visibleTooltips = (targetPage: Page) => targetPage.locator('[role="tooltip"]:visible');
    // Measure every layout before opening any portals. Finish on desktop and
    // mobile respectively; bucket selection uses the same four samples in each.
    for (const [target, slider, widths, themes] of [
      [page, metric, [390, 1440, 2560], ['light', 'dark']],
      [touchPage, touchMetric, [2560, 1440, 390], ['dark', 'light']],
    ] as const) {
      for (const theme of themes) {
        await target.evaluate(async theme => {
          document.documentElement.dataset.theme = theme;
          // Let the Fluent provider observe the theme before measuring.
          await new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
        }, theme);
        for (const width of widths) {
          await target.setViewportSize({ width, height: 1000 });
          const layout = await slider.evaluate(card => {
            const box = card.getBoundingClientRect();
            return {
              rendered: box.width > 0 && box.height > 0,
              overflow: document.documentElement.scrollWidth > innerWidth,
              shell: card.closest('.app-main-content')!.getBoundingClientRect().width,
              usage: card.closest('.usage-page')!.getBoundingClientRect().width,
            };
          });
          assert.ok(layout.rendered, `${theme} ${width}: Requests must have a hit area`);
          assert.equal(layout.overflow, false, `${theme} ${width}: horizontal overflow`);
          if (width === 2560) {
            assert.ok(layout.shell > 2500, 'analytics must not retain 2048px shell cap');
            assert.ok(layout.usage > 2400, 'late operator CSS must not restore the 1360px inner page cap');
          }
        }
      }
    }
    const checkTrendTooltip = async (target: Page, text: string) => {
      const trendTooltip = visibleTooltips(target).filter({ hasText: text });
      await trendTooltip.waitFor({ state: 'visible' });
      await target.keyboard.press('Escape');
      await visibleTooltips(target).waitFor({ state: 'hidden' });
    };
    await metric.focus();
    await page.keyboard.press('ArrowRight');
    await waitForMetricValue(page, 'Requests: —');
    assert.match(await metric.getAttribute('aria-valuetext') ?? '', /Requests: —$/);
    await page.keyboard.press('Home');
    await waitForMetricValue(page, 'Requests: 2');
    assert.match(await metric.getAttribute('aria-valuetext') ?? '', /UTC · Requests: 2$/);
    const box = await metric.boundingBox(); assert.ok(box);
    await page.mouse.move(box.x + box.width * .7, box.y + box.height * .7);
    await waitForMetricValue(page, 'Requests: 10');
    assert.match(await metric.getAttribute('aria-valuetext') ?? '', /Requests: 10$/);
    await checkTrendTooltip(page, 'Requests: 10');

    const touchBox = await touchMetric.boundingBox(); assert.ok(touchBox);
    await touchPage.touchscreen.tap(touchBox.x + touchBox.width - 4, touchBox.y + touchBox.height * .7);
    await waitForMetricValue(touchPage, 'Requests: 5');
    assert.match(await touchMetric.getAttribute('aria-valuetext') ?? '', /Requests: 5$/);
    await checkTrendTooltip(touchPage, 'Requests: 5');
    assert.equal(await page.getByRole('slider').count(),3,'missing series must not invent samples');
    await page.getByRole('slider',{name:'All zero'}).focus();assert.match(await page.getByRole('slider',{name:'All zero'}).getAttribute('aria-valuetext')??'',/: 0$/);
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
    await assertSettlementDetail(page, 'pointer');
    await assertSettlementDetail(page, 'keyboard');
    await assertSettlementDetail(touchPage, 'touch');
  } finally {
    await Promise.all([page.close(), touchPage.close()]);
  }
}
