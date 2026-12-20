import assert from 'node:assert/strict';
import type { Browser } from 'playwright';

declare global { interface Window { timeFixture: { epoch: number; reads: () => number; chartLabels: () => string[] | undefined; chartTooltip: () => string | undefined; todayQuery: () => string | undefined } } }
export async function checkAnalyticsTimezone(browser: Browser, origin: string, timezoneId: string) {
   const page=await browser.newPage({timezoneId,locale:'zh-CN'});
   try {
   await page.addInitScript(()=>localStorage.setItem('mtc-locale','zh-CN'));
   await page.goto(`${origin}/e2e/fixtures/analytics-timezone.html`);
   await page.waitForFunction(()=>Boolean(window.timeFixture?.chartLabels()?.length));
   const hour=timezoneId==='Asia/Shanghai'?'23:00':'15:00';
   const nextHour=timezoneId==='Asia/Shanghai'?'00:00':'16:00';
   const labels=(await page.evaluate(()=>window.timeFixture.chartLabels()))!;
   assert.match(labels[0],new RegExp(hour));
   assert.match(labels[1],new RegExp(nextHour));
   if(timezoneId==='Asia/Shanghai'){
    assert.match(labels[0],/9月16日/,'497103 begins at Beijing 23:00 on September 16');
    assert.match(labels[1],/9月17日/,'497104 begins at Beijing 00:00 on September 17');
   }
   const tooltip=await page.evaluate(()=>window.timeFixture.chartTooltip());
   assert.match(tooltip??'',new RegExp(`${hour}.*${nextHour}`), 'the chart tooltip exposes the localized half-open bucket interval');
   // Use stable metric position: translation changes must not hide time semantics.
   const first=page.locator('.usage-metrics [role="slider"]').first();await first.focus();
   assert.match(await first.getAttribute('aria-valuetext')??'',new RegExp(hour));
   assert.match(await first.getAttribute('aria-valuetext')??'',new RegExp(timezoneId));
   // The precise output_rate section only starts once the overview is
   // usable, so the chart can appear while that second read is still in
   // flight. Wait for both overview sections by count before capturing the
   // baseline; otherwise the read assertions below race output_rate.
   await page.waitForFunction(()=>window.timeFixture.reads()>=2);
   const reads=await page.evaluate(()=>window.timeFixture.reads());
   const card=page.locator('.usage-chart-card').first();
   const chartTab=card.getByRole('tab',{name:'图表',exact:true});
   const dataTab=card.getByRole('tab',{name:'数据',exact:true});
   await chartTab.focus();await chartTab.press('ArrowRight');await page.keyboard.press('Enter');
   assert.equal(await dataTab.getAttribute('aria-selected'),'true');
   assert.equal(await card.locator('.usage-echart').isVisible(),false);
   assert.match(await page.locator('.usage-chart-table tbody tr td').first().innerText(),new RegExp(hour));
   await chartTab.click();
   assert.equal(await card.locator('.usage-echart').isVisible(),true);
   assert.equal(await page.evaluate(()=>window.timeFixture.reads()),reads,'switching views is presentation only');
   assert.equal(await card.locator('details, summary').count(),0);
   await page.locator('#usage-tab-heatmap').click();
   const heatmap=page.locator('.usage-heatmap-panel');
   await heatmap.getByRole('tab',{name:'数据',exact:true}).click();
   // The heatmap is its own on-demand section: the first visit reads it
   // exactly once. The data table only renders after that read settles.
   await heatmap.locator('.usage-heatmap-table tbody button').first().waitFor();
   assert.equal(await page.evaluate(()=>window.timeFixture.reads()),reads+1,'the first heatmap view reads its section exactly once');
   await heatmap.locator('.usage-heatmap-table tbody button').first().click();
   assert.match(await heatmap.locator('.usage-heatmap-selection').innerText(),/已选择/);
   assert.equal(await page.evaluate(()=>window.timeFixture.reads()),reads+1,'heatmap view and row selection are presentation only');
   await page.locator('#usage-tab-overview').click();
   await page.locator('.usage-metrics').waitFor();
   assert.equal(await page.evaluate(()=>window.timeFixture.reads()),reads+1,'returning to the overview reuses the cached sections');
   const range=await page.evaluate(()=>{const params=new URLSearchParams(window.timeFixture.todayQuery());const start=Number(params.get('from_created_at'));const local=new Date(start);return {hour:local.getHours(),minute:local.getMinutes(),epoch:window.timeFixture.epoch};});
   assert.equal(range.hour,0);assert.equal(range.minute,0);assert.equal(range.epoch,497103*3600000);
   } finally {
     await page.close();
   }
}
