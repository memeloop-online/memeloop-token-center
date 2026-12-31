import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import type { Page } from 'playwright';
import { useBrowserFixture } from './support/fixture-origin.js';
import { revealWindowedTableRow } from './support/windowed-table.js';

const webRoot = fileURLToPath(new URL('..', import.meta.url));
const getFixture = useBrowserFixture('request-diagnostics');
const artifactRoot = join(webRoot, 'e2e-artifacts', 'request-diagnostics');
const stepTimeout = 5_000;
const requestId = '5a3bc0cc-8d47-4cee-9b5e-2581f8d99d13';
const sessionId = '726d4c8a-6641-4cb3-98bf-b21a64e4208f';
const upstreamId = 'e82ea007-9b7f-4be9-bf18-6829426a94e5';
const routeId = 'a75fc2f6-e145-4596-bc94-9736271c6d7e';

async function stage<T>(name: string, action: () => Promise<T>, history: string[], current: { value: string }) {
  current.value = name;
  history.push(name);
  return await new Promise<T>((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`timed out after ${stepTimeout}ms during ${name}`)), stepTimeout);
    void action().then((value) => { clearTimeout(timeout); resolve(value); }, (reason: unknown) => { clearTimeout(timeout); reject(reason); });
  });
}

async function fixtureDiagnostics(page: Page | undefined, phase: string, history: string[], pageErrors: string[], consoleErrors: string[]) {
  const layout = page ? await Promise.race([
    page.evaluate(() => ({
      readyState: document.readyState,
      viewport: { width: document.documentElement.clientWidth, height: document.documentElement.clientHeight, scrollWidth: document.documentElement.scrollWidth },
      fixtureRoots: document.querySelectorAll('[data-fixture-ready="request-diagnostics"]').length,
      recordedDiagnostics: document.querySelectorAll('[data-fixture-request="recorded"] .request-diagnostics').length,
      historicalDiagnostics: document.querySelectorAll('[data-fixture-request="historical-gap"] .request-diagnostics').length,
      requestRows: document.querySelectorAll('tbody tr').length,
      copyButtons: document.querySelectorAll('.request-id-control.compact .copy-control button').length,
      tables: Array.from(document.querySelectorAll<HTMLElement>('.table-scroll'), (element) => ({ clientWidth: element.clientWidth, clientHeight: element.clientHeight, scrollWidth: element.scrollWidth, scrollHeight: element.scrollHeight })),
      diagnostics: Array.from(document.querySelectorAll<HTMLElement>('.request-diagnostics'), (element) => ({ clientWidth: element.clientWidth, clientHeight: element.clientHeight, scrollWidth: element.scrollWidth, scrollHeight: element.scrollHeight })),
    })).catch((reason: unknown) => ({ evaluationError: reason instanceof Error ? reason.message : String(reason) })),
    new Promise<{ evaluationError: string }>((resolve) => setTimeout(() => resolve({ evaluationError: `layout diagnostic exceeded ${stepTimeout}ms` }), stepTimeout)),
  ]) : { page: 'not created' };
  return { phase, history, pageErrors, consoleErrors, layout };
}

test('Request diagnostics remain copyable, session-linked, and contained on narrow light and dark surfaces', { timeout: 60_000 }, async t => {
  const { browser, origin } = getFixture();
  if (!browser) return t.skip('a local Chromium runtime is required for request diagnostics layout assertions');
  const context = await browser.newContext({ hasTouch: true });
  const history: string[] = [];
  const current = { value: 'create browser context' };
  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  let page: Page | undefined;
  try {
    await stage('grant clipboard permissions', () => context.grantPermissions(['clipboard-read', 'clipboard-write'], { origin }), history, current);
    page = await stage('create fixture page', () => context.newPage(), history, current);
    page.setDefaultTimeout(stepTimeout);
    page.setDefaultNavigationTimeout(stepTimeout);
    page.on('pageerror', (error) => { if (pageErrors.length < 10) pageErrors.push(error.message); });
    page.on('console', (message) => { if (message.type() === 'error' && consoleErrors.length < 10) consoleErrors.push(message.text()); });
    await stage('install fixture locale', () => page!.addInitScript(() => localStorage.setItem('mtc-locale', 'en')), history, current);
    // Playwright already owns both 5s deadlines. Avoid racing its visibility
    // check against a second timer that starts before the command is sent.
    current.value = 'navigate fixture';
    history.push(current.value);
    await page.goto(`${origin}/e2e/fixtures/request-diagnostics.html`, { waitUntil: 'domcontentloaded' });
    const fixture = page.locator('[data-fixture-ready="request-diagnostics"]');
    current.value = 'wait fixture root';
    history.push(current.value);
    await fixture.waitFor({ state: 'visible' });
    const recorded = fixture.locator('[data-fixture-request="recorded"]');
    const historicalGap = fixture.locator('[data-fixture-request="historical-gap"]');
    const recordedDiagnostics = recorded.locator('.request-diagnostics');
    const historicalGapDiagnostics = historicalGap.locator('.request-diagnostics');
    await stage('wait recorded diagnostics', () => recordedDiagnostics.waitFor({ state: 'visible', timeout: stepTimeout }), history, current);
    await stage('wait historical diagnostics', () => historicalGapDiagnostics.waitFor({ state: 'visible', timeout: stepTimeout }), history, current);

    const table = fixture.locator('.request-table');
    const recordedRow = table.locator(`tr[data-request-id="${requestId}"]`);
    const gapRow = table.locator('tr[data-request-id="3d9f7abc-b767-4668-a8d1-baa042ea1df2"]');
    assert.equal(await stage('count recorded request row', () => recordedRow.count(), history, current), 1);
    const tableId = recordedRow.locator('.request-id-control.compact code');
    assert.equal(await stage('read table request ID title', () => tableId.getAttribute('title'), history, current), requestId);
    assert.equal(await stage('read table request ID', () => tableId.textContent(), history, current), requestId);
    assert.match(await stage('read recorded cache split', () => recordedRow.locator('.request-token-cell .request-value-info').getAttribute('aria-label'), history, current) ?? '', /Cache read 40.*Cache write 20/);
    assert.match(await recordedRow.locator('.request-status-cause').textContent() ?? '', /The upstream connection was reset/);
    const recordedText = await stage('read recorded diagnostics', () => recorded.textContent(), history, current) ?? '';
    assert.match(recordedText, /The upstream connection was reset/, 'the recorded terminal cause takes precedence over a legacy error code');
    assert.match(recordedText, /Production Codex/);
    assert.match(recordedText, /Research key/);
    assert.doesNotMatch(recordedText, new RegExp(`${upstreamId}|${routeId}|${requestId}|${sessionId}`), 'technical identifiers are supplemental, not permanent detail rows');
    for (const [surface, cause, terminalCode] of [
      [recordedDiagnostics, 'The upstream connection was reset', 'upstream_transport_connection_reset'],
      [historicalGapDiagnostics, 'Reading the upstream response timed out', 'upstream_read_timeout'],
    ] as const) {
      const technical = surface.locator('.request-supplier-detail');
      await technical.waitFor({ state: 'visible' });
      const technicalText = await technical.innerText();
      assert.match(technicalText, /Technical details/);
      assert.match(technicalText, /Recorded status: 429/);
      assert.ok(technicalText.includes(`Terminal cause code: ${terminalCode}`));
      assert.doesNotMatch(technicalText, /http_429/, 'the redundant HTTP wrapper is omitted even from technical details');
      const detailText = await surface.innerText();
      assert.equal(detailText.split(cause).length - 1, 1, 'the main detail shows its recorded cause once');
      assert.equal((await surface.textContent() ?? '').split(cause).length - 1, 1, 'duplicate cause DOM must be removed, not hidden by CSS');
      const statusBadge = surface.locator('.request-outcome > small');
      assert.equal(await statusBadge.count(), 1, 'the detail has exactly one recorded status badge');
      assert.equal(await statusBadge.innerText(), '429');
      assert.equal(await statusBadge.textContent(), '429');
      const summaryWithoutStatusBadge = await surface.evaluate(element => {
        const detail = element.cloneNode(true) as HTMLElement;
        detail.querySelector('.request-supplier-detail')?.remove();
        detail.querySelector('.request-outcome > small')?.remove();
        return detail.textContent ?? '';
      });
      assert.doesNotMatch(summaryWithoutStatusBadge, /429/, 'outside technical details, the status number appears only in its badge');
      assert.ok(!summaryWithoutStatusBadge.includes(terminalCode), 'raw terminal codes stay in technical details');
      assert.doesNotMatch(detailText, /[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/i);
      assert.equal(await surface.getByText('Error', { exact: true }).count(), 0);
      await surface.locator('.request-outcome').focus();
      const causeTooltip = page.getByRole('tooltip').filter({ hasText: cause });
      await causeTooltip.waitFor();
      assert.equal(await causeTooltip.locator('.request-status-tooltip-reason').innerText(), `Recorded cause: ${cause}`);
      const technicalGroup = causeTooltip.getByRole('group', { name: 'Technical details', exact: true });
      assert.deepEqual(await technicalGroup.locator('dt').allTextContents(), ['Recorded status', 'Terminal cause code']);
      assert.deepEqual(await technicalGroup.locator('dd').allTextContents(), ['429', terminalCode]);
      const tooltipText = await causeTooltip.innerText();
      assert.doesNotMatch(tooltipText, /http_429|Authorization:|Bearer\s|(?:api[_ -]?key|secret|password)\s*[:=]|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/i);
      await page.keyboard.press('Escape');
    }
    await recordedDiagnostics.getByRole('button', { name: 'Production Codex · Details', exact: true }).click();
    const metadata = page.locator('.request-metadata-surface');
    await metadata.waitFor({ state: 'visible' });
    assert.match(await metadata.innerText(), new RegExp(upstreamId));
    await metadata.getByRole('button', { name: 'Copy Final upstream ID', exact: true }).click();
    await metadata.getByRole('button', { name: 'Copied', exact: true }).waitFor({ timeout: stepTimeout });
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), upstreamId, 'supplemental upstream ID remains copyable');
    await page.keyboard.press('Escape');
    await recordedDiagnostics.getByRole('button', { name: 'Session details · Details', exact: true }).click();
    await metadata.getByText(sessionId, { exact: true }).waitFor();
    await metadata.getByText('shared-client-fixture', { exact: true }).waitFor();
    await metadata.getByRole('button', { name: 'Copy Client thread ID', exact: true }).click();
    await metadata.getByRole('button', { name: 'Copied', exact: true }).waitFor({ timeout: stepTimeout });
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), 'codex-thread-fixture');
    await page.keyboard.press('Escape');
    const modelMetadata = recordedDiagnostics.getByRole('button', { name: /fixture-long-model-name.*Details/ });
    await modelMetadata.focus();
    await page.keyboard.press('Enter');
    await metadata.waitFor({ state: 'visible' });
    assert.match(await metadata.innerText(), new RegExp(routeId));
    assert.match(await metadata.innerText(), /Protocol\s*openai/);
    await page.keyboard.press('Escape');
    const historicalGapText = await stage('read historical diagnostics', () => historicalGap.textContent(), history, current) ?? '';
    assert.doesNotMatch(historicalGapText, /Completed at/, 'completion is supplemental timing information, not another permanent row');
    assert.match(historicalGapText, /Reading the upstream response timed out/, 'a terminal-only failure presents its recorded cause without any error code');
    assert.match(historicalGapText, /Final upstreamNot recorded/);
    assert.doesNotMatch(historicalGapText, /Final upstream ID|Final relay model ID/, 'missing technical values do not occupy empty rows');
    assert.doesNotMatch(historicalGapText, /Cache read|Cache write/, 'missing historical cache fields must remain absent rather than becoming zero-valued rows');
    assert.match(await historicalGapDiagnostics.locator('.request-token-total').getAttribute('aria-label') ?? '', /Input tokens: 160.*Output tokens: 32/, 'known input/output remain available when historical cache telemetry is missing');
    assert.match(await historicalGapDiagnostics.locator('.request-token-primary').innerText(), /Uncached input\s*—[\s\S]*Output\s*—/);
    assert.equal(await recordedDiagnostics.locator('.request-token-total > span').evaluate(element => getComputedStyle(element).textDecorationLine), 'line-through', 'detail reuses the de-emphasized total');
    assert.equal(await recordedDiagnostics.locator('.request-token-primary b').first().evaluate(element => getComputedStyle(element).textDecorationLine), 'none', 'detail non-cached counts retain normal emphasis');
    assert.equal(await recordedDiagnostics.locator('.request-detail-primary').getByRole('button', { name: 'Research key · Details', exact: true }).count(), 1, 'credential and usage share the same primary comparison group');
    assert.equal(await recordedDiagnostics.locator('.request-detail-primary .request-token-cell').count(), 1);
    await historicalGapDiagnostics.locator('.request-detail-timing').focus();
    await page.getByRole('tooltip').filter({ hasText: /Received at:.*Completed at: Not recorded.*Duration: Not recorded/ }).waitFor();
    // Focusing the diagnostics below the list can evict its first rows.
    await table.evaluate(element => element.scrollIntoView({ block: 'start' }));
    await recordedRow.waitFor();
    assert.equal(await recordedRow.locator('.request-credential-cell').innerText(), 'Research key');
    assert.equal(await recordedRow.locator('.request-credential-cell').evaluate(cell => cell.nextElementSibling?.classList.contains('request-model-cell')), true, 'the credential alias is adjacent to the model');
    assert.equal(await page.locator('.request-technical-cell, .request-technical-heading, .request-technical-info').count(), 0, 'technical data has no blank column or isolated information icon');
    await recordedRow.locator('.request-routing-info').focus();
    assert.ok(await recordedRow.locator('.request-routing-info').evaluate(trigger =>
      document.activeElement === trigger && trigger.getBoundingClientRect().top >= trigger.closest('table')!.tHead!.getBoundingClientRect().bottom - 1),
    'the focused routing details stay below the request header');
    const routingTooltip = page.getByRole('tooltip').filter({ hasText: 'Service account:' });
    await routingTooltip.waitFor();
    assert.doesNotMatch(await routingTooltip.innerText(), new RegExp(`${upstreamId}|${routeId}|Final upstream ID|Final relay model ID`), 'routine tooltips do not expose internal identifiers');
    assert.match(await routingTooltip.innerText(), /Protocol: OpenAI/);
    assert.ok((await routingTooltip.innerText()).includes('Production Codex · csil.ai.automation@example.test'), 'the tooltip retains the complete account even when its row label truncates');
    assert.match(await recordedRow.locator('.request-token-primary').innerText(), /Uncached input\s*100[\s\S]*Output\s*32/);
    assert.equal(await recordedRow.locator('.request-token-total > span').evaluate(element => getComputedStyle(element).textDecorationLine), 'line-through');
    assert.equal(await recordedRow.locator('.request-token-primary b').first().evaluate(element => getComputedStyle(element).textDecorationLine), 'none');
    assert.match(await recordedRow.locator('.request-tps-cell').innerText(), /Average TPS\s+—/, 'failed delivery is not compared with successful generation in the list');
    assert.match(await recordedDiagnostics.locator('[data-rate="average"]').innerText(), /Average TPS\s+—/, 'failed delivery has no average throughput in details');
    assert.match(await recordedDiagnostics.locator('[data-rate="generation"]').innerText(), /Generation TPS\s+—/, 'failed delivery has no generation throughput in details');
    assert.match(await recordedRow.locator('[data-rate="generation"]').innerText(), /Generation TPS\s+—/, 'missing generation timing does not borrow the average');
    await revealWindowedTableRow(table, gapRow);
    assert.match(await gapRow.locator('.request-tps-cell').innerText(), /Average TPS\s+—/, 'missing duration never becomes zero TPS');
    assert.match(await gapRow.locator('.request-token-primary').innerText(), /Uncached input\s*—[\s\S]*Output\s*—/);
    assert.match(await gapRow.locator('.request-token-cell .request-value-info').getAttribute('aria-label') ?? '', /Input tokens: 160.*Output tokens: 32/);
    assert.equal((await stage('read historical table currency', () => gapRow.locator('.request-cost-cell').textContent(), history, current))?.trim(), '—', 'an explicit historical null currency must not inherit the current credential currency');
    const runningRow = table.locator('tr[data-request-id="running-request"]');
    await revealWindowedTableRow(table, runningRow);
    assert.match(await runningRow.locator('.request-token-cell').innerText(), /Running/);
    assert.match(await runningRow.locator('.request-token-cell').innerText(), /Usage pending settlement/);
    await runningRow.locator('.request-token-pending').focus();
    await page.getByRole('tooltip').filter({ hasText: 'usage and cost have not been settled' }).waitFor();
    assert.doesNotMatch(await runningRow.locator('.request-token-cell').innerText(), /0/, 'unsettled zero-valued counters are not presented as measured usage');
    assert.equal(await runningRow.locator('.request-cost-cell').innerText(), '—');
    assert.match(await runningRow.locator('.request-tps-cell').innerText(), /Average TPS\s+—/);
    const timedRow = table.locator('tr[data-request-id="timed-request"]');
    await revealWindowedTableRow(table, timedRow);
    assert.equal(await timedRow.locator('.request-outcome').getAttribute('data-outcome'), 'completed');
    await timedRow.locator('.request-outcome').focus();
    await page.getByRole('tooltip').filter({ hasText: 'The server recorded a normal finish' }).waitFor();
    assert.match(await timedRow.locator('.request-tps-cell').innerText(), /Generation TPS\s+32/);
    assert.match(await timedRow.locator('.request-tps-cell').innerText(), /Average TPS\s+25\.93/, 'average includes the first-output wait and remains alongside generation throughput');
    assert.match(await historicalGapDiagnostics.locator('[data-rate="average"]').innerText(), /Average TPS\s+—/);
    assert.match(await historicalGapDiagnostics.locator('[data-rate="generation"]').innerText(), /Generation TPS\s+—/);
    await timedRow.locator('[data-rate="generation"]').focus();
    await page.getByRole('tooltip').filter({ hasText: 'Waiting for the upstream to start' }).waitFor();
    assert.match(await page.getByRole('tooltip').filter({ hasText: 'Waiting for the upstream to start' }).innerText(), /234/);
    await table.evaluate(element => element.scrollIntoView({ block: 'start' }));
    await recordedRow.waitFor();

    assert.equal(await stage('check Clipboard API', () => page!.evaluate(() => typeof navigator.clipboard?.writeText), history, current), 'function', 'the fixture must exercise the browser Clipboard API');
    await stage('click request copy control', () => recordedRow.locator('.request-id-control.compact .copy-control button').click({ timeout: stepTimeout }), history, current);
    await stage('wait copied copy control', () => recordedRow.getByRole('button', { name: 'Copied', exact: true }).waitFor({ timeout: stepTimeout }), history, current);
    const copiedRequestId = await stage('read browser clipboard', () => page!.evaluate(async () => new Promise<string>((resolve, reject) => {
      const timeout = window.setTimeout(() => reject(new Error('clipboard read did not settle')), 5_000);
      void navigator.clipboard.readText().then((value) => { window.clearTimeout(timeout); resolve(value); }, (reason) => { window.clearTimeout(timeout); reject(reason); });
    })), history, current);
    assert.equal(copiedRequestId, requestId);

    await stage('click request session link', () => recordedRow.locator('button[data-open-session]').click({ timeout: stepTimeout }), history, current);
    assert.equal(await stage('read opened session', () => page!.locator('[data-fixture-session-opened]').textContent(), history, current), sessionId);

    for (const theme of ['dark', 'light'] as const) {
      await stage(`set ${theme} theme`, () => page!.evaluate((value) => { document.documentElement.dataset.theme = value; }, theme), history, current);
      for (const width of [320, 390, 768, 1440, 1920]) {
        await stage(`${theme} ${width}px set viewport`, () => page!.setViewportSize({ width, height: 900 }), history, current);
        await stage(`${theme} ${width}px wait paint`, () => page!.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => resolve()))), history, current);
        const layout = await stage(`${theme} ${width}px read layout`, () => page!.evaluate(() => {
          const tableScroller = document.querySelector<HTMLElement>('.table-scroll')!;
          const compactId = document.querySelector<HTMLElement>('.request-id-control.compact code')!;
          const metrics = [...document.querySelectorAll<HTMLElement>('.request-traffic-metrics .metric')].map(card => {
            const label = getComputedStyle(card.querySelector('.metric-label')!);
            const number = card.querySelector<HTMLElement>('.metric-exact')!;
            const value = getComputedStyle(number);
            return {
              text: number.textContent, title: number.title, fits: card.scrollWidth <= card.clientWidth,
              labelSize: parseFloat(label.fontSize), labelHeight: parseFloat(label.lineHeight),
              size: parseFloat(value.fontSize), height: parseFloat(value.lineHeight), numeric: value.fontVariantNumeric,
            };
          });
          const diagnostics = [...document.querySelectorAll<HTMLElement>('.request-diagnostics')].map((element) => ({
            clientWidth: element.clientWidth,
            scrollWidth: element.scrollWidth,
          }));
          return {
            documentClientWidth: document.documentElement.clientWidth,
            documentScrollWidth: document.documentElement.scrollWidth,
            tableClientWidth: tableScroller.clientWidth,
            tableScrollWidth: tableScroller.scrollWidth,
            summaryColumns: getComputedStyle(document.querySelector('.request-traffic-metrics')!).gridTemplateColumns.split(' ').length,
            metrics,
            compactIdClientWidth: compactId.clientWidth,
            compactIdScrollWidth: compactId.scrollWidth,
            diagnostics,
          };
        }), history, current);
        assert.ok(layout.documentScrollWidth <= layout.documentClientWidth, `${theme} ${width}px fixture must not create page overflow`);
        assert.equal(layout.metrics.length, 6);
        assert.equal(layout.metrics[0].title.replace(/\D/g, ''), '1250000000000');
        assert.ok(layout.metrics[0].text && layout.metrics[0].text !== layout.metrics[0].title);
        for (const metric of layout.metrics) {
          assert.ok(metric.fits && metric.labelSize >= 12 && metric.labelHeight >= metric.labelSize * 1.3, `${theme} ${width}px readable metric card`);
          assert.ok(metric.size >= 24 && metric.height >= metric.size * 1.1, `${theme} ${width}px readable primary number`);
          assert.match(metric.numeric, /tabular-nums/);
          assert.match(metric.numeric, /lining-nums/);
        }
        const accountDisplay = await recordedRow.locator('.request-upstream-name').evaluate(element => {
          const style = getComputedStyle(element);
          return { text: element.textContent, height: element.getBoundingClientRect().height, lineHeight: parseFloat(style.lineHeight), clientWidth: element.clientWidth, scrollWidth: element.scrollWidth, whiteSpace: style.whiteSpace, ellipsis: style.textOverflow, overflow: style.overflow };
        });
        assert.equal(accountDisplay.text, 'Production Codex · csil.ai.automation@example.test');
        assert.equal(accountDisplay.whiteSpace, 'nowrap');
        assert.equal(accountDisplay.ellipsis, 'ellipsis');
        assert.equal(accountDisplay.overflow, 'hidden');
        assert.equal(await recordedRow.locator('.request-upstream-name').evaluate(element => getComputedStyle(element).minInlineSize), '100%', 'the subtitle fills its cell without contributing a fixed intrinsic column width');
        assert.ok(accountDisplay.height <= accountDisplay.lineHeight + 1, `${theme} ${width}px account never wraps an orphan letter`);
        // Wider stacked cards can show the complete account; only a constrained
        // viewport must actually clip it. Never force truncation when it fits.
        if (width === 320) assert.ok(accountDisplay.scrollWidth > accountDisplay.clientWidth, `${theme} ${width}px long fixture account uses real truncation, not a shortened value`);
        assert.equal(await recordedRow.locator('.request-model-cell code').textContent(), 'fixture-long-model-name-for-request-observability');
        assert.equal(await recordedRow.locator('.request-credential-cell strong').textContent(), 'Research key');
        if (width < 600) assert.equal(layout.summaryColumns, 2, `${theme} ${width}px summary keeps six metrics in three rows`);
        assert.ok(layout.tableScrollWidth >= layout.tableClientWidth, `${theme} ${width}px table remains in its own scroll container`);
        assert.ok(layout.compactIdScrollWidth >= layout.compactIdClientWidth, `${theme} ${width}px request ID remains safely clipped in its cell`);
        assert.equal(layout.diagnostics.length, 2, `${theme} ${width}px fixture must retain both recorded and historical diagnostic surfaces`);
        for (const surface of [recordedRow, recordedDiagnostics]) {
          const alignment = await surface.locator('.request-token-cell').evaluate(element => ({ total: element.querySelector('.request-token-total > span')!.getBoundingClientRect().left, input: element.querySelector('.request-token-primary b')!.getBoundingClientRect().left, output: element.querySelectorAll('.request-token-primary b')[1].getBoundingClientRect().left }));
          assert.ok(Math.abs(alignment.total - alignment.input) < 1 && Math.abs(alignment.input - alignment.output) < 1, `${theme} ${width}px total/input/output values share one left edge`);
          assert.equal(await surface.locator('.request-output-rate').count(), 2, `${theme} ${width}px both throughput measures remain available`);
        }
        for (const diagnostics of layout.diagnostics) assert.ok(diagnostics.scrollWidth <= diagnostics.clientWidth, `${theme} ${width}px each detail diagnostics surface must remain contained`);
        if (width < 600) {
          await table.evaluate((element) => element.scrollIntoView({ block: 'start' }));
          const priority = await recordedRow.evaluate((row) => {
            const boxes = {} as Record<'model' | 'credential' | 'tokens' | 'cost' | 'status' | 'time', { top: number; bottom: number; left: number; right: number; text: string }>;
            // Keep this browser closure self-contained: a named nested function
            // can acquire a tsx __name helper that does not exist in the page.
            for (const [name, selector] of [['model', '.request-model-cell'], ['credential', '.request-credential-cell'], ['tokens', '.request-token-cell'], ['cost', '.request-cost-cell'], ['status', '.request-status-cell'], ['time', '.request-time-cell']] as const) {
              const element = row.querySelector<HTMLElement>(selector)!;
              const bounds = element.getBoundingClientRect();
              boxes[name] = { top: bounds.top, bottom: bounds.bottom, left: bounds.left, right: bounds.right, text: element.innerText };
            }
            return { width: innerWidth, height: innerHeight, ...boxes };
          });
          assert.ok(priority.model.top < priority.credential.top && priority.credential.top < priority.tokens.top, 'mobile rows lead with model and credential, followed by accounting facts');
          assert.ok(priority.time.top > priority.status.top, 'receipt metadata stays secondary to the outcome');
          for (const key of ['model', 'credential', 'tokens', 'cost', 'status'] as const) {
            const value = priority[key];
            assert.ok(value.text.trim() && value.left >= 0 && value.right <= priority.width && value.top >= 0 && value.bottom <= priority.height, `${theme} ${width}px ${key} must be readable together without horizontal scrolling or hover`);
          }
          assert.equal(layout.tableScrollWidth, layout.tableClientWidth, 'mobile request cards do not require horizontal panning');
          await recordedRow.locator('.request-routing-info').tap();
          await page.getByRole('tooltip').filter({ hasText: 'Service account:' }).waitFor();
          await recordedRow.locator('.request-credential-cell [tabindex="0"]').focus();
          assert.equal(await recordedRow.locator('.request-credential-cell [tabindex="0"]').evaluate((element) => document.activeElement === element), true, 'credential identity remains keyboard reachable');
        } else {
          assert.equal(await page.locator('.request-table').evaluate((element) => getComputedStyle(element).display), 'table', 'wider viewports retain the existing desktop table');
        }
        if (width === 390) {
          await mkdir(artifactRoot, { recursive: true });
          await page.screenshot({ path: join(artifactRoot, `request-diagnostics-${theme}-390.png`), fullPage: true });
        }
      }
    }
    await page.goto(`${origin}/e2e/fixtures/request-diagnostics.html?usage-basis=contract_ceiling`);
    const ceiling = page.locator('[data-fixture-request="recorded"] .request-diagnostics');
    await ceiling.waitFor();
    assert.match(await ceiling.innerText(), /Settlement ceiling/);
    assert.match(await ceiling.locator('.request-token-primary').innerText(), /Uncached input\s*—[\s\S]*Output\s*—/);
    assert.match(await ceiling.locator('[data-rate="average"]').innerText(), /Average TPS\s+—/);
    assert.match(await ceiling.locator('[data-rate="generation"]').innerText(), /Generation TPS\s+—/);
    assert.doesNotMatch(await ceiling.innerText(), /8,?560\.91/);
    const ceilingCost = ceiling.locator('.request-detail-primary > div').last().locator('span[tabindex="0"]');
    assert.equal(await ceilingCost.innerText(), '$<0.01');
    await ceilingCost.focus();
    const ceilingCostTip = page.getByRole('tooltip').filter({ hasText: 'conservative contract ceiling' });
    await ceilingCostTip.waitFor();
    assert.match(await ceilingCostTip.innerText(), /0\.001234/);
    assert.doesNotMatch(await ceilingCostTip.innerText(), /cost is 0/);

    await page.goto(`${origin}/e2e/fixtures/request-diagnostics.html?usage-basis=not_observed`);
    const failedUnobservedRow = recordedRow;
    const failedUnobservedDiagnostics = page.locator('[data-fixture-request="recorded"] .request-diagnostics');
    await failedUnobservedDiagnostics.waitFor();
    assert.equal(await failedUnobservedRow.locator('.request-cost-cell').innerText(), '$35.00');
    const failedUnobservedCost = failedUnobservedDiagnostics.locator('.request-detail-primary > div').last();
    assert.equal(await failedUnobservedCost.locator('b').innerText(), 'Cost');
    assert.equal(await failedUnobservedCost.locator('span[tabindex="0"]').innerText(), '$35.00');
    const failedUnobservedCostValue = failedUnobservedRow.locator('.request-cost-cell .request-value-info');
    await failedUnobservedCostValue.focus();
    const failedUnobservedCostTooltip = page.getByRole('tooltip').filter({ hasText: 'Locally settled amount' });
    await failedUnobservedCostTooltip.waitFor();
    assert.match(await failedUnobservedCostTooltip.innerText(), /35/);
    assert.doesNotMatch(await failedUnobservedCostTooltip.innerText(), /cost is 0/);
  } catch (reason) {
    const diagnostics = await fixtureDiagnostics(page, current.value, history, pageErrors, consoleErrors);
    process.stderr.write(`request-diagnostics browser contract failed: ${JSON.stringify(diagnostics)}\n`);
    if (page) {
      await mkdir(artifactRoot, { recursive: true });
      await page.screenshot({ path: join(artifactRoot, 'request-diagnostics-failure.png'), fullPage: true, timeout: stepTimeout }).catch((screenshotReason: unknown) => {
        process.stderr.write(`request-diagnostics failure screenshot unavailable: ${screenshotReason instanceof Error ? screenshotReason.message : String(screenshotReason)}\n`);
      });
    }
    throw reason;
  } finally {
    await context.close();
  }
});
