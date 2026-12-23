import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { mkdir } from 'node:fs/promises';
import test from 'node:test';
import { revealWindowedTableRow } from './support/windowed-table.js';
import { chromium, type Locator } from 'playwright';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

declare global { interface Window {
  routeListWrites: number;
  dailyModelReads: Array<{ tenant: string | null; from: number; to: number; bearer: boolean; credentials?: RequestCredentials }>;
  releaseDailyModelCounts: () => void;
  dailyModelForbidden: boolean;
  tableScale: { count: number; kind: string; startedAt: number; pageReads: number; longTasks: number; longTaskMs: number; longestTaskMs: number };
} }

test('route list exposes group-only candidate scope and readable models without changing routing', { timeout: 45_000 }, async () => {
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer!.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  const artifacts = fileURLToPath(new URL('../e2e-artifacts/route-list-scope/', import.meta.url));
  await mkdir(artifacts, { recursive: true });
  try {
    const page = await browser.newPage({ hasTouch: true });
    await page.context().grantPermissions(['clipboard-read', 'clipboard-write']); const errors: string[] = [];
    page.on('pageerror', error => errors.push(error.message));
    const describedTooltip = async (trigger: Locator, expectedText: string | RegExp) => {
      const element = await trigger.elementHandle();
      assert.ok(element);
      const idHandle = await page.waitForFunction(currentTrigger => {
        const ids = (currentTrigger.getAttribute('aria-describedby') ?? '').split(/\s+/).filter(Boolean);
        return ids.length ? ids : null;
      }, element);
      const ids = await idHandle.jsonValue() as string[];
      const tooltip = page.locator(ids.map(id => `[id=${JSON.stringify(id)}]`).join(', ')).and(page.getByRole('tooltip', { includeHidden: true }));
      assert.equal(await tooltip.count(), 1, 'trigger accessible description must resolve to a single tooltip surface');
      await tooltip.waitFor({ state: 'visible' });
      const tooltipId = await tooltip.getAttribute('id');
      assert.ok(tooltipId, 'visible tooltip must expose an id for its accessible description');
      const describedBy = (await trigger.getAttribute('aria-describedby') ?? '').split(/\s+/).filter(Boolean);
      assert.ok(describedBy.includes(tooltipId), 'visible tooltip must be referenced by its trigger accessible description');
      const text = await tooltip.innerText();
      if (typeof expectedText === 'string') assert.ok(text.includes(expectedText));
      else assert.match(text, expectedText);
      return tooltip;
    };
    for (const locale of ['zh-CN', 'en']) {
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-list-scope.html`);
      const table = page.locator('.model-route-list');
      const rows = table.locator('tbody tr');
      const group = rows.filter({ hasText: 'Kimi group-only' });
      await group.getByText('Kimi 模型组', { exact: true }).waitFor();
      const range = group.getByRole('button', { name: locale === 'en' ? '2 candidate accounts' : '2 个候选账号', exact: true });
      const mixed = rows.filter({ hasText: 'Kimi mixed' });
      await revealWindowedTableRow(table, mixed);
      assert.equal(await mixed.getByRole('button', { name: locale === 'en' ? '1 candidate accounts' : '1 个候选账号', exact: true }).count(), 1);
      const empty = rows.filter({ hasText: 'Kimi empty' });
      await revealWindowedTableRow(table, empty);
      assert.equal(await empty.getByText(locale === 'en' ? '0 candidate accounts' : '0 个候选账号', { exact: true }).count(), 1);
      const unknown = rows.filter({ hasText: 'Kimi unknown' });
      await revealWindowedTableRow(table, unknown);
      assert.equal(await unknown.getByText(locale === 'en' ? 'Account range unknown' : '账号范围未知', { exact: true }).count(), 1);
      const direct = rows.filter({ hasText: 'Kimi direct' });
      await revealWindowedTableRow(table, direct);
      assert.match(await direct.locator('.route-list-source-name').innerText(), /Kimi personal account/);
      const kimiDuplicate = rows.filter({ hasText: 'terra-model-7770' });
      const otherDuplicate = rows.filter({ hasText: 'terra-model-other' });
      await revealWindowedTableRow(table, kimiDuplicate);
      assert.match(await kimiDuplicate.locator('.route-list-source-name').innerText(), /Shared subscription · Kimi Coding · kimi.example.invalid/);
      await revealWindowedTableRow(table, otherDuplicate);
      assert.match(await otherDuplicate.locator('.route-list-source-name').innerText(), /Shared subscription · Other provider · provider.example.invalid/);
      await revealWindowedTableRow(table, kimiDuplicate);
      assert.equal(await kimiDuplicate.locator('.route-model-name').first().innerText(), 'terra-model-7770', 'the exact client model name remains usable');
      const missingSource = rows.filter({ hasText: 'Missing source' });
      await revealWindowedTableRow(table, missingSource);
      assert.equal(await missingSource.locator('.route-list-source-name').innerText(), locale === 'en' ? 'Unknown account' : '未知账号');
      assert.doesNotMatch(await missingSource.locator('.route-list-source-name').innerText(), /333333/);
      await revealWindowedTableRow(table, kimiDuplicate);
      const diagnostics = kimiDuplicate.locator('.route-source-diagnostics');
      await diagnostics.locator('summary').click();
      const accountId = '11111111-1111-4111-8111-111111111111';
      await diagnostics.getByRole('button', { name: new RegExp(locale === 'en' ? 'Copy ID: Shared subscription' : '复制 ID: Shared subscription') }).click();
      assert.equal(await page.evaluate(() => navigator.clipboard.readText()), accountId);
      await diagnostics.locator('summary').click();
      await revealWindowedTableRow(table, rows.filter({ hasText: 'Kimi mixed' }));
      const mixedRange = rows.filter({ hasText: 'Kimi mixed' }).getByRole('button', { name: locale === 'en' ? '1 candidate accounts' : '1 个候选账号', exact: true });
      await mixedRange.click();
      const mixedTip = await describedTooltip(mixedRange, /团队排除组/);
      assert.match(await mixedTip.innerText(), /团队排除组/);
      assert.doesNotMatch(await mixedTip.innerText(), /Kimi team account/, 'the list must not re-expand excluded members beyond the server candidate set');
      await page.keyboard.press('Escape');
      await mixedTip.waitFor({ state: 'hidden' });
      for (const [width, theme] of [[390, 'light'], [1440, 'dark']] as const) {
        await revealWindowedTableRow(table, group);
        await page.setViewportSize({ width, height: 900 }); await page.evaluate(theme => { document.documentElement.dataset.theme = theme; }, theme);
        const anchor = page.locator('[data-tooltip-keyboard-anchor]');
        await anchor.click();
        assert.equal(await anchor.evaluate(element => element === document.activeElement), true);
        await page.mouse.move(-10, -10);
        await mixedTip.waitFor({ state: 'hidden' });
        for (let index = 0; index < 64 && !await range.evaluate(element => element === document.activeElement); index++) await page.keyboard.press('Tab');
        await mixedTip.waitFor({ state: 'hidden' });
        assert.equal(await range.evaluate(el => el === document.activeElement), true);
        const tip = await describedTooltip(range, /Kimi personal account/);
        assert.match(await tip.innerText(), /Kimi personal account/); assert.match(await tip.innerText(), /Kimi team account/);
        assert.doesNotMatch(await tip.innerText(), /\(personal\)|\(team\)|\(kimi-group\)/, 'ordinary source tooltips show names; IDs belong to the diagnostics');
        await page.keyboard.press('Escape'); await tip.waitFor({ state: 'hidden' });
        await page.keyboard.press('Tab');
        assert.equal(await range.evaluate(element => element === document.activeElement), false);
        await range.tap(); await describedTooltip(range, /Kimi personal account/);
        const bounds = await tip.boundingBox(); assert.ok(bounds && bounds.x >= -1 && bounds.x + bounds.width <= width + 1);
        const model = group.locator('.route-model-name').first();
        const style = await model.evaluate(el => { const cs = getComputedStyle(el); const probe = document.createElement('span'); probe.style.color = 'var(--colorNeutralForeground1)'; el.append(probe); const expected = getComputedStyle(probe).color; probe.remove(); return { color: cs.color, expected, weight: Number(cs.fontWeight), text: el.textContent }; });
        assert.equal(style.color, style.expected); assert.ok(style.weight >= 600); assert.equal(style.text, 'Kimi group-only');
        assert.equal(await group.locator('.route-model-name').last().textContent(), 'kimi-k2.5');
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
        await page.screenshot({ path: `${artifacts}/route-list-${locale}-${width}-${theme}.png`, fullPage: true });
        await page.keyboard.press('Escape');
        await tip.waitFor({ state: 'hidden' });
      }
      assert.equal(await page.evaluate(() => window.routeListWrites), 0);
    }
    assert.deepEqual(errors, []);
  } finally { await browser.close(); await server.close(); }
});

test('large route and request tables retain stable actions with a viewport-sized DOM', { timeout: 180_000 }, async () => {
  const baseline = process.env.MTC_TABLE_BASELINE === '1';
  const sizes = (process.env.MTC_TABLE_SCALE_SIZES ?? '1000,10000,100004').split(',').map(Number);
  assert.ok(sizes.every(size => Number.isSafeInteger(size) && size > 0));
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer!.address(); assert.ok(address && typeof address !== 'string');
  const fixturePort = address.port;
  const browser = await chromium.launch({ headless: true });
  const results: Array<Record<string, unknown>> = [];
  const artifacts = fileURLToPath(new URL('../e2e-artifacts/route-list-scale/', import.meta.url));
  await mkdir(artifacts, { recursive: true });
  try {
    for (const kind of ['routes', 'requests'] as const) for (const size of sizes) {
      const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
      const failures: string[] = [];
      page.on('pageerror', error => failures.push(error.message));
      await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      const id = (index: number) => `00000000-0000-4000-8000-${index.toString(16).padStart(12, '0')}`;
      const attribute = kind === 'routes' ? 'data-route-id' : 'data-request-id';
      const table = page.locator(kind === 'routes' ? '.model-route-list' : '.request-table');
      const result: Record<string, unknown> = { kind, size, phase: baseline ? 'baseline' : 'windowed', outcome: 'started' };
      results.push(result);
      try {
        await page.goto(`http://127.0.0.1:${fixturePort}/e2e/fixtures/route-list-scope.html?scale=${size}&kind=${kind}`);
        await table.locator(`[${attribute}="${id(0)}"]`).waitFor();
        if (!baseline) await page.waitForFunction(({ selector, count }) => document.querySelector(selector)?.getAttribute('aria-rowcount') === String(count + 1), { selector: kind === 'routes' ? '.model-route-list' : '.request-table', count: size });
        else assert.equal(await table.locator(`tbody tr[${attribute}]`).count(), size);
        const initial = await page.evaluate(({ selector, attribute }) => {
          const table = document.querySelector(selector)!;
          const viewport = table.closest('.table-scroll') as HTMLElement;
          const rows = [...table.querySelectorAll<HTMLElement>(`tbody tr[${attribute}]`)];
          const memory = (performance as Performance & { memory?: { usedJSHeapSize: number } }).memory;
          return { ...window.tableScale, readyMs: performance.now() - window.tableScale.startedAt,
            mountedRows: rows.length, documentNodes: document.querySelectorAll('*').length,
            viewportHeight: table.matches('.request-table') ? innerHeight : viewport.clientHeight,
            mountedHeight: rows.reduce((sum, row) => sum + row.getBoundingClientRect().height, 0),
            largestRow: rows.reduce((max, row) => Math.max(max, row.getBoundingClientRect().height), 0), heapBytes: memory?.usedJSHeapSize ?? null };
        }, { selector: kind === 'routes' ? '.model-route-list' : '.request-table', attribute });
        if (!baseline) {
          assert.ok(initial.mountedRows < size, 'complete metadata must not mount the complete table');
          assert.ok(initial.mountedHeight <= initial.viewportHeight * 3 + initial.largestRow * 3, 'resident DOM follows the viewport and measured boundary/focus rows');
        }
        assert.equal(initial.pageReads, kind === 'routes' ? Math.floor(size / 100) + 1 : 0);
        if (!baseline && kind === 'routes') {
          const modelHeader = table.locator('th').filter({ has: page.getByRole('button', { name: 'Client request name', exact: true }) });
          await modelHeader.getByRole('button').click();
          assert.equal(await modelHeader.getAttribute('aria-sort'), 'ascending');
        }
        let filterMs: number | null = null;
        const scrollStarted = performance.now();
        await table.evaluate((element, usePage) => {
          const viewport = usePage ? document.documentElement : element.closest('.table-scroll')!;
          viewport.scrollTop = viewport.scrollHeight;
        }, !baseline && kind === 'requests');
        const last = table.locator(`[${attribute}="${id(size - 1)}"]`);
        await last.waitFor();
        const scrollMs = performance.now() - scrollStarted;
        if (kind === 'requests') {
          if (!baseline) {
            assert.ok(await table.evaluate(element => {
              const viewport = element.closest('.table-scroll')!;
              const header = element.querySelector('thead')!.getBoundingClientRect();
              return scrollY > 0 && viewport.scrollHeight <= viewport.clientHeight + 1
                && Math.abs(header.top) < 2 && header.bottom < innerHeight;
            }), 'the page scrolls while the request header stays at the viewport top');
          }
          await last.getByRole('button', { name: /^Open details for / }).click();
          assert.equal(await page.locator('[data-table-selection]').innerText(), id(size - 1));
        } else {
          await last.getByRole('button', { name: 'Edit', exact: true }).click();
          const editorName = `Edit Scale model ${String(size - 1).padStart(6, '0')}`;
          const editor = page.getByRole('region', { name: editorName, exact: true });
          await editor.waitFor();
          assert.equal(await editor.getByRole('textbox', { name: /^Client request name/ }).inputValue(), `Scale model ${String(size - 1).padStart(6, '0')}`);
          await page.locator('.create-journey[data-open="true"]').getByRole('button', { name: 'Close', exact: true }).click();
          await editor.waitFor({ state: 'hidden' });
          const filterStarted = performance.now();
          await page.getByRole('textbox', { name: 'Search client request names or upstream model names', exact: true }).fill(`Scale model ${String(size - 1).padStart(6, '0')}`);
          await page.waitForFunction(({ selector, expected }) => {
            const rows = document.querySelectorAll(`${selector} tbody tr[data-route-id]`);
            return rows.length === 1 && rows[0].getAttribute('data-route-id') === expected;
          }, { selector: '.model-route-list', expected: id(size - 1) });
          filterMs = performance.now() - filterStarted;
          await page.getByRole('textbox', { name: 'Search client request names or upstream model names', exact: true }).fill('');
          await page.waitForFunction(({ count, baseline }) => {
            const table = document.querySelector('.model-route-list');
            return baseline ? table?.querySelectorAll('tbody tr[data-route-id]').length === count : table?.getAttribute('aria-rowcount') === String(count + 1);
          }, { count: size, baseline });
          await table.evaluate(element => { element.closest('.table-scroll')!.scrollTop = 0; });
          await table.locator(`[${attribute}="${id(0)}"]`).waitFor();
        }
        if (!baseline) {
          const modelLabel = kind === 'routes' ? 'Client request name' : 'Model';
          const sortHeader = table.locator('th').filter({ has: page.getByRole('button', { name: modelLabel, exact: true }) });
          const columnFilter = sortHeader.getByRole('textbox', { name: kind === 'requests' ? 'Filter Model' : `Filter: ${modelLabel}`, exact: true });
          await columnFilter.fill(`Scale model ${String(size - 1).padStart(6, '0')}`);
          await page.waitForFunction(({ selector, attribute, expected }) => {
            const rows = document.querySelectorAll(`${selector} tbody tr[${attribute}]`);
            return rows.length === 1 && rows[0].getAttribute(attribute) === expected;
          }, { selector: kind === 'routes' ? '.model-route-list' : '.request-table', attribute, expected: id(size - 1) });
          if (kind === 'requests') {
            assert.ok(await last.evaluate(row => {
              const rect = row.getBoundingClientRect();
              return rect.top >= row.closest('table')!.tHead!.getBoundingClientRect().bottom - 1 && rect.bottom <= innerHeight;
            }), 'filtering from the end shows the matching row below the header without scrolling');
          }
          await columnFilter.fill('');
          if (kind === 'requests') await sortHeader.getByRole('button').click();
          assert.equal(await sortHeader.getAttribute('aria-sort'), 'ascending');
          await sortHeader.getByRole('button').click();
          assert.equal(await sortHeader.getAttribute('aria-sort'), 'descending');
          await table.evaluate(element => {
            if (element.matches('.request-table')) window.scrollTo(0, 0);
            else element.closest('.table-scroll')!.scrollTop = 0;
          });
          await table.locator(`[${attribute}="${id(size - 1)}"]`).waitFor();
          await last.evaluate(row => row.focus());
          await page.keyboard.press('End');
          await page.waitForFunction(({ attribute, expected }) => document.activeElement?.getAttribute(attribute) === expected, { attribute, expected: id(0) });
          await page.keyboard.press('Home');
          await page.waitForFunction(({ attribute, expected }) => document.activeElement?.getAttribute(attribute) === expected, { attribute, expected: id(size - 1) });
          if (kind === 'requests' && size === sizes[0]) {
            // A repeated boundary key must not steal focus on the next resize.
            await page.keyboard.press('Home');
            await columnFilter.focus();
            await page.setViewportSize({ width: 390, height: 844 });
            await page.waitForFunction(() => getComputedStyle(document.querySelector('.request-table')!).display === 'block');
            assert.ok(await columnFilter.evaluate(input => document.activeElement === input));
            await columnFilter.fill('Scale model 000000');
            await table.locator(`[data-request-id="${id(0)}"]`).waitFor();
            await page.waitForFunction(() => {
              const table = document.querySelector('.request-table')!;
              const row = table.querySelector('tr[data-request-id]')!.getBoundingClientRect();
              return table.getAttribute('aria-rowcount') === '2' && document.documentElement.scrollWidth <= innerWidth + 1
                && row.top >= table.querySelector('thead')!.getBoundingClientRect().bottom - 1 && row.top < innerHeight;
            });
          }
        }
        assert.equal(await page.evaluate(() => window.routeListWrites), 0);
        assert.deepEqual(failures, []);
        Object.assign(result, initial, { kind, scrollMs, filterMs, outcome: 'passed' });
      } catch (reason) {
        Object.assign(result, { outcome: 'failed', failureType: reason instanceof Error ? reason.name : 'Unknown' });
        throw reason;
      } finally {
        await page.close();
      }
    }
  } finally {
    const { writeFile } = await import('node:fs/promises');
    await writeFile(`${artifacts}/${baseline ? 'baseline' : 'windowed'}.json`, JSON.stringify(results, null, 2));
    await browser.close(); await server.close();
  }
});

test('route model daily totals use one scoped DST-day batch, exact identities and unknown coverage', { timeout: 60_000 }, async () => {
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen(); const address = server.httpServer!.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ timezoneId: 'America/New_York', viewport: { width: 1440, height: 900 } });
    await page.clock.setFixedTime(new Date('2026-03-08T16:00:00Z'));
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/route-list-scope.html?scale=101&daily=1`);
    const table = page.locator('.model-route-list');
    await page.waitForFunction(() => window.dailyModelReads.length === 1 && window.tableScale.pageReads === 2);
    await page.waitForFunction(() => document.querySelector('.model-route-list')?.getAttribute('aria-rowcount') === '101');
    assert.ok(await table.locator('tbody tr[data-route-id]').count() < 101, 'the complete paged directory stays windowed while stats are pending');
    const trace = await page.evaluate(() => window.dailyModelReads[0]);
    assert.deepEqual(trace, { tenant: 'fixture', from: Date.parse('2026-03-08T05:00:00Z'),
      to: Date.parse('2026-03-09T04:00:00Z') - 1, bearer: false, credentials: 'same-origin' });
    await page.evaluate(() => window.releaseDailyModelCounts());
    const hot = table.locator('[data-route-id="00000000-0000-4000-8000-000000000063"]');
    const hotPeer = table.locator('[data-route-id="00000000-0000-4000-8000-000000000064"]');
    const summary = table.locator('tbody tr').filter({ has: page.getByText('Shared daily model', { exact: true }) })
      .filter({ has: page.locator('button[aria-expanded]') });
    await summary.getByRole('cell', { name: '42', exact: true }).waitFor();
    assert.equal(await summary.getAttribute('aria-rowindex'), '2', 'the shared model ranks first and counts requests only once');
    assert.equal(await hot.or(hotPeer).count(), 0, 'individual sources are initially collapsed');
    await summary.getByRole('button', { expanded: false }).click();
    await hot.locator('[data-model-requests-today]').getByText('42', { exact: true }).waitFor();
    assert.equal(await hotPeer.locator('[data-model-requests-today]').innerText(), '42', 'same model routes share one model count without adding it twice');
    assert.equal(await hot.getAttribute('aria-rowindex'), '3');
    assert.equal(await hotPeer.getAttribute('aria-rowindex'), '4');
    const todayHeader = table.locator('th').filter({ has: page.getByRole('button', { name: 'Today’s model requests', exact: true }) });
    assert.equal(await todayHeader.getAttribute('aria-sort'), 'descending');
    for (const id of ['000000000000', '000000000001']) {
      assert.equal(await table.locator(`[data-route-id="00000000-0000-4000-8000-${id}"] [data-model-requests-today]`).innerText(), '0', 'explicit and complete-coverage missing zero are both real zero');
    }
    await page.setViewportSize({ width: 390, height: 844 });
    assert.ok(await page.evaluate(() => Math.max(document.documentElement.scrollWidth, document.body.scrollWidth) <= window.innerWidth + 1),
      'daily counts keep the page within the narrow viewport while the table can scroll');
    const modelHeader = table.locator('th').filter({ has: page.getByRole('button', { name: 'Client request name', exact: true }) });
    await modelHeader.getByRole('textbox').fill('Scale model 000002');
    await table.locator('tbody tr[data-route-id]').first().locator('[data-model-requests-today]').getByText('—', { exact: true }).waitFor();
    await modelHeader.getByRole('textbox').fill('');
    const modelSortButton = modelHeader.getByRole('button');
    await modelSortButton.focus();
    await modelSortButton.press('Enter');
    assert.equal(await modelSortButton.evaluate(button => button === document.activeElement), true);
    assert.equal(await modelHeader.getAttribute('aria-sort'), 'ascending');
    await page.getByRole('button', { name: 'Switch daily tenant', exact: true }).click();
    await page.getByRole('status').filter({ hasText: 'Synthetic count permission denied' }).waitFor();
    assert.equal(await page.evaluate(() => window.dailyModelReads.length), 2, 'scope switch makes a single batch, with no per-route requests');
    assert.equal(await table.locator('[data-model-requests-today]').filter({ hasText: /^42$/ }).count(), 0, 'previous tenant counts do not survive a denied new scope');
    await page.evaluate(() => { window.dailyModelForbidden = false; });
    await page.getByRole('button', { name: 'Retry', exact: true }).click();
    await page.waitForFunction(() => window.dailyModelReads.length === 3);
    await page.getByRole('status').filter({ hasText: 'Synthetic count permission denied' }).waitFor({ state: 'hidden' });
    const firstRow = table.locator('tbody tr[data-route-id]').first();
    assert.equal(await firstRow.locator('[data-model-requests-today]').innerText(), '—', 'unknown coverage never uses the observed subtotal or manufactures zero');
    await firstRow.getByRole('button', { name: 'Edit', exact: true }).click();
    await page.getByRole('region', { name: 'Edit Scale model 000000', exact: true }).waitFor();
    await page.locator('.create-journey[data-open="true"]').getByRole('button', { name: 'Close', exact: true }).click();
    assert.equal(await page.evaluate(() => window.routeListWrites), 0);
    const scopes = await page.evaluate(() => window.dailyModelReads.map(read => read.tenant));
    assert.deepEqual(scopes, ['fixture', 'fixture-b', 'fixture-b']);
  } finally { await browser.close(); await server.close(); }
});
