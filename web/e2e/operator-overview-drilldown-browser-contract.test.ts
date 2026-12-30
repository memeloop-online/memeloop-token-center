import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import { useBrowserFixture } from './support/fixture-origin.js';

declare global {
  interface Window {
    overviewSessionEpoch?: string;
    overviewDrilldownFixture: {
      requestOriginScroll?: number;
      calls: string[];
      requestQueryBodies: unknown[];
      route: string;
      openOverview: () => void;
      openRequests: () => void;
      openAccess: () => void;
      holdNextQuery: boolean;
      releaseLateQuery: (failed: boolean) => void;
      authPending: boolean;
      releaseTenants: (tenants?: string[], status?: number) => void;
    };
  }
}

const webRoot = fileURLToPath(new URL('..', import.meta.url));
const fixtureNow = Date.UTC(2026, 8, 8, 12, 0, 0);
const bucketStart = fixtureNow - 3_600_000;
const fixture = useBrowserFixture('operator-overview-drilldown');

test('late request extensions retain the initial reads and leaving aborts the pending directory', { timeout: 30_000 }, async context => {
  const { browser, origin } = fixture();
  if (!browser) return context.skip('Chromium required');
  const page = await browser.newPage();
  try {
    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?initial-requests&late-extension`);
    await page.locator('[data-request-read-freshness] time').waitFor();
    await page.evaluate(() => window.dispatchEvent(new Event('release-directory')));
    await page.locator('[aria-label="Late summary data"]').waitFor();
    const calls = await page.evaluate(() => window.overviewDrilldownFixture.calls);
    assert.equal(calls.filter(call => call === 'GET /internal/v1/upstreams?tenant_external_id=drilldown-tenant').length, 1);
    assert.equal(calls.filter(call => call === 'POST /internal/v1/requests/query').length, 1);
    assert.equal(calls.filter(call => call.startsWith('GET /internal/v1/request-events?')).length, 1);
    assert.ok(!calls.includes('abort upstreams'));
    await page.evaluate(() => window.overviewDrilldownFixture.openAccess());
    await page.waitForFunction(() => window.overviewDrilldownFixture.calls.includes('abort upstreams'));
  } finally { await page.close(); }
});

test('hard reload restores applied filters only after current login and tenant revalidation', { timeout: 60_000 }, async (context) => {
  const { browser, origin } = fixture();
  if (!browser) return context.skip('Chromium required');
  for (const boundary of ['tenant', 'logout', 'revoked-401', 'revoked-403', 'unavailable'] as const) {
    const page = await browser.newPage();
    try {
      await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?filter-state=1&reload-filter=1&initial-requests=1`);
      await page.waitForFunction(() => window.overviewDrilldownFixture.requestQueryBodies.length === 1);
      await page.evaluate(() => window.overviewDrilldownFixture.openOverview());
      const chart = page.locator('.overview-trend-card').first();
      await chart.getByRole('tab', { name: 'Data', exact: true }).click();
      await chart.locator('.overview-trend-data tbody button').first().click();
      await page.getByText('drilled-model', { exact: true }).waitFor();
      const applied = await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1));

      await page.reload();
      await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
      assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), 0, 'reload cannot query requests before tenant revalidation');
      await page.evaluate(() => window.overviewDrilldownFixture.releaseTenants());
      await page.getByText('drilled-model', { exact: true }).waitFor();
      assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies), [applied], 'the first and only initial query uses the applied AST');

      if (boundary === 'tenant') {
        await page.reload();
        await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
        assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), 0);
        await page.evaluate(() => window.overviewDrilldownFixture.releaseTenants(['second-tenant']));
      } else if (boundary === 'revoked-401' || boundary === 'revoked-403') {
        await page.reload();
        await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
        await page.evaluate(status => window.overviewDrilldownFixture.releaseTenants(undefined, status), boundary === 'revoked-401' ? 401 : 403);
        if (boundary === 'revoked-401') await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
        else await page.getByRole('alert').filter({ hasText: 'does not have access to the admin center' }).waitFor();
        assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), 0, 'a revoked identity cannot issue the cached query');
        // A completed synthetic IdP return starts a new server-issued period.
        await page.addInitScript(() => { window.overviewSessionEpoch = '00000000-0000-4000-8000-000000000002'; });
        await page.reload();
        await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
        await page.evaluate(() => window.overviewDrilldownFixture.releaseTenants());
      } else {
        if (boundary === 'logout') {
          await page.getByRole('button', { name: 'Sign out', exact: true }).click();
          await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
          await page.addInitScript(() => { window.overviewSessionEpoch = '00000000-0000-4000-8000-000000000002'; });
        } else {
          await page.evaluate(() => window.dispatchEvent(new Event('focus')));
          await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
          await page.evaluate(() => window.overviewDrilldownFixture.releaseTenants(undefined, 503));
          await page.getByRole('alert').filter({ hasText: 'temporarily unavailable' }).waitFor();
          const confirmedQueries = await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies);
          await page.evaluate(() => window.overviewDrilldownFixture.openOverview());
          const nextChart = page.locator('.overview-trend-card').first();
          await nextChart.getByRole('tab', { name: 'Data', exact: true }).click();
          await nextChart.locator('.overview-trend-data tbody button').nth(1).click();
          await page.getByRole('alert').filter({ hasText: 'Your sign-in status is not confirmed' }).waitFor();
          assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies), confirmedQueries, 'an unknown session cannot send a replacement query');
        }
        await page.reload();
        await page.waitForFunction(() => window.overviewDrilldownFixture.authPending);
        assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), 0);
        await page.evaluate(() => window.overviewDrilldownFixture.releaseTenants());
      }
      await page.waitForFunction(() => window.overviewDrilldownFixture.requestQueryBodies.length === 1);
      assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), {
        tenant_external_id: boundary === 'tenant' ? 'second-tenant' : 'drilldown-tenant',
        limit: 100, paged: true, ast: { logical_operator: 'and', conditions: [] },
      }, 'a different authorized tenant or a new login cycle cannot restore the old filter');
    } finally { await page.close(); }
  }
});

test('Overview request actions open focused details and bucket drilldowns preserve the tenant-scoped filter', { timeout: 60_000 }, async (context) => {
  const { browser, origin } = fixture();
  if (!browser) return context.skip('Chromium required');
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  try {
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?filter-state=1`);
    await page.getByRole('button', { name: 'Open details for drilled-model', exact: true }).click();
    await page.getByRole('dialog', { name: 'drilled-model', exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'requests', 'the Overview row action uses the operator request route');
    assert.equal((await page.evaluate(() => window.overviewDrilldownFixture.calls)).some((call) => call.includes(`/internal/v1/requests/dddddddd-dddd-4ddd-8ddd-dddddddddddd?tenant_external_id=drilldown-tenant`)), true, 'requestFocus opens the selected tenant-scoped request drawer');
    await page.getByRole('button', { name: 'Close', exact: true }).click();
    await page.evaluate(() => window.overviewDrilldownFixture.openOverview());
    const firstChart = page.locator('.overview-trend-card').first();
    const trendData = firstChart.locator('.overview-trend-data');
    await firstChart.getByRole('tab', { name: 'Data', exact: true }).click();
    await trendData.locator('tbody button').first().click();
    await page.getByText('drilled-model', { exact: true }).waitFor();

    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'requests');
    const queryBodies = await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies);
    assert.deepEqual(queryBodies.at(-1), {
      tenant_external_id: 'drilldown-tenant', limit: 100, paged: true,
      ast: {
        logical_operator: 'and',
        conditions: [{
          field: 'created_at', operator: 'between', value: { type: 'timestamp', value: bucketStart },
          upper: { type: 'timestamp', value: fixtureNow - 1 },
        }],
      },
    });
    assert.equal((await page.evaluate(() => window.overviewDrilldownFixture.calls)).some((call) => call.includes('/internal/v1/requests/query')), true);
    const filteredBody = queryBodies.at(-1);
    const filteredCount = queryBodies.length;
    const upstreamCalls = () => page.evaluate(() => window.overviewDrilldownFixture.calls.filter(call => call.startsWith('GET /internal/v1/upstreams')).length);
    const upstreamBeforeTabs = await upstreamCalls();
    await page.evaluate(() => window.overviewDrilldownFixture.openOverview());
    await page.locator('.overview-trend-card').first().waitFor();
    await page.evaluate(() => window.overviewDrilldownFixture.openRequests());
    await page.getByText('drilled-model', { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), filteredCount + 1);
    assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), filteredBody);
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(count => window.overviewDrilldownFixture.requestQueryBodies.length === count, filteredCount + 2);
    assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), filteredBody);

    assert.equal(await upstreamCalls(), upstreamBeforeTabs + 1, 'only remount reads upstreams; explicit refresh retains upstream observations');

    const tenantPicker = page.locator('.tenant-picker select');
    for (const failed of [false, true]) {
      await page.evaluate(() => { window.overviewDrilldownFixture.holdNextQuery = true; });
      await page.getByRole('button', { name: 'Refresh', exact: true }).click();
      const beforeSwitch = await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length);
      await tenantPicker.selectOption('second-tenant');
      await page.waitForFunction(count => window.overviewDrilldownFixture.requestQueryBodies.length === count, beforeSwitch + 1);
      assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), {
        tenant_external_id: 'second-tenant', limit: 100, paged: true,
        ast: { logical_operator: 'and', conditions: [] },
      });
      await page.evaluate(value => window.overviewDrilldownFixture.releaseLateQuery(value), failed);
      await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
      assert.equal(await tenantPicker.inputValue(), 'second-tenant');
      assert.equal(await page.getByText('stale-scope-row', { exact: true }).count(), 0);
      assert.equal(await page.getByText('stale-scope-error', { exact: false }).count(), 0);
      await tenantPicker.selectOption('drilldown-tenant');
      await page.waitForFunction(count => window.overviewDrilldownFixture.requestQueryBodies.length === count, beforeSwitch + 2);
      assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), {
        tenant_external_id: 'drilldown-tenant', limit: 100, paged: true,
        ast: { logical_operator: 'and', conditions: [] },
      });
      assert.equal(await page.getByText('stale-scope-row', { exact: true }).count(), 0);
      assert.equal(await page.getByText('stale-scope-error', { exact: false }).count(), 0);
    }

  } finally { await page.close(); }
});

test('Usage virtual credential buckets open scoped requests while real sessions retain body navigation', { timeout: 45_000 }, async (context) => {
  const { browser, origin } = fixture();
  if (!browser) return context.skip('Chromium required');
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  try {
    const pageErrors: string[] = [];
    page.on('pageerror', error => pageErrors.push(error.message));
    page.on('console', message => {
      if (message.type() === 'error' && message.text().includes('same key')) pageErrors.push(message.text());
    });
    const readyDetail = async () => {
      await page.locator('.session-detail-region .session-detail').waitFor();
      await page.getByRole('button', { name: 'Rename', exact: true }).waitFor();
      await page.locator('[data-semantic-role=assistant]').first().scrollIntoViewIfNeeded();
      await page.getByText('The checklist is ready for review.', { exact: true }).waitFor();
      assert.equal(await page.locator('.session-title-action').count(), 1, 'one title editor per selected session');
      assert.deepEqual(pageErrors, [], 'session focus must not cause browser render errors');
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), true, 'session detail fits the viewport');
    };
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?usage-sessions=1&pending-first-read=1`);
    await page.getByRole('tab', { name: 'Dimensions', exact: true }).click();
    await page.getByRole('button', { name: 'Sessions', exact: true }).click();
    await page.getByRole('button', { name: /Unlinked requests · Codex credential/ }).click();
    await page.waitForFunction(() => window.overviewDrilldownFixture.requestQueryBodies.length > 0);
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'requests');
    assert.deepEqual((await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies)).at(-1), {
      tenant_external_id: 'drilldown-tenant', limit: 100, paged: true,
      ast: { logical_operator: 'and', conditions: [
        { field: 'created_at', operator: 'between', value: { type: 'timestamp', value: bucketStart }, upper: { type: 'timestamp', value: fixtureNow } },
        { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: '5dae9b5a-6bd0-54a7-ae14-fb5aa4f61650' } },
        { field: 'session_association', operator: 'equals', value: { type: 'text', value: 'unlinked' } },
      ] },
    });
    const calls = await page.evaluate(() => window.overviewDrilldownFixture.calls);
    assert.equal(calls.some(call => call.includes('/sessions/')), false, 'a virtual bucket never requests session body or context');
    await page.getByText('drilled-model', { exact: true }).waitFor();
    const evidence = join(webRoot, 'e2e-artifacts', 'usage-analysis', 'session-navigation');
    await mkdir(evidence, { recursive: true });
    await page.screenshot({ path: join(evidence, 'credential-requests.png'), fullPage: true });
    await page.evaluate(() => window.overviewDrilldownFixture.openOverview());
    await page.getByRole('tab', { name: 'Dimensions', exact: true }).click();
    await page.getByRole('button', { name: 'Sessions', exact: true }).click();
    await page.setViewportSize({ width: 390, height: 844 });
    await page.screenshot({ path: join(evidence, 'usage-buckets-mobile.png'), fullPage: true });
    await page.getByRole('button', { name: 'Named Codex conversation', exact: true }).click();
    await page.waitForFunction(() => window.overviewDrilldownFixture.calls.some(call => call.includes('/sessions/00000000-0000-4000-8000-000000000002?')));
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'sessions');
    const focusedCalls = await page.evaluate(() => window.overviewDrilldownFixture.calls);
    assert.equal(focusedCalls.some(call => call === 'POST /internal/v1/sessions/summaries'), true, 'known identity uses the summary endpoint');
    assert.equal(focusedCalls.some(call => call.includes('/sessions?') && call.includes('q=')), false, 'exact focus never waits for a name-search list');
    const pending = page.getByText('The archive is still being prepared. Try again later.', { exact: true });
    await pending.waitFor();
    await readyDetail();
    assert.equal(await pending.count(), 0);
    const reads = await page.evaluate(() => window.overviewDrilldownFixture.calls.filter(call =>
      call.startsWith('GET ') && call.includes('/semantic-view') && !call.includes('cursor=')));
    assert.equal(reads.length, 2, 'one pending read, then one automatic refresh');
    assert.equal(reads[0], reads[1], 'refresh reads the same request and scope');
    await page.screenshot({ path: join(evidence, 'real-session-detail-mobile.png'), fullPage: true });
    await page.setViewportSize({ width: 1440, height: 900 });
    await readyDetail();
    await page.screenshot({ path: join(evidence, 'real-session-detail-desktop.png'), fullPage: true });

    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?initial-sessions=1`);
    await page.waitForFunction(() => window.overviewDrilldownFixture.calls.some(call => call.includes('/sessions/00000000-0000-4000-8000-000000000002?')));
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'sessions', 'an aggregate first row must not navigate automatically');
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.length), 0);
    await page.getByRole('button', { name: 'Open Unlinked requests', exact: true }).click();
    await page.waitForFunction(() => window.overviewDrilldownFixture.requestQueryBodies.length > 0);
    assert.equal(await page.evaluate(() => window.overviewDrilldownFixture.route), 'requests', 'explicit aggregate selection navigates');
    assert.equal((await page.evaluate(() => window.overviewDrilldownFixture.calls)).some(call => /\/sessions\/unlinked(?::|%3A)/.test(call)), false);

    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?initial-sessions=1`);
    await page.setViewportSize({ width: 390, height: 844 });
    await readyDetail();
    const listOrigin = page.locator('.session-open').filter({ hasText: 'Named Codex conversation' });
    await listOrigin.scrollIntoViewIfNeeded();
    const listScroll = await page.evaluate(() => window.scrollY);
    await listOrigin.click();
    await readyDetail();
    await page.waitForFunction(() => {
      const region = document.querySelector('.session-detail-region');
      const heading = region?.querySelector('h2')?.getBoundingClientRect();
      return region === document.activeElement && heading && heading.top >= 0 && heading.bottom <= innerHeight;
    });
    await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
    await page.getByRole('button', { name: 'Back to session list', exact: true }).click();
    await page.locator('.session-detail').waitFor({ state: 'detached' });
    await page.waitForFunction(() => document.activeElement?.classList.contains('session-open')
      && document.activeElement.textContent?.includes('Named Codex conversation'));
    await page.screenshot({ path: join(evidence, 'session-list-return-mobile.png'), fullPage: true });
    const returnedListPosition = await page.evaluate(() => ({ scrollY: window.scrollY, height: document.documentElement.scrollHeight, viewport: innerHeight,
      origin: document.activeElement?.getBoundingClientRect().toJSON() }));
    assert.ok(Math.abs(returnedListPosition.scrollY - listScroll) <= 1, JSON.stringify({ expectedScroll: listScroll, ...returnedListPosition }));
    await page.setViewportSize({ width: 1440, height: 900 });

    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?request-session=1`);
    const requestOrigin = page.locator('.request-table').getByRole('button', { name: 'Named Codex conversation', exact: true });
    // The lazy chart above the recent requests can replace a shorter placeholder.
    const trendCanvas = page.locator('.overview-trend-primary canvas').first();
    await trendCanvas.waitFor();
    await requestOrigin.scrollIntoViewIfNeeded();
    // Playwright may scroll again during click actionability checks. Capture the
    // actual departure position before the application handles that click.
    await requestOrigin.evaluate(button => button.addEventListener('click', () => {
      window.overviewDrilldownFixture.requestOriginScroll = window.scrollY;
    }, { capture: true, once: true }));
    await requestOrigin.click();
    const requestScroll = await page.evaluate(() => window.overviewDrilldownFixture.requestOriginScroll);
    assert.ok(requestScroll !== undefined && requestScroll > 0, 'the origin must exercise a nonzero scroll offset');
    await readyDetail();
    const requestFocusCalls = await page.evaluate(() => window.overviewDrilldownFixture.calls);
    assert.equal(await page.locator('.session-detail select').inputValue(), 'dddddddd-dddd-4ddd-8ddd-dddddddddddd');
    assert.ok(requestFocusCalls.some(call => call.includes('/requests/dddddddd-dddd-4ddd-8ddd-dddddddddddd/semantic-view?')),
      'open the clicked request even when it predates the current page');
    assert.equal(requestFocusCalls.includes('POST /internal/v1/sessions/summaries'), true, 'request rows carry their credential into exact summary focus');
    assert.equal(requestFocusCalls.some(call => call.includes('/sessions?') && call.includes('q=')), false);
    assert.equal(requestFocusCalls.some(call => call.includes('/sessions/00000000-0000-4000-8000-000000000002?') && call.includes('key_id=5dae9b5a-6bd0-54a7-ae14-fb5aa4f61650')), true);
    await page.screenshot({ path: join(evidence, 'request-session-detail-desktop.png'), fullPage: true });
    await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
    await page.getByRole('button', { name: 'Back to originating request', exact: true }).click();
    await trendCanvas.waitFor();
    await page.waitForFunction(() => window.overviewDrilldownFixture.route === 'overview'
      && document.activeElement?.getAttribute('data-open-session') === '00000000-0000-4000-8000-000000000002'
      && document.activeElement?.textContent === 'Named Codex conversation');
    const restoredScroll = await page.evaluate(() => window.scrollY);
    assert.ok(Math.abs(restoredScroll - requestScroll) <= 1, JSON.stringify({ requestScroll, restoredScroll }));
    await page.screenshot({ path: join(evidence, 'request-session-return-desktop.png'), fullPage: true });
    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?request-session=1&filter-state=1`);
    await page.getByRole('button', { name: 'Open details for drilled-model', exact: true }).click();
    await page.getByRole('dialog', { name: 'drilled-model', exact: true }).waitFor();
    await page.locator('.request-diagnostic-session').click();
    await page.getByRole('button', { name: 'Back to originating request', exact: true }).waitFor();
    await page.locator('.tenant-picker select').selectOption('second-tenant');
    await page.locator('.session-detail').waitFor({ state: 'detached' });
    assert.equal(await page.getByRole('button', { name: 'Back to originating request', exact: true }).count(), 0);
    await page.evaluate(() => window.overviewDrilldownFixture.openRequests());
    await page.waitForFunction(() => (window.overviewDrilldownFixture.requestQueryBodies.at(-1) as { tenant_external_id?: string })?.tenant_external_id === 'second-tenant');
    assert.equal(await page.getByRole('dialog', { name: 'drilled-model', exact: true }).count(), 0);
    assert.deepEqual((await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1))) as object, {
      tenant_external_id: 'second-tenant', limit: 100, paged: true, ast: { logical_operator: 'and', conditions: [] },
    });


    await page.goto(`${origin}/e2e/fixtures/operator-overview-drilldown.html?request-session=1&initial-requests=1&thread=1`);
    await page.getByRole('button', { name: 'Filter', exact: true }).click();
    await page.getByRole('button', { name: 'Add condition', exact: true }).click();
    await page.getByLabel('Field', { exact: true }).selectOption('protocol');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(() => window.overviewDrilldownFixture.requestQueryBodies.length >= 2);
    await page.getByRole('button', { name: 'Open details for drilled-model', exact: true }).click();
    const drawerOrigin = page.locator('.request-diagnostic-session');
    await drawerOrigin.waitFor();
    const drawerScroll = await page.evaluate(() => window.scrollY);
    await drawerOrigin.click();
    await readyDetail();
    const linked = 'dddddddd-dddd-4ddd-8ddd-dddddddddddd';
    assert.equal(await page.locator('.session-detail select').inputValue(), linked);
    assert.equal(await page.locator('.session-detail select option').last().getAttribute('value'), 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee',
      'the opening request predates the loaded page, which only has a cache hint');
    await page.locator('.session-detail').getByText('12345678-1234-4123-8123-123456789AbC', { exact: true }).waitFor();
    const total = page.getByText('Confirmed thread tokens: 176', { exact: true });
    await total.waitFor();
    await page.getByText('11 MTC sessions · Linked: 12 · Counted: 11', { exact: true }).waitFor();
    await page.getByText(/^Latest counted request created at /).waitFor();
    await page.getByText('History or usage may be incomplete. Refresh the thread later.', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'View whole thread history', exact: true }).click();
    await page.getByText(/^Requests listed: 1\./).waitFor();
    await page.getByRole('button', { name: 'Load earlier requests', exact: true }).click();
    await page.getByText(/^Requests listed: 12\./).waitFor();
    assert.equal(await page.locator('.session-detail select option').count(), 12);
    assert.equal(await page.locator('.session-detail select').inputValue(), linked, 'thread paging retains the linked request');
    assert.equal(await total.isVisible(), true, 'the aggregate includes cache exactly once and is independent of page size');
    assert.deepEqual(await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1)), {
      tenant_external_id: 'drilldown-tenant', limit: 100, paged: true,
      before_created_at: Date.UTC(2026, 8, 8, 11, 0, 1), before_id: 'dddddddd-dddd-4ddd-8ddd-dddddddddddd',
      ast: { logical_operator: 'and', conditions: [
        { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: '5dae9b5a-6bd0-54a7-ae14-fb5aa4f61650' } },
        { field: 'client_session_id', operator: 'equals', value: { type: 'text', value: '12345678-1234-4123-8123-123456789AbC' } },
      ] },
    });
    await page.getByRole('button', { name: 'Previous request', exact: true }).click();
    await page.waitForFunction(() => window.overviewDrilldownFixture.calls.some(call =>
      call.includes('/sessions/bbbbbbbb-bbbb-4bbb-8bbb-000000000010/requests/aaaaaaaa-aaaa-4aaa-8aaa-000000000011/semantic-view?')
      && call.includes('key_id=5dae9b5a-6bd0-54a7-ae14-fb5aa4f61650') && call.includes('tenant_external_id=drilldown-tenant')));
    // The fixture handles fetch in-page. Fail only the two continuation reads,
    // leaving the surrounding request drawer and its original query untouched.
    await page.evaluate(() => {
      const fetch = window.fetch;
      const statuses = [503, 403];
      window.fetch = async (input, init) => {
        const path = new URL(input instanceof Request ? input.url : String(input), location.href).pathname;
        if (path === '/internal/v1/requests/query' && typeof init?.body === 'string'
          && JSON.parse(init.body).before_id && statuses.length) {
          const status = statuses.shift()!;
          if (!statuses.length) window.fetch = fetch;
          return Response.json({ error: { message: 'History unavailable' } }, { status });
        }
        return fetch(input, init);
      };
    });
    await page.getByRole('button', { name: 'Refresh thread', exact: true }).click();
    await page.getByText(/^Requests listed: 1\./).waitFor();
    await total.waitFor();
    await page.getByRole('button', { name: 'Load earlier requests', exact: true }).click();
    await page.getByText(/^Could not read this thread\./).waitFor();
    assert.equal(await total.isVisible(), true);
    assert.equal(await page.locator('.session-detail select option').count(), 1);
    await page.locator('.session-detail .load-more').getByRole('button', { name: 'Retry', exact: true }).click();
    await page.getByText(/^You cannot access this conversation\./).waitFor();
    assert.equal(await total.count(), 0);
    assert.equal(await page.locator('.session-detail select option').count(), 0);
    await page.getByRole('alert').filter({ hasText: 'You cannot access this conversation.' })
      .getByRole('button', { name: 'Retry', exact: true }).click();
    await total.waitFor();
    await page.getByText(/^Requests listed: 1\./).waitFor();
    await readyDetail();
    await page.getByRole('button', { name: 'Back to originating request', exact: true }).click();
    await page.getByRole('dialog', { name: 'drilled-model', exact: true }).waitFor();
    await page.waitForFunction(() => document.activeElement?.classList.contains('request-diagnostic-session'));
    const restoredQuery = await page.evaluate(() => window.overviewDrilldownFixture.requestQueryBodies.at(-1));
    assert.ok(restoredQuery && typeof restoredQuery === 'object');
    assert.equal((restoredQuery as { ast: { conditions: { field: string }[] } }).ast.conditions[0].field, 'protocol');
    assert.ok(Math.abs((await page.evaluate(() => window.scrollY)) - drawerScroll) <= 1);
    await page.screenshot({ path: join(evidence, 'request-filter-drawer-return-desktop.png'), fullPage: true });

  } finally { await page.close(); }
});
