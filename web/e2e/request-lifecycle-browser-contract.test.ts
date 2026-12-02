import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium, type Locator } from 'playwright';
import { createServer } from 'vite';
declare global { interface Window { requestLifecycleFixture: { recordedEvent: (kind: 'finished' | 'started' | 'archive_bound') => void; observationReads: { requestId: string | null; tenant: string | null; authorization: string | null }[]; observe: () => void; finish: () => void; settle: (cost: string, kind: 'finished' | 'projected' | 'archive_bound') => void; replay: () => void; hold: () => void; release: () => void; switchScope: () => void; filter: () => void; failQuery: () => void; failNextQuery: () => void; held: boolean; queryHeld: boolean; queryCalls: number; detailCalls: number; scopeCommits: { scope: string; drawers: number }[] }; } }

test('low-volume terminal events reconcile operational money without opening details or overflowing', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['en', 'zh-CN'] as const) {
      const page = await browser.newPage();
      await page.route('**/*', route => {
        const url = new URL(route.request().url());
        return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
      });
      await page.addInitScript(locale => localStorage.setItem('mtc-locale', locale), locale);
      for (const amount of ['0', '2.50']) {
        for (const kind of ['finished', 'projected', 'archive_bound'] as const) {
          await page.goto(`${origin}/e2e/fixtures/request-lifecycle.html?quiet-background-help&operational=499`);
          const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
          await row.locator('[data-outcome="cancelled"]').waitFor();
          const cost = row.locator('.request-cost-cell .request-value-info');
          assert.equal(await cost.innerText(), '—');
          const queries = await page.evaluate(() => window.requestLifecycleFixture.queryCalls);
          assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 0);
          await page.evaluate(({ amount, kind }) => window.requestLifecycleFixture.settle(amount, kind), { amount, kind });
          if (kind === 'archive_bound') {
            await page.locator('[data-request-fixture-event-kind="archive_bound"][data-request-fixture-completed-at="4000"]').waitFor();
          }
          await page.waitForFunction(() => {
            const row = [...document.querySelectorAll('tbody tr')].find(row => row.textContent?.includes('model-a'));
            return row?.querySelector('.request-cost-cell .request-value-info')?.getAttribute('aria-label') === null;
          });
          const settled = await cost.innerText();
          assert.match(settled, amount === '0' ? /0/ : /2[.,]50?/);
          assert.doesNotMatch(settled, /—|999/);
          assert.match(await row.locator('[data-outcome="cancelled"]').innerText(), /499/);
          assert.match(await row.locator('.request-status-cause').innerText(), locale === 'en' ? /The client disconnected/ : /客户端断开/);
          assert.doesNotMatch(await row.locator('.request-token-total').innerText(), /—/);
          assert.equal(await page.getByRole('dialog').count(), 0);
          assert.equal(await page.evaluate(() => window.requestLifecycleFixture.queryCalls), queries);
          assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 1);
          await page.evaluate(() => window.requestLifecycleFixture.replay());
          await page.locator('[data-request-fixture-revision="2"]').waitFor();
          await row.locator('[data-outcome="cancelled"]').waitFor();
          assert.equal(await cost.innerText(), settled);
          assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 1);
          assert.equal(await page.getByRole('dialog').count(), 0);
        }
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('operational reconciliation respects pause, history, filtering and scope cancellation', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    const url = `${origin}/e2e/fixtures/request-lifecycle.html?quiet-background-help&operational=499`;
    const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
    const cost = row.locator('.request-cost-cell .request-value-info');
    await page.goto(url);
    await row.locator('[data-outcome="cancelled"]').waitFor();
    await page.getByRole('button', { name: 'Pause updates', exact: true }).click();
    await page.evaluate(() => { window.requestLifecycleFixture.hold(); window.requestLifecycleFixture.settle('2.50', 'finished'); });
    await page.locator('[data-request-fixture-revision="1"]').waitFor();
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 0);
    assert.equal(await cost.innerText(), '—');
    await page.getByRole('button', { name: 'Resume updates', exact: true }).click();
    await page.waitForFunction(() => window.requestLifecycleFixture.held);
    await page.getByRole('button', { name: 'Pause updates', exact: true }).click();
    await page.evaluate(() => window.requestLifecycleFixture.release());
    await page.waitForFunction(() => !window.requestLifecycleFixture.held);
    assert.equal(await cost.innerText(), '—', 'a response arriving after pause cannot update the list');
    await page.getByRole('button', { name: 'Resume updates', exact: true }).click();
    await cost.filter({ hasText: /2[.,]50?/ }).waitFor();
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 2);
    assert.equal(await page.getByRole('dialog').count(), 0);

    await page.goto(url);
    await row.locator('[data-outcome="cancelled"]').waitFor();
    await page.getByRole('button', { name: 'Load older requests', exact: true }).click();
    await page.getByRole('button', { name: 'Return to latest requests', exact: true }).waitFor();
    const queryCalls = await page.evaluate(() => window.requestLifecycleFixture.queryCalls);
    const requestIds = await page.locator('tbody tr').allTextContents();
    await page.evaluate(() => window.requestLifecycleFixture.settle('2.50', 'projected'));
    await cost.filter({ hasText: /2[.,]50?/ }).waitFor();
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.queryCalls), queryCalls);
    assert.equal(await page.locator('tbody tr').count(), requestIds.length);
    assert.equal(await row.locator('[data-outcome="cancelled"]').count(), 1);
    assert.equal(await page.getByRole('button', { name: 'Return to latest requests', exact: true }).count(), 1);

    await page.goto(url);
    await row.locator('[data-outcome="cancelled"]').waitFor();
    await page.evaluate(() => { window.requestLifecycleFixture.hold(); window.requestLifecycleFixture.settle('2.50', 'finished'); });
    await page.waitForFunction(() => window.requestLifecycleFixture.held);
    await page.evaluate(() => window.requestLifecycleFixture.switchScope());
    await page.locator('[data-request-fixture-scope="tenant-b"] tbody tr').first().waitFor();
    assert.equal(await cost.innerText(), '—');
    await page.evaluate(() => window.requestLifecycleFixture.release());
    await page.waitForFunction(() => !window.requestLifecycleFixture.held);
    assert.equal(await cost.innerText(), '—', 'an old-scope response cannot apply money to a new scope');
    assert.equal(await page.getByRole('dialog').count(), 0);

    await page.goto(url);
    await row.locator('[data-outcome="cancelled"]').waitFor();
    await page.evaluate(() => window.requestLifecycleFixture.filter());
    await page.waitForFunction(() => window.requestLifecycleFixture.queryHeld);
    await page.evaluate(() => window.requestLifecycleFixture.failQuery());
    await page.getByRole('alert').waitFor();
    const filteredQueries = await page.evaluate(() => window.requestLifecycleFixture.queryCalls);
    await page.evaluate(() => window.requestLifecycleFixture.settle('2.50', 'projected'));
    await page.getByRole('button', { name: 'Refresh filtered results', exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 0);
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.queryCalls), filteredQueries);
  } finally { await browser.close(); await server.close(); }
});

test('operational completion preserves bilingual outcomes and unknown costs across financial event replay', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const locale of ['en', 'zh-CN'] as const) {
      const page = await browser.newPage();
      await page.route('**/*', route => {
        const url = new URL(route.request().url());
        return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
      });
      await page.addInitScript(locale => localStorage.setItem('mtc-locale', locale), locale);
      for (const mode of ['200', '499', '502', 'zero'] as const) {
        await page.goto(`${origin}/e2e/fixtures/request-lifecycle.html?quiet-background-help&operational=${mode}`);
        const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
        const outcome = mode === '499' ? 'cancelled' : mode === '502' ? 'failed' : 'completed';
        const label = mode === '499' ? (locale === 'en' ? 'Client disconnected' : '客户端断开')
          : mode === '502' ? (locale === 'en' ? 'Failed' : '失败') : (locale === 'en' ? 'Completed' : '已完成');
        const reason = mode === '499' ? (locale === 'en' ? 'The client disconnected' : '客户端断开')
          : mode === '502' ? (locale === 'en' ? 'The upstream connection was reset' : '上游连接被重置') : null;
        await row.locator(`[data-outcome="${outcome}"]`).waitFor();
        assert.ok((await row.locator(`[data-outcome="${outcome}"]`).innerText()).startsWith(label));
        const cost = row.locator('.request-cost-cell .request-value-info');
        const recordedCost = await cost.innerText();
        if (mode === 'zero') {
          assert.match(await cost.innerText(), /0/);
          assert.doesNotMatch(await cost.innerText(), /—/);
        } else {
          assert.equal(await cost.innerText(), '—');
          assert.equal(await cost.getAttribute('aria-label'), locale === 'en' ? 'Awaiting settlement' : '待结算');
          assert.match(await row.locator('.request-token-total').innerText(), /—/);
          await cost.focus();
          await page.getByRole('tooltip').filter({ hasText: locale === 'en' ? 'Cost awaits confirmation' : '费用待确认' }).waitFor();
        }
        if (reason) {
          await row.locator('.request-outcome').focus();
          await page.getByRole('tooltip').filter({ hasText: reason }).waitFor();
        }
        await row.locator('.table-action').click();
        const drawer = page.getByRole('dialog', { name: 'model-a' });
        await drawer.locator(`[data-outcome="${outcome}"]`).waitFor();
        if (reason) assert.ok((await drawer.innerText()).includes(reason));
        if (mode !== 'zero') {
          assert.equal(await drawer.getByText(locale === 'en' ? 'Awaiting settlement' : '待结算', { exact: true }).count(), 1);
        }
        const detailCalls = await page.evaluate(() => window.requestLifecycleFixture.detailCalls);
        await page.evaluate(() => window.requestLifecycleFixture.finish());
        await page.waitForFunction(count => window.requestLifecycleFixture.detailCalls > count, detailCalls);
        await drawer.locator(`[data-outcome="${outcome}"]`).waitFor();
        assert.equal(await row.locator(`[data-outcome="${outcome}"]`).count(), 1);
        assert.equal(await cost.innerText(), recordedCost);
        if (reason) assert.ok((await drawer.innerText()).includes(reason));
        assert.doesNotMatch(await drawer.innerText(), /http_499|http_502/, 'duplicate HTTP wrappers stay out of details');
        if (reason) {
          assert.equal(await drawer.locator('.request-status-cause').count(), 1, 'the drawer shows one localized terminal cause');
          assert.ok((await drawer.locator('.request-status-cause').innerText()).includes(reason), 'the visible cause uses localized copy');
          const detailText = await drawer.locator('.request-supplier-detail span').innerText();
          const terminalCode = mode === '499' ? 'client_disconnected' : 'upstream_transport_connection_reset';
          assert.ok(detailText.includes(`${locale === 'en' ? 'Terminal cause code' : '终态原因码'}: ${terminalCode}`), 'the recorded terminal code is labeled');
          assert.ok(detailText.includes(`${locale === 'en' ? 'Recorded status' : '记录状态码'}: ${mode}`), 'the recorded status is labeled');
        }
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('request error details distinguish active delivery from recorded terminal failure', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/request-lifecycle.html`);
    const open = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) }).locator('.table-action');
    await open.waitFor();
    for (const mode of ['delivery', 'terminal', 'unknown'] as const) {
      await page.evaluate(mode => {
        const previous = window.fetch;
        window.fetch = async (input, init) => {
          const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, location.origin);
          if (url.pathname !== '/internal/v1/requests/request-a') return previous(input, init);
          const detail = await (await previous(input, init)).json();
          return new Response(JSON.stringify({ ...detail,
            status_code: mode === 'delivery' ? null : 502,
            completed_at: mode === 'delivery' ? null : 3000,
            error_code: mode === 'delivery' ? 'delivery_started' : mode === 'terminal' ? 'upstream_stream' : null,
            terminal_cause_code: mode === 'terminal' ? 'upstream_transport_connection_reset' : null,
          }));
        };
      }, mode);
      await open.click();
      const drawer = page.getByRole('dialog', { name: 'model-a' });
      await drawer.locator(`[data-outcome="${mode === 'delivery' ? 'delivering' : mode === 'terminal' ? 'interrupted' : 'failed'}"]`).waitFor();
      const text = await drawer.innerText();
      if (mode === 'delivery') {
        assert.match(text, /Awaiting settlement/);
        assert.doesNotMatch(text, /The request failed|delivery_started/);
        assert.equal(await drawer.getByText('Error', { exact: true }).count(), 0, 'a progress marker must not create an error detail row');
      } else {
        const cause = mode === 'terminal' ? 'The upstream connection was reset' : 'This record has no stored cause';
        assert.equal(text.split(cause).length - 1, 1);
        assert.equal(await drawer.locator('.request-status-cause').count(), 1, 'detail shows one recorded cause');
        assert.equal(await drawer.locator('.request-status-cause').innerText(), `Recorded cause: ${cause}`);
        const detailText = await drawer.locator('.request-supplier-detail span').innerText();
        assert.ok(detailText.includes('Recorded status: 502'), 'technical details include the recorded status');
        if (mode === 'terminal') {
          assert.ok(detailText.includes('Error code: upstream_stream'), 'technical details preserve the raw error code');
          assert.ok(detailText.includes('Terminal cause code: upstream_transport_connection_reset'), 'technical details preserve the terminal cause code');
        } else {
          assert.doesNotMatch(detailText, /upstream_transport_connection_reset|upstream_stream/, 'unknown outcomes do not invent technical causes');
        }
        await drawer.locator('.request-outcome').focus();
        const tooltip = page.getByRole('tooltip').filter({ hasText: cause });
        await tooltip.waitFor();
        assert.equal(await tooltip.locator('.request-status-tooltip-reason').innerText(), `Recorded cause: ${cause}`);
        assert.ok((await tooltip.locator('.request-status-tooltip-details dd').allInnerTexts()).includes('502'), 'tooltip technical details include the recorded status');
      }
      await drawer.getByRole('button', { name: 'Close', exact: true }).click();
    }
  } finally { await browser.close(); await server.close(); }
});

test('request detail follows terminal events and fences late responses after selection and scope changes', { timeout: 45_000 }, async (t) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    t.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ hasTouch: true });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/request-lifecycle.html`);
    assert.equal(await page.locator('.request-page-surface').getByRole('button', { name: 'Image requests requiring review', exact: true }).count(), 0,
      'empty image reconciliation management does not label ordinary live requests as abnormal');
    await page.locator('.traffic-heading-actions').getByRole('button', { name: 'Refresh', exact: true }).waitFor();
    const first = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
    await page.getByRole('tooltip').filter({ hasText: 'Background scope help' }).waitFor();
    await first.locator('.table-action').click();
    await page.locator('.drawer [data-outcome="running"]').waitFor();
    await page.evaluate(() => {
      const node = document.createElement('div');
      node.id = 'already-inert-background'; node.inert = true; node.setAttribute('aria-hidden', 'false');
      document.body.append(node);
    });
    await page.waitForFunction(() => document.getElementById('already-inert-background')?.getAttribute('aria-hidden') === 'true');
    assert.equal(await page.locator('.request-compaction').count(), 0, 'missing compaction evidence creates no badge');
    assert.equal(await page.getByRole('tooltip').filter({ hasText: 'Background scope help' }).count(), 0, 'other-scope floating content remains excluded while the drawer is open');
    assert.equal(await page.locator('#background-help').evaluate((element) => !!element.closest('[inert]')), true, 'background controls remain inert');
    await page.locator('.drawer .request-outcome').tap();
    const ownedTooltip = page.getByRole('tooltip').filter({ hasText: 'No terminal outcome is recorded yet' });
    await ownedTooltip.waitFor();
    assert.equal(await ownedTooltip.evaluate((element) => !!element.closest('.drawer-owned-portals') && !element.closest('[inert], [aria-hidden="true"]')), true, 'only the drawer-owned portal remains in the accessible modal subtree');
    await page.locator('.drawer .close').focus();
    await ownedTooltip.waitFor({ state: 'hidden' });
    const status = page.locator('.drawer .request-outcome');
    await status.press('Shift+Tab');
    await page.keyboard.press('Tab');
    assert.equal(await status.evaluate(element => element === document.activeElement), true, 'Tab focuses the request outcome control');
    await ownedTooltip.waitFor();
    assert.equal(await ownedTooltip.evaluate((element) => !!element.closest('.drawer-owned-portals') && !element.closest('[inert], [aria-hidden="true"]')), true, 'the keyboard-triggered tooltip remains in the accessible modal subtree');
    assert.match(await page.locator('.drawer .request-diagnostics').first().innerText(), /Awaiting settlement/);
    const modelDetails = page.locator('.drawer .request-detail-wide .request-metadata-trigger').first();
    await modelDetails.tap();
    const metadata = page.locator('.request-metadata-surface');
    await metadata.waitFor({ state: 'visible' });
    assert.equal(await metadata.evaluate(element => !!element.closest('.drawer-owned-portals') && !element.closest('[inert], [aria-hidden="true"]')), true, 'technical metadata belongs to the current accessible drawer');
    await metadata.getByRole('button').first().focus();
    await page.keyboard.press('Escape');
    await metadata.waitFor({ state: 'detached' });
    assert.equal(await page.locator('.drawer').count(), 1, 'Escape closes the supplemental metadata, not the request drawer');
    const drawerClose = page.locator('.drawer .close');
    const technical = page.getByRole('button', { name: 'Technical details', exact: true });
    await drawerClose.focus();
    await page.keyboard.press('Shift+Tab');
    assert.equal(await technical.evaluate(element => element === document.activeElement), true, 'backward Tab wraps to the last drawer action');
    await page.keyboard.press('Tab');
    assert.equal(await drawerClose.evaluate(element => element === document.activeElement), true, 'forward Tab wraps to the first drawer action');
    await page.evaluate(() => window.requestLifecycleFixture.finish());
    await page.locator('.drawer [data-outcome="completed"]').waitFor();
    assert.equal(await drawerClose.evaluate(element => element === document.activeElement), true, 'terminal re-render and updated close callback do not reset drawer focus');
    await page.locator('.drawer .request-compaction').waitFor();
    assert.equal(await first.locator('.request-compaction').count(), 1, 'SSE and detail use the same explicit compaction evidence');
    await page.locator('.drawer .request-compaction').tap();
    await page.getByRole('tooltip').filter({ hasText: 'The client explicitly marked this request as context compaction.' }).waitFor();
    const liveHelp = page.locator('[role="tooltip"]').filter({ hasText: 'Live-added background help' });
    await page.waitForFunction(() => [...document.querySelectorAll('[role="tooltip"]')].some(element => element.textContent === 'Live-added background help' && !!element.closest('[inert][aria-hidden="true"]')));
    assert.equal(await page.getByRole('tooltip').filter({ hasText: 'Live-added background help' }).count(), 0, 'a newly mounted background portal is excluded while the drawer is open');
    await technical.focus();
    await page.keyboard.press('Enter');
    assert.equal(await technical.getAttribute('aria-expanded'), 'true');
    assert.ok(await page.locator('.request-technical-details pre').count() >= 2, 'explicit technical action retains complete request and response data');
    assert.equal(await page.locator('details.request-technical-details').count(), 0, 'technical data needs no native disclosure triangle');
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 2);
    await page.evaluate(() => { window.requestLifecycleFixture.hold(); window.requestLifecycleFixture.finish(); });
    await page.waitForFunction(() => window.requestLifecycleFixture.held);
    await page.getByRole('button', { name: 'Close', exact: true }).click();
    await page.getByRole('tooltip').filter({ hasText: 'Background scope help' }).waitFor();
    // The live-added tooltip positioned itself while the modal held the scroll
    // lock, so it only reappears after the next position recompute; revealing
    // its trigger is the user action that triggers one.
    await page.getByRole('button', { name: 'Live-added helper', exact: true }).scrollIntoViewIfNeeded();
    await page.getByRole('tooltip').filter({ hasText: 'Live-added background help' }).waitFor();
    assert.equal(await liveHelp.evaluate(element => !!element.closest('[inert], [aria-hidden="true"]')), false, 'new background portal regains its original accessibility on close');
    assert.deepEqual(await page.locator('#already-inert-background').evaluate(element => ({ inert: element instanceof HTMLElement && element.inert, hidden: element.getAttribute('aria-hidden') })), { inert: true, hidden: 'false' }, 'cleanup restores original attributes, not generic accessibility defaults');
    await page.locator('#already-inert-background').evaluate(element => element.remove());
    assert.equal(await page.locator('.drawer-owned-portals').count(), 0, 'closing removes only the owned portal subtree');
    assert.equal(await page.locator('#background-help').evaluate((element) => !!element.closest('[inert], [aria-hidden="true"]')), false, 'closing restores background accessibility');
    await page.locator('tbody tr').filter({ has: page.getByText('model-b', { exact: true }) }).locator('.table-action').click();
    await page.getByRole('dialog', { name: 'model-b' }).waitFor();
    await page.evaluate(() => window.requestLifecycleFixture.release());
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.getByRole('dialog', { name: 'model-b' }).count(), 1, 'late request-a response cannot replace request-b');
    await page.getByRole('button', { name: 'Close', exact: true }).click();
    await first.locator('.table-action').click();
    await page.getByRole('dialog', { name: 'model-a' }).waitFor();
    await page.evaluate(() => { window.requestLifecycleFixture.hold(); window.requestLifecycleFixture.finish(); });
    await page.waitForFunction(() => window.requestLifecycleFixture.held);
    await page.evaluate(() => window.requestLifecycleFixture.switchScope());
    await page.locator('[data-request-fixture-scope="tenant-b"] tbody tr').first().waitFor();
    assert.deepEqual(await page.evaluate(() => window.requestLifecycleFixture.scopeCommits.filter((entry) => entry.scope === 'tenant-b')), [{ scope: 'tenant-b', drawers: 0 }], 'the first new-scope layout commit must not expose old detail before effects clear it');
    await page.evaluate(() => window.requestLifecycleFixture.release());
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.getByRole('dialog').count(), 0, 'late detail cannot reopen across tenant scope');
    await first.locator('.table-action').click();
    await page.getByRole('dialog', { name: 'model-a' }).waitFor();
    assert.equal(await page.locator('.load-more button').count(), 1, 'the old result must have a pagination cursor before replacement');
    await page.evaluate(() => window.requestLifecycleFixture.filter());
    await page.waitForFunction(() => window.requestLifecycleFixture.queryHeld);
    assert.equal(await page.locator('tbody tr').count(), 0, 'old rows are hidden while replacement is pending');
    assert.equal(await page.locator('.load-more button').count(), 0, 'old cursor is not actionable while replacement is pending');
    assert.equal(await page.getByRole('dialog').count(), 0, 'filter replacement closes the old request detail');
    await page.evaluate(() => window.requestLifecycleFixture.failQuery());
    await page.getByRole('alert').waitFor();
    assert.equal(await page.locator('tbody tr').count(), 0, 'a failed replacement must not restore stale rows');
    assert.equal(await page.locator('.load-more button').count(), 0, 'a failed replacement must not restore its cursor');
    assert.equal(await page.getByRole('dialog').count(), 0, 'a failed replacement must not reopen old detail');
    for (const theme of ['dark', 'light']) {
      await page.evaluate((value) => { document.documentElement.dataset.theme = value; }, theme);
      const surface = await page.locator('.request-page-surface').evaluate((element) => ({ border: getComputedStyle(element).borderTopWidth, shadow: getComputedStyle(element).boxShadow }));
      assert.deepEqual(surface, { border: '0px', shadow: 'none' });
    }
    // A directory failure must not become a request-list failure or hide rows.
    // Exercise the actual fetch/catch/render path, not the implementation's helper name.
    const localized = await browser.newPage();
    await localized.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await localized.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/request-lifecycle.html?directory-error`);
    await localized.getByRole('alert').waitFor();
    await localized.locator('tbody tr').first().waitFor();
    const alert = await localized.getByRole('alert').innerText();
    assert.match(alert, /上游目录: HTTP 503/);
    assert.match(alert, /关联请求 ID: 01900000-0000-7000-8000-000000000001/);
    assert.doesNotMatch(alert, /请求列表:|secret-directory-body-canary|request ID:/);
    assert.equal(await localized.locator('tbody tr').count(), 2);
    await localized.locator('tbody tr').first().locator('.table-action').click();
    await localized.getByRole('dialog').waitFor();
    assert.equal(await localized.getByRole('alert').count(), 0, 'the background directory alert must remain isolated by the modal');
    assert.equal(await localized.getByRole('alert', { includeHidden: true }).textContent(), alert, 'opening a successful detail must not relabel or clear the background directory error');
    await localized.getByRole('dialog').getByRole('button', { name: '关闭', exact: true }).click();
    await localized.getByRole('alert').waitFor();
    assert.equal(await localized.getByRole('alert').innerText(), alert, 'closing the modal restores access to the same directory error');
    await localized.close();
  } finally { await browser.close(); await server.close(); }
});


test('supplier cause stays shared through list, keyboard tooltip, detail and terminal refresh in both locales', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const [locale, reason, prefix, close, label] of [
      ['zh-CN', '当前上游账号没有可用套餐', '已记录原因', '关闭', '失败'],
      ['en', 'The upstream account has no active plan', 'Recorded cause', 'Close', 'Failed'],
    ] as const) {
      const action = locale === 'zh-CN' ? '在提供商处开通套餐或更换上游账号' : 'Activate a plan with the provider or switch the upstream account';
      const page = await browser.newPage();
      await page.route('**/*', route => new URL(route.request().url()).origin === origin ? route.continue() : route.abort());
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await page.goto(`${origin}/e2e/fixtures/request-lifecycle.html?supplier-error`);
      await page.setViewportSize({ width: 390, height: 844 });
      // Raw legacy fields stay viewable as one deduplicated technical block.
      const detail = locale === 'zh-CN'
        ? '供应商错误码: no_active_plan · 供应商说明: 当前账号没有可用套餐; provider code: 402; provider message: 当前账号没有可用套餐'
        : 'Provider error code: no_active_plan · Provider message: 当前账号没有可用套餐; provider code: 402; provider message: 当前账号没有可用套餐';
      const hint = `${prefix}: ${reason} · ${action} · ${detail}`;
      const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
      await row.locator('[data-outcome="failed"]').waitFor();
      assert.equal(await row.locator('.request-outcome').getAttribute('aria-label'), `${label} 402`, 'the trigger stays concise; the full explanation arrives through the tooltip description');
      assert.equal((await row.innerText()).split(reason).length - 1, 0);
      await row.locator('.request-outcome').scrollIntoViewIfNeeded();
      await row.locator('.table-action').hover();
      await page.evaluate(`(() => {
        const started = performance.now();
        const events = [];
        const record = (event) => {
          if (events.length >= 80) return;
          const target = event.target;
          events.push({
            elapsed: Math.round(performance.now() - started),
            type: event.type,
            key: event instanceof KeyboardEvent ? event.key : undefined,
            target: target instanceof HTMLElement ? target.className : String(target),
            active: document.activeElement instanceof HTMLElement ? document.activeElement.className : null,
          });
        };
        for (const type of ['focusin', 'focusout', 'keydown', 'keyup', 'pointerenter', 'pointerleave']) {
          document.addEventListener(type, record, true);
        }
        window.supplierTooltipEvents = events;
      })()`);
      await row.locator('.request-outcome').press('Shift+Tab');
      await page.keyboard.press('Tab');
      assert.equal(await row.locator('.request-outcome').evaluate(element => element === document.activeElement), true, 'keyboard navigation focuses the list status');
      const tooltip = page.getByRole('tooltip').filter({ hasText: reason });
      let observed: unknown;
      try {
        const handle = await page.waitForFunction(`(() => {
          const expectedParts = ${JSON.stringify([`${prefix}: ${reason}`, action, '402'])};
          const active = document.activeElement;
          if (!(active instanceof HTMLElement)) return false;
          const described = (active.getAttribute('aria-describedby') || '').split(/\\s+/);
          for (const node of document.querySelectorAll('[role="tooltip"]')) {
            if (!(node instanceof HTMLElement) || described.indexOf(node.id) === -1) continue;
            const style = getComputedStyle(node);
            const rect = node.getBoundingClientRect();
            if (style.display === 'none' || style.visibility === 'hidden' || rect.width === 0 || rect.height === 0) continue;
            if (expectedParts.every((part) => node.innerText.includes(part))) return node.innerText;
          }
          return false;
        })()`);
        observed = await handle.jsonValue();
      } catch (error) {
        const diagnostics = await page.evaluate(`(() => {
          const active = document.activeElement;
          return {
            focus: active instanceof HTMLElement ? active.className : String(active),
            focusRect: active instanceof HTMLElement ? active.getBoundingClientRect().toJSON() : null,
            viewport: { width: innerWidth, height: innerHeight, scrollX, scrollY },
            events: window.supplierTooltipEvents,
            tooltips: Array.from(document.querySelectorAll('[role="tooltip"]')).map((node) => {
              const style = getComputedStyle(node);
              const rect = node.getBoundingClientRect();
              return {
                id: node.id,
                display: style.display,
                visibility: style.visibility,
                width: Math.round(rect.width),
                height: Math.round(rect.height),
                text: node.textContent,
                innerText: node.innerText,
                described: active instanceof HTMLElement && (active.getAttribute('aria-describedby') || '').split(/\\s+/).indexOf(node.id) !== -1,
              };
            }),
          };
        })()`);
        const artifactRoot = fileURLToPath(new URL('../e2e-artifacts/request-diagnostics/', import.meta.url));
        await mkdir(artifactRoot, { recursive: true });
        await writeFile(`${artifactRoot}/supplier-error-${locale}-tooltip-failure.json`, JSON.stringify(diagnostics, null, 2));
        await page.screenshot({ path: `${artifactRoot}/supplier-error-${locale}-tooltip-failure.png`, fullPage: true });
        throw new Error(`keyboard tooltip diagnostics: ${JSON.stringify(diagnostics)}`, { cause: error });
      }
      assert.ok(typeof observed === 'string', 'the atomic keyboard tooltip observation is its visible text');
      for (const part of [`${prefix}: ${reason}`, action, locale === 'zh-CN' ? '技术细节' : 'Technical details', '402']) {
        assert.ok(observed.includes(part), `keyboard tooltip includes ${part}`);
      }
      assert.match(observed, new RegExp(`^${prefix}: ${reason}`), 'the tooltip leads with the reason');
      assert.ok(observed.includes('input.tools'), 'provider parameter is available in the summary');
      assert.ok(!observed.includes('unmapped-provider-field'), 'full provider JSON stays out of row tooltips');
      assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 0, 'list reason and keyboard tooltip need no detail fetch');
      await row.locator('.table-action').click();
      const drawer = page.getByRole('dialog', { name: 'model-a' });
      const visibleCause = drawer.locator('.request-status-cause').and(drawer.getByText(`${prefix}: ${reason}`, { exact: true }));
      await drawer.locator('.close').focus();
      await tooltip.waitFor({ state: 'hidden' });
      await visibleCause.waitFor();
      assert.equal(await visibleCause.count(), 1);
      assert.equal((await drawer.innerText()).split(reason).length - 1, 1);
      const supplierDetailText = await drawer.locator('.request-supplier-detail span').innerText();
      for (const part of locale === 'zh-CN' ? ['供应商错误码: no_active_plan', '供应商说明: 当前账号没有可用套餐; provider code: 402'] : ['Provider error code: no_active_plan', 'Provider message: 当前账号没有可用套餐; provider code: 402']) {
        assert.ok(supplierDetailText.includes(part), `technical block includes ${part}`);
      }
      assert.equal(await drawer.locator('.request-supplier-detail').evaluate(element => element.scrollWidth <= element.clientWidth + 1), true, 'provider details wrap on narrow screens');
      assert.equal(await drawer.locator('.request-outcome small').count(), 1, 'status appears once');
      const payload = drawer.locator('.request-provider-payload');
      assert.equal(await payload.getAttribute('open'), null, 'complete provider JSON is an explicit disclosure');
      await payload.locator('summary').click();
      assert.deepEqual(JSON.parse(await payload.locator('pre').innerText()), { error: { param: 'input.tools', vendor_extra: ['unmapped-provider-field', 17] } });
      const artifactRoot = fileURLToPath(new URL('../e2e-artifacts/request-diagnostics/', import.meta.url));
      await mkdir(artifactRoot, { recursive: true });
      await page.screenshot({ path: `${artifactRoot}/supplier-error-${locale}-narrow.png`, fullPage: true });
      assert.doesNotMatch(await drawer.innerText(), /http_402|请求失败|The request failed/);
      await drawer.locator('.request-outcome').scrollIntoViewIfNeeded();
      await drawer.locator('.request-outcome').press('Shift+Tab');
      await page.keyboard.press('Tab');
      assert.equal(await drawer.locator('.request-outcome').evaluate(element => element === document.activeElement), true, 'keyboard navigation focuses the detail status');
      await tooltip.waitFor();
      const drawerTooltipText = await tooltip.innerText();
      for (const part of [`${prefix}: ${reason}`, action, '402']) assert.ok(drawerTooltipText.includes(part), `detail tooltip includes ${part}`);
      assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 1);
      await page.evaluate(() => window.requestLifecycleFixture.finish());
      await page.waitForFunction(() => window.requestLifecycleFixture.detailCalls === 2);
      await drawer.locator('.close').focus();
      await tooltip.waitFor({ state: 'hidden' });
      await visibleCause.waitFor();
      assert.equal(await visibleCause.count(), 1);
      assert.equal(await row.locator('.request-outcome').getAttribute('aria-label'), `${label} 402`, 'enriched event preserves the list cause after detail refresh');
      assert.equal((await row.innerText()).split(reason).length - 1, 0);
      assert.equal((await drawer.innerText()).split(reason).length - 1, 1);
      await drawer.locator('.close').focus();
      await drawer.locator('.request-outcome').scrollIntoViewIfNeeded();
      await drawer.locator('.request-outcome').press('Shift+Tab');
      await page.keyboard.press('Tab');
      assert.equal(await drawer.locator('.request-outcome').evaluate(element => element === document.activeElement), true);
      await tooltip.waitFor();
      for (const part of [`${prefix}: ${reason}`, action]) assert.ok((await tooltip.innerText()).includes(part));
      assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), 2, 'status interaction adds no fetch beyond existing terminal refresh');
      await drawer.getByRole('button', { name: close, exact: true }).click();
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});

test('typed failure diagnostic replaces the repeated unknown cause in list and detail', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const [locale, param, reason, prefix, close, label] of [
      ['zh-CN', 'downstream', '上游已经开始返回，客户端在收完之前断开', '已记录原因', '关闭', '失败'],
      ['zh-CN', 'supplier', '上游服务在响应开始时返回了错误状态', '已记录原因', '关闭', '失败'],
      ['en', 'downstream', 'The upstream had started returning, and the client disconnected before the response finished', 'Recorded cause', 'Close', 'Failed'],
      ['en', 'supplier', 'The upstream service returned an error status at the start of its response', 'Recorded cause', 'Close', 'Failed'],
    ] as const) {
      const page = await browser.newPage();
      await page.route('**/*', route => new URL(route.request().url()).origin === origin ? route.continue() : route.abort());
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await page.goto(`${origin}/e2e/fixtures/request-lifecycle.html?failure-diagnostic=${param}`);
      await page.setViewportSize({ width: 390, height: 844 });
      const hint = `${prefix}: ${reason}`;
      const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
      await row.locator('[data-outcome="failed"]').waitFor();
      assert.equal(await row.locator('.request-outcome').getAttribute('aria-label'), `${label} 499`, 'the trigger stays concise; the typed explanation arrives through the tooltip description');
      assert.doesNotMatch(await row.innerText(), /client_disconnected|upstream_http_status|未知（未记录具体原因）|Unknown \(no specific cause recorded\)/);
      await row.locator('.table-action').click();
      const drawer = page.getByRole('dialog', { name: 'model-a' });
      const visibleCause = drawer.locator('.request-status-cause').and(drawer.getByText(hint, { exact: true }));
      await visibleCause.waitFor();
      assert.equal(await visibleCause.count(), 1, 'list and detail reuse the same typed explanation');
      const drawerText = await drawer.innerText();
      assert.doesNotMatch(drawerText, /未知（未记录具体原因）|Unknown \(no specific cause recorded\)/);
      for (const [term, value] of [[locale === 'zh-CN' ? '失败阶段' : 'Failure stage', 'client_disconnected'], [locale === 'zh-CN' ? '失败阶段' : 'Failure stage', 'upstream_http_status']] as const) {
        if (drawerText.includes(value)) assert.ok(drawerText.includes(term), `${value} only appears under its ${term} label`);
      }
      assert.doesNotMatch(drawerText, /http_499/, 'an http_NNN wrapper duplicating the recorded status is omitted');
      const artifactRoot = fileURLToPath(new URL('../e2e-artifacts/request-diagnostics/', import.meta.url));
      await mkdir(artifactRoot, { recursive: true });
      await page.screenshot({ path: `${artifactRoot}/failure-diagnostic-${param}-${locale}-detail.png`, fullPage: true });
      await drawer.getByRole('button', { name: close, exact: true }).click();
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});


test('manual refresh updates the selected drawer and row from the same observation without closing it', { timeout: 45_000 }, async context => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/request-lifecycle.html?quiet-background-help&operational=zero`);
    const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
    await row.locator('.table-action').click();
    await page.locator('.drawer').waitFor();
    const detailCalls = await page.evaluate(() => window.requestLifecycleFixture.detailCalls);
    await page.evaluate(() => window.requestLifecycleFixture.observe());
    await page.locator('.drawer').getByRole('button', { name: 'Refresh', exact: true }).click();
    await row.getByText('Late recorded session', { exact: true }).waitFor();
    await page.locator('.drawer').getByText('Late recorded session', { exact: true }).waitFor();
    assert.equal(await page.locator('.drawer').count(), 1);
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.detailCalls), detailCalls,
      'refresh reuses the loaded detail body rather than reopening the drawer');
  } finally { await browser.close(); await server.close(); }
});


test('request read freshness advances only for successful current result reads', { timeout: 45_000 }, async context => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => { localStorage.setItem('mtc-locale', 'en'); Date.now = () => 2_000_000_000_000; });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/request-lifecycle.html?quiet-background-help&operational=zero`);
    const freshness = page.locator('[data-request-read-freshness] time');
    await freshness.waitFor();
    const initial = await freshness.getAttribute('datetime');
    assert.equal(initial, new Date(2_000_000_000_000).toISOString());
    await page.evaluate(() => { Date.now = () => 2_000_000_010_000; window.requestLifecycleFixture.finish(); });
    await page.locator('[data-request-fixture-revision="1"]').waitFor();
    assert.equal(await freshness.getAttribute('datetime'), initial, 'SSE observation is not an authoritative list read');
    await page.locator('.traffic-heading-actions').getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(() => document.querySelector('[data-request-read-freshness] time')?.getAttribute('datetime') === new Date(2_000_000_010_000).toISOString());
    const refreshed = await freshness.getAttribute('datetime');
    const beforeOlder = await page.evaluate(() => window.requestLifecycleFixture.queryCalls);
    await page.evaluate(() => { Date.now = () => 2_000_000_015_000; });
    await page.getByRole('button', { name: 'Load older requests', exact: true }).click();
    await page.waitForFunction(baseline => window.requestLifecycleFixture.queryCalls > baseline
      && document.querySelector('.request-page-surface')?.getAttribute('aria-busy') === 'false', beforeOlder);
    assert.equal(await freshness.getAttribute('datetime'), refreshed, 'a successful historical page is not a first-page read');
    const row = page.locator('tbody tr').filter({ has: page.getByText('model-a', { exact: true }) });
    await row.locator('.table-action').click();
    await page.locator('.drawer').waitFor();
    await page.evaluate(() => { Date.now = () => 2_000_000_020_000; window.requestLifecycleFixture.failNextQuery(); });
    await page.locator('.drawer').getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.getByRole('alert').filter({ hasText: 'HTTP 503' }).waitFor();
    assert.equal(await freshness.getAttribute('datetime'), refreshed, 'failed refresh retains the last successful read');
    assert.equal(await row.count(), 1);
    assert.equal(await page.locator('.drawer').count(), 1, 'failed refresh preserves the selected detail');
    await page.evaluate(() => window.requestLifecycleFixture.filter());
    await page.waitForFunction(() => window.requestLifecycleFixture.queryHeld);
    assert.equal(await freshness.count(), 0, 'a new pending filter cannot reuse the old filter read time');
    await page.evaluate(() => window.requestLifecycleFixture.failQuery());
    await page.getByRole('alert').filter({ hasText: 'HTTP 503' }).waitFor();
    assert.equal(await freshness.count(), 0, 'a failed first read has no successful time for the new filter');
    const filteredQueries = await page.evaluate(() => window.requestLifecycleFixture.queryCalls);
    await page.evaluate(() => { Date.now = () => 2_000_000_030_000; window.requestLifecycleFixture.finish(); });
    await page.getByRole('button', { name: 'Refresh filtered results', exact: true }).waitFor();
    assert.equal(await freshness.count(), 0, 'SSE cannot establish the new filter first-page read time');
    assert.equal(await page.evaluate(() => window.requestLifecycleFixture.queryCalls), filteredQueries);
    await page.getByRole('button', { name: 'Refresh filtered results', exact: true }).click();
    await page.waitForFunction(() => document.querySelector('[data-request-read-freshness] time')?.getAttribute('datetime') === new Date(2_000_000_030_000).toISOString());
  } finally { await browser.close(); await server.close(); }
});


test('one request retains terminal usage, session, exit and TPS across sparse events and a late REST response', { timeout: 45_000 }, async context => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/request-lifecycle.html?quiet-background-help&same-id-observation`);
    const row = page.locator('tr[data-request-id="request-a"]');
    await row.locator('[data-outcome="running"]').waitFor();
    assert.match(await row.locator('[data-rate="generation"]').innerText(), /Generation TPS\s+—/);
    await row.locator('.request-session-cell').filter({ hasText: 'Recorded session' }).waitFor();
    assert.equal(await row.locator('.request-egress-line').innerText(), 'Recorded exit');
    await page.evaluate(() => window.requestLifecycleFixture.hold());
    await row.locator('.table-action').click();
    await page.waitForFunction(() => window.requestLifecycleFixture.held);
    await page.evaluate(() => window.requestLifecycleFixture.recordedEvent('finished'));
    const drawer = page.getByRole('dialog', { name: 'model-a' });
    await drawer.locator('[data-outcome="completed"]').waitFor();
    async function fields(surface: Locator) {
      return {
        status: await surface.locator('.request-outcome').innerText(),
        tokens: await surface.locator('.request-token-total').getAttribute('aria-label'),
        session: await surface.locator('.request-session-cell, .request-detail-session').innerText(),
        exit: await surface.locator('.request-egress-line').innerText(),
        generation: await surface.locator('[data-rate="generation"]').innerText(),
        average: await surface.locator('[data-rate="average"]').innerText(),
      };
    }
    const terminalRow = await fields(row);
    const terminalDrawer = await fields(drawer);
    for (const value of [terminalRow, terminalDrawer]) {
      assert.match(value.status, /Completed.*200/s);
      assert.match(value.tokens ?? '', /Input tokens: 100.*Output tokens: 20/s);
      assert.match(value.session, /Recorded session/);
      assert.equal(value.exit, 'Recorded exit');
      assert.match(value.generation, /Generation TPS\s+20(?:\.0+)?$/);
      assert.match(value.average, /Average TPS\s+10(?:\.0+)?$/);
    }
    async function flushPublishedRender() {
      await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    }
    for (const kind of ['started', 'archive_bound'] as const) {
      await page.evaluate(kind => window.requestLifecycleFixture.recordedEvent(kind), kind);
      await page.locator(`[data-request-fixture-revision="${kind === 'started' ? 2 : 3}"]`).waitFor();
      await flushPublishedRender();
      assert.deepEqual(await fields(row), terminalRow, `${kind} cannot regress the same terminal row`);
      assert.deepEqual(await fields(drawer), terminalDrawer, `${kind} cannot erase the opened detail`);
    }
    await page.evaluate(() => window.requestLifecycleFixture.release());
    await page.waitForFunction(() => !window.requestLifecycleFixture.held);
    await flushPublishedRender();
    assert.deepEqual(await fields(row), terminalRow, 'the late active REST snapshot cannot regress the terminal row');
    assert.deepEqual(await fields(drawer), terminalDrawer, 'the late active REST snapshot cannot replace the current detail');
    const reads = await page.evaluate(() => window.requestLifecycleFixture.observationReads);
    assert.ok(reads.some(read => read.requestId === null), 'the initial list uses REST');
    assert.ok(reads.filter(read => read.requestId === 'request-a').length >= 2, 'the held old detail and terminal detail both reached the real page reader');
    assert.ok(reads.every(read => read.tenant === 'tenant-a' && read.authorization === 'Bearer fixture-token' && (read.requestId === null || read.requestId === 'request-a')), 'every list/detail read keeps the same synthetic tenant, identity and request');
    assert.equal(await drawer.locator('.request-technical-details').count(), 0, 'the flow never opens request or response bodies');
  } finally { await browser.close(); await server.close(); }
});
