import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { readWindowedTableColumn, revealWindowedTableRow } from './support/windowed-table.js';
import { chromium, type Page, type Route } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { fixtureOrigin } from './support/fixture-origin.js';

const getOrigin = fixtureOrigin(['self-request-refresh', 'self-operator-refresh-isolation']);

function openFixture(context: TestContext) {
  const launch = chromium.launch({ headless: true });
  context.after(() => launch.then(browser => browser.close(), () => {}));
  return Promise.all([getOrigin(), launch]);
}

const key = (alias: string, generation: number) => ({
  key_id: `key-${alias.toLowerCase()}`, alias, currency: 'USD', credential_generation: generation, created_at: 1,
  available_balance: '100', policy: { enforcement_mode: 'prepaid', requests_per_minute: 60, tokens_per_minute: 6000, max_concurrency: 4, daily_budget: null, weekly_budget: null, lifetime_budget: null },
});
const stats = (key_id: string) => ({ key_id, summary: { total_requests: 51, successful_requests: 51, failed_requests: 0, input_tokens: 51, output_tokens: 51, total_cost: '0', costs: [] }, by_model: [], by_day: [], errors: [] });
const request = (request_id: string, created_at: number, model = request_id) => ({
  request_id, created_at, completed_at: created_at + 1, protocol: 'openai', model, status_code: 200, duration_ms: 1,
  input_tokens: 1, output_tokens: 1, cost: '0', error_code: null, currency: 'USD', archive_state: 'complete', usage_basis: 'provider_reported',
});
const firstPage = Array.from({ length: 50 }, (_, index) => ({
  ...request(`second-${String(index).padStart(2, '0')}`, 1_000 - index),
  ...(index === 0 ? { session_context: { association: 'confirmed', session_id: 'self-linked', session_name: 'Linked' } } : {}),
}));

function deferredRoute() {
  let resolve!: (route: Route) => void;
  const promise = new Promise<Route>((done) => { resolve = done; });
  return { promise, resolve };
}

async function visibility(page: Page, hidden: boolean) {
  const changed = await page.evaluate(value => {
    Object.defineProperty(document, 'hidden', { configurable: true, value });
    const at = performance.now();
    document.dispatchEvent(new Event('visibilitychange'));
    return at;
  }, hidden);
  await page.locator(`[role="status"][data-refresh-state="${hidden ? 'paused' : 'polling'}"]`).waitFor();
  return changed;
}

async function resumePolling(page: Page) {
  const visibleAt = await visibility(page, false);
  // The polling status commits before the passive effect arms its interval.
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  await page.clock.fastForward(5_000);
  return visibleAt;
}

// Observe starts synchronously, before Playwright's route event can cross the
// process boundary. Never retain credentials or bodies or change the response.
async function observePolls(page: Page) {
  const monitor = await page.evaluateHandle(() => {
    const original = window.fetch;
    const starts: { hidden: boolean; at: number }[] = [];
    window.fetch = (input, init) => {
      const url = new URL(input instanceof Request ? input.url : String(input), location.href);
      if (url.pathname === '/self/v1/requests') starts.push({ hidden: document.hidden, at: performance.now() });
      return original(input, init);
    };
    return { original, starts };
  });
  return {
    starts: () => monitor.evaluate(state => state.starts),
    stop: async () => {
      await monitor.evaluate(state => { window.fetch = state.original; });
      await monitor.dispose();
    },
  };
}

async function verifySelfThread(page: Page) {
  const threadId = '12345678-1234-4123-8123-123456789AbC';
  const latest = { request_id: 'cccccccc-cccc-4ccc-8ccc-cccccccccccc', session_id: '11111111-1111-4111-8111-111111111111', created_at: 1000 };
  const older = { request_id: 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', session_id: '22222222-2222-4222-8222-222222222222', created_at: 1000 };
  const bodies: string[] = [];
  const violations: string[] = [];
  const pages: string[] = [];
  let usageReads = 0;
  await page.route('**/internal/**', route => { violations.push('management request'); return route.abort(); });
  await page.route('**/self/v1/**', route => {
    const request = route.request();
    if (request.headers().authorization !== 'Bearer second') violations.push('incorrect credential');
    const url = new URL(request.url());
    if (url.pathname === '/self/v1/sessions/resolve') {
      if (request.method() !== 'POST' || url.search || request.postData() !== JSON.stringify({ explicit_session_ids: [threadId] })) {
        violations.push('unexpected resolve parameters');
      }
      usageReads++;
      if (usageReads <= 2) return route.fulfill({ status: usageReads === 1 ? 504 : 503, json: {} });
      const allUnknown = usageReads === 4;
      return route.fulfill({ json: { sessions: [], thread_usage: [{
        key_id: 'key-second credential', explicit_session_id: threadId, clusters: 2, observed_requests: usageReads === 3 ? 3 : 2,
        ...(allUnknown
          ? { requests: 0, failed_unknown_requests: 2, input_tokens: 0, output_tokens: 0,
            cached_input_tokens: 0, cache_write_tokens: 0, last_activity_at: null }
          : { requests: 1, failed_unknown_requests: 1, input_tokens: 42, output_tokens: 12,
            cached_input_tokens: 30, cache_write_tokens: 3, last_activity_at: 1000 }),
      }] } });
    }
    if (url.pathname === '/self/v1/sessions/history') {
      if (request.method() !== 'GET') violations.push('unexpected history method');
      pages.push(url.search);
      const more = url.searchParams.has('before_id');
      const row = more ? older : latest;
      return route.fulfill({ json: {
        requests: [{ ...row, session_context: { association: 'confirmed', session_id: row.session_id,
          captured: { thread_id: threadId, source: 'header:thread-id' } } }],
        next_cursor: more ? null : { before_id: row.request_id, before_created_at: row.created_at },
      } });
    }
    if (url.pathname.endsWith('/semantic-view')) {
      bodies.push(url.pathname + url.search);
      return route.fulfill({ json: { status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
        coverage: { observed_terminal: false, projection_state: 'pending', gaps: [], omissions: [] } } });
    }
    return route.fallback();
  });
  const region = page.locator('.self-sessions .session-detail-region');
  await page.getByLabel('MTC session ID or session name', { exact: true }).fill(threadId);
  const semanticPath = (row: typeof latest) => `/self/v1/sessions/${row.session_id}/requests/${row.request_id}/semantic-view`;
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === semanticPath(latest)),
    page.getByRole('button', { name: 'Look up thread ID', exact: true }).click(),
  ]);
  await region.getByText(/^Requests listed: 1\./).waitFor();
  await region.getByText('The thread usage query timed out.', { exact: true }).waitFor();
  assert.equal(await region.getByText(/^Confirmed thread tokens:/).count(), 0);
  await region.getByRole('button', { name: 'Load earlier requests', exact: true }).click();
  await region.getByText(/^Requests listed: 2\./).waitFor();
  const query = `?explicit_session_id=${threadId}&limit=100`;
  assert.deepEqual(pages, [query, `${query}&before_created_at=1000&before_id=${latest.request_id}`]);
  assert.equal(await region.getByText(/^Request history and session totals are out of sync/).count(), 0);
  assert.deepEqual(bodies, [semanticPath(latest)], 'paging only loads the index, not other request bodies');
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === semanticPath(older)),
    region.getByRole('button', { name: 'Previous request', exact: true }).click(),
  ]);
  assert.deepEqual(bodies, [semanticPath(latest), semanticPath(older)]);
  const retryUsage = region.getByRole('button', { name: 'Retry usage', exact: true });
  await retryUsage.click();
  await region.getByText('Could not load thread usage.', { exact: true }).waitFor();
  await retryUsage.click();
  await region.getByText('Confirmed thread tokens: 54', { exact: true }).waitFor();
  await region.getByText('2 MTC sessions · Linked: 3 · Counted: 1', { exact: true }).waitFor();
  await region.getByText('Failed requests with unknown usage: 1. Excluded from the total.', { exact: true }).waitFor();
  await region.getByText('Other requests not yet counted: 1.', { exact: true }).waitFor();
  assert.equal(await region.getByText(/^History or usage may be incomplete/).isVisible(), true);
  assert.equal(usageReads, 3);
  assert.equal(pages.length, 2);
  assert.deepEqual(bodies, [semanticPath(latest), semanticPath(older)]);
  assert.equal(await region.locator('.session-detail select').inputValue(), older.request_id);
  const refreshThread = region.getByRole('button', { name: 'Refresh thread', exact: true });
  await refreshThread.click();
  await region.getByText('Failed requests with unknown usage: 2. Excluded from the total.', { exact: true }).waitFor();
  await region.getByText('Thread usage is unavailable. This does not mean zero usage.', { exact: true }).waitFor();
  assert.equal(await region.getByText(/^Confirmed thread tokens:/).count(), 0);
  assert.equal(await region.getByText(/^Other requests not yet counted:/).count(), 0);
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === semanticPath(latest)),
    refreshThread.click(),
  ]);
  await region.getByText('2 MTC sessions · Linked: 2 · Counted: 1', { exact: true }).waitFor();
  await region.getByText('Confirmed thread tokens: 54', { exact: true }).waitFor();
  assert.equal(await region.getByText(/^Other requests not yet counted:/).count(), 0);
  assert.equal(await region.getByText(/^History or usage may be incomplete/).count(), 0);
  await region.getByRole('button', { name: 'Load earlier requests', exact: true }).click();
  await region.getByText(/^Requests listed: 2\./).waitFor();
  assert.equal(await region.getByText(/^Request history and session totals are out of sync/).count(), 0);
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === semanticPath(older)),
    region.getByRole('button', { name: 'Previous request', exact: true }).click(),
  ]);
  await page.evaluate(path => {
    const original = window.fetch;
    window.fetch = async (input, init) => {
      if (String(input) !== path) return original(input, init);
      window.fetch = original;
      init?.signal?.addEventListener('abort', () => { document.body.dataset.threadAborted = 'true'; });
      document.body.dataset.threadPending = 'true';
      await new Promise<void>(resolve => window.addEventListener('release-thread', () => resolve(), { once: true }));
      return Response.json({ status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
        coverage: { observed_terminal: false, projection_state: 'pending', gaps: [], omissions: [] } });
    };
  }, semanticPath(latest));
  await region.getByRole('button', { name: 'Next request', exact: true }).click();
  await page.locator('body[data-thread-pending]').waitFor();
  await page.getByRole('button', { name: 'Clear credential', exact: true }).click();
  await page.locator('body[data-thread-aborted]').waitFor();
  await page.evaluate(() => window.dispatchEvent(new Event('release-thread')));
  await page.getByLabel('Client credential', { exact: true }).waitFor();
  assert.equal(await page.getByText(threadId, { exact: true }).count(), 0);
  assert.deepEqual(violations, []);
}

test('self request polling is accessible, identity-safe, visibility-aware, and history-stable', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const started = performance.now();
  const checkpoint = (phase: string) => context.diagnostic(`self refresh: ${phase} +${Math.round(performance.now() - started)}ms`);
  let heldFirstRequest: Route | undefined;
  const heldHistoryRefresh = deferredRoute();
  let listReads = 0;
  let historyRefresh = false;
  await openFixture(context).then(async ([origin, browser]) => {
    const page = await browser.newPage();
    await page.clock.install();
    const sessionReads: string[] = [];
    await page.route('**/internal/**', route => { sessionReads.push('unexpected operator read'); return route.abort(); });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.route('**/self/v1/**', async route => {
      const url = new URL(route.request().url());
      const authorization = route.request().headers().authorization ?? '';
      const first = authorization === 'Bearer first';
      if (url.pathname.endsWith('/key')) return route.fulfill({ json: first ? key('First credential', 1) : key('Second credential', 2) });
      if (url.pathname.endsWith('/stats')) return route.fulfill({ json: stats(first ? 'key-first credential' : 'key-second credential') });
      if (url.pathname.endsWith('/sessions')) return route.fulfill({ json: { generated_at: 1, sessions: [], next_cursor: null } });
      if (url.pathname.endsWith('/semantic-view')) {
        sessionReads.push(authorization === 'Bearer second' ? url.pathname + url.search : 'wrong credential');
        return route.fulfill({ json: { status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
          coverage: { observed_terminal: false, projection_state: 'pending', gaps: [], omissions: [] } } });
      }
      if (!url.pathname.endsWith('/requests')) return route.fulfill({ json: [] });
      if (first) { heldFirstRequest = route; return; }
      listReads += 1;
      if (url.searchParams.has('before_id')) return route.fulfill({ json: [request('older-second', 900)] });
      if (historyRefresh) return heldHistoryRefresh.resolve(route);
      return route.fulfill({ json: firstPage });
    });
    await page.goto(`${origin}/e2e/fixtures/self-request-refresh.html`);
    const credential = page.getByLabel('Client credential', { exact: true });
    await credential.fill('first');
    // Keep the clipboard mock in the browser realm without Node-side
    // transpilation of its accessor and async method.
    await page.evaluate(`(() => {
      let writes = 0;
      Object.defineProperty(window, 'fixtureCopyWrites', { get: () => writes });
      Object.defineProperty(navigator, 'clipboard', { configurable: true, value: {
        writeText: async () => { writes += 1; throw new DOMException('Clipboard denied', 'NotAllowedError'); },
      } });
    })()`);
    await page.getByRole('button', { name: 'Copy credential', exact: true }).click();
    const copyFailure = page.getByRole('status').filter({ hasText: /^Request failed$/ });
    await copyFailure.waitFor({ state: 'visible' });
    assert.equal(await copyFailure.getAttribute('aria-live'), 'polite');
    assert.equal(await page.evaluate(() => (window as Window & { fixtureCopyWrites?: number }).fixtureCopyWrites), 1, 'clipboard refusal does not repeat the secret write');
    assert.equal(await copyFailure.textContent(), 'Request failed', 'visible copy feedback never includes the credential');
    await page.getByRole('button', { name: 'Continue', exact: true }).click();
    await page.getByRole('button', { name: 'Clear credential', exact: true }).click();
    await credential.fill('second');
    await page.getByRole('button', { name: 'Continue', exact: true }).click();
    await page.locator('.request-model-cell code').filter({ hasText: /^second-00$/ }).waitFor();
    if (heldFirstRequest) await heldFirstRequest.fulfill({ json: [request('old-first-response', 3_000)] }).catch(() => undefined);
    assert.equal(await page.getByText('old-first-response', { exact: true }).count(), 0, 'an aborted first credential response cannot populate the second credential page');

    const cadence = page.getByRole('slider', { name: 'Refresh cadence', exact: true });
    const waitForCadenceText = async (expected: string) => {
      await page.waitForFunction(({ expected }) => document.querySelector<HTMLInputElement>('input[type="range"][aria-label="Refresh cadence"]')?.getAttribute('aria-valuetext') === expected, { expected });
      assert.equal(await cadence.getAttribute('aria-valuetext'), expected);
    };
    assert.equal(await cadence.inputValue(), '1', 'the default cadence is five seconds');
    assert.deepEqual(await page.locator('.request-refresh-ticks span').allTextContents(), ['Manual', '5s', '30s', '1m', '5m']);
    await cadence.press('Home');
    assert.equal(await cadence.inputValue(), '0');
    await waitForCadenceText('Manual');
    assert.deepEqual(sessionReads, []);
    await page.getByRole('button', { name: 'Conversation history', exact: true }).click();
    const contextDrawer = page.getByRole('dialog', { name: 'Conversation history' });
    await contextDrawer.getByText('The semantic record is not fully published.', { exact: true }).waitFor();
    assert.deepEqual(sessionReads, ['/self/v1/sessions/self-linked/requests/second-00/semantic-view']);
    await contextDrawer.getByRole('button', { name: 'Close', exact: true }).click();
    await cadence.press('ArrowRight');
    assert.equal(await cadence.inputValue(), '1');

    // Advance the application's interval, not the Node deadline.
    checkpoint('identity and drawer');
    const beforeHidden = listReads;
    const polls = await observePolls(page);
    await visibility(page, true);
    await page.clock.fastForward(5_200);
    assert.deepEqual(await polls.starts(), []);
    assert.equal(listReads, beforeHidden, 'hidden pages do not poll');
    const [, visibleAt] = await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === '/self/v1/requests' && response.ok(), { timeout: 7_000 }),
      resumePolling(page),
    ]);
    const starts = await polls.starts();
    assert.equal(starts.length, 1);
    assert.ok(!starts[0]!.hidden && starts[0]!.at >= visibleAt && starts[0]!.at - visibleAt <= 7_000,
      'resume stays within the original browser-time budget');
    await polls.stop();
    assert.equal(listReads, beforeHidden + 1, 'visible pages resume polling once');
    checkpoint('visibility and resumed GET');

    await cadence.press('Home');
    await waitForCadenceText('Manual');
    await page.getByRole('button', { name: 'Load older requests', exact: true }).click();
    await revealWindowedTableRow(page.locator('.request-table'), page.locator('.request-model-cell code').filter({ hasText: /^older-second$/ }));
    await page.locator('.request-model-cell code').filter({ hasText: /^older-second$/ }).waitFor();
    const table = page.locator('.request-table');
    const loaded = await readWindowedTableColumn(table, '.request-id-control.compact code');
    assert.deepEqual(loaded, [...firstPage.map(row => row.request_id), 'older-second']);
    historyRefresh = true;
    const refreshStarted = page.waitForRequest(request => new URL(request.url()).pathname === '/self/v1/requests', { timeout: 5_000 });
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await refreshStarted;
    await page.locator('[role="status"][data-refresh-state="refreshing"]').waitFor();
    const historyRoute = await heldHistoryRefresh.promise;
    await historyRoute.fulfill({ json: [request('new-injected', 2_000), ...firstPage.slice(0, 49)] });
    await page.locator('[role="status"][data-refresh-state="manual"]').waitFor();
    await waitForCadenceText('Manual');
    const refreshed = await readWindowedTableColumn(table, '.request-id-control.compact code');
    assert.deepEqual(refreshed, loaded, 'refresh cannot inject or reorder an explicit history window');
    assert.equal(refreshed.includes('new-injected'), false);
    assert.equal(await page.getByText('new-injected', { exact: true }).count(), 0);
    checkpoint('history order');

    historyRefresh = false;
    await cadence.press('ArrowRight');
    await cadence.press('ArrowRight');
    assert.equal(await cadence.inputValue(), '2', 'the third ladder position is thirty seconds');
    await page.reload();
    await page.locator('.request-model-cell code').filter({ hasText: /^second-00$/ }).waitFor();
    const restoredCadence = page.getByRole('slider', { name: 'Refresh cadence', exact: true });
    assert.equal(await restoredCadence.inputValue(), '2', 'the selected cadence is restored from storage');
    // Simulate a transport that delivers the old detail even after cancellation.
    await page.evaluate(detail => {
      const original = window.fetch;
      window.fetch = async (input, init) => {
        if (String(input) !== `/self/v1/requests/${detail.request_id}`) return original(input, init);
        window.fetch = original;
        document.body.dataset.detailPending = 'true';
        init?.signal?.addEventListener('abort', () => { document.body.dataset.detailAborted = 'true'; });
        await new Promise<void>(resolve => window.addEventListener('release-detail', () => resolve(), { once: true }));
        return Response.json(detail);
      };
    }, firstPage[0]);
    await page.locator('tr[data-request-id="second-00"] .table-action').click();
    await page.locator('body[data-detail-pending]').waitFor();
    await page.getByRole('tab', { name: 'My sessions and requests', exact: true }).click();
    await page.locator('.self-sessions').waitFor();
    assert.equal(await page.locator('body').getAttribute('data-detail-aborted'), 'true');
    await page.evaluate(() => {
      window.dispatchEvent(new Event('release-detail'));
      return new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve())));
    });
    const sessionsCadence = page.getByRole('slider', { name: 'Refresh cadence', exact: true });
    assert.equal(await sessionsCadence.inputValue(), '2', 'Requests and Sessions share the cadence preference');
    const surface = page.locator('.self-sessions');
    await surface.getByText('No matching sessions or unlinked requests').waitFor();
    await surface.getByText(/^0 loaded/).waitFor();
    assert.equal(await page.locator('.drawer').count(), 0, 'a late request detail cannot open on the sessions page');
    await page.getByRole('tab', { name: 'Recent requests', exact: true }).click();
    assert.equal(await page.getByRole('slider', { name: 'Refresh cadence', exact: true }).inputValue(), '2');
    await page.evaluate(() => localStorage.removeItem('mtc.self.request-refresh-ms.v1'));
    const summary = {
      session_id: 'fixture-session', session_name: 'Retained session', task_kind: null,
      cluster_id: null, unlinked: false, key_id: 'fixture-key', key_alias: 'Fixture key',
      model: 'fixture-model', protocol: 'openai', last_status: 'success', last_activity_at: 1000,
      active_requests: 0, requests: 1, errors: 0, input_tokens: 2, output_tokens: 3,
      avg_duration_ms: 20, costs: [], archived_only_requests: 0, archived_only_errors: 0,
      archived_only_input_tokens: 0, archived_only_output_tokens: 0, archived_only_avg_duration_ms: null,
    };
    const snapshot = { generated_at: 1, sessions: [summary], next_cursor: null };
    const denied = { status: 403, json: { error: { code: 'forbidden' } } };
    const detail = { session_id: summary.session_id, cluster_id: null, unlinked: false, requests: [], edges: [], has_more: false, next_cursor: null, edges_truncated: false };
    let detailAvailable = false;
    let reads = 0;
    const firstList = deferredRoute();
    const pendingRefresh = deferredRoute();
    await page.route(/\/self\/v1\/sessions(?:\/fixture-session)?\?/, route => {
      if (new URL(route.request().url()).pathname.endsWith('/fixture-session')) {
        return route.fulfill(detailAvailable ? { json: detail } : { status: 404, json: { error: { code: 'not_found' } } });
      }
      reads++;
      if (reads === 1) return firstList.resolve(route);
      if (reads === 2) return route.fulfill({ json: snapshot });
      if (reads === 3) return pendingRefresh.resolve(route);
      return route.fulfill(denied);
    });
    await page.getByRole('tab', { name: 'My sessions and requests', exact: true }).click();
    assert.equal(await sessionsCadence.getAttribute('aria-valuetext'), '5m', 'Sessions default to five minutes without an explicit preference');
    const initial = await firstList.promise;
    await surface.locator('.session-list-skeleton').waitFor();
    assert.equal(await surface.getByText(/^0 loaded/).count(), 0);
    assert.equal(await surface.evaluate(element => getComputedStyle(element).boxShadow), 'none');
    await initial.fulfill(denied);
    const listError = surface.getByText('This credential cannot read the requested self-service data.');
    const region = page.locator('.session-detail-region');
    const retry = region.getByRole('button', { name: 'Retry loading session details' });
    const refresh = page.getByRole('button', { name: 'Refresh', exact: true });
    await listError.waitFor();
    assert.equal(await surface.getByText(/^0 loaded/).count(), 0);
    assert.equal(await surface.getByText('No matching sessions or unlinked requests').count(), 0);
    await refresh.click();
    await retry.waitFor();
    await surface.getByText(/^1 loaded/).waitFor();
    assert.equal(await surface.locator('.session-card, .session-browser').count(), 0);
    assert.equal(await listError.count(), 0);
    await refresh.click();
    const held = await pendingRefresh.promise;
    const failedDetail = page.waitForResponse(response => new URL(response.url()).pathname.endsWith('/fixture-session'));
    await retry.click();
    await failedDetail;
    await retry.waitFor();
    await held.fulfill({ json: snapshot });
    await refresh.click();
    await listError.waitFor();
    assert.equal(await retry.isVisible(), true, 'list success and failure both preserve the detail error');
    await region.getByRole('button', { name: 'Close', exact: true }).click();
    await retry.waitFor({ state: 'detached' });
    assert.equal(await listError.isVisible(), true, 'closing the detail only clears its own error');

    const session = surface.locator('.session-table .session-open').filter({ hasText: 'Retained session' });
    detailAvailable = true;
    await session.click();
    await region.locator('.session-detail').waitFor();
    detailAvailable = false;
    await session.click();
    await retry.waitFor();
    assert.equal(await region.locator('.session-detail').isVisible(), true, 'failed reselection retains the previous detail');
    detailAvailable = true;
    const recovered = page.waitForResponse(response => new URL(response.url()).pathname.endsWith('/fixture-session') && response.ok());
    await retry.click();
    const retryUrl = new URL((await recovered).url());
    assert.equal(retryUrl.searchParams.has('before_request_id'), false);
    assert.equal(retryUrl.searchParams.has('before_created_at'), false);
    await retry.waitFor({ state: 'detached' });
    assert.equal(await listError.isVisible(), true, 'successful detail retry preserves the list error');

    const history = Array.from({ length: 100 }, (_, index) => ({
      ...summary,
      session_name: index < 80 ? null : 'Shared name',
      session_id: `fixture-${index}-${String(index % 50).padStart(8, '0')}`,
    }));
    await page.route(/\/self\/v1\/sessions(?:\/fixture-[0-9-]+)?\?/, route => {
      const url = new URL(route.request().url());
      if (!url.pathname.endsWith('/sessions')) return route.fulfill({ json: { ...detail, session_id: url.pathname.split('/').at(-1) } });
      const older = url.searchParams.has('before_session_id');
      return route.fulfill({ json: {
        generated_at: 2, sessions: older ? history.slice(50) : history.slice(0, 50),
        next_cursor: older ? null : { before_session_id: history[49]!.session_id, before_key_id: summary.key_id, before_last_activity_at: 1000 },
      } });
    });
    await refresh.click();
    const rows = surface.locator('.session-table .session-open');
    const labels = () => rows.evaluateAll(buttons => buttons.map(button => button.getAttribute('aria-label')));
    const older = surface.getByRole('button', { name: 'Load older sessions' });
    await older.waitFor();
    const firstLabels = await labels();
    assert.equal(new Set(firstLabels).size, 50);
    await older.click();
    await surface.getByText(/^100 loaded/).waitFor();
    const allLabels = await labels();
    assert.deepEqual(allLabels.slice(0, 50), firstLabels);
    assert.equal(new Set(allLabels).size, 100);
    for (const viewport of [{ width: 1440, height: 900 }, { width: 390, height: 844 }]) {
      await page.setViewportSize(viewport);
      assert.ok(await surface.locator('.session-table-scroll').evaluate(element => element.scrollHeight <= element.clientHeight + 1));
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
    }
    const chosen = rows.nth(51);
    await chosen.click();
    await page.waitForFunction(() => document.activeElement?.classList.contains('session-detail-region'));
    assert.ok((await chosen.innerText()).endsWith('#00000001-2'));
    assert.ok((await region.locator('.session-detail-heading h2').innerText()).endsWith('#00000001-2'));
    await region.locator('.session-detail-heading').getByRole('button', { name: 'Close' }).click();
    assert.ok(await chosen.evaluate(element => element === document.activeElement));

    const exact = history[51]!.session_id;
    const searches: Array<string | null> = [];
    await page.route(/\/self\/v1\/sessions\?/, route => {
      const params = new URL(route.request().url()).searchParams;
      searches.push(params.get('q'));
      const tail = params.has('before_session_id');
      return route.fulfill({ json: {
        generated_at: 3,
        sessions: tail ? [] : [{ ...history[0], session_name: exact }, { ...history[51], session_name: 'Exact match' }],
        next_cursor: tail ? null : { before_session_id: exact, before_key_id: summary.key_id, before_last_activity_at: 1000 },
      } });
    });
    await surface.getByLabel('MTC session ID or session name', { exact: true }).fill(exact);
    await surface.getByRole('button', { name: 'Search', exact: true }).click();
    await region.getByRole('heading', { name: 'Exact match', exact: true }).waitFor();
    await older.click();
    await older.waitFor({ state: 'detached' });
    await Promise.all([
      page.waitForResponse(response => new URL(response.url()).pathname === '/self/v1/sessions'),
      refresh.click(),
    ]);
    checkpoint('session recovery and pagination');
    await verifySelfThread(page);
    checkpoint('thread and cancellation');
    assert.deepEqual(searches, [exact, exact, exact], 'older pages and refresh stay scoped to the same search');
  });
});

test('self polling skips hidden and in-flight ticks without losing the resumed response', { timeout: 20_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const [origin, browser] = await openFixture(context);
  const page = await browser.newPage();
  await page.clock.install();
  await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
  const held = deferredRoute();
  const reads: string[] = [];
  let summaries = 0;
  await page.route('**/self/v1/**', route => {
    const req = route.request();
    if (req.headers().authorization !== 'Bearer polling') return route.abort();
    switch (new URL(req.url()).pathname) {
      case '/self/v1/key': return route.fulfill({ json: key('Polling', 1) });
      case '/self/v1/stats':
        summaries++;
        return route.fulfill({ json: stats('key-polling') });
      case '/self/v1/requests':
        reads.push(req.method());
        if (reads.length === 2) return held.resolve(route);
        return route.fulfill({ json: [request(reads.length === 1 ? 'initial' : 'overlap', 1000)] });
      default: return route.abort();
    }
  });
  await page.goto(`${origin}/e2e/fixtures/self-request-refresh.html`);
  await page.getByLabel('Client credential', { exact: true }).fill('polling');
  await page.getByRole('button', { name: 'Continue', exact: true }).click();
  const model = page.locator('.request-model-cell code');
  await model.filter({ hasText: /^initial$/ }).waitFor();
  const polls = await observePolls(page);
  await visibility(page, true);
  await page.clock.fastForward(5_000);
  await page.clock.fastForward(5_000);
  assert.deepEqual(await polls.starts(), []);
  assert.deepEqual(reads, ['GET']);
  const visibleAt = await resumePolling(page);
  const pending = await held.promise;
  await page.locator('[role="status"][data-refresh-state="refreshing"]').waitFor();
  await page.clock.fastForward(5_000);
  const starts = await polls.starts();
  assert.equal(starts.length, 1);
  assert.ok(!starts[0]!.hidden && starts[0]!.at >= visibleAt);
  assert.deepEqual(reads, ['GET', 'GET']);
  await pending.fulfill({ json: [request('resumed', 2000)] });
  await model.filter({ hasText: /^resumed$/ }).waitFor();
  await page.getByRole('slider', { name: 'Refresh cadence', exact: true }).press('Home');
  await page.locator('[role="status"][data-refresh-state="manual"]').waitFor();
  await page.clock.fastForward(5_000);
  assert.deepEqual(await polls.starts(), starts);
  await polls.stop();
  assert.deepEqual(reads, ['GET', 'GET']);
  assert.equal(await model.textContent(), 'resumed');
  assert.equal(summaries, 1, 'a short list poll does not repeat the monthly aggregation');
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === '/self/v1/stats'),
    page.getByRole('button', { name: 'Refresh', exact: true }).click(),
  ]);
  assert.equal(summaries, 2, 'manual refresh still updates the summary immediately');
  await page.getByRole('slider', { name: 'Refresh cadence', exact: true }).press('ArrowRight');
  await page.locator('[role="status"][data-refresh-state="polling"]').waitFor();
  await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname === '/self/v1/stats'),
    page.clock.fastForward(30_000),
  ]);
  assert.equal(summaries, 3, 'automatic summaries resume at the next eligible poll');
});

test('Portal and Operator refresh preferences stay isolated in both directions', { timeout: 20_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  await openFixture(context).then(async ([origin, browser]) => {
    const page = await browser.newPage();
    await page.addInitScript(() => {
      localStorage.setItem('mtc-locale', 'en');
      if (localStorage.getItem('mtc.operator.request-refresh-ms.v1') === null) localStorage.setItem('mtc.operator.request-refresh-ms.v1', '0');
      if (localStorage.getItem('mtc.self.request-refresh-ms.v1') === null) localStorage.setItem('mtc.self.request-refresh-ms.v1', '30000');
    });
    await page.goto(`${origin}/e2e/fixtures/self-operator-refresh-isolation.html`);
    const operator = page.locator('[data-refresh-scope="operator"] input[type="range"]');
    const portal = page.locator('[data-refresh-scope="portal"] input[type="range"]');
    assert.equal(await operator.inputValue(), '0', 'Operator restores its live-stream preference');
    assert.equal(await operator.getAttribute('aria-valuetext'), 'Live');
    assert.equal(await portal.inputValue(), '2', 'Portal restores its polling preference');
    assert.equal(await portal.getAttribute('aria-valuetext'), '30s');

    await portal.press('Home');
    assert.equal(await portal.inputValue(), '0', 'Portal can select manual refresh');
    assert.equal(await portal.getAttribute('aria-valuetext'), 'Manual');
    assert.equal(await page.evaluate(() => localStorage.getItem('mtc.self.request-refresh-ms.v1')), '0');
    assert.equal(await operator.inputValue(), '0', 'Portal changes do not alter Operator');
    assert.equal(await operator.getAttribute('aria-valuetext'), 'Live');

    await operator.press('ArrowRight');
    assert.equal(await operator.inputValue(), '1', 'Operator can select its five-second cadence');
    assert.equal(await page.evaluate(() => localStorage.getItem('mtc.operator.request-refresh-ms.v1')), '5000');
    assert.equal(await portal.inputValue(), '0', 'Operator changes do not alter Portal');
    assert.equal(await portal.getAttribute('aria-valuetext'), 'Manual');

    await page.reload();
    const restoredOperator = page.locator('[data-refresh-scope="operator"] input[type="range"]');
    const restoredPortal = page.locator('[data-refresh-scope="portal"] input[type="range"]');
    assert.equal(await restoredOperator.inputValue(), '1', 'Operator preference persists independently');
    assert.equal(await restoredOperator.getAttribute('aria-valuetext'), '5s');
    assert.equal(await restoredPortal.inputValue(), '0', 'Portal preference persists independently');
    assert.equal(await restoredPortal.getAttribute('aria-valuetext'), 'Manual');
  });
});
