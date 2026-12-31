import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createServer } from 'vite';
import { revealWindowedTableRow } from './support/windowed-table.js';

declare global {
  interface Window {
    requestNavigationFixture: {
      queryCalls: number;
      detailCalls: number;
      upstreamCalls: number;
      streamCalls: number;
      queryHeld: boolean;
      detailHeld: boolean;
      streamOpen: boolean;
      emit: (kind: 'started' | 'finished') => void;
      releaseQuery: (sessionCases?: boolean) => void;
      releaseDetail: () => void;
    };
    sessionReads: unknown[];
    sessionBodyCalls: string[];
    threadRefresh?: 'unlinked' | 'linked';
    terminalBatches: unknown[];
    releaseTerminalBatch?: () => void;
    terminalSignal?: AbortSignal | null;
    requestNavigationMutations?: string[];
  }
}

test('held REST gates cached unlinked SSE and tab remounts keep confirmed session metadata', { timeout: 45_000 }, async (context) => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    context.skip('Chromium is not installed');
    return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
    });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await page.goto(`${origin}/e2e/fixtures/request-navigation.html`);

    const revision = () => page.evaluate(() => Number(document.querySelector('main')?.getAttribute('data-stream-revision') ?? '0'));
    const waitForPublish = (before: number) => page.waitForFunction(
      (baseline) => Number(document.querySelector('main')?.getAttribute('data-stream-revision') ?? '0') > baseline,
      before,
    );

    await page.waitForFunction(() => window.requestNavigationFixture?.streamOpen === true);
    await page.waitForFunction(() => window.requestNavigationFixture?.queryHeld === true);

    const baseline = await revision();
    await page.evaluate(() => window.requestNavigationFixture.emit('started'));
    await waitForPublish(baseline);
    // Flush passive effects so a leaky loading gate would already have rendered.
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));

    assert.equal(await page.locator('tbody tr').count(), 0);
    assert.equal(await page.locator('.request-session-unlinked').count(), 0);
    assert.equal(await page.getByText('model-live', { exact: true }).count(), 0);
    assert.equal(await page.locator('.request-page-surface .mtc-loading-state').count(), 1);

    await page.evaluate(() => {
      const original = window.fetch;
      window.sessionReads = [];
      window.sessionBodyCalls = [];
      window.terminalBatches = [];
      window.fetch = async (input, init) => {
        const url = new URL(String(input), location.origin);
        const thread = '12345678-1234-4123-8123-123456789AbC';
        if (url.pathname === '/internal/v1/sessions/summaries') {
          window.sessionReads.push('unexpected summaries');
          return Response.json({}, { status: 500 });
        }
        if (url.pathname === '/internal/v1/sessions/resolve') {
          window.sessionReads.push(JSON.parse(String(init?.body)));
          if (window.threadRefresh === 'unlinked') return Response.json({ thread_usage: [] });
          const linked = window.threadRefresh === 'linked';
          return Response.json({ thread_usage: [{ key_id: 'fixture-key', explicit_session_id: thread,
            clusters: 2, observed_requests: linked ? 3 : 2, requests: linked ? 3 : 2,
            input_tokens: linked ? 112 : 100, output_tokens: linked ? 29 : 25,
            cached_input_tokens: 30, cache_write_tokens: 5, last_activity_at: 2_000 }] });
        }
        if (url.pathname === '/internal/v1/requests/query' && JSON.parse(String(init?.body)).ast.conditions.length) {
          const query = JSON.parse(String(init?.body));
          if (query.ast.conditions.some((c: { field: string }) => c.field === 'client_session_id')) {
            window.sessionReads.push(query);
            const pendingId = 'dddddddd-dddd-4ddd-8ddd-dddddddddddd';
            if (window.threadRefresh === 'unlinked') return Response.json({ requests: [{
              request_id: pendingId, created_at: 2_000,
              credential_identity: { tenant_external_id: 'fixture-tenant', key_id: 'fixture-key' },
              session_context: { association: 'unlinked', session_id: null, captured: { thread_id: thread, source: 'header:thread-id' } },
            }], next_cursor: null });
            return Response.json({ requests: [
              ...(window.threadRefresh === 'linked' ? [[pendingId, '11111111-1111-4111-8111-111111111111']] : []),
              ['cccccccc-cccc-4ccc-8ccc-cccccccccccc', '11111111-1111-4111-8111-111111111111'],
              ['bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', '22222222-2222-4222-8222-222222222222'],
            ].map(([request_id, session_id]) => ({
              request_id, created_at: 2_000, credential_identity: { tenant_external_id: 'fixture-tenant', key_id: 'fixture-key' },
              session_context: { association: 'confirmed', session_id, captured: { thread_id: thread, source: 'header:thread-id' } },
            })), next_cursor: null });
          }
          window.terminalBatches.push(query.ast.conditions);
          if (window.terminalBatches.length === 1) {
            window.terminalSignal = init?.signal;
            await new Promise<void>(resolve => { window.releaseTerminalBatch = resolve; });
          }
          return Response.json({ requests: ['other-key', 'repeated'].map(request_id => ({
            request_id, created_at: 2_000, operational_terminal: { completed_at: 2_800, stage: null, financial_state: 'applied' },
            credential_identity: { tenant_external_id: 'fixture-tenant', key_id: request_id === 'repeated' ? 'fixture-key' : 'second-key' },
            session_context: { session_id: 'session-alpha', association: 'confirmed', session_name: `updated-${request_id}`,
              captured: { thread_id: thread, source: request_id === 'repeated' ? 'body:thread_id' : 'body:prompt_cache_key' } },
          })), next_cursor: null });
        }
        if (url.pathname.endsWith('/semantic-view')) {
          window.sessionBodyCalls.push(url.pathname + url.search);
          return Response.json({ status: 'pending', manifest_revision: null, instances: [], next_cursor: null,
            coverage: { observed_terminal: false, projection_state: 'pending', gaps: [], omissions: [] } });
        }
        return original(input, init);
      };
      window.requestNavigationFixture.releaseQuery(true);
    });
    const table = page.locator('table.request-table');
    // A dialog restores focus to its opener, not to the next row under test.
    // Resolve against the current window, including after a tab remount.
    const requestRow = async (id: string) => {
      const target = table.locator(`tbody tr[data-request-id="${id}"]`);
      await revealWindowedTableRow(table, target);
      return target;
    };
    const expectNoSessionAction = async (id: string) => {
      const cell = (await requestRow(id)).locator('.request-session-cell');
      await cell.waitFor();
      assert.equal(await cell.evaluate(element => element.querySelectorAll('button').length), 0, id);
    };
    const row = (await requestRow('request-live')).filter({ hasText: 'model-live' });
    await row.waitFor();
    await row.locator('.request-session-cell').filter({ hasText: '深夜调研会话' }).waitFor();
    assert.equal(await row.locator('.request-session-unlinked').count(), 0);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.queryCalls), 1);
    assert.deepEqual(await page.evaluate(() => window.sessionReads), [], 'first paint does not request any session summary or thread');
    for (const id of ['foreign', 'missing']) await expectNoSessionAction(id);
    assert.deepEqual(await page.evaluate(() => window.sessionBodyCalls), []);
    await revealWindowedTableRow(table, row);
    await row.getByRole('button', { name: '历史正文' }).click();
    const history = page.getByRole('dialog', { name: '历史正文' });
    await history.getByText('语义记录尚未完整发布。', { exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => window.sessionBodyCalls), [
      '/internal/v1/sessions/session-alpha/requests/request-live/semantic-view?key_id=fixture-key&tenant_external_id=fixture-tenant',
    ]);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.detailCalls), 0);
    await history.getByRole('button', { name: '关闭', exact: true }).click();
    const expectLogicalSession = async (id: string) => {
      const identity = (await requestRow(id)).locator('.request-session-identity');
      await identity.filter({ hasText: '逻辑会话 · …on-alpha' }).waitFor();
      assert.equal(await identity.locator('code').getAttribute('title'), 'session-alpha');
    };
    await expectLogicalSession('repeated');
    await page.evaluate(() => window.dispatchEvent(new Event('terminal-burst')));
    await page.waitForFunction(() => Boolean(window.releaseTerminalBatch));
    const beforeRows = Number(await table.getAttribute('aria-rowcount'));
    const beforeProgress = await revision();
    await page.evaluate(() => window.dispatchEvent(new Event('unrelated-progress')));
    await waitForPublish(beforeProgress);
    // The equal-created-at tie break puts background last. Wait for the full
    // collection to grow, then reveal that row through the virtual table.
    await page.locator(`table.request-table[aria-rowcount="${beforeRows + 1}"]`).waitFor();
    await table.locator('tbody tr[data-request-id]').first().press('End');
    const background = table.locator('[data-request-id="background"]');
    await background.waitFor();
    assert.equal(await page.evaluate(() => window.terminalSignal?.aborted), false, 'an unrelated SSE publication keeps the original read');
    assert.equal(await page.evaluate(() => window.terminalBatches.length), 1);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.upstreamCalls), 1);
    await background.press('Home');
    await page.evaluate(() => window.releaseTerminalBatch!());
    for (const id of ['other-key', 'repeated']) {
      const updated = await requestRow(id);
      await updated.locator('.request-session-cell').filter({ hasText: `updated-${id}` }).waitFor();
    }
    assert.deepEqual(await page.evaluate(() => window.terminalBatches), [[{
      field: 'created_at', operator: 'between', value: { type: 'timestamp', value: 2_000 }, upper: { type: 'timestamp', value: 2_000 },
    }]]);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.detailCalls), 0);
    assert.deepEqual(await page.evaluate(() => window.sessionReads), [], 'terminal updates do not launch summaries or thread reads');
    const repeated = await requestRow('repeated');
    await repeated.locator('.request-session-identity').filter({ hasText: '客户端线程 · …56789AbC' }).waitFor();
    await expectLogicalSession('other-key');

    const threaded = (await requestRow('cccccccc-cccc-4ccc-8ccc-cccccccccccc')).filter({ hasText: 'multi-segment' });
    assert.match(await threaded.locator('.request-session-identity').innerText(), /…56789AbC/);
    await threaded.getByRole('button', { name: '历史正文' }).click();
    // Both linked requests are counted and the latest timestamp matches.
    // Neither proves this thread is complete: pending-link is not in those counts.
    await history.getByText('线程已确认词元：125', { exact: true }).waitFor();
    await history.getByText('涉及 2 个 MTC 会话 · 已关联 2 笔 · 已统计 2 笔', { exact: true }).waitFor();
    await history.getByText('未关联请求不计入，关联并结算后更新总量。', { exact: true }).waitFor();
    await history.getByText('语义记录尚未完整发布。', { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.sessionBodyCalls.at(-1)),
      '/internal/v1/sessions/11111111-1111-4111-8111-111111111111/requests/cccccccc-cccc-4ccc-8ccc-cccccccccccc/semantic-view?key_id=fixture-key&tenant_external_id=fixture-tenant');
    const thread = '12345678-1234-4123-8123-123456789AbC';
    const resolve = { tenant_external_id: 'fixture-tenant', key_id: 'fixture-key', explicit_session_ids: [thread], usage_only: true };
    assert.deepEqual(await page.evaluate(() => window.sessionReads), [resolve]);
    await history.getByRole('button', { name: '查看整线程历史' }).click();
    await history.getByRole('button', { name: '上一条请求' }).click();
    await page.waitForFunction(() => window.sessionBodyCalls.at(-1)?.includes('/requests/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb/'));
    assert.equal(await page.evaluate(() => window.sessionBodyCalls.at(-1)),
      '/internal/v1/sessions/22222222-2222-4222-8222-222222222222/requests/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb/semantic-view?key_id=fixture-key&tenant_external_id=fixture-tenant');
    const index = {
      tenant_external_id: 'fixture-tenant', limit: 100, paged: true, ast: { logical_operator: 'and', conditions: [
        { field: 'key_id', operator: 'equals', value: { type: 'uuid', value: 'fixture-key' } },
        { field: 'client_session_id', operator: 'equals', value: { type: 'text', value: thread } },
      ] },
    };
    assert.deepEqual(await page.evaluate(() => window.sessionReads), [resolve, index]);
    await history.getByRole('button', { name: '关闭', exact: true }).click();

    for (const id of ['cache-only', 'unknown-source', 'contradiction']) await expectNoSessionAction(id);
    const beforePending = await page.evaluate(() => window.sessionBodyCalls.length);
    const pending = (await requestRow('dddddddd-dddd-4ddd-8ddd-dddddddddddd')).locator('.request-session-cell');
    assert.match(await pending.innerText(), /…56789AbC/);
    await pending.getByRole('button', { name: '查看整线程历史' }).click();
    const openedUnlinked = history.getByText('打开历史时，列表显示该请求尚未关联。 未关联请求不计入，关联并结算后更新总量。', { exact: true });
    await openedUnlinked.waitFor();
    await history.getByText('线程已确认词元：125', { exact: true }).waitFor();
    await history.getByText('涉及 2 个 MTC 会话 · 已关联 2 笔 · 已统计 2 笔', { exact: true }).waitFor();
    await history.getByText('语义记录尚未完整发布。', { exact: true }).waitFor();
    const pendingReads = await page.evaluate(() => window.sessionReads.slice(2));
    assert.equal(pendingReads.length, 2, 'one usage and one history read for the unlinked request');
    assert.deepEqual(new Set(pendingReads), new Set([resolve, index]));
    assert.deepEqual(await page.evaluate(start => window.sessionBodyCalls.slice(start), beforePending), [
      '/internal/v1/sessions/11111111-1111-4111-8111-111111111111/requests/cccccccc-cccc-4ccc-8ccc-cccccccccccc/semantic-view?key_id=fixture-key&tenant_external_id=fixture-tenant',
    ], 'only a confirmed history turn may supply a body; the pending request is not an origin');
    await page.evaluate(() => { window.threadRefresh = 'unlinked'; });
    await history.getByRole('button', { name: '刷新线程', exact: true }).click();
    await history.getByText('未找到可确认属于此凭据和线程的用量记录。', { exact: true }).waitFor();
    await history.getByText('此凭据下暂未找到该线程已关联的请求。', { exact: true }).waitFor();
    assert.equal(await history.getByText(/^线程已确认词元：|^已加载 0 条请求/).count(), 0);
    assert.equal(await page.evaluate(() => window.sessionBodyCalls.length), beforePending + 1);
    assert.equal(await page.evaluate(() => window.sessionReads.length), 6);
    // Only the thread is refreshed. The list still describes the opening snapshot.
    await page.evaluate(() => { window.threadRefresh = 'linked'; });
    await history.getByRole('button', { name: '刷新线程', exact: true }).click();
    await history.getByText('线程已确认词元：141', { exact: true }).waitFor();
    await history.getByText('涉及 2 个 MTC 会话 · 已关联 3 笔 · 已统计 3 笔', { exact: true }).waitFor();
    await history.getByText('语义记录尚未完整发布。', { exact: true }).waitFor();
    assert.equal(await openedUnlinked.isVisible(), true);
    assert.equal(await history.getByText(/当前请求待关联|完整总量待更新/).count(), 0);
    assert.deepEqual(await page.evaluate(start => window.sessionBodyCalls.slice(start), beforePending + 1), [
      '/internal/v1/sessions/11111111-1111-4111-8111-111111111111/requests/dddddddd-dddd-4ddd-8ddd-dddddddddddd/semantic-view?key_id=fixture-key&tenant_external_id=fixture-tenant',
    ]);
    assert.equal(await page.evaluate(() => window.sessionReads.length), 8);
    await history.getByRole('button', { name: '关闭', exact: true }).click();
    await revealWindowedTableRow(table, row);
    await row.locator('.table-action').click();
    await page.waitForFunction(() => window.requestNavigationFixture.detailHeld === true);
    const heldCellText = await row.locator('.request-session-cell').textContent() ?? '';
    assert.match(heldCellText, /深夜调研会话/);
    assert.ok(!heldCellText.includes('未关联请求'), 'a delayed detail cannot drop confirmed session metadata');
    assert.equal(await page.getByRole('alert').count(), 0);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.queryCalls), 1, 'opening a detail never re-queries the list');
    await page.evaluate(() => window.requestNavigationFixture.releaseDetail());
    const drawer = page.getByRole('dialog', { name: 'model-live' });
    await drawer.waitFor();
    await drawer.getByText('深夜调研会话', { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.detailCalls), 1);
    await drawer.getByRole('button', { name: '关闭', exact: true }).click();
    await drawer.waitFor({ state: 'hidden' });

    await page.getByTestId('tab-other').click();
    await page.getByTestId('other-panel').waitFor();
    assert.equal(await page.locator('tbody tr').count(), 0);
    const awayBaseline = await revision();
    await page.evaluate(() => window.requestNavigationFixture.emit('finished'));
    await waitForPublish(awayBaseline);
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.queryCalls), 1, 'an unmounted page never queries');

    await page.evaluate(() => {
      window.requestNavigationMutations = [];
      new MutationObserver(() => {
        const surface = document.querySelector('.request-page-surface');
        if (surface) window.requestNavigationMutations?.push(surface.textContent ?? '');
      }).observe(document.getElementById('root')!, { childList: true, subtree: true, characterData: true });
    });
    await page.getByTestId('tab-requests').click();
    await page.waitForFunction(() => window.requestNavigationFixture.queryHeld === true);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.queryCalls), 2, 'exactly one list query per mount');
    await page.evaluate(() => window.requestNavigationFixture.releaseQuery());
    const remounted = (await requestRow('request-live')).filter({ hasText: 'model-live' });
    await remounted.waitFor();
    await remounted.locator('.request-session-cell').filter({ hasText: '深夜调研会话' }).waitFor();
    const snapshots = await page.evaluate(() => window.requestNavigationMutations ?? []);
    assert.ok(snapshots.length > 0, 'the observer recorded the remount rendering');
    for (const snapshot of snapshots) {
      assert.ok(!snapshot.includes('未关联请求'), 'remount must never show the unlinked label for a confirmed session');
    }
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.detailCalls), 1, 'a remount does not refetch the detail');
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.upstreamCalls), 2, 'one upstream read per mount');
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.streamCalls), 1, 'the SSE stream survives tab switches');

    await page.getByTestId('tab-overview').click();
    await page.waitForFunction(() => !window.requestNavigationFixture.streamOpen);
    await page.getByTestId('tab-requests').click();
    await page.waitForFunction(() => window.requestNavigationFixture.queryHeld && window.requestNavigationFixture.streamOpen);
    assert.equal(await page.locator('tbody tr').count(), 0);
    assert.equal(await page.locator('.request-session-unlinked').count(), 0);
    await page.evaluate(() => window.requestNavigationFixture.releaseQuery());
    await revealWindowedTableRow(table, row);
    await row.locator('.request-session-cell').filter({ hasText: '深夜调研会话' }).waitFor();
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.queryCalls), 3);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.streamCalls), 2);
    assert.equal(await page.evaluate(() => window.requestNavigationFixture.detailCalls), 1);
  } finally {
    await browser.close();
    await server.close();
  }
});
