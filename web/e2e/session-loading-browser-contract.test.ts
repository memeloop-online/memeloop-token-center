import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { createServer } from 'vite';

declare global {
  interface Window {
    sessionDetailReads: number;
    sessionListReads: number;
    sessionListAborts: number;
    sessionReadTrace: Array<{ kind: 'list' | 'summary'; scope: Record<string, string | null> }>;
    unlinkedNavigations: Array<{ sessionId: string; keyId?: string }>;
    tenantDetailReads: Array<{ tenant: string; keyId: string; sessionId: string; aborted: boolean; completed: boolean }>;
    releaseTenantADetail: () => void;
    resolveSessionList: (status: boolean | number) => void;
    resolveSessionDetail: (status: boolean | number) => void;
  }
}

async function settleRenderedRefresh(page: import('playwright').Page, expectedListReads: number) {
  await page.waitForFunction((expected) => window.sessionListReads === expected, expectedListReads);
  await page.locator('.session-live-state.live').waitFor();
  // Two animation frames form a deterministic browser render boundary: the
  // refresh promise and any detail request it starts have both left the
  // microtask queue before the assertion reads the fixture counters.
  await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}

test('initial session failures expose diagnostics and retry without reporting empty results', { timeout: 45_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    const renderErrors: string[] = [];
    page.on('pageerror', error => renderErrors.push(error.message));
    for (const scenario of ['invalid-page', 'invalid-title']) {
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?${scenario}`);
      await page.waitForFunction(() => window.sessionListReads === 1);
      await page.evaluate(() => window.resolveSessionList(true));
      await page.getByText('Unexpected session data. Please retry.').waitFor();
      assert.equal(await page.evaluate(() => window.sessionDetailReads), 0);
      assert.deepEqual(renderErrors, []);
    }
    const retry = page.getByRole('button', { name: 'Retry loading sessions', exact: true });
    await retry.click();
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(400));
    await page.getByText(/Fixture list unavailable.*HTTP 400.*019f4b00-1111-7111-8111-111111111111/).waitFor();
    assert.equal(await page.locator('.session-result-count, .session-workspace').count(), 0);
    await page.getByRole('button', { name: 'Simulate other session event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    assert.equal(await page.evaluate(() => window.sessionReadTrace.at(-1)?.kind), 'list', 'no summary may replace a missing first page');
    await page.evaluate(() => window.resolveSessionList(true));
    await page.locator('.session-table').getByText('Retained session', { exact: true }).waitFor();
    assert.equal(await page.locator('.session-card').count(), 0);
    assert.equal(await retry.count(), 0);
  } finally {
    await browser.close();
    await server.close();
  }
});

test('a failed full refresh keeps its warning and rows across a successful incremental read', { timeout: 45_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.locator('.session-detail').waitFor();
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(400));
    const retry = page.getByRole('button', { name: 'Retry loading sessions', exact: true });
    await retry.waitFor();
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 2);
    assert.equal(await page.evaluate(() => window.sessionReadTrace.at(-1)?.kind), 'summary');
    assert.ok(await retry.isVisible());
    assert.ok(await page.getByText(/Some entries may be out of date/).isVisible());
    assert.ok(await page.locator('.session-table').getByText('Retained session').isVisible());
    await retry.click();
    await page.waitForFunction(() => window.sessionListReads === 4);
    assert.equal(await page.evaluate(() => window.sessionReadTrace.at(-1)?.kind), 'list');
    await page.evaluate(() => window.resolveSessionList(true));
    await retry.waitFor({ state: 'detached' });
  } finally { await browser.close(); await server.close(); }
});

for (const shifted of [false, true]) test(`failed session and request pagination follows ${shifted ? 'shifted' : 'unchanged'} boundaries after timed refresh`, { timeout: 45_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?controlled-detail&pagination&timed${shifted ? '&shift-boundary' : ''}`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);
    await page.evaluate(() => window.resolveSessionDetail(true));
    const click = (name: string) => page.getByRole('button', { name, exact: true }).click();
    await click('Agent and request timing');
    await click('Load older sessions');
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(400));
    await click('Load earlier requests');
    await page.waitForFunction(() => window.sessionDetailReads === 2);
    await page.evaluate(() => window.resolveSessionDetail(400));
    const retryOlder = page.getByRole('button', { name: 'Retry loading older sessions', exact: true });
    const retryEarlier = page.getByRole('button', { name: 'Retry loading earlier requests', exact: true });
    await retryOlder.waitFor();
    await retryEarlier.waitFor();
    await click('Simulate other credential event');
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 3);
    await page.evaluate(() => window.resolveSessionDetail(true));
    if (shifted) {
      await retryOlder.waitFor({ state: 'detached' });
      await retryEarlier.waitFor({ state: 'detached' });
    }
    await click(shifted ? 'Load older sessions' : 'Retry loading older sessions');
    await page.waitForFunction(() => window.sessionListReads === 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.locator('.session-table').getByText('Earlier session').waitFor();
    assert.equal(await page.locator('.session-table tbody tr').count(), shifted ? 4 : 3);
    assert.equal(await page.locator('.session-table tr[data-session-association="unlinked"]').count(), 1);
    await click(shifted ? 'Load earlier requests' : 'Retry loading earlier requests');
    await page.waitForFunction(() => window.sessionDetailReads === 4);
    assert.equal(await page.locator('.session-event').count(), 1);
    await page.evaluate(() => window.resolveSessionDetail(true));
    await page.locator('.session-event').nth(1).waitFor();
    assert.equal(await page.locator('.session-event').count(), 2);
    assert.deepEqual((await page.locator('.session-event-model').allTextContents()).sort(),
      ['fixture-model', shifted ? 'newest-model' : 'older-model']);
    assert.equal(await page.getByRole('alert').count(), 0);
  } finally { await browser.close(); await server.close(); }
});

test('session reads retry a transient failure inside one deadline and remain cancellable', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.locator('.session-list-skeleton').waitFor();
    assert.equal(await page.getByText('Retained session', { exact: true }).count(), 0);
    await page.evaluate(() => window.resolveSessionList(false));
    await page.waitForFunction(() => window.sessionListReads === 2);
    assert.equal(await page.getByRole('button', { name: 'Retry loading sessions', exact: true }).count(), 0,
      'an early 503 is retried before surfacing an error');
    await page.locator('.session-list-skeleton').waitFor();
    await page.evaluate(() => window.resolveSessionList(true));
    await page.getByText('Retained session', { exact: true }).first().waitFor();
    await page.getByRole('button', { name: 'Agent and request timing', exact: true }).click();
    assert.equal(await page.locator('.session-event footer > span[tabindex="0"]').innerText(), '5 tokens · 10 ms · $12.34',
      'recorded settlement remains visible independently of usage provenance');
    assert.equal(await page.getByRole('checkbox', { name: 'Auto-refresh', exact: true }).isChecked(), true);
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    assert.ok(await page.getByText('Retained session', { exact: true }).count() > 0);
    await page.evaluate(() => window.resolveSessionList(false));
    await page.waitForFunction(() => window.sessionListReads === 4);
    assert.ok(await page.getByText('Retained session', { exact: true }).count() > 0, 'automatic retry retains the loaded page while pending');
    await page.getByRole('button', { name: 'Cancel', exact: true }).click();
    await page.waitForFunction(() => window.sessionListAborts === 1);
    assert.ok(await page.getByText('Retained session', { exact: true }).count() > 0, 'cancelling a retry does not blank the loaded page');
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 5);
    await page.evaluate(() => window.resolveSessionList(true));
    const credential = page.locator('.session-controls input[role="combobox"]');
    const credentialId = '019f4b00-1111-7111-8111-111111111111';
    await credential.fill(credentialId);
    assert.equal(await credential.inputValue(), credentialId, 'a pasted real-shaped credential ID stays editable');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 6);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.getByText('Retained session', { exact: true }).first().waitFor();
    await credential.fill('alias-that-has-not-been-selected');
    assert.equal(await credential.inputValue(), 'alias-that-has-not-been-selected', 'editing must not silently restore the selected alias');
    assert.equal(await credential.evaluate(input => (input as HTMLInputElement).checkValidity()), false);
    await page.keyboard.press('Escape');
    await page.getByRole('button', { name: 'Clear filters', exact: true }).click();
    assert.equal(await credential.evaluate(input => (input as HTMLInputElement).checkValidity()), true, 'authoritative clearing removes stale custom validity');
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?titles=1`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.getByRole('heading', { name: 'Current context name', exact: true }).waitFor();
    assert.match(await page.locator('.session-open[aria-pressed="true"]').getAttribute('aria-label') ?? '', /Fixture key/);
    assert.doesNotMatch(await page.locator('.session-open[aria-pressed="true"]').getAttribute('aria-label') ?? '', /fixture-session/);
  } finally { await browser.close(); await server.close(); }
});

test('session events refresh only the exact selected credential and session detail', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);

    // Queue an exact-selection event without a revision, then replace the
    // filter scope. Its authoritative snapshot must consume the old
    // scope boundary so the next unrelated revision cannot drain both events.
    await page.getByRole('button', { name: 'Queue stale session event', exact: true }).click();
    await page.locator('.session-controls').getByLabel('Model', { exact: true }).fill('new-update');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 2);

    await page.getByRole('button', { name: 'Simulate other credential event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 3);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 2,
      'another credential may update the tenant list but must not drain a stale selected-detail event');

    await page.getByRole('button', { name: 'Simulate other session event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 4);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 2,
      'another session on the same credential must not refresh the selected detail');

    await page.getByRole('button', { name: 'Simulate archive bound event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 5);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 3);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 3,
      'archive_bound refreshes the exact selected request although HTTP status and combined archive state stay unchanged');

    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 6);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 4);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 4,
      'the exact selected credential and session event refreshes its detail once');

    await page.getByRole('button', { name: 'Open Unlinked requests', exact: true }).click();
    await page.waitForFunction(() => window.unlinkedNavigations.length === 1);
    assert.deepEqual(await page.evaluate(() => window.unlinkedNavigations[0]), {
      sessionId: 'unlinked:fixture-key', keyId: 'fixture-key',
    });
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 4,
      'an aggregate opens credential requests without requesting a conversation body');
    await page.getByRole('button', { name: 'Simulate confirmed update', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 7);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 7);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 4,
      'a different confirmed session does not create a selected aggregate conversation');
  } finally { await browser.close(); await server.close(); }
});

test('manual and background pauses resume with authoritative list and selected detail reads', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?timed`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);

    const autoRefresh = page.getByRole('checkbox', { name: 'Auto-refresh', exact: true });
    await autoRefresh.uncheck();
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.evaluate(() => window.sessionListReads), 1, 'manual pause keeps queued events without reading');
    await autoRefresh.check();
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 2);

    await page.getByRole('button', { name: 'Pause shared refresh', exact: true }).click();
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.evaluate(() => window.sessionListReads), 2, 'background pause keeps queued events without reading');
    await page.getByRole('button', { name: 'Resume shared refresh', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 3);

    await page.getByRole('button', { name: 'Simulate session event overflow', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 4);
    await page.getByRole('button', { name: 'Simulate other credential event', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 5);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 5);
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace.map(read => read.kind)), Array(5).fill('list'));
  } finally { await browser.close(); await server.close(); }
});

test('a failed SSE list batch is retained and retried on the next session cadence', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.clock.install({ time: new Date('2026-01-01T00:00:00Z') });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 2);
    // 400 is deliberately non-retryable inside apiRead. The only way read 3
    // can occur is if SessionMonitor restores this drained SSE batch.
    await page.evaluate(() => window.resolveSessionList(400));
    await page.getByRole('alert').waitFor();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
  } finally { await browser.close(); await server.close(); }
});

test('a failed SSE detail batch is retained after the detail lane settles', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.clock.install({ time: new Date('2026-01-01T00:00:00Z') });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?controlled-detail=1`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);
    await page.evaluate(() => window.resolveSessionDetail(true));
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 2);
    // As above, the non-retryable detail failure forces the re-arm to be
    // owned by SessionMonitor rather than apiRead's retry policy.
    await page.evaluate(() => window.resolveSessionDetail(400));
    await page.getByRole('alert').waitFor();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 3);
    await page.evaluate(() => window.resolveSessionDetail(true));
  } finally { await browser.close(); await server.close(); }
});

test('cancellation retains current-scope SSE work, while a scope transition drops stale work', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.clock.install({ time: new Date('2026-01-01T00:00:00Z') });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.getByRole('button', { name: 'Cancel', exact: true }).click();
    await page.waitForFunction(() => window.sessionListAborts === 1);
    // Cancellation retains the batch but must not create an unsolicited new
    // request; the user's next refresh owns the same current-scope work.
    await page.clock.fastForward(1_000);
    assert.equal(await page.evaluate(() => window.sessionListReads), 2);
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.getByRole('button', { name: 'Cancel', exact: true }).click();
    await page.waitForFunction(() => window.sessionListAborts === 2);
    await page.clock.fastForward(1_000);
    assert.equal(await page.evaluate(() => window.sessionListReads), 3,
      'cancelling a manual refresh must not let its finally block restart the retained batch');

    await page.getByRole('button', { name: 'Simulate other credential event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.clock.fastForward(1_000);
    assert.equal(await page.evaluate(() => window.sessionListReads), 4,
      'the next real SSE clears cancellation once and schedules exactly one refresh');

    await page.getByRole('button', { name: 'Queue stale session event', exact: true }).click();
    await page.locator('.session-controls').getByLabel('Model', { exact: true }).fill('new-update');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 5);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.clock.fastForward(1_000);
    assert.equal(await page.evaluate(() => window.sessionListReads), 5,
      'the queued old-update event cannot run after the new scope snapshot');
  } finally { await browser.close(); await server.close(); }
});

test('a successful manual refresh confirms a cancelled selected-detail batch before later unrelated SSE work', { timeout: 45_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.clock.install({ time: new Date('2026-01-01T00:00:00Z') });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?controlled-detail=1`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 1);
    await page.evaluate(() => window.resolveSessionDetail(true));
    await page.getByRole('button', { name: 'Simulate session event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.getByRole('button', { name: 'Cancel', exact: true }).click();
    await page.waitForFunction(() => window.sessionListAborts === 1);

    // The user explicitly observes both lanes.  That confirmation must
    // consume the cancelled batch rather than merely suppress its timer.
    await page.getByRole('button', { name: 'Refresh', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.waitForFunction(() => window.sessionDetailReads === 2);
    await page.evaluate(() => window.resolveSessionDetail(true));
    await settleRenderedRefresh(page, 3);

    await page.getByRole('button', { name: 'Simulate other credential event', exact: true }).click();
    await page.clock.fastForward(500);
    await page.waitForFunction(() => window.sessionListReads === 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 4);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 2,
      'the unrelated event refreshes its tenant list only; it cannot replay the selected detail already confirmed manually');
  } finally { await browser.close(); await server.close(); }
});


test('a new confirmed start reads active-page membership once and keeps exact refreshes scoped', { timeout: 45_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?membership=1`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 1);
    await page.locator('.session-controls').getByRole('combobox', { name: /^Session state/ }).selectOption('active');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 2);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, 2);
    await page.evaluate(() => { window.sessionReadTrace = []; });
    const baseline = process.env.MTC_SESSION_REFRESH_BASELINE === '1';
    await page.getByRole('button', { name: 'Start new active session', exact: true }).click();
    await page.waitForFunction(() => window.sessionListReads === 3);
    await page.evaluate(() => window.resolveSessionList(true));
    if (baseline) {
      await page.waitForFunction(() => window.sessionListReads === 4);
      await page.evaluate(() => window.resolveSessionList(true));
    }
    await page.getByRole('button', { name: 'Open New active session', exact: true }).waitFor();
    const expected = baseline ? 4 : 3;
    await settleRenderedRefresh(page, expected);
    const scope = { tenant_external_id: 'default', state: 'active', key_id: null, q: null, model: null };
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace), (baseline ? ['summary', 'list'] : ['list']).map(kind => ({ kind, scope })));
    // An already loaded identity keeps the exact-summary lane.
    await page.evaluate(() => { window.sessionReadTrace = []; });
    await page.getByRole('button', { name: 'Start new active session', exact: true }).click();
    await page.waitForFunction(expected => window.sessionListReads === expected, expected + 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, expected + 1);
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace), [{ kind: 'summary', scope }]);
    // Terminal membership still uses the same server-side active filter.
    await page.evaluate(() => { window.sessionReadTrace = []; });
    await page.getByRole('button', { name: 'Finish new active session', exact: true }).click();
    await page.waitForFunction(expected => window.sessionListReads === expected, expected + 2);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, expected + 2);
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace), [{ kind: 'list', scope }]);
    assert.equal(await page.getByRole('button', { name: 'Open New active session', exact: true }).count(), 0);
    // A qualified filter retains exact reads and an excluded start adds no row.
    await page.locator('.session-controls').getByLabel('Model', { exact: true }).fill('unrelated-model');
    await page.getByRole('button', { name: 'Apply filters', exact: true }).click();
    await page.waitForFunction(expected => window.sessionListReads === expected, expected + 3);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, expected + 3);
    await page.evaluate(() => { window.sessionReadTrace = []; });
    await page.getByRole('button', { name: 'Start new active session', exact: true }).click();
    await page.waitForFunction(expected => window.sessionListReads === expected, expected + 4);
    await page.evaluate(() => window.resolveSessionList(true));
    await settleRenderedRefresh(page, expected + 4);
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace), [{ kind: 'summary', scope: { ...scope, model: 'unrelated-model' } }]);
    assert.equal(await page.getByRole('button', { name: 'Open New active session', exact: true }).count(), 0);
  } finally { await browser.close(); await server.close(); }
});


test('a late session detail cannot cross an authorized fixture tenant switch', { timeout: 45_000 }, async context => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/session-loading.html?tenant-scope=1`);
    await page.waitForFunction(() => window.sessionListReads === 1);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.getByRole('button', { name: 'Open Tenant A session', exact: true }).waitFor();
    await page.waitForFunction(() => window.tenantDetailReads.length === 1);
    assert.deepEqual(await page.evaluate(() => window.tenantDetailReads), [
      { tenant: 'tenant-a', keyId: 'fixture-key', sessionId: 'fixture-session', aborted: false, completed: false },
    ]);

    // Both synthetic tenants allow the same key/session IDs, so identity-only
    // fencing cannot conceal a tenant-scope mistake.
    await page.getByRole('combobox', { name: 'Fixture tenant', exact: true }).selectOption('tenant-b');
    await page.waitForFunction(() => window.sessionListReads === 2);
    assert.equal(await page.locator('.session-detail').count(), 0);
    assert.equal(await page.getByRole('button', { name: 'Open Tenant A session', exact: true }).count(), 0);
    await page.evaluate(() => window.resolveSessionList(true));
    await page.getByRole('button', { name: 'Open Tenant B session', exact: true }).waitFor();
    await page.locator('.session-detail').getByRole('heading', { name: 'Tenant B session', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Agent and request timing', exact: true }).click();
    await page.locator('.session-detail').getByText('tenant-b-model', { exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => window.tenantDetailReads), [
      { tenant: 'tenant-a', keyId: 'fixture-key', sessionId: 'fixture-session', aborted: true, completed: false },
      { tenant: 'tenant-b', keyId: 'fixture-key', sessionId: 'fixture-session', aborted: false, completed: true },
    ]);
    assert.deepEqual(await page.evaluate(() => window.sessionReadTrace.map(read => read.scope.tenant_external_id)), ['tenant-a', 'tenant-b']);

    const denied = await page.evaluate(async () => {
      const path = '/internal/v1/sessions/fixture-session';
      return Promise.all([
        fetch(`${path}?tenant_external_id=tenant-c&key_id=fixture-key`).then(response => response.status),
        fetch(`${path}?tenant_external_id=tenant-b&key_id=other-key`).then(response => response.status),
      ]);
    });
    assert.deepEqual(denied, [403, 403], 'the synthetic reader rejects tenants and keys outside its declared scope');

    await page.evaluate(() => window.releaseTenantADetail());
    await page.waitForFunction(() => window.tenantDetailReads.every(read => read.completed));
    await settleRenderedRefresh(page, 2);
    assert.equal(await page.locator('.session-detail').count(), 1);
    assert.equal(await page.locator('.session-detail').getByRole('heading', { name: 'Tenant B session', exact: true }).count(), 1);
    assert.equal(await page.locator('.session-detail .session-event-model').innerText(), 'tenant-b-model');
    assert.equal(await page.getByText('tenant-a-model', { exact: true }).count(), 0);
    assert.equal(await page.getByRole('button', { name: 'Open Tenant A session', exact: true }).count(), 0);
    assert.equal(await page.evaluate(() => window.sessionDetailReads), 2, 'late completion cannot reopen or refetch the previous tenant detail');
  } finally { await browser.close(); await server.close(); }
});
