import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium, type Page } from 'playwright';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

const baseJob = {
  created_at: 1_700_000_000_000,
  updated_at: 1_700_000_000_000,
  completed_at: null,
  driver: 'http-json',
  billing_unit: 'job',
  upstream_job_id: null,
  estimated_units: 1,
  billed_units: 1,
  cost: '0.29',
  error_code: null,
  result: null,
  assets: [],
  tenant_external_id: 'alpha',
  key_id: '019f0000-0000-7000-8000-000000000098',
  key_alias: 'Fixture key',
  currency: 'USD',
};
const queuedJob = { ...baseJob, job_id: '019f0000-0000-7000-8000-000000000099', model: 'fixture-video-queued', status: 'queued', can_cancel: true };
const runningJob = { ...baseJob, job_id: '019f0000-0000-7000-8000-000000000096', model: 'fixture-video-running', status: 'running', can_cancel: false };
const doneJob = {
  ...baseJob,
  job_id: '019f0000-0000-7000-8000-000000000097',
  model: 'fixture-image-done',
  status: 'succeeded',
  can_cancel: false,
  completed_at: 1_700_000_100_000,
  result: { text: 'fixture result' },
  assets: [{ asset_id: '019f0000-0000-7000-8000-0000000000a1', index: 0, mime_type: 'image/png', size_bytes: 12345, filename: 'fixture-image.png' }],
};
const betaJob = { ...baseJob, job_id: '019f0000-0000-7000-8000-000000000095', model: 'fixture-image-beta', status: 'succeeded', can_cancel: false, completed_at: 1_700_000_100_000, tenant_external_id: 'beta' };

async function settle(page: Page) {
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}

test('generation workspace keeps job lifecycle distinct from request traffic and stacks on mobile', { timeout: 60_000 }, async context => {
  const executablePath = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH ?? chromium.executablePath();
  if (!existsSync(executablePath)) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium runtime is required');
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer!.address();
  assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ executablePath, headless: true });
  const artifacts = fileURLToPath(new URL('../e2e-artifacts/ui-system/generation-workspace/', import.meta.url));
  await mkdir(artifacts, { recursive: true });
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    let listReads = 0;
    let holdAlpha = false;
    let alphaArrived: (() => void) | undefined;
    const alphaInFlight = new Promise<void>(resolve => { alphaArrived = resolve; });
    let releaseAlpha: (() => void) | undefined;
    const alphaGate = new Promise<void>(resolve => { releaseAlpha = resolve; });
    let alphaAnswered: (() => void) | undefined;
    const alphaHandled = new Promise<void>(resolve => { alphaAnswered = resolve; });
    await page.route('**/internal/v1/generations?**', async route => {
      listReads += 1;
      const tenant = new URL(route.request().url()).searchParams.get('tenant_external_id');
      if (tenant === 'beta') return route.fulfill({ json: [betaJob] });
      if (holdAlpha) {
        alphaArrived!();
        await alphaGate;
        return route.fulfill({ json: [queuedJob, runningJob, doneJob] }).finally(() => alphaAnswered!());
      }
      return route.fulfill({ json: [queuedJob, runningJob, doneJob] });
    });
    const jobReads: string[] = [];
    page.on('request', request => {
      const pathname = new URL(request.url()).pathname;
      if (pathname.startsWith('/internal/v1/generations/')) jobReads.push(`${request.method()} ${pathname}`);
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/generation-workspace.html`);
    const panel = page.locator('.operator-generations');
    await panel.getByText('fixture-video-queued').waitFor();
    assert.equal(await panel.getByRole('button', { name: 'More actions', exact: true }).count(), 0,
      'generation jobs do not hide request review behind a generic menu');
    assert.equal(await panel.getByRole('button', { name: 'Image requests requiring review', exact: true }).count(), 0,
      'request reconciliation belongs to Requests, not generation jobs');

    // Truthful status copy: queued reads Pending, running reads Generating, succeeded reads Completed.
    const queuedRow = panel.locator('tbody tr', { hasText: 'fixture-video-queued' });
    const runningRow = panel.locator('tbody tr', { hasText: 'fixture-video-running' });
    const doneRow = panel.locator('tbody tr', { hasText: 'fixture-image-done' });
    await queuedRow.getByText('Pending', { exact: true }).waitFor();
    await runningRow.getByText('Generating', { exact: true }).waitFor();
    await doneRow.getByText('Completed', { exact: true }).waitFor();
    assert.equal(await doneRow.getByRole('button', { name: 'Cancel', exact: true }).count(), 0, 'finished jobs render no cancel action');
    assert.equal(await runningRow.getByRole('button', { name: 'Cancel', exact: true }).count(), 0, 'running jobs with can_cancel=false render no cancel action');
    assert.equal(await queuedRow.getByRole('button', { name: 'Cancel', exact: true }).isEnabled(), true);

    // Visual artifacts through the real application shell: theme x width.
    for (const theme of ['light', 'dark']) for (const width of [390, 1440]) {
      await page.evaluate(value => { document.documentElement.dataset.theme = value; }, theme);
      await page.setViewportSize({ width, height: 900 });
      await settle(page);
      await page.screenshot({ path: `${artifacts}generation-workspace-${theme}-${width}.png` });
    }
    await page.evaluate(() => { document.documentElement.dataset.theme = 'light'; });
    await page.setViewportSize({ width: 390, height: 900 });
    await settle(page);

    // Mobile stacking: model, status and actions visible without horizontal scrolling.
    assert.equal(await page.locator('.generation-table').evaluate(el => getComputedStyle(el).display), 'block');
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth), true, 'no document-level horizontal overflow');
    for (const selector of ['.generation-model-cell', '.generation-status-cell', '.generation-actions-cell']) {
      const box = await doneRow.locator(selector).boundingBox();
      assert.ok(box && box.x >= 0 && box.x + box.width <= 390, `${selector} fully inside the 390px viewport`);
    }

    // The list is the single source of truth: a settled job opens its result and
    // assets directly, without any per-job read or list refresh.
    const readsBeforeSettled = listReads;
    await doneRow.getByRole('button', { name: 'Details', exact: true }).click();
    const drawer = page.locator('.drawer');
    await drawer.getByText('fixture-image.png').waitFor();
    await drawer.getByText('Completed', { exact: true }).waitFor();
    assert.equal(listReads, readsBeforeSettled, 'settled job selection issues no list refresh');
    assert.deepEqual(jobReads, [], 'settled job selection issues no per-job detail read');
    await drawer.getByRole('button', { name: 'Close', exact: true }).click();
    await drawer.waitFor({ state: 'detached' });

    // An active job still fetches its latest state, through the same list read.
    const activeRefresh = page.waitForRequest(request => request.url().includes('/internal/v1/generations?') && request.method() === 'GET');
    await queuedRow.getByRole('button', { name: 'Details', exact: true }).click();
    await activeRefresh;
    await drawer.getByText('Pending', { exact: true }).waitFor();
    assert.deepEqual(jobReads, [], 'active job refresh reuses the list read, never a per-job detail read');
    await drawer.getByRole('button', { name: 'Close', exact: true }).click();
    await drawer.waitFor({ state: 'detached' });
    await panel.getByRole('button', { name: 'Refresh', exact: true }).waitFor();

    // A stale read for the previous tenant must never overwrite the new scope.
    holdAlpha = true;
    await panel.getByRole('button', { name: 'Refresh', exact: true }).click();
    await alphaInFlight;
    await page.getByLabel('Fixture tenant').selectOption('beta');
    await panel.getByText('fixture-image-beta').waitFor();
    releaseAlpha!();
    await alphaHandled;
    assert.equal(await panel.getByText('fixture-image-beta').count(), 1, 'the beta scope keeps its own jobs');
    assert.equal(await panel.getByText('fixture-video-queued').count(), 0, 'stale alpha read must not overwrite the beta scope');
  } finally { await browser.close(); await server.close(); }
});
