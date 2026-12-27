import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createServer } from 'vite';

test('generation refresh distinguishes failure, loading and recovered empty data', { timeout: 30_000 }, async context => {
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
  const runningJob = {
    job_id: '019f0000-0000-7000-8000-0000000000b2',
    created_at: 1_700_000_000_000,
    updated_at: 1_700_000_000_000,
    completed_at: null,
    model: 'fixture-video-running',
    driver: 'http-json',
    billing_unit: 'job',
    status: 'running',
    can_cancel: true,
    upstream_job_id: null,
    estimated_units: 1,
    billed_units: null,
    cost: '0',
    error_code: null,
    result: null,
    assets: [],
  };
  const cancelledJob = { ...runningJob, status: 'cancelled', can_cancel: false, completed_at: 1_700_000_100_000 };
  try {
    const page = await browser.newPage({ viewport: { width: 390, height: 900 } });
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    let phase: 'fail' | 'recover' | 'job' = 'fail';
    let release: (() => void) | undefined;
    const received = new Promise<void>(resolve => { release = resolve; });
    let finish: (() => void) | undefined;
    const pending = new Promise<void>(resolve => { finish = resolve; });
    let jobServed = false;
    let staleRead: (() => void) | undefined;
    const staleReadInFlight = new Promise<void>(resolve => { staleRead = resolve; });
    let releaseStale: (() => void) | undefined;
    const staleGate = new Promise<void>(resolve => { releaseStale = resolve; });
    let staleAnswered: (() => void) | undefined;
    const staleResponse = new Promise<void>(resolve => { staleAnswered = resolve; });
    await page.route('**/self/v1/generations?*', async route => {
      assert.equal(route.request().method(), 'GET', 'this test never writes a generation');
      if (phase === 'fail') return route.fulfill({ status: 503, json: { error: { message: 'fixture unavailable' } } });
      if (phase === 'job') {
        if (!jobServed) { jobServed = true; return route.fulfill({ json: [runningJob] }); }
        // Every later read is stale: the job has already settled locally.
        staleRead!();
        await staleGate;
        return route.fulfill({ json: [runningJob] }).then(() => staleAnswered!(), () => staleAnswered!());
      }
      release!();
      await pending;
      return route.fulfill({ json: [] });
    });
    await page.route('**/self/v1/generations/*', route => {
      assert.equal(route.request().method(), 'DELETE', 'the only per-job call is the cancellation');
      return route.fulfill({ json: cancelledJob });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/generation-list.html`);
    await page.getByRole('alert').waitFor();
    assert.equal(await page.getByText('No generation jobs', { exact: true }).count(), 0, 'failed initial load must not claim an empty result');
    phase = 'recover';
    await page.getByRole('button', { name: 'Refresh generation jobs' }).click();
    await received;
    assert.ok(await page.getByRole('button', { name: 'Loading…' }).isDisabled());
    finish!();
    await page.getByText('No generation jobs', { exact: true }).waitFor();
    assert.equal(await page.getByRole('alert').count(), 0, 'successful refresh must clear its prior load error');
    assert.equal(await page.locator('.self-generations').evaluate(el => getComputedStyle(el).boxShadow), 'none');

    // A stale in-flight read must not overwrite a settled cancellation.
    phase = 'job';
    await page.getByRole('button', { name: 'Refresh generation jobs' }).click();
    const row = page.locator('.self-generations tbody tr', { hasText: 'fixture-video-running' });
    await row.getByText('Running', { exact: true }).waitFor();
    await staleReadInFlight;
    await row.getByRole('button', { name: 'Cancel job', exact: true }).click();
    const confirmation = page.getByRole('dialog', { name: 'Confirm action', exact: true });
    await confirmation.getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await row.getByText('Cancelled', { exact: true }).waitFor();
    releaseStale!();
    await staleResponse;
    assert.equal(await row.getByText('Cancelled', { exact: true }).count(), 1, 'a stale read must not overwrite the settled cancellation');
    assert.equal(await row.getByText('Running', { exact: true }).count(), 0, 'the job must not regress to its pre-cancellation status');
    await page.getByText('The job was cancelled and its reservation was refunded.').waitFor();
  } finally { await browser.close(); await server.close(); }
});
