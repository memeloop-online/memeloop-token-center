import assert from 'node:assert/strict';
import { Then } from '@cucumber/cucumber';
import { baseURL } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { operatorCredentialEntryForm } from './dogfood.support.js';

const immutable = 'public, max-age=31536000, immutable';
const operatorChunk = /^\/ui-assets\/assets\/Operator-[A-Za-z0-9_-]{8}\.js$/;
const fingerprinted = /^\/ui-assets\/assets\/[^/]+-[A-Za-z0-9_-]{8}\.(?:js|css)$/;

Then('the operator document stays fresh while Chromium reuses fingerprinted assets', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const resourceTimings = () => page.evaluate(() =>
    performance.getEntriesByType('resource').map((entry) => {
      const timing = entry as PerformanceResourceTiming;
      return {
        url: timing.name,
        path: new URL(timing.name).pathname,
        transfer: timing.transferSize,
        decoded: timing.decodedBodySize,
      };
    }),
  );

  const document = await page.goto('/operator?asset-cache=cold');
  assert.equal(document?.status(), 200);
  assert.equal(document?.headers()['cache-control'], 'no-store');
  const entries = await page.locator('script[type="module"][src], link[rel="stylesheet"][href]').evaluateAll((elements) =>
    elements.map((element) => new URL(element.getAttribute('src') ?? element.getAttribute('href')!, location.href).pathname),
  );
  assert.ok(entries.some((path) => path.endsWith('.js')), 'expected an operator entry script');
  assert.ok(entries.some((path) => path.endsWith('.css')), 'expected an operator stylesheet');
  await operatorCredentialEntryForm(page).waitFor({ state: 'visible' });
  const cold = await resourceTimings();
  const coldOperator = cold.find((entry) => operatorChunk.test(entry.path) && entry.transfer > 0 && entry.decoded > 0);
  assert.ok(coldOperator, 'expected a cold transfer for the lazy Operator chunk');
  for (const path of entries) {
    assert.match(path, fingerprinted);
    assert.ok(cold.some((entry) => entry.path === path && entry.transfer > 0 && entry.decoded > 0), `expected cold bytes for ${path}`);
  }

  // Changing only the document query makes this an ordinary navigation rather than a reload.
  const secondDocument = await page.goto('/operator?asset-cache=warm');
  assert.equal(secondDocument?.status(), 200);
  assert.equal(secondDocument?.headers()['cache-control'], 'no-store');
  await operatorCredentialEntryForm(page).waitFor({ state: 'visible' });
  const warm = await resourceTimings();
  assert.ok(warm.some((entry) => entry.url === coldOperator.url && entry.transfer === 0 && entry.decoded > 0),
    `expected cached bytes for ${coldOperator.path}`);
  for (const path of entries) {
    assert.ok(warm.some((entry) => entry.path === path && entry.transfer === 0 && entry.decoded > 0), `expected cached bytes for ${path}`);
  }

  // Fetch independently of Chromium so headers are checked without warming its cache.
  for (const path of [...entries, coldOperator.path]) {
    const response = await fetch(new URL(path, baseURL));
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('cache-control'), immutable);
    await response.arrayBuffer();
  }
  for (const [path, status] of [
    ['/ui-assets/token-center-icon-32.png', 200],
    ['/ui-assets/assets/missing-Ab_0-cDE.js', 404],
    [entries.find((entry) => entry.endsWith('.js'))!.replace('/assets/', '/assets//'), 200],
  ] as const) {
    const response = await fetch(new URL(path, baseURL));
    assert.equal(response.status, status);
    assert.notEqual(response.headers.get('cache-control'), immutable);
    await response.arrayBuffer();
  }
});
