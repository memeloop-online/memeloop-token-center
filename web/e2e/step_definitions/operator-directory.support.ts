import assert from 'node:assert/strict';
import type { Page, Request } from 'playwright';
import { runtime } from '../support/runtime.js';

export const directoryPaths = ['/internal/v1/upstreams', '/internal/v1/provider-types'];
type DirectoryEvidence = { phase: string; directoryReads: Map<string, Request> };

export function directoryPath(request: Request) {
  const url = new URL(request.url());
  return request.method() === 'GET' && url.origin === runtime.oidc!.origin && directoryPaths.includes(url.pathname)
    ? url.pathname : undefined;
}

export async function waitForDirectoryReads(page: Page, record: DirectoryEvidence) {
  await Promise.all(directoryPaths.map(async path => {
    // Only reuse reads seen since the last navigation/action boundary.
    const request = record.directoryReads.get(path) ?? await page.waitForRequest(request => directoryPath(request) === path);
    const response = await request.response();
    assert.ok(response, `${record.phase}: ${path} did not return a response`);
    assert.equal(response.status(), 200, `${record.phase}: ${path}`);
    assert.equal(await response.finished(), null, `${record.phase}: ${path} did not finish`);
  }));
}

export async function waitForOverview(page: Page, record: DirectoryEvidence) {
  // Trends and monitoring load independently. A populated snapshot mounts
  // the quota reader, which starts a second batch even for non-quota accounts.
  await page.locator('.overview-trends .overview-trend-grid').waitFor();
  await page.locator('.operator-monitoring .monitoring-top-panel').waitFor();
  if (await page.locator('.monitoring-top-list').count()) await waitForDirectoryReads(page, record);
}
