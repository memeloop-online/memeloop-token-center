import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import { chromium, type Browser, type Page } from 'playwright';

import { localChromiumExecutable } from './support/browser-executable.js';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';

type FixtureRequest = { method: string; path: string; body?: string };
type FixtureSnapshot = { calls: string[]; requests: FixtureRequest[] };

const webRoot = fileURLToPath(new URL('..', import.meta.url));

async function snapshot(page: Page): Promise<FixtureSnapshot> {
  return page.evaluate(() => {
    const fixture = (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture;
    return { calls: [...fixture.calls], requests: fixture.requests.map(request => ({ ...request })) };
  });
}

async function releaseClientEdit(page: Page, status: number) {
  await page.evaluate((status) => {
    const fixture = (window as unknown as { credentialFixture: { releaseClientEdit: (status: number) => void } }).credentialFixture;
    fixture.releaseClientEdit(status);
  }, status);
}

async function releaseCredentialValueSave(page: Page, status: number) {
  await page.evaluate((status) => {
    (window as unknown as { releaseCredentialValueSave: (status: number) => void }).releaseCredentialValueSave(status);
  }, status);
}

async function releaseClientListPage(page: Page) {
  await page.evaluate(() => {
    (window as unknown as { releaseClientListPage: () => void }).releaseClientListPage();
  });
}

async function nextPaint(page: Page) {
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}

async function openRowEditor(page: Page, alias: string) {
  const row = page.getByRole('group', { name: alias, exact: true });
  await row.getByRole('button', { name: 'More actions', exact: true }).click();
  await page.getByRole('menuitem', { name: 'Edit', exact: true }).click();
  const editor = page.locator('.credential-edit-panel');
  await editor.waitFor();
  return editor;
}

async function configureRefreshFilter(page: Page) {
  await page.getByRole('combobox', { name: 'Status', exact: true }).selectOption('all');
  await page.getByRole('combobox', { name: 'Created via', exact: true }).selectOption('manual');
  await page.getByRole('searchbox').fill('refresh');
  await page.waitForFunction(() => {
    const calls = (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.calls;
    return calls.some(call => {
      if (!call.startsWith('/internal/v1/keys?')) return false;
      const params = new URL(call, location.origin).searchParams;
      return params.get('search') === 'refresh' && params.get('creation_source') === 'manual' && !params.has('status');
    });
  });
  await page.getByText('Refresh target 001', { exact: true }).waitFor();
}

test('client credential saves finish after Back while refreshes preserve current filters, pages, and drafts', { timeout: 120_000 }, async (context) => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required');
    return context.skip('Chromium runtime required');
  }
  const server = await createIsolatedFixtureServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser: Browser = await chromium.launch({ executablePath, headless: true });
  const open = async (query: string) => {
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await page.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?${query}`);
    return page;
  };
  try {
    const completed = await open('scenario=client-form&multiple-policies&multi-client-edit');
    let editor = await openRowEditor(completed, 'Research workspace');
    await editor.locator('#root_max_concurrency').waitFor();
    await editor.getByRole('textbox', { name: 'Credential alias', exact: true }).fill('Renamed after Back');
    await editor.locator('#root_max_concurrency').fill('7');
    await editor.getByRole('button', { name: 'Save', exact: true }).click();
    await completed.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'PATCH' && request.path.endsWith('/key-form/alias')).length === 1);
    const back = completed.locator('.create-journey > .journey-heading [data-workspace-toggle]');
    assert.equal(await back.isEnabled(), true);
    await back.click();
    editor = await openRowEditor(completed, 'Other workspace');
    const secondDraft = editor.getByRole('textbox', { name: 'Credential alias', exact: true });
    await secondDraft.fill('Preserved replacement draft');
    const beforeCompletion = await snapshot(completed);
    await releaseClientEdit(completed, 200);
    await completed.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.some(request => request.method === 'PUT' && request.path.endsWith('/key-form/policy')));
    await completed.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.calls.filter(call => call.startsWith('/internal/v1/keys?')).length > count, beforeCompletion.calls.filter(call => call.startsWith('/internal/v1/keys?')).length);
    assert.equal(await editor.isVisible(), true, 'the late first save cannot close the replacement editor');
    assert.equal(await secondDraft.inputValue(), 'Preserved replacement draft', 'the late first save cannot replace the replacement draft');
    assert.equal(await completed.getByText('Saved changes to Renamed after Back.', { exact: true }).count(), 0, 'late completion does not publish into the replacement workspace');
    await completed.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    await completed.getByRole('group', { name: 'Renamed after Back', exact: true }).waitFor();
    editor = await openRowEditor(completed, 'Renamed after Back');
    await editor.locator('#root_max_concurrency').waitFor();
    assert.equal(await editor.locator('#root_max_concurrency').inputValue(), '1', 'a completed save clears its policy draft even after the editor was replaced');
    await completed.close();

    const partial = await open('scenario=client-form&multi-client-edit&fail-client-policy');
    editor = await openRowEditor(partial, 'Research workspace');
    await editor.locator('#root_max_concurrency').waitFor();
    await editor.getByRole('textbox', { name: 'Credential alias', exact: true }).fill('Partial rename');
    await editor.locator('#root_max_concurrency').fill('8');
    await editor.getByRole('button', { name: 'Save', exact: true }).click();
    await partial.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'PATCH' && request.path.endsWith('/key-form/alias')).length === 1);
    await partial.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    await partial.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    const createDraft = partial.locator('#root_alias');
    await createDraft.fill('Preserved create draft');
    await releaseClientEdit(partial, 200);
    const partialNotice = partial.locator('.management-layout > article').getByText('Some changes were saved, but policy and limits could not be saved. fixture client policy failed', { exact: false });
    await partialNotice.waitFor({ state: 'attached' });
    assert.equal(await createDraft.inputValue(), 'Preserved create draft', 'partial failure after Back preserves the replacement create draft');
    assert.equal(await partial.locator('.create-journey [role="alert"]').filter({ hasText: 'fixture client policy failed' }).count(), 0, 'the list-level partial-save failure stays outside the replacement form');
    await partial.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    await partialNotice.waitFor();
    await partial.getByRole('group', { name: 'Partial rename', exact: true }).waitFor();
    await partial.close();

    const scoped = await open('scenario=client-form&multi-client-edit&switch-tenant');
    editor = await openRowEditor(scoped, 'Research workspace');
    await editor.locator('#root_max_concurrency').waitFor();
    await editor.getByRole('textbox', { name: 'Credential alias', exact: true }).fill('Scope-stopped rename');
    await editor.locator('#root_max_concurrency').fill('9');
    await editor.getByRole('button', { name: 'Save', exact: true }).click();
    await scoped.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'PATCH' && request.path.endsWith('/key-form/alias')).length === 1);
    await scoped.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await scoped.getByText('Tenant tenant-b', { exact: true }).waitFor();
    await scoped.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.calls.some(call => call.startsWith('/internal/v1/keys?') && call.includes('tenant_external_id=tenant-b')));
    const afterScope = await snapshot(scoped);
    await releaseClientEdit(scoped, 200);
    await nextPaint(scoped);
    const scopeStopped = await snapshot(scoped);
    assert.equal(scopeStopped.requests.filter(request => request.method === 'PUT' && request.path.endsWith('/key-form/policy')).length, 0, 'a scope change terminates later sections of an already submitted save');
    assert.equal(scopeStopped.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, afterScope.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, 'the stale scope completion does not reload the replacement scope');
    await scoped.close();

    const deletion = await open('scenario=client-lifecycle&pending-delete');
    await deletion.getByText('Manual workspace', { exact: true }).waitFor();
    await deletion.getByText('API workspace', { exact: true }).waitFor();
    await deletion.getByRole('button', { name: 'Select current page', exact: true }).click();
    await deletion.getByRole('button', { name: 'Delete selected (2)', exact: true }).waitFor();
    editor = await openRowEditor(deletion, 'Manual workspace');
    await editor.getByRole('textbox', { name: 'Credential alias', exact: true }).fill('Pending manual rename');
    await editor.getByRole('button', { name: 'Save', exact: true }).click();
    await deletion.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.some(request => request.method === 'PATCH' && request.path.endsWith('/key-manual/alias')));
    await deletion.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    await deletion.getByRole('button', { name: 'Delete selected (1)', exact: true }).waitFor();
    await deletion.getByRole('button', { name: 'Select current page', exact: true }).click();
    await deletion.getByRole('button', { name: 'Delete selected (1)', exact: true }).click();
    await deletion.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await deletion.getByText('1 credentials deleted.', { exact: false }).waitFor();
    const deletionBodies = (await snapshot(deletion)).requests.filter(request => request.path === '/internal/v1/keys/delete').map(request => JSON.parse(request.body ?? '{}'));
    assert.deepEqual(deletionBodies, [{ tenant_external_id: 'default', key_ids: ['key-api'] }], 'bulk deletion excludes a credential with an in-flight save');
    await releaseClientEdit(deletion, 200);
    await deletion.getByRole('group', { name: 'Pending manual rename', exact: true }).waitFor();
    await deletion.close();

    const closedValue = await open('scenario=client-copy&pending-value-save');
    await closedValue.getByText('Copyable client', { exact: true }).waitFor();
    editor = await openRowEditor(closedValue, 'Copyable client');
    const oldValue = editor.getByLabel('Original credential value', { exact: true });
    await closedValue.waitForFunction(() => document.querySelector<HTMLInputElement>('[aria-label="Credential value"] input')?.value === 'mtc_client_copied');
    await oldValue.fill('mtc_client_pending_closed_value');
    await editor.getByRole('button', { name: 'Save credential', exact: true }).click();
    await closedValue.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.some(request => request.method === 'PUT' && request.path === '/internal/v1/keys/key-copy/credential'));
    await closedValue.locator('.create-journey > .journey-heading [data-workspace-toggle]').click();
    editor = await openRowEditor(closedValue, 'Copyable client');
    const replacementDraft = editor.getByRole('textbox', { name: 'Credential alias', exact: true });
    await replacementDraft.fill('Replacement value editor draft');
    await closedValue.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-copy/copy').length === 2);
    const beforeClosedRelease = await snapshot(closedValue);
    const copiesBeforeRelease = beforeClosedRelease.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-copy/copy').length;
    await releaseCredentialValueSave(closedValue, 200);
    await nextPaint(closedValue);
    const afterClosedRelease = await snapshot(closedValue);
    assert.equal(await editor.isVisible(), true, 'a closed value editor cannot close its replacement');
    assert.equal(await replacementDraft.inputValue(), 'Replacement value editor draft', 'a closed value editor cannot replace the replacement draft');
    assert.equal(await closedValue.getByText('Credential saved and read back.', { exact: true }).count(), 0, 'a closed value editor does not publish a late saved message');
    assert.equal(afterClosedRelease.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, beforeClosedRelease.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, 'a closed value editor does not trigger a late list refresh');
    assert.equal(afterClosedRelease.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-copy/copy').length, copiesBeforeRelease, 'a closed value editor skips the late readback and callback');
    await closedValue.close();

    const switchedValue = await open('scenario=client-copy&pending-value-save&scope-switch');
    await switchedValue.getByText('Copyable client', { exact: true }).waitFor();
    editor = await openRowEditor(switchedValue, 'Copyable client');
    await switchedValue.waitForFunction(() => document.querySelector<HTMLInputElement>('[aria-label="Credential value"] input')?.value === 'mtc_client_copied');
    await editor.getByLabel('Original credential value', { exact: true }).fill('mtc_client_pending_scoped_value');
    await editor.getByRole('button', { name: 'Save credential', exact: true }).click();
    await switchedValue.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.some(request => request.method === 'PUT' && request.path === '/internal/v1/keys/key-copy/credential'));
    await switchedValue.getByRole('button', { name: 'Switch tenant', exact: true }).click();
    await switchedValue.getByText('Tenant tenant-b', { exact: true }).waitFor();
    await switchedValue.waitForFunction(() => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.calls.some(call => call.startsWith('/internal/v1/keys?') && call.includes('tenant_external_id=tenant-b')));
    const beforeScopedRelease = await snapshot(switchedValue);
    await releaseCredentialValueSave(switchedValue, 200);
    await nextPaint(switchedValue);
    const afterScopedRelease = await snapshot(switchedValue);
    assert.equal(afterScopedRelease.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, beforeScopedRelease.calls.filter(call => call.startsWith('/internal/v1/keys?')).length, 'a tenant switch prevents the late value callback from refreshing');
    assert.equal(afterScopedRelease.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-copy/copy').length, beforeScopedRelease.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys/key-copy/copy').length, 'a tenant switch prevents the late readback and callback');
    assert.equal(await switchedValue.getByText('Credential saved and read back.', { exact: true }).count(), 0, 'a tenant switch keeps the late value result silent');
    await switchedValue.close();

    const refresh = await open('scenario=client-form&client-refresh&late-client-refresh');
    await refresh.getByText('Refresh target 001', { exact: true }).waitFor();
    await configureRefreshFilter(refresh);
    await refresh.locator('.load-more button').click();
    await refresh.getByText('Refresh target 101', { exact: true }).waitFor();
    const beforeStatusRefresh = await snapshot(refresh);
    const rowToSuspend = refresh.getByRole('group', { name: 'Refresh target 002', exact: true });
    await rowToSuspend.getByRole('button', { name: 'More actions', exact: true }).click();
    await refresh.getByRole('menuitem', { name: 'Suspend credential', exact: true }).click();
    await refresh.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length > count, beforeStatusRefresh.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length);
    editor = await openRowEditor(refresh, 'Refresh target 101');
    const retainedDraft = editor.getByRole('textbox', { name: 'Credential alias', exact: true });
    await retainedDraft.fill('Retained across two-page refresh');
    await releaseClientListPage(refresh);
    await refresh.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length >= count + 2, beforeStatusRefresh.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length);
    const refreshed = await snapshot(refresh);
    const refreshReads = refreshed.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).slice(-2);
    assert.equal(refreshReads.length, 2);
    assert.ok(refreshReads.every(request => new URL(request.path, origin).searchParams.get('search') === 'refresh' && new URL(request.path, origin).searchParams.get('creation_source') === 'manual'), 'a save refresh keeps the active filters');
    assert.equal(refreshReads[0]!.path.includes('before_id='), false);
    assert.equal(refreshReads[1]!.path.includes('before_id='), true, 'a save refresh reloads every page the operator already loaded');
    assert.equal(await refresh.getByRole('searchbox', { includeHidden: true }).inputValue(), 'refresh');
    assert.equal(await refresh.getByRole('combobox', { name: 'Created via', exact: true, includeHidden: true }).inputValue(), 'manual');
    assert.equal(await editor.isVisible(), true, 'a refresh preserves the object being edited');
    assert.equal(await retainedDraft.inputValue(), 'Retained across two-page refresh', 'a refresh preserves the active edit draft');
    await refresh.close();

    const coalesced = await open('scenario=client-form&client-refresh&pending-client-more');
    await coalesced.getByText('Refresh target 001', { exact: true }).waitFor();
    await configureRefreshFilter(coalesced);
    const beforeLoadMore = await snapshot(coalesced);
    await coalesced.locator('.load-more button').click();
    await coalesced.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length > count, beforeLoadMore.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length);
    const pendingMore = await snapshot(coalesced);
    const pendingMoreReads = pendingMore.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length;
    const pendingRow = coalesced.getByRole('group', { name: 'Refresh target 002', exact: true });
    await pendingRow.getByRole('button', { name: 'More actions', exact: true }).click();
    await coalesced.getByRole('menuitem', { name: 'Suspend credential', exact: true }).click();
    await coalesced.getByText('Suspended Refresh target 002', { exact: true }).waitFor();
    await nextPaint(coalesced);
    const afterQueuedRefresh = await snapshot(coalesced);
    assert.equal(afterQueuedRefresh.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length, pendingMoreReads, 'a later list refresh waits for the active cursor request');
    const pendingLoadMore = coalesced.locator('.load-more button');
    assert.equal(await pendingLoadMore.isDisabled(), true, 'the queued refresh does not replace loading-more with an actionable state');
    assert.equal(await pendingLoadMore.innerText(), 'Loading…');
    await releaseClientListPage(coalesced);
    await coalesced.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length >= count + 2, pendingMoreReads);
    const coalescedReads = (await snapshot(coalesced)).requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).slice(-2);
    assert.equal(coalescedReads[0]!.path.includes('before_id='), false);
    assert.equal(coalescedReads[1]!.path.includes('before_id='), true, 'the queued refresh reloads pages completed by the active cursor request');
    assert.equal(await coalesced.locator('.load-more button').count(), 0, 'coalesced refresh completes instead of leaving the list in loading-more');
    await coalesced.close();

    const staleRefresh = await open('scenario=client-form&client-refresh&late-client-refresh');
    await staleRefresh.getByText('Refresh target 001', { exact: true }).waitFor();
    await configureRefreshFilter(staleRefresh);
    await staleRefresh.locator('.load-more button').click();
    await staleRefresh.getByText('Refresh target 101', { exact: true }).waitFor();
    const beforeStaleRefresh = await snapshot(staleRefresh);
    const staleRow = staleRefresh.getByRole('group', { name: 'Refresh target 002', exact: true });
    await staleRow.getByRole('button', { name: 'More actions', exact: true }).click();
    await staleRefresh.getByRole('menuitem', { name: 'Suspend credential', exact: true }).click();
    await staleRefresh.waitForFunction((count) => (window as unknown as { credentialFixture: FixtureSnapshot }).credentialFixture.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length > count, beforeStaleRefresh.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length);
    await staleRefresh.getByRole('searchbox').fill('Refresh target 001');
    await staleRefresh.getByText('Showing 1 of 1 loaded credentials.', { exact: true }).waitFor();
    editor = await openRowEditor(staleRefresh, 'Refresh target 001');
    const staleDraft = editor.getByRole('textbox', { name: 'Credential alias', exact: true });
    await staleDraft.fill('Current draft survives stale page');
    const beforeLateLoad = await snapshot(staleRefresh);
    await releaseClientListPage(staleRefresh);
    await nextPaint(staleRefresh);
    const afterLateLoad = await snapshot(staleRefresh);
    assert.equal(afterLateLoad.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length, beforeLateLoad.requests.filter(request => request.method === 'GET' && request.path.startsWith('/internal/v1/keys?')).length, 'a late old page cannot continue into discarded pages');
    assert.equal(await staleRefresh.getByRole('searchbox', { includeHidden: true }).inputValue(), 'Refresh target 001', 'a late old list response cannot cancel the current filter');
    assert.equal(await staleRefresh.getByRole('combobox', { name: 'Created via', exact: true, includeHidden: true }).inputValue(), 'manual');
    assert.equal(await staleRefresh.getByRole('group', { name: 'Refresh target 002', exact: true, includeHidden: true }).count(), 0, 'a late old list response cannot overwrite the filtered page');
    assert.equal(await staleRefresh.getByText('Showing 1 of 1 loaded credentials.', { exact: true }).count(), 1, 'a late old broad page cannot restore discarded pagination');
    assert.equal(await editor.isVisible(), true, 'a late old list response cannot close the active editor');
    assert.equal(await staleDraft.inputValue(), 'Current draft survives stale page', 'a late old list response cannot discard the active draft');
    await staleRefresh.close();
  } finally {
    await browser.close();
    await server.close();
  }
});
