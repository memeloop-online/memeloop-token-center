import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

for (const refresh of ['poll', 'manual'] as const) {
  test(`Slow ${refresh} history read reaches review without background ticks superseding it`, { timeout: 60_000 }, async context => {
    if (!existsSync(chromium.executablePath())) {
      if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
      context.skip('Chromium not installed'); return;
    }
    let historyReads = 0;
    let releaseHistory: () => void = () => undefined;
    const historyGate = new Promise<void>(resolve => { releaseHistory = resolve; });
    // Serve real HTTP responses so the browser fetch and independent status/history
    // completion paths are exercised, without replacing application timers.
    const server = await createServer({
      root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent',
      server: { host: '127.0.0.1', port: 0 },
      plugins: [{ name: 'slow-runtime-http-fixture', configureServer(server) {
        server.middlewares.use((request, response, next) => {
          const path = request.url?.split('?')[0];
          if (!path?.startsWith('/internal/v1/')) { next(); return; }
          assert.equal(request.headers.authorization, undefined, 'human control reads use the same-origin session without a bearer');
          const send = (value: unknown) => {
            response.setHeader('Content-Type', 'application/json');
            response.end(JSON.stringify(value));
          };
          if (path === '/internal/v1/plugins/runtime-access') {
            send({ can_view_runtime: true, can_manage_runtime: true });
          } else if (path === '/internal/v1/plugin-runtime/history') {
            const read = ++historyReads;
            const history = (status: string) => ({
              runtime_enabled: true, installation_enabled: true, revisions: [], audit: [],
              installations: [{ id: 'slow-job', inventory_id: 'slow-install', actor: 'service:operator', status,
                packages: ['fixture-package'], completed_packages: status === 'review' ? 1 : 0,
                base_revision: 1, review_digest: status === 'review' ? 'exact-review' : null,
                review: null, failure_category: null, created_at: 1, updated_at: 2 }],
            });
            if (read === 1) send(history('installing'));
            else {
              void historyGate.then(() => send(history('review')));
            }
          } else if (path === '/internal/v1/plugin-runtime/installer-network') {
            send({ mode: 'default' });
          } else if (path === '/internal/v1/plugin-runtime') {
            send({ current: { revision: 1, inventory_id: 'baseline', reason: 'initial' }, candidates: [] });
          } else {
            response.statusCode = 404;
            send({ error: { message: 'Unexpected fixture request' } });
          }
        });
      } }],
    });
    await server.listen();
    const address = server.httpServer!.address();
    assert.ok(address && typeof address === 'object');
    const browser = await chromium.launch({ headless: true });
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    try {
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/plugin-runtime.html`);
      await page.getByRole('button', { name: 'Tasks and version records' }).click();
      await page.getByText('slow-install', { exact: true }).waitFor();
      assert.equal(await page.getByRole('button', { name: 'Approve permissions', exact: true }).count(), 0);
      const slowRead = page.waitForRequest(request => new URL(request.url()).pathname === '/internal/v1/plugin-runtime/history');
      if (refresh === 'manual') await page.getByRole('button', { name: 'Refresh runtime', exact: true }).click();
      await slowRead;
      // Keep the response pending across two actual 3-second poll intervals.
      await delay(6500);
      assert.equal(historyReads, 2, 'polling does not start a replacement while the history response is pending');
      releaseHistory();
      const approve = page.getByRole('button', { name: 'Approve permissions', exact: true });
      await approve.waitFor({ timeout: 10_000 });
      assert.equal(await approve.isDisabled(), true, 'permissions still require explicit manifest review');
      await page.getByRole('button', { name: 'Review manifest and requested capabilities' }).waitFor();
    } finally {
      releaseHistory();
      await browser.close();
      await server.close();
    }
  });
}

test('Operator plugin page installs, explicitly reviews, publishes and rolls back despite broken active catalog', { timeout: 60_000 }, async context => {
  if (!existsSync(chromium.executablePath())) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
    context.skip('Chromium not installed'); return;
  }
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer!.address();
  assert.ok(address && typeof address === 'object');
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();
  let releaseInitialHistory: () => void = () => undefined;
  const initialHistoryGate = new Promise<void>((resolve) => { releaseInitialHistory = resolve; });
  let holdInitialHistory = true;
  // The application defaults to Chinese. This contract uses English labels,
  // so establish the locale before I18nProvider reads persisted preferences.
  await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
  try {
    await page.route('**/internal/v1/plugins/runtime-access', async route => {
      assert.equal(route.request().headers().authorization, undefined, 'human control reads use the same-origin session without a bearer');
      await route.fulfill({ json: { can_view_runtime: true, can_manage_runtime: true } });
    });
    let current = { revision: 1, inventory_id: 'baseline', reason: 'initial' };
    const revisions = [current];
    const candidates = [{ inventory_id: 'baseline', staged: true, plugins: { 'retained-plugin': ['1.0.0'] } as Record<string, string[]> }];
    let job: { id: string; inventory_id: string; actor: string; status: string; packages: string[]; completed_packages: number; review_digest: string; review: unknown; failure_category: null; created_at: number; updated_at: number; base_revision: number } | undefined;
    let uninstallConflict = true;
    let ociFail = true;
    let savedNetwork: { mode: string; url?: string; username?: string | null; has_password?: boolean } = { mode: 'default' };
    const networkWrites: Record<string, unknown>[] = [];
    const writes: { path: string; body: any; key?: string }[] = [];
    await page.route('**/internal/v1/plugin-runtime**', async route => {
      const request = route.request();
      assert.equal(request.headers().authorization, undefined, 'human control requests use the same-origin session without a bearer');
      const path = new URL(request.url()).pathname;
      if (request.method() === 'GET') {
        if (path.endsWith('/history')) {
          if (holdInitialHistory) {
            await initialHistoryGate;
            holdInitialHistory = false;
          }
          await route.fulfill({ json: { runtime_enabled: true, installation_enabled: true, revisions, installations: job ? [{ ...job, review: null }] : [], audit: [] } });
        }
        else if (path.endsWith('/installer-network')) await route.fulfill({ json: savedNetwork });
        else if (path.endsWith('/installations/job')) await route.fulfill({ json: job });
        else await route.fulfill({ json: { current, candidates } });
        return;
      }
      const body = request.postDataJSON();
      if (path.endsWith('/installer-network')) {
        networkWrites.push(body);
        savedNetwork = { mode: body.mode, url: body.url, username: body.username, has_password: body.password !== '' };
        await route.fulfill({ json: savedNetwork });
        return;
      }
      writes.push({ path, body, key: request.headers()['idempotency-key'] });
      if (path.endsWith('/release-resolutions')) {
        assert.deepEqual(body, { url: 'https://github.com/example/new/releases/download/v1/plugin.json' });
        await route.fulfill({ json: { id: 'resolved-release', base_revision: 1, descriptor_sha256: 'a'.repeat(64), release_url: body.url, source: 'ghcr.io/example/new', descriptor: { reference: `ghcr.io/example/new@sha256:${'b'.repeat(64)}`, signer: { issuer: 'https://token.actions.githubusercontent.com', identity: 'https://github.com/example/new/.github/workflows/release.yml@refs/tags/v1' } } } });
      } else if (path.endsWith('/installations')) {
        if (body.release_resolution_id) {
          assert.deepEqual(body, { release_resolution_id: 'resolved-release', release_descriptor_sha256: 'a'.repeat(64), packages: [] });
          job = { id: 'job', inventory_id: 'new-inventory', base_revision: 1, packages: [`ghcr.io/example/new@sha256:${'b'.repeat(64)}`], completed_packages: 1, actor: 'service:operator', status: 'review', review_digest: 'review-exact', review: { plugins: [{ id: 'new-plugin', version: '1.0.0', wit_version: '0.2.0', capabilities: [{ kind: 'http', allowed_origins: ['https://api.example.com'] }, { kind: 'group_routing_quota' }, { kind: 'quota_reset_credit' }], contributions: {} }] }, failure_category: null, created_at: 1, updated_at: 2 };
          await route.fulfill({ status: 202, json: job });
        } else if (ociFail) {
          ociFail = false;
          await route.fulfill({ status: 500, json: { error: { message: 'registry unavailable' } } });
        } else {
          assert.deepEqual(body, { packages: [`ghcr.io/example/extra@sha256:${'c'.repeat(64)}`] }, 'manual OCI installation sends only packages');
          // The server derives the plugin set ID from the idempotency key.
          job = { id: 'job-oci', inventory_id: `install-${'d'.repeat(54)}`, base_revision: 5, packages: body.packages, completed_packages: 1, actor: 'service:operator', status: 'registered', review_digest: 'review-oci', review: { plugins: [] }, failure_category: null, created_at: 3, updated_at: 4 };
          const generated = { inventory_id: job.inventory_id, staged: false, plugins: { 'extra-plugin': ['2.0.0'] } as Record<string, string[]> };
          const existing = candidates.findIndex((candidate) => candidate.inventory_id === job!.inventory_id);
          if (existing >= 0) candidates[existing] = generated;
          else candidates.push(generated);
          await route.fulfill({ status: 202, json: job });
        }
      } else if (path.endsWith('/approve')) {
        assert.equal(body.review_digest, 'review-exact');
        job!.status = 'registered';
        candidates.push({ inventory_id: 'new-inventory', staged: true, plugins: { 'retained-plugin': ['1.0.0'], 'new-plugin': ['1.0.0'] } });
        await route.fulfill({ status: 204 });
      } else if (path.endsWith('/publish')) {
        assert.equal(body.expected_revision, 1);
        current = { revision: 2, inventory_id: body.inventory_id, reason: 'reload' };
        revisions.unshift(current);
        await route.fulfill({ json: current });
      } else if (path.endsWith('/rollback')) {
        assert.deepEqual(body, { target_revision: 1, expected_revision: 2 });
        current = { revision: 3, inventory_id: 'baseline', reason: 'rollback' };
        revisions.unshift(current);
        await route.fulfill({ json: current });
      } else if (path.endsWith('/uninstall')) {
        assert.equal(body.plugin_id, 'retained-plugin');
        if (uninstallConflict) {
          assert.equal(body.expected_revision, 3);
          uninstallConflict = false;
          current = { revision: 4, inventory_id: 'baseline', reason: 'concurrent' };
          await route.fulfill({ status: 409, json: { error: { message: 'revision changed' } } });
        } else {
          assert.equal(body.expected_revision, 4);
          current = { revision: 5, inventory_id: 'empty', reason: 'uninstall' };
          candidates.push({ inventory_id: 'empty', staged: true, plugins: {} });
          await route.fulfill({ json: current });
        }
      } else await route.fulfill({ status: 204 });
    });
    await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/plugin-runtime.html`);
    await page.getByText('Current revision: 1 · baseline', { exact: true }).waitFor();
    await page.getByRole('heading', { name: 'Active plugins', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Uninstall', exact: true }).waitFor();
    assert.equal(await page.getByRole('button', { name: 'Install plugin', exact: true }).count(), 0, 'history-only controls remain pending without hiding active plugins');
    releaseInitialHistory();
    await page.getByText('broken current catalog', { exact: false }).waitFor();
    await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
    await page.getByRole('button', { name: 'Download network', exact: true }).click();
    await page.getByLabel('Download network').selectOption('custom');
    await page.getByLabel('Proxy URL', { exact: true }).fill('http://192.0.2.10:8080');
    await page.getByLabel('Password', { exact: true }).fill('fixture-only');
    await page.getByRole('button', { name: 'Save network', exact: true }).click();
    await page.getByText('Download network saved.', { exact: true }).waitFor();
    assert.equal(await page.getByLabel('Password', { exact: true }).inputValue(), '');
    await page.reload();
    await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
    await page.getByRole('button', { name: 'Download network', exact: true }).click();
    assert.equal(await page.getByLabel('Proxy URL', { exact: true }).inputValue(), 'http://192.0.2.10:8080');
    assert.equal(await page.getByLabel('Password', { exact: true }).inputValue(), '');
    await page.getByText('Leave blank to keep the saved password for this URL and username.', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'Save network', exact: true }).click();
    await page.getByText('Download network saved.', { exact: true }).waitFor();
    assert.deepEqual(networkWrites, [
      { mode: 'custom', url: 'http://192.0.2.10:8080', username: null, password: 'fixture-only' },
      { mode: 'custom', url: 'http://192.0.2.10:8080', username: null },
    ]);
    await page.getByLabel('GitHub Release JSON URL').fill('https://github.com/example/new/releases/download/v1/plugin.json');
    await page.getByRole('button', { name: 'Read release', exact: true }).click();
    await page.getByText('https://token.actions.githubusercontent.com', { exact: true }).waitFor();
    const install = page.getByRole('button', { name: 'Install for review', exact: true }).first();
    assert.equal(await install.isDisabled(), true);
    await page.getByRole('checkbox', { name: 'I trust this source and exact signer.', exact: true }).check();
    await install.click();
    const approve = page.getByRole('button', { name: 'Approve permissions', exact: true });
    await approve.waitFor();
    assert.equal(await approve.isDisabled(), true);
    await page.getByRole('button', { name: 'Review manifest and requested capabilities' }).click();
    await page.getByRole('listitem').filter({ hasText: 'https://api.example.com' }).waitFor();
    assert.equal(await page.getByText('Use group routing quotas', { exact: true }).count(), 1);
    await page.getByText('Use manual quota resets for authorized accounts', { exact: true }).waitFor();
    await page.getByRole('checkbox', { name: 'Approve permissions' }).check();
    await approve.click();
    await page.getByText('Ready to activate', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'Plugin sets', exact: true }).click();
    await page.getByRole('button', { name: 'Activate plugin set', exact: true }).last().click();
    await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.getByTestId('reloads').filter({ hasText: '1' }).waitFor();
    await page.getByRole('button', { name: 'Roll back to this version', exact: true }).last().click();
    await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.getByTestId('reloads').filter({ hasText: '2' }).waitFor();
    await page.getByRole('region', { name: 'Active plugins', exact: true }).getByRole('button', { name: 'Uninstall', exact: true }).click();
    await page.getByRole('dialog').getByText('Uninstall retained-plugin for all tenants? Its features will stop. Saved settings and cache will be kept.', { exact: true }).waitFor();
    await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.getByText('The active plugin set changed. Review the refreshed list and confirm again.', { exact: true }).waitFor();
    assert.equal(writes.filter(write => write.path.endsWith('/uninstall')).length, 1, 'conflict never automatically repeats destructive action');
    await page.getByRole('region', { name: 'Active plugins', exact: true }).getByRole('button', { name: 'Uninstall', exact: true }).click();
    await page.getByRole('dialog').getByRole('button', { name: 'Confirm and continue', exact: true }).click();
    await page.getByRole('region', { name: 'Active plugins', exact: true }).getByText('No plugins are active.', { exact: true }).waitFor();
    assert.ok(writes.every((write) => typeof write.key === 'string' && write.key.length > 0));
    assert.deepEqual(writes.map((write) => write.path), ['/internal/v1/plugin-runtime/release-resolutions', '/internal/v1/plugin-runtime/installations', '/internal/v1/plugin-runtime/installations/job/approve', '/internal/v1/plugin-runtime/publish', '/internal/v1/plugin-runtime/rollback', '/internal/v1/plugin-runtime/uninstall', '/internal/v1/plugin-runtime/uninstall']);
    // A manual OCI installation sends only packages; the server derives the
    // plugin set ID from the idempotency key. A retry after a failure keeps
    // the same key, while a completed installation releases it so reinstalling
    // the same packages starts fresh.
    await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
    await page.getByRole('button', { name: 'Advanced: OCI installation', exact: true }).click();
    await page.getByLabel('Digest-pinned OCI references (one per line)', { exact: true }).fill(`ghcr.io/example/extra@sha256:${'c'.repeat(64)}`);
    await page.getByRole('button', { name: 'Install for review', exact: true }).click();
    await page.getByText('Operation failed.', { exact: false }).waitFor();
    await page.getByRole('button', { name: 'Install for review', exact: true }).click();
    await page.getByText('Operation completed.', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
    await page.getByRole('button', { name: 'Install for review', exact: true }).click();
    await page.getByText('Operation completed.', { exact: true }).waitFor();
    // Server-generated set IDs (install-<hash>) read as their plugin names;
    // the exact ID stays available in the detail tooltip.
    const tasks = page.locator('section', { has: page.getByRole('heading', { name: 'Installation tasks', exact: true }) });
    const generatedName = tasks.getByText('extra-plugin 2.0.0', { exact: true });
    await generatedName.waitFor();
    assert.equal(await page.getByText(`install-${'d'.repeat(54)}`, { exact: true }).count(), 0, 'generated plugin set IDs are replaced by a readable name');
    await generatedName.focus();
    await page.getByRole('tooltip').filter({ hasText: `Plugin set ID: install-${'d'.repeat(54)}` }).waitFor();
    const ociWrites = writes.filter((write) => write.path.endsWith('/installations') && write.body.release_resolution_id === undefined);
    assert.equal(ociWrites.length, 3, 'failed OCI installation is retried, then reinstalled');
    assert.ok(ociWrites.every(({ key }) => typeof key === 'string' && key.length > 0));
    assert.equal(ociWrites[1].key, ociWrites[0].key, 'retry after a failure keeps the idempotency key');
    assert.deepEqual(ociWrites[1].body, ociWrites[0].body, 'retry sends the same packages');
    assert.notEqual(ociWrites[2].key, ociWrites[1].key, 'reinstall after success receives a fresh idempotency key');
    assert.deepEqual(ociWrites[2].body, ociWrites[0].body, 'reinstall sends the same packages');
    // Status and history are independent reads. A status failure must not hide
    // installation, review or durable history that loaded successfully.
    job!.status = 'review';
    const failStatus = (route: import('playwright').Route) => route.fulfill({ status: 503, json: { error: { message: 'runtime status unavailable' } } });
    await page.route('**/internal/v1/plugin-runtime', failStatus);
    await page.reload();
    await page.getByText('runtime status unavailable', { exact: false }).waitFor();
    await page.getByRole('button', { name: 'Install plugin', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Tasks and version records' }).click();
    await page.getByRole('heading', { name: 'Version history', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Review manifest and requested capabilities' }).waitFor();
    assert.equal(await page.getByRole('checkbox', { name: 'Approve permissions' }).count(), 1);
    await page.getByText('baseline', { exact: false }).first().waitFor();
    await page.unroute('**/internal/v1/plugin-runtime', failStatus);
    // A global reader can inspect history but cannot publish or roll back.
    await page.route('**/internal/v1/plugins/runtime-access', route => route.fulfill({ json: { can_view_runtime: true, can_manage_runtime: false } }));
    await page.reload();
    await page.getByRole('button', { name: 'Tasks and version records' }).click();
    await page.getByRole('heading', { name: 'Version history', exact: true }).waitFor();
    assert.equal(await page.getByRole('button', { name: 'Install for review' }).count(), 0);
    await page.getByRole('button', { name: 'Plugin sets', exact: true }).click();
    assert.equal(await page.getByRole('button', { name: 'Activate plugin set', exact: true }).first().isDisabled(), true);
    assert.equal(await page.getByRole('button', { name: 'Roll back to this version', exact: true }).first().isDisabled(), true);
    // Tenant principals must never issue a global-runtime request, not merely
    // accept its 403. Capability lookup remains a successful self-scope read.
    let tenantRuntimeReads = 0;
    page.on('request', request => {
      if (new URL(request.url()).pathname.startsWith('/internal/v1/plugin-runtime')) tenantRuntimeReads++;
    });
    await page.route('**/internal/v1/plugins/runtime-access', route => route.fulfill({ json: { can_view_runtime: false, can_manage_runtime: false } }));
    const accessResponse = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/plugins/runtime-access');
    await page.reload();
    await accessResponse;
    await page.getByText('broken current catalog', { exact: false }).waitFor();
    await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    assert.equal(await page.getByRole('heading', { name: 'Plugins' }).count(), 0);
    assert.equal(tenantRuntimeReads, 0);
  } finally { releaseInitialHistory(); await browser.close(); await server.close(); }
});

for (const scenario of ['saved', 'edited-member', 'tenant-switch', 'missing-member'] as const) {
  test(`Saved installer group refreshes its version: ${scenario}`, { timeout: 60_000 }, async context => {
    if (!existsSync(chromium.executablePath())) {
      if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium required');
      context.skip('Chromium not installed'); return;
    }
    const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
    await server.listen();
    const address = server.httpServer!.address();
    assert.ok(address && typeof address === 'object');
    const browser = await chromium.launch({ headless: true });
    const page = await browser.newPage();
    await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    const writes: { path: string; body: any }[] = [];
    let releaseSave: () => void = () => undefined;
    const saveGate = new Promise<void>(resolve => { releaseSave = resolve; });
    try {
      await page.route('**/internal/v1/**', async route => {
        const request = route.request();
        const url = new URL(request.url());
        const path = url.pathname;
        if (request.method() === 'GET') {
          if (path.endsWith('/runtime-access')) await route.fulfill({ json: { can_view_runtime: true, can_manage_runtime: true } });
          else if (path.endsWith('/history')) await route.fulfill({ json: { installation_enabled: true, installations: [], revisions: [], audit: [] } });
          else if (path.endsWith('/installer-network/groups')) await route.fulfill({ json: { items: url.searchParams.get('tenant_external_id') === 'tenant' ? [{ id: 'group', name: 'Remembered network', version: 3, members: [{ id: 'member-a', label: 'First exit' }, { id: 'member-b', label: 'Second exit' }] }] : [] } });
          else if (path.endsWith('/installer-network')) await route.fulfill({ json: { mode: 'group', tenant_external_id: 'tenant', group_id: 'group', group_version: 1, member_id: scenario === 'missing-member' ? 'removed' : 'member-a' } });
          else await route.fulfill({ json: { current: null, candidates: [] } });
          return;
        }
        const body = request.postDataJSON();
        writes.push({ path, body });
        if (path.endsWith('/installer-network')) {
          if (scenario === 'tenant-switch') await saveGate;
          await route.fulfill({ json: body });
        } else if (path.endsWith('/release-resolutions')) {
          await route.fulfill({ json: { id: 'resolved', base_revision: 1, descriptor_sha256: 'a'.repeat(64), release_url: body.url, source: 'fixture', descriptor: { reference: `ghcr.io/example/plugin@sha256:${'b'.repeat(64)}`, signer: { issuer: 'fixture', identity: 'fixture' } } } });
        } else throw new Error(`Unexpected write ${path}`);
      });
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/plugin-runtime.html`);
      await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
      await page.getByLabel('GitHub Release JSON URL', { exact: true }).fill('https://example.com/plugin.json');
      await page.getByRole('button', { name: 'Download network', exact: true }).click();
      await page.getByRole('option', { name: 'Remembered network', exact: true }).waitFor({ state: 'attached' });
      const read = page.getByRole('button', { name: 'Read release', exact: true });
      if (scenario === 'missing-member') {
        assert.equal(await read.isDisabled(), true);
        assert.deepEqual(writes, []);
        return;
      }
      if (scenario === 'edited-member') await page.getByLabel(/^Proxy server/).selectOption('member-b');
      assert.equal(await read.isEnabled(), true);
      const saveRequest = page.waitForRequest(request => request.method() === 'PUT' && new URL(request.url()).pathname === '/internal/v1/plugin-runtime/installer-network');
      const resolutionResponse = scenario === 'tenant-switch' ? undefined : page.waitForResponse(response => response.url().endsWith('/release-resolutions'));
      await Promise.all([saveRequest, read.click(), ...(resolutionResponse ? [resolutionResponse] : [])]);
      if (scenario === 'tenant-switch') {
        await page.getByLabel('Fixture tenant').fill('other-tenant');
        releaseSave();
        await page.getByRole('button', { name: 'Install plugin', exact: true }).click();
        assert.equal(await page.getByLabel('Fixture tenant').inputValue(), 'other-tenant');
        await page.getByRole('button', { name: 'Download network', exact: true }).click();
        await page.getByText('No proxy groups are available in this tenant.', { exact: true }).waitFor();
        assert.equal(await page.getByLabel(/^Proxy group/).inputValue(), '');
        assert.equal(await read.isDisabled(), true);
        assert.equal(writes.length, 1);
      } else {
        assert.deepEqual(writes.map(write => write.path), ['/internal/v1/plugin-runtime/installer-network', '/internal/v1/plugin-runtime/release-resolutions']);
      }
      assert.deepEqual(writes[0].body, { mode: 'group', tenant_external_id: 'tenant', group_id: 'group', group_version: 3, member_id: scenario === 'edited-member' ? 'member-b' : 'member-a' });
    } finally {
      releaseSave();
      await browser.close();
      await server.close();
    }
  });
}
