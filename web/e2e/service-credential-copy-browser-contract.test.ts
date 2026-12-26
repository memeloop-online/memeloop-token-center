import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { createIsolatedFixtureServer } from './support/isolated-vite-server.js';
import { operatorFixtureSession, operatorFixtureSessionHeaders } from './support/operator-session-fixture.js';

test('global service writer discovers the sole tenant, issues, copies, rotates and replaces a server-revoked credential', { timeout: 60_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage();
    await page.addInitScript(() => {
      localStorage.setItem('mtc-locale', 'en');
      let copied = '';
      Object.defineProperty(navigator, 'clipboard', { value: {
        writeText: async (value: string) => { copied = value; },
        readText: async () => copied,
      } });
    });
    const scopes = ['service_tokens:read', 'service_tokens:write', 'tenants:read'];
    await page.route('**/operator/auth/session', route => route.fulfill({ json: { ...operatorFixtureSession, scopes } }));
    const path = '/internal/v1/service-tokens';
    const tenant = 'sole-tenant';
    const rows: { service_id: string; name: string; tenant_external_id: string; scopes: string[]; credential_generation: number; status: string }[] = [];
    const writes: string[] = [];
    const token = () => `mts_fixture_${rows.length}_${rows.at(-1)?.credential_generation}`;
    await page.route('**/internal/v1/**', route => {
      const request = route.request();
      const { pathname } = new URL(request.url());
      const reply = (json: unknown) => route.fulfill({ headers: operatorFixtureSessionHeaders, json });
      if (request.method() === 'GET') {
        if (pathname === '/internal/v1/tenant-management') return reply([{ external_id: tenant, status: 'active' }]);
        if (pathname === path) return reply(rows.map(row => ({
          ...row, credential_copy_available: row.status === 'active', fingerprint: 'fixture', created_at: 1_700_000_000_000,
        })));
        return reply([]);
      }
      writes.push(`${request.method()} ${pathname}`);
      if (pathname === path) {
        rows.push({ ...request.postDataJSON(), service_id: `fixture-${rows.length + 1}`, credential_generation: 1, status: 'active' });
        return reply({ token: token() });
      }
      const row = rows[0];
      if (row?.status !== 'active') return route.abort();
      if (pathname === `${path}/${row.service_id}/rotate`) {
        row.credential_generation++;
        return reply({ token: token() });
      }
      if (pathname === `${path}/${row.service_id}/copy`) return reply({
        service_id: row.service_id, credential_generation: row.credential_generation, token: token(),
      });
      return route.abort();
    });
    await page.goto(`http://127.0.0.1:${address.port}/service-credentials`);
    const form = page.locator('form.service-credential-create');
    const row = page.locator('.managed-resource').filter({ hasText: 'First fixture' });
    const issue = async (name: string) => {
      const input = form.getByRole('textbox', { name: 'Name', exact: true });
      await input.waitFor();
      assert.equal(await input.inputValue(), '');
      assert.equal(await form.getByRole('textbox', { name: 'Tenant scope' }).inputValue(), tenant);
      await input.fill(name);
      await form.getByRole('button', { name: 'Create service credential', exact: true }).click();
      await page.locator('aside.one-time code').waitFor();
      assert.ok(await page.locator('aside.one-time code').textContent() === token());
      const issued = rows.at(-1)!;
      assert.equal(issued.name, name);
      assert.equal(issued.tenant_external_id, tenant);
      assert.deepEqual(issued.scopes, ['requests:read']);
    };
    const dismiss = async () => {
      page.once('dialog', dialog => void dialog.accept());
      await page.getByRole('button', { name: 'Close', exact: true }).click();
      await page.locator('aside.one-time').waitFor({ state: 'detached' });
    };
    await page.getByRole('button', { name: 'Create service credential form', exact: true }).click();
    assert.equal(await form.getByRole('textbox', { name: 'Tenant scope' }).isEditable(), false);
    await form.getByRole('checkbox', { name: /requests:read/ }).check();
    await issue('First fixture');
    await dismiss();
    const copy = async () => {
      // The success message is identical across rotations; verify each generation directly.
      const expected = token();
      assert.ok(await page.evaluate(async value => await navigator.clipboard.readText() !== value, expected));
      const [response] = await Promise.all([
        page.waitForResponse(res => res.request().method() === 'POST' && new URL(res.url()).pathname === `${path}/fixture-1/copy`),
        row.getByRole('button', { name: 'Copy credential', exact: true }).click(),
      ]);
      assert.equal(response.status(), 200);
      await page.waitForFunction(async value => await navigator.clipboard.readText() === value, expected);
    };
    await copy();
    await row.getByRole('button', { name: 'Rotate service credential' }).click();
    await page.getByRole('button', { name: 'Confirm and continue' }).click();
    await page.locator('aside.one-time code').waitFor();
    assert.equal(rows[0].credential_generation, 2);
    assert.ok(await page.locator('aside.one-time code').textContent() === token());
    await dismiss();
    await copy();

    // Revocation is external: the UI offers suspension, not revocation.
    rows[0].status = 'revoked';
    await page.reload();
    await page.getByRole('button', { name: 'Show inactive (1)' }).click();
    await row.getByRole('button', { name: 'Reissue with previous permissions' }).click();
    assert.equal(await row.getByRole('button', { name: /Copy credential|Rotate service credential/ }).count(), 0);
    await issue('Replacement fixture');
    await dismiss();
    assert.deepEqual(rows.map(item => item.status), ['revoked', 'active']);
    assert.deepEqual(writes, [`POST ${path}`, `POST ${path}/fixture-1/copy`, `POST ${path}/fixture-1/rotate`, `POST ${path}/fixture-1/copy`, `POST ${path}`]);
  } finally { await browser.close(); await server.close(); }
});

test('service credential copying uses original values and explains every unavailable state', { timeout: 60_000 }, async () => {
  const server = await createIsolatedFixtureServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ headless: true });
  try {
    for (const mode of ['', 'anonymous', 'forbidden', 'missing-original', 'suspended', 'revoked', 'clipboard-failure']) {
      const page = await browser.newPage();
      await page.route('**/*', route => {
        const url = new URL(route.request().url());
        return url.origin === origin && !url.pathname.startsWith('/internal/') ? route.continue() : route.abort();
      });
      await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
      await page.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=service-copy&${mode}`);
      if (mode === 'suspended' || mode === 'revoked') await page.getByRole('button', { name: 'Show inactive (1)', exact: true }).click();
      const copy = page.locator('.managed-resource').getByRole('button', { name: 'Copy credential', exact: true });
      const row = page.locator('.managed-resource');
      if (mode === 'revoked') {
        await row.getByRole('button', { name: 'Reissue with previous permissions' }).click();
        assert.equal(await copy.count(), 0);
        assert.equal(await row.getByRole('button', { name: 'Rotate service credential' }).count(), 0);
        const form = page.locator('form.service-credential-create');
        assert.equal(await form.getByRole('textbox', { name: 'Name', exact: true }).inputValue(), '');
        assert.equal(await form.getByRole('textbox', { name: 'Tenant scope' }).inputValue(), 'tenant-a');
        assert.equal(await form.getByRole('checkbox', { name: /keys:read/ }).isChecked(), true);
        await page.close();
        continue;
      }
      await copy.waitFor();
      assert.equal(await row.locator('button.secondary').count(), 0, 'service credential row actions use Fluent buttons');
      const rotate = row.getByRole('button', { name: 'Rotate service credential', exact: true });
      assert.equal(await rotate.count(), 1);
      const status = row.getByRole('button', { name: mode === 'suspended' ? 'Resume service credential' : 'Suspend service credential', exact: true });
      assert.equal(await status.count(), 1);
      assert.equal(await page.getByText('Not billed', { exact: true }).count(), 1);
      assert.equal(await page.getByText('service-existing', { exact: true }).count(), 0, 'technical service identifiers stay in the tooltip');
      const disabledReason = mode === 'missing-original'
        ? 'Submit the current service credential value, then copy it from the list.'
        : mode === 'suspended'
          ? 'This credential is suspended. Enable it to copy.'
          : undefined;
      if (disabledReason) {
        assert.equal(await copy.isDisabled(), true);
        await copy.locator('..').focus();
        await page.getByRole('tooltip').filter({ hasText: disabledReason }).waitFor();
      } else {
        await copy.click();
      }
      if (disabledReason) {
        assert.equal(await page.locator('.credential-revealed-value').count(), 0);
      } else if (mode === 'anonymous') {
        await page.getByRole('alert').getByText('Sign in to the operator console again, then copy the credential.', { exact: true }).waitFor();
        assert.equal(await page.locator('.one-time').count(), 0);
        assert.equal(await page.locator('html').getAttribute('data-copied-service-fixture'), null);
      } else if (mode === 'forbidden') {
        await page.getByRole('alert').getByText('Service credential write permission is required to copy.', { exact: true }).waitFor();
        assert.equal(await page.locator('.one-time').count(), 0);
        assert.equal(await page.locator('html').getAttribute('data-copied-service-fixture'), null);
      } else if (mode === 'clipboard-failure') {
        await page.getByText('mts_service_original', { exact: true }).waitFor();
        await page.getByRole('status').filter({ hasText: 'Original value for Existing service credential is open. Select it or use Copy credential.' }).waitFor();
        await page.getByRole('alert').filter({ hasText: 'Clipboard access is unavailable. Select the value above and copy it manually.' }).waitFor();
        assert.equal(await page.getByText('Saved and available to copy again from the list.', { exact: true }).count(), 0, 'copy fallback uses the existing-value panel');
        assert.equal(await page.getByRole('button', { name: 'Download credential', exact: true }).count(), 0, 'copy fallback does not present issued-credential actions');
        assert.equal(await page.locator('.credential-revealed-value').evaluate((element) => getComputedStyle(element).userSelect), 'all');
      } else {
        await page.getByRole('status').filter({ hasText: 'Copied Existing service credential.' }).waitFor();
        assert.equal(await page.locator('html').getAttribute('data-copied-service-fixture'), 'true');
        assert.equal(await page.locator('.one-time').count(), 0);
      }
      assert.equal(await page.getByRole('dialog').count(), 0, 'copy never asks for a recovery or rotation confirmation');
      const writes = await page.evaluate(() => window.credentialFixture.requests.filter(request => request.method !== 'GET'));
      assert.equal(writes.length, disabledReason ? 0 : 1);
      if (writes.length) {
        assert.equal(writes[0].path, '/internal/v1/service-tokens/service-existing/copy');
        assert.equal(writes[0].cache, 'no-store');
        assert.equal(writes[0].credentials, 'same-origin');
        assert.equal(writes[0].hasSignal, true);
      }
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
