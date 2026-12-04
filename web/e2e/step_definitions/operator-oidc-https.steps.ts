import assert from 'node:assert/strict';
import { Given, When, Then } from '@cucumber/cucumber';
import { runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';

interface Observation { path: string; status: number }
const evidence = new WeakMap<DogfoodWorld, { epoch?: string; observations: Observation[]; authorizationSent: boolean }>();

Given('the real HTTPS operator root is anonymous', async function (this: DogfoodWorld) {
  assert.ok(runtime.oidc, 'run this scenario with MTC_E2E_OIDC_FIXTURE=1 and the GHA binary');
  const page = this.requirePage();
  const record = { observations: [] as Observation[], authorizationSent: false };
  evidence.set(this, record);
  page.on('request', request => {
    const url = new URL(request.url());
    if (url.origin === runtime.oidc!.origin && url.pathname.startsWith('/internal/')) {
      record.authorizationSent ||= Boolean(request.headers().authorization);
    }
  });
  page.on('response', response => {
    const url = new URL(response.url());
    if ([runtime.oidc!.origin, new URL(runtime.oidc!.issuer).origin].includes(url.origin)) {
      record.observations.push({ path: url.pathname, status: response.status() });
    }
  });
  await page.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
  const response = await page.goto('/');
  assert.equal(response?.status(), 200);
  assert.equal(new URL(page.url()).pathname, '/');
  await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
  assert.equal(record.observations.some(row => row.path === '/authorize'), false, 'login is explicit');
  const status = await page.evaluate(async () => (await fetch('/operator/auth/session', {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error',
  })).status);
  assert.equal(status, 401);
});

When('the operator explicitly signs in through the synthetic HTTPS identity provider', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  try {
    await page.getByRole('link', { name: 'Sign in', exact: true }).click();
    await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
  } catch { throw new Error('Explicit HTTPS OIDC login did not establish the operator session'); }
  const url = new URL(page.url());
  assert.equal(url.origin, runtime.oidc!.origin);
  assert.equal(url.pathname, '/');
  assert.equal(url.search, '');
  const record = evidence.get(this)!;
  assert.ok(record.observations.some(row => row.path === '/authorize' && row.status === 302));
  assert.ok(record.observations.some(row => row.path === '/operator/auth/callback' && row.status === 303), 'the real MTC callback completed');
});

Then('the existing scoped accounts remain authorized after reloading', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const record = evidence.get(this)!;
  for (const reload of [false, true]) {
    // Both initial navigation and F5 must fetch the real scoped account page.
    const accountsRead = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/upstreams' && response.request().method() === 'GET');
    if (reload) await page.reload();
    else await page.goto('/?view=providers');
    const response = await accountsRead;
    assert.equal(response.status(), 200);
    const accounts = await response.json() as Array<{ id: string }>;
    assert.ok(accounts.some(account => account.id === runtime.requireSeed().upstreamId));
    assert.ok(!accounts.some(account => account.id === runtime.requireSeed().otherUpstreamId));
    await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
    const context = await page.evaluate(async () => {
      const response = await fetch('/operator/auth/session', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
      return { status: response.status, value: await response.json() as { session_epoch: string } };
    });
    assert.equal(context.status, 200);
    assert.equal(typeof context.value.session_epoch, 'string');
    if (record.epoch) assert.equal(context.value.session_epoch === record.epoch, true, 'reload preserves the login cycle');
    record.epoch = context.value.session_epoch;
    const directory = await page.evaluate(async () => {
      const response = await fetch('/internal/v1/tenants', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
      return { status: response.status, epoch: response.headers.get('x-mtc-operator-session-epoch'), tenants: await response.json() as Array<{ external_id: string }> };
    });
    assert.equal(directory.status, 200);
    assert.equal(directory.epoch === record.epoch, true);
    assert.deepEqual(directory.tenants.map(value => value.external_id), [tenant]);
    await page.locator(`[data-upstream-id="${runtime.requireSeed().upstreamId}"]`).waitFor();
    assert.equal(new URL(page.url()).pathname, '/');
  }
  assert.equal(record.authorizationSent, false, 'human control requests use cookies without Authorization');
});

Then('signing out revokes the same browser session', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const logout = page.waitForResponse(response => new URL(response.url()).pathname === '/operator/auth/logout');
  await page.getByRole('button', { name: 'Sign out', exact: true }).click();
  assert.equal((await logout).status(), 204);
  await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
  const statuses = await page.evaluate(async () => Promise.all(['/operator/auth/session', '/internal/v1/tenants'].map(async path => (
    await fetch(path, { credentials: 'same-origin', cache: 'no-store', redirect: 'error' })
  ).status)));
  assert.deepEqual(statuses, [401, 401]);
  const record = evidence.get(this)!;
  assert.equal(record.authorizationSent, false);
  assert.deepEqual(this.serverErrorPaths, []);
  assert.equal(this.consoleErrors.includes('OIDC browser page error'), false);
  assert.deepEqual(this.failedRequests, []);
  await this.attach(JSON.stringify({ observations: record.observations, loginCycleRetained: true, authorizationSent: false, logoutRevoked: true }), 'application/json');
});
