import assert from 'node:assert/strict';
import { Given, When, Then } from '@cucumber/cucumber';
import { runtime, tenant, oidcOAuthExchangeCount } from '../support/runtime.js';
import { manageProviderAccount } from '../support/provider-account-navigation.js';
import type { Page, Request } from 'playwright';
import { setTimeout as delay } from 'node:timers/promises';
import type { DogfoodWorld } from '../support/world.js';

import { openPersonalIdentity } from './app-route.support.js';

const sessionDisplayName = 'Synthetic OIDC tenant operator';
const directoryPaths = ['/internal/v1/upstreams', '/internal/v1/provider-types'];

interface Observation { path: string; status: number }
interface ScenarioEvidence {
  epoch?: string;
  observations: Observation[];
  authorizationSent: boolean;
  phase: string;
  pendingReads: Map<Request, string>;
  directoryReads: Map<string, Request>;
  readActivity: number;
  failedReads: Array<{ path: string; started: string; ended: string; failure: string }>;
}
const evidence = new WeakMap<DogfoodWorld, ScenarioEvidence>();

async function beforeLeaving(world: DogfoodWorld, action: string) {
  const record = evidence.get(world)!;
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    // Require a quiet interval so reads started by the last render/effect
    // cannot slip between the view's readiness signal and the next action.
    const activity = record.readActivity;
    await delay(100);
    if (record.pendingReads.size === 0 && record.readActivity === activity) {
      record.phase = action;
      record.directoryReads.clear();
      return;
    }
  }
  assert.fail(`Pending control reads before ${action}: ${[...record.pendingReads.keys()].map(request => new URL(request.url()).pathname).join(', ')}`);
}

async function waitForDirectoryReads(world: DogfoodWorld) {
  const page = world.requirePage();
  const record = evidence.get(world)!;
  await Promise.all(directoryPaths.map(async path => {
    // Effects may have already started during login or history navigation.
    // Only reuse reads seen since the last navigation/action boundary.
    const request = record.directoryReads.get(path) ?? await page.waitForRequest(request => {
      const url = new URL(request.url());
      return request.method() === 'GET' && url.origin === runtime.oidc!.origin && url.pathname === path;
    });
    const response = await request.response();
    assert.ok(response, `${record.phase}: ${path} did not return a response`);
    assert.equal(response.status(), 200, `${record.phase}: ${path}`);
    assert.equal(await response.finished(), null, `${record.phase}: ${path} did not finish`);
  }));
}

function accountListReady(page: Page) {
  return page.locator(`.provider-list:not([hidden]) [data-upstream-id="${runtime.requireSeed().upstreamId}"]`);
}

Given('the real HTTPS operator root is anonymous', async function (this: DogfoodWorld) {
  assert.ok(runtime.oidc, 'run this scenario with MTC_E2E_OIDC_FIXTURE=1 and the GHA binary');
  const page = this.requirePage();
  const record: ScenarioEvidence = {
    observations: [], authorizationSent: false, phase: 'anonymous entry',
    pendingReads: new Map(), directoryReads: new Map(), readActivity: 0, failedReads: [],
  };
  evidence.set(this, record);
  page.on('request', request => {
    const url = new URL(request.url());
    if (url.origin === runtime.oidc!.origin && url.pathname.startsWith('/internal/')) {
      record.authorizationSent ||= Boolean(request.headers().authorization);
      if (request.method() === 'GET' && url.pathname !== '/internal/v1/request-events') {
        record.pendingReads.set(request, record.phase);
        if (directoryPaths.includes(url.pathname)) record.directoryReads.set(url.pathname, request);
        record.readActivity++;
      }
    }
  });
  page.on('requestfinished', request => {
    if (record.pendingReads.delete(request)) record.readActivity++;
  });
  page.on('requestfailed', request => {
    const started = record.pendingReads.get(request);
    if (started === undefined) return;
    record.pendingReads.delete(request);
    record.readActivity++;
    record.failedReads.push({ path: new URL(request.url()).pathname, started, ended: record.phase, failure: request.failure()?.errorText ?? 'unknown' });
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
  assert.equal(await page.locator('.operator-session-display').count(), 0);
  assert.equal(record.observations.some(row => row.path === '/authorize'), false, 'login is explicit');
  const status = await page.evaluate(async () => (await fetch('/operator/auth/session', {
    credentials: 'same-origin', cache: 'no-store', redirect: 'error',
  })).status);
  assert.equal(status, 401);
});

When('the operator explicitly signs in through the synthetic HTTPS identity provider', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  try {
    await beforeLeaving(this, 'explicit sign-in');
    await page.getByRole('link', { name: 'Sign in', exact: true }).click();
    await page.locator('.app-account').waitFor();
  } catch { throw new Error('Explicit HTTPS OIDC login did not establish the operator session'); }
  const url = new URL(page.url());
  assert.equal(url.origin, runtime.oidc!.origin);
  assert.equal(url.pathname, '/');
  assert.equal(url.search, '');
  const record = evidence.get(this)!;
  assert.ok(record.observations.some(row => row.path === '/authorize' && row.status === 302));
  assert.ok(record.observations.some(row => row.path === '/operator/auth/callback' && row.status === 303), 'the real MTC callback completed');
});

Then('the canonical operator links survive legacy migration, reload, and browser history', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const origin = runtime.oidc!.origin;
  const providersLink = page.locator('.app-navigation a[href="/providers"]');
  // Trends and monitoring load independently. A populated snapshot mounts
  // the quota reader, which starts a second batch even for non-quota accounts.
  const overviewReady = async () => {
    await page.locator('.overview-trends .overview-trend-grid').waitFor();
    await page.locator('.operator-monitoring .monitoring-top-panel').waitFor();
    if (await page.locator('.monitoring-top-list').count()) await waitForDirectoryReads(this);
  };
  const selected = (path: string) => page.locator(`.app-navigation a[href="${path}"][aria-current="page"]`);
  await overviewReady();
  assert.equal(await page.locator('.app-navigation a[href="/tenants"], .app-navigation a[href="/service-credentials"]').count(), 0);
  await beforeLeaving(this, 'open providers from overview');
  await providersLink.click();
  await selected('/providers').waitFor();
  await page.waitForURL(`${origin}/providers`);
  await accountListReady(page).waitFor();
  await beforeLeaving(this, 'back to overview');
  await page.goBack();
  await selected('/').waitFor();
  await page.waitForURL(`${origin}/`);
  await overviewReady();
  await beforeLeaving(this, 'forward to providers');
  await page.goForward();
  await selected('/providers').waitFor();
  await accountListReady(page).waitFor();

  await beforeLeaving(this, 'open legacy providers bookmark');
  const legacy = await page.goto('/operator?view=providers&discard=fixture');
  assert.equal(legacy?.status(), 200);
  await page.waitForURL(`${origin}/providers`);
  await selected('/providers').waitFor();
  await accountListReady(page).waitFor();
  await beforeLeaving(this, 'reload canonical providers');
  assert.equal((await page.reload())?.status(), 200, 'direct GET serves the canonical document');
  await selected('/providers').waitFor();
  await accountListReady(page).waitFor();
  await page.locator('.operator-session-display').getByText(sessionDisplayName, { exact: true }).waitFor();
  assert.equal(await page.getByRole('region', { name: 'Current session', exact: true }).count(), 0);
  await beforeLeaving(this, 'back to previous provider entry');
  await page.goBack();
  await page.waitForURL(`${origin}/providers`);
  await selected('/providers').waitFor();
  await accountListReady(page).waitFor();
  await beforeLeaving(this, 'back to initial overview');
  await page.goBack();
  await page.waitForURL(`${origin}/`);
  await overviewReady();
});

Then('the existing scoped accounts remain authorized after reloading', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const record = evidence.get(this)!;
  for (const reload of [false, true]) {
    // Both initial navigation and F5 must fetch the real scoped account page.
    await beforeLeaving(this, reload ? 'reload providers' : 'open providers');
    const accountsRead = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/upstreams' && response.request().method() === 'GET');
    if (reload) await page.reload();
    else await page.goto('/providers');
    const response = await accountsRead;
    assert.equal(response.status(), 200);
    const accounts = await response.json() as Array<{ id: string }>;
    assert.ok(accounts.some(account => account.id === runtime.requireSeed().upstreamId));
    assert.ok(accounts.some(account => account.id === runtime.requireSeed().otherUpstreamId));
    assert.ok(runtime.oidcOtherAccount);
    assert.ok(!accounts.some(account => account.id === runtime.oidcOtherAccount!.id));
    assert.equal(await page.getByRole('button', { name: 'Sign out', exact: true }).count(), 0);
    const identity = page.locator('.app-sidebar .operator-session-display');
    await identity.getByText(sessionDisplayName, { exact: true }).waitFor();
    assert.equal(await identity.getByText(/Access scope:/).count(), 0);
    const context = await page.evaluate(async () => {
      const response = await fetch('/operator/auth/session', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
      return { status: response.status, value: await response.json() as { session_epoch: string; authorization_scope: string; tenant_external_id: string; groups: string[]; roles: string[]; scopes: string[] } };
    });
    assert.equal(context.status, 200);
    assert.equal(typeof context.value.session_epoch, 'string');
    assert.equal(context.value.authorization_scope, 'tenant');
    assert.equal(context.value.tenant_external_id, tenant);
    assert.deepEqual(context.value.groups, ['synthetic-stable-operator-group-id']);
    assert.deepEqual(context.value.roles, []);
    assert.deepEqual([...context.value.scopes].sort(), ['credits:read', 'oauth:write', 'plugins:read', 'providers:read', 'requests:read', 'schemas:read'], 'the signed group grant supplies permissions beyond the machine token');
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
    await accountListReady(page).waitFor();
    assert.equal(new URL(page.url()).pathname, '/providers');
  }
  assert.equal(record.authorizationSent, false, 'human control requests use cookies without Authorization');
});

Then('the operator refreshes the synthetic managed account through its existing button', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const account = runtime.oidcOAuthAccount;
  assert.ok(account, 'the real OAuth start/poll flow seeded the managed account');
  const path = `/internal/v1/upstreams/${account.id}/oauth/refresh`;
  const requests: Array<{ idempotencyPresent: boolean; authorizationPresent: boolean }> = [];
  page.on('request', request => {
    if (new URL(request.url()).pathname === path && request.method() === 'POST') {
      requests.push({ idempotencyPresent: Boolean(request.headers()['idempotency-key']), authorizationPresent: Boolean(request.headers().authorization) });
    }
  });
  assert.equal(await oidcOAuthExchangeCount(), 0);
  await beforeLeaving(this, 'open managed account');
  const workspace = await manageProviderAccount(page, account.id);
  await beforeLeaving(this, 'refresh account authorization');
  const refreshed = page.waitForResponse(response => new URL(response.url()).pathname === path && response.request().method() === 'POST');
  // The completed initial batch prevents this observer from matching a stale
  // read. The credential-generation change starts a fresh directory batch.
  await workspace.getByRole('button', { name: 'Refresh authorization', exact: true }).click();
  assert.equal((await refreshed).ok(), true, 'the actual refresh handler accepted the browser session');
  // The independent verification fetch below must not substitute for the
  // application's own account and provider-type reload after the mutation.
  await waitForDirectoryReads(this);
  const accounts = await page.evaluate(async () => {
    const response = await fetch('/internal/v1/upstreams', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
    return { status: response.status, values: await response.json() as Array<{ id: string; credential_generation: number }> };
  });
  assert.equal(accounts.status, 200);
  assert.equal(accounts.values.find(value => value.id === account.id)?.credential_generation, account.credential_generation + 1);
  assert.ok(accounts.values.some(value => value.id === runtime.requireSeed().upstreamId));
  assert.ok(accounts.values.some(value => value.id === runtime.requireSeed().otherUpstreamId));
  assert.ok(runtime.oidcOtherAccount);
  assert.equal(accounts.values.some(value => value.id === runtime.oidcOtherAccount!.id), false);
  assert.deepEqual(requests, [{ idempotencyPresent: true, authorizationPresent: false }]);
  assert.equal(await oidcOAuthExchangeCount(), 1);
  assert.equal(await workspace.locator('.upstream-quota').count(), 0, 'http-json supplies no quota adapter');
  await beforeLeaving(this, 'return to account directory');
  await workspace.getByRole('button', { name: 'Back to account list', exact: true }).click();
  await accountListReady(page).waitFor();
  await this.attach(JSON.stringify({ refreshPath: path, applicationPosts: requests.length, supplierExchanges: 1, idempotencyPresent: true, authorizationSent: false, generationAdvanced: true, otherTenantHidden: true }), 'application/json');
});

Then('signing out revokes the same browser session', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const identity = page.locator('.operator-session-display');
  await identity.getByText(sessionDisplayName, { exact: true }).waitFor();
  await beforeLeaving(this, 'sign out');
  await openPersonalIdentity(page);
  await page.getByRole('region', { name: 'Current session', exact: true }).getByText(sessionDisplayName, { exact: true }).waitFor();
  await page.locator('.identity-session-details').getByText('Access scope: Current tenant', { exact: true }).waitFor();
  assert.equal(await page.locator('.identity-workspace [role="tab"]').count(), 1);
  const logout = page.waitForResponse(response => new URL(response.url()).pathname === '/operator/auth/logout');
  await page.getByRole('button', { name: 'Sign out', exact: true }).click();
  const logoutResponse = await logout;
  assert.equal(logoutResponse.request().method(), 'POST');
  assert.equal(logoutResponse.status(), 204);
  await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
  assert.equal(await identity.count(), 0);
  assert.equal(await page.getByText(sessionDisplayName, { exact: true }).count(), 0);
  const statuses = await page.evaluate(async () => Promise.all(['/operator/auth/session', '/internal/v1/tenants', '/internal/v1/upstreams'].map(async path => (
    await fetch(path, { credentials: 'same-origin', cache: 'no-store', redirect: 'error' })
  ).status)));
  assert.deepEqual(statuses, [401, 401, 401]);
  const record = evidence.get(this)!;
  assert.equal(record.authorizationSent, false);
  assert.deepEqual(this.serverErrorPaths, []);
  assert.equal(this.consoleErrors.includes('OIDC browser page error'), false);
  // Keep lifecycle-cancelled scope reads as diagnostics. Required responses
  // above independently prove login, refresh and revocation; logout must still
  // match the exact POST whose 204 was observed.
  const expectedAborts = this.failedRequestDetails.filter(({ request, failure }) => {
    if (failure !== 'net::ERR_ABORTED' || new URL(request.url()).origin !== runtime.oidc!.origin) return false;
    return request === logoutResponse.request()
      || (request.method() === 'GET' && new URL(request.url()).pathname === '/operator/auth/session');
  }).map(({ request, failure }) => `${request.method()} ${new URL(request.url()).pathname}: ${failure}`);
  if (record.failedReads.length) await this.attach(JSON.stringify(record.failedReads), 'application/json');
  assert.deepEqual(this.failedRequests, expectedAborts,
    `only cancelled session reads and the response-confirmed logout may abort: ${JSON.stringify(record.failedReads)}`);
  await this.attach(JSON.stringify({ observations: record.observations, loginCycleRetained: true, authorizationSent: false, logoutRevoked: true, cancelledScopeReads: expectedAborts.filter(value => value.startsWith('GET ')).length }), 'application/json');
});
