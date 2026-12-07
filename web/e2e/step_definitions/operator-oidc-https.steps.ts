import assert from 'node:assert/strict';
import { Given, When, Then } from '@cucumber/cucumber';
import { runtime, tenant, oidcOAuthExchangeCount } from '../support/runtime.js';
import { manageProviderAccount } from '../support/provider-account-navigation.js';
import type { Page, Request } from 'playwright';
import { setTimeout as delay } from 'node:timers/promises';
import type { DogfoodWorld } from '../support/world.js';

const sessionDisplayName = 'Synthetic OIDC tenant operator';
const tenantScopeLabel = 'Access scope: Current tenant';

interface Observation { path: string; status: number }
interface ScenarioEvidence {
  epoch?: string;
  observations: Observation[];
  authorizationSent: boolean;
  phase: string;
  pendingReads: Map<Request, string>;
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
      return;
    }
  }
  assert.fail(`Pending control reads before ${action}: ${[...record.pendingReads.keys()].map(request => new URL(request.url()).pathname).join(', ')}`);
}

function accountListQuotaSettled(page: Page) {
  return page.locator('.provider-list:not([hidden]) .quota-read-toolbar')
    .getByRole('status').filter({ hasText: /^Finished .*; see each account for results$/ });
}

Given('the real HTTPS operator root is anonymous', async function (this: DogfoodWorld) {
  assert.ok(runtime.oidc, 'run this scenario with MTC_E2E_OIDC_FIXTURE=1 and the GHA binary');
  const page = this.requirePage();
  const record: ScenarioEvidence = {
    observations: [], authorizationSent: false, phase: 'anonymous entry',
    pendingReads: new Map(), readActivity: 0, failedReads: [],
  };
  evidence.set(this, record);
  page.on('request', request => {
    const url = new URL(request.url());
    if (url.origin === runtime.oidc!.origin && url.pathname.startsWith('/internal/')) {
      record.authorizationSent ||= Boolean(request.headers().authorization);
      if (request.method() === 'GET' && url.pathname !== '/internal/v1/request-events') {
        record.pendingReads.set(request, record.phase);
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

Then('the canonical operator links survive legacy migration, reload, and browser history', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const origin = runtime.oidc!.origin;
  const tenantsLink = page.locator('.app-navigation a[href="/tenants"]');
  // The sidebar renders before the lazy overview and its trends request. Wait
  // for the rendered trends before leaving each visit to the overview.
  const overviewReady = page.locator('.overview-trends .overview-trend-grid');
  const selected = (path: string) => page.locator(`.app-navigation a[href="${path}"][aria-current="page"]`);
  await overviewReady.waitFor();
  await beforeLeaving(this, 'open tenants from overview');
  await tenantsLink.click();
  await selected('/tenants').waitFor();
  await page.waitForURL(`${origin}/tenants`);
  await beforeLeaving(this, 'back to overview');
  await page.goBack();
  await selected('/').waitFor();
  await page.waitForURL(`${origin}/`);
  await overviewReady.waitFor();
  await beforeLeaving(this, 'forward to tenants');
  await page.goForward();
  await selected('/tenants').waitFor();

  await beforeLeaving(this, 'open legacy tenants bookmark');
  const legacy = await page.goto('/operator?view=tenants&discard=fixture');
  assert.equal(legacy?.status(), 200);
  await page.waitForURL(`${origin}/tenants`);
  await selected('/tenants').waitFor();
  await beforeLeaving(this, 'reload canonical tenants');
  assert.equal((await page.reload())?.status(), 200, 'direct GET serves the canonical document');
  await selected('/tenants').waitFor();
  const identity = page.getByRole('region', { name: 'Current session', exact: true });
  await identity.getByText(sessionDisplayName, { exact: true }).waitFor();
  await identity.getByText('Read providers', { exact: true }).waitFor();
  await identity.getByText('Read requests and usage', { exact: true }).waitFor();
  await identity.getByText('synthetic-stable-operator-group-id', { exact: true }).waitFor();
  await identity.getByText('No roles', { exact: true }).waitFor();
  for (const label of ['Statistics and requests', 'Credentials and credits', 'Platform configuration', 'System and operations']) {
    await identity.getByRole('heading', { name: label, level: 4, exact: true }).waitFor();
  }
  assert.equal(await identity.getByText('Not provided by the identity provider', { exact: true }).count(), 0);
  assert.equal(await identity.getByText('Manage service credentials', { exact: true }).count(), 0);
  await beforeLeaving(this, 'back to previous tenant entry');
  await page.goBack();
  await page.waitForURL(`${origin}/tenants`);
  await selected('/tenants').waitFor();
  await beforeLeaving(this, 'back to initial overview');
  await page.goBack();
  await page.waitForURL(`${origin}/`);
  await overviewReady.waitFor();
});

Then('the existing scoped accounts remain authorized after reloading', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const record = evidence.get(this)!;
  for (const reload of [false, true]) {
    // Both initial navigation and F5 must fetch the real scoped account page.
    await beforeLeaving(this, reload ? 'reload providers' : 'open providers');
    const accountsRead = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/upstreams' && response.request().method() === 'GET');
    if (reload) await page.reload();
    else await page.goto('/?view=providers');
    const response = await accountsRead;
    assert.equal(response.status(), 200);
    const accounts = await response.json() as Array<{ id: string }>;
    assert.ok(accounts.some(account => account.id === runtime.requireSeed().upstreamId));
    assert.ok(accounts.some(account => account.id === runtime.requireSeed().otherUpstreamId));
    assert.ok(runtime.oidcOtherAccount);
    assert.ok(!accounts.some(account => account.id === runtime.oidcOtherAccount!.id));
    await page.getByRole('button', { name: 'Sign out', exact: true }).waitFor();
    const identity = page.locator('.operator-session-display');
    await identity.getByText(sessionDisplayName, { exact: true }).waitFor();
    await identity.getByText(tenantScopeLabel, { exact: true }).waitFor();
    const context = await page.evaluate(async () => {
      const response = await fetch('/operator/auth/session', { credentials: 'same-origin', cache: 'no-store', redirect: 'error' });
      return { status: response.status, value: await response.json() as { session_epoch: string; authorization_scope: string; groups: string[]; roles: string[]; scopes: string[] } };
    });
    assert.equal(context.status, 200);
    assert.equal(typeof context.value.session_epoch, 'string');
    assert.equal(context.value.authorization_scope, 'tenant');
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
    await accountListQuotaSettled(page).waitFor();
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
  const quotaReload = page.waitForResponse(response => new URL(response.url()).pathname === `/internal/v1/upstreams/${account.id}/quota`
    && response.request().method() === 'GET');
  await workspace.getByRole('button', { name: 'Refresh authorization', exact: true }).click();
  assert.equal((await refreshed).ok(), true, 'the actual refresh handler accepted the browser session');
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
  const quotaResponse = await quotaReload;
  assert.equal(quotaResponse.status(), 200, 'the refreshed account quota endpoint returns a snapshot');
  assert.equal(await quotaResponse.finished(), null, 'the refreshed account quota response completes');
  const quota = await quotaResponse.json() as { upstream_account_id: string; tenant_external_id: string; contract_version: string };
  assert.equal(quota.upstream_account_id, account.id);
  assert.equal(quota.tenant_external_id, tenant);
  assert.equal(quota.contract_version, 'upstream_quota_v1');
  await beforeLeaving(this, 'return to account directory');
  await workspace.getByRole('button', { name: 'Back to account list', exact: true }).click();
  await accountListQuotaSettled(page).waitFor();
  await this.attach(JSON.stringify({ refreshPath: path, applicationPosts: requests.length, supplierExchanges: 1, idempotencyPresent: true, authorizationSent: false, generationAdvanced: true, otherTenantHidden: true }), 'application/json');
});

Then('signing out revokes the same browser session', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  await beforeLeaving(this, 'open tenants before logout');
  await page.locator('.app-navigation a[href="/tenants"]').click();
  const identity = page.getByRole('region', { name: 'Current session', exact: true });
  await identity.getByText('Read providers', { exact: true }).waitFor();
  await beforeLeaving(this, 'sign out');
  const logout = page.waitForResponse(response => new URL(response.url()).pathname === '/operator/auth/logout');
  await page.getByRole('button', { name: 'Sign out', exact: true }).click();
  const logoutResponse = await logout;
  assert.equal(logoutResponse.request().method(), 'POST');
  assert.equal(logoutResponse.status(), 204);
  await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor();
  assert.equal(await page.locator('.operator-session-display').count(), 0);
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
  assert.deepEqual(this.failedRequests, expectedAborts, 'only cancelled session reads and the response-confirmed logout may abort');
  await this.attach(JSON.stringify({ observations: record.observations, loginCycleRetained: true, authorizationSent: false, logoutRevoked: true, cancelledScopeReads: expectedAborts.filter(value => value.startsWith('GET ')).length }), 'application/json');
});
