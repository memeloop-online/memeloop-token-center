import assert from 'node:assert/strict';
import { Then, When } from '@cucumber/cucumber';
import type { Page, Request } from 'playwright';

import { eventually } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { operatorCredentialEntryForm, serviceCredentialInput } from './dogfood.support.js';

interface ObservedRequest {
  credential: string;
  path: string;
  tenant: string | null;
}

function requestTenant(request: Request, url: URL): string | null {
  const queryTenant = url.searchParams.get('tenant_external_id');
  if (queryTenant) return queryTenant;
  if (request.method() !== 'POST') return null;
  try {
    const body = request.postDataJSON() as { tenant_external_id?: unknown } | null;
    return typeof body?.tenant_external_id === 'string' ? body.tenant_external_id : null;
  } catch {
    return null;
  }
}

const observations = new WeakMap<DogfoodWorld, ObservedRequest[]>();

async function waitForTenantPicker(page: Page, expectedTenant: string) {
  const tenantPicker = page.locator('.tenant-picker select');
  await eventually(async () => {
    assert.equal(await tenantPicker.count(), 1, 'a multi-tenant credential must render exactly one tenant picker');
    assert.equal(await tenantPicker.inputValue(), expectedTenant);
  });
}

async function waitForPageLoading(page: Page, expectedText: RegExp) {
  const announcement = page.locator('.app-main-content [data-page-loading-announcement]');
  await eventually(async () => {
    assert.equal(await announcement.count(), 1, 'tenant discovery has one shared page loading announcement');
    assert.equal(await announcement.isVisible(), true);
    assert.match((await announcement.textContent())?.trim() ?? '', expectedText);
    assert.equal(await page.locator('form.operator-credential').getAttribute('aria-busy'), 'true');
  });
}

async function waitForSingleTenantScope(page: Page, expectedTenant: string) {
  await eventually(async () => {
    assert.equal(await page.locator('.tenant-picker select').count(), 0, 'a single-tenant credential must not render a tenant picker');
    assert.equal(await page.locator('.console-context').count(), 0, `single tenant ${expectedTenant} must not render a scope card`);
  });
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((next) => { resolve = next; });
  return { promise, resolve };
}

When('操作台依次验证单租户、多租户、租户发现失败和快速凭据替换', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observed: ObservedRequest[] = [];
  observations.set(this, observed);
  const singletonTenants = deferred();
  const slowTenants = deferred();
  let slowTenantRequest: Request | undefined;
  let restoredTenants: ReturnType<typeof deferred> | undefined;

  await page.route('**/internal/v1/**', async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const credential = (await request.allHeaders()).authorization?.replace(/^Bearer /, '') ?? '';
    observed.push({ credential, path: url.pathname, tenant: requestTenant(request, url) });

    if (url.pathname === '/internal/v1/tenants') {
      if (credential === 'singleton-credential') {
        await singletonTenants.promise;
        await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([{ external_id: 'singleton-tenant', default_currency: 'USD' }]) });
      } else if (credential === 'multi-credential') {
        if (restoredTenants) await restoredTenants.promise;
        await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([
          { external_id: 'tenant-a', default_currency: 'USD' },
          { external_id: 'tenant-b', default_currency: 'USD' },
        ]) });
      } else if (credential === 'failed-credential') {
        await route.fulfill({ status: 403, contentType: 'application/json', body: JSON.stringify({ error: { message: 'tenant discovery denied' } }) });
      } else if (credential === 'slow-credential') {
        if (request.method() === 'GET' && url.origin === new URL(page.url()).origin) slowTenantRequest = request;
        await slowTenants.promise;
        await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([{ external_id: 'stale-tenant', default_currency: 'USD' }]) });
      } else if (credential === 'fast-credential') {
        await route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([{ external_id: 'fast-tenant', default_currency: 'USD' }]) });
      } else {
        await route.fulfill({ status: 401, contentType: 'application/json', body: JSON.stringify({ error: { message: 'unexpected credential' } }) });
      }
      return;
    }

    if (url.pathname === '/internal/v1/request-events') {
      await route.fulfill({ status: 200, contentType: 'text/event-stream', body: '' });
      return;
    }
    const body = url.pathname === '/internal/v1/schemas'
      ? '{}'
      : url.pathname === '/internal/v1/requests' || url.pathname === '/internal/v1/requests/query'
        ? JSON.stringify({ requests: [], next_cursor: null })
        : '[]';
    await route.fulfill({ status: 200, contentType: 'application/json', body });
  });

  await this.open('/operator?view=system-settings', { theme: 'dark', locale: 'zh-CN' });
  const credentialInput = serviceCredentialInput(page.locator('.operator-credential'));
  // Connecting the first credential changes the localized submit label to
  // "replace credential". The form submit control is the stable user action
  // across both authentication states.
  const connect = page.locator('.operator-credential button[type="submit"]');

  await eventually(async () => {
    await credentialInput.fill('singleton-credential');
    assert.equal(await credentialInput.inputValue(), 'singleton-credential');
  });
  const singletonDiscovery = page.waitForRequest((request) => new URL(request.url()).pathname === '/internal/v1/tenants'
    && request.method() === 'GET'
    && request.headers().authorization === 'Bearer singleton-credential');
  await eventually(async () => connect.click());
  await singletonDiscovery;
  await eventually(() => assert.equal(observed.filter((value) => value.credential === 'singleton-credential').length, 1));
  assert.equal(observed.find((value) => value.credential === 'singleton-credential')?.path, '/internal/v1/tenants');
  await waitForPageLoading(page, /^载入中…$/);
  singletonTenants.resolve();
  await waitForSingleTenantScope(page, 'singleton-tenant');
  // This scenario opens the settings route. Its first tenant-scoped resource
  // reads are the bounded model-picker projection and filter-assistant
  // settings, not the traffic-page requests used by other operator scenarios.
  const resourcePaths = ['/internal/v1/model-picker-options', '/internal/v1/filter-assistant/settings'];
  await eventually(() => assert.ok(observed.filter((value) => value.credential === 'singleton-credential'
    && resourcePaths.includes(value.path)).length >= 2));
  const singletonResources = observed.filter((value) => value.credential === 'singleton-credential'
    && resourcePaths.includes(value.path));
  assert.ok(singletonResources.every((value) => value.tenant === 'singleton-tenant'), JSON.stringify(singletonResources));

  await eventually(async () => {
    await credentialInput.fill('multi-credential');
    assert.equal(await credentialInput.inputValue(), 'multi-credential');
  });
  await eventually(async () => connect.click());
  await waitForTenantPicker(page, 'tenant-a');
  const multiRequests = observed.filter((value) => value.credential === 'multi-credential');
  assert.equal(multiRequests[0]?.path, '/internal/v1/tenants');
  await eventually(() => assert.ok(observed.filter((value) => value.credential === 'multi-credential'
    && resourcePaths.includes(value.path)).length >= 2));
  const multiResources = observed.filter((value) => value.credential === 'multi-credential'
    && resourcePaths.includes(value.path));
  assert.ok(multiResources.every((value) => value.tenant === 'tenant-a'), JSON.stringify(multiResources));
  assert.equal(await page.locator('.console-context').count(), 0);

  const failedRequestStart = observed.length;
  await eventually(async () => { await credentialInput.fill('failed-credential'); assert.equal(await credentialInput.inputValue(), 'failed-credential'); });
  await eventually(async () => connect.click());
  await page.getByRole('alert').filter({ hasText: 'tenant discovery denied' }).waitFor();
  const failedRequests = observed.slice(failedRequestStart).filter((value) => value.credential === 'failed-credential');
  assert.deepEqual(failedRequests.map((value) => value.path), ['/internal/v1/tenants']);
  assert.equal(await page.evaluate(() => localStorage.getItem('mtc.operator.service-credential.v1')), 'multi-credential');
  await waitForTenantPicker(page, 'tenant-a');

  await eventually(async () => { await credentialInput.fill('slow-credential'); assert.equal(await credentialInput.inputValue(), 'slow-credential'); });
  await eventually(async () => connect.click());
  await eventually(() => assert.ok(observed.some((value) => value.credential === 'slow-credential' && value.path === '/internal/v1/tenants')));
  await eventually(async () => {
    await credentialInput.fill('fast-credential');
    assert.equal(await credentialInput.inputValue(), 'fast-credential');
    assert.equal(await connect.isEnabled(), true, 'a pending tenant lookup must allow an explicit credential replacement');
  });
  assert.ok(slowTenantRequest, 'the slow tenant discovery request must be captured before replacement');
  this.expectedCredentialSupersessionAborts.add(slowTenantRequest);
  await eventually(async () => connect.click());
  await waitForSingleTenantScope(page, 'fast-tenant');
  slowTenants.resolve();
  await page.waitForTimeout(100);
  await waitForSingleTenantScope(page, 'fast-tenant');
  assert.equal(await page.evaluate(() => localStorage.getItem('mtc.operator.service-credential.v1')), 'fast-credential');
  assert.deepEqual(observed.filter((value) => value.credential === 'slow-credential').map((value) => value.path), ['/internal/v1/tenants']);
  await eventually(() => assert.ok(observed.filter((value) => value.credential === 'fast-credential'
    && resourcePaths.includes(value.path)).length >= 2));
  const fastResources = observed.filter((value) => value.credential === 'fast-credential'
    && resourcePaths.includes(value.path));
  assert.ok(fastResources.every((value) => value.tenant === 'fast-tenant'), JSON.stringify(fastResources));

  this.expectedCredentialSupersessionAborts.delete(slowTenantRequest);

  // Reproduce the shared helper's same-scenario reload: remembered auth is
  // deliberately held in flight. Its form must not qualify for a new fill
  // until that owner has committed, even though the credential field is visible.
  restoredTenants = deferred();
  await page.evaluate(() => localStorage.setItem('mtc.operator.service-credential.v1', 'multi-credential'));
  const restoring = page.waitForRequest(request => new URL(request.url()).pathname === '/internal/v1/tenants'
    && request.headers().authorization === 'Bearer multi-credential');
  await this.open('/operator?view=system-settings', { theme: 'dark', locale: 'zh-CN' });
  await restoring;
  await serviceCredentialInput(page.locator('form.operator-credential[aria-busy="true"]')).waitFor();
  const entryForm = operatorCredentialEntryForm(page);
  assert.equal(await entryForm.isVisible(), false, 'a visible pending-restore form does not own a new explicit connection');
  restoredTenants.resolve();
  await entryForm.waitFor({ state: 'visible' });
  const restoredInput = serviceCredentialInput(entryForm);
  await restoredInput.fill('multi-credential');
  assert.equal(await restoredInput.inputValue(), 'multi-credential');
  const explicitDiscovery = page.waitForResponse(response => new URL(response.url()).pathname === '/internal/v1/tenants'
    && response.request().headers().authorization === 'Bearer multi-credential');
  await entryForm.locator('button[type="submit"]').click();
  assert.equal((await explicitDiscovery).status(), 200);
  await entryForm.waitFor({ state: 'visible' });
  await waitForTenantPicker(page, 'tenant-a');
  assert.equal(await page.evaluate(() => localStorage.getItem('mtc.operator.service-credential.v1')), 'multi-credential');
});

Then('只有当前凭据解析出的安全租户范围会提交到资源 API', function (this: DogfoodWorld) {
  assert.ok(observations.get(this)?.length);
  assert.deepEqual(this.consoleErrors, ['Failed to load resource: the server responded with a status of 403 (Forbidden)']);
  assert.deepEqual(this.failedRequests, []);
});
