import assert from 'node:assert/strict';
import { Then, When } from '@cucumber/cucumber';
import type { DogfoodWorld } from '../support/world.js';
import { eventually, runtime, tenant } from '../support/runtime.js';
import { connectOperator, openScopedSettings, signOutOperator } from './dogfood.support.js';

const observations = new WeakMap<DogfoodWorld, Array<{ phase: string; tenant: string | null }>>();

When('操作台通过正式会话验证单租户和全局租户切换', async function (this: DogfoodWorld) {
  const page = this.requirePage();
  const observed: Array<{ phase: string; tenant: string | null }> = [];
  observations.set(this, observed);
  let phase = 'scoped';
  page.on('request', request => {
    const url = new URL(request.url());
    if (url.origin !== runtime.oidc!.origin || !['/internal/v1/model-picker-options', '/internal/v1/filter-assistant/settings'].includes(url.pathname)) return;
    assert.equal(request.headers().authorization, undefined, 'human management requests use the authenticated cookie');
    observed.push({ phase, tenant: url.searchParams.get('tenant_external_id') });
  });
  await connectOperator(this, 'dark');
  await eventually(() => {
    const scoped = observed.filter(row => row.phase === 'scoped');
    assert.ok(scoped.length > 0);
    assert.ok(scoped.every(row => row.tenant === tenant));
  });
  await openScopedSettings(this, 'dark');
  await signOutOperator(this);
  phase = 'global';
  await connectOperator(this, 'dark', runtime.requireSeed().globalServiceCredential, 'visible');
  const picker = page.locator('.tenant-picker select');
  const selected = page.waitForResponse(response => {
    const url = new URL(response.url());
    return url.pathname === '/internal/v1/model-picker-options' && url.searchParams.get('tenant_external_id') === 'default';
  });
  phase = 'default';
  await picker.selectOption('default');
  assert.equal((await selected).status(), 200);
  assert.equal(await picker.inputValue(), 'default');
  await eventually(() => assert.ok(observed.some(row => row.phase === 'default' && row.tenant === 'default')));
});

Then('只有当前会话所选的安全租户范围会提交到资源 API', function (this: DogfoodWorld) {
  const observed = observations.get(this)!;
  assert.ok(observed.length > 0);
  assert.ok(observed.filter(row => row.phase === 'scoped').every(row => row.tenant === tenant));
  assert.ok(observed.filter(row => row.phase === 'default').every(row => row.tenant === 'default'));
  this.assertNoBrowserFailures();
});
