import assert from 'node:assert/strict';
import { editProviderAccount, manageProviderAccount } from '../support/provider-account-navigation.js';
import { When } from '@cucumber/cucumber';
import type { Locator } from 'playwright';
import { requestJson, runtime, tenant } from '../support/runtime.js';
import type { DogfoodWorld } from '../support/world.js';
import { connectOperator } from './dogfood.support.js';
import { openAppRoute } from './app-route.support.js';

When('管理员通过统一编辑工作区维护真实代理设置', async function (this: DogfoodWorld) {
  const seed = runtime.requireSeed();
  // Synthetic private addresses are only stored, never dialed. No real secret
  // or credential is placed in screenshots, traces, assertion logs or URLs.
  const original = 'socks5h://fixture-user:fixture-password@10.0.0.15:1080';
  const replacement = 'socks5h://fixture-user:updated-fixture-password@10.0.0.16:1080';
  const account = await requestJson<{ id: string }>('/internal/v1/upstreams', {
    method: 'POST', credential: seed.globalServiceCredential,
    body: { tenant_external_id: tenant, name: 'Browser proxy settings account', driver: 'http-json',
      config: { base_url: 'https://93.184.216.34/v1', network_scope: 'public' },
      credential: { type: 'api_key_proxy', value: 'fixture-only-upstream-key', proxy_url: original, proxy_network_scope: 'private' } },
  });
  await connectOperator(this, 'light', seed.globalServiceCredential, 'visible');
  const page = this.requirePage();
  await openAppRoute(page, 'operator', 'providers');
  const accountPath = `/internal/v1/upstreams/${account.id}`;
  const proxyPath = `${accountPath}/transport-proxy`;
  // Each workspace and credential generation owns fresh reads. Leaving it
  // before the bodies arrive cancels both requests during React cleanup.
  async function enterAccountView(action: () => Promise<unknown>) {
    const reads = [proxyPath, `${accountPath}/models`].map(async path => {
      const response = await page.waitForResponse(response =>
        response.request().method() === 'GET' && new URL(response.url()).pathname === path);
      assert.equal(response.status(), 200, `loading ${path}`);
      assert.equal(await response.finished(), null, `reading ${path}`);
    });
    await Promise.all([...reads, action()]);
  }
  async function saveAndReload(path: string, button: Locator) {
    await enterAccountView(async () => {
      const [saved] = await Promise.all([
        page.waitForResponse(response => new URL(response.url()).pathname === path && response.request().method() === 'PUT'),
        button.click(),
      ]);
      assert.equal(saved.status(), 200, `saving ${path} with the current CAS revision`);
    });
  }
  await enterAccountView(() => manageProviderAccount(page, account.id));
  await enterAccountView(() => editProviderAccount(page, account.id));
  const workspace = page.locator('.provider-edit-workspace');
  const current = workspace.locator('.provider-proxy-value input');
  await current.waitFor();
  assert.ok(await current.inputValue() === original, 'the editor shows the original proxy value');
  assert.equal(await current.getAttribute('type'), 'text', 'authorized management values are directly visible');
  assert.equal(await current.getAttribute('value'), null);
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write']);
  await workspace.getByRole('button', { name: '复制代理地址', exact: true }).click();
  assert.ok(await page.evaluate(() => navigator.clipboard.readText()) === original, 'copy returns the original proxy value');
  const name = workspace.getByLabel('备注名称', { exact: false });
  await name.fill('Browser proxy settings renamed');
  await workspace.getByRole('button', { name: '配置网络代理', exact: true }).click();
  const proxy = workspace.locator('.upstream-proxy-editor input');
  assert.ok(await proxy.inputValue() === original, 'editing starts with the saved value');
  await proxy.fill(replacement);
  const outerSave = workspace.locator('.rjsf > button[type="submit"]');
  assert.equal(await outerSave.isEnabled(), false);
  await saveAndReload(proxyPath, workspace.getByRole('button', { name: '保存网络代理', exact: true }));
  await workspace.getByRole('button', { name: '配置网络代理', exact: true }).waitFor();
  assert.equal(await workspace.locator('.provider-proxy-value input').inputValue(), replacement, 'the reloaded editor shows the saved proxy value');
  assert.equal(await name.inputValue(), 'Browser proxy settings renamed');
  await saveAndReload(accountPath, outerSave);
  await page.locator('.provider-detail-workspace').getByRole('heading', { name: 'Browser proxy settings renamed', exact: true }).waitFor();
  const saved = await requestJson<{ proxy_url: string }>(`${proxyPath}?tenant_external_id=${encodeURIComponent(tenant)}`, { credential: seed.globalServiceCredential });
  assert.ok(saved.proxy_url === replacement, 'real Control storage contains the replacement proxy');
});
