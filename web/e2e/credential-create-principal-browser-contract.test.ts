import assert from 'node:assert/strict';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

import { chromium } from 'playwright';
import { localChromiumExecutable } from './support/browser-executable.js';
import { createIsolatedFixtureServer as createServer } from './support/isolated-vite-server.js';

const webRoot = fileURLToPath(new URL('..', import.meta.url));

declare global {
  interface Window {
    confirmClientSession: () => void;
    clientCreateKeys: (string | null)[];
    firstClientSignal?: AbortSignal | null;
    releaseClientIssue: () => void;
    releaseClientListPage: () => void;
    credentialFixture: {
      calls: string[];
      requests: Array<{
        method: string;
        path: string;
        cache?: RequestCache;
        credentials?: RequestCredentials;
        referrerPolicy?: ReferrerPolicy;
        hasSignal: boolean;
        body?: string;
      }>;
      releaseIssue: (token: string) => void;
      releaseServiceEdit: (status: number) => void;
      releaseClientEdit: (status: number) => void;
      releaseRoutingResponse: (status: number) => void;
      releaseCredentialScopeA: () => void;
      releaseCredentialCursor: () => void;
      createdObjectUrls: string[];
      revokedObjectUrls: string[];
    };
  }
}

test('client credential creation names the principal once and binds existing principals on demand', { timeout: 90_000 }, async (context) => {
  const executablePath = await localChromiumExecutable();
  if (!executablePath) {
    if (process.env.MTC_REQUIRE_BROWSER === '1') throw new Error('Chromium is required for the credential creation CI gate');
    return context.skip('a local Chromium runtime is required for credential creation behavior assertions');
  }
  const server = await createServer({ root: webRoot, configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0, strictPort: false } });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address !== 'string');
  const origin = `http://127.0.0.1:${address.port}`;
  const browser = await chromium.launch({ executablePath, headless: true });
  const artifacts = join(webRoot, 'e2e-artifacts/upstream-availability');
  mkdirSync(artifacts, { recursive: true });
  try {
    for (const locale of ['zh-CN', 'en'] as const) {
      const english = locale === 'en';
      const page = await browser.newPage();
      await page.addInitScript(value => localStorage.setItem('mtc-locale', value), locale);
      await page.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form`);
      await page.getByText(english ? 'Research workspace' : '研发工作区', { exact: true }).waitFor();
      const create = page.locator('.create-journey');
      await create.locator(':scope > .journey-heading [data-workspace-toggle]').click();
      const aliasInput = create.locator('#root_alias');
      await aliasInput.waitFor();
      assert.equal(await create.locator('#root_principal_external_id').count(), 0, 'the default form asks for one readable name, not a second identical principal field');
      await create.getByText(english ? /Also names the user/ : /同时作为使用此凭据的/).waitFor();

      const firstAlias = english ? 'Solo client' : '独立客户端';
      await aliasInput.fill(firstAlias);
      const toggle = create.locator(':scope > .journey-heading [data-workspace-toggle]');
      await toggle.click();
      await toggle.click();
      assert.equal(await aliasInput.inputValue(), firstAlias, 'closing the journey preserves the unsaved draft');

      for (const width of [390, 1440] as const) {
        await page.setViewportSize({ width, height: 900 });
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'no horizontal overflow');
        await page.screenshot({ path: join(artifacts, `credential-create-principal-${locale}-${width}.png`), fullPage: true });
      }

      const createdPosts = () => page.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys'));
      await create.locator('button[type="submit"]').click();
      await page.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
      const issuedCopy = page.locator('.one-time').getByRole('button', { name: english ? 'Copy credential' : '复制凭据', exact: true });
      const clipboardWrites: string[] = [];
      await page.exposeFunction('recordIssuedClipboard', (text: string) => { clipboardWrites.push(text); });
      await issuedCopy.evaluate(button => {
        const recordClipboard = Reflect.get(window, 'recordIssuedClipboard') as (text: string) => Promise<void>;
        Object.defineProperty(button.ownerDocument.defaultView!.navigator, 'clipboard', {
          configurable: true,
          value: { writeText: recordClipboard },
        });
      });
      await issuedCopy.click();
      await page.locator('.one-time').getByRole('button', { name: english ? 'Copied' : '已复制', exact: true }).waitFor();
      assert.deepEqual(clipboardWrites, ['mtc_fixture_created'], 'the clipboard receives the issued plaintext, not key-created');
      assert.equal(await page.evaluate(() => window.credentialFixture.requests.some(request => request.path === '/internal/v1/keys/key-created/credential')), false, 'copying the issued key does not fetch it again');
      let posts = await createdPosts();
      assert.equal(posts.length, 1);
      let body = JSON.parse(posts[0].body!);
      assert.equal(body.alias, firstAlias);
      assert.equal(body.principal_external_id, firstAlias, 'the readable name doubles as the principal by default');
      assert.equal(body.tenant_external_id, 'tenant-a');
      page.once('dialog', dialog => dialog.accept());
      await page.locator('.one-time .one-time-close').click();

      // A successful creation closes the journey; reopen it through the real
      // workspace toggle before touching the form again.
      const reopenCreate = async () => {
        await page.locator('.one-time').waitFor({ state: 'hidden' });
        await toggle.click();
        assert.equal(await create.getAttribute('data-open'), 'true', 'the workspace toggle genuinely reopens the create form');
        await aliasInput.waitFor({ state: 'visible' });
      };
      await reopenCreate();
      await aliasInput.fill(english ? 'Research second key' : '研发第二个凭据');
      await create.getByRole('group', { name: english ? 'Bind an existing principal (optional)' : '绑定已有主体（可选）', exact: true }).waitFor();
      const principal = create.getByRole('combobox', { name: english ? 'Principal' : '用户主体', exact: true });
      await principal.click();
      await page.getByRole('option', { name: 'tenant-a-principal', exact: true }).click();
      assert.equal(await principal.inputValue(), 'tenant-a-principal');
      await page.setViewportSize({ width: 1440, height: 900 });
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, 'no horizontal overflow');
      await page.screenshot({ path: join(artifacts, `credential-create-principal-${locale}-binding.png`), fullPage: true });
      await create.locator('button[type="submit"]').click();
      await page.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
      posts = await createdPosts();
      assert.equal(posts.length, 2);
      body = JSON.parse(posts[1].body!);
      assert.equal(body.alias, english ? 'Research second key' : '研发第二个凭据');
      assert.equal(body.principal_external_id, 'tenant-a-principal', 'binding reuses the exact existing principal so ownership stays linked');
      page.once('dialog', dialog => dialog.accept());
      await page.locator('.one-time .one-time-close').click();

      await reopenCreate();
      await aliasInput.fill(english ? 'Side project' : '旁支项目');
      await principal.fill(english ? 'custom-owner' : '自定义主体');
      assert.equal(await principal.inputValue(), english ? 'custom-owner' : '自定义主体', 'the freeform principal stays as typed');
      await create.locator('button[type="submit"]').click();
      await page.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
      posts = await createdPosts();
      assert.equal(posts.length, 3);
      body = JSON.parse(posts[2].body!);
      assert.equal(body.principal_external_id, english ? 'custom-owner' : '自定义主体', 'a freeform principal still flows through for new owners');
      page.once('dialog', dialog => dialog.accept());
      await page.locator('.one-time .one-time-close').click();
      await reopenCreate();
      assert.equal(await principal.inputValue(), '', 'a successful creation resets the optional binding');
      await page.close();
    }

    const padded = await browser.newPage();
    await padded.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await padded.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&padded-principal=1`);
    await padded.getByText('Research workspace', { exact: true }).waitFor();
    const paddedCreate = padded.locator('.create-journey');
    await paddedCreate.locator(':scope > .journey-heading [data-workspace-toggle]').click();
    await paddedCreate.locator('#root_alias').fill('Legacy owner key');
    await paddedCreate.getByRole('group', { name: 'Bind an existing principal (optional)', exact: true }).waitFor();
    await paddedCreate.getByRole('combobox', { name: 'Principal', exact: true }).click();
    // The accessible name collapses whitespace; the submitted identity must not.
    const paddedOption = padded.getByRole('option').filter({ hasText: 'padded-owner' });
    await paddedOption.waitFor();
    assert.equal(await paddedOption.textContent(), ' padded-owner ');
    await paddedOption.click();
    assert.equal(await paddedCreate.getByRole('combobox', { name: 'Principal', exact: true }).inputValue(), ' padded-owner ', 'picking an existing identity keeps its exact spelling');
    await paddedCreate.locator('button[type="submit"]').click();
    await padded.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
    const paddedPosts = await padded.evaluate(() => window.credentialFixture.requests.filter(request => request.method === 'POST' && request.path === '/internal/v1/keys'));
    assert.equal(paddedPosts.length, 1);
    assert.equal(JSON.parse(paddedPosts[0].body!).principal_external_id, ' padded-owner ', 'the exact existing principal is bound, never a trimmed rewrite');
    assert.equal(JSON.parse(paddedPosts[0].body!).alias, 'Legacy owner key');
    await padded.close();

    const duplicate = await browser.newPage();
    await duplicate.addInitScript(() => localStorage.setItem('mtc-locale', 'zh-CN'));
    await duplicate.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&duplicate-alias=1`);
    await duplicate.getByText('研发工作区', { exact: true }).waitFor();
    const duplicateCreate = duplicate.locator('.create-journey');
    await duplicateCreate.locator(':scope > .journey-heading [data-workspace-toggle]').click();
    await duplicateCreate.locator('#root_alias').fill('研发工作区');
    await duplicateCreate.locator('button[type="submit"]').click();
    await duplicate.locator('.create-journey .notice.error').getByText('fixture duplicate alias', { exact: false }).waitFor();
    assert.equal(await duplicateCreate.locator('#root_alias').inputValue(), '研发工作区', 'a rejected duplicate name keeps the draft for correction');
    await duplicate.close();

    const retry = await browser.newPage();
    await retry.clock.install();
    await retry.addInitScript(() => localStorage.setItem('mtc-locale', 'en'));
    await retry.goto(`${origin}/e2e/fixtures/operator-credential-workspace.html?scenario=client-form&retry-client-create&client-refresh&late-client-refresh`);
    await retry.getByText('Refresh target 001', { exact: true }).waitFor();
    const journey = retry.locator('.create-journey');
    const open = journey.locator('[data-workspace-toggle]');
    const alias = journey.locator('#root_alias');
    const submit = journey.locator('button[type="submit"]');
    const timeout = async () => {
      await submit.click();
      await journey.locator('button[type="submit"]:disabled').waitFor();
      await submit.evaluate(button => button.closest('form')!.requestSubmit());
      await retry.clock.fastForward(15_000);
      await journey.getByText(/The request timed out.*submit the same form/).waitFor();
      assert.equal(await alias.inputValue(), 'Retry client');
      assert.equal(await submit.isEnabled(), true);
    };
    await open.click();
    await alias.fill('Retry client');
    await timeout();
    await retry.evaluate(() => window.confirmClientSession());
    assert.deepEqual(await retry.evaluate(() => window.clientCreateKeys), [], 'late session confirmation cannot send the expired POST');
    await timeout();
    assert.equal(await retry.evaluate(() => window.firstClientSignal?.aborted), true);
    assert.equal(await retry.evaluate(() => window.clientCreateKeys.length), 1, 'no automatic POST retry');
    await retry.evaluate(() => window.releaseClientIssue());
    await alias.fill('Different client');
    await submit.click();
    await journey.getByText(/Could not confirm whether the credential was created/).waitFor();
    assert.equal(await retry.locator('.one-time').count(), 0, 'neither a late reply nor an incomplete success issues a secret');
    assert.equal(await alias.inputValue(), 'Different client');
    await alias.fill('Retry client');
    await retry.evaluate(() => { document.documentElement.dataset.deferNextClientListRequest = 'true'; });
    await submit.click();
    await retry.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
    const [first, changed, replay] = await retry.evaluate(() => window.clientCreateKeys);
    assert.ok(first && changed && first !== changed, 'changed requests have distinct idempotency keys');
    assert.equal(replay, first, 'returning to the unresolved draft reuses its original key');
    retry.once('dialog', dialog => dialog.accept());
    await retry.locator('.one-time .one-time-close').click();
    await retry.locator('.one-time').waitFor({ state: 'hidden' });
    assert.equal(await open.isEnabled(), true, 'the pending list refresh does not own the submit lock');
    await retry.evaluate(() => window.releaseClientListPage());
    await open.click();
    await alias.fill('Retry client');
    await submit.click();
    await retry.locator('.one-time').getByText('mtc_fixture_created', { exact: true }).waitFor();
    const attempts = await retry.evaluate(() => window.clientCreateKeys);
    assert.equal(attempts.length, 4, 'only explicit, unlocked submissions reached the API');
    assert.ok(attempts[3] && attempts[3] !== first, 'a confirmed submission retires its key');
    await retry.close();
  } finally {
    await browser.close();
    await server.close();
  }
});
