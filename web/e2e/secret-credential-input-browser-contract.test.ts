import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { chromium } from 'playwright';
import { hasDefaultChromium } from './support/browser-executable.js';
import { createServer } from 'vite';

test('create and rotate keep authorized values visible and editable across keyboard, mobile and schema variants', { timeout: 120_000 }, async (context) => {
  if (!hasDefaultChromium(context)) return;
  const server = await createServer({ root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, logLevel: 'silent', server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address(); assert.ok(address && typeof address !== 'string');
  const browser = await chromium.launch({ headless: true });
  const artifacts = fileURLToPath(new URL('../e2e-artifacts/ui-system/secret-inputs/', import.meta.url));
  await mkdir(artifacts, { recursive: true });
  try {
    for (const variant of ['api', 'oauth', 'plugin', 'array', 'keywords']) for (const locale of ['en', 'zh-CN']) {
      const page = await browser.newPage();
      const failures: string[] = [];
      page.on('pageerror', () => failures.push('runtime error'));
      page.on('console', (message) => { if (/synthetic|must-not-prefill|must-not-suggest/.test(message.text())) failures.push('value logged'); });
      await page.addInitScript((value) => localStorage.setItem('mtc-locale', value), locale);
      await page.route('**/*', async (route) => {
        if (new URL(route.request().url()).hostname !== '127.0.0.1') { failures.push('external request'); await route.abort(); return; }
        await route.continue();
      });
      await page.goto(`http://127.0.0.1:${address.port}/e2e/fixtures/secret-credential-inputs.html?variant=${variant}`);
      await page.locator('.schema-secret-field input').first().waitFor();
      for (const [theme, width] of [['light', 1440], ['dark', 390]] as const) {
        await page.setViewportSize({ width, height: 900 });
        await page.evaluate((value) => { document.documentElement.dataset.theme = value; }, theme);
        await page.getByRole('button', { name: 'Reopen forms', exact: true }).click();
        for (const name of ['Create credential', 'Rotate credential']) {
          const form = page.getByRole('region', { name, exact: true });
          const proxySettings = form.locator('.form-journey-disclosure').filter({ has: page.locator('input[id$="_proxy_url"]') });
          if (await proxySettings.count()) await proxySettings.getByRole('button', { expanded: false }).click();
          const inputs = form.locator('.schema-secret-field input');
          assert.ok(await inputs.count() >= 2, `${variant}: secret strings and opaque/ref fields rendered`);
          if (variant === 'oauth' || variant === 'plugin') {
            // Initialize the containing object so validation targets the
            // missing secret leaf, not the missing parent object itself.
            await inputs.nth(1).fill('synthetic-temporary');
            await form.locator('button[type=submit]').click();
            assert.equal(await inputs.first().getAttribute('aria-invalid'), 'true', 'RJSF raw validation errors reach the secret input');
            await inputs.nth(1).fill('');
          }
          for (const input of await inputs.all()) {
            assert.equal(await input.getAttribute('type'), 'text');
            assert.equal(await input.inputValue() === '', true, `${variant}/${locale}/${theme}/${name}/${await input.getAttribute('id')}: existing/default secret must not be prefilled`);
            assert.equal(await input.getAttribute('autocomplete'), 'off');
            const fieldId = await input.getAttribute('id');
            const synthetic = fieldId?.endsWith('adapter_state') ? '{"synthetic":true}' : fieldId?.endsWith('secret_rows') ? '[{"secret":"synthetic-only"}]' : 'synthetic-only';
            if ((await input.getAttribute('id'))?.endsWith('adapter_state')) {
              await input.fill('synthetic-invalid-json');
              assert.equal(await input.getAttribute('aria-invalid'), 'true');
              assert.equal(await form.innerText().then((text) => text.includes('synthetic-invalid-json')), false, 'JSON validation never echoes opaque state');
              await input.fill('{"synthetic":"wrong-type"}');
              await form.locator('button[type=submit]').click();
              assert.equal(await input.getAttribute('aria-invalid'), 'true', 'opaque child errors are not silently valid');
              assert.equal((await input.getAttribute('aria-describedby'))?.includes(`${fieldId}-secret-error`), true);
            }
            await input.fill(synthetic);
            assert.equal(await input.locator('..').getByRole('button').count(), 0, 'no reveal action is required');
            assert.equal(await input.inputValue(), synthetic);
            await page.keyboard.press('Escape');
            await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
            await page.getByRole('button', { name: 'Reopen forms', exact: true }).focus();
            assert.equal(await input.getAttribute('type'), 'text', 'focus changes do not mask configuration');
            assert.equal(await input.inputValue(), synthetic);
          }
          await form.locator('button[type=submit]').click();
        }
        const edit = page.getByRole('region', { name: 'Edit connection', exact: true });
        const editSecret = edit.locator('.secret-input input');
        assert.equal(await editSecret.inputValue() === '', true, 'existing.config and reference defaults never prefill an editor');
        await edit.locator('button[type=submit]').click();
        assert.equal(await edit.getByRole('status', { name: 'Edit outcome' }).textContent(), 'unchanged');
        if (await editSecret.isHidden()) {
          await edit.locator('.form-journey-disclosure').filter({ has: page.locator('.secret-input input') })
            .getByRole('button', { expanded: false }).click();
        }
        await editSecret.fill('synthetic-replacement');
        assert.equal(await editSecret.getAttribute('type'), 'text');
        assert.equal(await editSecret.locator('..').getByRole('button').count(), 0);
        await edit.locator('button[type=submit]').click();
        assert.equal(await edit.getByRole('status', { name: 'Edit outcome' }).textContent(), 'replaced');
        const proxy = page.getByRole('region', { name: 'Account proxy', exact: true }).getByRole('textbox');
        const legacyProxy = page.getByRole('region', { name: 'Legacy account proxy', exact: true }).getByRole('textbox');
        const syntheticProxy = 'socks5h://10.0.0.10:1080';
        await proxy.fill(syntheticProxy);
        for (const field of [proxy, legacyProxy]) {
          await field.focus();
          await page.keyboard.press('Escape');
          await page.evaluate(() => {
            window.dispatchEvent(new Event('blur'));
            document.dispatchEvent(new Event('visibilitychange'));
          });
          assert.equal(await field.getAttribute('type'), 'text', 'both proxy editors keep authorized configuration visible across focus changes');
          assert.equal(await field.inputValue(), syntheticProxy);
          assert.equal(await field.isEditable(), true);
        }
        await legacyProxy.fill('socks5h://10.0.0.11:1080');
        assert.equal(await proxy.inputValue(), 'socks5h://10.0.0.11:1080', 'the legacy editor keeps ordinary value editing');
        assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        await page.screenshot({ path: `${artifacts}/${variant}-${locale}-${theme}-${width}.png`, fullPage: true, mask: [page.locator('input')] });
      }
      assert.match(await page.getByRole('status', { name: 'Synthetic submissions', exact: true }).textContent() ?? '', /4$/);
      assert.deepEqual(failures, []);
      await page.close();
    }
  } finally { await browser.close(); await server.close(); }
});
